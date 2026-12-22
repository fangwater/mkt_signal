use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Instant,
};

use anyhow::Result;
use cqg::price::PriceScale;
use iceoryx2::{
    port::{publisher::Publisher, unable_to_deliver_strategy::UnableToDeliverStrategy},
    prelude::*,
    service::ipc,
};
use order_common::Side;
use runtime_common::ipc_service_name::build_service_name;
use tokio::task::JoinHandle;
use viz_common::{
    cqg_exec::{
        ContractObservation, ContractUnit, CqgExecRisk, CqgExecState, FundField, FundFieldState,
        FundsState, MarketObservation, OrderObservation, Position, PositionState, Reconciliation,
        Snapshot, Source, StrategyLots, StreamState, UsdNotionals, CHANNEL, MAX_BYTES,
        MAX_CONTRACTS, MAX_FUND_FIELDS, MAX_ORDERS, MAX_REASON_BYTES, MAX_STRATEGIES,
        MAX_TEXT_BYTES,
    },
    resample::{ExecAccountRiskResampleEntry, ExecStrategyStateResampleEntry},
};

use crate::pre_trade::cqg_account::KnownOrder;

use super::{
    cqg_market_rule, get_timestamp_us, CqgAccount, CqgAction, CqgFunds, CqgMarketRule, CqgPosition,
    CqgSummaryField, Duration, Exec, MktChannel, TradingVenue, CQG_UNALLOCATED, EXEC,
    PURCHASING_POWER,
};

const MAX_TARGET_SUM_STRATEGIES: usize = 256;

const OBSERVATION_BUDGET: Duration = Duration::from_millis(2);

type ObservationPublisher = Publisher<ipc::Service, [u8], ()>;

pub(super) fn start() -> Option<JoinHandle<()>> {
    let open = || -> Result<ObservationPublisher> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let name = ServiceName::new(&build_service_name(&format!("viz_pubs/{CHANNEL}")))?;
        open_publisher(&node, &name)
    };
    match open() {
        Ok(publisher) => Some(spawn(publisher, Duration::from_secs(1))),
        Err(error) => {
            log::warn!("CQG Exec observation publisher init failed failures=1: {error:#}");
            None
        }
    }
}

fn open_publisher(node: &Node<ipc::Service>, name: &ServiceName) -> Result<ObservationPublisher> {
    let service = node
        .service_builder(name)
        .publish_subscribe::<[u8]>()
        .max_publishers(1)
        .max_subscribers(8)
        .subscriber_max_buffer_size(2)
        .history_size(1)
        .enable_safe_overflow(true)
        .open_or_create()?;
    Ok(service
        .publisher_builder()
        .initial_max_slice_len(MAX_BYTES)
        .unable_to_deliver_strategy(UnableToDeliverStrategy::DiscardSample)
        .create()?)
}

fn spawn(publisher: ObservationPublisher, interval: Duration) -> JoinHandle<()> {
    tokio::task::spawn_local(async move {
        let publisher_epoch = get_timestamp_us() as u64;
        let mut sequence = 0u64;
        let mut failures = 0u64;
        let mut contract_limit = MAX_CONTRACTS;
        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let started = Instant::now();
            let now = get_timestamp_us();
            let frame = EXEC.with(|exec| {
                let exec = exec.borrow();
                let exec = exec.as_ref()?;
                CqgAccount::with(|account| {
                    capture(
                        exec,
                        account,
                        now,
                        publisher_epoch,
                        sequence + 1,
                        contract_limit,
                    )
                })
            });
            let Some(frame) = frame else { continue };
            let result = match frame {
                Ok(frame) => {
                    sequence += 1;
                    let contracts = frame
                        .state
                        .cqg
                        .as_ref()
                        .map_or(0, |state| state.contracts.len());
                    let sent = publish(&publisher, &frame);
                    contract_limit =
                        next_contract_limit(contract_limit, contracts, started.elapsed());
                    sent
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                failures = failures.saturating_add(1);
                if failures.is_power_of_two() {
                    log::warn!(
                        "CQG Exec observation publish failed failures={failures}: {error:#}"
                    );
                }
            }
        }
    })
}

fn next_contract_limit(limit: usize, contracts: usize, elapsed: Duration) -> usize {
    if elapsed > OBSERVATION_BUDGET {
        contracts.div_ceil(2).clamp(1, limit)
    } else if elapsed <= OBSERVATION_BUDGET / 4 {
        (limit * 2).min(MAX_CONTRACTS)
    } else {
        limit
    }
}

fn publish(publisher: &ObservationPublisher, frame: &Snapshot) -> Result<usize> {
    let bytes = frame.to_bytes()?;
    Ok(publisher
        .loan_slice_uninit(bytes.len())?
        .write_from_slice(&bytes)
        .send()?)
}

fn capture(
    exec: &Exec,
    account: &CqgAccount,
    now: i64,
    publisher_epoch: u64,
    sequence: u64,
    contract_limit: usize,
) -> Result<Snapshot> {
    let venue = exec.venue;
    let (orders_stream, positions_stream) = account.observation_streams();
    let mut symbols = BTreeSet::new();
    let mut contracts_truncated = false;
    // Reserve observation capacity for broker positions and working orders first.
    for symbol in account.position_symbols() {
        if !admit_symbol(&mut symbols, symbol, contract_limit) {
            contracts_truncated = true;
            break;
        }
    }

    let mut reserved = HashMap::<&str, Vec<&KnownOrder>>::new();
    let mut truncated_orders = BTreeSet::new();
    let mut order_scan_truncated = false;
    for (index, order) in account.reserved_orders().enumerate() {
        if index == contract_limit * MAX_ORDERS {
            order_scan_truncated = true;
            contracts_truncated = true;
            break;
        }
        let symbol = order.identity.symbol.as_str();
        if !admit_symbol(&mut symbols, symbol, contract_limit) {
            contracts_truncated = true;
            continue;
        }
        let rows = reserved.entry(symbol).or_default();
        if rows.len() == MAX_ORDERS {
            truncated_orders.insert(symbol);
        } else {
            rows.push(order);
        }
    }

    for symbol in exec
        .contracts
        .keys()
        .map(String::as_str)
        .chain(exec.config.configured_symbols())
    {
        if !admit_symbol(&mut symbols, symbol, contract_limit) {
            contracts_truncated = true;
            break;
        }
    }

    let mut notionals = (positions_stream.state == StreamState::Ready
        && account.missing_position_is_zero()
        && !contracts_truncated)
        .then_some(UsdNotionals {
            long: 0.0,
            short: 0.0,
        });
    let mut contracts = Vec::with_capacity(symbols.len());
    for symbol in symbols {
        let state = exec.contracts.get(symbol);
        let rule = cqg_market_rule(venue, symbol);
        let slippage = exec.config.limits(symbol).max_slippage_ticks;
        let (market, valuation) = market_observation(venue, symbol, rule.as_ref(), slippage, now);
        let observed_position = account.position(symbol);
        let position = position_observation(observed_position);
        notionals =
            accumulate_notional(notionals, position.net_contracts, rule.as_ref(), valuation);
        let known = reserved.remove(symbol).unwrap_or_default();
        let (orders, orders_truncated) = order_observations(account, state, known);
        let orders_truncated =
            orders_truncated || order_scan_truncated || truncated_orders.contains(symbol);
        let (strategies, strategies_truncated) = strategy_observations(state);
        let retries = account.retries.get(symbol).copied().unwrap_or_default();
        let (place_at, cancel_at) = state.map_or((0, 0), |state| {
            (
                state
                    .backoff
                    .until
                    .max(state.submit_again_at)
                    .max(state.no_fill.as_ref().map_or(0, |last| last.retry_at)),
                state.cancel_backoff.until,
            )
        });
        let decision = state.and_then(|state| state.last_message.as_ref());
        let reconciliation = reconciliation(
            state,
            observed_position,
            orders_stream.state,
            orders.iter().any(|order| order.unconfirmed) || orders_truncated,
        );
        contracts.push(ContractObservation {
            symbol: symbol.to_owned(),
            quote_currency: rule.map(|rule| rule.quote_currency),
            target_contracts: state
                .filter(|state| (1..=MAX_TARGET_SUM_STRATEGIES).contains(&state.targets.len()))
                .map(|state| state.target().to_string()),
            position,
            strategies,
            unallocated_contracts: state
                .and_then(|state| state.ledger.positions().get(CQG_UNALLOCATED))
                .copied()
                .unwrap_or_default(),
            strategies_truncated,
            orders,
            orders_truncated,
            decision_code: decision.map(|decision| decision.code.to_owned()),
            decision_reason: decision.map(|decision| {
                let reason = &decision.reason;
                reason[..reason.floor_char_boundary(MAX_REASON_BYTES)].to_owned()
            }),
            decision_us: decision.map(|decision| decision.logged_us),
            place_backoff_ms: remaining_ms(place_at.max(retries[CqgAction::Place as usize]), now),
            cancel_backoff_ms: remaining_ms(
                cancel_at.max(retries[CqgAction::Cancel as usize]),
                now,
            ),
            reconciliation,
            market,
        });
    }

    let ts_ms = now / 1000;
    let mut state = ExecStrategyStateResampleEntry::from_rows(
        ts_ms,
        positions_stream.state == StreamState::Ready,
        Vec::new(),
    )?;
    state.cqg = Some(CqgExecState {
        quantity_unit: ContractUnit::Contracts,
        orders_stream,
        positions_stream,
        contracts_truncated,
        contracts,
    });
    let mut risk = funds_observation(account.funds_observation());
    let (long, short) = notionals
        .as_ref()
        .map_or((0.0, 0.0), |value| (value.long, value.short));
    risk.usd_notionals = notionals;
    let venue = venue.data_pub_slug().to_owned();
    Ok(Snapshot {
        source: Source {
            account_id: account.id,
            venue: venue.clone(),
            observed_us: now,
            publisher_epoch,
            sequence,
        },
        state,
        risk: ExecAccountRiskResampleEntry {
            ts_ms,
            venue,
            equity_usdt: 0.0,
            long_notional_usdt: long,
            short_notional_usdt: short,
            net_notional_usdt: long - short,
            gross_notional_usdt: long + short,
            leverage: 0.0,
            cqg: Some(risk),
        },
    })
}

fn admit_symbol<'a>(
    symbols: &mut BTreeSet<&'a str>,
    symbol: &'a str,
    contract_limit: usize,
) -> bool {
    if symbol.len() > MAX_TEXT_BYTES
        || (symbols.len() == contract_limit && !symbols.contains(symbol))
    {
        return false;
    }
    symbols.insert(symbol);
    true
}

fn remaining_ms(at: i64, now: i64) -> u64 {
    (at.saturating_sub(now).max(0) as u64).div_ceil(1000)
}

fn position_observation(position: CqgPosition) -> Position {
    let (state, net_contracts, observed_us) = match position {
        CqgPosition::Unknown => (PositionState::Unknown, None, None),
        CqgPosition::Stale => (PositionState::Stale, None, None),
        CqgPosition::Verified {
            net_contracts,
            observed_us,
        } => (
            PositionState::Verified,
            Some(net_contracts),
            Some(observed_us),
        ),
    };
    Position {
        state,
        net_contracts,
        observed_us,
    }
}

fn strategy_observations(state: Option<&super::Contract>) -> (Vec<StrategyLots>, bool) {
    let Some(state) = state else {
        return (Vec::new(), false);
    };
    let ledger = state.ledger.positions();
    let mut rows = Vec::new();
    let mut truncated = false;
    for name in state.targets.keys().chain(
        ledger
            .keys()
            .filter(|name| !state.targets.contains_key(*name)),
    ) {
        if name == CQG_UNALLOCATED {
            continue;
        }
        if name.len() > MAX_TEXT_BYTES || rows.len() == MAX_STRATEGIES {
            truncated = true;
            break;
        }
        rows.push(StrategyLots {
            strategy: name.clone(),
            target_contracts: state.targets.get(name).copied(),
            ledger_contracts: ledger.get(name).copied().unwrap_or_default(),
        });
    }
    (rows, truncated)
}

fn order_observations(
    account: &CqgAccount,
    state: Option<&super::Contract>,
    known: Vec<&KnownOrder>,
) -> (Vec<OrderObservation>, bool) {
    let mut rows = BTreeMap::new();
    let local_orders = state.into_iter().flat_map(|state| {
        state
            .pending_orders
            .iter()
            .take(MAX_ORDERS + 1)
            .filter_map(|id| Some((id, state.orders.get(id)?)))
    });
    for (id, local) in local_orders {
        let exchange = local.fills.public_id.and_then(|id| account.known_order(id));
        rows.insert(
            (false, *id),
            OrderObservation {
                client_id: Some(id.to_string()),
                public_id: local.fills.public_id.map(|id| id.to_string()),
                side: local.fills.side.as_str().to_owned(),
                potential_contracts: exchange.map_or_else(
                    || local.fills.qty.saturating_sub(local.fills.filled),
                    |order| order.potential_qty,
                ),
                status: exchange
                    .map_or("pending_confirmation", |order| order.status.as_str())
                    .to_owned(),
                unconfirmed: exchange
                    .is_none_or(|order| order.reconciling || order.status.is_finished())
                    || local.fills.incomplete
                    || local.terminal.is_some(),
            },
        );
    }
    for order in known {
        let id = order.identity.client_order_id;
        let key = if id == 0 {
            (true, order.identity.public_order_id)
        } else {
            (false, id)
        };
        rows.entry(key).or_insert_with(|| OrderObservation {
            client_id: (id != 0).then(|| id.to_string()),
            public_id: Some(order.identity.public_order_id.to_string()),
            side: order.side.as_str().to_owned(),
            potential_contracts: order.potential_qty,
            status: order.status.as_str().to_owned(),
            unconfirmed: order.reconciling || order.status.is_finished(),
        });
    }
    let truncated = rows.len() > MAX_ORDERS;
    (rows.into_values().take(MAX_ORDERS).collect(), truncated)
}

fn reconciliation(
    state: Option<&super::Contract>,
    observation: CqgPosition,
    orders: StreamState,
    unconfirmed: bool,
) -> Reconciliation {
    let Some(state) = state else {
        return Reconciliation::AwaitingBaseline;
    };
    if state.ledger_fault {
        Reconciliation::LedgerFault
    } else if orders != StreamState::Ready {
        Reconciliation::AwaitingStreams
    } else if !matches!(observation, CqgPosition::Verified { .. }) {
        Reconciliation::AwaitingPosition
    } else if state.position.mismatch {
        Reconciliation::Mismatch
    } else if unconfirmed || !state.before_baseline.is_empty() {
        Reconciliation::AwaitingOrderFacts
    } else if state.position.net.is_none() {
        Reconciliation::AwaitingBaseline
    } else if state.position.recovery
        || !state.position.pending.is_empty()
        || matches!(observation, CqgPosition::Verified { observed_us, .. }
            if observed_us < state.reconcile_after_us)
    {
        Reconciliation::AwaitingPositionUpdate
    } else {
        Reconciliation::Reconciled
    }
}

fn market_observation(
    venue: TradingVenue,
    symbol: &str,
    rule: Option<&CqgMarketRule>,
    slippage: u32,
    now: i64,
) -> (Option<MarketObservation>, Option<f64>) {
    let market = MktChannel::instance();
    let Some(control) = market.cqg_market_state(symbol, venue) else {
        return (None, None);
    };
    let deadline = market.cqg_quote_deadline_us(symbol, venue);
    let quote = market.get_quote(symbol, venue).filter(|quote| {
        deadline.is_some_and(|at| at > now)
            && rule.is_some_and(|rule| {
                control
                    .correct_price_scale
                    .and_then(|scale| PriceScale::new(scale).ok())
                    == Some(rule.prices.scale())
                    && rule.prices.exact_tick(quote.bid).is_ok()
                    && rule.prices.exact_tick(quote.ask).is_ok()
                    && quote.bid <= quote.ask
            })
    });
    let valuation = quote.map(|quote| quote.bid.midpoint(quote.ask));
    let bbo_usable = control.can_place()
        && rule.zip(quote).is_some_and(|(rule, quote)| {
            if !rule.is_tradable(now) {
                return false;
            }
            let Ok(band) = rule.active_price_band(now) else {
                return false;
            };
            [Side::Buy, Side::Sell].into_iter().any(|side| {
                super::risk::marketable_limit(rule, quote, side, slippage, band.lower, band.upper)
                    .is_ok()
            })
        });
    (
        Some(MarketObservation {
            epoch: control.epoch,
            generation: control.generation,
            rules_generation: control.rules_generation,
            actions_known: control.actions_known,
            actions_allowed: control.actions_allowed,
            liveness_age_ms: control
                .liveness_us
                .filter(|&at| at > 0 && now >= at)
                .map(|at| (now - at) / 1000),
            liveness_deadline_us: deadline,
            bbo_usable,
        }),
        valuation,
    )
}

fn accumulate_notional(
    notionals: Option<UsdNotionals>,
    net: Option<i64>,
    rule: Option<&CqgMarketRule>,
    valuation: Option<f64>,
) -> Option<UsdNotionals> {
    let mut result = notionals?;
    let net = net?;
    if net != 0 {
        let rule = rule.filter(|rule| rule.quote_currency == "USD")?;
        let value = net.unsigned_abs() as f64 * rule.amount_multiplier * valuation?.abs();
        if net > 0 {
            result.long += value;
        } else {
            result.short += value;
        }
    }
    (result.long + result.short).is_finite().then_some(result)
}

fn funds_observation(funds: &CqgFunds) -> CqgExecRisk {
    let (funds_state, summary, funds_observed_us) = match funds {
        CqgFunds::Unknown => (FundsState::Unknown, None, None),
        CqgFunds::Stale => (FundsState::Stale, None, None),
        CqgFunds::Observed {
            summary: None,
            observed_us,
        } => (FundsState::Absent, None, Some(*observed_us)),
        CqgFunds::Observed {
            summary: Some(summary),
            observed_us,
        } => (FundsState::Observed, Some(summary), Some(*observed_us)),
    };
    let funds_currency = summary
        .and_then(|summary| summary.currency.as_deref())
        .filter(|code| code.len() <= MAX_TEXT_BYTES)
        .map(str::to_owned);
    let funds_fields: BTreeMap<_, _> = summary
        .into_iter()
        .flat_map(|summary| &summary.fields)
        .take(MAX_FUND_FIELDS)
        .map(|(&id, field)| {
            let (state, value) = match field {
                CqgSummaryField::Value(value) if value.is_finite() => {
                    (FundFieldState::Value, Some(*value))
                }
                CqgSummaryField::Cleared => (FundFieldState::Cleared, None),
                _ => (FundFieldState::Failed, None),
            };
            (id, FundField { state, value })
        })
        .collect();
    let usd_purchasing_power = (funds_currency.as_deref() == Some("USD"))
        .then(|| {
            funds_fields
                .get(&PURCHASING_POWER)
                .and_then(|field| field.value)
        })
        .flatten();
    CqgExecRisk {
        funds_state,
        funds_observed_us,
        funds_currency,
        funds_fields,
        funds_fields_truncated: summary
            .is_some_and(|summary| summary.fields.len() > MAX_FUND_FIELDS),
        usd_purchasing_power,
        usd_notionals: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cqg_observation_budget_reduces_contracts_and_marks_partial_snapshots() {
        assert_eq!(
            next_contract_limit(
                MAX_CONTRACTS,
                120,
                OBSERVATION_BUDGET + Duration::from_micros(1)
            ),
            60
        );
        assert_eq!(next_contract_limit(60, 60, OBSERVATION_BUDGET), 60);
        assert_eq!(next_contract_limit(60, 60, OBSERVATION_BUDGET / 4), 120);
        assert_eq!(next_contract_limit(1, 1, OBSERVATION_BUDGET * 2), 1);

        CqgAccount::install_test_account();
        let mut exec = Exec::new(TradingVenue::CmeFutures, super::super::Config::default());
        exec.contracts.insert("EPH27".into(), Default::default());
        exec.contracts.insert("EPZ26".into(), Default::default());
        let captured = CqgAccount::with(|account| capture(&exec, account, 1_001_000, 1, 1, 1))
            .unwrap()
            .unwrap();
        let state = captured.state.cqg.unwrap();
        assert!(state.contracts_truncated);
        assert_eq!(state.contracts.len(), 1);
        assert_eq!(state.contracts[0].symbol, "EPH27");
        assert!(captured.risk.cqg.unwrap().usd_notionals.is_none());
    }

    #[test]
    fn cqg_observation_local_publisher_progresses_without_a_draining_subscriber() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        use tokio::{runtime::Builder, task::LocalSet};

        let dir = tempfile::Builder::new()
            .prefix("cqg-observation-ipc-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let ns = dir.path().file_name().unwrap().to_str().unwrap();
        let name = ServiceName::new(&format!("{ns}/viz_pubs/{CHANNEL}")).unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(dir.path().as_os_str().as_encoded_bytes()).unwrap(),
        );
        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let publisher = open_publisher(&node, &name).unwrap();
        assert_eq!(
            publisher.unable_to_deliver_strategy(),
            UnableToDeliverStrategy::DiscardSample
        );

        CqgAccount::install_test_account();
        let mut exec = Exec::new(TradingVenue::CmeFutures, super::super::Config::default());
        let mut contract = super::super::Contract::default();
        contract.set_target("alpha", 3);
        exec.contracts.insert("EPZ26".into(), contract);
        let frame = CqgAccount::with(|account| {
            capture(&exec, account, get_timestamp_us(), 1, 1, MAX_CONTRACTS)
        })
        .unwrap()
        .unwrap();
        assert_eq!(publish(&publisher, &frame).unwrap(), 0);
        EXEC.with(|owner| *owner.borrow_mut() = Some(exec));

        let service = node
            .service_builder(&name)
            .publish_subscribe::<[u8]>()
            .open()
            .unwrap();
        let slow = service.subscriber_builder().create().unwrap();
        let fast = service.subscriber_builder().create().unwrap();
        let thread_starts = Arc::new(AtomicUsize::new(0));
        let starts = thread_starts.clone();
        let runtime = Builder::new_current_thread()
            .enable_time()
            .on_thread_start(move || {
                starts.fetch_add(1, Ordering::Relaxed);
            })
            .build()
            .unwrap();
        LocalSet::new().block_on(&runtime, async {
            let task = spawn(publisher, Duration::from_millis(5));
            let last = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    while let Some(sample) = fast.receive().unwrap() {
                        let received = Snapshot::from_bytes(sample.payload()).unwrap();
                        if received.source.publisher_epoch == 1 {
                            continue;
                        }
                        assert_eq!(received.source.account_id, frame.source.account_id);
                        assert_eq!(received.source.venue, frame.source.venue);
                        assert_eq!(received.state.cqg, frame.state.cqg);
                        assert_eq!(received.risk.cqg, frame.risk.cqg);
                        assert_eq!(received.to_bytes().unwrap(), sample.payload());
                        if received.source.sequence >= 8 {
                            return received.source.sequence;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            let queued = Snapshot::from_bytes(slow.receive().unwrap().unwrap().payload()).unwrap();
            assert!(queued.source.sequence >= last - 1);
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        });
        assert_eq!(thread_starts.load(Ordering::Relaxed), 0);
        EXEC.with(|owner| *owner.borrow_mut() = None);
    }

    #[test]
    fn cqg_capture_keeps_net_lots_distinct_from_targets_and_the_local_ledger() {
        CqgAccount::install_test_account();
        let mut exec = Exec::new(TradingVenue::CmeFutures, super::super::Config::default());
        let mut contract = super::super::Contract::default();
        contract.set_target("alpha", -3);
        contract
            .ledger
            .apply(&[("alpha".into(), 1), (CQG_UNALLOCATED.into(), -2)])
            .unwrap();
        contract.log("EPZ26", 1_000_000, "ORDERS stream is not Ready", "");
        exec.contracts.insert("EPZ26".into(), contract);
        let captured =
            CqgAccount::with(|account| capture(&exec, account, 1_001_000, 1, 1, MAX_CONTRACTS))
                .unwrap()
                .unwrap();
        let decoded = Snapshot::from_bytes(&captured.to_bytes().unwrap()).unwrap();
        let row = &decoded.state.cqg.as_ref().unwrap().contracts[0];
        assert_eq!(row.target_contracts.as_deref(), Some("-3"));
        assert_eq!(row.position.state, PositionState::Unknown);
        assert_eq!(row.position.net_contracts, None);
        assert_eq!(row.strategies[0].ledger_contracts, 1);
        assert_eq!(row.unallocated_contracts, -2);
        assert_eq!(row.decision_code.as_deref(), Some("orders_not_ready"));
        assert_eq!(row.reconciliation, Reconciliation::AwaitingStreams);
        assert!(decoded.risk.cqg.as_ref().unwrap().usd_notionals.is_none());
    }

    #[test]
    fn cqg_capture_gates_usd_on_native_currency_and_finite_values() {
        use mkt_parsers::msg::cqg_account_msg::CqgAccountSummary;

        let observed = |currency: &str, field| CqgFunds::Observed {
            summary: Some(CqgAccountSummary {
                currency: Some(currency.to_owned()),
                fields: BTreeMap::from([(PURCHASING_POWER, field)]),
            }),
            observed_us: 1,
        };
        assert_eq!(
            funds_observation(&observed("USD", CqgSummaryField::Value(0.0))).usd_purchasing_power,
            Some(0.0)
        );
        let eur = funds_observation(&observed("EUR", CqgSummaryField::Value(30.0)));
        assert_eq!(eur.funds_fields[&PURCHASING_POWER].value, Some(30.0));
        assert_eq!(eur.usd_purchasing_power, None);
        let failed = funds_observation(&observed("USD", CqgSummaryField::Failed));
        assert_eq!(
            failed.funds_fields[&PURCHASING_POWER].state,
            FundFieldState::Failed
        );
        assert_eq!(failed.usd_purchasing_power, None);
    }
}
