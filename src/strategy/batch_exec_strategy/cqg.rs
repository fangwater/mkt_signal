//! CQG Batch/taker: what to send next, on the shared `lot_exec` lanes, one per
//! native contract.
mod observation;
mod risk;
mod targets;

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use log::{info, warn};
use mkt_parsers::msg::cqg_account_msg::CqgSummaryField;
use order_common::{
    cqg_updates::{OrderFact, Recovery, TradeFact},
    Order, OrderUpdate, Side, TradingVenue,
};
use persist_common::{
    record_extension::{CqgExtension, RecordExtension},
    UnifiedOrderRecord,
};
use runtime_common::{redis_client::RedisSettings, time_util::get_timestamp_us};
use trade_engine::trade_request::PreparedTradeRequest;
use trade_signal::MktChannel;
use viz_common::cqg_exec::PURCHASING_POWER;

use crate::{
    pre_trade::{
        cqg_account::{CqgAccount, CqgFunds, CqgOrdersReadiness, CqgPosition},
        cqg_routing::{check_retry, prepare_cancel, prepare_new_order, CqgAction},
        exec_position_ledger::{MAX_LOTS as CQG_MAX_CONTRACTS, UNALLOCATED as CQG_UNALLOCATED},
        manager_market_rules::{cqg_market_rule, CqgMarketRule},
        monitor_channel::MonitorChannel,
        price_table::PriceTable,
        trade_eng_channel::CqgDispatchUncertain,
        PersistChannel, QueryEngHub, TradeEngHub,
    },
    strategy::order_query_builder::{build_cqg_orphan_fact_query, build_order_query_request},
};

use self::risk::{Config, Inputs, Market, Plan};
use super::lot_exec::{
    self, publish_record, record, Backend, EvidenceError, Reservations, Round, Ticket, SECOND,
};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Decision {
    target: i128,
    quote: risk::QuoteStamp,
    side: Side,
    qty: u64,
    price: u64,
}

impl Decision {
    fn new(target: i128, plan: &Plan) -> Self {
        Self {
            target,
            quote: plan.quote_stamp,
            side: plan.side,
            qty: plan.qty,
            price: plan.price.to_bits(),
        }
    }
}

thread_local! {
    static EXEC: RefCell<Option<Exec>> = const { RefCell::new(None) };
}

fn with_exec<R>(operation: impl FnOnce(&mut Exec) -> R) -> Option<R> {
    EXEC.with(|exec| exec.borrow_mut().as_mut().map(operation))
}

// The decision messages predate Viz and are also used for log suppression.
// Normalize the two messages that carry changing deadlines to stable codes.
fn decision_reason_code(reason: &str) -> &'static str {
    match reason {
        "place FAK" => "place_fak",
        "FAK IPC dispatch deferred" | "local dispatch deferred" => "dispatch_deferred",
        "ORDERS stream is not Ready" => "orders_not_ready",
        "no verified position baseline" => "position_baseline_missing",
        "local FAK still reserves outstanding quantity" => "local_order_pending",
        "target reached" => "target_reached",
        "target covered by factual position and outstanding risk" => "target_covered",
        "Manager contract rules unavailable" => "contract_rules_missing",
        "contract inactive or expired" => "contract_inactive",
        "market control unavailable" => "market_control_missing",
        "unchanged quote after FAK with no fill" => "no_fill_backoff",
        "wait for the reducing leg to settle before crossing zero" => "reducing_leg_pending",
        "verified position unavailable for expansion" => "position_not_verified",
        "unconfirmed order facts block expansion" => "order_facts_unconfirmed",
        "worst-case existing position exceeds position cap" => "position_cap",
        "margin per contract or budget unavailable" => "margin_config_missing",
        "margin and quote currencies disagree" => "margin_currency_mismatch",
        "purchasing power in quote currency unavailable" => "purchasing_power_unavailable",
        "size, position or margin cap leaves less than one order increment" => {
            "below_order_increment"
        }
        "market denies PLACE or matching" => "market_denies_place",
        "execution quote stale or unavailable" | "execution quote expired" => "quote_unavailable",
        "quote scale unavailable" | "quote and Manager price scales disagree" => {
            "quote_scale_mismatch"
        }
        "CQG confirmed price band is missing or expired"
        | "CQG price band and slippage leave no marketable tick" => "price_band_unavailable",
        message if message.starts_with("venue rejection backoff until ") => {
            "venue_rejection_backoff"
        }
        message if message.starts_with("CQG ") && message.contains(" deferred until ") => {
            "venue_rate_backoff"
        }
        _ => "decision_error",
    }
}

#[derive(Default)]
struct Cqg;

type Contract = lot_exec::Contract<Cqg>;
type Exec = lot_exec::Exec<Cqg>;

impl Backend for Cqg {
    type Config = Config;
    type Decision = Decision;
    type Request = PreparedTradeRequest;
    const LABEL: &'static str = "CQG";
    const ORDER: &'static str = "FAK";
    const ORDER_KEY: &'static str = "cqg_order";

    fn reason_code(reason: &str) -> &'static str {
        decision_reason_code(reason)
    }
    fn retry_interval_ms(config: &Config, symbol: &str) -> u32 {
        config.limits(symbol).retry_interval_ms
    }
    fn new_id() -> i64 {
        // Random, so independent of wall-clock corrections or strategy reload.
        let bytes = *uuid::Uuid::new_v4().as_bytes();
        // The final 8 bytes include 62 random bits. Keep the public ID positive.
        (i64::from_be_bytes(bytes[8..].try_into().expect("UUID tail has eight bytes")) & i64::MAX)
            .max(1)
    }
    fn prepare_order(order: &Order, now: i64, valid_until_us: i64) -> Result<PreparedTradeRequest> {
        prepare_new_order(order, now, valid_until_us)
    }
    fn prepare_cancel(order: &Order, now: i64) -> Result<PreparedTradeRequest> {
        prepare_cancel(order, now)
    }
    fn publish(id: i64, venue: TradingVenue, request: &PreparedTradeRequest) -> Result<()> {
        TradeEngHub::publish_prepared_order_request_for_venue(id, venue, request)
    }
    fn track(order: &Order) {
        let manager = MonitorChannel::instance().order_manager();
        manager.borrow_mut().insert(order.clone());
    }
    fn untrack(client_order_id: i64) {
        let manager = MonitorChannel::instance().order_manager();
        manager.borrow_mut().remove(client_order_id);
    }
    fn is_tracked(client_order_id: i64) -> bool {
        let manager = MonitorChannel::instance().order_manager();
        let manager = manager.borrow();
        manager.get(client_order_id).is_some()
    }
    fn delivery_unconfirmed(error: &anyhow::Error) -> bool {
        error.downcast_ref::<CqgDispatchUncertain>().is_some()
    }
    fn query(order: &Order, terminal: bool) -> Result<()> {
        let id = order.client_order_id;
        let (exchange, request) = if terminal {
            build_cqg_orphan_fact_query(order)
        } else {
            build_order_query_request(order, id, id)
        }
        .map_err(anyhow::Error::msg)?;
        QueryEngHub::publish_query_request(&exchange, &request)
    }
    fn on_order_terminal(client_order_id: i64) {
        crate::pre_trade::cqg_routing::on_order_terminal(client_order_id);
    }
    fn persist(record: &UnifiedOrderRecord) -> std::result::Result<(), String> {
        PersistChannel::with(|channel| channel.try_publish_uniform_order(record))
    }
    fn local_extension(
        client_order_id: Option<&str>,
    ) -> std::result::Result<Option<RecordExtension>, String> {
        local_order_extension(client_order_id).map(Some)
    }
    fn order_extension(fact: &OrderFact) -> Option<RecordExtension> {
        Some(RecordExtension::with_cqg(CqgExtension::from_order(fact)))
    }
    fn trade_extension(fact: &TradeFact) -> Option<RecordExtension> {
        Some(RecordExtension::with_cqg(CqgExtension::from_trade(fact)))
    }
}

pub async fn run(venue: TradingVenue, redis: RedisSettings, interval: Duration) -> Result<()> {
    let config = Config::load(venue)?;
    EXEC.with(|owner| *owner.borrow_mut() = Some(Exec::new(venue, config)));
    let observation_task = observation::start();
    let task = tokio::task::spawn_local(targets::reload_manager(venue, redis, interval));
    let mut task = task;
    let mut clock = tokio::time::interval(Duration::from_millis(10));
    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        tokio::select! {
            result = &mut task => break result.context("CQG Manager task exited").and_then(|result| result),
            _ = clock.tick() => {}
        }
        MonitorChannel::drain_pending_state_updates();
        TradeEngHub::drain_pending_responses();
        QueryEngHub::drain_pending_responses();
        if let Some(Err(error)) = with_exec(|exec| exec.drive(get_timestamp_us())) {
            break Err(error);
        }
    };
    task.abort();
    if let Some(observation_task) = observation_task {
        observation_task.abort();
    }
    EXEC.with(|owner| *owner.borrow_mut() = None);
    result
}

#[derive(Default)]
struct BuyingPower<'a> {
    currency: Option<&'a str>,
    remaining: Option<f64>,
    observed_us: i64,
}

impl<'a> BuyingPower<'a> {
    fn observed(funds: &'a CqgFunds) -> Self {
        let CqgFunds::Observed {
            summary: Some(summary),
            observed_us,
        } = funds
        else {
            return Self::default();
        };
        let remaining = match summary.fields.get(&PURCHASING_POWER) {
            Some(CqgSummaryField::Value(value)) if value.is_finite() && *value >= 0.0 => {
                Some(*value)
            }
            _ => None,
        };
        Self {
            currency: summary.currency.as_deref(),
            remaining,
            observed_us: *observed_us,
        }
    }

    fn available(&self, margin: &risk::Margin) -> Option<f64> {
        (self.currency == Some(margin.currency.as_str()))
            .then_some(self.remaining)
            .flatten()
    }

    fn reserve(&mut self, qty: i128, margin: Option<&risk::Margin>) {
        if qty == 0 {
            return;
        }
        // An outstanding order with no comparable margin cannot be priced
        // against this account observation. Reductions ignore buying power.
        self.remaining = margin.and_then(|margin| {
            self.available(margin)
                .map(|cash| cash - qty as f64 * margin.per_contract)
        });
    }
}

#[derive(Default)]
struct Outstanding {
    risk: Reservations,
    working: bool,
    admitted: HashSet<i64>,
    terminal_us: i64,
}

impl Exec {
    fn drive(&mut self, now: i64) -> Result<()> {
        self.check_evidence()?;
        let Some((ready, funds, positions, mut orders, generation)) = CqgAccount::with(|account| {
            let mut orders = HashMap::<String, Outstanding>::new();
            for known in account.reserved_orders() {
                let symbol = &known.identity.symbol;
                let is_terminal = known.status.is_finished();
                if is_terminal
                    && self
                        .contracts
                        .get(symbol)
                        .is_some_and(|state| state.position.baseline_us >= known.event_us)
                {
                    continue;
                }
                let entry = orders.entry(symbol.clone()).or_default();
                entry.risk.add(known.side, known.potential_qty);
                entry.risk.reconciling |= known.reconciling;
                entry.working |= !is_terminal;
                if is_terminal {
                    entry.terminal_us = entry.terminal_us.max(known.event_us);
                }
                entry.admitted.insert(known.identity.client_order_id);
            }
            let positions: BTreeMap<_, _> = account
                .position_symbols()
                .chain(self.contracts.keys().map(String::as_str))
                .map(|symbol| (symbol.to_owned(), account.position(symbol)))
                .collect();
            (
                account.orders_readiness() == CqgOrdersReadiness::Ready,
                account.funds(),
                positions,
                orders,
                account.position_generation(),
            )
        }) else {
            return Ok(());
        };

        let mut buying_power = BuyingPower::observed(&funds);
        for (symbol, &observation) in &positions {
            let contract = self.contracts.entry(symbol.clone()).or_default();
            contract.manage_orders(self.venue, symbol, now);
            let outstanding = orders.entry(symbol.clone()).or_default();
            let working = outstanding.working || !contract.pending_orders.is_empty();
            if !working
                && outstanding.terminal_us > contract.position.baseline_us
                && matches!(observation, CqgPosition::Verified { observed_us, .. }
                    if observed_us >= outstanding.terminal_us)
            {
                contract.ledger_fault = true;
            }
            let prior_baseline = contract.position.baseline_us;
            if contract.observe_position(symbol, observation, ready, working, generation) {
                self.generation += 1;
            }
            if contract.position.baseline_us > prior_baseline {
                CqgAccount::with_mut(|account| {
                    account.acknowledge_terminal_risk(symbol, contract.position.baseline_us)
                });
            }
            if contract.position.net.is_some() {
                for fact in std::mem::take(&mut contract.before_baseline) {
                    self.attribute_fill(fact);
                }
            }
            let contract = self.contracts.get_mut(symbol).expect("contract present");
            contract.reserve_buying_power(
                outstanding,
                &mut buying_power,
                self.config.margin(symbol),
            );
        }
        self.check_evidence()?;
        for (symbol, observation) in positions {
            let contract = self.contracts.get_mut(&symbol).expect("contract present");
            let reserved = orders
                .get(&symbol)
                .map_or(Reservations::default(), |orders| orders.risk);
            let round = Round {
                venue: self.venue,
                symbol: &symbol,
                now,
                observation,
                ready,
                reserved,
            };
            match contract.drive(round, &mut buying_power, &self.config) {
                Ok(changed) => self.generation += u64::from(changed),
                Err(error) => {
                    self.retain_evidence(Err(error.to_string()));
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

impl Contract {
    fn drive(
        &mut self,
        round: Round<'_>,
        funds: &mut BuyingPower<'_>,
        config: &Config,
    ) -> Result<bool> {
        let Round {
            venue,
            symbol,
            now,
            observation,
            ready,
            reserved,
        } = round;
        if self.targets.is_empty() {
            return Ok(false);
        }
        let mut ledger_changed = false;
        let decision = (|| -> Result<(Plan, u64)> {
            ledger_changed = self.cross(
                round,
                PriceTable::cqg_mark(symbol, venue),
                publish_record::<Cqg>,
            )?;
            check_retry(venue, symbol, CqgAction::Place, now)?;
            let rule = cqg_market_rule(venue, symbol);
            let market = MktChannel::instance();
            let market_state = market.cqg_market_state(symbol, venue).map(|state| Market {
                can_place: state.can_place(),
                generation: [state.epoch, state.generation, state.rules_generation],
                scale: state.correct_price_scale,
                quote: market.get_quote(symbol, venue),
                deadline: market
                    .cqg_quote_deadline_us(symbol, venue)
                    .unwrap_or_default(),
            });
            self.place_plan(round, rule.as_ref(), market_state, funds, config)
        })();
        let (plan, step) = match decision {
            Ok(plan) => plan,
            Err(error) => {
                if error.downcast_ref::<EvidenceError>().is_some() {
                    return Err(error);
                }
                let reason = error.to_string();
                self.log(
                    symbol,
                    now,
                    &reason,
                    format_args!("ready={ready} account={observation:?} reserved={reserved:?}"),
                );
                return Ok(ledger_changed);
            }
        };
        self.log(symbol, now, "place FAK", format_args!(
            "side={:?} qty={} price={} native_close={} expands={} valid_until_us={} reserved={reserved:?}",
            plan.side, plan.qty, plan.price, plan.native_close, plan.expands, plan.valid_until_us
        ));
        let ticket = Ticket {
            side: plan.side,
            qty: plan.qty,
            price: plan.price,
            reduce_only: plan.native_close,
            valid_until_us: plan.valid_until_us,
            cancel_after_us: i64::MAX,
            decision: Decision::new(self.target(), &plan),
        };
        if let Err(error) = self.send(venue, symbol, now, &ticket, step) {
            self.submit_again_at = now + SECOND;
            self.log(
                symbol,
                now,
                "FAK IPC dispatch deferred",
                format_args!("error={error:#}"),
            );
        } else if plan.expands {
            funds.reserve(i128::from(plan.qty), config.margin(symbol));
        }
        Ok(ledger_changed)
    }

    fn place_plan(
        &mut self,
        round: Round<'_>,
        rule: Option<&CqgMarketRule>,
        market: Option<Market>,
        funds: &BuyingPower<'_>,
        config: &Config,
    ) -> Result<(Plan, u64)> {
        let (position, verified) = self.execution_position(round)?;
        ensure!(
            self.pending_orders.is_empty(),
            "local FAK still reserves outstanding quantity"
        );
        ensure!(
            round.now >= self.backoff.until,
            "venue rejection backoff until {}",
            self.backoff.until
        );
        ensure!(round.now >= self.submit_again_at, "local dispatch deferred");
        ensure!(self.target() != i128::from(position), "target reached");
        let rule = rule.context("Manager contract rules unavailable")?;
        ensure!(rule.is_tradable(round.now), "contract inactive or expired");
        let market = market.context("market control unavailable")?;
        let margin = config.margin(round.symbol);
        let available_margin = margin.and_then(|margin| funds.available(margin));
        let plan = Inputs {
            target: self.target(),
            position,
            verified,
            reservations: round.reserved,
            rule,
            limits: config.limits(round.symbol),
            available_margin,
            margin,
            market,
            now: round.now,
        }
        .plan()?;
        ensure!(
            self.no_fill
                .as_ref()
                .is_none_or(|last| last.decision != Decision::new(self.target(), &plan)
                    || round.now >= last.retry_at),
            "unchanged quote after FAK with no fill"
        );
        Ok((plan, rule.trade_size_increment))
    }

    fn reserve_buying_power(
        &mut self,
        outstanding: &mut Outstanding,
        funds: &mut BuyingPower<'_>,
        margin: Option<&risk::Margin>,
    ) {
        if funds.observed_us > self.funds_at
            && funds.observed_us >= self.last_fill_received_us
            && !self.ledger_fault
            && !self.position.mismatch
            && !self.position.recovery
            && self
                .position
                .observed
                .is_some_and(|(net, _)| Some(net) == self.position.net)
        {
            self.funds_at = funds.observed_us;
            self.spent_contracts = 0;
        }
        for (id, local) in &self.orders {
            if !outstanding.admitted.contains(id)
                && local.terminal.is_none()
                && !local.order.reduce_only
            {
                outstanding.risk.add(
                    local.fills.side,
                    local.fills.qty.saturating_sub(local.fills.filled),
                );
            }
        }
        let qty = outstanding.risk.buys + outstanding.risk.sells + i128::from(self.spent_contracts);
        funds.reserve(qty, margin);
    }
}

fn local_order_extension(
    cl_order_id: Option<&str>,
) -> std::result::Result<RecordExtension, String> {
    let account_id = CqgAccount::with(|account| account.id)
        .ok_or_else(|| "CQG account unavailable for local order evidence".to_string())?;
    let mut extension = CqgExtension::default();
    extension.account_id = account_id;
    extension.cl_order_id = cl_order_id.map(str::to_owned);
    Ok(RecordExtension::with_cqg(extension))
}

pub(crate) fn order_input(input: crate::pre_trade::cqg_account::OrderInput) {
    use crate::pre_trade::cqg_account::OrderInput;
    match input {
        OrderInput::Lifecycle(fact) => {
            with_exec(|exec| exec.lifecycle(&fact));
        }
        OrderInput::Fill(fact) => {
            with_exec(|exec| {
                exec.fill(fact, |fact| {
                    PersistChannel::with(|channel| {
                        channel.try_publish_cqg_trade(fact, &CqgExtension::from_trade(fact))
                    })
                })
            });
        }
        OrderInput::Recovery(recovery) => {
            with_exec(|exec| exec.recovery(&recovery));
            crate::pre_trade::cqg_routing::apply_recovery(recovery);
        }
    }
}

pub(crate) fn local_terminal(update: &dyn OrderUpdate) -> bool {
    with_exec(|exec| {
        let Some(contract) = exec.contracts.get_mut(update.symbol()) else {
            return false;
        };
        let id = update.client_order_id();
        let Some(local) = contract.orders.get_mut(&id) else {
            return false;
        };
        if local.finished_us.is_some() || local.fills.filled != 0 {
            return true;
        }
        local.terminal = Some((0, true));
        local.finish_if_complete(get_timestamp_us());
        contract.archive(id);
        MonitorChannel::instance()
            .order_manager()
            .borrow_mut()
            .remove(id);
        exec.retain_evidence(
            local_order_extension(update.client_order_id_str()).and_then(|extension| {
                let mut row = record(
                    update.trading_venue(),
                    update.symbol(),
                    id,
                    update.event_time(),
                    get_timestamp_us(),
                    update.side(),
                    update.price(),
                );
                row.ttype = update.order_type().to_u8();
                row.amount_init = update.quantity();
                row.status = update.status().to_u8();
                row.from_key = b"cqg_local_terminal".to_vec();
                row.extension = Some(extension);
                publish_record::<Cqg>(row)
            }),
        );
        true
    })
    .unwrap_or(false)
}

pub(crate) fn action_response(
    order: &Order,
    action: CqgAction,
    rejected: bool,
    response: &dyn order_common::TradeEngineResponse,
) {
    with_exec(|exec| {
        let Some(state) = exec.contracts.get_mut(&order.symbol) else {
            return;
        };
        let Some(local) = state.orders.get_mut(&order.client_order_id) else {
            return;
        };
        let now = get_timestamp_us();
        if rejected {
            let backoff = match action {
                CqgAction::Place if !local.rejected => {
                    local.rejected = true;
                    Some(&mut state.backoff)
                }
                CqgAction::Place => None,
                CqgAction::Cancel => Some(&mut state.cancel_backoff),
            };
            if let Some(backoff) = backoff {
                backoff.reject(now);
                warn!("CQG action rejected symbol={} client_id={} action={action:?} status={} code={} retry_at_us={} delay_us={}",
                    order.symbol, order.client_order_id, response.status(), response.error_code(), backoff.until, backoff.delay);
            }
        } else if response.is_action_result_unknown() || response.status() >= 400 {
            if response.is_action_result_unknown() {
                local.query_at = local.query_at.min(now + SECOND);
            } else {
                match action {
                    CqgAction::Place => state.submit_again_at = now + SECOND,
                    CqgAction::Cancel => local.cancel_at = now + SECOND,
                }
            }
            info!("CQG action deferred symbol={} client_id={} action={action:?} status={} code={} retry_at_us={:?}",
                order.symbol, order.client_order_id, response.status(), response.error_code(), response.cqg_retry_at_us());
        }
    });
}

impl Exec {
    fn recovery(&mut self, recovery: &Recovery) {
        match recovery {
            Recovery::Ready {
                session,
                completed_us,
                ..
            } => {
                if CqgAccount::with(|account| account.orders_readiness())
                    != Some(CqgOrdersReadiness::Ready)
                {
                    return;
                }
                info!("CQG ORDERS Ready session={session} observed_us={completed_us}");
                for state in self.contracts.values_mut() {
                    for id in &state.pending_orders {
                        if let Some(order) = state.orders.get_mut(id) {
                            order.query_attempts = 0;
                            order.query_at = get_timestamp_us() + SECOND;
                        }
                    }
                }
            }
            Recovery::Loading { session, .. } => info!("CQG ORDERS Loading session={session}"),
            Recovery::Stale { session, .. } => warn!("CQG ORDERS Stale session={session}"),
            Recovery::Reconciling {
                symbol,
                cl_order_id,
                retry_at,
                ..
            } => {
                warn!("CQG reconciliation pending symbol={symbol} cl_order_id={cl_order_id} retry_at_us={retry_at}");
            }
            Recovery::Resolved {
                symbol,
                cl_order_id,
                client_order_id,
                result,
                ..
            } => {
                info!("CQG reconciliation resolved symbol={symbol} cl_order_id={cl_order_id} client_id={client_order_id} result={result}");
            }
            Recovery::LateEvidence { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests;
