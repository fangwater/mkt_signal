//! CQG Batch/taker runs one execution lane per native contract. Demand and
//! attribution remain strategy-scoped while all orders use the account net.
mod observation;
mod risk;
mod targets;

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use log::{debug, info, warn};
use mkt_parsers::msg::cqg_account_msg::CqgSummaryField;
use order_common::{
    cqg_updates::{OrderFact, Recovery, TradeFact},
    ExecutionType, Order, OrderQuantizedValue, OrderStatus, OrderType, OrderUpdate, Side,
    TradingVenue,
};
use persist_common::record_extension::{CqgExtension, RecordExtension};
use persist_common::{FillLiquidity, UnifiedOrderRecord, UNIFORM_ORDER_TYPE_INTERNAL_CROSS};
use runtime_common::{redis_client::RedisSettings, time_util::get_timestamp_us};
use trade_signal::MktChannel;
use viz_common::cqg_exec::PURCHASING_POWER;

use crate::{
    pre_trade::{
        batch_exec_config::BatchExecConfigReloader,
        cqg_account::{CqgAccount, CqgFunds, CqgOrdersReadiness, CqgPosition},
        cqg_routing::{check_retry, prepare_cancel, prepare_new_order, CqgAction},
        exec_position_ledger::{CqgContractLedger, CQG_MAX_CONTRACTS, CQG_UNALLOCATED},
        manager_market_rules::{cqg_market_rule, CqgMarketRule},
        monitor_channel::MonitorChannel,
        price_table::PriceTable,
        trade_eng_channel::CqgDispatchUncertain,
        PersistChannel, QueryEngHub, TradeEngHub,
    },
    strategy::order_query_builder::{build_cqg_orphan_fact_query, build_order_query_request},
};

use self::risk::{Config, Inputs, Market, Plan, Reservations};

const SECOND: i64 = 1_000_000;
const MAX_BACKOFF: i64 = 300 * SECOND;
const QUERY_ATTEMPTS: u32 = 6;
const CLOSED_ORDER_LIMIT: usize = 256;
const ORDER_ATTRIBUTION_LIMIT: usize = 256;
const BASELINE_FILL_LIMIT: usize = 1024;
const LOG_INTERVAL_US: i64 = 60 * SECOND;

thread_local! {
    static EXEC: RefCell<Option<Exec>> = const { RefCell::new(None) };
}

fn with_exec<R>(operation: impl FnOnce(&mut Exec) -> R) -> Option<R> {
    EXEC.with(|exec| exec.borrow_mut().as_mut().map(operation))
}

#[derive(Default)]
struct Backoff {
    delay: i64,
    until: i64,
}

impl Backoff {
    fn reject(&mut self, now: i64) {
        self.delay = (2 * self.delay).clamp(SECOND, MAX_BACKOFF);
        self.until = now.saturating_add(self.delay);
    }
}

#[derive(Clone, Default)]
struct Projection {
    net: Option<i64>,
    observed: Option<(i64, i64)>,
    pending: VecDeque<i64>,
    mismatch: bool,
    recovery: bool,
    generation: u64,
    baseline_us: i64,
    latest_fact_us: i64,
}

impl Projection {
    // The two publishers have independent sequences. A lagging position
    // must never rewind fills whose transaction time is newer than that row.
    fn observe(
        &mut self,
        position: CqgPosition,
        ready: bool,
        working: bool,
        generation: u64,
        fault: bool,
    ) -> Option<(i64, i64)> {
        let CqgPosition::Verified {
            net_contracts,
            observed_us,
        } = position
        else {
            self.recovery = self.net.is_some();
            return None;
        };
        if net_contracts.unsigned_abs() > CQG_MAX_CONTRACTS as u64 {
            self.mismatch = true;
            return None;
        }
        if !ready {
            return None;
        }
        let observation = (net_contracts, observed_us);
        let new_observation = self.observed != Some(observation);
        if self.net.is_none()
            || (!working
                && observed_us >= self.latest_fact_us
                && (fault || generation != self.generation || self.net != Some(net_contracts)))
        {
            return Some(observation);
        }
        if self.net == Some(net_contracts) {
            self.pending.clear();
            self.recovery = false;
            self.mismatch = false;
        } else if working && new_observation {
            if let Some(index) = self.pending.iter().position(|&qty| qty == net_contracts) {
                self.pending.drain(..=index);
            } else {
                self.mismatch = true;
            }
        } else if !working {
            self.mismatch = true;
        }
        self.observed = Some(observation);
        None
    }

    fn rebase(&mut self, net: i64, observed_us: i64, generation: u64) {
        self.net = Some(net);
        self.observed = Some((net, observed_us));
        self.baseline_us = self.baseline_us.max(observed_us);
        self.latest_fact_us = self.latest_fact_us.max(observed_us);
        self.generation = generation;
        self.pending.clear();
        self.mismatch = false;
        self.recovery = false;
    }

    fn apply(&mut self, signed: i64) -> Result<Option<(i64, i64)>> {
        let Some(previous) = self.net else {
            return Ok(None);
        };
        let net = previous
            .checked_add(signed)
            .context("CQG net position overflow")?;
        ensure!(
            net.unsigned_abs() <= CQG_MAX_CONTRACTS as u64,
            "CQG net exceeds exact range"
        );
        self.net = Some(net);
        self.pending.push_back(net);
        if self.pending.len() > 4096 {
            self.pending.pop_front();
        }
        // The position message can arrive ahead of the corresponding fill.
        if self.observed.is_some_and(|(observed, _)| observed == net) {
            self.pending.clear();
            self.mismatch = false;
            self.recovery = false;
        }
        Ok(Some((previous, net)))
    }

    fn risk_position(&self, observation: CqgPosition) -> Option<(i64, bool)> {
        let net = self.net?;
        match observation {
            CqgPosition::Verified { net_contracts, .. } if self.mismatch || self.recovery => {
                let safe = if net.signum() == net_contracts.signum() {
                    net.signum() * net.abs().min(net_contracts.saturating_abs())
                } else {
                    0
                };
                Some((safe, false))
            }
            CqgPosition::Verified { .. } => Some((net, true)),
            _ => Some((net, false)),
        }
    }
}

#[derive(Default)]
struct Contract {
    targets: BTreeMap<String, i64>,
    ledger: CqgContractLedger,
    position: Projection,
    orders: BTreeMap<i64, LocalOrder>,
    pending_orders: BTreeSet<i64>,
    closed: BTreeMap<i64, FillState>,
    closed_order: VecDeque<i64>,
    before_baseline: VecDeque<TradeFact>,
    backoff: Backoff,
    cancel_backoff: Backoff,
    submit_again_at: i64,
    no_fill: Option<(Decision, i64)>,
    funds_at: i64,
    spent_contracts: u64,
    last_fill_received_us: i64,
    last_message: Option<DecisionLog>,
    ledger_fault: bool,
    reconcile_after_us: i64,
}

struct DecisionLog {
    reason: String,
    code: &'static str,
    logged_us: i64,
    suppressed: u64,
}

struct LocalOrder {
    order: Order,
    fills: FillState,
    terminal: Option<(u64, bool)>,
    terminal_us: i64,
    finished_us: Option<i64>,
    query_at: i64,
    query_attempts: u32,
    cancel_at: i64,
    rejected: bool,
    decision: Option<Decision>,
}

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

#[derive(Clone)]
struct FillState {
    side: Side,
    qty: u64,
    public_id: Option<i64>,
    created_us: i64,
    filled: u64,
    incomplete: bool,
    attribution: BTreeMap<(u64, String), Vec<(String, i64)>>,
}

impl LocalOrder {
    fn new(order: Order, now: i64) -> Self {
        Self {
            fills: FillState {
                side: order.side,
                qty: order.quantity as u64,
                public_id: order.exchange_order_id,
                created_us: order.timestamp.create_t,
                filled: 0,
                incomplete: false,
                attribution: BTreeMap::new(),
            },
            order,
            terminal: None,
            terminal_us: 0,
            finished_us: None,
            query_at: now + SECOND,
            query_attempts: 0,
            cancel_at: now,
            rejected: false,
            decision: None,
        }
    }

    fn zero_fill_retry(
        &self,
        fact: &OrderFact,
        now: i64,
        retry_ms: u32,
    ) -> Option<(Decision, i64)> {
        if self.finished_us.is_none()
            || fact.filled != 0
            || self.rejected
            || !matches!(
                fact.execution,
                ExecutionType::Canceled | ExecutionType::Expired
            )
        {
            return None;
        }
        Some((self.decision?, now + i64::from(retry_ms) * 1000))
    }

    fn finish_if_complete(&mut self, now: i64) {
        self.finished_us = (self.terminal == Some((self.fills.filled, true)))
            .then(|| self.finished_us.unwrap_or(now));
    }
}

impl Contract {
    fn target(&self) -> i128 {
        self.targets.values().map(|&qty| i128::from(qty)).sum()
    }

    fn set_target(&mut self, name: &str, qty: i64) -> bool {
        self.targets.insert(name.to_owned(), qty) != Some(qty)
    }

    fn reset_backoff(&mut self) {
        self.backoff = Backoff::default();
        self.cancel_backoff = Backoff::default();
    }

    fn log(&mut self, symbol: &str, now: i64, reason: &str, context: impl std::fmt::Display) {
        let suppressed = if let Some(last) = &mut self.last_message {
            if last.reason == reason && now.saturating_sub(last.logged_us) < LOG_INTERVAL_US {
                last.suppressed = last.suppressed.saturating_add(1);
                return;
            }
            last.suppressed
        } else {
            0
        };
        let target = self.target();
        let position = self.position.net;
        let delta = position.map(|position| target - i128::from(position));
        let code = decision_reason_code(reason);
        info!("CQG Batch decision symbol={symbol} target={target} position={position:?} delta={delta:?} reason_code={code} reason={reason} {context} suppressed={suppressed}");
        self.last_message = Some(DecisionLog {
            reason: reason.to_owned(),
            code,
            logged_us: now,
            suppressed: 0,
        });
    }

    fn observe_position(
        &mut self,
        symbol: &str,
        observation: CqgPosition,
        ready: bool,
        unsettled: bool,
        generation: u64,
    ) -> bool {
        let old_mismatch = self.position.mismatch;
        let awaiting_terminal_position = matches!(observation, CqgPosition::Verified { observed_us, .. }
            if observed_us < self.reconcile_after_us);
        if let Some((net, observed_us)) = self.position.observe(
            observation,
            ready,
            unsettled || awaiting_terminal_position,
            generation,
            self.ledger_fault,
        ) {
            let previous = self.ledger.net();
            if let Err(error) = self.ledger.reconcile(net) {
                self.ledger_fault = true;
                warn!("CQG position reconciliation failed symbol={symbol} ledger={previous} account={net} error={error:#}");
                return false;
            }
            if self.ledger_fault || self.position.net.is_some_and(|old| old != net) {
                warn!("CQG position reconciled symbol={symbol} ledger_before={previous} account={net} observation_us={observed_us} attribution={CQG_UNALLOCATED}");
            } else if previous != i128::from(net) {
                info!("CQG position baseline symbol={symbol} ledger_before={previous} account={net} observation_us={observed_us}");
            }
            if let Some(previous) = self.position.net {
                let growth = position_growth(previous, net);
                if growth > 0 {
                    self.spent_contracts = self.spent_contracts.saturating_add(growth);
                    self.last_fill_received_us = self.last_fill_received_us.max(observed_us);
                }
            }
            self.position.rebase(net, observed_us, generation);
            self.ledger_fault = false;
            self.reconcile_after_us = 0;
            return previous != i128::from(net);
        }
        if old_mismatch != self.position.mismatch {
            warn!("CQG position reconciliation symbol={symbol} mismatch={} expected={:?} observed={observation:?}", self.position.mismatch, self.position.net);
        }
        false
    }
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

struct Exec {
    venue: TradingVenue,
    config: Config,
    contracts: BTreeMap<String, Contract>,
    revisions: BTreeMap<String, i64>,
    generation: u64,
    saved: u64,
    persistence_error: Option<String>,
}

impl Exec {
    fn new(venue: TradingVenue, config: Config) -> Self {
        Self {
            venue,
            config,
            contracts: BTreeMap::new(),
            revisions: BTreeMap::new(),
            generation: 0,
            saved: 0,
            persistence_error: None,
        }
    }

    fn retain_evidence(&mut self, result: std::result::Result<(), String>) {
        if let Err(error) = result {
            if self.persistence_error.is_none() {
                log::error!("CQG evidence publication failed: {error}");
                self.persistence_error = Some(error);
            }
        }
    }

    fn import_targets(&mut self, documents: Vec<(String, Option<i64>, BTreeMap<String, i64>)>) {
        let mut prior_nets = BTreeMap::new();
        for (name, revision, targets) in documents {
            if revision
                .zip(self.revisions.get(&name))
                .is_some_and(|(next, &old)| next < old)
            {
                warn!(
                    "CQG ignored out-of-order Manager target strategy={name} revision={revision:?}"
                );
                continue;
            }
            if let Some(revision) = revision {
                self.revisions.insert(name.clone(), revision);
            }
            for (symbol, qty) in targets {
                let contract = self.contracts.entry(symbol.clone()).or_default();
                prior_nets
                    .entry(symbol.clone())
                    .or_insert_with(|| contract.target());
                if contract.set_target(&name, qty) {
                    info!("CQG standing target strategy={name} symbol={symbol} qty={qty} revision={revision:?}");
                }
            }
        }
        for (symbol, prior) in prior_nets {
            let contract = self
                .contracts
                .get_mut(&symbol)
                .expect("contract was inserted");
            if contract.target() != prior {
                contract.no_fill = None;
                contract.reset_backoff();
            }
        }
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
    fn check_evidence(&self) -> Result<()> {
        if let Some(error) = &self.persistence_error {
            anyhow::bail!("CQG evidence publication failed: {error}");
        }
        Ok(())
    }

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

#[derive(Clone, Copy)]
struct Round<'a> {
    venue: TradingVenue,
    symbol: &'a str,
    now: i64,
    observation: CqgPosition,
    ready: bool,
    reserved: Reservations,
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
            ledger_changed =
                self.cross(round, PriceTable::cqg_mark(symbol, venue), publish_record)?;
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
        if let Err(error) = self.send(venue, symbol, now, &plan, step) {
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

    fn execution_position(&self, round: Round<'_>) -> Result<(i64, bool)> {
        ensure!(round.ready, "ORDERS stream is not Ready");
        let (position, verified) = self
            .position
            .risk_position(round.observation)
            .context("no verified position baseline")?;
        Ok((position, verified && !self.ledger_fault))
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
            self.no_fill.is_none_or(|(decision, retry_at)| decision
                != Decision::new(self.target(), &plan)
                || round.now >= retry_at),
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

    fn send(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        now: i64,
        plan: &Plan,
        qty_step: u64,
    ) -> Result<()> {
        let manager = MonitorChannel::instance().order_manager();
        // The deployment prefix identifies the source across processes. Use a
        // random positive 63-bit ID, independent of wall-clock corrections or strategy reload.
        let mut id = new_id();
        while self.orders.contains_key(&id) || manager.borrow().get(id).is_some() {
            id = new_id();
        }
        let mut order = Order::new(
            venue,
            id,
            OrderType::Limit,
            symbol.to_owned(),
            plan.side,
            plan.qty as f64,
            plan.price,
            plan.native_close,
            1.0,
            None,
            false,
        );
        order.set_create_time(now);
        order.set_quantity_qv(OrderQuantizedValue::new(
            qty_step as i64,
            0,
            (plan.qty / qty_step) as i64,
        ));
        let request = prepare_new_order(&order, now, plan.valid_until_us)?;
        manager.borrow_mut().insert(order.clone());
        if let Err(error) =
            TradeEngHub::publish_prepared_order_request_for_venue(id, venue, &request)
        {
            if error.downcast_ref::<CqgDispatchUncertain>().is_none() {
                manager.borrow_mut().remove(id);
                return Err(error);
            }
            warn!("CQG FAK delivery unconfirmed symbol={symbol} client_id={id} error={error:#}");
        }
        let mut local = LocalOrder::new(order, now);
        local.decision = Some(Decision::new(self.target(), plan));
        self.orders.insert(id, local);
        self.pending_orders.insert(id);
        info!("CQG FAK dispatched venue={venue:?} symbol={symbol} client_id={id} target={} qty={} side={:?} price={}", self.target(), plan.qty, plan.side, plan.price);
        Ok(())
    }

    fn archive(&mut self, id: i64) {
        if let Some(local) = self.orders.remove(&id) {
            self.pending_orders.remove(&id);
            self.closed_order.retain(|key| *key != id);
            self.closed_order.push_back(id);
            self.closed.insert(id, local.fills);
            if self.closed_order.len() > CLOSED_ORDER_LIMIT {
                if let Some(old) = self.closed_order.pop_front() {
                    self.closed.remove(&old);
                }
            }
        }
    }

    fn escalate_terminal_queries(&mut self, symbol: &str, now: i64) -> Vec<i64> {
        let exhausted: Vec<_> = self
            .pending_orders
            .iter()
            .copied()
            .filter(|id| {
                self.orders.get(id).is_some_and(|local| {
                    local.terminal.is_some()
                        && local.query_attempts >= QUERY_ATTEMPTS
                        && now >= local.query_at
                })
            })
            .collect();
        for &id in &exhausted {
            self.ledger_fault = true;
            if let Some(local) = self.orders.get_mut(&id) {
                local.fills.incomplete = true;
                self.reconcile_after_us = self.reconcile_after_us.max(local.terminal_us);
            }
            self.archive(id);
            warn!("CQG terminal query budget exhausted symbol={symbol} client_id={id}; reconciling to verified account position");
        }
        exhausted
    }

    fn manage_orders(&mut self, venue: TradingVenue, symbol: &str, now: i64) {
        let target = self.target();
        let position = self.position.net;
        for id in self.escalate_terminal_queries(symbol, now) {
            crate::pre_trade::cqg_routing::on_order_terminal(id);
            MonitorChannel::instance()
                .order_manager()
                .borrow_mut()
                .remove(id);
        }
        for &id in &self.pending_orders {
            let Some(local) = self.orders.get_mut(&id) else {
                continue;
            };
            let cancel_needed = position.is_some_and(|net| {
                let gap = target - i128::from(net);
                let remaining = local.order.quantity as u64
                    - local.fills.filled.min(local.order.quantity as u64);
                if local.order.side.is_buy() {
                    gap < i128::from(remaining)
                } else {
                    gap > -i128::from(remaining)
                }
            });
            if cancel_needed
                && local.terminal.is_none()
                && now >= local.cancel_at.max(self.cancel_backoff.until)
                && local.order.exchange_order_id.is_some()
            {
                local.cancel_at = now + SECOND;
                let cancelled = prepare_cancel(&local.order, now).and_then(|request| {
                    TradeEngHub::publish_prepared_order_request_for_venue(id, venue, &request)
                });
                match cancelled {
                    Ok(()) => {
                        local.query_attempts = 0;
                        local.query_at = now + SECOND;
                        info!("CQG cancellation dispatched symbol={symbol} client_id={id} target={target} position={position:?}");
                    }
                    Err(error) if error.downcast_ref::<CqgDispatchUncertain>().is_some() => {
                        local.query_attempts = 0;
                        local.query_at = now + SECOND;
                        warn!("CQG cancellation delivery unconfirmed symbol={symbol} client_id={id} error={error:#}");
                    }
                    Err(error) => debug!(
                        "CQG cancellation deferred symbol={symbol} client_id={id} error={error:#}"
                    ),
                }
            }
            if now >= local.query_at
                && local.query_attempts >= QUERY_ATTEMPTS
                && local.terminal.is_none()
            {
                // Unknown working risk cannot be released by the clock. Reconcile
                // at the capped interval while the venue outcome is unavailable.
                self.ledger_fault = true;
            }
            if now >= local.query_at {
                let follow_up = local.query_attempts >= QUERY_ATTEMPTS;
                if follow_up {
                    local.query_at = now + MAX_BACKOFF;
                } else {
                    local.query_attempts += 1;
                    local.query_at = now + (SECOND << local.query_attempts);
                }
                let query = if local.terminal.is_some() {
                    build_cqg_orphan_fact_query(&local.order)
                } else {
                    build_order_query_request(&local.order, id, id)
                }
                .map_err(anyhow::Error::msg)
                .and_then(|(exchange, request)| {
                    QueryEngHub::publish_query_request(&exchange, &request)
                });
                if let Err(error) = query {
                    warn!("CQG fact query deferred symbol={symbol} client_id={id} attempt={} error={error:#}", local.query_attempts);
                }
                if !follow_up && local.query_attempts == QUERY_ATTEMPTS {
                    warn!("CQG FAK still unresolved after query budget symbol={symbol} client_id={id} filled={} terminal={:?}; retaining worst-case order reservation", local.fills.filled, local.terminal);
                }
            }
        }
    }

    fn strategy_targets(&self) -> Vec<(String, i64)> {
        self.targets
            .iter()
            .map(|(name, &qty)| (name.clone(), qty))
            .collect()
    }

    fn cross(
        &mut self,
        round: Round<'_>,
        mid: Option<(f64, i64)>,
        mut publish: impl FnMut(UnifiedOrderRecord) -> std::result::Result<(), String>,
    ) -> Result<bool> {
        let Some((mid, market_us)) = mid else {
            return Ok(false);
        };
        if !self
            .execution_position(round)
            .is_ok_and(|(_, verified)| verified)
        {
            return Ok(false);
        }
        let Round {
            venue, symbol, now, ..
        } = round;
        let targets = self.strategy_targets();
        let transfers = match self.ledger.cross(symbol, &targets) {
            Ok(transfers) => transfers,
            Err(error) => {
                self.ledger_fault = true;
                warn!("CQG internal cross needs reconciliation symbol={symbol} error={error:#}");
                return Ok(false);
            }
        };
        for transfer in &transfers {
            let mut remaining = transfer.lots;
            while remaining > 0 {
                let qty = remaining.min(CQG_MAX_CONTRACTS);
                for (strategy, side) in
                    [(&transfer.buyer, Side::Buy), (&transfer.seller, Side::Sell)]
                {
                    let mut row = record(venue, symbol, new_id(), now, now, side, mid);
                    row.mkt_ts = market_us;
                    row.ttype = UNIFORM_ORDER_TYPE_INTERNAL_CROSS;
                    row.amount_init = qty as f64;
                    row.amount_update = qty as f64;
                    row.status = OrderStatus::Filled.to_u8();
                    row.from_key = strategy_key(strategy);
                    publish(row).map_err(EvidenceError)?;
                }
                remaining -= qty;
            }
            info!("CQG internal cross symbol={symbol} buy={} sell={} qty={} mid={mid} market_us={market_us}", transfer.buyer, transfer.seller, transfer.lots);
        }
        Ok(!transfers.is_empty())
    }
}

#[derive(Debug)]
struct EvidenceError(String);

impl std::fmt::Display for EvidenceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for EvidenceError {}

fn new_id() -> i64 {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    // The final 8 bytes include 62 random bits. Keep the public ID positive.
    (i64::from_be_bytes(bytes[8..].try_into().expect("UUID tail has eight bytes")) & i64::MAX)
        .max(1)
}

fn strategy_key(name: &str) -> Vec<u8> {
    BatchExecConfigReloader::redis_key(name).into_bytes()
}

fn record(
    venue: TradingVenue,
    symbol: &str,
    client_id: i64,
    event_us: i64,
    received_us: i64,
    side: Side,
    price: f64,
) -> UnifiedOrderRecord {
    UnifiedOrderRecord {
        symbol_len: 0,
        symbol: symbol.as_bytes().to_vec(),
        create_ts: 0,
        update_ts: event_us,
        signal_ts: 0,
        submit_ts: 0,
        local_ts: received_us,
        mkt_ts: 0,
        client_order_id: client_id,
        venue: venue.to_u8(),
        ttype: 0,
        side: side.to_u8(),
        price,
        price_offset: 0.0,
        amount_init: 0.0,
        amount_update: 0.0,
        status: 0,
        from_key_len: 0,
        from_key: Vec::new(),
        signal_bbo: None,
        fill_liquidity: FillLiquidity::Unknown,
        extension: None,
    }
}

fn publish_record(mut record: UnifiedOrderRecord) -> std::result::Result<(), String> {
    if record.extension.is_none() {
        record.extension = Some(local_order_extension(None)?);
    }
    record.refresh_lengths();
    PersistChannel::with(|channel| channel.try_publish_uniform_order(&record))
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
                publish_record(row)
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

    fn lifecycle(&mut self, fact: &OrderFact) {
        let identity = &fact.identity;
        let symbol = &identity.symbol;
        let id = identity.client_order_id;
        if !self.check_order_scope(id, symbol) {
            return;
        }
        let state = self.contracts.entry(symbol.clone()).or_default();
        let now = get_timestamp_us();
        let closed = state.closed.get(&id);
        let identity_matches = state
            .orders
            .get(&id)
            .map(|local| &local.fills)
            .or(closed)
            .is_none_or(|fills| fills.matches(fact.side, identity.public_order_id));
        if !identity_matches {
            state.ledger_fault = true;
            warn!("CQG lifecycle identity disagrees with local intent symbol={symbol} client_id={id} public_id={}", identity.public_order_id);
            return;
        }
        if !fact.status.is_finished() {
            if let Some(fills) = state.closed.remove(&id) {
                state.closed_order.retain(|key| *key != id);
                let mut order = Order::new(
                    self.venue,
                    id,
                    fact.order_type,
                    symbol.clone(),
                    fact.side,
                    fills.qty as f64,
                    fact.price,
                    false,
                    1.0,
                    None,
                    false,
                );
                order.set_create_time(fills.created_us);
                order.cumulative_filled_quantity = fills.filled as f64;
                let mut local = LocalOrder::new(order, now);
                local.fills = fills;
                state.orders.insert(id, local);
            }
        }
        if let Some(local) = state.orders.get_mut(&id) {
            local.fills.public_id = Some(identity.public_order_id);
            local.order.set_exchange_order_id(identity.public_order_id);
            if let Some(status) = order_common::OrderManager::map_update_status(fact.status) {
                if !status.is_terminal() {
                    local.order.status = status;
                }
            }
            if fact.status.is_finished() {
                local.terminal = Some((fact.filled, !fact.reconciling));
                local.terminal_us = fact.event_us;
                local.finish_if_complete(now);
                if local.finished_us.is_none() {
                    warn!("CQG terminal awaits factual fills symbol={symbol} client_id={id} confirmed={} expected={} reconciling={}", local.fills.filled, fact.filled, fact.reconciling);
                }
                crate::pre_trade::cqg_routing::on_order_terminal(id);
            } else if local.terminal.take().is_some() {
                local.finished_us = None;
                local.terminal_us = 0;
                local.query_at = now + SECOND;
                local.query_attempts = 0;
            }
            if let Some(retry) =
                local.zero_fill_retry(fact, now, self.config.limits(symbol).retry_interval_ms)
            {
                state.no_fill = Some(retry);
            }
            if fact.execution == ExecutionType::Rejected && !local.rejected {
                local.rejected = true;
                state.backoff.reject(now);
                warn!("CQG order rejected symbol={symbol} client_id={id} native_status={} retry_at_us={} delay_us={}",
                    fact.native_status, state.backoff.until, state.backoff.delay);
            }
            state.sync_order(id);
        } else if let Some(fills) = state.closed.get(&id) {
            if fact.filled != fills.filled || fact.reconciling {
                state.ledger_fault = true;
                state.reconcile_after_us = state.reconcile_after_us.max(fact.event_us);
                warn!("CQG archived terminal changed symbol={symbol} client_id={id} confirmed={} venue={}", fills.filled, fact.filled);
            }
        }
        let mut row = record(
            self.venue,
            symbol,
            id,
            fact.event_us,
            fact.received_us,
            fact.side,
            fact.price,
        );
        row.amount_init = fact.qty as f64;
        row.ttype = fact.order_type.to_u8();
        row.status = fact.status.to_u8();
        row.from_key = format!("cqg_order:{}", fact.identity.public_order_id).into_bytes();
        row.extension = Some(RecordExtension::with_cqg(CqgExtension::from_order(fact)));
        self.retain_evidence(publish_record(row));
    }

    fn fill(
        &mut self,
        fact: TradeFact,
        publish_trade: impl FnOnce(&TradeFact) -> std::result::Result<(), String>,
    ) {
        // The order stream has already validated and deduplicated this account fact.
        // Persist it even when local attribution cannot yet be reconciled.
        if let Err(error) = publish_trade(&fact) {
            self.retain_evidence(Err(error));
            return;
        }
        let symbol = &fact.identity.symbol;
        if !self.check_order_scope(fact.identity.client_order_id, symbol) {
            return;
        }
        let state = self.contracts.entry(symbol.clone()).or_default();
        if state.position.net.is_none() {
            if state.before_baseline.len() < BASELINE_FILL_LIMIT {
                state.before_baseline.push_back(fact);
            } else {
                self.retain_evidence(Err(format!(
                    "CQG fill attribution buffer exhausted before position baseline for {symbol}"
                )));
            }
            return;
        }
        self.attribute_fill(fact);
    }

    fn attribute_fill(&mut self, fact: TradeFact) {
        let symbol = &fact.identity.symbol;
        let Some(allocation) = self.accept_fill(&fact) else {
            return;
        };
        self.contracts
            .get_mut(symbol)
            .expect("contract present")
            .sync_order(fact.identity.client_order_id);
        let extension = CqgExtension::from_trade(&fact);
        for (strategy, signed) in allocation {
            let mut row = record(
                self.venue,
                symbol,
                fact.identity.client_order_id,
                fact.event_us,
                fact.received_us,
                fact.side,
                fact.price,
            );
            row.amount_update = signed as f64 * if fact.side.is_buy() { 1.0 } else { -1.0 };
            row.from_key = strategy_key(&strategy);
            row.fill_liquidity = FillLiquidity::from_is_maker(fact.maker);
            row.status = OrderStatus::PartiallyFilled.to_u8();
            row.extension = Some(RecordExtension::with_cqg(extension.clone()));
            self.retain_evidence(publish_record(row));
            info!("CQG fill attributed symbol={symbol} strategy={strategy} signed_contracts={signed} price={} client_id={} fact_id={}",
                fact.price, fact.identity.client_order_id, fact.fact_id);
        }
    }
}

impl Exec {
    fn accept_fill(&mut self, fact: &TradeFact) -> Option<Vec<(String, i64)>> {
        let symbol = &fact.identity.symbol;
        if !self.check_order_scope(fact.identity.client_order_id, symbol) {
            return None;
        }
        let state = self.contracts.entry(symbol.clone()).or_default();
        match state.apply_fill(fact) {
            Ok((changes, changed)) => {
                self.generation += u64::from(changed);
                Some(changes)
            }
            Err(error) => {
                state.ledger_fault = true;
                warn!("CQG fill held for reconciliation symbol={symbol} client_id={} fact_id={} error={error:#}", fact.identity.client_order_id, fact.fact_id);
                None
            }
        }
    }

    fn check_order_scope(&mut self, id: i64, symbol: &str) -> bool {
        if id <= 0
            || self.contracts.get(symbol).is_some_and(|state| {
                state.orders.contains_key(&id) || state.closed.contains_key(&id)
            })
        {
            return true;
        }
        if let Some((owner, state)) = self
            .contracts
            .iter_mut()
            .find(|(_, state)| state.orders.contains_key(&id) || state.closed.contains_key(&id))
        {
            state.ledger_fault = true;
            warn!("CQG fact identity disagrees with local contract client_id={id} symbol={symbol} expected={owner}");
            return false;
        }
        true
    }
}

impl FillState {
    fn matches(&self, side: Side, public_id: i64) -> bool {
        self.side == side && self.public_id.is_none_or(|existing| existing == public_id)
    }
}

impl Contract {
    fn sync_order(&mut self, id: i64) {
        let Some(local) = self.orders.get(&id) else {
            return;
        };
        let manager = MonitorChannel::instance().order_manager();
        if local.finished_us.is_none() {
            self.pending_orders.insert(id);
            manager.borrow_mut().insert(local.order.clone());
        } else {
            manager.borrow_mut().remove(id);
            self.archive(id);
        }
    }

    fn apply_fill(&mut self, fact: &TradeFact) -> Result<(Vec<(String, i64)>, bool)> {
        let signed = signed_fill(fact);
        let id = fact.identity.client_order_id;
        let mut fills = self
            .orders
            .get(&id)
            .map(|local| local.fills.clone())
            .or_else(|| self.closed.get(&id).cloned());
        if let Some(fills) = &fills {
            ensure!(
                fills.matches(fact.side, fact.identity.public_order_id),
                "CQG fill does not match local intent"
            );
            ensure!(
                (fills.incomplete
                    || i128::from(fills.filled) + i128::from(fact.delta)
                        == i128::from(fact.filled))
                    && fact.filled <= fills.qty,
                "CQG fills and cumulative quantity disagree"
            );
        }
        let mut projection = self.position.clone();
        let mut ledger = self.ledger.clone();
        let covered = fact.event_us <= projection.baseline_us;
        let unallocated = || vec![(CQG_UNALLOCATED.to_owned(), signed)];
        let changes = if covered || fills.is_none() {
            if !covered {
                ledger.apply(&unallocated())?;
            }
            unallocated()
        } else if let Some(original) = fact.reversal_trans_id {
            let key = (original, fact.trade_id.clone());
            let original = fills
                .as_mut()
                .and_then(|fills| fills.attribution.remove(&key));
            let changes = if let Some(original) = original {
                ensure!(
                    original
                        .iter()
                        .map(|(_, qty)| i128::from(*qty))
                        .sum::<i128>()
                        == -i128::from(signed),
                    "CQG reversal quantity disagrees with original attribution"
                );
                original
                    .into_iter()
                    .map(|(name, qty)| (name, -qty))
                    .collect()
            } else {
                // A bounded cache may no longer hold the original assignment.
                unallocated()
            };
            ledger.apply(&changes)?;
            changes
        } else {
            ledger.allocate(&fact.identity.symbol, signed, &self.strategy_targets())?
        };

        let growth = if covered {
            0
        } else {
            let (previous, net) = projection
                .apply(signed)?
                .context("CQG fill awaits position baseline")?;
            ensure!(
                ledger.net() == i128::from(net),
                "CQG fill would diverge from projected account net"
            );
            projection.latest_fact_us = projection.latest_fact_us.max(fact.event_us);
            position_growth(previous, net)
        };

        self.position = projection;
        self.ledger = ledger;
        self.last_fill_received_us = self.last_fill_received_us.max(fact.received_us);
        self.spent_contracts = self.spent_contracts.saturating_add(growth);
        if let Some(mut fills) = fills {
            if fact.delta > 0 {
                self.reset_backoff();
                fills
                    .attribution
                    .insert((fact.trans_id, fact.trade_id.clone()), changes.clone());
                if fills.attribution.len() > ORDER_ATTRIBUTION_LIMIT {
                    fills.attribution.pop_first();
                }
            }
            fills.public_id = Some(fact.identity.public_order_id);
            fills.filled = fact.filled;
            if let Some(local) = self.orders.get_mut(&id) {
                local.fills = fills;
                local
                    .order
                    .set_exchange_order_id(fact.identity.public_order_id);
                local.order.cumulative_filled_quantity = fact.filled as f64;
                local.finish_if_complete(get_timestamp_us());
            } else {
                self.closed.insert(id, fills);
            }
        }
        Ok((changes, !covered))
    }
}

fn position_growth(previous: i64, net: i64) -> u64 {
    if previous.signum() == net.signum() {
        net.unsigned_abs().saturating_sub(previous.unsigned_abs())
    } else {
        net.unsigned_abs()
    }
}

fn signed_fill(fact: &TradeFact) -> i64 {
    if fact.side.is_buy() {
        fact.delta
    } else {
        -fact.delta
    }
}

#[cfg(test)]
mod tests;
