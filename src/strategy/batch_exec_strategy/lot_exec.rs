//! One execution lane per symbol for whole-unit venues: contracts or shares.
//!
//! Demand and attribution are strategy-scoped, all orders use the account net.
//! Everything venue-specific is behind `Backend`; what to send next is decided
//! by the venue's module.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use anyhow::{ensure, Context, Result};
use log::{debug, info, warn};
use order_common::{
    cqg_updates::{OrderFact, TradeFact},
    ExecutionType, Order, OrderQuantizedValue, OrderStatus, OrderType, Side, TradingVenue,
};
use persist_common::record_extension::RecordExtension;
use persist_common::{FillLiquidity, UnifiedOrderRecord, UNIFORM_ORDER_TYPE_INTERNAL_CROSS};
use runtime_common::time_util::get_timestamp_us;

use crate::pre_trade::{
    batch_exec_config::BatchExecConfigReloader,
    exec_position_ledger::{ExecPositionLedger, LotLedger, MAX_LOTS, UNALLOCATED},
};

/// What the lane needs from a venue.
pub(super) trait Backend: Default {
    type Config;
    /// Everything that made an order; the same one is not repeated at once
    /// after it ended without a fill.
    type Decision: Copy + PartialEq;
    type Request;
    /// For log lines.
    const LABEL: &'static str;
    const ORDER: &'static str;
    /// `from_key` prefix of order records.
    const ORDER_KEY: &'static str;

    fn reason_code(reason: &str) -> &'static str;
    fn retry_interval_ms(config: &Self::Config, symbol: &str) -> u32;
    /// A positive ID that identifies the source across processes.
    fn new_id() -> i64;
    fn prepare_order(order: &Order, now: i64, valid_until_us: i64) -> Result<Self::Request>;
    fn prepare_cancel(order: &Order, now: i64) -> Result<Self::Request>;
    fn publish(client_order_id: i64, venue: TradingVenue, request: &Self::Request) -> Result<()>;
    /// Shows a live order to the rest of the process, or takes it away.
    fn track(order: &Order);
    fn untrack(client_order_id: i64);
    /// An ID in use anywhere in the process.
    fn is_tracked(client_order_id: i64) -> bool;
    /// Whether a failed publication may still have been delivered.
    fn delivery_unconfirmed(error: &anyhow::Error) -> bool;
    /// Asks for the order's state, or for its fills once it is `terminal`.
    fn query(order: &Order, terminal: bool) -> Result<()>;
    fn on_order_terminal(client_order_id: i64);
    fn persist(record: &UnifiedOrderRecord) -> std::result::Result<(), String>;
    fn local_extension(
        client_order_id: Option<&str>,
    ) -> std::result::Result<Option<RecordExtension>, String>;
    fn order_extension(fact: &OrderFact) -> Option<RecordExtension>;
    fn trade_extension(fact: &TradeFact) -> Option<RecordExtension>;
}

/// The account position as the venue reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountPosition {
    Unknown,
    Stale,
    Verified {
        net_contracts: i64,
        observed_us: i64,
    },
}

#[derive(Clone, Copy, Default, Debug)]
pub(super) struct Reservations {
    pub buys: i128,
    pub sells: i128,
    pub reconciling: bool,
}

impl Reservations {
    pub(super) fn add(&mut self, side: Side, qty: u64) {
        if side.is_buy() {
            self.buys += i128::from(qty);
        } else {
            self.sells += i128::from(qty);
        }
    }
}

/// An order that the venue's module decided on.
pub(super) struct Ticket<D> {
    pub(super) side: Side,
    pub(super) qty: u64,
    pub(super) price: f64,
    pub(super) reduce_only: bool,
    pub(super) valid_until_us: i64,
    /// When to cancel the rest; `i64::MAX` if the venue does that itself.
    pub(super) cancel_after_us: i64,
    pub(super) decision: D,
}

pub(super) const SECOND: i64 = 1_000_000;
pub(super) const MAX_BACKOFF: i64 = 300 * SECOND;
pub(super) const QUERY_ATTEMPTS: u32 = 6;
pub(super) const CLOSED_ORDER_LIMIT: usize = 256;
pub(super) const ORDER_ATTRIBUTION_LIMIT: usize = 256;
pub(super) const BASELINE_FILL_LIMIT: usize = 1024;
pub(super) const LOG_INTERVAL_US: i64 = 60 * SECOND;

#[derive(Default)]
pub(super) struct Backoff {
    pub(super) delay: i64,
    pub(super) until: i64,
}

impl Backoff {
    pub(super) fn reject(&mut self, now: i64) {
        self.delay = (2 * self.delay).clamp(SECOND, MAX_BACKOFF);
        self.until = now.saturating_add(self.delay);
    }
}

#[derive(Clone, Default)]
pub(super) struct Projection {
    pub(super) net: Option<i64>,
    pub(super) observed: Option<(i64, i64)>,
    pub(super) pending: VecDeque<i64>,
    pub(super) mismatch: bool,
    pub(super) recovery: bool,
    pub(super) generation: u64,
    pub(super) baseline_us: i64,
    pub(super) latest_fact_us: i64,
}

impl Projection {
    // The two publishers have independent sequences. A lagging position
    // must never rewind fills whose transaction time is newer than that row.
    pub(super) fn observe(
        &mut self,
        position: AccountPosition,
        ready: bool,
        working: bool,
        generation: u64,
        fault: bool,
    ) -> Option<(i64, i64)> {
        let AccountPosition::Verified {
            net_contracts,
            observed_us,
        } = position
        else {
            self.recovery = self.net.is_some();
            return None;
        };
        if net_contracts.unsigned_abs() > MAX_LOTS as u64 {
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

    pub(super) fn rebase(&mut self, net: i64, observed_us: i64, generation: u64) {
        self.net = Some(net);
        self.observed = Some((net, observed_us));
        self.baseline_us = self.baseline_us.max(observed_us);
        self.latest_fact_us = self.latest_fact_us.max(observed_us);
        self.generation = generation;
        self.pending.clear();
        self.mismatch = false;
        self.recovery = false;
    }

    pub(super) fn apply(&mut self, signed: i64) -> Result<Option<(i64, i64)>> {
        let Some(previous) = self.net else {
            return Ok(None);
        };
        let net = previous
            .checked_add(signed)
            .context("net position overflow")?;
        ensure!(
            net.unsigned_abs() <= MAX_LOTS as u64,
            "net exceeds exact range"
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

    pub(super) fn risk_position(&self, observation: AccountPosition) -> Option<(i64, bool)> {
        let net = self.net?;
        match observation {
            AccountPosition::Verified { net_contracts, .. } if self.mismatch || self.recovery => {
                let safe = if net.signum() == net_contracts.signum() {
                    net.signum() * net.abs().min(net_contracts.saturating_abs())
                } else {
                    0
                };
                Some((safe, false))
            }
            AccountPosition::Verified { .. } => Some((net, true)),
            _ => Some((net, false)),
        }
    }
}

#[derive(Default)]
pub(super) struct Contract<B: Backend> {
    pub(super) targets: BTreeMap<String, i64>,
    /// Added to `targets` by the venue's module.
    pub(super) adjustments: BTreeMap<String, i64>,
    pub(super) ledger: LotLedger,
    pub(super) position: Projection,
    pub(super) orders: BTreeMap<i64, LocalOrder<B>>,
    pub(super) pending_orders: BTreeSet<i64>,
    pub(super) closed: BTreeMap<i64, FillState>,
    pub(super) closed_order: VecDeque<i64>,
    pub(super) before_baseline: VecDeque<TradeFact>,
    pub(super) backoff: Backoff,
    pub(super) cancel_backoff: Backoff,
    pub(super) submit_again_at: i64,
    pub(super) no_fill: Option<NoFill<B>>,
    pub(super) funds_at: i64,
    pub(super) spent_contracts: u64,
    pub(super) last_fill_received_us: i64,
    pub(super) last_message: Option<DecisionLog>,
    pub(super) ledger_fault: bool,
    pub(super) reconcile_after_us: i64,
}

/// An order that ended without a fill, and when to repeat it.
pub(super) struct NoFill<B: Backend> {
    pub(super) decision: B::Decision,
    pub(super) retry_at: i64,
}

pub(super) struct DecisionLog {
    pub(super) reason: String,
    pub(super) code: &'static str,
    pub(super) logged_us: i64,
    pub(super) suppressed: u64,
}

pub(super) struct LocalOrder<B: Backend> {
    pub(super) order: Order,
    pub(super) fills: FillState,
    pub(super) terminal: Option<(u64, bool)>,
    pub(super) terminal_us: i64,
    pub(super) finished_us: Option<i64>,
    pub(super) query_at: i64,
    pub(super) query_attempts: u32,
    pub(super) cancel_at: i64,
    pub(super) cancel_after_us: i64,
    pub(super) rejected: bool,
    pub(super) decision: Option<B::Decision>,
}

#[derive(Clone)]
pub(super) struct FillState {
    pub(super) side: Side,
    pub(super) qty: u64,
    pub(super) public_id: Option<i64>,
    pub(super) created_us: i64,
    pub(super) filled: u64,
    pub(super) incomplete: bool,
    pub(super) attribution: BTreeMap<(u64, String), Vec<(String, i64)>>,
}

impl<B: Backend> LocalOrder<B> {
    pub(super) fn new(order: Order, now: i64) -> Self {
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
            cancel_after_us: i64::MAX,
            rejected: false,
            decision: None,
        }
    }

    pub(super) fn zero_fill_retry(
        &self,
        fact: &OrderFact,
        now: i64,
        retry_ms: u32,
    ) -> Option<NoFill<B>> {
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
        Some(NoFill {
            decision: self.decision?,
            retry_at: now + i64::from(retry_ms) * 1000,
        })
    }

    pub(super) fn finish_if_complete(&mut self, now: i64) {
        self.finished_us = (self.terminal == Some((self.fills.filled, true)))
            .then(|| self.finished_us.unwrap_or(now));
    }
}

impl<B: Backend> Contract<B> {
    pub(super) fn target(&self) -> i128 {
        let all = self.targets.values().chain(self.adjustments.values());
        all.map(|&qty| i128::from(qty)).sum()
    }

    pub(super) fn set_target(&mut self, name: &str, qty: i64) -> bool {
        self.targets.insert(name.to_owned(), qty) != Some(qty)
    }

    pub(super) fn reset_backoff(&mut self) {
        self.backoff = Backoff::default();
        self.cancel_backoff = Backoff::default();
    }

    pub(super) fn log(
        &mut self,
        symbol: &str,
        now: i64,
        reason: &str,
        context: impl std::fmt::Display,
    ) {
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
        let code = B::reason_code(reason);
        info!("{} Batch decision symbol={symbol} target={target} position={position:?} delta={delta:?} reason_code={code} reason={reason} {context} suppressed={suppressed}", B::LABEL);
        self.last_message = Some(DecisionLog {
            reason: reason.to_owned(),
            code,
            logged_us: now,
            suppressed: 0,
        });
    }

    pub(super) fn observe_position(
        &mut self,
        symbol: &str,
        observation: AccountPosition,
        ready: bool,
        unsettled: bool,
        generation: u64,
    ) -> bool {
        let old_mismatch = self.position.mismatch;
        let awaiting_terminal_position = matches!(observation, AccountPosition::Verified { observed_us, .. }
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
                warn!("{} position reconciliation failed symbol={symbol} ledger={previous} account={net} error={error:#}", B::LABEL);
                return false;
            }
            if self.ledger_fault || self.position.net.is_some_and(|old| old != net) {
                warn!("{} position reconciled symbol={symbol} ledger_before={previous} account={net} observation_us={observed_us} attribution={UNALLOCATED}", B::LABEL);
            } else if previous != i128::from(net) {
                info!("{} position baseline symbol={symbol} ledger_before={previous} account={net} observation_us={observed_us}", B::LABEL);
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
            warn!("{} position reconciliation symbol={symbol} mismatch={} expected={:?} observed={observation:?}", B::LABEL, self.position.mismatch, self.position.net);
        }
        false
    }
}

pub(super) struct Exec<B: Backend> {
    pub(super) venue: TradingVenue,
    pub(super) config: B::Config,
    pub(super) contracts: BTreeMap<String, Contract<B>>,
    pub(super) revisions: BTreeMap<String, i64>,
    pub(super) generation: u64,
    pub(super) saved: u64,
    pub(super) persistence_error: Option<String>,
}

impl<B: Backend> Exec<B> {
    pub(super) fn new(venue: TradingVenue, config: B::Config) -> Self {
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

    /// The attribution to save, when it changed since `saved`.
    pub(super) fn unsaved_ledger(&self) -> Option<(u64, ExecPositionLedger)> {
        (self.generation != self.saved).then(|| {
            let lanes = self.contracts.iter();
            let rows = lanes.map(|(symbol, lane)| (symbol.as_str(), &lane.ledger));
            let ledger = ExecPositionLedger::from_lots(rows, get_timestamp_us());
            (self.generation, ledger)
        })
    }

    pub(super) fn retain_evidence(&mut self, result: std::result::Result<(), String>) {
        if let Err(error) = result {
            if self.persistence_error.is_none() {
                log::error!("{} evidence publication failed: {error}", B::LABEL);
                self.persistence_error = Some(error);
            }
        }
    }

    pub(super) fn import_targets(
        &mut self,
        documents: Vec<(String, Option<i64>, BTreeMap<String, i64>)>,
    ) {
        let mut prior_nets = BTreeMap::new();
        for (name, revision, targets) in documents {
            if revision
                .zip(self.revisions.get(&name))
                .is_some_and(|(next, &old)| next < old)
            {
                warn!(
                    "{} ignored out-of-order Manager target strategy={name} revision={revision:?}",
                    B::LABEL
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
                    info!("{} standing target strategy={name} symbol={symbol} qty={qty} revision={revision:?}", B::LABEL);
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

impl<B: Backend> Exec<B> {
    pub(super) fn check_evidence(&self) -> Result<()> {
        if let Some(error) = &self.persistence_error {
            anyhow::bail!("{} evidence publication failed: {error}", B::LABEL);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct Round<'a> {
    pub(super) venue: TradingVenue,
    pub(super) symbol: &'a str,
    pub(super) now: i64,
    pub(super) observation: AccountPosition,
    pub(super) ready: bool,
    pub(super) reserved: Reservations,
}

impl<B: Backend> Contract<B> {
    pub(super) fn execution_position(&self, round: Round<'_>) -> Result<(i64, bool)> {
        ensure!(round.ready, "ORDERS stream is not Ready");
        let (position, verified) = self
            .position
            .risk_position(round.observation)
            .context("no verified position baseline")?;
        Ok((position, verified && !self.ledger_fault))
    }

    pub(super) fn send(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        now: i64,
        ticket: &Ticket<B::Decision>,
        qty_step: u64,
    ) -> Result<()> {
        let mut id = B::new_id();
        while self.orders.contains_key(&id) || B::is_tracked(id) {
            id = B::new_id();
        }
        let mut order = Order::new(
            venue,
            id,
            OrderType::Limit,
            symbol.to_owned(),
            ticket.side,
            ticket.qty as f64,
            ticket.price,
            ticket.reduce_only,
            1.0,
            None,
            false,
        );
        order.set_create_time(now);
        order.set_quantity_qv(OrderQuantizedValue::new(
            qty_step as i64,
            0,
            (ticket.qty / qty_step) as i64,
        ));
        let request = B::prepare_order(&order, now, ticket.valid_until_us)?;
        B::track(&order);
        if let Err(error) = B::publish(id, venue, &request) {
            if !B::delivery_unconfirmed(&error) {
                B::untrack(id);
                return Err(error);
            }
            warn!(
                "{} {} delivery unconfirmed symbol={symbol} client_id={id} error={error:#}",
                B::LABEL,
                B::ORDER
            );
        }
        let mut local = LocalOrder::new(order, now);
        local.decision = Some(ticket.decision);
        local.cancel_after_us = ticket.cancel_after_us;
        self.orders.insert(id, local);
        self.pending_orders.insert(id);
        info!("{} {} dispatched venue={venue:?} symbol={symbol} client_id={id} target={} qty={} side={:?} price={}", B::LABEL, B::ORDER, self.target(), ticket.qty, ticket.side, ticket.price);
        Ok(())
    }

    pub(super) fn archive(&mut self, id: i64) {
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

    pub(super) fn escalate_terminal_queries(&mut self, symbol: &str, now: i64) -> Vec<i64> {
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
            warn!("{} terminal query budget exhausted symbol={symbol} client_id={id}; reconciling to verified account position", B::LABEL);
        }
        exhausted
    }

    pub(super) fn manage_orders(&mut self, venue: TradingVenue, symbol: &str, now: i64) {
        let target = self.target();
        let position = self.position.net;
        for id in self.escalate_terminal_queries(symbol, now) {
            B::on_order_terminal(id);
            B::untrack(id);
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
            if (cancel_needed || now >= local.cancel_after_us)
                && local.terminal.is_none()
                && now >= local.cancel_at.max(self.cancel_backoff.until)
                && local.order.exchange_order_id.is_some()
            {
                local.cancel_at = now + SECOND;
                let cancelled = B::prepare_cancel(&local.order, now)
                    .and_then(|request| B::publish(id, venue, &request));
                match cancelled {
                    Ok(()) => {
                        local.query_attempts = 0;
                        local.query_at = now + SECOND;
                        info!("{} cancellation dispatched symbol={symbol} client_id={id} target={target} position={position:?}", B::LABEL);
                    }
                    Err(error) if B::delivery_unconfirmed(&error) => {
                        local.query_attempts = 0;
                        local.query_at = now + SECOND;
                        warn!("{} cancellation delivery unconfirmed symbol={symbol} client_id={id} error={error:#}", B::LABEL);
                    }
                    Err(error) => debug!(
                        "{} cancellation deferred symbol={symbol} client_id={id} error={error:#}",
                        B::LABEL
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
                let query = B::query(&local.order, local.terminal.is_some());
                if let Err(error) = query {
                    warn!("{} fact query deferred symbol={symbol} client_id={id} attempt={} error={error:#}", B::LABEL, local.query_attempts);
                }
                if !follow_up && local.query_attempts == QUERY_ATTEMPTS {
                    warn!("{} {} still unresolved after query budget symbol={symbol} client_id={id} filled={} terminal={:?}; retaining worst-case order reservation", B::LABEL, B::ORDER, local.fills.filled, local.terminal);
                }
            }
        }
    }

    pub(super) fn strategy_targets(&self) -> Vec<(String, i64)> {
        self.targets
            .iter()
            .map(|(name, &qty)| {
                let adjustment = self.adjustments.get(name).copied().unwrap_or(0);
                (name.clone(), qty.saturating_add(adjustment))
            })
            .collect()
    }

    /// Books a change that no order of this lane made, for one strategy.
    pub(super) fn transfer(&mut self, strategy: &str, signed: i64, event_us: i64) -> Result<()> {
        if self.position.net.is_none() {
            return Ok(()); // The baseline will include it.
        }
        let mut projection = self.position.clone();
        let mut ledger = self.ledger.clone();
        ledger.apply(&[(strategy.to_owned(), signed)])?;
        projection.apply(signed)?;
        projection.latest_fact_us = projection.latest_fact_us.max(event_us);
        (self.position, self.ledger) = (projection, ledger);
        Ok(())
    }

    /// Drops an order that the venue never accepted.
    pub(super) fn discard(&mut self, id: i64, now: i64) -> bool {
        if self.orders.remove(&id).is_none() {
            return false;
        }
        self.pending_orders.remove(&id);
        self.backoff.reject(now);
        B::untrack(id);
        true
    }

    pub(super) fn cross(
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
                warn!(
                    "{} internal cross needs reconciliation symbol={symbol} error={error:#}",
                    B::LABEL
                );
                return Ok(false);
            }
        };
        for transfer in &transfers {
            let mut remaining = transfer.lots;
            while remaining > 0 {
                let qty = remaining.min(MAX_LOTS);
                for (strategy, side) in
                    [(&transfer.buyer, Side::Buy), (&transfer.seller, Side::Sell)]
                {
                    let mut row = record(venue, symbol, B::new_id(), now, now, side, mid);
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
            info!("{} internal cross symbol={symbol} buy={} sell={} qty={} mid={mid} market_us={market_us}", B::LABEL, transfer.buyer, transfer.seller, transfer.lots);
        }
        Ok(!transfers.is_empty())
    }
}

#[derive(Debug)]
pub(super) struct EvidenceError(String);

impl std::fmt::Display for EvidenceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for EvidenceError {}

pub(super) fn strategy_key(name: &str) -> Vec<u8> {
    BatchExecConfigReloader::redis_key(name).into_bytes()
}

pub(super) fn record(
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

pub(super) fn publish_record<B: Backend>(
    mut record: UnifiedOrderRecord,
) -> std::result::Result<(), String> {
    if record.extension.is_none() {
        record.extension = B::local_extension(None)?;
    }
    record.refresh_lengths();
    B::persist(&record)
}

impl<B: Backend> Exec<B> {
    pub(super) fn lifecycle(&mut self, fact: &OrderFact) {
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
            warn!("{} lifecycle identity disagrees with local intent symbol={symbol} client_id={id} public_id={}", B::LABEL, identity.public_order_id);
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
                    warn!("{} terminal awaits factual fills symbol={symbol} client_id={id} confirmed={} expected={} reconciling={}", B::LABEL, local.fills.filled, fact.filled, fact.reconciling);
                }
                B::on_order_terminal(id);
            } else if local.terminal.take().is_some() {
                local.finished_us = None;
                local.terminal_us = 0;
                local.query_at = now + SECOND;
                local.query_attempts = 0;
            }
            if let Some(retry) =
                local.zero_fill_retry(fact, now, B::retry_interval_ms(&self.config, symbol))
            {
                state.no_fill = Some(retry);
            }
            if fact.execution == ExecutionType::Rejected && !local.rejected {
                local.rejected = true;
                state.backoff.reject(now);
                warn!("{} order rejected symbol={symbol} client_id={id} native_status={} retry_at_us={} delay_us={}", B::LABEL,
                    fact.native_status, state.backoff.until, state.backoff.delay);
            }
            state.sync_order(id);
        } else if let Some(fills) = state.closed.get(&id) {
            if fact.filled != fills.filled || fact.reconciling {
                state.ledger_fault = true;
                state.reconcile_after_us = state.reconcile_after_us.max(fact.event_us);
                warn!("{} archived terminal changed symbol={symbol} client_id={id} confirmed={} venue={}", B::LABEL, fills.filled, fact.filled);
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
        row.from_key = format!("{}:{}", B::ORDER_KEY, fact.identity.public_order_id).into_bytes();
        row.extension = B::order_extension(fact);
        self.retain_evidence(publish_record::<B>(row));
    }

    pub(super) fn fill(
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
                    "{} fill attribution buffer exhausted before position baseline for {symbol}",
                    B::LABEL
                )));
            }
            return;
        }
        self.attribute_fill(fact);
    }

    pub(super) fn attribute_fill(&mut self, fact: TradeFact) {
        let symbol = &fact.identity.symbol;
        let Some(allocation) = self.accept_fill(&fact) else {
            return;
        };
        self.contracts
            .get_mut(symbol)
            .expect("contract present")
            .sync_order(fact.identity.client_order_id);
        let extension = B::trade_extension(&fact);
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
            row.extension = extension.clone();
            self.retain_evidence(publish_record::<B>(row));
            info!("{} fill attributed symbol={symbol} strategy={strategy} signed_contracts={signed} price={} client_id={} fact_id={}", B::LABEL,
                fact.price, fact.identity.client_order_id, fact.fact_id);
        }
    }
}

impl<B: Backend> Exec<B> {
    pub(super) fn accept_fill(&mut self, fact: &TradeFact) -> Option<Vec<(String, i64)>> {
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
                warn!("{} fill held for reconciliation symbol={symbol} client_id={} fact_id={} error={error:#}", B::LABEL, fact.identity.client_order_id, fact.fact_id);
                None
            }
        }
    }

    pub(super) fn check_order_scope(&mut self, id: i64, symbol: &str) -> bool {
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
            warn!("{} fact identity disagrees with local contract client_id={id} symbol={symbol} expected={owner}", B::LABEL);
            return false;
        }
        true
    }
}

impl FillState {
    pub(super) fn matches(&self, side: Side, public_id: i64) -> bool {
        self.side == side && self.public_id.is_none_or(|existing| existing == public_id)
    }
}

impl<B: Backend> Contract<B> {
    pub(super) fn sync_order(&mut self, id: i64) {
        let Some(local) = self.orders.get(&id) else {
            return;
        };
        if local.finished_us.is_none() {
            self.pending_orders.insert(id);
            B::track(&local.order);
        } else {
            B::untrack(id);
            self.archive(id);
        }
    }

    pub(super) fn apply_fill(&mut self, fact: &TradeFact) -> Result<(Vec<(String, i64)>, bool)> {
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
                "fill does not match local intent"
            );
            ensure!(
                (fills.incomplete
                    || i128::from(fills.filled) + i128::from(fact.delta)
                        == i128::from(fact.filled))
                    && fact.filled <= fills.qty,
                "fills and cumulative quantity disagree"
            );
        }
        let mut projection = self.position.clone();
        let mut ledger = self.ledger.clone();
        let covered = fact.event_us <= projection.baseline_us;
        let unallocated = || vec![(UNALLOCATED.to_owned(), signed)];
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
                    "reversal quantity disagrees with original attribution"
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
                .context("fill awaits position baseline")?;
            ensure!(
                ledger.net() == i128::from(net),
                "fill would diverge from projected account net"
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

pub(super) fn position_growth(previous: i64, net: i64) -> u64 {
    if previous.signum() == net.signum() {
        net.unsigned_abs().saturating_sub(previous.unsigned_abs())
    } else {
        net.unsigned_abs()
    }
}

pub(super) fn signed_fill(fact: &TradeFact) -> i64 {
    if fact.side.is_buy() {
        fact.delta
    } else {
        -fact.delta
    }
}
