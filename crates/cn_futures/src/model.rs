use anyhow::{bail, ensure, Result};
pub use persist_common::cn_futures::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Allocation-free read snapshot of an arena order. Serializes as the canonical
/// `Order`; complete owned records are materialized only for cold-path consumers.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct OrderView<'a> {
    pub request: &'a Intent,
    pub key: &'a OrderKey,
    pub system_id: &'a NativeId,
    pub limit_price: f64,
    pub status: OrderStatus,
    pub filled: i32,
    pub reported_filled: i32,
    pub cancelled: i32,
    pub reserved_today: i32,
    pub reserved_yesterday: i32,
    pub local_cash_held: f64,
    pub cash_reserved_per_lot: f64,
    pub cancel_pending: bool,
    pub owned: bool,
}
impl OrderView<'_> {
    pub fn remaining(&self) -> i32 {
        self.request.lots - self.filled - self.cancelled
    }
    pub fn to_order(self) -> Order {
        Order {
            request: *self.request,
            key: *self.key,
            system_id: *self.system_id,
            limit_price: self.limit_price,
            status: self.status,
            filled: self.filled,
            reported_filled: self.reported_filled,
            cancelled: self.cancelled,
            reserved_today: self.reserved_today,
            reserved_yesterday: self.reserved_yesterday,
            local_cash_held: self.local_cash_held,
            cash_reserved_per_lot: self.cash_reserved_per_lot,
            cancel_pending: self.cancel_pending,
            owned: self.owned,
        }
    }
}
impl<'a> From<&'a Order> for OrderView<'a> {
    fn from(order: &'a Order) -> Self {
        Self {
            request: &order.request,
            key: &order.key,
            system_id: &order.system_id,
            limit_price: order.limit_price,
            status: order.status,
            filled: order.filled,
            reported_filled: order.reported_filled,
            cancelled: order.cancelled,
            reserved_today: order.reserved_today,
            reserved_yesterday: order.reserved_yesterday,
            local_cash_held: order.local_cash_held,
            cash_reserved_per_lot: order.cash_reserved_per_lot,
            cancel_pending: order.cancel_pending,
            owned: order.owned,
        }
    }
}

/// Account/market capabilities supplied by the native adapter, not inferred from symbols.
#[derive(Debug, Clone)]
pub struct ExecutionScope {
    pub venues: HashSet<Venue>,
    pub reference_limit: u64,
    pub require_market_status: bool,
    pub require_bootstrap_instruments: bool,
    pub cancel_requires_system_id: bool,
    pub allow_implicit_fill_reference: bool,
    pub allow_options: bool,
    /// An SDK call whose outcome is unknown leaves only that order unconfirmed,
    /// to be settled by its venue report or a later order query; without this
    /// the whole account is blocked until reconciliation.
    pub query_unconfirmed_orders: bool,
}
impl ExecutionScope {
    pub fn supports_symbol(&self, venue: Venue, symbol: &str) -> bool {
        self.venues.contains(&venue)
            && (is_future_symbol(venue, symbol)
                || (self.allow_options && option_symbol_parts(venue, symbol).is_some()))
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.venues.is_empty() && self.reference_limit > 0,
            "empty execution scope or reference range"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskLimits {
    pub max_order_lots: Option<i32>,
    pub max_position_lots_per_side: Option<i32>,
    pub max_working_lots: Option<i32>,
    pub minimum_cash_remaining: f64,
    pub enable_fak_fok: bool,
    /// CFFEX Close does not encode a today/yesterday allocation. Confirm this with the broker.
    pub close_priority: ClosePriority,
}
impl RiskLimits {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            [
                self.max_order_lots,
                self.max_position_lots_per_side,
                self.max_working_lots,
            ]
            .into_iter()
            .flatten()
            .all(|lots| lots > 0),
            "risk limits must be positive"
        );
        ensure!(
            self.minimum_cash_remaining.is_finite() && self.minimum_cash_remaining >= 0.0,
            "invalid minimum cash remaining"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PreparedOrder {
    pub key: OrderKey,
    pub intent: Intent,
    pub limit_price: f64,
    pub option_market_buy_ceiling: f64,
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PreparedCancel {
    pub key: OrderKey,
    pub symbol: Symbol,
    pub venue: Venue,
    pub system_id: NativeId,
    pub execution_route: Option<ExecutionRoute>,
}

pub enum BatchSend {
    SubmittedLocally,
    RejectedBeforeSend { index: usize, code: i32 },
}

pub trait Trader {
    /// Some native SDKs own the reference allocator. Called before local reservation/send.
    fn allocate_reference(&mut self, minimum: u64) -> Result<u64> {
        Ok(minimum)
    }
    /// Nonzero is a documented synchronous SDK rejection, not an asynchronous business reject.
    fn insert(&mut self, order: &PreparedOrder) -> Result<i32>;
    fn cancel(&mut self, order: &PreparedCancel) -> Result<i32>;
    fn insert_batch(&mut self, _: &[PreparedOrder]) -> Result<BatchSend> {
        bail!("native batch submission unsupported")
    }
    fn cancel_batch(&mut self, _: &[PreparedCancel]) -> Result<BatchSend> {
        bail!("native batch cancellation unsupported")
    }
}

pub(crate) fn validate_snapshot(s: &Snapshot, scope: &ExecutionScope) -> Result<()> {
    ensure!(
        s.trading_day.len() == 8 && s.trading_day.bytes().all(|b| b.is_ascii_digit()),
        "invalid trading day"
    );
    ensure!(
        !s.session.is_empty() && s.session.is_ascii() && s.session.len() <= 128,
        "invalid native session scope"
    );
    ensure!(s.available_cash.is_finite(), "nonfinite account available");
    let mut symbols = HashSet::new();
    for rule in &s.instruments {
        rule.validate()?;
        ensure!(
            scope.supports_symbol(rule.venue, &rule.symbol),
            "instrument outside deployment scope"
        );
        ensure!(
            symbols.insert((rule.venue, &rule.symbol)),
            "duplicate instrument {}",
            rule.symbol
        );
    }
    ensure!(
        !scope.require_bootstrap_instruments || !symbols.is_empty(),
        "empty instrument snapshot"
    );
    let mut positions = HashSet::new();
    for p in &s.positions {
        ensure!(
            scope.supports_symbol(p.venue, &p.symbol) && p.today >= 0 && p.yesterday >= 0,
            "invalid position {}",
            p.symbol
        );
        ensure!(
            positions.insert((p.venue, &p.symbol, p.side)),
            "duplicate position {}",
            p.symbol
        );
    }
    let mut trades = HashMap::new();
    for f in &s.trades {
        validate_fill(f, &s.trading_day, scope)?;
        if let Some(previous) = trades.insert(&f.identity, f) {
            ensure!(previous == f, "conflicting duplicate trade in snapshot");
        }
    }
    for o in &s.orders {
        ensure!(
            scope.supports_symbol(o.venue, &o.symbol),
            "order outside deployment contract scope"
        );
        ensure!(
            o.trading_day == s.trading_day,
            "order trading day differs from snapshot"
        );
        ensure!(
            o.lots > 0 && o.traded >= 0 && o.traded <= o.lots && o.limit_price.is_finite(),
            "invalid order snapshot"
        );
        ensure!(
            o.limit_price >= 0.0
                && (o.status.terminal()
                    || o.price_type == PriceType::Market
                    || o.limit_price > 0.0),
            "working order without a usable limit price requires reconciliation"
        );
        ensure!(
            o.status != OrderStatus::Filled || o.traded == o.lots,
            "filled order has incomplete cumulative quantity"
        );
        ensure!(
            o.status != OrderStatus::Rejected || o.traded == 0,
            "rejected order has reported fills"
        );
        let factual_lots: i64 = trades
            .values()
            .filter(|f| {
                f.identity.venue == o.venue
                    && !o.system_id.is_empty()
                    && f.system_id == o.system_id
                    && (o.venue != Venue::Dce
                        || crate::ctp::spread::second_leg(&o.key)
                            == f.order_key
                                .as_ref()
                                .is_some_and(crate::ctp::spread::second_leg))
            })
            .map(|f| i64::from(f.lots))
            .sum();
        ensure!(
            factual_lots == i64::from(o.traded),
            "order/trade query quantities have not reconciled"
        );
    }
    Ok(())
}

pub(crate) fn validate_fill(f: &Fill, trading_day: &str, scope: &ExecutionScope) -> Result<()> {
    if !scope.supports_symbol(f.identity.venue, &f.identity.symbol) {
        bail!("fill outside configured futures scope");
    }
    ensure!(
        f.identity.trading_day == trading_day && !f.identity.trade_id.trim().is_empty(),
        "invalid fill day or trade identity"
    );
    ensure!(
        f.lots > 0 && f.price.is_finite() && f.price > 0.0,
        "invalid factual fill"
    );
    Ok(())
}

/// One parsed factual update reused by bootstrap, OMS and persistence.
#[derive(Debug)]
pub enum DecodedUpdate {
    None,
    Order(OrderUpdate),
    Trade(Fill),
}
impl DecodedUpdate {
    pub fn order(&self) -> Option<&OrderUpdate> {
        if let Self::Order(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub fn fill(&self) -> Option<&Fill> {
        if let Self::Trade(v) = self {
            Some(v)
        } else {
            None
        }
    }
}
