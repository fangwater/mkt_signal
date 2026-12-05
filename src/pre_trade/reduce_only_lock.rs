//! Binance UM reduce-only handling for Exec child orders.
//!
//! Two rules, both applied per symbol against the account position:
//!
//! 1. A child whose side is opposite to the current position is a reducing order and is sent
//!    with `reduceOnly=true`, capped at `|position| - pending same-side reduce-only qty`. A
//!    child that would cross zero only sends the reducing part; the remainder is re-planned by
//!    the strategy on a later pass once the position is flat (then it is a normal opening order).
//!    Reduce-only can never open a position, so a stale position snapshot can only make the
//!    exchange reject or shrink the order, never flip the position.
//! 2. When Binance answers a new order with a reduce-only restriction (`-4400`, `-4401`,
//!    `-4105`, `-4106`, `-4107`, `-4189`, `-4087`) the symbol (or the whole account) is locked at
//!    once: reducing children still go out with `reduceOnly=true`, opening children are held
//!    locally until the lock is released. Quantitative-rule locks (`-4400`) are released by
//!    polling `apiTradingStatus`; the other restrictions have no query endpoint and are re-probed
//!    after a fixed interval (a fresh reject locks again immediately).
use bytes::Bytes;
use log::{info, warn};
use once_cell::sync::Lazy;
use order_common::{Side, TradingVenue};
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::HashMap;
use trade_engine::query_request::{GenericQueryRequest, QueryRequestType};

use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::query_eng_channel::QueryEngHub;
use order_common::{TradeEngineResponse, TradeEngineResponseMessage, TradeRequestType};
use runtime_common::time_util::get_timestamp_us;

const QTY_EPS: f64 = 1e-12;
/// Re-probe interval for restrictions Binance exposes no status endpoint for, and the fallback
/// when the `apiTradingStatus` query is unavailable (Binance's first quantitative level is 5m).
pub const REDUCE_ONLY_LOCK_PROBE_US: i64 = 5 * 60 * 1_000_000;
/// How often a quantitative-rule lock re-queries `apiTradingStatus` (weight 1 per symbol).
pub const QUANT_STATUS_POLL_US: i64 = 30 * 1_000_000;
/// A query that got no answer is re-sent after this long.
const QUANT_STATUS_QUERY_TIMEOUT_US: i64 = 15 * 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockKind {
    /// -4400 Futures Trading Quantitative Rules.
    QuantRule,
    /// -4401 large position holding risk control.
    LargePosition,
    /// -4105/-4106/-4107 symbol under position risk control.
    PositionRisk,
    /// -4189 restricted account permission on the symbol.
    RestrictedSymbol,
    /// -4087 the user can only place reduce-only orders (whole account).
    AccountReduceOnly,
}

impl LockKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::QuantRule => "quant_rule",
            Self::LargePosition => "large_position",
            Self::PositionRisk => "position_risk",
            Self::RestrictedSymbol => "restricted_symbol",
            Self::AccountReduceOnly => "account_reduce_only",
        }
    }
}

/// Which order sides must be reduce-only while the lock holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockScope {
    Both,
    BuyOnly,
    SellOnly,
}

impl LockScope {
    fn covers(self, side: Side) -> bool {
        match self {
            Self::Both => true,
            Self::BuyOnly => side == Side::Buy,
            Self::SellOnly => side == Side::Sell,
        }
    }

    fn merge(self, other: Self) -> Self {
        if self == other {
            self
        } else {
            Self::Both
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::BuyOnly => "buy",
            Self::SellOnly => "sell",
        }
    }
}

/// Maps a Binance UM new-order error code to the restriction it reports.
pub fn classify_binance_um_code(code: i32) -> Option<(LockKind, LockScope)> {
    match code {
        -4400 => Some((LockKind::QuantRule, LockScope::Both)),
        -4401 => Some((LockKind::LargePosition, LockScope::Both)),
        -4105 => Some((LockKind::PositionRisk, LockScope::Both)),
        -4106 => Some((LockKind::PositionRisk, LockScope::BuyOnly)),
        -4107 => Some((LockKind::PositionRisk, LockScope::SellOnly)),
        -4189 => Some((LockKind::RestrictedSymbol, LockScope::Both)),
        -4087 => Some((LockKind::AccountReduceOnly, LockScope::Both)),
        _ => None,
    }
}

#[derive(Debug, Clone)]
struct Lock {
    kind: LockKind,
    scope: LockScope,
    last_code: i32,
    first_seen_us: i64,
    updated_at_us: i64,
    /// Release time: probe deadline, or Binance's `plannedRecoverTime` once known.
    release_at_us: i64,
    /// Set once `apiTradingStatus` confirmed the lock and reported a recovery time.
    planned_recover_us: Option<i64>,
    hits: u64,
}

impl Lock {
    fn new(kind: LockKind, scope: LockScope, code: i32, now_us: i64) -> Self {
        Self {
            kind,
            scope,
            last_code: code,
            first_seen_us: now_us,
            updated_at_us: now_us,
            release_at_us: now_us.saturating_add(REDUCE_ONLY_LOCK_PROBE_US),
            planned_recover_us: None,
            hits: 1,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct QuantPoll {
    last_sent_us: i64,
    in_flight: Option<i64>,
}

#[derive(Debug, Default)]
struct State {
    symbols: HashMap<(TradingVenue, String), Lock>,
    account: HashMap<TradingVenue, Lock>,
    quant_polls: HashMap<(TradingVenue, String), QuantPoll>,
    /// client_query_id -> (venue, symbol)
    queries: HashMap<i64, (TradingVenue, String)>,
    next_query_id: i64,
}

static STATE: Lazy<Mutex<State>> = Lazy::new(|| {
    Mutex::new(State {
        // Distinct from strategy client ids (strategy_id << 32) and other pollers.
        next_query_id: 0x5244_4F00_0000_0000,
        ..State::default()
    })
});

fn symbol_key(symbol: &str) -> String {
    symbol.trim().to_ascii_uppercase()
}

/// Venues whose reduce-only semantics this module implements.
pub fn venue_supported(venue: TradingVenue) -> bool {
    venue == TradingVenue::BinanceFutures
}

impl State {
    fn record(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        code: i32,
        now_us: i64,
    ) -> Option<(bool, LockKind, LockScope)> {
        let (kind, scope) = classify_binance_um_code(code)?;
        let slot = if kind == LockKind::AccountReduceOnly {
            self.account.entry(venue)
        } else {
            // Re-key through the map below; account locks use their own map.
            return Some(self.record_symbol(venue, symbol, kind, scope, code, now_us));
        };
        let fresh = matches!(slot, std::collections::hash_map::Entry::Vacant(_));
        let lock = slot.or_insert_with(|| Lock::new(kind, scope, code, now_us));
        if !fresh {
            Self::refresh(lock, kind, scope, code, now_us);
        }
        Some((fresh, kind, lock.scope))
    }

    fn record_symbol(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        kind: LockKind,
        scope: LockScope,
        code: i32,
        now_us: i64,
    ) -> (bool, LockKind, LockScope) {
        let key = (venue, symbol_key(symbol));
        let mut fresh = false;
        let lock = self.symbols.entry(key).or_insert_with(|| {
            fresh = true;
            Lock::new(kind, scope, code, now_us)
        });
        if !fresh {
            Self::refresh(lock, kind, scope, code, now_us);
        }
        (fresh, lock.kind, lock.scope)
    }

    fn refresh(lock: &mut Lock, kind: LockKind, scope: LockScope, code: i32, now_us: i64) {
        lock.hits = lock.hits.saturating_add(1);
        lock.updated_at_us = now_us;
        lock.last_code = code;
        lock.scope = lock.scope.merge(scope);
        if kind == LockKind::QuantRule {
            lock.kind = kind;
        }
        // A reject after the probe deadline is fresh evidence: extend the probe window, but
        // never shorten a recovery time Binance reported.
        lock.release_at_us = lock
            .release_at_us
            .max(now_us.saturating_add(REDUCE_ONLY_LOCK_PROBE_US));
    }

    /// Drops locks whose release time has passed; returns the active lock for (venue, symbol).
    fn active(&mut self, venue: TradingVenue, symbol: &str, now_us: i64) -> Option<Lock> {
        let key = (venue, symbol_key(symbol));
        if self
            .symbols
            .get(&key)
            .is_some_and(|lock| now_us >= lock.release_at_us)
        {
            if let Some(lock) = self.symbols.remove(&key) {
                self.quant_polls.remove(&key);
                log_release(venue, &key.1, &lock, "probe_after_deadline");
            }
        }
        if self
            .account
            .get(&venue)
            .is_some_and(|lock| now_us >= lock.release_at_us)
        {
            if let Some(lock) = self.account.remove(&venue) {
                log_release(venue, "ACCOUNT", &lock, "probe_after_deadline");
            }
        }
        match (self.symbols.get(&key), self.account.get(&venue)) {
            (Some(symbol_lock), Some(account_lock)) => {
                let mut merged = symbol_lock.clone();
                merged.scope = merged.scope.merge(account_lock.scope);
                Some(merged)
            }
            (Some(lock), None) | (None, Some(lock)) => Some(lock.clone()),
            (None, None) => None,
        }
    }
}

fn log_release(venue: TradingVenue, symbol: &str, lock: &Lock, how: &str) {
    info!(
        "ReduceOnlyLock: released venue={:?} symbol={} kind={} scope={} last_code={} hits={} held_ms={} how={}",
        venue,
        symbol,
        lock.kind.as_str(),
        lock.scope.as_str(),
        lock.last_code,
        lock.hits,
        (lock.updated_at_us.max(lock.release_at_us) - lock.first_seen_us).max(0) / 1_000,
        how
    );
}

/// Records a reduce-only restriction answered to a new order. Returns true when the code is one.
pub fn record_new_order_reject(
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    code: i32,
    now_us: i64,
) -> bool {
    if !venue_supported(venue) {
        return false;
    }
    let Some((fresh, kind, scope)) = STATE.lock().record(venue, symbol, code, now_us) else {
        return false;
    };
    if fresh {
        warn!(
            "ReduceOnlyLock: locked venue={:?} symbol={} kind={} scope={} code={} side={:?}; opening orders held, reducing orders sent reduceOnly",
            venue,
            if kind == LockKind::AccountReduceOnly { "ACCOUNT" } else { symbol },
            kind.as_str(),
            scope.as_str(),
            code,
            side
        );
    }
    true
}

/// Decision for one child order.
#[derive(Debug, Clone, PartialEq)]
pub enum ReduceOnlyDecision {
    /// Not opposite to the position and no lock: send as is.
    Normal,
    /// Opposite to the position: send `reduceOnly=true` with at most `max_base` base qty.
    ReduceOnly { max_base: f64 },
    /// Nothing may be sent now.
    Hold { reason: String },
}

/// Pure decision used by the Exec send path.
///
/// `position_base` is the signed account position, `pending_reduce_base` the unfilled base qty
/// of already working reduce-only orders on the same side.
pub fn decide(
    side: Side,
    position_base: f64,
    pending_reduce_base: f64,
    lock: Option<(LockKind, LockScope)>,
) -> ReduceOnlyDecision {
    let opposite = (side == Side::Sell && position_base > QTY_EPS)
        || (side == Side::Buy && position_base < -QTY_EPS);
    let locked = lock.filter(|(_, scope)| scope.covers(side));
    if opposite {
        let available = position_base.abs() - pending_reduce_base.max(0.0);
        if available > QTY_EPS {
            return ReduceOnlyDecision::ReduceOnly {
                max_base: available,
            };
        }
        if let Some((kind, _)) = locked {
            return ReduceOnlyDecision::Hold {
                reason: format!(
                    "{} 锁定中，持仓已被在途减仓单占满 position={:.8} pending_reduce={:.8}",
                    kind.as_str(),
                    position_base,
                    pending_reduce_base
                ),
            };
        }
        // Everything reducible is already working; let the strategy's own pacing re-plan
        // once those orders resolve instead of opening against the remaining position.
        return ReduceOnlyDecision::Hold {
            reason: format!(
                "持仓已被在途减仓单占满 position={:.8} pending_reduce={:.8}",
                position_base, pending_reduce_base
            ),
        };
    }
    if let Some((kind, scope)) = locked {
        return ReduceOnlyDecision::Hold {
            reason: format!(
                "{} 锁定中（{}），交易所只接受减仓单，开仓暂停 position={:.8}",
                kind.as_str(),
                scope.as_str(),
                position_base
            ),
        };
    }
    ReduceOnlyDecision::Normal
}

/// Active lock (kind, scope) for a venue/symbol, releasing expired locks first.
pub fn active_lock(
    venue: TradingVenue,
    symbol: &str,
    now_us: i64,
) -> Option<(LockKind, LockScope)> {
    if !venue_supported(venue) {
        return None;
    }
    STATE
        .lock()
        .active(venue, symbol, now_us)
        .map(|lock| (lock.kind, lock.scope))
}

/// Sends `apiTradingStatus` for every quantitative-rule lock that is due.
pub fn drive_quant_status_poll(binance_standard: bool, now_us: i64) {
    let due: Vec<(i64, TradingVenue, String)> = {
        let mut state = STATE.lock();
        let keys: Vec<(TradingVenue, String)> = state
            .symbols
            .iter()
            .filter(|(_, lock)| lock.kind == LockKind::QuantRule)
            .map(|(key, _)| key.clone())
            .collect();
        state.quant_polls.retain(|key, _| keys.contains(key));
        let mut due = Vec::new();
        for key in keys {
            let poll = state.quant_polls.entry(key.clone()).or_default();
            let waiting = poll.in_flight.is_some()
                && now_us.saturating_sub(poll.last_sent_us) < QUANT_STATUS_QUERY_TIMEOUT_US;
            if waiting || now_us.saturating_sub(poll.last_sent_us) < QUANT_STATUS_POLL_US {
                continue;
            }
            poll.last_sent_us = now_us;
            let id = state.next_query_id;
            state.next_query_id = state.next_query_id.wrapping_add(1);
            if let Some(poll) = state.quant_polls.get_mut(&key) {
                if let Some(stale) = poll.in_flight.replace(id) {
                    state.queries.remove(&stale);
                }
            }
            state.queries.insert(id, key.clone());
            due.push((id, key.0, key.1));
        }
        due
    };
    let kind = if binance_standard {
        QueryRequestType::BinanceUmApiTradingStatusStd
    } else {
        QueryRequestType::BinancePmUmApiTradingStatus
    };
    for (id, venue, symbol) in due {
        let params = Bytes::from(format!("symbol={symbol}"));
        let request = GenericQueryRequest::create(kind, now_us, id, params);
        if let Err(error) = QueryEngHub::publish_query_request("binance", &request.to_bytes()) {
            warn!(
                "ReduceOnlyLock: apiTradingStatus publish failed venue={:?} symbol={} type={:?}: {:#}",
                venue, symbol, kind, error
            );
            let mut state = STATE.lock();
            state.queries.remove(&id);
            if let Some(poll) = state.quant_polls.get_mut(&(venue, symbol)) {
                poll.in_flight = None;
            }
        }
    }
}

/// Lock status parsed from one `apiTradingStatus` answer.
#[derive(Debug, Clone, PartialEq)]
pub struct QuantStatus {
    /// Latest `plannedRecoverTime` (µs) among locked indicators of the symbol, if any is locked.
    pub symbol_locked_until_us: Option<i64>,
    /// Same for the `ACCOUNT` entry.
    pub account_locked_until_us: Option<i64>,
}

fn locked_until(entries: Option<&Value>) -> Option<i64> {
    let entries = entries?.as_array()?;
    entries
        .iter()
        .filter(|entry| entry.get("isLocked").and_then(Value::as_bool) == Some(true))
        .map(|entry| {
            entry
                .get("plannedRecoverTime")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                .saturating_mul(1_000)
        })
        .max()
}

/// Parses an `apiTradingStatus` body; `None` when it is not a status document (e.g. an error).
pub fn parse_quant_status(body: &[u8], symbol: &str) -> Option<QuantStatus> {
    let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
    let json: Value = serde_json::from_slice(&body[..end]).ok()?;
    let indicators = json.get("indicators")?;
    if !indicators.is_object() {
        // Binance returns `"indicators": {}` (or omits the symbol) when nothing is triggered.
        return None;
    }
    Some(QuantStatus {
        symbol_locked_until_us: locked_until(indicators.get(symbol_key(symbol).as_str())),
        account_locked_until_us: locked_until(indicators.get("ACCOUNT")),
    })
}

fn apply_quant_status(
    state: &mut State,
    venue: TradingVenue,
    symbol: &str,
    status: &QuantStatus,
    now_us: i64,
) {
    let key = (venue, symbol.to_string());
    match status.symbol_locked_until_us {
        Some(until) => {
            if let Some(lock) = state.symbols.get_mut(&key) {
                // Keep holding until Binance's recovery time; re-check then.
                let until = if until > now_us {
                    until
                } else {
                    now_us + QUANT_STATUS_POLL_US
                };
                if lock.planned_recover_us != Some(until) {
                    info!(
                        "ReduceOnlyLock: Binance confirms quant lock venue={:?} symbol={} planned_recover_ms={} remaining_s={}",
                        venue,
                        symbol,
                        until / 1_000,
                        (until - now_us).max(0) / 1_000_000
                    );
                }
                lock.planned_recover_us = Some(until);
                lock.release_at_us = until.max(now_us);
            }
        }
        None => {
            if let Some(lock) = state.symbols.remove(&key) {
                state.quant_polls.remove(&key);
                log_release(venue, symbol, &lock, "apiTradingStatus_unlocked");
            }
        }
    }
    if let Some(until) = status.account_locked_until_us {
        let lock = state.account.entry(venue).or_insert_with(|| {
            warn!(
                "ReduceOnlyLock: Binance reports ACCOUNT quant lock venue={:?} via symbol={}; whole account reduce-only",
                venue, symbol
            );
            Lock::new(LockKind::AccountReduceOnly, LockScope::Both, -4400, now_us)
        });
        lock.planned_recover_us = Some(until);
        lock.release_at_us = until.max(now_us + QUANT_STATUS_POLL_US);
    }
}

/// Routes `apiTradingStatus` answers; returns true when the query belonged to this module.
pub fn handle_query_response(kind: QueryRequestType, client_query_id: i64, body: &Bytes) -> bool {
    if !matches!(
        kind,
        QueryRequestType::BinanceUmApiTradingStatusStd
            | QueryRequestType::BinancePmUmApiTradingStatus
    ) {
        return false;
    }
    let target = {
        let mut state = STATE.lock();
        let target = state.queries.remove(&client_query_id);
        if let Some(key) = target.as_ref() {
            if let Some(poll) = state.quant_polls.get_mut(key) {
                if poll.in_flight == Some(client_query_id) {
                    poll.in_flight = None;
                }
            }
        }
        target
    };
    let Some((venue, symbol)) = target else {
        return true;
    };
    let now_us = get_timestamp_us();
    match parse_quant_status(body, &symbol) {
        Some(status) => apply_quant_status(&mut STATE.lock(), venue, &symbol, &status, now_us),
        None => {
            let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
            warn!(
                "ReduceOnlyLock: apiTradingStatus unusable venue={:?} symbol={} body={}; keeping probe deadline",
                venue,
                symbol,
                String::from_utf8_lossy(&body[..end.min(300)])
            );
        }
    }
    true
}

/// Periodic driver (pre_trade runner, ~10s): polls quantitative-rule locks.
pub fn drive(now_us: i64) {
    let has_quant_lock = STATE
        .lock()
        .symbols
        .values()
        .any(|lock| lock.kind == LockKind::QuantRule);
    if !has_quant_lock {
        return;
    }
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return;
    };
    let standard = order_mgr.borrow().binance_is_standard();
    drive_quant_status_poll(standard, now_us);
}

/// Response-layer hook: every trade engine answer passes here before strategy routing, while
/// the local order (symbol/side) still exists.
pub fn observe_trade_engine_response(response: &TradeEngineResponseMessage) {
    if response.is_request_success() || response.is_action_result_unknown() {
        return;
    }
    if !matches!(
        TradeRequestType::try_from(response.req_type()),
        Ok(TradeRequestType::BinanceWsNewUMOrder | TradeRequestType::BinanceNewUMOrder)
    ) {
        return;
    }
    let code = response.error_code();
    if classify_binance_um_code(code).is_none() {
        return;
    }
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return;
    };
    let order = order_mgr.borrow().get(response.client_order_id());
    let Some(order) = order else {
        warn!(
            "ReduceOnlyLock: reduce-only restriction code={} for unknown local order client_order_id={}; cannot attribute symbol",
            code,
            response.client_order_id()
        );
        return;
    };
    record_new_order_reject(
        order.venue,
        &order.symbol,
        order.side,
        code,
        get_timestamp_us(),
    );
}

/// Unfilled base qty of working reduce-only orders on `side` for the symbol.
fn pending_reduce_base(venue: TradingVenue, symbol: &str, side: Side) -> f64 {
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return 0.0;
    };
    let mgr = order_mgr.borrow();
    mgr.active_orders()
        .filter(|order| {
            order.reduce_only
                && order.venue == venue
                && order.side == side
                && order.symbol.eq_ignore_ascii_case(symbol)
        })
        .map(|order| {
            (order.quantity - order.cumulative_filled_quantity).max(0.0) * order.qty_multiplier
        })
        .sum()
}

/// Exec send-path decision for one child order on a supported venue.
pub fn exec_child_decision(venue: TradingVenue, symbol: &str, side: Side) -> ReduceOnlyDecision {
    if !venue_supported(venue) {
        return ReduceOnlyDecision::Normal;
    }
    let now_us = get_timestamp_us();
    let lock = active_lock(venue, symbol, now_us);
    let position = MonitorChannel::instance().get_position_qty(symbol, venue);
    let pending = pending_reduce_base(venue, symbol, side);
    decide(side, position, pending, lock)
}

/// Applies a decision to a child's venue/base quantities.
/// Returns `None` when nothing may be sent, else `(qty_venue, qty_base, reduce_only)`.
pub fn apply_to_child(
    decision: &ReduceOnlyDecision,
    qty_venue: f64,
    qty_base: f64,
    qty_multiplier: f64,
    qty_step: Option<f64>,
) -> Option<(f64, f64, bool)> {
    match decision {
        ReduceOnlyDecision::Normal => Some((qty_venue, qty_base, false)),
        ReduceOnlyDecision::Hold { .. } => None,
        ReduceOnlyDecision::ReduceOnly { max_base } => {
            if qty_base <= max_base + QTY_EPS {
                return Some((qty_venue, qty_base, true));
            }
            // Crossing zero: send only the reducing part now. The remainder is re-planned by
            // the strategy once the position is flat.
            if !(qty_multiplier.is_finite() && qty_multiplier > 0.0) {
                return None;
            }
            let mut capped_venue = max_base / qty_multiplier;
            if let Some(step) = qty_step.filter(|step| step.is_finite() && *step > 0.0) {
                capped_venue = ((capped_venue + QTY_EPS) / step).floor() * step;
            }
            if capped_venue <= QTY_EPS {
                return None;
            }
            Some((capped_venue, capped_venue * qty_multiplier, true))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UM: TradingVenue = TradingVenue::BinanceFutures;

    #[test]
    fn crossing_zero_sends_only_the_reducing_part() {
        // Long 10, strategy wants to sell 15 (target short 5): send 10 reduce-only now.
        let decision = decide(Side::Sell, 10.0, 0.0, None);
        assert_eq!(
            apply_to_child(&decision, 15.0, 15.0, 1.0, Some(1.0)),
            Some((10.0, 10.0, true))
        );
        // Fits entirely: unchanged, reduce-only.
        assert_eq!(
            apply_to_child(&decision, 4.0, 4.0, 1.0, Some(1.0)),
            Some((4.0, 4.0, true))
        );
        // Step alignment floors the capped part.
        let decision = decide(Side::Sell, 10.5, 0.0, None);
        assert_eq!(
            apply_to_child(&decision, 15.0, 15.0, 1.0, Some(1.0)),
            Some((10.0, 10.0, true))
        );
        // Below one step: nothing to send.
        let decision = decide(Side::Sell, 0.4, 0.0, None);
        assert_eq!(apply_to_child(&decision, 3.0, 3.0, 1.0, Some(1.0)), None);
        assert_eq!(
            apply_to_child(&ReduceOnlyDecision::Normal, 3.0, 3.0, 1.0, Some(1.0)),
            Some((3.0, 3.0, false))
        );
    }

    #[test]
    fn classifies_reduce_only_codes() {
        assert_eq!(
            classify_binance_um_code(-4400),
            Some((LockKind::QuantRule, LockScope::Both))
        );
        assert_eq!(
            classify_binance_um_code(-4106),
            Some((LockKind::PositionRisk, LockScope::BuyOnly))
        );
        assert_eq!(
            classify_binance_um_code(-4107),
            Some((LockKind::PositionRisk, LockScope::SellOnly))
        );
        assert_eq!(classify_binance_um_code(-2019), None);
        assert_eq!(classify_binance_um_code(-2022), None);
    }

    #[test]
    fn opposite_side_is_reduce_only_and_capped() {
        // Long 10, selling: reducible 10.
        assert_eq!(
            decide(Side::Sell, 10.0, 0.0, None),
            ReduceOnlyDecision::ReduceOnly { max_base: 10.0 }
        );
        // Short 4 with 1 already working: 3 left.
        assert_eq!(
            decide(Side::Buy, -4.0, 1.0, None),
            ReduceOnlyDecision::ReduceOnly { max_base: 3.0 }
        );
        // Same side as the position and no lock: normal opening order.
        assert_eq!(
            decide(Side::Buy, 10.0, 0.0, None),
            ReduceOnlyDecision::Normal
        );
        assert_eq!(
            decide(Side::Sell, 0.0, 0.0, None),
            ReduceOnlyDecision::Normal
        );
    }

    #[test]
    fn fully_working_reduce_holds_instead_of_opening() {
        assert!(matches!(
            decide(Side::Sell, 5.0, 5.0, None),
            ReduceOnlyDecision::Hold { .. }
        ));
    }

    #[test]
    fn lock_holds_opening_but_allows_reducing() {
        let lock = Some((LockKind::QuantRule, LockScope::Both));
        assert!(matches!(
            decide(Side::Buy, 10.0, 0.0, lock),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert!(matches!(
            decide(Side::Buy, 0.0, 0.0, lock),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert_eq!(
            decide(Side::Sell, 10.0, 0.0, lock),
            ReduceOnlyDecision::ReduceOnly { max_base: 10.0 }
        );
    }

    #[test]
    fn side_scoped_lock_only_blocks_that_side() {
        let buy_locked = Some((LockKind::PositionRisk, LockScope::BuyOnly));
        assert!(matches!(
            decide(Side::Buy, 0.0, 0.0, buy_locked),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert_eq!(
            decide(Side::Sell, 0.0, 0.0, buy_locked),
            ReduceOnlyDecision::Normal
        );
        // Buying back a short is still allowed reduce-only.
        assert_eq!(
            decide(Side::Buy, -2.0, 0.0, buy_locked),
            ReduceOnlyDecision::ReduceOnly { max_base: 2.0 }
        );
    }

    fn active(state: &mut State, symbol: &str, now_us: i64) -> Option<(LockKind, LockScope)> {
        state
            .active(UM, symbol, now_us)
            .map(|lock| (lock.kind, lock.scope))
    }

    #[test]
    fn reject_locks_immediately_and_releases_after_probe_deadline() {
        let mut state = State::default();
        let t0 = 1_000_000_000;
        assert!(state.record(UM, "ethusdt", -2019, t0).is_none());
        assert!(active(&mut state, "ETHUSDT", t0).is_none());
        assert!(state.record(UM, "ethusdt", -4105, t0).is_some());
        assert_eq!(
            active(&mut state, "ETHUSDT", t0 + 1),
            Some((LockKind::PositionRisk, LockScope::Both))
        );
        assert!(active(&mut state, "BTCUSDT", t0 + 1).is_none());
        assert!(active(&mut state, "ETHUSDT", t0 + REDUCE_ONLY_LOCK_PROBE_US).is_none());
        // Other venues are untouched (checked before any state change).
        assert!(!record_new_order_reject(
            TradingVenue::OkexFutures,
            "ETHUSDT",
            Side::Buy,
            -4105,
            t0
        ));
    }

    #[test]
    fn repeated_reject_extends_probe_deadline() {
        let mut state = State::default();
        let t0 = 1_500_000_000;
        state.record(UM, "WLFIUSDT", -4105, t0);
        let later = t0 + REDUCE_ONLY_LOCK_PROBE_US - 1;
        state.record(UM, "WLFIUSDT", -4105, later);
        assert!(active(&mut state, "WLFIUSDT", t0 + REDUCE_ONLY_LOCK_PROBE_US + 1).is_some());
        assert!(active(&mut state, "WLFIUSDT", later + REDUCE_ONLY_LOCK_PROBE_US).is_none());
    }

    #[test]
    fn side_locks_merge_and_account_lock_covers_every_symbol() {
        let mut state = State::default();
        let t0 = 2_000_000_000;
        state.record(UM, "PROMUSDT", -4106, t0);
        assert_eq!(
            active(&mut state, "PROMUSDT", t0),
            Some((LockKind::PositionRisk, LockScope::BuyOnly))
        );
        state.record(UM, "PROMUSDT", -4107, t0 + 1);
        assert_eq!(
            active(&mut state, "PROMUSDT", t0 + 2),
            Some((LockKind::PositionRisk, LockScope::Both))
        );
        state.record(UM, "XRPUSDT", -4087, t0 + 3);
        assert_eq!(
            active(&mut state, "SOLUSDT", t0 + 4),
            Some((LockKind::AccountReduceOnly, LockScope::Both))
        );
    }

    #[test]
    fn parses_quant_status_documents() {
        let body = br#"{"indicators":{"TRUMPUSDT":[{"isLocked":true,"plannedRecoverTime":1764900000000,"indicator":"UFR","value":0.99,"triggerValue":0.99}],"ACCOUNT":[{"indicator":"TMV","value":3,"triggerValue":10,"plannedRecoverTime":0,"isLocked":false}]},"updateTime":1764890000000}"#;
        let status = parse_quant_status(body, "trumpusdt").unwrap();
        assert_eq!(status.symbol_locked_until_us, Some(1_764_900_000_000_000));
        assert_eq!(status.account_locked_until_us, None);

        let clear = br#"{"indicators":{},"updateTime":1764890000000}"#;
        assert_eq!(
            parse_quant_status(clear, "TRUMPUSDT"),
            Some(QuantStatus {
                symbol_locked_until_us: None,
                account_locked_until_us: None
            })
        );
        assert_eq!(
            parse_quant_status(br#"{"code":-2015,"msg":"Invalid API-key"}"#, "TRUMPUSDT"),
            None
        );
    }

    #[test]
    fn quant_status_releases_or_extends_lock() {
        let mut state = State::default();
        let t0 = 3_000_000_000;
        state.record(UM, "TRUMPUSDT", -4400, t0);
        let locked_until = t0 + 2 * 3_600 * 1_000_000;
        apply_quant_status(
            &mut state,
            UM,
            "TRUMPUSDT",
            &QuantStatus {
                symbol_locked_until_us: Some(locked_until),
                account_locked_until_us: None,
            },
            t0 + 10,
        );
        // Binance's recovery time overrides the 5-minute probe.
        assert!(active(&mut state, "TRUMPUSDT", t0 + REDUCE_ONLY_LOCK_PROBE_US + 1).is_some());
        apply_quant_status(
            &mut state,
            UM,
            "TRUMPUSDT",
            &QuantStatus {
                symbol_locked_until_us: None,
                account_locked_until_us: None,
            },
            t0 + 20,
        );
        assert!(active(&mut state, "TRUMPUSDT", t0 + 21).is_none());
    }

    #[test]
    fn quant_status_account_lock_blocks_all_symbols() {
        let mut state = State::default();
        let t0 = 4_000_000_000;
        state.record(UM, "TRUMPUSDT", -4400, t0);
        apply_quant_status(
            &mut state,
            UM,
            "TRUMPUSDT",
            &QuantStatus {
                symbol_locked_until_us: Some(t0 + 600_000_000),
                account_locked_until_us: Some(t0 + 600_000_000),
            },
            t0 + 1,
        );
        assert_eq!(
            active(&mut state, "BTCUSDT", t0 + 2).map(|(kind, _)| kind),
            Some(LockKind::AccountReduceOnly)
        );
    }
}
