//! Venue-agnostic reduce-only handling for Exec child orders.
//!
//! The core (decision, lock and logging code in this module) is shared by every Exec venue;
//! what a venue/backend contributes is a [`Policy`]:
//!
//! * which new-order reject codes mean "only reduce-only orders are accepted" and for what
//!   scope (symbol or account, one side or both, reducing still possible or not);
//! * which reject codes are only reduce-only conflicts / stale-position races (no lock);
//! * how many working reduce-only orders a side may hold (RapidX / Bitget keep only one);
//! * whether a status endpoint reports when a restriction lifts (Binance `apiTradingStatus`);
//! * whether reduce-only orders are exempt from the venue's minimum notional.
//!
//! Rules, applied per symbol against the signed account position:
//!
//! 1. A child opposite to the position that fits within `|position| - unfilled qty already
//!    working on that side` is a pure reduction and carries `reduceOnly=true` (accounts are
//!    one-way); reduce-only can never open a position, so a stale snapshot can only cost a
//!    rejected order. A child that would cross zero goes out as one ordinary order (close and
//!    open together), so opening never waits behind a reducing child. Only while locked is a
//!    crossing child cut to its reducing part, because the venue refuses the opening anyway.
//! 2. A classified restriction locks the symbol (or account) at once: reducing children still go
//!    out reduce-only, opening children are held locally instead of being retried. When even a
//!    reduce-only child is restricted (or the code says closing is blocked) the lock is *hard*
//!    and every child is held. Locks are released by the policy's status endpoint where one
//!    exists, otherwise re-probed after [`REDUCE_ONLY_LOCK_PROBE_US`]; a fresh reject locks again.
use bytes::Bytes;
use log::{info, warn};
use once_cell::sync::Lazy;
use order_common::{Side, TradingVenue};
use parking_lot::Mutex;
use runtime_common::exchange::Exchange;
use runtime_common::execution_backend::ExecBackend;
use serde_json::Value;
use std::collections::HashMap;
use trade_engine::query_request::{GenericQueryRequest, QueryRequestType};

use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::query_eng_channel::QueryEngHub;
use order_common::{TradeEngineResponse, TradeEngineResponseMessage, TradeRequestType};
use runtime_common::time_util::get_timestamp_us;

const QTY_EPS: f64 = 1e-12;
/// Re-probe interval for restrictions without a status endpoint, and the fallback when the
/// status query is unavailable (Binance's first quantitative level is 5 minutes).
pub const REDUCE_ONLY_LOCK_PROBE_US: i64 = 5 * 60 * 1_000_000;
/// How often a quantitative-rule lock re-queries `apiTradingStatus` (weight 1 per symbol).
pub const QUANT_STATUS_POLL_US: i64 = 30 * 1_000_000;
/// A query that got no answer is re-sent after this long.
const QUANT_STATUS_QUERY_TIMEOUT_US: i64 = 15 * 1_000_000;
/// Per symbol/side throttle for hold and conflict logs.
const LOG_THROTTLE_US: i64 = 30 * 1_000_000;
/// Strategies back off this long after a hold instead of re-evaluating every pass.
pub const HOLD_BACKOFF_US: i64 = 5 * 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockKind {
    /// Binance -4400 Futures Trading Quantitative Rules.
    QuantRule,
    /// Binance -4401 large position holding risk control.
    LargePosition,
    /// Symbol under position risk control / reduce-only phase (Binance -4105..-4107, Bybit
    /// 110023/110042, Bitget 25235/25153).
    PositionRisk,
    /// Symbol restricted by permission, compliance, delisting or suspension (Binance -4189,
    /// OKX 51155, Bybit 30228/110134, Bitget 25104/25105).
    RestrictedSymbol,
    /// Account may only place reduce-only orders (Binance UM -4087, CM -4089).
    AccountReduceOnly,
    /// Account-level risk control, ban or liquidation (RapidX 401045/401053/401061/401118,
    /// Binance CM -4090/-4192, Bybit 110066/10027/110124, Bitget 25012/40092).
    AccountRiskControl,
}

impl LockKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::QuantRule => "quant_rule",
            Self::LargePosition => "large_position",
            Self::PositionRisk => "position_risk",
            Self::RestrictedSymbol => "restricted_symbol",
            Self::AccountReduceOnly => "account_reduce_only",
            Self::AccountRiskControl => "account_risk_control",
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

/// A classified restriction answered to a new order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Restriction {
    pub kind: LockKind,
    pub scope: LockScope,
    /// Applies to every symbol of the account.
    pub account: bool,
    /// Even reducing orders are refused.
    pub hard: bool,
}

const fn symbol(kind: LockKind, scope: LockScope) -> Restriction {
    Restriction {
        kind,
        scope,
        account: false,
        hard: false,
    }
}

const fn symbol_hard(kind: LockKind) -> Restriction {
    Restriction {
        kind,
        scope: LockScope::Both,
        account: false,
        hard: true,
    }
}

const fn account(kind: LockKind, hard: bool) -> Restriction {
    Restriction {
        kind,
        scope: LockScope::Both,
        account: true,
        hard,
    }
}

/// Venue/backend specific part of the reduce-only handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Policy {
    /// Binance USDⓈ-M, native trade engine.
    BinanceUmNative,
    /// Binance COIN-M, native trade engine.
    BinanceCmNative,
    /// OKX swaps, native trade engine.
    OkexSwapNative,
    /// Bybit UTA linear, native trade engine (one-way mode enforced at startup).
    BybitNative,
    /// Bitget UTA futures, native trade engine.
    BitgetNative,
    /// Binance UM / OKX swaps routed through RapidX (RapidX's own error codes).
    RapidX,
}

impl Policy {
    pub fn for_venue_backend(venue: TradingVenue, backend: ExecBackend) -> Option<Self> {
        match (venue, backend) {
            (TradingVenue::BinanceFutures, ExecBackend::Native) => Some(Self::BinanceUmNative),
            (TradingVenue::BinanceCoinFutures, ExecBackend::Native) => Some(Self::BinanceCmNative),
            (TradingVenue::OkexFutures, ExecBackend::Native) => Some(Self::OkexSwapNative),
            (TradingVenue::BybitFutures, ExecBackend::Native) => Some(Self::BybitNative),
            (TradingVenue::BitgetFutures, ExecBackend::Native) => Some(Self::BitgetNative),
            (TradingVenue::BinanceFutures | TradingVenue::OkexFutures, ExecBackend::Ltp) => {
                Some(Self::RapidX)
            }
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::BinanceUmNative => "binance_um_native",
            Self::BinanceCmNative => "binance_cm_native",
            Self::OkexSwapNative => "okex_swap_native",
            Self::BybitNative => "bybit_native",
            Self::BitgetNative => "bitget_native",
            Self::RapidX => "rapidx",
        }
    }

    /// Restriction reported by a new-order reject code.
    pub fn classify(self, code: i32) -> Option<Restriction> {
        use LockKind::*;
        use LockScope::*;
        match self {
            // https://developers.binance.com/docs/derivatives/usds-margined-futures/error-code
            Self::BinanceUmNative => match code {
                -4400 => Some(symbol(QuantRule, Both)),
                -4401 => Some(symbol(LargePosition, Both)),
                -4105 => Some(symbol(PositionRisk, Both)),
                -4106 => Some(symbol(PositionRisk, BuyOnly)),
                -4107 => Some(symbol(PositionRisk, SellOnly)),
                -4189 => Some(symbol(RestrictedSymbol, Both)),
                // Please sign TradFi-Perps agreement contract: every new order on such symbols.
                -4411 => Some(symbol(RestrictedSymbol, Both)),
                -4087 => Some(account(AccountReduceOnly, false)),
                _ => None,
            },
            // https://developers.binance.com/docs/derivatives/coin-margined-futures/error-code
            // (CM -4087 is INVALID_PAIR, so the UM map must not be reused.)
            Self::BinanceCmNative => match code {
                -4189 => Some(symbol(RestrictedSymbol, Both)),
                -4089 => Some(account(AccountReduceOnly, false)),
                -4090 | -4192 => Some(account(AccountRiskControl, true)),
                _ => None,
            },
            // Only codes verified against OKX documentation; others stay ordinary rejects.
            Self::OkexSwapNative => match code {
                51155 => Some(symbol(RestrictedSymbol, Both)),
                _ => None,
            },
            // https://bybit-exchange.github.io/docs/v5/error
            Self::BybitNative => match code {
                110023 | 110042 => Some(symbol(PositionRisk, Both)),
                30228 => Some(symbol(RestrictedSymbol, Both)),
                110134 => Some(symbol_hard(RestrictedSymbol)),
                110066 | 10027 | 110124 => Some(account(AccountRiskControl, true)),
                _ => None,
            },
            // https://www.bitget.com/api-doc/uta/error-code/restapi
            Self::BitgetNative => match code {
                25104 | 25105 => Some(symbol(RestrictedSymbol, Both)),
                25153 | 25235 => Some(symbol(PositionRisk, Both)),
                25012 | 40092 => Some(account(AccountRiskControl, true)),
                _ => None,
            },
            // https://apidocliquidity.readme.io/docs/error-codes
            Self::RapidX => match code {
                401045 => Some(account(AccountRiskControl, false)),
                401053 | 401061 | 401118 => Some(account(AccountRiskControl, true)),
                _ => None,
            },
        }
    }

    /// Reduce-only conflicts and stale-position races: the strategy re-plans, nothing locks.
    pub fn is_conflict(self, code: i32) -> bool {
        match self {
            // -4062 / 51205 (reduceOnly refused by the position mode) cannot happen on the
            // enforced one-way accounts; if one does, it is logged here rather than locked.
            Self::BinanceUmNative => matches!(code, -2022 | -4118 | -4062),
            Self::BinanceCmNative => matches!(code, -2022 | -4112 | -4062),
            Self::OkexSwapNative => matches!(code, 51148 | 51169 | 51170 | 51205),
            Self::BybitNative => matches!(code, 110017),
            Self::BitgetNative => false,
            Self::RapidX => matches!(code, 401047 | 401048 | 401059 | 401068 | 401081 | 401120),
        }
    }

    /// Working reduce-only orders allowed per side before further reducing children wait.
    pub fn max_working_reduce_only_per_side(self) -> Option<usize> {
        match self {
            Self::RapidX | Self::BitgetNative => Some(1),
            _ => None,
        }
    }

    /// Reduce-only orders are exempt from the venue's minimum notional (Binance UM -4164).
    pub fn reduce_only_waives_min_notional(self) -> bool {
        matches!(self, Self::BinanceUmNative)
    }

    fn polls_quant_status(self) -> bool {
        matches!(self, Self::BinanceUmNative)
    }
}

static BACKENDS: Lazy<Mutex<HashMap<Exchange, Option<ExecBackend>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

fn backend_for(exchange: Exchange) -> Option<ExecBackend> {
    *BACKENDS.lock().entry(exchange).or_insert_with(|| {
        ExecBackend::for_exchange(exchange)
            .map_err(|err| {
                warn!("ReduceOnlyLock: cannot resolve execution backend for {exchange:?}: {err:#}")
            })
            .ok()
    })
}

/// Policy for an Exec venue in this process, if the venue is covered.
pub fn policy_for(venue: TradingVenue) -> Option<Policy> {
    let exchange = match venue {
        TradingVenue::BinanceFutures | TradingVenue::BinanceCoinFutures => Exchange::Binance,
        TradingVenue::OkexFutures => Exchange::Okex,
        TradingVenue::BybitFutures => Exchange::Bybit,
        TradingVenue::BitgetFutures => Exchange::Bitget,
        _ => return None,
    };
    Policy::for_venue_backend(venue, backend_for(exchange)?)
}

#[derive(Debug, Clone)]
struct Lock {
    kind: LockKind,
    /// Kind of a non-quantitative restriction that also holds; survives a quant unlock.
    other_kind: Option<LockKind>,
    scope: LockScope,
    hard: bool,
    last_code: i32,
    first_seen_us: i64,
    updated_at_us: i64,
    /// Release time: probe deadline, or the venue's recovery time once known.
    release_at_us: i64,
    hits: u64,
}

impl Lock {
    fn new(restriction: Restriction, code: i32, now_us: i64) -> Self {
        Self {
            kind: restriction.kind,
            other_kind: (restriction.kind != LockKind::QuantRule).then_some(restriction.kind),
            scope: restriction.scope,
            hard: restriction.hard,
            last_code: code,
            first_seen_us: now_us,
            updated_at_us: now_us,
            release_at_us: now_us.saturating_add(REDUCE_ONLY_LOCK_PROBE_US),
            hits: 1,
        }
    }

    fn refresh(&mut self, restriction: Restriction, code: i32, now_us: i64) {
        self.hits = self.hits.saturating_add(1);
        self.updated_at_us = now_us;
        self.last_code = code;
        self.scope = self.scope.merge(restriction.scope);
        self.hard |= restriction.hard;
        if restriction.kind == LockKind::QuantRule {
            self.kind = LockKind::QuantRule;
        } else {
            self.other_kind = Some(restriction.kind);
        }
        // Fresh evidence extends the probe window; never shorten a reported recovery time.
        self.release_at_us = self
            .release_at_us
            .max(now_us.saturating_add(REDUCE_ONLY_LOCK_PROBE_US));
    }
}

/// Lock as seen by the send path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockView {
    pub kind: LockKind,
    pub scope: LockScope,
    pub hard: bool,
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
    /// (venue, symbol, tag) -> last log time
    log_marks: HashMap<(TradingVenue, String, &'static str), i64>,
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

impl State {
    /// Records a restriction; returns `(fresh, lock after the update)`.
    fn record(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        restriction: Restriction,
        code: i32,
        now_us: i64,
    ) -> (bool, Lock) {
        let existing = if restriction.account {
            self.account.get_mut(&venue)
        } else {
            self.symbols.get_mut(&(venue, symbol_key(symbol)))
        };
        if let Some(lock) = existing {
            lock.refresh(restriction, code, now_us);
            return (false, lock.clone());
        }
        let lock = Lock::new(restriction, code, now_us);
        if restriction.account {
            self.account.insert(venue, lock.clone());
        } else {
            self.symbols
                .insert((venue, symbol_key(symbol)), lock.clone());
        }
        (true, lock)
    }

    /// Drops locks whose release time passed; returns the merged active lock for (venue, symbol).
    fn active(&mut self, venue: TradingVenue, symbol: &str, now_us: i64) -> Option<LockView> {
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
        let view = |lock: &Lock| LockView {
            kind: lock.kind,
            scope: lock.scope,
            hard: lock.hard,
        };
        match (self.symbols.get(&key), self.account.get(&venue)) {
            (Some(symbol_lock), Some(account_lock)) => Some(LockView {
                kind: account_lock.kind,
                scope: symbol_lock.scope.merge(account_lock.scope),
                hard: symbol_lock.hard || account_lock.hard,
            }),
            (Some(lock), None) | (None, Some(lock)) => Some(view(lock)),
            (None, None) => None,
        }
    }

    fn should_log(
        &mut self,
        venue: TradingVenue,
        symbol: &str,
        tag: &'static str,
        now_us: i64,
    ) -> bool {
        let mark = self
            .log_marks
            .entry((venue, symbol_key(symbol), tag))
            .or_insert(i64::MIN);
        if now_us.saturating_sub(*mark) < LOG_THROTTLE_US {
            return false;
        }
        *mark = now_us;
        true
    }
}

fn log_release(venue: TradingVenue, symbol: &str, lock: &Lock, how: &str) {
    info!(
        "ReduceOnlyLock: released venue={:?} symbol={} kind={} scope={} hard={} last_code={} hits={} held_ms={} how={}",
        venue,
        symbol,
        lock.kind.as_str(),
        lock.scope.as_str(),
        lock.hard,
        lock.last_code,
        lock.hits,
        (lock.updated_at_us.max(lock.release_at_us) - lock.first_seen_us).max(0) / 1_000,
        how
    );
}

/// Records a new-order reject. Returns true when the code is a restriction of the venue policy.
pub fn record_new_order_reject(
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    order_reduce_only: bool,
    code: i32,
    now_us: i64,
) -> bool {
    let Some(policy) = policy_for(venue) else {
        return false;
    };
    record_with_policy(policy, venue, symbol, side, order_reduce_only, code, now_us)
}

fn record_with_policy(
    policy: Policy,
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    order_reduce_only: bool,
    code: i32,
    now_us: i64,
) -> bool {
    if policy.is_conflict(code) {
        let mut state = STATE.lock();
        if state.should_log(venue, symbol, "conflict", now_us) {
            warn!(
                "ReduceOnlyLock: reduce-only conflict/stale-position reject policy={} venue={:?} symbol={} side={:?} code={} reduce_only={}; strategy re-plans, no lock",
                policy.as_str(),
                venue,
                symbol,
                side,
                code,
                order_reduce_only
            );
        }
        return false;
    }
    let Some(restriction) = policy.classify(code) else {
        return false;
    };
    record_restriction(
        policy,
        venue,
        symbol,
        side,
        order_reduce_only,
        code,
        restriction,
        "error_code",
        now_us,
    );
    true
}

#[allow(clippy::too_many_arguments)]
fn record_restriction(
    policy: Policy,
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    order_reduce_only: bool,
    code: i32,
    mut restriction: Restriction,
    matched_by: &str,
    now_us: i64,
) {
    // A reduce-only order refused by a restriction means closing is blocked as well.
    restriction.hard |= order_reduce_only;
    let (fresh, lock, newly_hard) = {
        let mut state = STATE.lock();
        let was_hard = if restriction.account {
            state.account.get(&venue).map(|lock| lock.hard)
        } else {
            state
                .symbols
                .get(&(venue, symbol_key(symbol)))
                .map(|lock| lock.hard)
        };
        let (fresh, lock) = state.record(venue, symbol, restriction, code, now_us);
        (fresh, lock.clone(), was_hard == Some(false) && lock.hard)
    };
    if fresh || newly_hard {
        warn!(
            "ReduceOnlyLock: locked policy={} venue={:?} symbol={} kind={} scope={} hard={} code={} side={:?} reduce_only={}; {}",
            policy.as_str(),
            venue,
            if restriction.account { "ACCOUNT" } else { symbol },
            lock.kind.as_str(),
            lock.scope.as_str(),
            lock.hard,
            code,
            side,
            order_reduce_only,
            if lock.hard {
                "all children held"
            } else {
                "opening children held, reducing children sent reduceOnly"
            }
        );
        if matched_by != "error_code" {
            warn!(
                "ReduceOnlyLock: code={code} is not in the {} table but its message matched restriction keywords; consider adding it",
                policy.as_str()
            );
        }
    }
}

/// Decision for one child order.
#[derive(Debug, Clone, PartialEq)]
pub enum ReduceOnlyDecision {
    /// Send as planned, without the reduce-only flag.
    Normal,
    /// Reducing child: send `reduceOnly=true` with at most `max_base` base qty.
    ReduceOnly { max_base: f64, locked: bool },
    /// Nothing may be sent now.
    Hold { reason: String },
}

/// Inputs of the pure decision.
#[derive(Debug, Clone, Copy)]
pub struct DecisionInput {
    pub side: Side,
    /// Signed account position (base).
    pub position_base: f64,
    /// Unfilled base qty of every working order on `side` (reduce-only or not).
    pub working_same_side_base: f64,
    /// Working reduce-only orders on `side`.
    pub working_reduce_only_orders: usize,
    pub lock: Option<LockView>,
}

/// Pure decision used by the Exec send path.
pub fn decide(policy: Policy, input: DecisionInput) -> ReduceOnlyDecision {
    decide_with_working_orders(policy, input.side, input.position_base, input.lock, || {
        (
            input.working_same_side_base,
            input.working_reduce_only_orders,
        )
    })
}

fn decide_with_working_orders(
    policy: Policy,
    side: Side,
    position_base: f64,
    lock: Option<LockView>,
    working_orders: impl FnOnce() -> (f64, usize),
) -> ReduceOnlyDecision {
    let locked = lock.filter(|lock| lock.hard || lock.scope.covers(side));
    if let Some(lock) = locked.filter(|lock| lock.hard) {
        return ReduceOnlyDecision::Hold {
            reason: format!(
                "{} 硬锁定：交易所连减仓单也拒绝，全部子单暂停",
                lock.kind.as_str()
            ),
        };
    }
    let opposite = (side == Side::Sell && position_base > QTY_EPS)
        || (side == Side::Buy && position_base < -QTY_EPS);
    let working = opposite.then(working_orders);
    if let Some((working_same_side_base, working_reduce_only_orders)) = working {
        let available = position_base.abs() - working_same_side_base.max(0.0);
        if available > QTY_EPS {
            if let Some(max) = policy.max_working_reduce_only_per_side() {
                if working_reduce_only_orders >= max {
                    if locked.is_none() {
                        // One-way mode: an ordinary opposite order reduces as well, and a
                        // second reduce-only order would replace / be refused by the venue.
                        return ReduceOnlyDecision::Normal;
                    }
                    return ReduceOnlyDecision::Hold {
                        reason: format!(
                            "{} 只允许同方向 {} 笔在途减仓单，等待其结束",
                            policy.as_str(),
                            max
                        ),
                    };
                }
            }
            return ReduceOnlyDecision::ReduceOnly {
                max_base: available,
                locked: locked.is_some(),
            };
        }
        // Everything reducible is already working: this child opens beyond the position.
    }
    if let Some(lock) = locked {
        let working_detail = working
            .map(|(qty, _)| format!(" working_same_side={qty:.8}"))
            .unwrap_or_default();
        return ReduceOnlyDecision::Hold {
            reason: format!(
                "{} 锁定中（{}），交易所只接受减仓单，开仓暂停 position={position_base:.8}{working_detail}",
                lock.kind.as_str(),
                lock.scope.as_str(),
            ),
        };
    }
    ReduceOnlyDecision::Normal
}

/// Applies a decision to a child's venue/base quantities: `(qty_venue, qty_base, reduce_only)`,
/// or the reason nothing may be sent.
pub fn apply_to_child(
    decision: &ReduceOnlyDecision,
    qty_venue: f64,
    qty_base: f64,
    qty_multiplier: f64,
    qty_step: Option<f64>,
) -> Result<(f64, f64, bool), String> {
    match decision {
        ReduceOnlyDecision::Normal => Ok((qty_venue, qty_base, false)),
        ReduceOnlyDecision::Hold { reason } => Err(reason.clone()),
        ReduceOnlyDecision::ReduceOnly { max_base, locked } => {
            let step = qty_step.filter(|step| step.is_finite() && *step > 0.0);
            let multiplier = if qty_multiplier.is_finite() && qty_multiplier > 0.0 {
                qty_multiplier
            } else {
                0.0
            };
            let tolerance = step.map_or(QTY_EPS, |step| step * 1e-6 * multiplier.max(1.0));
            if qty_base <= max_base + tolerance {
                return Ok((qty_venue, qty_base, true));
            }
            if !*locked {
                // Crossing zero while unlocked: one ordinary order closes and opens in one-way
                // mode. Splitting it would make the opening wait for the reducing part to fill
                // (a resting maker child for a dust position could block the opening forever).
                return Ok((qty_venue, qty_base, false));
            }
            // Locked: the venue accepts only reduce-only, so send the reducing part alone.
            let mut capped_venue = if multiplier > 0.0 {
                max_base / multiplier
            } else {
                0.0
            };
            if let Some(step) = step {
                capped_venue = ((capped_venue + step * 1e-6) / step).floor() * step;
            }
            if capped_venue > QTY_EPS {
                return Ok((capped_venue, capped_venue * multiplier, true));
            }
            Err(format!(
                "锁定中，可减仓数量 {max_base:.8} 不足一个下单步长，暂不下单"
            ))
        }
    }
}

/// Active lock for a venue/symbol, releasing expired locks first.
pub fn active_lock(venue: TradingVenue, symbol: &str, now_us: i64) -> Option<LockView> {
    STATE.lock().active(venue, symbol, now_us)
}

/// Working orders of the account on `side`: (unfilled base qty, reduce-only order count).
fn working_same_side(venue: TradingVenue, symbol: &str, side: Side) -> (f64, usize) {
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return (0.0, 0);
    };
    let mgr = order_mgr.borrow();
    mgr.active_orders()
        .filter(|order| {
            order.venue == venue && order.side == side && order.symbol.eq_ignore_ascii_case(symbol)
        })
        .fold((0.0, 0), |(qty, count), order| {
            let unfilled =
                (order.quantity - order.cumulative_filled_quantity).max(0.0) * order.qty_multiplier;
            (
                qty + unfilled,
                count + usize::from(order.reduce_only && unfilled > QTY_EPS),
            )
        })
}

/// Exec send-path decision for one child order.
pub fn exec_child_decision(venue: TradingVenue, symbol: &str, side: Side) -> ReduceOnlyDecision {
    let Some(policy) = policy_for(venue) else {
        return ReduceOnlyDecision::Normal;
    };
    let now_us = get_timestamp_us();
    decide_with_working_orders(
        policy,
        side,
        MonitorChannel::instance().get_position_qty(symbol, venue),
        active_lock(venue, symbol, now_us),
        || working_same_side(venue, symbol, side),
    )
}

/// Plans one Exec child: `Some((qty_venue, qty_base, reduce_only))` to send, `None` to hold.
/// Logs holds (throttled per symbol/side) and capped zero-crossing children.
#[allow(clippy::too_many_arguments)]
pub fn plan_exec_child(
    role: &str,
    strategy_id: i32,
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    qty_venue: f64,
    qty_base: f64,
    qty_multiplier: f64,
    qty_step: Option<f64>,
) -> Option<(f64, f64, bool)> {
    let decision = exec_child_decision(venue, symbol, side);
    match apply_to_child(&decision, qty_venue, qty_base, qty_multiplier, qty_step) {
        Ok(planned) => {
            if planned.1 + QTY_EPS < qty_base {
                info!(
                    "{role}: strategy_id={strategy_id} symbol={symbol} side={side:?} reduce-only child capped at position qty_base={:.8} planned_base={:.8}; remainder re-planned once flat",
                    planned.1, qty_base
                );
            }
            Some(planned)
        }
        Err(reason) => {
            let now_us = get_timestamp_us();
            let tag = if side == Side::Buy {
                "hold_buy"
            } else {
                "hold_sell"
            };
            if STATE.lock().should_log(venue, symbol, tag, now_us) {
                warn!(
                    "{role}: strategy_id={strategy_id} symbol={symbol} side={side:?} 只减仓暂停下单: {reason}"
                );
            }
            None
        }
    }
}

/// True when trading `remaining_base` on `side` is a pure reduction that goes out reduce-only on
/// a venue exempting reduce-only orders from the minimum notional, so the strategy may size it
/// below that minimum. Zero-crossing children are ordinary orders and keep the minimum.
pub fn reduce_only_child_waives_min_notional(
    venue: TradingVenue,
    symbol: &str,
    side: Side,
    remaining_base: f64,
) -> bool {
    if !policy_for(venue).is_some_and(Policy::reduce_only_waives_min_notional) {
        return false;
    }
    matches!(
        exec_child_decision(venue, symbol, side),
        ReduceOnlyDecision::ReduceOnly { max_base, .. } if remaining_base.abs() <= max_base + QTY_EPS
    )
}

// ---------------------------------------------------------------------------------------------
// Status polling (Binance apiTradingStatus)

/// Sends `apiTradingStatus` for every quantitative-rule lock that is due.
fn drive_quant_status_poll(binance_standard: bool, now_us: i64) {
    let due: Vec<(i64, TradingVenue, String)> = {
        let mut state = STATE.lock();
        let keys: Vec<(TradingVenue, String)> = state
            .symbols
            .iter()
            .filter(|(key, lock)| {
                lock.kind == LockKind::QuantRule
                    && policy_for(key.0).is_some_and(Policy::polls_quant_status)
            })
            .map(|(key, _)| key.clone())
            .collect();
        state.quant_polls.retain(|key, _| keys.contains(key));
        let mut due = Vec::new();
        for key in keys {
            let id = state.next_query_id;
            let poll = state.quant_polls.entry(key.clone()).or_default();
            let waiting = poll.in_flight.is_some()
                && now_us.saturating_sub(poll.last_sent_us) < QUANT_STATUS_QUERY_TIMEOUT_US;
            if waiting || now_us.saturating_sub(poll.last_sent_us) < QUANT_STATUS_POLL_US {
                continue;
            }
            poll.last_sent_us = now_us;
            let stale = poll.in_flight.replace(id);
            state.next_query_id = state.next_query_id.wrapping_add(1);
            if let Some(stale) = stale {
                state.queries.remove(&stale);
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
        return None;
    }
    // Binance returns `"indicators": {}` (or omits the symbol) when nothing is triggered.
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
    let key = (venue, symbol_key(symbol));
    match status.symbol_locked_until_us {
        Some(until) => {
            if let Some(lock) = state.symbols.get_mut(&key) {
                // Hold until Binance's recovery time; re-check then.
                let until = if until > now_us {
                    until
                } else {
                    now_us + QUANT_STATUS_POLL_US
                };
                if lock.release_at_us != until {
                    info!(
                        "ReduceOnlyLock: Binance confirms quant lock venue={:?} symbol={} planned_recover_ms={} remaining_s={}",
                        venue,
                        key.1,
                        until / 1_000,
                        (until - now_us).max(0) / 1_000_000
                    );
                }
                lock.release_at_us = until;
            }
        }
        None => {
            let other = state.symbols.get(&key).map(|lock| lock.other_kind);
            match other {
                // Another restriction also holds: keep it until its own probe deadline.
                Some(Some(other)) => {
                    if let Some(lock) = state.symbols.get_mut(&key) {
                        if lock.kind == LockKind::QuantRule {
                            lock.kind = other;
                            info!(
                                "ReduceOnlyLock: quant lock lifted venue={:?} symbol={} but {} remains until probe",
                                venue,
                                key.1,
                                other.as_str()
                            );
                        }
                    }
                    state.quant_polls.remove(&key);
                }
                Some(None) => {
                    if let Some(lock) = state.symbols.remove(&key) {
                        state.quant_polls.remove(&key);
                        log_release(venue, &key.1, &lock, "apiTradingStatus_unlocked");
                    }
                }
                None => {}
            }
        }
    }
    if let Some(until) = status.account_locked_until_us {
        let lock = state.account.entry(venue).or_insert_with(|| {
            warn!(
                "ReduceOnlyLock: Binance reports ACCOUNT quant lock venue={:?} via symbol={}; whole account reduce-only",
                venue, key.1
            );
            Lock::new(account(LockKind::AccountReduceOnly, false), -4400, now_us)
        });
        lock.release_at_us = lock
            .release_at_us
            .max(until.max(now_us + QUANT_STATUS_POLL_US));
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
/// the local order (symbol/side/reduce-only) still exists.
pub fn observe_trade_engine_response(response: &TradeEngineResponseMessage) {
    if response.is_request_success() || response.is_action_result_unknown() {
        return;
    }
    if !TradeRequestType::try_from(response.req_type()).is_ok_and(TradeRequestType::is_new_order) {
        return;
    }
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return;
    };
    let order = order_mgr.borrow().get(response.client_order_id());
    let Some(order) = order else {
        return;
    };
    let Some(policy) = policy_for(order.venue) else {
        return;
    };
    let code = response.error_code();
    let now_us = get_timestamp_us();
    if policy.classify(code).is_none() && !policy.is_conflict(code) {
        // Unknown code whose message says opening is refused / only reduce-only is accepted.
        if let Some(restriction) = restriction_from_hint(response.restriction_hint()) {
            record_restriction(
                policy,
                order.venue,
                &order.symbol,
                order.side,
                order.reduce_only,
                code,
                restriction,
                "message_keywords",
                now_us,
            );
        }
        return;
    }
    record_with_policy(
        policy,
        order.venue,
        &order.symbol,
        order.side,
        order.reduce_only,
        code,
        now_us,
    );
}

/// Symbol restriction implied by trade_engine's message-keyword hint.
fn restriction_from_hint(hint: u8) -> Option<Restriction> {
    let scope = match hint {
        order_common::RESTRICTION_HINT_BOTH => LockScope::Both,
        order_common::RESTRICTION_HINT_BUY => LockScope::BuyOnly,
        order_common::RESTRICTION_HINT_SELL => LockScope::SellOnly,
        _ => return None,
    };
    Some(symbol(LockKind::RestrictedSymbol, scope))
}

#[cfg(test)]
mod tests {
    use super::*;

    const UM: TradingVenue = TradingVenue::BinanceFutures;
    const BN: Policy = Policy::BinanceUmNative;

    fn input(side: Side, position: f64, working: f64, lock: Option<LockView>) -> DecisionInput {
        DecisionInput {
            side,
            position_base: position,
            working_same_side_base: working,
            working_reduce_only_orders: 0,
            lock,
        }
    }

    fn lock(kind: LockKind, scope: LockScope, hard: bool) -> Option<LockView> {
        Some(LockView { kind, scope, hard })
    }

    fn active(state: &mut State, symbol: &str, now_us: i64) -> Option<(LockKind, LockScope)> {
        state
            .active(UM, symbol, now_us)
            .map(|lock| (lock.kind, lock.scope))
    }

    fn record(state: &mut State, policy: Policy, symbol: &str, code: i32, now_us: i64) -> bool {
        match policy.classify(code) {
            Some(restriction) => {
                state.record(UM, symbol, restriction, code, now_us);
                true
            }
            None => false,
        }
    }

    #[test]
    fn tradfi_agreement_and_message_hints_lock_the_symbol() {
        assert_eq!(
            BN.classify(-4411),
            Some(symbol(LockKind::RestrictedSymbol, LockScope::Both))
        );
        assert_eq!(
            restriction_from_hint(order_common::RESTRICTION_HINT_BUY).map(|r| r.scope),
            Some(LockScope::BuyOnly)
        );
        assert_eq!(
            restriction_from_hint(order_common::RESTRICTION_HINT_SELL).map(|r| r.scope),
            Some(LockScope::SellOnly)
        );
        assert!(restriction_from_hint(order_common::RESTRICTION_HINT_BOTH)
            .is_some_and(|r| !r.account && !r.hard));
        assert_eq!(
            restriction_from_hint(order_common::RESTRICTION_HINT_NONE),
            None
        );
    }

    #[test]
    fn policies_classify_their_own_codes() {
        assert_eq!(
            BN.classify(-4400),
            Some(symbol(LockKind::QuantRule, LockScope::Both))
        );
        assert_eq!(
            BN.classify(-4106),
            Some(symbol(LockKind::PositionRisk, LockScope::BuyOnly))
        );
        assert_eq!(
            BN.classify(-4107),
            Some(symbol(LockKind::PositionRisk, LockScope::SellOnly))
        );
        assert!(BN.classify(-4087).is_some_and(|r| r.account && !r.hard));
        assert_eq!(BN.classify(-2019), None);
        assert!(BN.is_conflict(-2022) && BN.is_conflict(-4118));
        // CM -4087 is INVALID_PAIR, not a restriction.
        assert_eq!(Policy::BinanceCmNative.classify(-4087), None);
        assert!(Policy::BinanceCmNative
            .classify(-4089)
            .is_some_and(|r| r.account));
        assert!(Policy::RapidX
            .classify(401061)
            .is_some_and(|r| r.account && r.hard));
        assert!(Policy::RapidX
            .classify(401045)
            .is_some_and(|r| r.account && !r.hard));
        assert_eq!(Policy::RapidX.classify(-4400), None);
        assert!(Policy::RapidX.is_conflict(401059));
        assert!(Policy::OkexSwapNative.classify(51155).is_some());
        assert!(Policy::OkexSwapNative.is_conflict(51169));
        assert!(Policy::BybitNative
            .classify(110023)
            .is_some_and(|r| !r.account && !r.hard));
        assert!(Policy::BybitNative
            .classify(110134)
            .is_some_and(|r| !r.account && r.hard));
        assert!(Policy::BitgetNative
            .classify(25012)
            .is_some_and(|r| r.account && r.hard));
        assert_eq!(
            Policy::for_venue_backend(UM, ExecBackend::Ltp),
            Some(Policy::RapidX)
        );
        assert_eq!(
            Policy::for_venue_backend(TradingVenue::BybitFutures, ExecBackend::Ltp),
            None
        );
        assert_eq!(
            Policy::for_venue_backend(TradingVenue::GateFutures, ExecBackend::Native),
            None
        );
    }

    #[test]
    fn opening_flat_and_hard_locked_children_skip_working_order_scan() {
        let soft_buy = lock(LockKind::PositionRisk, LockScope::BuyOnly, false);
        let hard_buy = lock(LockKind::PositionRisk, LockScope::BuyOnly, true);
        let skip_scan = || panic!("working orders cannot affect this decision");
        for (side, position, lock) in [
            (Side::Buy, 2.0, None),
            (Side::Sell, -2.0, soft_buy),
            (Side::Sell, 0.0, None),
        ] {
            assert_eq!(
                decide_with_working_orders(BN, side, position, lock, skip_scan),
                ReduceOnlyDecision::Normal
            );
        }
        for (side, position, lock) in [
            (Side::Buy, 0.0, soft_buy),
            (Side::Buy, 2.0, soft_buy),
            (Side::Sell, 2.0, hard_buy),
        ] {
            assert!(matches!(
                decide_with_working_orders(BN, side, position, lock, skip_scan),
                ReduceOnlyDecision::Hold { .. }
            ));
        }
    }

    #[test]
    fn opposite_side_is_reduce_only_and_capped_by_all_working_orders() {
        assert_eq!(
            decide(BN, input(Side::Sell, 10.0, 0.0, None)),
            ReduceOnlyDecision::ReduceOnly {
                max_base: 10.0,
                locked: false
            }
        );
        // A normal sell of 5 already working also counts (Binance -4118 otherwise).
        assert_eq!(
            decide(BN, input(Side::Sell, 10.0, 5.0, None)),
            ReduceOnlyDecision::ReduceOnly {
                max_base: 5.0,
                locked: false
            }
        );
        // Same side as the position: normal opening order.
        assert_eq!(
            decide(BN, input(Side::Buy, 10.0, 0.0, None)),
            ReduceOnlyDecision::Normal
        );
        assert_eq!(
            decide(BN, input(Side::Sell, 0.0, 0.0, None)),
            ReduceOnlyDecision::Normal
        );
    }

    #[test]
    fn fully_covered_position_opens_normally_when_unlocked() {
        assert_eq!(
            decide(BN, input(Side::Sell, 5.0, 5.0, None)),
            ReduceOnlyDecision::Normal
        );
        assert!(matches!(
            decide(
                BN,
                input(
                    Side::Sell,
                    5.0,
                    5.0,
                    lock(LockKind::QuantRule, LockScope::Both, false)
                )
            ),
            ReduceOnlyDecision::Hold { .. }
        ));
    }

    #[test]
    fn every_policy_flags_reducing_children() {
        for policy in [
            Policy::RapidX,
            Policy::OkexSwapNative,
            Policy::BinanceCmNative,
            Policy::BitgetNative,
            Policy::BybitNative,
        ] {
            assert!(matches!(
                decide(policy, input(Side::Sell, 10.0, 0.0, None)),
                ReduceOnlyDecision::ReduceOnly { locked: false, .. }
            ));
            // Adding to the position is never touched.
            assert_eq!(
                decide(policy, input(Side::Buy, 10.0, 0.0, None)),
                ReduceOnlyDecision::Normal
            );
            assert_eq!(
                decide(
                    policy,
                    input(
                        Side::Sell,
                        10.0,
                        0.0,
                        lock(LockKind::AccountRiskControl, LockScope::Both, false)
                    )
                ),
                ReduceOnlyDecision::ReduceOnly {
                    max_base: 10.0,
                    locked: true
                }
            );
        }
        assert!(Policy::OkexSwapNative.is_conflict(51205));
    }

    #[test]
    fn single_reduce_only_venues_keep_one_working_order_per_side() {
        let mut locked_input = input(
            Side::Sell,
            10.0,
            2.0,
            lock(LockKind::AccountRiskControl, LockScope::Both, false),
        );
        locked_input.working_reduce_only_orders = 1;
        let mut unlocked_input = locked_input;
        unlocked_input.lock = None;
        for policy in [Policy::RapidX, Policy::BitgetNative] {
            assert!(matches!(
                decide(policy, locked_input),
                ReduceOnlyDecision::Hold { .. }
            ));
            // Unlocked: the next reducing child goes out as an ordinary order.
            assert_eq!(decide(policy, unlocked_input), ReduceOnlyDecision::Normal);
        }
        assert!(matches!(
            decide(BN, locked_input),
            ReduceOnlyDecision::ReduceOnly { .. }
        ));
    }

    #[test]
    fn lock_holds_opening_but_allows_reducing_unless_hard() {
        let soft = lock(LockKind::QuantRule, LockScope::Both, false);
        assert!(matches!(
            decide(BN, input(Side::Buy, 10.0, 0.0, soft)),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert!(matches!(
            decide(BN, input(Side::Buy, 0.0, 0.0, soft)),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert_eq!(
            decide(BN, input(Side::Sell, 10.0, 0.0, soft)),
            ReduceOnlyDecision::ReduceOnly {
                max_base: 10.0,
                locked: true
            }
        );
        let hard = lock(LockKind::PositionRisk, LockScope::BuyOnly, true);
        assert!(matches!(
            decide(BN, input(Side::Sell, 10.0, 0.0, hard)),
            ReduceOnlyDecision::Hold { .. }
        ));
    }

    #[test]
    fn side_scoped_lock_only_blocks_that_side() {
        let buy_locked = lock(LockKind::PositionRisk, LockScope::BuyOnly, false);
        assert!(matches!(
            decide(BN, input(Side::Buy, 0.0, 0.0, buy_locked)),
            ReduceOnlyDecision::Hold { .. }
        ));
        assert_eq!(
            decide(BN, input(Side::Sell, 0.0, 0.0, buy_locked)),
            ReduceOnlyDecision::Normal
        );
        assert_eq!(
            decide(BN, input(Side::Buy, -2.0, 0.0, buy_locked)),
            ReduceOnlyDecision::ReduceOnly {
                max_base: 2.0,
                locked: true
            }
        );
    }

    #[test]
    fn crossing_zero_is_one_ordinary_order_unless_locked() {
        // Long 10, sell 15 (target short 5): one ordinary order, opening is never delayed.
        let decision = decide(BN, input(Side::Sell, 10.0, 0.0, None));
        assert_eq!(
            apply_to_child(&decision, 15.0, 15.0, 1.0, Some(1.0)),
            Ok((15.0, 15.0, false))
        );
        // Dust opposite position (the COMPUSDT case) does not hold the opening either.
        let decision = decide(BN, input(Side::Buy, -0.001, 0.0, None));
        assert_eq!(
            apply_to_child(&decision, 13.785, 13.785, 1.0, Some(0.001)),
            Ok((13.785, 13.785, false))
        );
        // Locked: only the reducing part may go out, reduce-only.
        let locked = lock(LockKind::QuantRule, LockScope::Both, false);
        let decision = decide(BN, input(Side::Sell, 10.0, 0.0, locked));
        assert_eq!(
            apply_to_child(&decision, 15.0, 15.0, 1.0, Some(1.0)),
            Ok((10.0, 10.0, true))
        );
        assert_eq!(
            apply_to_child(&decision, 4.0, 4.0, 1.0, Some(1.0)),
            Ok((4.0, 4.0, true))
        );
        let decision = decide(BN, input(Side::Sell, 10.5, 0.0, locked));
        assert_eq!(
            apply_to_child(&decision, 15.0, 15.0, 1.0, Some(1.0)),
            Ok((10.0, 10.0, true))
        );
        // Large quantities: float noise must not drop a whole step.
        let decision = decide(BN, input(Side::Sell, 123_456.0, 0.0, locked));
        assert_eq!(
            apply_to_child(&decision, 200_000.0, 200_000.0, 1.0, Some(1.0)),
            Ok((123_456.0, 123_456.0, true))
        );
    }

    #[test]
    fn sub_step_remainder_sends_normally_unless_locked() {
        let decision = decide(BN, input(Side::Sell, 0.4, 0.0, None));
        assert_eq!(
            apply_to_child(&decision, 3.0, 3.0, 1.0, Some(1.0)),
            Ok((3.0, 3.0, false))
        );
        let decision = decide(
            BN,
            input(
                Side::Sell,
                0.4,
                0.0,
                lock(LockKind::QuantRule, LockScope::Both, false),
            ),
        );
        assert!(apply_to_child(&decision, 3.0, 3.0, 1.0, Some(1.0)).is_err());
        assert_eq!(
            apply_to_child(&ReduceOnlyDecision::Normal, 3.0, 3.0, 1.0, Some(1.0)),
            Ok((3.0, 3.0, false))
        );
    }

    #[test]
    fn reject_locks_immediately_and_releases_after_probe_deadline() {
        let mut state = State::default();
        let t0 = 1_000_000_000;
        assert!(!record(&mut state, BN, "ethusdt", -2019, t0));
        assert!(active(&mut state, "ETHUSDT", t0).is_none());
        assert!(record(&mut state, BN, "ethusdt", -4105, t0));
        assert_eq!(
            active(&mut state, "ETHUSDT", t0 + 1),
            Some((LockKind::PositionRisk, LockScope::Both))
        );
        assert!(active(&mut state, "BTCUSDT", t0 + 1).is_none());
        assert!(active(&mut state, "ETHUSDT", t0 + REDUCE_ONLY_LOCK_PROBE_US).is_none());
    }

    #[test]
    fn repeated_reject_extends_probe_deadline() {
        let mut state = State::default();
        let t0 = 1_500_000_000;
        record(&mut state, BN, "WLFIUSDT", -4105, t0);
        let later = t0 + REDUCE_ONLY_LOCK_PROBE_US - 1;
        record(&mut state, BN, "WLFIUSDT", -4105, later);
        assert!(active(&mut state, "WLFIUSDT", t0 + REDUCE_ONLY_LOCK_PROBE_US + 1).is_some());
        assert!(active(&mut state, "WLFIUSDT", later + REDUCE_ONLY_LOCK_PROBE_US).is_none());
    }

    #[test]
    fn side_locks_merge_and_account_lock_covers_every_symbol() {
        let mut state = State::default();
        let t0 = 2_000_000_000;
        record(&mut state, BN, "PROMUSDT", -4106, t0);
        assert_eq!(
            active(&mut state, "PROMUSDT", t0),
            Some((LockKind::PositionRisk, LockScope::BuyOnly))
        );
        record(&mut state, BN, "PROMUSDT", -4107, t0 + 1);
        assert_eq!(
            active(&mut state, "PROMUSDT", t0 + 2),
            Some((LockKind::PositionRisk, LockScope::Both))
        );
        record(&mut state, BN, "XRPUSDT", -4087, t0 + 3);
        assert_eq!(
            active(&mut state, "SOLUSDT", t0 + 4),
            Some((LockKind::AccountReduceOnly, LockScope::Both))
        );
    }

    #[test]
    fn rejected_reduce_only_child_makes_the_lock_hard() {
        let mut state = State::default();
        let t0 = 2_500_000_000;
        let mut restriction = BN.classify(-4105).unwrap();
        restriction.hard = true;
        state.record(UM, "ABCUSDT", restriction, -4105, t0);
        assert!(state
            .active(UM, "ABCUSDT", t0 + 1)
            .is_some_and(|lock| lock.hard));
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
        record(&mut state, BN, "TRUMPUSDT", -4400, t0);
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
    fn quant_unlock_keeps_other_restriction() {
        let mut state = State::default();
        let t0 = 3_500_000_000;
        record(&mut state, BN, "MIXUSDT", -4105, t0);
        record(&mut state, BN, "MIXUSDT", -4400, t0 + 1);
        apply_quant_status(
            &mut state,
            UM,
            "MIXUSDT",
            &QuantStatus {
                symbol_locked_until_us: None,
                account_locked_until_us: None,
            },
            t0 + 2,
        );
        assert_eq!(
            active(&mut state, "MIXUSDT", t0 + 3),
            Some((LockKind::PositionRisk, LockScope::Both))
        );
    }

    #[test]
    fn quant_status_account_lock_blocks_all_symbols_and_never_shortens() {
        let mut state = State::default();
        let t0 = 4_000_000_000;
        record(&mut state, BN, "TRUMPUSDT", -4400, t0);
        let far = t0 + 3_600_000_000;
        apply_quant_status(
            &mut state,
            UM,
            "TRUMPUSDT",
            &QuantStatus {
                symbol_locked_until_us: Some(far),
                account_locked_until_us: Some(far),
            },
            t0 + 1,
        );
        apply_quant_status(
            &mut state,
            UM,
            "TRUMPUSDT",
            &QuantStatus {
                symbol_locked_until_us: Some(far),
                account_locked_until_us: Some(t0 + 600_000_000),
            },
            t0 + 2,
        );
        assert_eq!(
            active(&mut state, "BTCUSDT", far - 1).map(|(kind, _)| kind),
            Some(LockKind::AccountReduceOnly)
        );
    }
}
