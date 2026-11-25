use crate::{
    contract::ContractKey,
    decimal::DecimalValue,
    price::PriceScale,
    proto::{
        market_data_2::{
            market_data_subscription::{DomType, Level as SubscriptionLevel},
            quote::{Indicator, SalesCondition, Type},
            MarketDataSubscriptionStatus, MarketValues, Quote, RealTimeMarketData, TradingState,
        },
        metadata_2::ContractMetadata,
        user_session_2::RealTimeCollapsingLevel as Collapse,
    },
    session::BaseTime,
};
use anyhow::{ensure, Result};
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

const RECENT_TRADES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Reason {
    Queued = 1,
    AwaitingSnapshot = 2,
    Active = 3,
    Disconnected = 4,
    Rejected = 5,
    Collapsed = 6,
    NoBaseline = 7,
    Stale = 8,
    InvalidBbo = 9,
    RulesChanged = 10,
    UnknownScale = 11,
    Delayed = 12,
    Malformed = 13,
    SessionEnded = 14,
    LocalLoss = 15,
    NonPositivePrice = 16,
    UnknownQuantity = 17,
    CrossedDom = 18,
    MetadataDisconnected = 19,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedStatus {
    pub generation: u64,
    pub rules_generation: u64,
    pub reason: Reason,
    pub subscription_level: Option<u32>,
    pub dom_type: Option<u32>,
    pub downgraded: bool,
    pub collapsing_level: u32,
    pub bbo_valid: bool,
    pub dom_valid: bool,
    pub implied_valid: bool,
    pub trades_ready: bool,
    pub bbo_continuous: bool,
    pub dom_continuous: bool,
    pub trade_gap: bool,
    pub trade_gap_from_us: Option<i64>,
    pub trading: Option<Actions>,
    pub last_source_us: Option<i64>,
    pub last_receive_us: Option<i64>,
    pub bbo_receive_us: Option<i64>,
    pub dom_receive_us: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Actions {
    pub exchange_state: Option<u32>,
    pub place: Option<bool>,
    pub cancel: Option<bool>,
    pub modify: Option<bool>,
    pub matching: Option<bool>,
}

impl From<&TradingState> for Actions {
    fn from(state: &TradingState) -> Self {
        Self {
            exchange_state: state.exchange_state,
            place: state.allow_place_order,
            cancel: state.allow_cancel_order,
            modify: state.allow_modify_order,
            matching: state.matching_enabled,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Level {
    pub price: f64,
    pub amount: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct QuotePair {
    pub bid: Level,
    pub ask: Level,
    pub source_us: Option<i64>,
}

#[derive(Debug, Default)]
pub struct Sides {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Debug)]
pub struct BookUpdate {
    pub snapshot: bool,
    pub source_us: Option<i64>,
    pub changes: Sides,
    pub top25: Sides,
}

#[derive(Debug)]
pub struct Trade {
    pub level: Level,
    pub source_us: i64,
    pub side: char,
    pub native_match_id: bool,
}

#[derive(Debug)]
pub struct Update<'a> {
    pub key: &'a ContractKey,
    pub status: FeedStatus,
    pub bbo: Option<QuotePair>,
    pub book: Option<BookUpdate>,
    pub trades: Vec<Trade>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Quantity {
    digits: u128,
    exponent: i32,
}

impl Quantity {
    fn new(mut digits: u128, mut exponent: i32) -> Result<Self> {
        if digits == 0 {
            return Ok(Self {
                digits,
                exponent: 0,
            });
        }
        while digits.is_multiple_of(10) {
            digits /= 10;
            exponent = exponent
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("CQG volume exponent overflow"))?;
        }
        Ok(Self { digits, exponent })
    }

    fn decimal(value: DecimalValue) -> Result<Self> {
        ensure!(value.significand >= 0, "negative CQG volume");
        Self::new(value.significand as u128, value.exponent)
    }

    fn project(self) -> Result<f64> {
        let amount: f64 = format!("{}e{}", self.digits, self.exponent).parse()?;
        ensure!(
            amount.is_finite() && (amount > 0.0 || self.digits == 0),
            "CQG volume is outside f64 range"
        );
        Ok(amount)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Rules {
    scale: Option<PriceScale>,
    volume_scale: Option<Quantity>,
    delayed: bool,
    expect_off_tick: bool,
    // Compare the original rule inputs even when a feed scale stays unchanged.
    ticks: u64,
}

impl Rules {
    #[allow(deprecated)] // Both volume encodings occur on the WebAPI wire.
    pub(super) fn read(meta: &ContractMetadata) -> Self {
        use prost::Message as _;
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut ticks = DefaultHasher::new();
        meta.tick_size.to_bits().hash(&mut ticks);
        meta.tick_value.to_bits().hash(&mut ticks);
        for band in &meta.tick_sizes_by_price {
            band.encode_to_vec().hash(&mut ticks);
        }
        Self {
            scale: PriceScale::new(meta.correct_price_scale).ok(),
            volume_scale: meta.volume_scale.as_ref().and_then(|value| {
                Quantity::decimal(value.into())
                    .ok()
                    .filter(|scale| scale.digits > 0 && !(scale.digits == 1 && scale.exponent == 0))
            }),
            delayed: meta.market_data_delay.is_some_and(|delay| delay != 0)
                || meta.end_of_day_delay.is_some(),
            expect_off_tick: meta.expect_off_tick_prices(),
            ticks: ticks.finish(),
        }
    }

    #[allow(deprecated)] // scaled_volume is the legacy uint64 field, not the Decimal field.
    fn volume(self, quote: &Quote) -> Result<Option<Quantity>> {
        if let Some(value) = &quote.volume {
            return Quantity::decimal(value.into()).map(Some);
        }
        match (quote.scaled_volume, self.volume_scale) {
            (Some(value), Some(scale)) => {
                Quantity::new(u128::from(value) * scale.digits, scale.exponent).map(Some)
            }
            _ => Ok(None),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Entitlement {
    level: u32,
    dom: Option<u32>,
    requested_dom: Option<u32>,
    market_state: bool,
}

impl Entitlement {
    pub(super) fn from_status(
        status: &MarketDataSubscriptionStatus,
        requested_dom: Option<DomType>,
    ) -> Self {
        let level = status.level;
        Self {
            level,
            dom: matches!(
                SubscriptionLevel::try_from(level as i32),
                Ok(SubscriptionLevel::TradesBbaDom | SubscriptionLevel::TradesBbaDetailedDom)
            )
            .then(|| status.actual_dom_subscription_type()),
            requested_dom: requested_dom.map(|dom| dom as u32),
            market_state: status.market_state_included(),
        }
    }

    pub(super) fn downgraded(self, level: SubscriptionLevel, dom: Option<DomType>) -> bool {
        self.level != level as u32
            || self.dom != dom.map(|value| value as u32)
            || !self.market_state
    }

    fn combined(self) -> bool {
        self.requested_dom.is_some()
            && self
                .dom
                .and_then(|dom| DomType::try_from(dom as i32).ok())
                .is_some_and(|dom| matches!(dom, DomType::Combined | DomType::ImpliedAndCombined))
    }

    fn implied(self) -> bool {
        self.requested_dom == Some(DomType::ImpliedAndCombined as u32)
            && self
                .dom
                .and_then(|dom| DomType::try_from(dom as i32).ok())
                .is_some_and(|dom| matches!(dom, DomType::Implied | DomType::ImpliedAndCombined))
    }

    fn bbo(self) -> bool {
        matches!(
            SubscriptionLevel::try_from(self.level as i32),
            Ok(SubscriptionLevel::TradesBbaVolumes
                | SubscriptionLevel::TradesBbaDom
                | SubscriptionLevel::TradesBbaDetailedDom)
        )
    }

    fn trades(self) -> bool {
        matches!(
            SubscriptionLevel::try_from(self.level as i32),
            Ok(SubscriptionLevel::Trades
                | SubscriptionLevel::TradesBba
                | SubscriptionLevel::TradesBbaVolumes
                | SubscriptionLevel::TradesBbaDom
                | SubscriptionLevel::TradesBbaDetailedDom)
        )
    }
}

#[derive(Clone, Copy)]
struct Observed {
    source_us: Option<i64>,
    receive_us: i64,
    at: Instant,
}

#[derive(Clone, Copy)]
struct Top {
    level: Level,
    seen: Observed,
}

#[derive(Default)]
struct Book {
    bids: BTreeMap<i64, Option<Level>>,
    asks: BTreeMap<i64, Option<Level>>,
    seen: Option<Observed>,
    unknown: usize,
}

impl Book {
    fn update(&mut self, bid: bool, tick: i64, level: Option<Level>, seen: Observed) {
        let side = if bid { &mut self.bids } else { &mut self.asks };
        let previous = if level.is_some_and(|level| level.amount == 0.0) {
            side.remove(&tick)
        } else {
            self.unknown += usize::from(level.is_none());
            side.insert(tick, level)
        };
        self.unknown -= usize::from(previous == Some(None));
        self.seen = Some(seen);
    }

    fn valid(&self) -> bool {
        self.seen.is_some() && self.unknown == 0 && self.positive_prices()
    }

    fn positive_prices(&self) -> bool {
        [&self.bids, &self.asks]
            .into_iter()
            .all(|side| side.first_key_value().is_none_or(|(tick, _)| *tick > 0))
    }

    fn crossed(&self) -> bool {
        self.bids
            .last_key_value()
            .zip(self.asks.first_key_value())
            .is_some_and(|((bid, _), (ask, _))| bid >= ask)
    }

    fn top25(&self) -> Sides {
        Sides {
            bids: self
                .bids
                .values()
                .rev()
                .filter_map(|level| *level)
                .take(25)
                .collect(),
            asks: self
                .asks
                .values()
                .filter_map(|level| *level)
                .take(25)
                .collect(),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
struct TradeFact {
    tick: i64,
    scale: PriceScale,
    amount: Quantity,
    at_us: i64,
    match_id: Option<String>,
}

pub(super) struct Feed {
    rules: Option<Rules>,
    scale: Option<PriceScale>,
    entitlement: Option<Entitlement>,
    status: FeedStatus,
    baseline: bool,
    dom_baseline: bool,
    quote_correction_pending: bool,
    want_refresh: bool,
    last_frame: Option<Instant>,
    best_bid: Option<Top>,
    best_ask: Option<Top>,
    combined: Book,
    implied: Book,
    market_values: BTreeMap<(i64, Option<u32>), MarketValues>,
    last: Option<(i64, Option<i64>)>,
    settlement: Option<(i64, Option<i64>)>,
    recent_trades: VecDeque<TradeFact>,
    last_published_trade_us: Option<i64>,
}

impl Feed {
    pub(super) fn new() -> Self {
        Self {
            rules: None,
            scale: None,
            entitlement: None,
            status: FeedStatus {
                generation: 1,
                rules_generation: 0,
                reason: Reason::Queued,
                subscription_level: None,
                dom_type: None,
                downgraded: false,
                collapsing_level: 0,
                bbo_valid: false,
                dom_valid: false,
                implied_valid: false,
                trades_ready: false,
                bbo_continuous: false,
                dom_continuous: false,
                trade_gap: false,
                trade_gap_from_us: None,
                trading: None,
                last_source_us: None,
                last_receive_us: None,
                bbo_receive_us: None,
                dom_receive_us: None,
            },
            baseline: false,
            dom_baseline: false,
            quote_correction_pending: false,
            want_refresh: false,
            last_frame: None,
            best_bid: None,
            best_ask: None,
            combined: Book::default(),
            implied: Book::default(),
            market_values: BTreeMap::new(),
            last: None,
            settlement: None,
            recent_trades: VecDeque::new(),
            last_published_trade_us: None,
        }
    }

    pub(super) fn empty<'a>(&self, key: &'a ContractKey) -> Update<'a> {
        Update {
            key,
            status: self.status,
            bbo: None,
            book: None,
            trades: Vec::new(),
        }
    }

    fn trade_gap(&mut self, from_us: Option<i64>) {
        self.status.trade_gap_from_us = if self.status.trade_gap {
            self.status
                .trade_gap_from_us
                .zip(from_us)
                .map(|(old, new)| old.min(new))
        } else {
            from_us
        };
        self.status.trade_gap = true;
    }

    fn clear_quotes(&mut self) {
        self.dom_baseline = false;
        self.best_bid = None;
        self.best_ask = None;
        self.combined = Book::default();
        self.implied = Book::default();
        self.status.bbo_valid = false;
        self.status.dom_valid = false;
        self.status.implied_valid = false;
        self.status.bbo_continuous = false;
        self.status.dom_continuous = false;
        self.status.bbo_receive_us = None;
        self.status.dom_receive_us = None;
    }

    fn clear_market(&mut self) {
        self.baseline = false;
        self.quote_correction_pending = false;
        self.clear_quotes();
        self.market_values.clear();
        self.last = None;
        self.settlement = None;
        self.status.trading = None;
        self.status.trades_ready = false;
    }

    pub(super) fn invalidate(&mut self, reason: Reason) {
        if self.baseline || self.status.reason != reason {
            self.status.generation += 1;
        }
        if self.baseline || reason == Reason::NoBaseline {
            self.trade_gap(self.last_published_trade_us);
        }
        self.clear_market();
        self.status.reason = reason;
        self.want_refresh = matches!(reason, Reason::NoBaseline | Reason::Malformed);
    }

    pub(super) fn subscription_lost(&mut self, reason: Reason) {
        self.entitlement = None;
        self.status.subscription_level = None;
        self.status.downgraded = false;
        self.status.dom_type = None;
        self.scale = self.rules.and_then(|rules| rules.scale);
        self.invalidate(reason);
    }

    pub(super) fn entitlement(
        &mut self,
        entitlement: Entitlement,
        requested: SubscriptionLevel,
        dom: Option<DomType>,
    ) -> bool {
        if self.entitlement == Some(entitlement) {
            return false;
        }
        self.invalidate(Reason::AwaitingSnapshot);
        self.entitlement = Some(entitlement);
        self.status.subscription_level = Some(entitlement.level);
        self.status.dom_type = entitlement.dom;
        self.status.downgraded = entitlement.downgraded(requested, dom);
        true
    }

    pub(super) fn metadata(&mut self, rules: Rules) -> bool {
        if self.rules == Some(rules) {
            return false;
        }
        if self.rules.is_some() {
            self.invalidate(Reason::RulesChanged);
            self.want_refresh = true;
        }
        self.rules = Some(rules);
        self.scale = rules.scale;
        self.status.rules_generation += 1;
        true
    }

    pub(super) fn require_snapshot(&mut self) {
        self.invalidate(Reason::AwaitingSnapshot);
        self.want_refresh = true;
    }

    pub(super) fn trades_published(&mut self, last_trade_us: Option<i64>) {
        if let Some(last_trade_us) = last_trade_us {
            self.last_published_trade_us = Some(last_trade_us);
        }
    }

    pub(super) fn has_metadata(&self) -> bool {
        self.rules.is_some()
    }

    pub(super) fn has_baseline(&self) -> bool {
        self.baseline
    }

    pub(super) fn wants_refresh(&self) -> bool {
        self.want_refresh
    }

    pub(super) fn waiting_for_snapshot(&self) -> bool {
        !self.baseline && self.status.reason != Reason::UnknownScale
    }

    pub(super) fn expire(&mut self, now: Instant, stale_after: Duration) -> bool {
        let expired = |seen: Observed| now.saturating_duration_since(seen.at) >= stale_after;
        let was = self.status;
        if self.best_bid.is_some_and(|top| expired(top.seen)) {
            self.best_bid = None;
        }
        if self.best_ask.is_some_and(|top| expired(top.seen)) {
            self.best_ask = None;
        }
        self.status.bbo_valid &= self.best_bid.is_some() && self.best_ask.is_some();
        self.status.dom_valid &= self.combined.seen.is_some_and(|seen| !expired(seen));
        self.status.implied_valid &= self.implied.seen.is_some_and(|seen| !expired(seen));
        self.status.trades_ready &= self
            .last_frame
            .is_some_and(|at| now.saturating_duration_since(at) < stale_after);
        if self.status != was {
            self.status.reason = Reason::Stale;
            self.status.bbo_continuous &= self.status.bbo_valid;
            self.status.bbo_receive_us = self
                .best_bid
                .zip(self.best_ask)
                .map(|(bid, ask)| bid.seen.receive_us.min(ask.seen.receive_us));
            if was.dom_valid && !self.status.dom_valid {
                // WebSocket continuity is intact. The next DOM projection can
                // use the retained book but must start with a fresh IPC snapshot.
                self.status.dom_continuous = false;
            }
        }
        self.status != was
    }

    pub(super) fn apply<'a>(
        &mut self,
        key: &'a ContractKey,
        data: &RealTimeMarketData,
        base: BaseTime,
        now: Instant,
        now_us: i64,
        stale_after: Duration,
    ) -> Update<'a> {
        let Some(entitlement) = self.entitlement else {
            return self.empty(key);
        };
        self.last_frame = Some(now);
        self.status.last_receive_us = Some(now_us);
        self.status.collapsing_level = data.collapsing_level();
        match self.apply_data(
            key,
            data,
            base,
            Observed {
                at: now,
                source_us: None,
                receive_us: now_us,
            },
            entitlement,
            stale_after,
        ) {
            Ok(update) => update,
            Err(error) => {
                if self.status.reason != Reason::Malformed {
                    log::warn!("invalid CQG market data for {key}: {error:#}");
                }
                self.invalidate(Reason::Malformed);
                self.trade_gap(self.last_published_trade_us);
                self.empty(key)
            }
        }
    }

    fn apply_data<'a>(
        &mut self,
        key: &'a ContractKey,
        data: &RealTimeMarketData,
        base: BaseTime,
        mut seen: Observed,
        entitlement: Entitlement,
        stale_after: Duration,
    ) -> Result<Update<'a>> {
        let snapshot = data.is_snapshot();
        if snapshot {
            if self.baseline {
                self.status.generation += 1;
            }
            self.clear_market();
            self.want_refresh = false;
            self.status.last_source_us = None;
            if let Some(scale) = data.correct_price_scale {
                let scale = PriceScale::new(scale).ok();
                if self.scale != scale {
                    self.status.rules_generation += 1;
                }
                self.scale = scale;
            }
        } else if data
            .correct_price_scale
            .is_some_and(|scale| PriceScale::new(scale).ok() != self.scale)
        {
            self.invalidate(Reason::RulesChanged);
            self.want_refresh = true;
            return Ok(self.empty(key));
        }
        let Some(rules) = self.rules else {
            self.invalidate(Reason::UnknownScale);
            return Ok(self.empty(key));
        };
        let Some(scale) = self.scale.filter(|scale| Some(*scale) == rules.scale) else {
            self.invalidate(Reason::UnknownScale);
            return Ok(self.empty(key));
        };
        if !snapshot && !self.baseline {
            if !self.want_refresh {
                self.invalidate(Reason::NoBaseline);
            }
            return Ok(self.empty(key));
        }

        let collapse = data.collapsing_level();
        let collapse_dom = collapse >= Collapse::Dom as u32;
        let collapse_bbo = collapse >= Collapse::DomBba as u32;
        let collapse_trades = collapse >= Collapse::DomBbaTrades as u32;
        if snapshot {
            self.baseline = true;
            self.dom_baseline = true;
            if entitlement.combined() {
                self.combined.seen = Some(seen);
            }
            if entitlement.implied() {
                self.implied.seen = Some(seen);
            }
            self.status.bbo_continuous = entitlement.bbo() && !collapse_bbo;
            self.status.dom_continuous = entitlement.combined() && !collapse_dom;
        } else if collapse_dom
            && self.dom_baseline
            && (entitlement.combined() || entitlement.implied())
        {
            self.dom_baseline = false;
            self.combined = Book::default();
            self.implied = Book::default();
            self.status.dom_valid = false;
            self.status.implied_valid = false;
            self.status.dom_continuous = false;
            self.want_refresh = true;
        }
        if collapse_bbo {
            self.best_bid = None;
            self.best_ask = None;
            self.status.bbo_continuous = false;
        }
        if collapse_trades {
            self.trade_gap(self.last_published_trade_us);
        }
        if entitlement.market_state {
            if let Some(market) = &data.market_state {
                if market.is_snapshot() || market.trading_state.is_some() {
                    self.status.trading = market.trading_state.as_ref().map(Actions::from);
                }
            }
        }
        for values in &data.market_values {
            let known = self
                .market_values
                .entry((values.trade_date, values.session_index))
                .or_default();
            merge_market_values(known, values)?;
        }

        let mut dirty_bbo = snapshot || collapse_bbo;
        let mut dirty_dom = snapshot;
        let mut dirty_implied = snapshot;
        let mut changes = Sides::default();
        let mut trades = Vec::new();
        let mut unprojectable_trade = false;
        for quote in &data.quotes {
            if let Some(ms) = quote.quote_utc_time {
                seen.source_us = Some(base.timestamp_us(ms)?);
            }
            if let Some(us) = seen.source_us {
                self.status.last_source_us =
                    Some(self.status.last_source_us.map_or(us, |last| last.max(us)));
            }
            let Ok(kind) = Type::try_from(quote.r#type as i32) else {
                continue;
            };
            let past = has(quote, Indicator::Past);
            let tick = quote.scaled_price;
            if kind == Type::Settlement {
                self.settlement = Some((tick, seen.source_us));
                continue;
            }
            if past && kind == Type::Trade && snapshot && self.last.is_none() {
                self.last = Some((tick, seen.source_us));
            }
            if past || has(quote, Indicator::OffMarket) {
                continue;
            }
            let volume = rules.volume(quote)?;
            let project = || -> Result<Option<Level>> {
                volume
                    .map(|volume| {
                        Ok(Level {
                            price: scale.project(tick)?,
                            amount: volume.project()?,
                        })
                    })
                    .transpose()
            };
            match kind {
                Type::Bestbid | Type::Bestask
                    if entitlement.bbo() && !collapse_bbo && !self.quote_correction_pending =>
                {
                    dirty_bbo = true;
                    let side = if kind == Type::Bestbid {
                        &mut self.best_bid
                    } else {
                        &mut self.best_ask
                    };
                    *side = project()?
                        .filter(|level| {
                            level.amount > 0.0
                                && !has(quote, Indicator::FallBackToTradeOrSettlement)
                        })
                        .map(|level| Top { level, seen });
                }
                Type::Bid | Type::Ask if entitlement.combined() && self.dom_baseline => {
                    dirty_dom = true;
                    let bid = kind == Type::Bid;
                    let level = project()?;
                    self.combined.update(bid, tick, level, seen);
                    if let Some(level) = level.filter(|level| level.price > 0.0) {
                        if bid {
                            changes.bids.push(level);
                        } else {
                            changes.asks.push(level);
                        }
                    }
                }
                Type::ImpliedBid | Type::ImpliedAsk
                    if entitlement.implied() && self.dom_baseline =>
                {
                    dirty_implied = true;
                    self.implied
                        .update(kind == Type::ImpliedBid, tick, project()?, seen);
                }
                Type::Trade if entitlement.trades() => {
                    self.last = Some((tick, seen.source_us));
                    if !snapshot && !collapse_trades && !rules.delayed {
                        let fact = trade_fact(quote, scale, volume, seen.source_us);
                        let side = trade_side(quote);
                        let level = project()?;
                        if let Some(fact) = fact {
                            if let (Some(side), Some(level)) = (side, level) {
                                if level.price > 0.0 {
                                    trades.push((
                                        Trade {
                                            level,
                                            side,
                                            source_us: fact.at_us,
                                            native_match_id: fact.match_id.is_some(),
                                        },
                                        fact.clone(),
                                    ));
                                }
                            }
                            self.remember(fact);
                        }
                        if level.is_some_and(|level| level.price <= 0.0) {
                            unprojectable_trade = true;
                        }
                        if side.is_none()
                            || level.is_none_or(|level| level.price <= 0.0 || level.amount == 0.0)
                            || seen.source_us.is_none()
                        {
                            self.trade_gap(seen.source_us);
                        }
                    }
                }
                _ => {}
            }
        }
        if self.apply_corrections(data, base, rules, scale, &mut trades)? {
            self.clear_quotes();
            self.quote_correction_pending = true;
            self.want_refresh = true;
        }
        let source_fresh = |top: Top| {
            top.seen.source_us.is_none_or(|at| {
                i128::from(seen.receive_us).abs_diff(i128::from(at)) < stale_after.as_micros()
            })
        };
        let nonpositive_bbo = [self.best_bid, self.best_ask]
            .into_iter()
            .flatten()
            .any(|top| top.level.price <= 0.0);
        let stale_bbo = [self.best_bid, self.best_ask]
            .into_iter()
            .flatten()
            .any(|top| !source_fresh(top));
        let was = self.status;
        let pair = self.best_bid.zip(self.best_ask).and_then(|(bid, ask)| {
            (bid.level.price <= ask.level.price).then_some(QuotePair {
                bid: bid.level,
                ask: ask.level,
                source_us: bid
                    .seen
                    .source_us
                    .zip(ask.seen.source_us)
                    .map(|(bid, ask)| bid.max(ask)),
            })
        });
        self.status.bbo_receive_us = self
            .best_bid
            .zip(self.best_ask)
            .map(|(bid, ask)| bid.seen.receive_us.min(ask.seen.receive_us));
        self.status.dom_receive_us = self.combined.seen.map(|seen| seen.receive_us);
        let replace_dom = snapshot || !self.status.dom_valid;
        self.status.bbo_valid = pair.is_some() && !rules.delayed && !nonpositive_bbo && !stale_bbo;
        let crossed_dom = self.combined.crossed();
        self.status.dom_valid =
            (dirty_dom || was.dom_valid) && self.combined.valid() && !crossed_dom && !rules.delayed;
        self.status.implied_valid =
            (dirty_implied || was.implied_valid) && self.implied.valid() && !rules.delayed;
        self.status.trades_ready = entitlement.trades() && !collapse_trades && !rules.delayed;
        self.status.bbo_continuous &= self.status.bbo_valid;
        self.status.dom_continuous &= self.status.dom_valid;
        self.status.reason = if rules.delayed {
            Reason::Delayed
        } else if collapse != 0 {
            Reason::Collapsed
        } else if self.want_refresh && !self.dom_baseline {
            Reason::NoBaseline
        } else if nonpositive_bbo || !self.combined.positive_prices() || unprojectable_trade {
            Reason::NonPositivePrice
        } else if crossed_dom {
            Reason::CrossedDom
        } else if self.combined.unknown != 0 || self.implied.unknown != 0 {
            Reason::UnknownQuantity
        } else if stale_bbo {
            Reason::Stale
        } else if entitlement.bbo() && !self.status.bbo_valid {
            Reason::InvalidBbo
        } else {
            Reason::Active
        };
        let book = (dirty_dom && self.status.dom_valid).then(|| {
            if replace_dom {
                changes = Sides {
                    bids: self
                        .combined
                        .bids
                        .values()
                        .rev()
                        .filter_map(|level| *level)
                        .collect(),
                    asks: self
                        .combined
                        .asks
                        .values()
                        .filter_map(|level| *level)
                        .collect(),
                };
            }
            BookUpdate {
                snapshot: replace_dom,
                source_us: self.combined.seen.and_then(|seen| seen.source_us),
                changes,
                top25: self.combined.top25(),
            }
        });
        Ok(Update {
            key,
            status: self.status,
            bbo: if dirty_bbo && self.status.bbo_valid {
                pair
            } else {
                None
            },
            book,
            trades: trades.into_iter().map(|(trade, _)| trade).collect(),
        })
    }

    fn remember(&mut self, fact: TradeFact) {
        if self.recent_trades.len() == RECENT_TRADES {
            self.recent_trades.pop_front();
        }
        self.recent_trades.push_back(fact);
    }

    fn apply_corrections(
        &mut self,
        data: &RealTimeMarketData,
        base: BaseTime,
        rules: Rules,
        scale: PriceScale,
        pending: &mut Vec<(Trade, TradeFact)>,
    ) -> Result<bool> {
        let mut at = None;
        let mut needs_snapshot = false;
        for quote in &data.corrections {
            if let Some(ms) = quote.quote_utc_time {
                at = base.timestamp_us(ms).ok();
            }
            let insertion = has(quote, Indicator::Insertion);
            let deletion = has(quote, Indicator::Deletion);
            match Type::try_from(quote.r#type as i32) {
                Ok(Type::Trade) => {}
                Ok(Type::Settlement) => {
                    match (insertion, deletion) {
                        (true, false) => self.settlement = Some((quote.scaled_price, at)),
                        (false, true)
                            if self.settlement.is_some_and(|(tick, time)| {
                                tick == quote.scaled_price
                                    && time.zip(at).is_none_or(|(old, deleted)| old == deleted)
                            }) =>
                        {
                            self.settlement = None
                        }
                        _ => {}
                    }
                    continue;
                }
                Ok(
                    Type::Bestbid
                    | Type::Bestask
                    | Type::Bid
                    | Type::Ask
                    | Type::ImpliedBid
                    | Type::ImpliedAsk,
                ) => {
                    // A folded book cannot reverse a historical quote. Trades in this frame remain valid.
                    needs_snapshot = true;
                    continue;
                }
                _ => continue,
            }
            self.trade_gap(at);
            let Some(fact) = trade_fact(quote, scale, rules.volume(quote)?, at) else {
                continue;
            };
            let mut matches = self
                .recent_trades
                .iter()
                .enumerate()
                .filter_map(|(idx, prior)| {
                    (prior.tick == fact.tick
                        && prior.scale == fact.scale
                        && prior.amount == fact.amount
                        && prior.at_us == fact.at_us
                        && fact
                            .match_id
                            .as_ref()
                            .is_none_or(|id| prior.match_id.as_ref() == Some(id)))
                    .then_some(idx)
                });
            let first = matches.next();
            match (insertion, deletion) {
                (true, false) => self.remember(fact),
                (false, true) => {
                    if let Some(index) = first.filter(|_| matches.next().is_none()) {
                        if let Some(deleted) = self.recent_trades.remove(index) {
                            pending.retain(|(_, fact)| *fact != deleted);
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(needs_snapshot)
    }
}

fn has(quote: &Quote, indicator: Indicator) -> bool {
    quote.indicators.contains(&(indicator as u32))
}

fn trade_fact(
    quote: &Quote,
    scale: PriceScale,
    amount: Option<Quantity>,
    at: Option<i64>,
) -> Option<TradeFact> {
    Some(TradeFact {
        tick: quote.scaled_price,
        scale,
        amount: amount.filter(|amount| amount.digits > 0)?,
        at_us: at?,
        match_id: quote
            .trade_attributes
            .as_ref()
            .and_then(|attr| attr.match_id.clone())
            .filter(|id| !id.is_empty()),
    })
}

fn trade_side(quote: &Quote) -> Option<char> {
    match SalesCondition::try_from(quote.sales_condition? as i32).ok()? {
        SalesCondition::Hit | SalesCondition::SellSideAggressor => Some('S'),
        SalesCondition::Take | SalesCondition::BuySideAggressor => Some('B'),
        SalesCondition::SpreadLeg => None,
    }
}

fn merge_market_values(known: &mut MarketValues, update: &MarketValues) -> Result<()> {
    use prost::Message as _;
    // cleared_fields uses the field numbers of MarketValues.
    #[allow(deprecated)]
    for field in &update.cleared_fields {
        match field {
            1 => known.scaled_open_price = None,
            2 => known.scaled_high_price = None,
            3 => known.scaled_low_price = None,
            4 => known.scaled_last_price = None,
            5 => known.scaled_yesterday_settlement = None,
            6 => known.scaled_total_volume = None,
            7 => known.scaled_yesterday_last = None,
            8 => known.scaled_indicative_open = None,
            10 => known.scaled_open_interest = None,
            11 => known.tick_volume = None,
            12 => known.scaled_settlement = None,
            15 => known.scaled_indicative_open_volume = None,
            16 => known.market_yields = None,
            18 => known.scaled_marker_price = None,
            19 => known.scaled_last_trade_price = None,
            20 => known.scaled_currency_rate_price = None,
            21 => known.total_volume = None,
            22 => known.indicative_open_volume = None,
            23 => known.open_interest = None,
            24 => known.last_trade_volume = None,
            25 => known.scaled_close_price = None,
            26 => known.scaled_last_price_no_settlement = None,
            27 => known.scaled_exchange_close_price = None,
            28 => known.last_trade_utc_timestamp = None,
            _ => {}
        }
    }
    known.merge(update.encode_to_vec().as_slice())?;
    known.cleared_fields.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{
        cqg::Decimal,
        market_data_2::{MarketState, TradeAttributes},
    };

    fn volume(significand: i64, exponent: i32) -> Decimal {
        Decimal {
            significand: Some(significand),
            exponent: Some(exponent),
        }
    }

    fn quote(kind: Type, tick: i64, size: i64) -> Quote {
        Quote {
            r#type: kind as u32,
            scaled_price: tick,
            volume: Some(volume(size, 0)),
            ..Default::default()
        }
    }

    fn book() -> RealTimeMarketData {
        RealTimeMarketData {
            is_snapshot: Some(true),
            quotes: vec![
                quote(Type::Bestbid, 400, 3),
                quote(Type::Bestask, 404, 2),
                quote(Type::Bid, 399, 4),
                quote(Type::Ask, 405, 5),
                quote(Type::ImpliedBid, 401, 9),
            ],
            ..Default::default()
        }
    }

    fn rules(scale: f64) -> Rules {
        Rules::read(&ContractMetadata {
            correct_price_scale: scale,
            ..Default::default()
        })
    }

    fn feed() -> Feed {
        let mut feed = Feed::new();
        feed.metadata(rules(0.25));
        feed.entitlement(
            Entitlement {
                level: 4,
                dom: Some(2),
                requested_dom: Some(2),
                market_state: true,
            },
            SubscriptionLevel::TradesBbaDom,
            Some(DomType::ImpliedAndCombined),
        );
        feed
    }

    fn base_time() -> BaseTime {
        BaseTime::parse("2026-01-01T00:00:00Z").unwrap()
    }

    fn apply<'a>(
        feed: &mut Feed,
        key: &'a ContractKey,
        data: &RealTimeMarketData,
        now: Instant,
    ) -> Update<'a> {
        let base = base_time();
        let update = feed.apply(
            key,
            data,
            base,
            now,
            base.timestamp_us(100).unwrap(),
            Duration::from_secs(1),
        );
        feed.trades_published(update.trades.last().map(|trade| trade.source_us));
        update
    }

    #[test]
    #[allow(deprecated)]
    fn integer_volume_requires_nonunit_scale_and_decimal_is_authoritative() {
        let mut legacy = quote(Type::Trade, 10, 0);
        legacy.volume = None;
        legacy.scaled_volume = Some(30);
        let mut metadata = ContractMetadata {
            volume_scale: Some(volume(20, -1)),
            ..Default::default()
        };
        assert_eq!(
            Rules::read(&metadata)
                .volume(&legacy)
                .unwrap()
                .unwrap()
                .project()
                .unwrap(),
            60.0
        );
        legacy.volume = Some(volume(125, -2));
        assert_eq!(
            Rules::read(&metadata)
                .volume(&legacy)
                .unwrap()
                .unwrap()
                .project()
                .unwrap(),
            1.25
        );
        legacy.volume = None;
        metadata.volume_scale = Some(volume(100, -2));
        assert_eq!(Rules::read(&metadata).volume(&legacy).unwrap(), None);
        metadata.volume_scale = None;
        assert_eq!(Rules::read(&metadata).volume(&legacy).unwrap(), None);
        legacy.scaled_volume = Some(0);
        assert_eq!(Rules::read(&metadata).volume(&legacy).unwrap(), None);
        legacy.volume = Some(Decimal::default());
        assert_eq!(
            Rules::read(&metadata)
                .volume(&legacy)
                .unwrap()
                .unwrap()
                .project()
                .unwrap(),
            0.0
        );
    }

    #[test]
    fn mismatched_scale_blocks_until_metadata_and_snapshot_agree() {
        let key = "CME:ESZ26".parse().unwrap();
        let mut feed = feed();
        let now = Instant::now();
        let initial = apply(&mut feed, &key, &book(), now);
        assert_eq!(initial.bbo.unwrap().bid.price, 100.0);
        let changed = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                correct_price_scale: Some(0.5),
                ..book()
            },
            now,
        );
        assert_eq!(changed.status.reason, Reason::UnknownScale);
        assert!(changed.bbo.is_none() && changed.book.is_none());
        assert!(changed.status.rules_generation > initial.status.rules_generation);
        assert!(feed.metadata(rules(0.5)));
        let recovered = apply(&mut feed, &key, &book(), now);
        assert_eq!(recovered.bbo.unwrap().bid.price, 200.0);
        assert!(recovered.status.generation > initial.status.generation);
        assert!(PriceScale::new(0.01)
            .unwrap()
            .project(9_007_199_254_740_993)
            .is_err());
    }

    #[test]
    fn independent_books_unknown_size_and_snapshot_reset() {
        let key = "CME:ESZ26".parse().unwrap();
        let mut feed = feed();
        let now = Instant::now();
        let mut full = book();
        full.market_state = Some(MarketState {
            trading_state: Some(TradingState {
                allow_cancel_order: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        });
        full.market_values.push(MarketValues {
            trade_date: 8,
            scaled_open_price: Some(123),
            scaled_high_price: Some(150),
            ..Default::default()
        });
        let first = apply(&mut feed, &key, &full, now);
        assert_eq!(first.bbo.unwrap().bid.price, 100.0);
        assert_eq!(
            first.book.unwrap().top25.bids[0],
            Level {
                price: 99.75,
                amount: 4.0
            }
        );
        assert_eq!(feed.implied.bids[&401].unwrap().amount, 9.0);
        let update = RealTimeMarketData {
            market_values: vec![MarketValues {
                trade_date: 8,
                cleared_fields: vec![1],
                ..Default::default()
            }],
            quotes: vec![
                quote(Type::ImpliedBid, 401, 0),
                Quote {
                    volume: None,
                    ..quote(Type::Bid, 399, 1)
                },
            ],
            ..Default::default()
        };
        let unknown = apply(&mut feed, &key, &update, now);
        assert_eq!(unknown.status.reason, Reason::UnknownQuantity);
        assert!(unknown.status.bbo_valid && !unknown.status.dom_valid);
        assert!(unknown.book.is_none());
        assert!(feed.implied.bids.is_empty());
        assert_eq!(feed.combined.bids[&399], None);
        assert_eq!(feed.market_values[&(8, None)].scaled_high_price, Some(150));
        assert_eq!(feed.market_values[&(8, None)].scaled_open_price, None);

        let refill = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![quote(Type::Bid, 399, 7)],
                ..Default::default()
            },
            now,
        );
        assert!(refill.book.unwrap().snapshot);
        let replacement = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                is_snapshot: Some(true),
                quotes: vec![quote(Type::Ask, 440, 12)],
                ..Default::default()
            },
            now,
        );
        assert!(replacement.book.unwrap().top25.bids.is_empty());
        assert!(replacement.status.trading.is_none());
        assert!(feed.market_values.is_empty() && feed.implied.bids.is_empty());
        assert!(!replacement.status.bbo_valid);
    }

    #[test]
    fn matched_corrections_are_applied_and_ambiguous_duplicates_are_retained() {
        let key = "CME:ESZ26".parse().unwrap();
        let mut feed = feed();
        let now = Instant::now();
        apply(&mut feed, &key, &book(), now);
        let trade = Quote {
            quote_utc_time: Some(5),
            sales_condition: Some(SalesCondition::Take as u32),
            ..quote(Type::Trade, 400, 2)
        };
        let delete_ambiguous = Quote {
            indicators: vec![Indicator::Deletion as u32],
            ..trade.clone()
        };
        let inserted = Quote {
            scaled_price: 402,
            indicators: vec![Indicator::Insertion as u32],
            quote_utc_time: None,
            trade_attributes: Some(TradeAttributes {
                match_id: Some("correction-id".into()),
                ..Default::default()
            }),
            ..trade.clone()
        };
        let insert = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![trade.clone(), trade.clone()],
                corrections: vec![delete_ambiguous, inserted.clone()],
                ..Default::default()
            },
            now,
        );
        assert_eq!(insert.trades.len(), 2);
        assert!(insert.status.trade_gap);
        assert_eq!(feed.recent_trades.len(), 3);
        let same_frame_trade = Quote {
            scaled_price: 403,
            ..trade
        };
        let remove = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![same_frame_trade.clone()],
                corrections: vec![
                    Quote {
                        quote_utc_time: Some(5),
                        indicators: vec![Indicator::Deletion as u32],
                        ..inserted
                    },
                    Quote {
                        quote_utc_time: None,
                        indicators: vec![Indicator::Deletion as u32],
                        ..same_frame_trade
                    },
                ],
                ..Default::default()
            },
            now,
        );
        assert!(remove.trades.is_empty());
        assert_eq!(
            feed.recent_trades
                .iter()
                .map(|trade| trade.tick)
                .collect::<Vec<_>>(),
            [400, 400]
        );
    }

    fn trade_then_best_bid() -> Vec<Quote> {
        vec![
            Quote {
                quote_utc_time: Some(100),
                sales_condition: Some(SalesCondition::Take as u32),
                ..quote(Type::Trade, 402, 2)
            },
            Quote {
                quote_utc_time: Some(150),
                ..quote(Type::Bestbid, 401, 4)
            },
        ]
    }

    #[test]
    fn settlement_deletion_keeps_same_frame_trade_and_book() {
        let key = "CME:ESZ26".parse().unwrap();
        let now = Instant::now();
        let mut feed = feed();
        let mut snapshot = book();
        snapshot.quotes.push(quote(Type::Settlement, 393, 0));
        let initial = apply(&mut feed, &key, &snapshot, now);
        assert_eq!(feed.settlement, Some((393, None)));

        let corrected = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: trade_then_best_bid(),
                corrections: vec![Quote {
                    indicators: vec![Indicator::Deletion as u32],
                    ..quote(Type::Settlement, 393, 0)
                }],
                ..Default::default()
            },
            now,
        );
        assert_eq!(corrected.trades.len(), 1);
        assert_eq!(
            corrected.trades[0].source_us,
            base_time().timestamp_us(100).unwrap()
        );
        assert_eq!(corrected.bbo.unwrap().bid.price, 100.25);
        assert!(corrected.status.dom_valid);
        assert!(!corrected.status.trade_gap);
        assert_eq!(corrected.status.generation, initial.status.generation);
        assert!(!feed.wants_refresh());
        assert_eq!(feed.settlement, None);
    }

    #[test]
    fn folded_quote_correction_keeps_trades_and_anchors_later_gap() {
        let key = "CME:ESZ26".parse().unwrap();
        let now = Instant::now();
        let mut feed = feed();
        apply(&mut feed, &key, &book(), now);

        let corrected = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: trade_then_best_bid(),
                corrections: vec![Quote {
                    indicators: vec![Indicator::Deletion as u32],
                    ..quote(Type::Bid, 399, 4)
                }],
                ..Default::default()
            },
            now,
        );
        let trade_time = base_time().timestamp_us(100).unwrap();
        assert_eq!(corrected.trades.len(), 1);
        assert_eq!(corrected.trades[0].source_us, trade_time);
        assert_eq!(
            corrected.status.last_source_us,
            Some(base_time().timestamp_us(150).unwrap())
        );
        assert!(corrected.trades[0].level.amount > 0.0);
        assert!(corrected.bbo.is_none() && corrected.book.is_none());
        assert!(corrected.status.trades_ready && !corrected.status.trade_gap);
        assert!(feed.wants_refresh());
        let before_snapshot = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![quote(Type::Bestbid, 401, 4), quote(Type::Bestask, 404, 3)],
                ..Default::default()
            },
            now,
        );
        assert!(before_snapshot.bbo.is_none());

        feed.subscription_lost(Reason::AwaitingSnapshot);
        let gap = feed.empty(&key).status;
        assert!(gap.trade_gap);
        assert_eq!(gap.trade_gap_from_us, Some(trade_time));
    }

    #[test]
    fn empty_combined_snapshot_replaces_previous_price_levels() {
        let key = "CME:ESZ26".parse().unwrap();
        let now = Instant::now();
        let mut feed = feed();
        let initial = apply(&mut feed, &key, &book(), now);
        assert!(!initial.book.unwrap().top25.bids.is_empty());

        let empty = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                is_snapshot: Some(true),
                ..Default::default()
            },
            now,
        );
        assert!(empty.status.dom_valid && empty.status.dom_continuous);
        assert!(empty.status.dom_receive_us.is_some());
        assert!(empty.status.generation > initial.status.generation);
        let published = empty.book.unwrap();
        assert!(published.snapshot);
        assert!(published.changes.bids.is_empty() && published.changes.asks.is_empty());
        assert!(published.top25.bids.is_empty() && published.top25.asks.is_empty());
    }

    #[test]
    fn locked_and_crossed_dom_wait_for_full_snapshot_on_uncross() {
        let key = "CME:ESZ26".parse().unwrap();
        let now = Instant::now();
        let mut feed = feed();
        apply(&mut feed, &key, &book(), now);
        for ask in [399, 398] {
            let update = apply(
                &mut feed,
                &key,
                &RealTimeMarketData {
                    quotes: vec![quote(Type::Ask, ask, 5)],
                    ..Default::default()
                },
                now,
            );
            assert_eq!(update.status.reason, Reason::CrossedDom);
            assert!(!update.status.dom_valid && !update.status.dom_continuous);
            assert!(update.status.bbo_valid);
            assert!(update.book.is_none());
        }
        let resumed = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![quote(Type::Ask, 398, 0), quote(Type::Ask, 399, 0)],
                ..Default::default()
            },
            now,
        );
        assert!(resumed.status.dom_valid);
        let book = resumed.book.unwrap();
        assert!(book.snapshot);
        assert_eq!(book.changes.bids[0].price, 99.75);
        assert_eq!(book.changes.asks[0].price, 101.25);
    }

    #[test]
    fn omitted_dom_type_defaults_to_combined_at_l2() {
        let key = "CME:ESZ26".parse().unwrap();
        let now = Instant::now();
        for requested in [DomType::Combined, DomType::ImpliedAndCombined] {
            let mut feed = feed();
            let entitlement = Entitlement::from_status(
                &MarketDataSubscriptionStatus {
                    level: SubscriptionLevel::TradesBbaDom as u32,
                    market_state_included: Some(true),
                    ..Default::default()
                },
                Some(requested),
            );
            feed.entitlement(
                entitlement,
                SubscriptionLevel::TradesBbaDom,
                Some(requested),
            );
            let received = apply(&mut feed, &key, &book(), now);
            assert_eq!(received.status.dom_type, Some(DomType::Combined as u32));
            assert_eq!(
                received.status.downgraded,
                requested == DomType::ImpliedAndCombined
            );
            assert!(received.status.dom_valid && received.book.is_some());
            assert!(!received.status.implied_valid);
        }
    }

    #[test]
    fn stale_dom_recovers_with_a_snapshot_after_the_next_dom_change() {
        let key = "CME:ESZ26".parse().unwrap();
        let mut feed = feed();
        let now = Instant::now();
        apply(&mut feed, &key, &book(), now);
        let later = now + Duration::from_secs(1);
        assert!(feed.expire(later, Duration::from_secs(1)));
        let trade_only = apply(&mut feed, &key, &RealTimeMarketData::default(), later);
        assert!(trade_only.book.is_none() && !trade_only.status.dom_valid);
        let renewed = apply(
            &mut feed,
            &key,
            &RealTimeMarketData {
                quotes: vec![quote(Type::Bid, 399, 7)],
                ..Default::default()
            },
            later,
        );
        assert!(renewed.status.dom_valid && !renewed.status.dom_continuous);
        let book = renewed.book.unwrap();
        assert!(book.snapshot);
        assert_eq!(book.changes.asks.len(), 1);
    }
}
