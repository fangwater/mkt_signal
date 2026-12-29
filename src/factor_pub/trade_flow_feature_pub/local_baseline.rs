//! Exact event-time trade-flow baseline aggregation for local replays.

use crate::common::amount_threshold::AmountThreshold;
use crate::depth_pub::orderbook::OrderBook;
use crate::factor_pub::depth_book::{DepthBookBar, DepthBookFlow, DepthUpdateStats};
use anyhow::Result;
use bytes::Bytes;
use mkt_parsers::msg::mkt_msg::Level;
use mkt_parsers::msg::trade_flow_feature_msg::{TradeFlowFeatureMsg, TRADE_FLOW_FEATURE_DIM};
use rolling_common::kll_quantile::{FrozenKllSketch, StreamingKllSketch};

pub const BASELINE_BAR_MS: i64 = 5_000;
/// Largest book `period_pbs` publishes as a periodic partial snapshot.
const PARTIAL_SNAPSHOT_LEVELS: usize = 20;
pub const RESAMPLED_BAR_MS: [i64; 2] = [10_000, 60_000];
pub const HOUR_MS: i64 = 3_600_000;
pub const BASELINE_DEPTH_LEVELS: usize = 20;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BaselineStats {
    pub bar_ms: i64,
    pub closed_bars: u64,
    pub traded_bars: u64,
    pub depth20_bars: u64,
    pub padded_depth20_bars: u64,
    pub late_trades: u64,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BaselineDepth20 {
    pub bids: [(f64, f64); BASELINE_DEPTH_LEVELS],
    pub asks: [(f64, f64); BASELINE_DEPTH_LEVELS],
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BaselineBar {
    pub start_ms: i64,
    pub has_trade: bool,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub amount: f64,
    pub avg_amount: f64,
    pub count: u64,
    pub buy_count: u64,
    pub sell_count: u64,
    pub buy_amount: f64,
    pub sell_amount: f64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub large_order: f64,
    pub medium_order: f64,
    pub small_order: f64,
    pub large_buy: f64,
    pub large_sell: f64,
    pub medium_buy: f64,
    pub medium_sell: f64,
    pub small_buy: f64,
    pub small_sell: f64,
    pub vwap: f64,
    pub buy_vwap: f64,
    pub sell_vwap: f64,
    pub net_buy_amount: f64,
    pub net_buy_volume: f64,
    pub net_buy_pct: f64,
    pub net_buy_large: f64,
    pub net_buy_medium: f64,
    pub net_buy_small: f64,
    /// Latest book at the right edge of this bar, padded with zero levels when needed.
    pub depth20: BaselineDepth20,
    /// Optional full-book stock and per-bar flow, retained in process for Kafka factors.
    pub full_depth: Option<DepthBookBar>,
    /// Update statistics of this bar, present with `full_depth`. Not serialized, so
    /// existing binary histories keep their layout.
    #[serde(skip)]
    pub depth_stats: Option<DepthUpdateStats>,
}

#[derive(Debug, Clone)]
pub struct HourlyNotionalKllSnapshot {
    pub hour_start_ms: i64,
    pub sketch: FrozenKllSketch,
}

/// One event-time, hour-aligned notional KLL. A new hour freezes and resets
/// the sketch; empty hours do not produce snapshots.
pub struct HourlyNotionalKll {
    current_hour_start_ms: Option<i64>,
    sketch: StreamingKllSketch,
    late_trades: u64,
}

impl Default for HourlyNotionalKll {
    fn default() -> Self {
        Self::new()
    }
}

impl HourlyNotionalKll {
    pub fn new() -> Self {
        Self {
            current_hour_start_ms: None,
            sketch: StreamingKllSketch::new(),
            late_trades: 0,
        }
    }

    pub fn on_trade(
        &mut self,
        timestamp_us: i64,
        price: f64,
        amount: f64,
    ) -> Option<HourlyNotionalKllSnapshot> {
        let notional = price * amount;
        if !notional.is_finite() || notional <= 0.0 {
            return None;
        }
        let hour_start_ms = align(timestamp_us.div_euclid(1_000), HOUR_MS);
        let snapshot = match self.current_hour_start_ms {
            None => {
                self.current_hour_start_ms = Some(hour_start_ms);
                None
            }
            Some(current) if hour_start_ms < current => {
                self.late_trades = self.late_trades.saturating_add(1);
                return None;
            }
            Some(current) if hour_start_ms > current => {
                let snapshot = self.freeze_current();
                self.current_hour_start_ms = Some(hour_start_ms);
                snapshot
            }
            Some(_) => None,
        };
        self.sketch.insert(notional);
        snapshot
    }

    pub fn flush(&mut self) -> Option<HourlyNotionalKllSnapshot> {
        self.freeze_current()
    }

    pub fn late_trades(&self) -> u64 {
        self.late_trades
    }

    fn freeze_current(&mut self) -> Option<HourlyNotionalKllSnapshot> {
        let hour_start_ms = self.current_hour_start_ms.take()?;
        if self.sketch.is_empty() {
            return None;
        }
        let snapshot = HourlyNotionalKllSnapshot {
            hour_start_ms,
            sketch: self.sketch.freeze(),
        };
        self.sketch.reset();
        Some(snapshot)
    }
}

impl BaselineBar {
    fn new(start_ms: i64) -> Self {
        Self {
            start_ms,
            has_trade: false,
            open: 0.0,
            high: 0.0,
            low: 0.0,
            close: 0.0,
            volume: 0.0,
            amount: 0.0,
            avg_amount: 0.0,
            count: 0,
            buy_count: 0,
            sell_count: 0,
            buy_amount: 0.0,
            sell_amount: 0.0,
            buy_volume: 0.0,
            sell_volume: 0.0,
            large_order: 0.0,
            medium_order: 0.0,
            small_order: 0.0,
            large_buy: 0.0,
            large_sell: 0.0,
            medium_buy: 0.0,
            medium_sell: 0.0,
            small_buy: 0.0,
            small_sell: 0.0,
            vwap: 0.0,
            buy_vwap: 0.0,
            sell_vwap: 0.0,
            net_buy_amount: 0.0,
            net_buy_volume: 0.0,
            net_buy_pct: 0.0,
            net_buy_large: 0.0,
            net_buy_medium: 0.0,
            net_buy_small: 0.0,
            depth20: BaselineDepth20 {
                bids: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
                asks: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
            },
            full_depth: None,
            depth_stats: None,
        }
    }

    fn update_trade(
        &mut self,
        is_buy: bool,
        price: f64,
        amount: f64,
        threshold: Option<AmountThreshold>,
    ) {
        let notional = price * amount;
        if !price.is_finite()
            || !amount.is_finite()
            || price <= 0.0
            || amount <= 0.0
            || !notional.is_finite()
        {
            return;
        }
        if !self.has_trade {
            self.has_trade = true;
            self.open = price;
            self.high = price;
            self.low = price;
        } else {
            self.high = self.high.max(price);
            self.low = self.low.min(price);
        }
        self.close = price;
        self.volume += amount;
        self.amount += notional;
        self.count = self.count.saturating_add(1);
        if is_buy {
            self.buy_count = self.buy_count.saturating_add(1);
            self.buy_amount += notional;
            self.buy_volume += amount;
        } else {
            self.sell_count = self.sell_count.saturating_add(1);
            self.sell_amount += notional;
            self.sell_volume += amount;
        }
        if let Some(threshold) = threshold {
            if notional >= threshold.large_notional_threshold {
                self.large_order += notional;
                if is_buy {
                    self.large_buy += notional;
                } else {
                    self.large_sell += notional;
                }
            } else if notional >= threshold.medium_notional_threshold {
                self.medium_order += notional;
                if is_buy {
                    self.medium_buy += notional;
                } else {
                    self.medium_sell += notional;
                }
            } else {
                self.small_order += notional;
                if is_buy {
                    self.small_buy += notional;
                } else {
                    self.small_sell += notional;
                }
            }
        }
    }

    fn merge(&mut self, source: &Self) {
        if source.has_trade {
            if !self.has_trade {
                self.has_trade = true;
                self.open = source.open;
                self.high = source.high;
                self.low = source.low;
            } else {
                self.high = self.high.max(source.high);
                self.low = self.low.min(source.low);
            }
            self.close = source.close;
        }
        self.volume += source.volume;
        self.amount += source.amount;
        self.count = self.count.saturating_add(source.count);
        self.buy_count = self.buy_count.saturating_add(source.buy_count);
        self.sell_count = self.sell_count.saturating_add(source.sell_count);
        self.buy_amount += source.buy_amount;
        self.sell_amount += source.sell_amount;
        self.buy_volume += source.buy_volume;
        self.sell_volume += source.sell_volume;
        self.large_order += source.large_order;
        self.medium_order += source.medium_order;
        self.small_order += source.small_order;
        self.large_buy += source.large_buy;
        self.large_sell += source.large_sell;
        self.medium_buy += source.medium_buy;
        self.medium_sell += source.medium_sell;
        self.small_buy += source.small_buy;
        self.small_sell += source.small_sell;
        // A resampled bar represents the right edge of its final 5-second
        // source bar. Preserve that bar's book exactly as we preserve its
        // closing trade price above.
        self.depth20 = source.depth20.clone();
        match (&mut self.full_depth, &source.full_depth) {
            (Some(target), Some(value)) => target.merge(value),
            (target, value) => *target = value.clone(),
        }
        match (&mut self.depth_stats, &source.depth_stats) {
            (Some(target), Some(value)) => target.merge(value),
            (target, value) => *target = *value,
        }
    }

    fn finalize(
        mut self,
        last_close: Option<f64>,
        last_vwap: Option<f64>,
        last_buy_vwap: Option<f64>,
        last_sell_vwap: Option<f64>,
    ) -> Self {
        if !self.has_trade {
            let px = last_close.unwrap_or(0.0);
            self.open = px;
            self.high = px;
            self.low = px;
            self.close = px;
        }
        self.avg_amount = if self.count == 0 {
            0.0
        } else {
            self.amount / self.count as f64
        };
        self.vwap = if self.volume > 0.0 {
            self.amount / self.volume
        } else {
            last_vwap.unwrap_or(0.0)
        };
        self.buy_vwap = if self.buy_volume > 0.0 {
            self.buy_amount / self.buy_volume
        } else {
            last_buy_vwap.unwrap_or(0.0)
        };
        self.sell_vwap = if self.sell_volume > 0.0 {
            self.sell_amount / self.sell_volume
        } else {
            last_sell_vwap.unwrap_or(0.0)
        };
        self.net_buy_amount = self.buy_amount - self.sell_amount;
        self.net_buy_volume = self.buy_volume - self.sell_volume;
        self.net_buy_pct = self.net_buy_amount / (self.buy_amount + self.sell_amount + 1e-6);
        self.net_buy_large = self.large_buy - self.large_sell;
        self.net_buy_medium = self.medium_buy - self.medium_sell;
        self.net_buy_small = self.small_buy - self.small_sell;
        self
    }

    /// Encodes the same wire format as the live trade-flow publisher.
    ///
    /// Size buckets are populated when trades were aggregated with thresholds.
    /// Missing book levels are encoded as zero price and zero amount so every
    /// completed bar has the standard 20-level wire shape.
    pub fn to_trade_flow_feature_payload(&self, symbol: &str, venue: u8) -> Result<Bytes> {
        let depth = &self.depth20;
        let values = self.trade_feature_values();
        let mut depth_values = [0.0; BASELINE_DEPTH_LEVELS * 4];
        for (index, (price, amount)) in depth.bids.iter().enumerate() {
            let offset = index * 2;
            depth_values[offset] = *price;
            depth_values[offset + 1] = *amount;
        }
        for (index, (price, amount)) in depth.asks.iter().enumerate() {
            let offset = BASELINE_DEPTH_LEVELS * 2 + index * 2;
            depth_values[offset] = *price;
            depth_values[offset + 1] = *amount;
        }
        TradeFlowFeatureMsg::encode_from_slices(
            symbol,
            venue,
            self.start_ms,
            &values,
            &depth_values,
        )
    }

    pub fn trade_feature_values(&self) -> [f64; TRADE_FLOW_FEATURE_DIM] {
        [
            self.open,
            self.high,
            self.low,
            self.close,
            self.volume,
            self.amount,
            self.avg_amount,
            self.count as f64,
            self.buy_count as f64,
            self.sell_count as f64,
            self.buy_amount,
            self.sell_amount,
            self.buy_volume,
            self.sell_volume,
            self.large_order,
            self.medium_order,
            self.small_order,
            self.large_buy,
            self.large_sell,
            self.medium_buy,
            self.medium_sell,
            self.small_buy,
            self.small_sell,
            self.vwap,
            self.buy_vwap,
            self.sell_vwap,
            self.net_buy_amount,
            self.net_buy_volume,
            self.net_buy_pct,
            self.net_buy_large,
            self.net_buy_medium,
            self.net_buy_small,
        ]
    }
}

/// Aggregate completed minute bars with the same volume/notional/depth contract.
/// Discard the first bucket if input begins partway through it.
pub struct MultiMinuteBaseline {
    state: BarState,
    first_complete_start: Option<i64>,
}

impl Default for MultiMinuteBaseline {
    fn default() -> Self {
        Self::new(300_000)
    }
}

impl MultiMinuteBaseline {
    pub fn new(bar_ms: i64) -> Self {
        assert!(bar_ms >= 60_000 && bar_ms % 60_000 == 0);
        Self {
            state: BarState::new(bar_ms),
            first_complete_start: None,
        }
    }
}

impl MultiMinuteBaseline {
    pub fn push(&mut self, minute: &BaselineBar) -> Vec<BaselineBar> {
        let first = *self.first_complete_start.get_or_insert_with(|| {
            let start = align(minute.start_ms, self.state.bar_ms);
            if start == minute.start_ms {
                start
            } else {
                start + self.state.bar_ms
            }
        });
        consume_sub_bar(&mut self.state, minute, 60_000)
            .into_iter()
            .flatten()
            .filter(|bar| bar.start_ms >= first)
            .collect()
    }
}

struct BarState {
    bar_ms: i64,
    current: Option<BaselineBar>,
    last_close: Option<f64>,
    last_vwap: Option<f64>,
    last_buy_vwap: Option<f64>,
    last_sell_vwap: Option<f64>,
    stats: BaselineStats,
}

impl BarState {
    fn new(bar_ms: i64) -> Self {
        Self {
            bar_ms,
            current: None,
            last_close: None,
            last_vwap: None,
            last_buy_vwap: None,
            last_sell_vwap: None,
            stats: BaselineStats {
                bar_ms,
                ..BaselineStats::default()
            },
        }
    }

    fn finalize(&mut self, bar: BaselineBar) -> BaselineBar {
        let bar = bar.finalize(
            self.last_close,
            self.last_vwap,
            self.last_buy_vwap,
            self.last_sell_vwap,
        );
        self.stats.closed_bars = self.stats.closed_bars.saturating_add(1);
        if bar.has_trade {
            self.stats.traded_bars = self.stats.traded_bars.saturating_add(1);
        }
        if bar.close > 0.0 {
            self.last_close = Some(bar.close);
        }
        if bar.vwap > 0.0 {
            self.last_vwap = Some(bar.vwap);
        }
        if bar.buy_vwap > 0.0 {
            self.last_buy_vwap = Some(bar.buy_vwap);
        }
        if bar.sell_vwap > 0.0 {
            self.last_sell_vwap = Some(bar.sell_vwap);
        }
        bar
    }

    fn close_current(&mut self) -> Option<BaselineBar> {
        self.current.take().map(|bar| self.finalize(bar))
    }
}

/// Local exact-time aggregations. 10s and 60s only consume finalized 5s bars.
pub struct LocalBaselineAggregator {
    base: BarState,
    ten_seconds: BarState,
    sixty_seconds: BarState,
    completed_ten_seconds: Vec<BaselineBar>,
    completed_sixty_seconds: Vec<BaselineBar>,
    orderbook: OrderBook,
    book_initialized: bool,
    next_book_update_id: i64,
    depth_flow: Option<DepthBookFlow>,
    /// Present for native bars finalized by a completed Kafka period watermark.
    period_watermark_ms: Option<i64>,
    /// Levels per side kept at the first book update of each UTC day.
    daily_book_levels: Option<usize>,
    /// Drop the previous book when a snapshot arrives instead of merging into it.
    snapshot_replaces_book: bool,
    book_day: Option<i64>,
}

impl Default for LocalBaselineAggregator {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalBaselineAggregator {
    pub fn new() -> Self {
        Self {
            base: BarState::new(BASELINE_BAR_MS),
            ten_seconds: BarState::new(RESAMPLED_BAR_MS[0]),
            sixty_seconds: BarState::new(RESAMPLED_BAR_MS[1]),
            completed_ten_seconds: Vec::new(),
            completed_sixty_seconds: Vec::new(),
            orderbook: OrderBook::new(),
            book_initialized: false,
            next_book_update_id: 1,
            depth_flow: None,
            period_watermark_ms: None,
            daily_book_levels: None,
            snapshot_replaces_book: false,
            book_day: None,
        }
    }

    /// Restart the retained Kafka book from its best `levels` per side every UTC
    /// midnight. Tardis day files begin with such a finite snapshot, so total
    /// depth and level counts in research data are rebuilt from it each day.
    pub fn restart_book_daily(&mut self, levels: usize) {
        self.daily_book_levels = Some(levels);
    }

    /// Restart the book from every complete snapshot, as the lgq research data
    /// does, instead of merging the snapshot into the levels already held.
    pub fn replace_book_on_snapshot(&mut self) {
        self.snapshot_replaces_book = true;
    }

    /// `period_pbs` can attach top-20 snapshots, which must not erase the rest.
    fn restart_from_snapshot(&mut self, bids: usize, asks: usize) {
        if self.snapshot_replaces_book && bids.max(asks) > PARTIAL_SNAPSHOT_LEVELS {
            self.orderbook = Default::default();
        }
    }

    /// Aggregate one native bar directly from period events. Empty intervals
    /// are skipped, and the caller closes bars only after the period completes.
    pub fn for_completed_periods(bar_ms: i64) -> Self {
        assert!(bar_ms >= 60_000 && bar_ms % 60_000 == 0);
        let mut aggregator = Self::new();
        aggregator.base = BarState::new(bar_ms);
        aggregator.period_watermark_ms = Some(0);
        aggregator.enable_full_depth();
        aggregator
    }

    pub fn close_completed_period(&mut self, end_ms: i64) -> Vec<BaselineBar> {
        let Some(previous) = self.period_watermark_ms else {
            return Vec::new();
        };
        let watermark = align(end_ms, self.base.bar_ms);
        if watermark <= previous {
            return Vec::new();
        }
        let mut completed = Vec::new();
        if self
            .base
            .current
            .as_ref()
            .is_some_and(|bar| bar.start_ms.saturating_add(self.base.bar_ms) <= watermark)
        {
            self.finish_base_current(&mut completed);
        }
        self.period_watermark_ms = Some(watermark);
        completed
    }

    pub fn enable_full_depth(&mut self) {
        self.depth_flow.get_or_insert_with(DepthBookFlow::default);
    }

    /// Applies an L2 snapshot or delta. A book is only usable after a snapshot.
    ///
    /// The Tardis snapshots are finite-depth, so snapshots intentionally merge into
    /// the accumulated book rather than clearing prices absent from the payload.
    pub fn on_book(
        &mut self,
        timestamp_us: i64,
        is_snapshot: bool,
        bids: &[Level],
        asks: &[Level],
    ) -> Vec<BaselineBar> {
        let mut completed = Vec::new();
        if !self.advance_to(timestamp_us, &mut completed) {
            return completed;
        }
        if !self.book_initialized && !is_snapshot {
            return completed;
        }
        self.start_depth_bar(timestamp_us);

        let bid_updates: Vec<(f64, f64)> = bids
            .iter()
            .map(|level| (level.price, level.amount))
            .collect();
        let ask_updates: Vec<(f64, f64)> = asks
            .iter()
            .map(|level| (level.price, level.amount))
            .collect();
        let update_id = self.next_book_update_id;
        self.next_book_update_id = self.next_book_update_id.saturating_add(1);
        if self.book_initialized && !is_snapshot {
            if let Some(flow) = &mut self.depth_flow {
                flow.observe(&self.orderbook, bids, asks);
            }
        }
        if is_snapshot {
            self.restart_from_snapshot(bids.len(), asks.len());
            self.orderbook
                .apply_snapshot(&bid_updates, &ask_updates, update_id, timestamp_us);
            self.book_initialized = true;
        } else {
            self.orderbook
                .apply_update(&bid_updates, &ask_updates, update_id, timestamp_us);
            if let Some(flow) = &mut self.depth_flow {
                flow.settle(&self.orderbook);
            }
        }
        if !self.orderbook.is_valid() {
            self.orderbook.prune_crossed_by_best_update_id();
        }
        completed
    }

    /// Replays retained Kafka L2 deltas without requiring a complete snapshot.
    ///
    /// Kafka retention can begin in the middle of a book sequence. Keep the
    /// partial-book behavior, but use the same crossed-book repair as
    /// `depth_pub`: retain the newer BBO side and remove crossed levels from
    /// the older side.
    pub fn on_retained_incremental_book(
        &mut self,
        timestamp_us: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> Vec<BaselineBar> {
        self.on_retained_book(timestamp_us, false, bids, asks)
    }

    /// Reconstruct retained book state without opening a bar or counting event flow.
    /// Used for Kafka records overlapping already-seeded hourly inputs.
    pub fn restore_retained_book(&mut self, timestamp_us: i64, bids: &[Level], asks: &[Level]) {
        let bids = bids.iter().map(|p| (p.price, p.amount)).collect::<Vec<_>>();
        let asks = asks.iter().map(|p| (p.price, p.amount)).collect::<Vec<_>>();
        let update_id = self.next_book_update_id;
        self.next_book_update_id = self.next_book_update_id.saturating_add(1);
        self.orderbook
            .apply_update(&bids, &asks, update_id, timestamp_us);
        if !self.orderbook.is_valid() {
            self.orderbook.prune_crossed_by_best_update_id();
        }
        self.book_initialized = true;
    }

    /// Kafka snapshots use depth_pub's merge semantics and do not count as event flow.
    pub fn on_retained_book(
        &mut self,
        timestamp_us: i64,
        is_snapshot: bool,
        bids: &[Level],
        asks: &[Level],
    ) -> Vec<BaselineBar> {
        let mut completed = Vec::new();
        if !self.advance_to(timestamp_us, &mut completed) {
            return completed;
        }
        if let Some(levels) = self.daily_book_levels {
            let day = timestamp_us.div_euclid(86_400_000_000);
            if self.book_day.replace(day).is_some_and(|old| old != day) {
                self.orderbook.retain_best(levels);
            }
        }
        self.start_depth_bar(timestamp_us);

        let bid_updates: Vec<(f64, f64)> = bids
            .iter()
            .map(|level| (level.price, level.amount))
            .collect();
        let ask_updates: Vec<(f64, f64)> = asks
            .iter()
            .map(|level| (level.price, level.amount))
            .collect();
        let update_id = self.next_book_update_id;
        self.next_book_update_id = self.next_book_update_id.saturating_add(1);
        if self.book_initialized && !is_snapshot {
            if let Some(flow) = &mut self.depth_flow {
                flow.observe(&self.orderbook, bids, asks);
            }
        }
        if is_snapshot {
            self.restart_from_snapshot(bids.len(), asks.len());
        }
        self.orderbook
            .apply_update(&bid_updates, &ask_updates, update_id, timestamp_us);
        if let Some(flow) = &mut self.depth_flow {
            flow.settle(&self.orderbook);
        }
        if !self.orderbook.is_valid() {
            self.orderbook.prune_crossed_by_best_update_id();
        }
        self.book_initialized = true;
        completed
    }

    fn start_depth_bar(&mut self, timestamp_us: i64) {
        if self.depth_flow.is_some() && self.base.current.is_none() {
            self.base.current = Some(BaselineBar::new(align(
                timestamp_us.div_euclid(1_000),
                self.base.bar_ms,
            )));
        }
    }

    /// Applies a trade and returns every bar closed before the containing time bucket.
    /// Once initialized, missing intervals are emitted with causal price forward-fill.
    pub fn on_trade(
        &mut self,
        timestamp_us: i64,
        is_buy: bool,
        price: f64,
        amount: f64,
    ) -> Vec<BaselineBar> {
        self.on_trade_inner(timestamp_us, is_buy, price, amount, None)
    }

    /// Applies a trade using fixed notional thresholds for order-size buckets.
    pub fn on_trade_with_threshold(
        &mut self,
        timestamp_us: i64,
        is_buy: bool,
        price: f64,
        amount: f64,
        threshold: AmountThreshold,
    ) -> Vec<BaselineBar> {
        self.on_trade_inner(timestamp_us, is_buy, price, amount, Some(threshold))
    }

    fn on_trade_inner(
        &mut self,
        timestamp_us: i64,
        is_buy: bool,
        price: f64,
        amount: f64,
        threshold: Option<AmountThreshold>,
    ) -> Vec<BaselineBar> {
        let mut completed = Vec::new();
        if !self.advance_to(timestamp_us, &mut completed) {
            self.base.stats.late_trades = self.base.stats.late_trades.saturating_add(1);
            return completed;
        }
        let timestamp_ms = timestamp_us.div_euclid(1_000);
        let target_start = align(timestamp_ms, self.base.bar_ms);
        if self.base.current.is_none() {
            let mut bar = BaselineBar::new(target_start);
            bar.update_trade(is_buy, price, amount, threshold);
            self.base.current = Some(bar);
        } else if let Some(bar) = self.base.current.as_mut() {
            bar.update_trade(is_buy, price, amount, threshold);
        }
        completed
    }

    pub fn flush(&mut self) -> Vec<BaselineBar> {
        let mut completed = Vec::new();
        self.finish_base_current(&mut completed);
        self.finish_resampled_bars();
        completed
    }

    /// Emits every initialized 5-second bucket whose start is before the exclusive end.
    pub fn flush_until_ms(&mut self, end_exclusive_ms: i64) -> Vec<BaselineBar> {
        let mut completed = Vec::new();
        if self.base.current.is_some() && end_exclusive_ms > 0 {
            let last_timestamp_ms = end_exclusive_ms.saturating_sub(1);
            let last_timestamp_us = last_timestamp_ms.saturating_mul(1_000);
            self.advance_to(last_timestamp_us, &mut completed);
        }
        self.finish_base_current(&mut completed);
        self.finish_resampled_bars();
        completed
    }

    fn finish_resampled_bars(&mut self) {
        if let Some(bar) = self.ten_seconds.close_current() {
            self.completed_ten_seconds.push(bar);
        }
        if let Some(bar) = self.sixty_seconds.close_current() {
            self.completed_sixty_seconds.push(bar);
        }
    }

    /// Returns finalized 10-second trade bars generated from finalized 5-second bars.
    pub fn drain_ten_second_bars(&mut self) -> Vec<BaselineBar> {
        std::mem::take(&mut self.completed_ten_seconds)
    }

    /// Returns finalized 60-second trade bars generated from finalized 5-second bars.
    pub fn drain_sixty_second_bars(&mut self) -> Vec<BaselineBar> {
        std::mem::take(&mut self.completed_sixty_seconds)
    }

    pub fn stats(&self) -> [BaselineStats; 3] {
        [
            self.base.stats.clone(),
            self.ten_seconds.stats.clone(),
            self.sixty_seconds.stats.clone(),
        ]
    }

    fn advance_to(&mut self, timestamp_us: i64, completed: &mut Vec<BaselineBar>) -> bool {
        let timestamp_ms = timestamp_us.div_euclid(1_000);
        if self
            .period_watermark_ms
            .is_some_and(|end| timestamp_ms < end)
        {
            return false;
        }
        let target_start = align(timestamp_ms, self.base.bar_ms);
        let Some(mut current_start) = self.base.current.as_ref().map(|bar| bar.start_ms) else {
            return true;
        };
        if target_start < current_start {
            return false;
        }

        if self.period_watermark_ms.is_some() {
            if current_start < target_start {
                self.finish_base_current(completed);
            }
            return true;
        }

        while current_start < target_start {
            self.finish_base_current(completed);
            current_start = current_start.saturating_add(self.base.bar_ms);
            self.base.current = Some(BaselineBar::new(current_start));
        }
        true
    }

    fn finish_base_current(&mut self, completed: &mut Vec<BaselineBar>) {
        let Some(mut bar) = self.base.close_current() else {
            return;
        };
        let (depth20, is_complete) = self.depth20();
        bar.depth20 = depth20;
        if let Some(flow) = &mut self.depth_flow {
            bar.depth_stats = Some(flow.stats());
            bar.full_depth = Some(DepthBookBar::from_book(
                &self.orderbook,
                std::mem::take(flow),
            ));
        }
        if is_complete {
            self.base.stats.depth20_bars = self.base.stats.depth20_bars.saturating_add(1);
        } else {
            self.base.stats.padded_depth20_bars =
                self.base.stats.padded_depth20_bars.saturating_add(1);
        }
        self.consume_base_bar(&bar);
        completed.push(bar);
    }

    fn depth20(&self) -> (BaselineDepth20, bool) {
        if !self.orderbook.is_valid() {
            return (
                BaselineDepth20 {
                    bids: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
                    asks: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
                },
                false,
            );
        }
        let (bids, asks) = self.orderbook.get_depth(BASELINE_DEPTH_LEVELS);
        let mut depth20 = BaselineDepth20 {
            bids: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
            asks: [(0.0, 0.0); BASELINE_DEPTH_LEVELS],
        };
        for (index, level) in bids.iter().enumerate() {
            depth20.bids[index] = *level;
        }
        for (index, level) in asks.iter().enumerate() {
            depth20.asks[index] = *level;
        }
        let is_complete = self.book_initialized
            && self.orderbook.is_valid()
            && bids.len() == BASELINE_DEPTH_LEVELS
            && asks.len() == BASELINE_DEPTH_LEVELS;
        (depth20, is_complete)
    }

    fn consume_base_bar(&mut self, bar: &BaselineBar) {
        if self.period_watermark_ms.is_some() {
            return;
        }
        for completed in consume_sub_bar(&mut self.ten_seconds, bar, BASELINE_BAR_MS)
            .into_iter()
            .flatten()
        {
            self.completed_ten_seconds.push(completed);
        }
        for completed in consume_sub_bar(&mut self.sixty_seconds, bar, BASELINE_BAR_MS)
            .into_iter()
            .flatten()
        {
            self.completed_sixty_seconds.push(completed);
        }
    }
}

fn consume_sub_bar(
    state: &mut BarState,
    source: &BaselineBar,
    source_bar_ms: i64,
) -> [Option<BaselineBar>; 2] {
    let target_start = align(source.start_ms, state.bar_ms);
    let mut completed = [None, None];
    match state.current.as_ref().map(|bar| bar.start_ms) {
        None => state.current = Some(BaselineBar::new(target_start)),
        Some(start) if target_start > start => {
            completed[0] = state.close_current();
        }
        Some(start) if target_start < start => return completed,
        Some(_) => {}
    }
    if state.current.is_none() {
        state.current = Some(BaselineBar::new(target_start));
    }
    if let Some(target) = state.current.as_mut() {
        target.merge(source);
    }
    if source.start_ms.saturating_add(source_bar_ms) >= target_start.saturating_add(state.bar_ms) {
        let target = if completed[0].is_some() { 1 } else { 0 };
        completed[target] = state.close_current();
    }
    completed
}

fn align(timestamp_ms: i64, bar_ms: i64) -> i64 {
    timestamp_ms - timestamp_ms.rem_euclid(bar_ms)
}

#[cfg(test)]
mod tests {
    #[test]
    fn daily_restart_keeps_the_best_levels_after_the_old_day_closes() {
        const DAY_US: i64 = 86_400_000_000;
        let levels = |rows: &[(f64, f64)]| -> Vec<Level> {
            rows.iter()
                .map(|&(p, a)| Level::from_values(p, a))
                .collect()
        };
        let run = |daily: bool| {
            let mut agg = LocalBaselineAggregator::new();
            agg.enable_full_depth();
            if daily {
                agg.restart_book_daily(2);
            }
            let bids = levels(&[(99.0, 1.0), (98.0, 1.0), (97.0, 1.0)]);
            let asks = levels(&[(101.0, 1.0), (102.0, 1.0), (103.0, 1.0)]);
            for ts in [DAY_US - 120_000_000, DAY_US - 60_000_000] {
                agg.on_retained_book(ts, false, &bids, &asks);
            }
            for ts in [DAY_US + 1_000_000, DAY_US + 61_000_000] {
                agg.on_retained_book(ts, false, &levels(&[(98.5, 1.0)]), &[]);
            }
            agg.drain_sixty_second_bars()
                .iter()
                .map(|b| {
                    let depth = b.full_depth.as_ref().unwrap();
                    (depth.depth_n_bid, depth.depth_n_ask)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(run(true).last(), Some(&(3.0, 2.0)));
        assert_eq!(run(false).last(), Some(&(4.0, 3.0)));
        // The last minute of the old day still sees the complete book.
        let bars = run(true);
        assert_eq!(bars[bars.len() - 2], (3.0, 3.0));
    }

    #[test]
    fn a_complete_snapshot_restarts_the_book_only_when_enabled() {
        let side = |from: f64, step: f64, n: usize| -> Vec<_> {
            (0..n)
                .map(|i| {
                    let price = from + step * i as f64;
                    mkt_parsers::msg::mkt_msg::Level::from_values(price, 1.0)
                })
                .collect()
        };
        // Bid levels held after a 40-level book meets a snapshot of `n` levels.
        let run = |replace: bool, retained: bool, n: usize| {
            let mut agg = super::LocalBaselineAggregator::new();
            agg.enable_full_depth();
            if replace {
                agg.replace_book_on_snapshot();
            }
            for (ts, from, n) in [(1, 90.0, 40), (1_000_000, 99.0, n)] {
                let (bids, asks) = (side(from, -0.5, n), side(101.0, 0.5, n));
                if retained {
                    agg.on_retained_book(ts, true, &bids, &asks);
                } else {
                    agg.on_book(ts, true, &bids, &asks);
                }
            }
            let bars = agg.flush();
            bars[0].full_depth.as_ref().unwrap().depth_n_bid
        };
        for retained in [false, true] {
            assert_eq!(run(true, retained, 30), 30.0);
            assert_eq!(run(false, retained, 30), 58.0);
            // The periodic top-20 snapshot merges either way.
            assert_eq!(run(true, retained, 10), 50.0);
        }
    }

    #[test]
    fn full_depth_bars_close_before_updates_and_exclude_snapshots_from_flow() {
        let mut agg = super::LocalBaselineAggregator::new();
        agg.enable_full_depth();
        let level = |p, q| mkt_parsers::msg::mkt_msg::Level::from_values(p, q);
        agg.on_retained_book(1, true, &[level(99.0, 2.0)], &[level(101.0, 3.0)]);
        agg.on_retained_book(1_000_000, false, &[level(99.0, 4.0)], &[]);
        // A partial snapshot merges, preserving the omitted far side, without flow.
        agg.on_retained_book(2_000_000, true, &[level(99.0, 7.0)], &[]);
        let closed = agg.on_retained_book(5_000_000, false, &[level(99.0, 8.0)], &[]);
        assert_eq!(closed.len(), 1);
        let row = closed[0].full_depth.as_ref().unwrap();
        assert_eq!(row.depth_bid_notional_all, 693.0);
        assert_eq!(row.depth_ask_notional_all, 303.0);
        assert_eq!(row.depth_bid_add_notional, 198.0);
        let closed = agg.on_retained_book(10_000_000, false, &[], &[]);
        assert_eq!(
            closed[0]
                .full_depth
                .as_ref()
                .unwrap()
                .depth_bid_add_notional,
            99.0
        );
        // Late input cannot change either the book or the next bar's flows.
        agg.on_retained_book(6_000_000, false, &[level(99.0, 100.0)], &[]);
        let closed = agg.on_retained_book(15_000_000, false, &[], &[]);
        let row = closed[0].full_depth.as_ref().unwrap();
        assert_eq!(row.depth_bid_add_notional, 0.0);
        assert_eq!(row.depth_bid_notional_all, 792.0);
    }

    #[test]
    fn full_depth_fifteen_minute_bar_uses_last_stock_and_sums_all_flows_without_trades() {
        let mut agg = super::LocalBaselineAggregator::new();
        agg.enable_full_depth();
        let level = |p, q| mkt_parsers::msg::mkt_msg::Level::from_values(p, q);
        agg.on_retained_book(1, true, &[level(99.0, 1.0)], &[level(101.0, 1.0)]);
        let mut resampler = super::MultiMinuteBaseline::new(900_000);
        let mut bars = Vec::new();
        for second in (5..=900).step_by(5) {
            agg.on_retained_book(
                second * 1_000_000,
                false,
                &[level(99.0, 1.0 + second as f64 / 5.0)],
                &[],
            );
            // Match the production consumer, which drains both queues.
            agg.drain_ten_second_bars();
            for minute in agg.drain_sixty_second_bars() {
                bars.extend(resampler.push(&minute));
            }
        }
        assert_eq!(bars.len(), 1);
        assert!(!bars[0].has_trade);
        let row = bars[0].full_depth.as_ref().unwrap();
        assert_eq!(row.depth_bid_notional_all, 180.0 * 99.0);
        assert_eq!(row.depth_bid_add_notional, 179.0 * 99.0);
        assert_eq!(row.depth_touch_bid_add_notional, 179.0 * 99.0);
        assert_eq!(row.depth_ask_add_notional, 0.0);
    }

    use super::{HourlyNotionalKll, LocalBaselineAggregator, HOUR_MS};
    use crate::common::amount_threshold::AmountThreshold;
    use mkt_parsers::msg::mkt_msg::Level;
    use mkt_parsers::msg::trade_flow_feature_msg::{TradeFlowFeatureMsg, TRADE_FLOW_FEATURE_DIM};

    #[test]
    fn five_minute_bars_merge_notional_and_final_depth_without_future_data() {
        let mut resampler = super::MultiMinuteBaseline::default();
        for minute in 0..5 {
            let mut bar = super::BaselineBar::new(minute * 60_000);
            bar.update_trade(true, 100.0 + minute as f64, 1.0, None);
            bar.update_trade(false, 110.0 + minute as f64, 2.0, None);
            bar.depth20.bids[0] = (99.0 + minute as f64, 3.0);
            let rows = resampler.push(&bar);
            if minute < 4 {
                assert!(rows.is_empty());
                continue;
            }
            assert_eq!(rows.len(), 1);
            let closed = &rows[0];
            assert_eq!(closed.start_ms, 0);
            assert_eq!(closed.open, 100.0);
            assert_eq!(closed.close, 114.0);
            assert_eq!(closed.low, 100.0);
            assert_eq!(closed.high, 114.0);
            assert_eq!(closed.count, 10);
            assert_eq!(closed.volume, 15.0);
            assert_eq!(closed.amount, 1630.0);
            assert_eq!(closed.vwap, 1630.0 / 15.0);
            assert_eq!(closed.buy_vwap, 102.0);
            assert_eq!(closed.sell_vwap, 112.0);
            assert_eq!(closed.depth20.bids[0], (103.0, 3.0));
        }
        let mut partial = super::MultiMinuteBaseline::default();
        for minute in 2..5 {
            assert!(partial
                .push(&super::BaselineBar::new(minute * 60_000))
                .is_empty());
        }
    }

    #[test]
    fn fifteen_minute_bars_use_all_fifteen_minutes_and_discard_partial_start() {
        let mut resampler = super::MultiMinuteBaseline::new(900_000);
        // Start in the middle of the first bucket; it must never be published.
        for minute in 2..30 {
            let offset = minute % 15;
            let mut bar = super::BaselineBar::new(minute * 60_000);
            bar.update_trade(true, 100.0 + offset as f64, 1.0, None);
            bar.update_trade(false, 110.0 + offset as f64, 2.0, None);
            bar.depth20.bids[0] = (99.0 + offset as f64, 3.0);
            let rows = resampler.push(&bar);
            if minute != 29 {
                assert!(rows.is_empty());
                continue;
            }
            assert_eq!(rows.len(), 1);
            let closed = &rows[0];
            assert_eq!(closed.start_ms, 900_000);
            assert_eq!(
                (closed.open, closed.high, closed.low, closed.close),
                (100.0, 124.0, 100.0, 124.0)
            );
            assert_eq!(closed.count, 30);
            assert_eq!(closed.volume, 45.0);
            assert_eq!(closed.amount, 5115.0);
            assert_eq!(closed.vwap, 5115.0 / 45.0);
            assert_eq!(closed.buy_vwap, 107.0);
            assert_eq!(closed.sell_vwap, 117.0);
            assert_eq!(closed.depth20.bids[0], (113.0, 3.0));
        }
    }

    #[test]
    fn resamples_only_finalized_five_second_bars() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_trade(1_000, true, 100.0, 1.0); // 0s
        agg.on_trade(5_001_000, false, 101.0, 1.0); // 5s, seals 0s
        agg.on_trade(10_001_000, true, 102.0, 1.0); // 10s, seals 5s and then 10s
        agg.flush();

        let stats = agg.stats();
        assert_eq!(stats[0].bar_ms, 5_000);
        assert_eq!(stats[0].closed_bars, 3);
        assert_eq!(stats[1].bar_ms, 10_000);
        assert_eq!(stats[1].closed_bars, 2);
        assert_eq!(stats[2].bar_ms, 60_000);
        assert_eq!(stats[2].closed_bars, 1);
    }

    #[test]
    fn exposes_finalized_ten_second_bars() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_trade(1_000, true, 100.0, 1.0);
        agg.on_trade(5_001_000, false, 101.0, 1.0);
        agg.on_trade(10_001_000, true, 102.0, 1.0);
        agg.flush();

        let completed = agg.drain_ten_second_bars();
        assert_eq!(completed.len(), 2);
        assert_eq!(completed[0].start_ms, 0);
        assert_eq!(completed[1].start_ms, 10_000);
        assert!(completed[0].has_trade);
        assert_eq!(completed[0].volume, 2.0);
        assert_eq!(completed[0].amount, 201.0);
    }

    #[test]
    fn exposes_finalized_sixty_second_bars() {
        let mut agg = LocalBaselineAggregator::new();
        for second in (0..=60).step_by(5) {
            agg.on_trade(second * 1_000_000 + 1, true, 100.0, 1.0);
        }

        let completed = agg.drain_sixty_second_bars();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].start_ms, 0);
        assert!(completed[0].has_trade);
    }

    #[test]
    fn sixty_second_bar_keeps_the_latest_five_second_depth20() {
        let mut agg = LocalBaselineAggregator::new();
        let initial_bids: Vec<Level> = (0..20)
            .map(|i| Level::from_values(100.0 - i as f64, 1.0))
            .collect();
        let initial_asks: Vec<Level> = (0..20)
            .map(|i| Level::from_values(101.0 + i as f64, 1.0))
            .collect();
        agg.on_book(1, true, &initial_bids, &initial_asks);

        for second in (0..=60).step_by(5) {
            if second == 55 {
                agg.on_book(
                    second * 1_000_000 + 1,
                    false,
                    &[Level::from_values(105.0, 2.0)],
                    &[Level::from_values(106.0, 3.0)],
                );
            }
            agg.on_trade(second * 1_000_000 + 2, true, 100.0, 1.0);
        }

        let completed = agg.drain_sixty_second_bars();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].depth20.bids[0], (105.0, 2.0));
        assert_eq!(completed[0].depth20.asks[0], (106.0, 3.0));
    }

    #[test]
    fn preserves_contiguous_sixty_second_bars_across_trade_gaps() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_trade(1, true, 100.0, 1.0);
        agg.on_trade(50_000_001, true, 100.0, 2.0);
        agg.on_trade(175_000_001, true, 100.0, 3.0);
        agg.on_trade(180_000_001, true, 100.0, 4.0);

        let completed = agg.drain_sixty_second_bars();
        assert_eq!(completed.len(), 3);
        assert_eq!(completed[0].start_ms, 0);
        assert_eq!(completed[0].amount, 300.0);
        assert_eq!(completed[1].start_ms, 60_000);
        assert!(!completed[1].has_trade);
        assert_eq!(completed[1].close, 100.0);
        assert_eq!(completed[1].amount, 0.0);
        assert_eq!(completed[2].start_ms, 120_000);
        assert_eq!(completed[2].amount, 300.0);
    }

    #[test]
    fn classifies_trade_notional_at_medium_and_large_boundaries() {
        let mut agg = LocalBaselineAggregator::new();
        let threshold = AmountThreshold {
            medium_notional_threshold: 100.0,
            large_notional_threshold: 200.0,
        };
        agg.on_trade_with_threshold(1_000, true, 10.0, 5.0, threshold);
        agg.on_trade_with_threshold(2_000, true, 10.0, 10.0, threshold);
        agg.on_trade_with_threshold(3_000, false, 10.0, 20.0, threshold);
        let closed = agg.on_book(5_001_000, false, &[], &[]);

        assert_eq!(closed.len(), 1);
        let bar = &closed[0];
        assert_eq!(bar.small_order, 50.0);
        assert_eq!(bar.medium_order, 100.0);
        assert_eq!(bar.large_order, 200.0);
        assert_eq!(bar.small_buy, 50.0);
        assert_eq!(bar.medium_buy, 100.0);
        assert_eq!(bar.large_sell, 200.0);
        assert_eq!(bar.net_buy_small, 50.0);
        assert_eq!(bar.net_buy_medium, 100.0);
        assert_eq!(bar.net_buy_large, -200.0);
        assert_eq!(
            bar.small_order + bar.medium_order + bar.large_order,
            bar.amount
        );
    }

    #[test]
    fn sixty_second_bar_merges_classified_five_second_bars() {
        let mut agg = LocalBaselineAggregator::new();
        let threshold = AmountThreshold {
            medium_notional_threshold: 100.0,
            large_notional_threshold: 200.0,
        };
        agg.on_trade_with_threshold(1_000, true, 10.0, 5.0, threshold);
        agg.on_trade_with_threshold(5_001_000, false, 10.0, 10.0, threshold);
        agg.on_trade_with_threshold(10_001_000, true, 10.0, 20.0, threshold);
        agg.flush();

        let completed = agg.drain_sixty_second_bars();
        assert_eq!(completed.len(), 1);
        let bar = &completed[0];
        assert_eq!(bar.small_order, 50.0);
        assert_eq!(bar.medium_order, 100.0);
        assert_eq!(bar.large_order, 200.0);
        assert_eq!(bar.net_buy_small, 50.0);
        assert_eq!(bar.net_buy_medium, -100.0);
        assert_eq!(bar.net_buy_large, 200.0);
    }

    #[test]
    fn forward_fills_missing_five_second_bars() {
        let mut agg = LocalBaselineAggregator::new();
        let mut bars = agg.on_trade(1_000, true, 100.0, 1.0);
        bars.extend(agg.on_trade(2_000, false, 101.0, 1.0));
        bars.extend(agg.on_trade(15_001_000, true, 110.0, 1.0));
        bars.extend(agg.flush());

        assert_eq!(
            bars.iter().map(|bar| bar.start_ms).collect::<Vec<_>>(),
            [0, 5_000, 10_000, 15_000]
        );
        assert!(bars[0].has_trade);
        for bar in &bars[1..3] {
            assert!(!bar.has_trade);
            assert_eq!(bar.open, 101.0);
            assert_eq!(bar.high, 101.0);
            assert_eq!(bar.low, 101.0);
            assert_eq!(bar.close, 101.0);
            assert_eq!(bar.volume, 0.0);
            assert_eq!(bar.count, 0);
            assert_eq!(bar.vwap, 100.5);
            assert_eq!(bar.buy_vwap, 100.0);
            assert_eq!(bar.sell_vwap, 101.0);
        }
        assert!(bars[3].has_trade);

        let stats = agg.stats();
        assert_eq!(stats[0].closed_bars, 4);
        assert_eq!(stats[0].traded_bars, 2);
        assert_eq!(stats[1].closed_bars, 2);
    }

    #[test]
    fn flush_until_emits_empty_tail_bars_before_end() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_trade(1_000, true, 100.0, 1.0);
        agg.on_trade(2_000, false, 101.0, 1.0);

        let bars = agg.flush_until_ms(20_000);
        assert_eq!(
            bars.iter().map(|bar| bar.start_ms).collect::<Vec<_>>(),
            [0, 5_000, 10_000, 15_000]
        );
        assert!(bars[0].has_trade);
        assert!(bars[1..].iter().all(|bar| !bar.has_trade));
        assert!(bars[1..].iter().all(|bar| bar.close == 101.0));
    }

    #[test]
    fn attaches_latest_depth20_when_a_bar_closes() {
        let mut agg = LocalBaselineAggregator::new();
        let bids: Vec<Level> = (0..20)
            .map(|i| Level::from_values(100.0 - i as f64, 1.0 + i as f64))
            .collect();
        let asks: Vec<Level> = (0..20)
            .map(|i| Level::from_values(101.0 + i as f64, 2.0 + i as f64))
            .collect();
        agg.on_book(100, true, &bids, &asks);
        agg.on_trade(1_000, true, 100.5, 1.0);
        let closed = agg.on_book(5_001_000, false, &[], &[]);

        assert_eq!(closed.len(), 1);
        let depth = &closed[0].depth20;
        assert_eq!(depth.bids[0], (100.0, 1.0));
        assert_eq!(depth.bids[19], (81.0, 20.0));
        assert_eq!(depth.asks[0], (101.0, 2.0));
        assert_eq!(depth.asks[19], (120.0, 21.0));
        assert_eq!(agg.stats()[0].depth20_bars, 1);
    }

    #[test]
    fn retained_kafka_deltas_prune_the_older_crossed_bbo_side() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_retained_incremental_book(
            100,
            &[
                Level::from_values(100.0, 1.0),
                Level::from_values(99.0, 1.0),
            ],
            &[
                Level::from_values(101.0, 1.0),
                Level::from_values(103.0, 1.0),
            ],
        );
        agg.on_retained_incremental_book(200, &[Level::from_values(102.0, 1.0)], &[]);
        agg.on_trade(1_000, true, 100.5, 1.0);
        let closed = agg.on_retained_incremental_book(5_001_000, &[], &[]);

        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].depth20.bids[0], (102.0, 1.0));
        assert_eq!(closed[0].depth20.asks[0], (103.0, 1.0));
    }

    #[test]
    fn does_not_attach_depth20_when_a_same_update_cross_cannot_be_pruned() {
        let mut agg = LocalBaselineAggregator::new();
        agg.on_retained_incremental_book(
            100,
            &[Level::from_values(101.0, 1.0)],
            &[Level::from_values(100.0, 1.0)],
        );
        agg.on_trade(1_000, true, 100.5, 1.0);
        let closed = agg.on_retained_incremental_book(5_001_000, &[], &[]);

        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].depth20.bids[0], (0.0, 0.0));
        assert_eq!(closed[0].depth20.asks[0], (0.0, 0.0));
    }

    #[test]
    fn prunes_crossed_book_before_attaching_depth20() {
        let mut agg = LocalBaselineAggregator::new();
        let bids: Vec<Level> = (0..25)
            .map(|i| Level::from_values(100.0 - i as f64, 1.0))
            .collect();
        let asks: Vec<Level> = (0..25)
            .map(|i| Level::from_values(101.0 + i as f64, 1.0))
            .collect();
        agg.on_book(100, true, &bids, &asks);
        agg.on_book(2_000_000, false, &[Level::from_values(102.0, 1.0)], &[]);
        agg.on_trade(3_000_000, true, 102.0, 1.0);
        let closed = agg.on_trade(5_001_000, false, 102.5, 1.0);

        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].depth20.bids[0], (102.0, 1.0));
        assert_eq!(closed[0].depth20.asks[0], (103.0, 1.0));
        assert_eq!(agg.stats()[0].depth20_bars, 1);
        assert_eq!(agg.stats()[0].padded_depth20_bars, 0);
    }

    #[test]
    fn encodes_depth20_bars_as_standard_trade_flow_messages() {
        let mut agg = LocalBaselineAggregator::new();
        let bids: Vec<Level> = (0..20)
            .map(|i| Level::from_values(100.0 - i as f64, 1.0 + i as f64))
            .collect();
        let asks: Vec<Level> = (0..20)
            .map(|i| Level::from_values(101.0 + i as f64, 2.0 + i as f64))
            .collect();
        agg.on_book(100, true, &bids, &asks);
        agg.on_trade(1_000, true, 100.5, 1.0);
        let closed = agg.on_book(5_001_000, false, &[], &[]);

        let bytes = closed[0]
            .to_trade_flow_feature_payload("BTCUSDT", 2)
            .expect("encode");
        let message = TradeFlowFeatureMsg::from_bytes(&bytes).expect("decode");
        assert_eq!(message.symbol, "BTCUSDT");
        assert_eq!(message.venue, 2);
        assert_eq!(message.ts, 0);
        assert_eq!(message.values.len(), TRADE_FLOW_FEATURE_DIM + 80);
        assert_eq!(message.values[0], 100.5);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM], 100.0);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 1], 1.0);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 78], 120.0);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 79], 21.0);
    }

    #[test]
    fn encodes_partial_or_missing_books_with_zero_padded_depth() {
        let mut agg = LocalBaselineAggregator::new();
        let bids: Vec<Level> = (0..2)
            .map(|i| Level::from_values(100.0 - i as f64, 1.0 + i as f64))
            .collect();
        let asks = [Level::from_values(101.0, 3.0)];
        agg.on_book(100, true, &bids, &asks);
        agg.on_trade(1_000, true, 100.5, 1.0);
        let closed = agg.on_trade(5_001_000, false, 100.6, 1.0);

        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].depth20.bids[0], (100.0, 1.0));
        assert_eq!(closed[0].depth20.bids[1], (99.0, 2.0));
        assert_eq!(closed[0].depth20.bids[2], (0.0, 0.0));
        assert_eq!(closed[0].depth20.asks[0], (101.0, 3.0));
        assert_eq!(closed[0].depth20.asks[1], (0.0, 0.0));
        assert_eq!(agg.stats()[0].padded_depth20_bars, 1);

        let message = TradeFlowFeatureMsg::from_bytes(
            &closed[0]
                .to_trade_flow_feature_payload("BTCUSDT", 2)
                .expect("encode"),
        )
        .expect("decode");
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 4], 0.0);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 42], 0.0);

        let mut without_book = LocalBaselineAggregator::new();
        without_book.on_trade(1_000, true, 100.0, 1.0);
        let closed = without_book.on_trade(5_001_000, true, 101.0, 1.0);
        let message = TradeFlowFeatureMsg::from_bytes(
            &closed[0]
                .to_trade_flow_feature_payload("BTCUSDT", 2)
                .expect("encode without a snapshot"),
        )
        .expect("decode without a snapshot");
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM], 0.0);
        assert_eq!(message.values[TRADE_FLOW_FEATURE_DIM + 79], 0.0);
    }

    #[test]
    fn freezes_kll_on_the_next_utc_hour() {
        let mut kll = HourlyNotionalKll::new();
        assert!(kll.on_trade(HOUR_MS * 1_000 - 1, 100.0, 2.0).is_none());
        let closed = kll
            .on_trade(HOUR_MS * 1_000, 100.0, 3.0)
            .expect("previous hour should freeze");
        assert_eq!(closed.hour_start_ms, 0);
        assert_eq!(closed.sketch.sample_count, 1);
        let trailing = kll.flush().expect("trailing hour should flush");
        assert_eq!(trailing.hour_start_ms, HOUR_MS);
        assert_eq!(trailing.sketch.sample_count, 1);
    }
}
