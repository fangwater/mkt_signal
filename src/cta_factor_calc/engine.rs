use super::config::{Calculation, Config, Interval, Market, MissingPolicy, Parameters, Plan};
use super::normalize::NormalizeState;
use anyhow::{Context, Result};
use mkt_parsers::msg::{mkt_msg::Level, trade_flow_feature_msg::TradeFlowFeatureMsg};
use period_pbs::{
    pb::{IncrementOrderBookInfo, PeriodMessage, TradeInfo},
    period::normalize_timestamp_ms,
};
use rolling_common::exact_rolling_window::ExactRollingWindow;
use runtime_common::symbol_util::normalize_symbol_for_internal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::factor_pub::{
    depth_book::DepthFactorId,
    fusion_factor_pub::{app::BaselineReplayState, SymbolFactorPlan},
    trade_flow_feature_pub::local_baseline::{
        BaselineBar, LocalBaselineAggregator, MultiMinuteBaseline,
    },
};
use crate::{common::amount_threshold::AmountThreshold, depth_pub::orderbook::OrderBook};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Field {
    pub raw: Option<f64>,
    pub value: Option<f64>,
    pub quantile: Option<f64>,
    pub median: Option<f64>,
    pub ready: bool,
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
#[path = "hourly_tests.rs"]
mod hourly_tests;

#[cfg(test)]
#[path = "minute_state_tests.rs"]
mod minute_state_tests;

/// One unversioned factor output. Vector factors (NQ) and scalar factors use
/// exactly the same field representation; no account or entry-rule context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorPoint {
    pub factor_id: String,
    pub ts_ms: i64,
    pub fields: BTreeMap<String, Field>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum FactorEvent {
    Point {
        generation: String,
        point: FactorPoint,
    },
    Removed {
        generation: String,
        factor_id: String,
    },
}
impl FactorPoint {
    pub fn ready(&self) -> bool {
        !self.fields.is_empty() && self.fields.values().all(|v| v.ready)
    }
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

pub use super::catalog::requires_amount_thresholds;

pub(crate) struct Transform {
    normalize: NormalizeState,
    ranks: ExactRollingWindow,
    min_periods: usize,
    inclusive_ranks: bool,
    /// Newest finite raw value, carried over missing ones when forward filling.
    last_raw: Option<f64>,
}

/// An ordinary minute formula's own live calculation state, never an hourly seed.
#[derive(Serialize, Deserialize)]
pub struct MinuteFormulaState {
    pub amount_thresholds: BTreeMap<String, [f64; 2]>,
    factors: BTreeMap<String, MinuteTransformState>,
}

#[derive(Serialize, Deserialize)]
struct MinuteTransformState {
    parameters: Parameters,
    normalize: NormalizeState,
    rank_slots: Vec<Option<f64>>,
    latest: FactorPoint,
}
impl Transform {
    pub(crate) fn new(params: &Parameters, interval: Interval) -> Self {
        Self {
            normalize: NormalizeState::new(
                params.normalize_window,
                params.normalize_min_periods,
                params.clip_zscore,
            ),
            ranks: ExactRollingWindow::new(params.rank_window),
            min_periods: params.rank_min_periods,
            inclusive_ranks: interval == Interval::Hour,
            last_raw: None,
        }
    }
    pub(crate) fn observe(&mut self, raw: Option<f64>, standardize: bool) -> Field {
        self.observe_inner(raw, standardize, false)
    }
    pub(crate) fn observe_with_forward_fill(&mut self, raw: Option<f64>) -> Field {
        self.observe_inner(raw, true, true)
    }
    fn observe_inner(&mut self, raw: Option<f64>, standardize: bool, forward_fill: bool) -> Field {
        // Forward filling carries the newest finite raw value into the z-score
        // window first; a score still missing then carries the last one.
        let input = if forward_fill {
            if let Some(value) = raw.filter(|v| v.is_finite()) {
                self.last_raw = Some(value);
            }
            self.last_raw
        } else {
            raw
        };
        let normalized = if standardize {
            self.normalize.observe(input.unwrap_or(f64::NAN))
        } else {
            input
        };
        // Crypto and minute-frequency rules reject carried scores. Domestic
        // futures hourly rules explicitly opt into causal forward filling.
        let value = if forward_fill {
            normalized
        } else {
            raw.and(normalized)
        }
        .and_then(finite);
        self.ranks.observe_slot(value.unwrap_or(f64::NAN));
        let quantile = if self.inclusive_ranks {
            (self.ranks.len() >= self.min_periods)
                .then(|| self.ranks.percentile_rank_last_inclusive())
                .flatten()
        } else {
            self.ranks.percentile_rank_last()
        };
        Field {
            raw,
            value,
            quantile,
            median: self.ranks.quantile_linear(0.5),
            ready: value.is_some() && quantile.is_some() && self.ranks.len() >= self.min_periods,
        }
    }
}

pub(crate) struct Nq {
    params: Parameters,
    closes: VecDeque<Option<f64>>,
    long: ExactRollingWindow,
    short: ExactRollingWindow,
}
impl Nq {
    pub(crate) fn new(params: &Parameters) -> Self {
        Self {
            params: params.clone(),
            closes: VecDeque::new(),
            long: ExactRollingWindow::new(params.rank_window),
            short: ExactRollingWindow::new(params.rank_window),
        }
    }
    pub(crate) fn observe(&mut self, mid: Option<f64>) -> BTreeMap<String, Field> {
        // Include the latest closed bar's mid in both the extrema and change
        // distributions. The output belongs to this same closed decision bar.
        let valid = mid.filter(|p| p.is_finite() && *p > 0.0);
        if valid.is_none() && self.params.missing_policy == MissingPolicy::ValidSamples {
            return BTreeMap::from([
                ("long".into(), Field::default()),
                ("short".into(), Field::default()),
            ]);
        }
        self.closes.push_back(valid);
        while self.closes.len() > self.params.lookback {
            self.closes.pop_front();
        }
        let low = self
            .closes
            .iter()
            .flatten()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let high = self
            .closes
            .iter()
            .flatten()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let buy = valid.and_then(|p| finite((p - low) / low));
        let sell = valid.and_then(|p| finite((p - high) / high));
        self.long.observe_slot(buy.unwrap_or(f64::NAN));
        self.short.observe_slot(sell.unwrap_or(f64::NAN));
        let field = |raw: Option<f64>, window: &ExactRollingWindow| {
            let quantile = window.percentile_rank_last();
            Field {
                raw,
                value: raw,
                quantile,
                median: window.quantile_linear(0.5),
                ready: raw.is_some()
                    && quantile.is_some()
                    && window.len() >= self.params.rank_min_periods,
            }
        };
        BTreeMap::from([
            ("long".into(), field(buy, &self.long)),
            ("short".into(), field(sell, &self.short)),
        ])
    }
}

struct Spread {
    watermarks: [i64; 2],
    pending: BTreeMap<i64, [Option<Option<f64>>; 2]>,
    transform: Transform,
}
impl Spread {
    fn new(parameters: &Parameters, interval: Interval) -> Self {
        Self {
            watermarks: [0; 2],
            pending: BTreeMap::new(),
            transform: Transform::new(parameters, interval),
        }
    }
    fn observe(&mut self, side: usize, ts: i64, mid: Option<f64>) -> Vec<(i64, Field)> {
        if ts <= self.watermarks[side] {
            return Vec::new();
        }
        self.watermarks[side] = ts;
        self.pending.entry(ts).or_insert([None, None])[side] = Some(mid);
        let watermark = self.watermarks[0].min(self.watermarks[1]);
        let mut output = Vec::new();
        while self
            .pending
            .first_key_value()
            .is_some_and(|(ts, _)| *ts <= watermark)
        {
            let (ts, pair) = self.pending.pop_first().unwrap();
            let raw = pair[0]
                .flatten()
                .zip(pair[1].flatten())
                .filter(|(a, b)| *a > 0.0 && *b > 0.0)
                .and_then(|(a, b)| finite((a - b) / a));
            output.push((ts, self.transform.observe(raw, false)));
        }
        // The later market must not accumulate unlimited state during an outage
        // of its counterpart. Missing values stay unknown when it recovers.
        let cutoff = self.watermarks[0].max(self.watermarks[1]) - 7 * 86_400_000;
        self.pending.retain(|ts, _| *ts >= cutoff);
        output
    }
}

enum Special {
    Nq(Nq),
    Spread(Spread),
}

type SeriesKey = (Market, String);
type GroupKey = (Market, String, Interval);

struct QuoteClock {
    interval: Interval,
    start: Option<i64>,
    last: Option<(i64, f64)>,
}
impl QuoteClock {
    fn new(interval: Interval) -> Self {
        Self {
            interval,
            start: None,
            last: None,
        }
    }
    fn observe(&mut self, ts: i64, mid: Option<f64>) -> Vec<(i64, Option<f64>)> {
        let start = ts.div_euclid(self.interval.millis()) * self.interval.millis();
        let current = self.start.get_or_insert(start);
        if start < *current {
            return Vec::new();
        }
        let mut output = Vec::new();
        while *current < start {
            let end = *current + self.interval.millis();
            let close = self
                .last
                .filter(|(t, _)| *t >= end - 60_000 && *t < end)
                .map(|(_, p)| p);
            output.push((end, close));
            *current = end;
            self.last = None;
        }
        self.last = mid.map(|p| (ts, p));
        output
    }
}

/// Native hourly input follows completed Kafka periods and their right-closed
/// event boundaries. It never synthesizes an absent hour from an old book.
#[derive(Default)]
struct HourlySeries {
    baseline: Option<LocalBaselineAggregator>,
    completed: Vec<BaselineBar>,
    quotes: BTreeMap<i64, Option<f64>>,
    period_end_us: i64,
    closed_end_ms: i64,
    accepting: bool,
}
impl HourlySeries {
    fn begin_period(&mut self, period: &PeriodMessage) {
        let end_us = period.ts.saturating_mul(1000);
        self.accepting = period.ts > 0 && end_us > self.period_end_us;
        if !self.accepting {
            return;
        }
        self.period_end_us = end_us;
    }
    fn event_time(&self, timestamp: i64) -> Option<i64> {
        let us = if timestamp >= 10_000_000_000_000 {
            timestamp
        } else {
            timestamp.saturating_mul(1000)
        };
        // Shift only the internal bucket coordinate by a microsecond so an
        // exact end timestamp is aggregated into the period it closes.
        (self.accepting && us > self.closed_end_ms.saturating_mul(1000) && us <= self.period_end_us)
            .then(|| us - 1)
    }
    fn on_book(&mut self, book: &IncrementOrderBookInfo, mid: Option<f64>) {
        let Some(us) = self.event_time(book.timestamp) else {
            // Seeded hours still supply the live book needed by subsequent deltas.
            let ts = normalize_timestamp_ms(book.timestamp).saturating_mul(1000);
            if !self.accepting && ts > 0 && ts <= self.period_end_us {
                if let Some(agg) = &mut self.baseline {
                    let bids = book
                        .bids
                        .iter()
                        .map(|p| Level::from_values(p.price, p.amount))
                        .collect::<Vec<_>>();
                    let asks = book
                        .asks
                        .iter()
                        .map(|p| Level::from_values(p.price, p.amount))
                        .collect::<Vec<_>>();
                    agg.restore_retained_book(ts, &bids, &asks);
                }
            }
            return;
        };
        let start = us.div_euclid(Interval::Hour.millis() * 1000) * Interval::Hour.millis();
        self.quotes.insert(start, mid);
        if let Some(agg) = &mut self.baseline {
            let bids = book
                .bids
                .iter()
                .map(|p| Level::from_values(p.price, p.amount))
                .collect::<Vec<_>>();
            let asks = book
                .asks
                .iter()
                .map(|p| Level::from_values(p.price, p.amount))
                .collect::<Vec<_>>();
            self.completed
                .extend(agg.on_retained_book(us, book.is_snapshot, &bids, &asks));
        }
    }
    fn on_trade(&mut self, trade: &TradeInfo, buy: bool, threshold: Option<AmountThreshold>) {
        let Some(us) = self.event_time(trade.timestamp) else {
            return;
        };
        let Some(agg) = &mut self.baseline else {
            return;
        };
        self.completed.extend(if let Some(threshold) = threshold {
            agg.on_trade_with_threshold(us, buy, trade.price, trade.amount, threshold)
        } else {
            agg.on_trade(us, buy, trade.price, trade.amount)
        });
    }
    fn finish_period(&mut self) -> (Vec<BaselineBar>, Vec<(Interval, i64, Option<f64>)>) {
        if !self.accepting {
            return (Vec::new(), Vec::new());
        }
        let hour = Interval::Hour.millis();
        let end_ms = self.period_end_us / 1000;
        if let Some(agg) = &mut self.baseline {
            self.completed.extend(agg.close_completed_period(end_ms));
        }
        let bars = std::mem::take(&mut self.completed);
        let mut quotes = Vec::new();
        while self
            .quotes
            .first_key_value()
            .is_some_and(|(start, _)| *start + hour <= end_ms)
        {
            let (start, close) = self.quotes.pop_first().unwrap();
            quotes.push((Interval::Hour, start + hour, close));
        }
        self.closed_end_ms = end_ms.div_euclid(hour) * hour;
        (bars, quotes)
    }
}

struct Series {
    baseline: Option<LocalBaselineAggregator>,
    hourly: Option<HourlySeries>,
    book: OrderBook,
    update_id: i64,
    last_book_ts: i64,
    clocks: BTreeMap<Interval, QuoteClock>,
    threshold: Option<AmountThreshold>,
}
impl Series {
    fn on_book(&mut self, book: &IncrementOrderBookInfo) -> Vec<(Interval, i64, Option<f64>)> {
        let ts = normalize_timestamp_ms(book.timestamp);
        if ts <= 0 || ts < self.last_book_ts {
            return Vec::new();
        }
        self.last_book_ts = ts;
        let bids = book
            .bids
            .iter()
            .map(|p| (p.price, p.amount))
            .collect::<Vec<_>>();
        let asks = book
            .asks
            .iter()
            .map(|p| (p.price, p.amount))
            .collect::<Vec<_>>();
        if book.is_snapshot {
            self.book = OrderBook::new();
        }
        self.update_id = self.update_id.saturating_add(1);
        self.book
            .apply_update(&bids, &asks, self.update_id, ts * 1000);
        if !self.book.is_valid() {
            self.book.prune_crossed_by_best_update_id();
        }
        // Retention can begin with deltas. A reconstructed two-sided BBO is
        // usable just as it is in LocalBaselineAggregator's retained replay.
        let mid = self
            .book
            .best_bid_price()
            .zip(self.book.best_ask_price())
            .filter(|(b, a)| b.is_finite() && a.is_finite() && *b > 0.0 && a >= b)
            .map(|(b, a)| (b + a) * 0.5);
        if let Some(hourly) = &mut self.hourly {
            hourly.on_book(book, mid);
        }
        // Close the previous bucket before using this book's price.
        let output = self
            .clocks
            .iter_mut()
            .flat_map(|(interval, clock)| {
                clock
                    .observe(ts, mid)
                    .into_iter()
                    .map(|(ts, p)| (*interval, ts, p))
                    .collect::<Vec<_>>()
            })
            .collect();
        if let Some(agg) = &mut self.baseline {
            let bids = bids
                .into_iter()
                .map(|(p, a)| Level::from_values(p, a))
                .collect::<Vec<_>>();
            let asks = asks
                .into_iter()
                .map(|(p, a)| Level::from_values(p, a))
                .collect::<Vec<_>>();
            agg.on_retained_book(ts * 1000, book.is_snapshot, &bids, &asks);
        }
        output
    }
    fn on_trade(&mut self, trade: &TradeInfo) {
        let buy = match trade.side.to_ascii_lowercase().as_str() {
            "b" | "buy" => true,
            "s" | "sell" => false,
            _ => return,
        };
        let ts = normalize_timestamp_ms(trade.timestamp) * 1000;
        if ts <= 0 {
            return;
        }
        if let Some(hourly) = &mut self.hourly {
            hourly.on_trade(trade, buy, self.threshold);
        }
        let Some(agg) = &mut self.baseline else {
            return;
        };
        if let Some(threshold) = self.threshold {
            agg.on_trade_with_threshold(ts, buy, trade.price, trade.amount, threshold);
        } else {
            agg.on_trade(ts, buy, trade.price, trade.amount);
        }
    }
}

struct FormulaGroup {
    interval: Interval,
    resampler: Option<MultiMinuteBaseline>,
    evaluator: BaselineReplayState,
    plan: SymbolFactorPlan,
    names: Vec<String>,
    transforms: Vec<Transform>,
    resume_until: Vec<i64>,
    needs_threshold: Vec<bool>,
    last_ts: i64,
}
impl FormulaGroup {
    fn retain(&mut self, plan: &Plan) -> Result<()> {
        let keep = self
            .names
            .iter()
            .map(|name| plan.calculations.contains_key(name))
            .collect::<Vec<_>>();
        let factors = self
            .plan
            .factor_names()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(_, name)| name.to_owned())
            .collect::<Vec<_>>();
        self.names = std::mem::take(&mut self.names)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(_, v)| v)
            .collect();
        self.transforms = std::mem::take(&mut self.transforms)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(_, v)| v)
            .collect();
        self.resume_until = std::mem::take(&mut self.resume_until)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(_, v)| v)
            .collect();
        self.needs_threshold = std::mem::take(&mut self.needs_threshold)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(_, v)| v)
            .collect();
        self.plan = SymbolFactorPlan::from_factor_names("cta-factor-calc", factors)?;
        Ok(())
    }
    fn new(calculations: &[&Calculation]) -> Result<Self> {
        let interval = calculations[0].id.interval;
        let names = calculations.iter().map(|c| c.id.name()).collect();
        let plan = SymbolFactorPlan::from_factor_names(
            "cta-factor-calc",
            calculations.iter().map(|c| c.id.factor.clone()).collect(),
        )?;
        Ok(Self {
            interval,
            resampler: (!matches!(interval, Interval::Minute | Interval::Hour))
                .then(|| MultiMinuteBaseline::new(interval.millis())),
            evaluator: BaselineReplayState::default(),
            plan,
            names,
            transforms: calculations
                .iter()
                .map(|c| Transform::new(&c.parameters, interval))
                .collect(),
            resume_until: vec![0; calculations.len()],
            needs_threshold: calculations
                .iter()
                .map(|c| requires_amount_thresholds(&c.id.factor))
                .collect(),
            last_ts: 0,
        })
    }
    fn observe(
        &mut self,
        symbol: &str,
        market: Market,
        minute: &BaselineBar,
        threshold_ready: bool,
    ) -> Result<Vec<FactorPoint>> {
        let bars = self
            .resampler
            .as_mut()
            .map_or_else(|| vec![minute.clone()], |r| r.push(minute));
        let mut output = Vec::new();
        for mut bar in bars {
            let end = bar.start_ms + self.interval.millis();
            if end <= self.last_ts {
                continue;
            }
            self.last_ts = end;
            bar.start_ms = end;
            let payload = bar.to_trade_flow_feature_payload(symbol, market.venue().to_u8())?;
            let msg = TradeFlowFeatureMsg::from_bytes(payload.as_ref())?;
            let baseline_ready = [0, 1, 2, 3, 23, 24, 25]
                .iter()
                .all(|i| msg.values[*i].is_finite() && msg.values[*i] > 0.0);
            if baseline_ready {
                self.evaluator.push(msg)?;
            }
            let raw = if baseline_ready {
                self.evaluator.factor_values_with_tp_vpi_006_min_periods(
                    &self.plan,
                    if self.interval == Interval::Minute {
                        360
                    } else {
                        280
                    },
                )
            } else {
                vec![f64::NAN; self.names.len()]
            };
            for (i, name) in self.plan.factor_names().enumerate() {
                // Rebuild raw formula inputs from Kafka, without advancing a
                // restored live normalization/rank window over the overlap.
                if end <= self.resume_until[i] {
                    continue;
                }
                let value = if let Some(depth) = DepthFactorId::from_name(name) {
                    bar.full_depth.as_ref().map(|book| book.factor(depth))
                } else {
                    finite(raw[i])
                }
                .and_then(finite);
                let value = value.filter(|_| !self.needs_threshold[i] || threshold_ready);
                let field = self.transforms[i].observe(value, true);
                output.push(FactorPoint {
                    factor_id: self.names[i].clone(),
                    ts_ms: end,
                    fields: BTreeMap::from([("value".into(), field)]),
                });
            }
        }
        Ok(output)
    }
}

pub struct Engine {
    pub plan: Plan,
    series: BTreeMap<SeriesKey, Series>,
    formula: BTreeMap<GroupKey, FormulaGroup>,
    special: BTreeMap<String, Special>,
    quote_jobs: BTreeMap<GroupKey, Vec<String>>,
    pub latest: BTreeMap<String, FactorPoint>,
    /// One preceding spread observation is needed by the entry filter. This
    /// history belongs to the replay generation, including during handover.
    pub previous_spreads: BTreeMap<String, FactorPoint>,
}
impl Engine {
    pub fn minute_formula_state(
        &self,
        thresholds: &BTreeMap<String, [f64; 2]>,
    ) -> MinuteFormulaState {
        let mut factors = BTreeMap::new();
        for group in self
            .formula
            .values()
            .filter(|g| g.interval != Interval::Hour)
        {
            for (i, id) in group.names.iter().enumerate() {
                if let Some(latest) = self.latest.get(id) {
                    let transform = &group.transforms[i];
                    factors.insert(
                        id.clone(),
                        MinuteTransformState {
                            parameters: self.plan.calculations[id].parameters.clone(),
                            normalize: transform.normalize.clone(),
                            rank_slots: transform.ranks.slots().collect(),
                            latest: latest.clone(),
                        },
                    );
                }
            }
        }
        MinuteFormulaState {
            amount_thresholds: thresholds.clone(),
            factors,
        }
    }

    pub fn restore_minute_formula_state(
        &mut self,
        state: &MinuteFormulaState,
        config: &Config,
    ) -> Result<usize> {
        let mut restored = 0;
        for (name, saved) in &state.factors {
            let id = super::config::FactorId::parse(name)?;
            anyhow::ensure!(
                id.is_formula() && id.interval != Interval::Hour,
                "minute checkpoint cannot contain hourly or special factors: {name}"
            );
            let Some(calculation) = self.plan.calculations.get(name) else {
                continue;
            };
            if calculation.parameters != saved.parameters {
                continue;
            }
            let key = format!("{}:{}", id.market.name(), id.symbol);
            if requires_amount_thresholds(&id.factor)
                && state.amount_thresholds.get(&key) != config.amount_thresholds.get(&key)
            {
                continue;
            }
            let p = &calculation.parameters;
            anyhow::ensure!(
                saved.normalize.valid_for(
                    p.normalize_window,
                    p.normalize_min_periods,
                    p.clip_zscore
                ) && saved.rank_slots.len() <= p.rank_window
                    && saved.rank_slots.iter().flatten().all(|v| v.is_finite())
                    && saved.latest.factor_id == *name
                    && saved.latest.ts_ms > 0
                    && saved.latest.ts_ms <= chrono::Utc::now().timestamp_millis()
                    && saved.latest.ts_ms % id.interval.millis() == 0
                    && saved.latest.fields.len() == 1
                    && saved.latest.fields.get("value").is_some_and(|field| [
                        field.raw,
                        field.value,
                        field.quantile,
                        field.median
                    ]
                    .into_iter()
                    .flatten()
                    .all(|v| v.is_finite())
                        && saved.rank_slots.last().copied().flatten() == field.value),
                "invalid minute checkpoint: {name}"
            );
            let group = self
                .formula
                .get_mut(&(id.market, id.symbol, id.interval))
                .context("missing minute formula group")?;
            let i = group
                .names
                .iter()
                .position(|v| v == name)
                .context("missing minute formula")?;
            let transform = &mut group.transforms[i];
            transform.normalize = saved.normalize.clone();
            transform.ranks = ExactRollingWindow::new(p.rank_window);
            for value in &saved.rank_slots {
                transform.ranks.observe_slot(value.unwrap_or(f64::NAN));
            }
            group.resume_until[i] = saved.latest.ts_ms;
            self.latest.insert(name.clone(), saved.latest.clone());
            restored += 1;
        }
        Ok(restored)
    }

    pub fn validate_minute_state_start(&self, market: Market, first_period_ms: i64) -> Result<()> {
        for ((source, _, interval), group) in &self.formula {
            if *source == market && *interval != Interval::Hour {
                for (i, cutoff) in group
                    .resume_until
                    .iter()
                    .enumerate()
                    .filter(|(_, ts)| **ts > 0)
                {
                    anyhow::ensure!(*cutoff >= first_period_ms - interval.millis(),
                        "minute checkpoint ends before retained Kafka for {}; refill the missing input interval", group.names[i]);
                }
            }
        }
        Ok(())
    }

    /// One-time checkpoint extraction from this worker's factual raw journal.
    /// Recompute the transforms and verify their recorded outputs before saving.
    pub fn replay_minute_journal_point(&mut self, mut point: FactorPoint) -> Result<bool> {
        let Some(calculation) = self.plan.calculations.get(&point.factor_id) else {
            return Ok(false);
        };
        let id = &calculation.id;
        if !id.is_formula() || id.interval == Interval::Hour {
            return Ok(false);
        }
        if let Some(previous) = self.latest.get(&point.factor_id) {
            anyhow::ensure!(
                point.ts_ms > previous.ts_ms,
                "duplicate or regressing minute journal point"
            );
        }
        let group = self
            .formula
            .get_mut(&(id.market, id.symbol.clone(), id.interval))
            .context("missing journal formula group")?;
        let i = group
            .names
            .iter()
            .position(|v| v == &point.factor_id)
            .context("missing journal formula")?;
        let field = point
            .fields
            .get("value")
            .context("missing journal scalar field")?;
        let rebuilt = group.transforms[i].observe(field.raw, true);
        let same = |a: Option<f64>, b: Option<f64>| match (a, b) {
            (Some(a), Some(b)) => (a - b).abs() <= 1e-10 * a.abs().max(b.abs()).max(1.0),
            (None, None) => true,
            _ => false,
        };
        anyhow::ensure!(
            rebuilt.ready == field.ready
                && same(rebuilt.value, field.value)
                && same(rebuilt.quantile, field.quantile)
                && same(rebuilt.median, field.median),
            "minute journal transform differs from the recorded live calculation: {} at {}",
            point.factor_id,
            point.ts_ms
        );
        point.fields.insert("value".into(), rebuilt);
        self.latest.insert(point.factor_id.clone(), point);
        Ok(true)
    }
    /// Replay native historical inputs into formula/normalization/rank state.
    /// This never publishes observations or reconstructs position ledgers.
    pub fn seed_hourly_history(
        &mut self,
        history: &super::hourly_history::HourlyHistory,
        cutoff_ms: i64,
    ) -> Result<super::hourly_history::SeedSummary> {
        use super::hourly_history::{SeedSummary, HOUR_MS};
        anyhow::ensure!(
            cutoff_ms % HOUR_MS == 0 && cutoff_ms <= history.manifest.end_ms,
            "hourly history ends before Kafka's first source hour; refresh the history package"
        );
        let mut summary = SeedSummary {
            cutoff_ms,
            ..Default::default()
        };
        for ((market, symbol, interval), group) in &mut self.formula {
            if *market != history.manifest.market || *interval != Interval::Hour {
                continue;
            }
            let Some(inputs) = history.rows.get(symbol) else {
                summary.missing_symbols.push(symbol.clone());
                continue;
            };
            anyhow::ensure!(
                group.last_ts == 0,
                "cannot seed an already-running hourly formula group"
            );
            let mut count = 0;
            for input in inputs
                .iter()
                .take_while(|row| row.bar.start_ms + HOUR_MS <= cutoff_ms)
            {
                for point in group.observe(symbol, *market, &input.bar, input.classified)? {
                    summary
                        .ready_formulas
                        .insert(point.factor_id.clone(), point.ready());
                }
                count += 1;
            }
            summary.formula_rows.insert(symbol.clone(), count);
        }
        let nq = self
            .plan
            .calculations
            .iter()
            .filter(|(_, c)| {
                c.id.market == history.manifest.market
                    && c.id.interval == Interval::Hour
                    && c.id.factor == "nq"
            })
            .map(|(id, c)| (id.clone(), c.id.symbol.clone()))
            .collect::<Vec<_>>();
        for (id, symbol) in nq {
            let Some(inputs) = history.rows.get(&symbol) else {
                continue;
            };
            let prices = inputs
                .iter()
                .take_while(|row| row.bar.start_ms + HOUR_MS <= cutoff_ms)
                .filter_map(|row| {
                    let close = row.nq_price?;
                    (close.is_finite() && close > 0.0).then_some(
                        super::hourly_history::HourlyPrice {
                            end_ms: row.bar.start_ms + HOUR_MS,
                            mid: close,
                        },
                    )
                })
                .collect::<Vec<_>>();
            if !prices.is_empty() {
                self.seed_hourly_nq(&id, &prices, cutoff_ms)?;
                if let Some(Special::Nq(nq)) = self.special.get(&id) {
                    summary.ready_nq.insert(
                        id.clone(),
                        nq.long.len() >= nq.params.rank_min_periods
                            && nq.short.len() >= nq.params.rank_min_periods,
                    );
                }
                summary.nq_rows.insert(id, prices.len());
            }
        }
        // Retained Kafka can overlap a prepared archive. Rebuild its book from
        // those records, but do not aggregate seeded hours or advance NQ twice.
        for ((market, symbol), series) in &mut self.series {
            if *market != history.manifest.market || !history.rows.contains_key(symbol) {
                continue;
            }
            if let Some(hourly) = &mut series.hourly {
                hourly.period_end_us = cutoff_ms.saturating_mul(1000);
                hourly.closed_end_ms = cutoff_ms;
                if let Some(baseline) = &mut hourly.baseline {
                    baseline.close_completed_period(cutoff_ms);
                }
            }
        }
        summary.missing_symbols.sort();
        summary.missing_symbols.dedup();
        Ok(summary)
    }

    /// Seed only NQ state from native Tardis BBO prices. Historical observations
    /// never enter the current factor output or the position ledger.
    pub(crate) fn seed_hourly_nq(
        &mut self,
        factor_id: &str,
        rows: &[super::hourly_history::HourlyPrice],
        cutoff_ms: i64,
    ) -> Result<()> {
        let calculation = self
            .plan
            .calculations
            .get(factor_id)
            .context("unknown hourly NQ seed factor")?;
        anyhow::ensure!(
            calculation.id.factor == "nq" && calculation.id.interval == Interval::Hour,
            "native price seeds are only for hourly NQ"
        );
        anyhow::ensure!(
            !self.latest.contains_key(factor_id),
            "cannot seed NQ after Kafka observations"
        );
        let mut previous = 0;
        for row in rows {
            anyhow::ensure!(
                row.end_ms > previous
                    && row.end_ms <= cutoff_ms
                    && row.end_ms % Interval::Hour.millis() == 0
                    && row.mid.is_finite()
                    && row.mid > 0.0,
                "invalid, overlapping or unfinished hourly NQ seed row"
            );
            previous = row.end_ms;
        }
        let Some(Special::Nq(state)) = self.special.get_mut(factor_id) else {
            anyhow::bail!("missing hourly NQ seed state");
        };
        anyhow::ensure!(
            state.closes.is_empty() && state.long.is_empty() && state.short.is_empty(),
            "hourly NQ is already seeded"
        );
        for row in rows {
            state.observe(Some(row.mid));
        }
        Ok(())
    }
    pub fn seed_hourly_histories(
        &mut self,
        histories: &BTreeMap<Market, super::hourly_history::HourlyHistory>,
    ) -> Result<BTreeMap<Market, super::hourly_history::SeedSummary>> {
        let mut summaries = BTreeMap::new();
        for (market, history) in histories {
            let summary = self.seed_hourly_history(history, history.manifest.end_ms)?;
            anyhow::ensure!(
                summary.missing_symbols.is_empty(),
                "missing native hourly formula symbols for {}: {:?}",
                market.name(),
                summary.missing_symbols
            );
            summaries.insert(*market, summary);
        }
        for calculation in self
            .plan
            .calculations
            .values()
            .filter(|c| c.id.interval == Interval::Hour && c.id.factor == "spread")
        {
            let id = &calculation.id;
            let reference = id
                .reference_market
                .context("spread has no reference market")?;
            let first = histories
                .get(&id.market)
                .context("missing spread direction hourly history")?;
            let second = histories
                .get(&reference)
                .context("missing spread reference hourly history")?;
            anyhow::ensure!(
                first.manifest.end_ms == second.manifest.end_ms,
                "spread history cutoffs differ"
            );
            let a = first
                .rows
                .get(&id.symbol)
                .context("missing spread direction symbol")?;
            let b = second
                .rows
                .get(&id.symbol)
                .context("missing spread reference symbol")?;
            let mut times = BTreeMap::<i64, [Option<f64>; 2]>::new();
            for (side, rows) in [a, b].into_iter().enumerate() {
                for row in rows {
                    times
                        .entry(row.bar.start_ms + Interval::Hour.millis())
                        .or_default()[side] = row.nq_price;
                }
            }
            let Some(Special::Spread(state)) = self.special.get_mut(&id.name()) else {
                anyhow::bail!("missing hourly spread seed state");
            };
            anyhow::ensure!(state.watermarks == [0; 2], "hourly spread already observed");
            let mut ready = false;
            for (ts, pair) in times {
                state.observe(0, ts, pair[0]);
                for (_, field) in state.observe(1, ts, pair[1]) {
                    ready = field.ready;
                }
            }
            summaries
                .get_mut(&id.market)
                .context("missing direction seed summary")?
                .ready_spreads
                .insert(id.name(), ready);
        }
        Ok(summaries)
    }
    pub fn new(plan: Plan, config: &Config) -> Result<Self> {
        let mut engine = Self {
            plan,
            series: BTreeMap::new(),
            formula: BTreeMap::new(),
            special: BTreeMap::new(),
            quote_jobs: BTreeMap::new(),
            latest: BTreeMap::new(),
            previous_spreads: BTreeMap::new(),
        };
        let mut groups: BTreeMap<GroupKey, Vec<&Calculation>> = BTreeMap::new();
        for (name, calculation) in &engine.plan.calculations {
            let id = &calculation.id;
            for market in id.markets() {
                let key = (market, id.symbol.clone());
                let series = engine.series.entry(key).or_insert_with(|| {
                    let threshold = config
                        .amount_thresholds
                        .get(&format!("{}:{}", market.name(), id.symbol))
                        .map(|p| AmountThreshold {
                            medium_notional_threshold: p[0],
                            large_notional_threshold: p[1],
                        });
                    Series {
                        baseline: None,
                        hourly: None,
                        book: OrderBook::new(),
                        update_id: 0,
                        last_book_ts: 0,
                        clocks: BTreeMap::new(),
                        threshold,
                    }
                });
                if id.interval == Interval::Hour {
                    let hourly = series.hourly.get_or_insert_with(HourlySeries::default);
                    if id.is_formula() {
                        hourly.baseline.get_or_insert_with(|| {
                            LocalBaselineAggregator::for_completed_periods(Interval::Hour.millis())
                        });
                    }
                } else if id.is_formula() {
                    let agg = series
                        .baseline
                        .get_or_insert_with(LocalBaselineAggregator::new);
                    if DepthFactorId::from_name(&id.factor).is_some() {
                        agg.enable_full_depth();
                    }
                } else {
                    series
                        .clocks
                        .entry(id.interval)
                        .or_insert_with(|| QuoteClock::new(id.interval));
                }
                if !id.is_formula() {
                    engine
                        .quote_jobs
                        .entry((market, id.symbol.clone(), id.interval))
                        .or_default()
                        .push(name.clone());
                }
            }
            if id.is_formula() {
                groups
                    .entry((id.market, id.symbol.clone(), id.interval))
                    .or_default()
                    .push(calculation);
            } else if id.factor == "nq" {
                engine
                    .special
                    .insert(name.clone(), Special::Nq(Nq::new(&calculation.parameters)));
            } else {
                engine.special.insert(
                    name.clone(),
                    Special::Spread(Spread::new(&calculation.parameters, id.interval)),
                );
            }
        }
        for (key, calculations) in groups {
            engine
                .formula
                .insert(key, FormulaGroup::new(&calculations)?);
        }
        Ok(engine)
    }
    pub fn on_period(
        &mut self,
        market: Market,
        period: &PeriodMessage,
    ) -> Result<Vec<FactorPoint>> {
        let mut points = Vec::new();
        for ((m, _), series) in &mut self.series {
            if *m == market {
                if let Some(hourly) = &mut series.hourly {
                    hourly.begin_period(period);
                }
            }
        }
        for info in &period.symbol_infos {
            let symbol = normalize_symbol_for_internal(&info.symbol);
            let Some(series) = self.series.get_mut(&(market, symbol.clone())) else {
                continue;
            };
            enum Event<'a> {
                Book(&'a IncrementOrderBookInfo),
                Trade(&'a TradeInfo),
            }
            let mut events = info
                .incs
                .iter()
                .map(Event::Book)
                .chain(info.trades.iter().map(Event::Trade))
                .collect::<Vec<_>>();
            events.sort_by_key(|e| {
                normalize_timestamp_ms(match e {
                    Event::Book(b) => b.timestamp,
                    Event::Trade(t) => t.timestamp,
                })
            });
            let mut quotes = Vec::new();
            for event in events {
                match event {
                    Event::Book(book) => quotes.extend(series.on_book(book)),
                    Event::Trade(trade) => series.on_trade(trade),
                }
            }
            let threshold_ready = series.threshold.is_some();
            let minutes = if let Some(agg) = &mut series.baseline {
                agg.drain_ten_second_bars();
                agg.drain_sixty_second_bars()
            } else {
                Vec::new()
            };
            self.observe_quotes(market, &symbol, quotes, &mut points)?;
            for minute in minutes {
                for ((group_market, group_symbol, _), group) in
                    self.formula.iter_mut().filter(|((m, s, interval), _)| {
                        *m == market && s == &symbol && *interval != Interval::Hour
                    })
                {
                    points.extend(group.observe(
                        group_symbol,
                        *group_market,
                        &minute,
                        threshold_ready,
                    )?);
                }
            }
        }
        let hourly = self
            .series
            .iter_mut()
            .filter(|((m, _), _)| *m == market)
            .filter_map(|((_, symbol), series)| {
                let (bars, quotes) = series.hourly.as_mut()?.finish_period();
                Some((symbol.clone(), series.threshold.is_some(), bars, quotes))
            })
            .collect::<Vec<_>>();
        for (symbol, threshold_ready, bars, quotes) in hourly {
            self.observe_quotes(market, &symbol, quotes, &mut points)?;
            if let Some(group) = self
                .formula
                .get_mut(&(market, symbol.clone(), Interval::Hour))
            {
                for bar in bars {
                    points.extend(group.observe(&symbol, market, &bar, threshold_ready)?);
                }
            }
        }
        points.sort_by(|a, b| (a.ts_ms, &a.factor_id).cmp(&(b.ts_ms, &b.factor_id)));
        points.retain(|p| {
            self.plan.calculations.contains_key(&p.factor_id)
                && self
                    .latest
                    .get(&p.factor_id)
                    .is_none_or(|old| p.ts_ms > old.ts_ms)
        });
        for point in &points {
            if point.factor_id.ends_with("-spread") {
                if let Some(previous) = self
                    .latest
                    .get(&point.factor_id)
                    .filter(|p| p.ts_ms < point.ts_ms)
                {
                    self.previous_spreads
                        .insert(point.factor_id.clone(), previous.clone());
                }
            }
            self.latest.insert(point.factor_id.clone(), point.clone());
        }
        Ok(points)
    }
    fn observe_quotes(
        &mut self,
        market: Market,
        symbol: &str,
        quotes: Vec<(Interval, i64, Option<f64>)>,
        points: &mut Vec<FactorPoint>,
    ) -> Result<()> {
        for (interval, ts, mid) in quotes {
            for name in self
                .quote_jobs
                .get(&(market, symbol.to_string(), interval))
                .into_iter()
                .flatten()
            {
                let id = &self.plan.calculations[name].id;
                match self.special.get_mut(name).context("missing factor state")? {
                    Special::Nq(state) => points.push(FactorPoint {
                        factor_id: name.clone(),
                        ts_ms: ts,
                        fields: state.observe(mid),
                    }),
                    Special::Spread(state) => {
                        for (ts, field) in state.observe(usize::from(market != id.market), ts, mid)
                        {
                            points.push(FactorPoint {
                                factor_id: name.clone(),
                                ts_ms: ts,
                                fields: BTreeMap::from([("value".into(), field)]),
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }
    pub fn retain_plan(&mut self, plan: Plan) -> Result<()> {
        self.special
            .retain(|name, _| plan.calculations.contains_key(name));
        self.latest
            .retain(|name, _| plan.calculations.contains_key(name));
        self.previous_spreads
            .retain(|name, _| plan.calculations.contains_key(name));
        for names in self.quote_jobs.values_mut() {
            names.retain(|name| plan.calculations.contains_key(name));
        }
        // Formula groups retain their rolling history; deleted formulas stop
        // being evaluated even when other factors still use this input series.
        self.formula.retain(|_, group| {
            group
                .names
                .iter()
                .any(|name| plan.calculations.contains_key(name))
        });
        for group in self.formula.values_mut() {
            group.retain(&plan)?;
        }
        self.quote_jobs.retain(|_, names| !names.is_empty());
        let needed = plan
            .calculations
            .values()
            .flat_map(|c| c.id.markets().map(move |m| (m, c.id.symbol.clone())))
            .collect::<BTreeSet<_>>();
        self.series.retain(|key, _| needed.contains(key));
        for ((market, symbol), series) in &mut self.series {
            series.clocks.retain(|interval, _| {
                self.quote_jobs
                    .contains_key(&(*market, symbol.clone(), *interval))
            });
            if !self
                .formula
                .keys()
                .any(|(m, s, interval)| m == market && s == symbol && *interval != Interval::Hour)
            {
                series.baseline = None;
            }
            let hourly_formula =
                self.formula
                    .contains_key(&(*market, symbol.clone(), Interval::Hour));
            if !hourly_formula
                && !self
                    .quote_jobs
                    .contains_key(&(*market, symbol.clone(), Interval::Hour))
            {
                series.hourly = None;
            } else if !hourly_formula {
                if let Some(hourly) = &mut series.hourly {
                    hourly.baseline = None;
                }
            }
        }
        self.plan = plan;
        Ok(())
    }
}
