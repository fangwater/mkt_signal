use super::config::{Config, Rule};
use super::newlib;
use crate::cta_factor_calc::{
    config::{Interval, Parameters},
    engine::{Field, Nq, Transform},
};
use crate::cta_perp::{
    config::{CtaPerpConfig, PositionAlgorithm},
    factors::{mean_bar, SymbolFactors, WeightedBar},
    interval::BarInterval,
    positions::next_position_flag,
};
use crate::factor_pub::cn_features::{
    FuturesDepth5, FuturesFactorPlan, FuturesFusionInput, FuturesFusionState, FuturesTradeBar,
    FUTURES_TRADE_FIELD_COUNT,
};
use anyhow::{ensure, Context, Result};
use cn_market_proto::{Book5, BookLevel, MinuteBar};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use trade_signal::model_output_hub::ModelOutputScoreLookupResult;

pub(super) fn parameters(interval: Interval, nq: bool) -> Parameters {
    let mut params = Parameters::for_interval(interval, nq);
    if interval == Interval::Hour && !nq {
        params.normalize_window = 120;
        params.normalize_min_periods = 60;
    }
    params
}

/// The z-score and quantile windows of new-library rules at a frequency.
pub(super) fn new_library_windows(interval: Interval) -> Result<newlib::Windows> {
    match interval {
        Interval::Hour => Ok(newlib::Windows::HOUR),
        Interval::Minute => Ok(newlib::Windows::MINUTE),
        _ => anyhow::bail!("new-library factors run on 1min or 1h bars"),
    }
}

/// z-score parameters of new-library rules (their quantile is their own).
fn new_library_parameters(interval: Interval) -> Result<Parameters> {
    let windows = new_library_windows(interval)?;
    let mut params = parameters(interval, false);
    params.normalize_window = windows.z_window;
    params.normalize_min_periods = windows.z_min;
    Ok(params)
}

impl Bar {
    /// A row of the research HFQ bar files; `ts` is its start in seconds.
    pub(super) fn from_hfq(ts: i64, minutes: usize, trading_day: u32, bar: &newlib::Input) -> Self {
        let level = |l: &newlib::Level| BookLevel {
            price: l.price.is_finite().then_some(l.price),
            volume_lots: l.qty.is_finite().then_some(l.qty),
        };
        let mut trade = [0.; FUTURES_TRADE_FIELD_COUNT];
        for (i, v) in [
            (0, bar.open),
            (1, bar.high),
            (2, bar.low),
            (3, bar.close),
            (4, bar.volume),
            (5, bar.amount),
            (6, bar.avg_amount),
            (7, bar.count),
            (8, bar.buy_count),
            (9, bar.sell_count),
            (10, bar.buy_amount),
            (11, bar.sell_amount),
            (12, bar.buy_volume),
            (13, bar.sell_volume),
            (14, bar.large_order),
            (15, bar.medium_order),
            (16, bar.small_order),
            (17, bar.large_buy),
            (18, bar.large_sell),
            (19, bar.medium_buy),
            (20, bar.medium_sell),
            (21, bar.small_buy),
            (22, bar.small_sell),
            (23, bar.vwap),
            (24, bar.buy_vwap),
            (25, bar.sell_vwap),
            (29, bar.net_buy_large),
            (30, bar.net_buy_medium),
            (31, bar.net_buy_small),
        ] {
            trade[i] = v;
        }
        let book = Book5 {
            bids: bar.bids.iter().map(level).collect(),
            asks: bar.asks.iter().map(level).collect(),
        };
        Self::from_columns(
            ts * 1000,
            minutes,
            trading_day,
            trade,
            book,
            bar.mid,
            bar.twap,
        )
    }
    /// An HFQ bar assembled from stored bar columns.
    pub(super) fn from_columns(
        start_ms: i64,
        minutes: usize,
        trading_day: u32,
        trade: [f64; FUTURES_TRADE_FIELD_COUNT],
        book: Book5,
        mid: f64,
        twap: f64,
    ) -> Self {
        Self {
            start_ms,
            end_ms: start_ms + minutes as i64 * 60_000,
            trading_day,
            minutes,
            trade,
            book,
            mid,
            twap,
            additive_hfq: true,
        }
    }
}

/// The new-library view of a closed bar.
fn new_library_input(bar: &Bar) -> newlib::Input {
    let v = &bar.trade;
    let levels = |levels: &[cn_market_proto::BookLevel]| {
        let mut out = [newlib::Level {
            price: f64::NAN,
            qty: f64::NAN,
        }; 5];
        for (slot, level) in out.iter_mut().zip(levels) {
            *slot = newlib::Level {
                price: level.price.unwrap_or(f64::NAN),
                qty: level.volume_lots.unwrap_or(f64::NAN),
            };
        }
        out
    };
    newlib::Input {
        time: bar.start_ms / 1000,
        open: v[0],
        high: v[1],
        low: v[2],
        close: v[3],
        volume: v[4],
        amount: v[5],
        avg_amount: v[6],
        count: v[7],
        buy_count: v[8],
        sell_count: v[9],
        buy_amount: v[10],
        sell_amount: v[11],
        buy_volume: v[12],
        sell_volume: v[13],
        large_order: v[14],
        medium_order: v[15],
        small_order: v[16],
        large_buy: v[17],
        large_sell: v[18],
        medium_buy: v[19],
        medium_sell: v[20],
        small_buy: v[21],
        small_sell: v[22],
        vwap: v[23],
        buy_vwap: v[24],
        sell_vwap: v[25],
        net_buy_large: v[29],
        net_buy_medium: v[30],
        net_buy_small: v[31],
        twap: bar.twap,
        mid: bar.mid,
        bids: levels(&bar.book.bids),
        asks: levels(&bar.book.asks),
    }
}

pub(super) fn hourly_entry(q: f64, long: f64, short: f64) -> f64 {
    if q > long {
        1.
    } else if q < short {
        -1.
    } else {
        0.
    }
}

pub(super) fn hourly_exit(current: i8, q: f64, long: f64, short: f64) -> bool {
    (current > 0 && q <= long) || (current < 0 && q >= short)
}

/// v2 factor exits exclude the boundary: long below `long`, short above `short`.
pub(super) fn hourly_exit_strict(current: i8, q: f64, long: f64, short: f64) -> bool {
    (current > 0 && q < long) || (current < 0 && q > short)
}

#[derive(Clone)]
pub struct Bar {
    pub start_ms: i64,
    pub end_ms: i64,
    pub trading_day: u32,
    pub minutes: usize,
    pub trade: [f64; FUTURES_TRADE_FIELD_COUNT],
    pub book: Book5,
    pub mid: f64,
    /// Mean of the minutes' TWAP (NaN when none has one), as the HFQ hour bars.
    pub twap: f64,
    additive_hfq: bool,
}
/// Aggregate native minutes. Hourly bars retain the existing CN segment
/// convention; shorter bars align to clock boundaries as in Prep.
pub struct Bars {
    rows: Vec<MinuteBar>,
    interval: Interval,
    started: bool,
    additive_hfq: bool,
}
impl Default for Bars {
    fn default() -> Self {
        Self::new(Interval::Hour)
    }
}
impl Bars {
    pub fn new(interval: Interval) -> Self {
        Self {
            rows: Vec::new(),
            interval,
            started: false,
            additive_hfq: false,
        }
    }
    pub fn last_minute_ms(&self) -> Option<i64> {
        self.rows.last().map(|r| r.open_time_ms)
    }
    pub fn push(&mut self, row: MinuteBar, multiple: f64) -> Result<Vec<Bar>> {
        self.push_with_basis(row, multiple, false)
    }
    pub fn push_hfq(&mut self, row: MinuteBar, multiple: f64) -> Result<Vec<Bar>> {
        self.push_with_basis(row, multiple, true)
    }
    fn push_with_basis(
        &mut self,
        row: MinuteBar,
        multiple: f64,
        additive_hfq: bool,
    ) -> Result<Vec<Bar>> {
        let mut out = Vec::new();
        let valid_price = |value: f64| value.is_finite() && (additive_hfq || value > 0.);
        ensure!(
            row.mid_price.is_some_and(valid_price)
                || (self.interval == Interval::Hour && valid_price(row.close)),
            "minute is missing a valid mid_price"
        );
        if !self.started && self.interval != Interval::Hour {
            if row.open_time_ms.rem_euclid(self.interval.millis()) != 0 {
                return Ok(out);
            }
            self.started = true;
        }
        if let Some(last) = self.rows.last() {
            ensure!(
                row.open_time_ms > last.open_time_ms,
                "minute timestamps must increase"
            );
            if row.open_time_ms - last.open_time_ms != 60_000
                || row.trading_day != last.trading_day
                || additive_hfq != self.additive_hfq
                || (self.interval != Interval::Hour
                    && row.open_time_ms.div_euclid(self.interval.millis())
                        != last.open_time_ms.div_euclid(self.interval.millis()))
            {
                out.push(self.finish(multiple)?.context("missing hourly tail")?);
            }
        }
        self.additive_hfq = additive_hfq;
        self.rows.push(row);
        if self.rows.len() == (self.interval.millis() / 60_000) as usize {
            out.push(self.finish(multiple)?.context("missing complete bar")?);
        }
        Ok(out)
    }
    pub fn finish(&mut self, multiple: f64) -> Result<Option<Bar>> {
        if self.rows.is_empty() {
            return Ok(None);
        }
        let rows = std::mem::take(&mut self.rows);
        let first = &rows[0];
        let last = rows.last().context("empty hour")?;
        ensure!(
            multiple.is_finite() && multiple > 0.,
            "verified multiplier required"
        );
        let mut v = [0.; FUTURES_TRADE_FIELD_COUNT];
        let traded: Vec<_> = rows.iter().filter(|r| r.volume_lots > 0.).collect();
        v[0] = traded.first().map_or(last.open, |r| r.open);
        v[1] = if traded.is_empty() {
            last.snapshot_high
        } else {
            f64::NEG_INFINITY
        };
        v[2] = if traded.is_empty() {
            last.snapshot_low
        } else {
            f64::INFINITY
        };
        v[3] = traded.last().map_or(last.close, |r| r.close);
        for r in &rows {
            ensure!(
                r.open_time_ms % 60_000 == 0
                    && r.volume_lots >= 0.
                    && (r.volume_lots == 0.
                        || [r.open, r.snapshot_high, r.snapshot_low, r.close]
                            .iter()
                            .all(|v| v.is_finite() && (self.additive_hfq || *v > 0.))),
                "invalid traded minute"
            );
            if r.volume_lots > 0. {
                v[1] = v[1].max(r.snapshot_high);
                v[2] = v[2].min(r.snapshot_low);
            }
            let s = r
                .size_buckets
                .as_ref()
                .context("gRPC minute has no required size buckets")?;
            let sums = [
                (4, r.volume_lots),
                (5, r.turnover_cny),
                (7, f64::from(r.snapshot_trades)),
                (8, r.buy_snapshot_trades),
                (9, r.sell_snapshot_trades),
                (10, r.buy_turnover_cny),
                (11, r.sell_turnover_cny),
                (12, r.buy_volume_lots),
                (13, r.sell_volume_lots),
                (14, s.large_turnover_cny),
                (15, s.medium_turnover_cny),
                (16, s.small_turnover_cny),
                (17, s.large_buy_cny),
                (18, s.large_sell_cny),
                (19, s.medium_buy_cny),
                (20, s.medium_sell_cny),
                (21, s.small_buy_cny),
                (22, s.small_sell_cny),
                (26, r.net_buy_turnover_cny),
                (27, r.net_buy_volume_lots),
                (29, s.net_buy_large_cny),
                (30, s.net_buy_medium_cny),
                (31, s.net_buy_small_cny),
            ];
            for (i, x) in sums {
                ensure!(x.is_finite(), "nonfinite baseline field");
                v[i] += x;
            }
            ensure!(
                (s.large_turnover_cny + s.medium_turnover_cny + s.small_turnover_cny
                    - r.turnover_cny)
                    .abs()
                    <= r.turnover_cny.abs() * 1e-8 + 1e-6,
                "size buckets do not cover turnover"
            );
        }
        v[6] = if v[7] > 0. { v[5] / v[7] } else { 0. };
        let quotes: [fn(&MinuteBar) -> (f64, f64); 3] = [
            |row| (row.vwap, row.volume_lots),
            |row| (row.buy_vwap.unwrap_or(f64::NAN), row.buy_volume_lots),
            |row| (row.sell_vwap.unwrap_or(f64::NAN), row.sell_volume_lots),
        ];
        for ((i, amount, volume), quote) in [(23, 5, 4), (24, 10, 12), (25, 11, 13)]
            .into_iter()
            .zip(quotes)
        {
            v[i] = if v[volume] > 0. {
                if self.additive_hfq {
                    rows.iter()
                        .map(quote)
                        .filter(|(_, lots)| *lots > 0.)
                        .map(|(price, lots)| price * lots)
                        .sum::<f64>()
                        / v[volume]
                } else {
                    v[amount] / v[volume] / multiple
                }
            } else {
                quote(last).0
            };
        }
        v[28] = if v[5] > 0. { v[26] / v[5] } else { f64::NAN };
        let book = last
            .book
            .clone()
            .context("gRPC minute has no native five-level book")?;
        ensure!(
            book.bids.len() == 5 && book.asks.len() == 5,
            "native book must have exactly five levels"
        );
        let mid = last
            .mid_price
            .filter(|v| v.is_finite() && (self.additive_hfq || *v > 0.))
            .or_else(|| {
                (self.interval == Interval::Hour
                    && last.close.is_finite()
                    && (self.additive_hfq || last.close > 0.))
                    .then_some(last.close)
            })
            .context("minute is missing a valid mid_price")?;
        let twaps: Vec<f64> = rows
            .iter()
            .filter_map(|row| row.twap)
            .filter(|v| v.is_finite())
            .collect();
        let twap = if twaps.is_empty() {
            f64::NAN
        } else {
            twaps.iter().sum::<f64>() / twaps.len() as f64
        };
        Ok(Some(Bar {
            start_ms: first.open_time_ms,
            end_ms: last.open_time_ms + 60_000,
            trading_day: last.trading_day,
            minutes: rows.len(),
            trade: v,
            book,
            mid,
            twap,
            additive_hfq: self.additive_hfq,
        }))
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub contract: String,
    pub last_decision_ms: i64,
    #[serde(default = "one_lot")]
    pub lots_per_rule: i32,
    pub flags: BTreeMap<String, i8>,
    pub retired_contracts: Vec<String>,
    #[serde(default)]
    pub position_algorithm: PositionAlgorithm,
    #[serde(default)]
    pub target_direction: Option<i8>,
    /// The ledger as it stood before the decision at `last_decision_ms`, so a
    /// recompute of that bar starts from the same position and is idempotent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<Box<Ledger>>,
}
fn one_lot() -> i32 {
    1
}
impl Default for Ledger {
    fn default() -> Self {
        Self {
            contract: String::new(),
            last_decision_ms: 0,
            lots_per_rule: 1,
            flags: BTreeMap::new(),
            retired_contracts: Vec::new(),
            position_algorithm: PositionAlgorithm::V0,
            target_direction: None,
            previous: None,
        }
    }
}
impl Ledger {
    fn target_lots(&self) -> i64 {
        self.target_direction.map(i64::from).unwrap_or_else(|| {
            // Keep the last published quantity from an older ledger until a live bar.
            self.flags
                .values()
                .map(|&flag| i64::from(flag))
                .sum::<i64>()
                * i64::from(self.lots_per_rule)
        })
    }
}

#[derive(Clone)]
struct ObservedRule {
    rule: Rule,
    field: Field,
    gates: Option<(f64, f64)>,
    ready: bool,
    /// New-library rules: the (long, short) NQ gates on the HFQ close,
    /// already evaluated; their score was signed before the z-score.
    close_gates: Option<(bool, bool)>,
}

/// Where a rule's raw factor comes from.
#[derive(Clone, Copy)]
enum Source {
    /// Index into the cn_features plan's values.
    Formula(usize),
    New(newlib::Factor),
}

#[derive(Clone, Serialize)]
pub struct RuleState {
    pub factor: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub raw: Option<f64>,
    pub value: Option<f64>,
    pub quantile: Option<f64>,
    pub ready: bool,
    pub flag: i8,
    pub target_lots: i32,
}

pub struct Engine {
    cfg: Config,
    signal: CtaPerpConfig,
    plan: Option<FuturesFactorPlan>,
    sources: Vec<Source>,
    formula: FuturesFusionState,
    transforms: Vec<Transform>,
    /// New-library rules rank their own z-scores (with a tie tolerance).
    ranks: Vec<newlib::Ranks>,
    /// New-library rules smooth their raw factor first (1 passes it through).
    smoothers: Vec<newlib::Smoother>,
    nq: Nq,
    /// New-library bar history and NQ on the HFQ close. Hourly gates use the
    /// previous bar's close: `close_nq_previous` is that bar's state.
    series: newlib::Series,
    close_nq: newlib::CloseNq,
    close_nq_previous: Option<newlib::NqState>,
    pub ledger: Ledger,
    pub last_decision_day: Option<u32>,
    pub latest: Vec<RuleState>,
    pub last_end_ms: i64,
    pub hours: usize,
    observations: VecDeque<(Bar, String, f64)>,
    /// Inputs of the newest fully ready bar that did not decide (warm-up or
    /// stale); `catch_up` decides it once if nothing newer has.
    undecided: Option<Undecided>,
    /// Inputs of the newest decidable bar, decided or not, for `recompute`.
    last_bar: Option<Undecided>,
}
/// Outcome of re-deciding the newest closed bar on demand.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Recompute {
    /// Not trading (disabled or off the roster): the target is zero.
    Disabled,
    /// No closed bar with ready factors yet.
    Warming,
    Recomputed,
}
#[derive(Clone)]
struct Undecided {
    points: Vec<ObservedRule>,
    nq: BTreeMap<String, Field>,
    end_ms: i64,
    contract: String,
}
impl Engine {
    pub fn new(cfg: &Config, ledger: Ledger) -> Result<Self> {
        ensure!(
            (1..=100).contains(&ledger.lots_per_rule)
                && ledger.flags.values().all(|v| matches!(v, -1..=1))
                && ledger.target_direction.is_none_or(|v| matches!(v, -1..=1))
                && (ledger.position_algorithm == PositionAlgorithm::V0
                    || ledger.target_direction.is_some()),
            "invalid persisted rule position"
        );
        let interval = cfg.interval_kind()?;
        let factor_names = cfg.factor_names();
        let sources = cfg
            .rules
            .iter()
            .map(|r| match r.new_factor() {
                Some(factor) => Ok(Source::New(factor)),
                None => factor_names
                    .binary_search(&r.formula_name())
                    .map(Source::Formula)
                    .map_err(|_| anyhow::anyhow!("formula missing from plan: {}", r.factor)),
            })
            .collect::<Result<_>>()?;
        let plan = if factor_names.is_empty() {
            ensure!(
                !cfg.enabled || !cfg.rules.is_empty(),
                "empty frequency must be disabled"
            );
            None
        } else {
            Some(FuturesFactorPlan::from_factor_names(factor_names)?)
        };
        Ok(Self {
            cfg: cfg.clone(),
            signal: CtaPerpConfig {
                bar_interval: match interval {
                    Interval::Minute => BarInterval::OneMinute,
                    Interval::FiveMinutes => BarInterval::FiveMinutes,
                    Interval::FifteenMinutes => BarInterval::FifteenMinutes,
                    Interval::Hour => BarInterval::OneHour,
                },
                position_algorithm: cfg.position_algorithm,
                linear_nq: true,
                entry: cfg.entry.clone(),
                execution: cfg.exits.clone(),
                enabled: cfg.trading(),
                max_pos_u: 1.,
                symbol_overrides: BTreeMap::new(),
                factor_rules: Vec::new(),
                strict_nq: false,
            },
            plan,
            sources,
            formula: FuturesFusionState::default(),
            transforms: cfg
                .rules
                .iter()
                .map(|rule| {
                    let params = if rule.new_factor().is_some() {
                        new_library_parameters(interval)?
                    } else {
                        parameters(interval, false)
                    };
                    Ok(Transform::new(&params, interval))
                })
                .collect::<Result<_>>()?,
            ranks: match new_library_windows(interval) {
                Ok(windows) => vec![newlib::Ranks::new(windows); cfg.rules.len()],
                Err(_) => vec![newlib::Ranks::default(); cfg.rules.len()],
            },
            smoothers: cfg
                .rules
                .iter()
                .map(|rule| newlib::Smoother::new(rule.smoothing()))
                .collect(),
            nq: Nq::new(&parameters(interval, true)),
            series: newlib::Series::default(),
            close_nq: newlib::CloseNq::default(),
            close_nq_previous: None,
            ledger,
            last_decision_day: None,
            latest: Vec::new(),
            last_end_ms: 0,
            hours: 0,
            observations: VecDeque::new(),
            undecided: None,
            last_bar: None,
        })
    }
    pub fn reconfigure(&self, cfg: &Config) -> Result<Self> {
        let mut next = Self::new(cfg, self.ledger.clone())?;
        for (hour, contract, multiple) in &self.observations {
            next.observe(hour, contract, *multiple, false)?;
        }
        ensure!(
            next.ready() || (!cfg.trading() && (cfg.rules.is_empty() || cfg.interval != "1h")),
            "changed factors are not ready on the factual hourly history"
        );
        ensure!(
            next.ledger == self.ledger,
            "configuration warm-up changed factual positions"
        );
        next.last_decision_day = self.last_decision_day;
        Ok(next)
    }
    pub fn ready(&self) -> bool {
        let scored = self.cfg.rules.len();
        scored > 0 && self.latest.len() == scored && self.latest.iter().all(|r| r.ready)
    }
    pub fn observe(
        &mut self,
        hour: &Bar,
        contract: &str,
        multiple: f64,
        live: bool,
    ) -> Result<bool> {
        if hour.end_ms <= self.last_end_ms {
            return Ok(false);
        }
        ensure!(
            hour.minutes > 0 && hour.minutes <= 60 && hour.end_ms > hour.start_ms,
            "invalid closed native hourly bounds"
        );
        let array = |levels: &[cn_market_proto::BookLevel], price: bool| -> Vec<f64> {
            levels
                .iter()
                .map(|l| if price { l.price } else { l.volume_lots }.unwrap_or(f64::NAN))
                .collect()
        };
        let depth_constructor = if hour.additive_hfq {
            FuturesDepth5::from_additive_hfq_slices
        } else {
            FuturesDepth5::from_slices
        };
        let depth = depth_constructor(
            &array(&hour.book.bids, true),
            &array(&hour.book.bids, false),
            &array(&hour.book.asks, true),
            &array(&hour.book.asks, false),
        )?;
        let input = FuturesFusionInput {
            ts_ms: hour.end_ms,
            symbol: self.cfg.symbol.clone(),
            trading_day: hour.trading_day,
            trade: FuturesTradeBar { values: hour.trade },
            depth: Some(depth),
            quality_flags: 0,
            volume_multiple: multiple,
            volume_multiple_verified: true,
        };
        if hour.additive_hfq {
            self.formula.push_additive_hfq_continuous(input)?;
        } else {
            self.formula.push_continuous(input)?;
        }
        let raw = match &self.plan {
            Some(plan) => self.formula.factor_values(plan)?,
            None => Vec::new(),
        };
        let nq = self.nq.observe(Some(hour.mid));
        self.series.push(new_library_input(hour));
        // An hourly bar's close-NQ gates use the previous bar's close.
        let close_state = self.close_nq.observe(hour.trade[3]);
        let gate_state = std::mem::replace(&mut self.close_nq_previous, close_state);
        self.last_end_ms = hour.end_ms;
        self.hours += 1;
        let mut points = Vec::new();
        let mut all_ready = true;
        for ((((rule, transform), &source), ranks), smoother) in self
            .cfg
            .rules
            .iter()
            .zip(&mut self.transforms)
            .zip(&self.sources)
            .zip(&mut self.ranks)
            .zip(&mut self.smoothers)
        {
            if let Source::New(factor) = source {
                // Smoothing, then direction: a short factor's value is
                // negated before its z-score and quantile (the clipped
                // z-score is odd, so this equals negating the z-score).
                let raw = self.series.value(factor);
                let smoothed = smoother.observe(raw);
                let mut f =
                    transform.observe_with_forward_fill(smoothed.map(|v| v * f64::from(rule.sign)));
                f.raw = raw;
                f.quantile = ranks.observe(f.value);
                f.ready = f.value.is_some() && f.quantile.is_some();
                let close_gates = Some(match rule.gates()? {
                    None => (true, true),
                    Some((long, short)) => gate_state
                        .as_ref()
                        .map_or((false, false), |state| state.gates(long, short)),
                });
                all_ready &= f.ready;
                points.push(ObservedRule {
                    rule: rule.clone(),
                    ready: f.ready,
                    field: f,
                    gates: None,
                    close_gates,
                });
                continue;
            }
            let Source::Formula(formula_index) = source else {
                unreachable!()
            };
            let raw = raw[formula_index];
            let f: Field = if self.cfg.interval == "1h" {
                transform.observe_with_forward_fill(raw)
            } else {
                transform.observe(raw, true)
            };
            let gates = if !self.cfg.entry.nq_change_enabled {
                None
            } else if self.cfg.position_algorithm == PositionAlgorithm::V1 {
                Some((
                    self.cfg.entry.nq_long_quantile,
                    self.cfg.entry.nq_short_quantile,
                ))
            } else {
                rule.gates()?
            };
            let ready = f.ready
                && (self.cfg.interval == "1h"
                    || gates.is_none_or(|_| nq.values().all(|v| v.ready)));
            all_ready &= ready;
            points.push(ObservedRule {
                rule: rule.clone(),
                field: f,
                gates,
                ready,
                close_gates: None,
            });
        }
        // v2 holds an invalid factor at its previous position instead of
        // skipping the bar; it decides once any factor score is valid.
        let decidable = if self.cfg.position_algorithm == PositionAlgorithm::V2 {
            points.iter().any(|p| p.field.ready)
        } else {
            all_ready
        };
        // Preheat never advances a position or decision clock.
        let publish =
            self.cfg.trading() && live && decidable && hour.end_ms > self.ledger.last_decision_ms;
        self.last_bar = decidable.then(|| Undecided {
            points: points.clone(),
            nq: nq.clone(),
            end_ms: hour.end_ms,
            contract: contract.into(),
        });
        if publish {
            self.commit(&points, &nq, hour.end_ms, contract)?;
            self.last_decision_day = Some(hour.trading_day);
            self.undecided = None;
        } else {
            self.undecided = (self.cfg.trading() && decidable).then(|| Undecided {
                points: points.clone(),
                nq: nq.clone(),
                end_ms: hour.end_ms,
                contract: contract.into(),
            });
        }
        self.latest = points
            .into_iter()
            .map(
                |ObservedRule {
                     rule, field, ready, ..
                 }| {
                    let flag = *self.ledger.flags.get(rule.key()).unwrap_or(&0);
                    RuleState {
                        factor: rule.factor,
                        id: rule.id,
                        raw: field.raw,
                        value: field.value,
                        quantile: field.quantile,
                        ready,
                        flag,
                        target_lots: i32::from(flag),
                    }
                },
            )
            .collect();
        self.observations
            .push_back((hour.clone(), contract.into(), multiple));
        if self.observations.len() > 16_384 {
            self.observations.pop_front();
        }
        Ok(publish)
    }
    /// Applies one decision to the factual ledger.
    fn commit(
        &mut self,
        points: &[ObservedRule],
        nq: &BTreeMap<String, Field>,
        end_ms: i64,
        contract: &str,
    ) -> Result<()> {
        let (direction, flags) = self.decide(points, nq, end_ms)?;
        let mut previous = self.ledger.clone();
        previous.previous = None;
        self.ledger.previous = Some(Box::new(previous));
        if self.ledger.contract != contract {
            if !self.ledger.contract.is_empty()
                && !self
                    .ledger
                    .retired_contracts
                    .contains(&self.ledger.contract)
            {
                self.ledger
                    .retired_contracts
                    .push(self.ledger.contract.clone());
            }
            self.ledger.contract = contract.into();
        }
        self.ledger.flags = flags;
        self.ledger.lots_per_rule = 1;
        self.ledger.position_algorithm = self.cfg.position_algorithm;
        self.ledger.target_direction = Some(direction);
        self.ledger.last_decision_ms = end_ms;
        Ok(())
    }
    /// Applies roster membership without rebuilding factor state.
    pub fn set_active(&mut self, active: bool) {
        self.cfg.set_active(active);
        self.signal.enabled = self.cfg.trading();
        if !self.cfg.trading() {
            self.undecided = None;
        }
    }
    pub fn trading(&self) -> bool {
        self.cfg.trading()
    }
    /// Per-factor positions of the configured rules (none when not trading),
    /// for the v3 product position.
    pub fn factor_positions(&self) -> Vec<i8> {
        if !self.cfg.trading() {
            return Vec::new();
        }
        self.cfg
            .rules
            .iter()
            .map(|rule| *self.ledger.flags.get(rule.key()).unwrap_or(&0))
            .collect()
    }
    /// The contract of this frequency's newest live decision.
    pub fn decided_contract(&self) -> Option<(i64, &str)> {
        (!self.ledger.contract.is_empty())
            .then_some((self.ledger.last_decision_ms, self.ledger.contract.as_str()))
    }
    /// Direction this frequency holds (its own combination), when trading.
    pub fn held_direction(&self) -> Option<(i8, &str)> {
        self.cfg.trading().then(|| {
            (
                self.ledger.target_lots().signum() as i8,
                self.ledger.contract.as_str(),
            )
        })
    }
    /// Whether the ledger holds anything a zero target would change.
    pub fn holds_position(&self) -> bool {
        self.ledger.target_lots() != 0 || self.ledger.flags.values().any(|&flag| flag != 0)
    }
    /// No signal means no position: a frequency that does not trade is held
    /// flat (contract identities kept, so each one publishes an explicit zero).
    /// Returns the replaced ledger when it held a position.
    pub fn flatten_if_idle(&mut self) -> Option<Ledger> {
        if self.cfg.trading() || !self.holds_position() {
            return None;
        }
        let before = self.ledger.clone();
        self.ledger.flags.clear();
        self.ledger.target_direction = Some(0);
        self.ledger.previous = None;
        self.refresh_latest_flags();
        Some(before)
    }
    /// Re-decides the newest closed bar with the current configuration, from
    /// the position held before that bar's decision, so repeating it is a no-op.
    pub fn recompute(&mut self, trading_day: u32) -> Result<Recompute> {
        if !self.cfg.trading() {
            return Ok(Recompute::Disabled);
        }
        let Some(bar) = self
            .last_bar
            .clone()
            .filter(|bar| bar.end_ms == self.last_end_ms)
        else {
            return Ok(Recompute::Warming);
        };
        let base = match &self.ledger.previous {
            Some(previous) if self.ledger.last_decision_ms == bar.end_ms => (**previous).clone(),
            _ => self.ledger.clone(),
        };
        // A recompute never rolls: contracts move only on live decisions. The
        // bar's own contract can lag (history loaded after an off-session
        // restart uses the previous day's dominant row).
        let contract = if self.ledger.contract.is_empty() {
            bar.contract.clone()
        } else {
            self.ledger.contract.clone()
        };
        let current = std::mem::replace(&mut self.ledger, base);
        if let Err(error) = self.commit(&bar.points, &bar.nq, bar.end_ms, &contract) {
            self.ledger = current;
            return Err(error);
        }
        self.last_decision_day = Some(trading_day);
        self.undecided = None;
        self.refresh_latest_flags();
        Ok(Recompute::Recomputed)
    }
    fn refresh_latest_flags(&mut self) {
        for state in &mut self.latest {
            let key = state.id.as_deref().unwrap_or(&state.factor);
            state.flag = *self.ledger.flags.get(key).unwrap_or(&0);
            state.target_lots = i32::from(state.flag);
        }
    }
    /// Decides the newest closed bar once when it never decided live, e.g. the
    /// session's final bar loaded during a warm-up after the close. A process
    /// running through that close would have published the same standing
    /// target, so both paths execute it at the next open. Only the newest bar
    /// qualifies, and only if no later bar has decided. `trading_day` is the
    /// active native day the target is published and executed in.
    pub fn catch_up(&mut self, trading_day: u32) -> Result<Option<i64>> {
        let Some(bar) = self.undecided.take() else {
            return Ok(None);
        };
        if !self.cfg.trading()
            || bar.end_ms != self.last_end_ms
            || bar.end_ms <= self.ledger.last_decision_ms
        {
            return Ok(None);
        }
        self.commit(&bar.points, &bar.nq, bar.end_ms, &bar.contract)?;
        self.last_decision_day = Some(trading_day);
        self.refresh_latest_flags();
        Ok(Some(bar.end_ms))
    }
    fn decide(
        &self,
        points: &[ObservedRule],
        nq: &BTreeMap<String, Field>,
        end_ms: i64,
    ) -> Result<(i8, BTreeMap<String, i8>)> {
        let inputs = points.iter().map(|point| ModelOutputScoreLookupResult {
            service_name: self.cfg.name.clone(),
            symbol_key: self.cfg.symbol.clone(),
            subscribed: true,
            score: point.field.value,
            score_quantile: point.field.quantile,
            score_ready: point.field.ready,
            score_long_threshold: None,
            score_short_threshold: None,
            filter_long_value: nq["long"].value,
            filter_short_value: nq["short"].value,
            filter_long_threshold: nq["long"].median,
            filter_short_threshold: nq["short"].median,
            filter_long_quantile: nq["long"].quantile,
            filter_short_quantile: nq["short"].quantile,
            filter_ready: nq.values().all(|v| v.ready),
            score_ts_ms: end_ms,
            note: String::new(),
        });
        if self.cfg.position_algorithm == PositionAlgorithm::V1 {
            let row = SymbolFactors {
                factors: points.iter().map(|p| p.rule.key().to_owned()).collect(),
                weights: points.iter().map(|p| f64::from(p.rule.sign)).collect(),
            };
            let inputs: Vec<_> = inputs.collect();
            let bar = mean_bar(&row, &inputs, &self.signal.entry)
                .context("cannot aggregate ready domestic factor scores")?;
            let current = self.ledger.target_lots().signum() as i8;
            let direction = next_position_flag(current, &bar, &self.signal);
            let flags = bar
                .votes
                .into_iter()
                .map(|vote| (vote.factor, vote.vote))
                .collect();
            return Ok((direction, flags));
        }

        let v2 = self.cfg.position_algorithm == PositionAlgorithm::V2;
        let mut flags = BTreeMap::new();
        let mut signal = self.signal.clone();
        for (point, input) in points.iter().zip(inputs) {
            let mut current = if self.ledger.position_algorithm.holds_factor_positions() {
                self.ledger
                    .flags
                    .get(point.rule.key())
                    .copied()
                    .unwrap_or(0)
            } else {
                // The old aggregate direction has no independent factor position.
                0
            };
            if v2 && !point.field.ready {
                // An invalid score keeps the previous bar's factor position;
                // a warming factor therefore counts as 0 in the mean.
                flags.insert(point.rule.key().to_owned(), current);
                continue;
            }
            if let Some(gates) = point.close_gates {
                // New library: the score was signed before ranking.
                let thresholds = newlib::Thresholds {
                    open_long: self.cfg.entry.factor_long_quantile,
                    open_short: self.cfg.entry.factor_short_quantile,
                    close_long: self.cfg.exits.factor_exit_quantile_long,
                    close_short: self.cfg.exits.factor_exit_quantile_short,
                };
                flags.insert(
                    point.rule.key().to_owned(),
                    thresholds.next(current, point.field.quantile, gates),
                );
                continue;
            }
            let raw_q = point.field.quantile.context("ready factor missing rank")?;
            let q = if point.rule.sign > 0 {
                raw_q
            } else {
                1. - raw_q
            };
            let entry = &mut signal.entry;
            entry.nq_change_enabled = point.gates.is_some();
            if let Some((long, short)) = point.gates {
                entry.nq_long_quantile = long;
                entry.nq_short_quantile = short;
            }
            let hourly = signal.bar_interval == BarInterval::OneHour;
            let value = if hourly {
                hourly_entry(q, entry.factor_long_quantile, entry.factor_short_quantile)
            } else if q - entry.factor_long_quantile > 4. * f64::EPSILON {
                1.
            } else if entry.factor_short_quantile - q > 4. * f64::EPSILON {
                -1.
            } else {
                0.
            };
            let bar = WeightedBar {
                model_ts_ms: end_ms,
                value,
                coefficient: 1.,
                quantile: q,
                decision_value: q,
                votes: Vec::new(),
                nq: input,
            };
            let exit = if v2 { hourly_exit_strict } else { hourly_exit };
            if hourly
                && exit(
                    current,
                    q,
                    signal.execution.factor_exit_quantile_long,
                    signal.execution.factor_exit_quantile_short,
                )
            {
                current = 0;
            }
            flags.insert(
                point.rule.key().to_owned(),
                next_position_flag(current, &bar, &signal),
            );
        }
        if v2 {
            ensure!(!flags.is_empty(), "v2 requires at least one factor rule");
            let mean =
                flags.values().map(|&flag| f64::from(flag)).sum::<f64>() / flags.len() as f64;
            let current = self.ledger.target_lots().signum() as i8;
            return Ok((self.cfg.combination.next_direction(current, mean), flags));
        }
        let direction = flags
            .values()
            .map(|&flag| i32::from(flag))
            .sum::<i32>()
            .signum() as i8;
        Ok((direction, flags))
    }

    pub fn publication_positions(
        &self,
    ) -> Result<BTreeMap<String, super::publication::StrategyPosition>> {
        let group = self.cfg.strategy_group()?;
        let native = |lots: i64| {
            let mut targets = super::publication::Targets::new();
            for contract in &self.ledger.retired_contracts {
                targets.insert(format!("{}:{contract}", self.cfg.exchange), 0);
            }
            if !self.ledger.contract.is_empty() {
                targets.insert(
                    format!("{}:{}", self.cfg.exchange, self.ledger.contract),
                    lots,
                );
            }
            super::publication::StrategyPosition {
                decision_ms: self.ledger.last_decision_ms,
                targets,
            }
        };
        if self.cfg.rules.is_empty()
            && self.ledger.flags.is_empty()
            && self.ledger.contract.is_empty()
        {
            return Ok(BTreeMap::new());
        }
        Ok(BTreeMap::from([(
            format!("{group}-{}", self.cfg.interval),
            native(self.published_lots()),
        )]))
    }
    /// A v1/v2 direction is held with `lots_per_rule`; v0 rule sums are unchanged.
    fn published_lots(&self) -> i64 {
        let lots = self.ledger.target_lots();
        if self.ledger.target_direction.is_some() {
            lots * i64::from(self.cfg.lots_per_rule)
        } else {
            lots
        }
    }
    pub fn factor_signals(&self) -> serde_json::Value {
        use serde_json::json;
        let market = (!self.ledger.contract.is_empty())
            .then(|| format!("{}:{}", self.cfg.exchange, self.ledger.contract));
        let rules: Vec<_> = self
            .cfg
            .rules
            .iter()
            .map(|rule| {
                let target = self.ledger.flags.get(rule.key()).copied();
                json!({"factor":rule.factor, "id":rule.id, "target_lots":target})
            })
            .collect();
        json!({"market":market, "decision_ms":self.ledger.last_decision_ms,"rules":rules})
    }

    pub fn targets(&self) -> serde_json::Value {
        let mut targets: Vec<_> = self
            .ledger
            .retired_contracts
            .iter()
            .filter(|c| *c != &self.ledger.contract)
            .map(|c| serde_json::json!({"exchange":self.cfg.exchange,"symbol":c,"target_lots":0}))
            .collect();
        if !self.ledger.contract.is_empty() {
            let lots = self.published_lots();
            targets.push(serde_json::json!({"exchange":self.cfg.exchange,"symbol":self.ledger.contract,"target_lots":lots}));
        }
        serde_json::json!({"strategy_name":self.cfg.name,"interval":self.cfg.interval,"position_unit":"lot","decision_ms":self.ledger.last_decision_ms,"targets":targets})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_lot_direction_uses_independent_votes_or_the_mean_with_strict_thresholds() {
        let mut cfg: Config = serde_json::from_str(include_str!(
            "../../tests/fixtures/cta_cn_futures_legacy.json"
        ))
        .unwrap();
        cfg.rules.truncate(2);
        cfg.entry.nq_change_enabled = false;
        let points = |quantiles: [f64; 2]| {
            cfg.rules
                .iter()
                .zip(quantiles)
                .map(|(rule, q)| {
                    let mut rule = rule.clone();
                    rule.sign = 1;
                    ObservedRule {
                        rule,
                        field: Field {
                            value: Some(q),
                            quantile: Some(q),
                            ready: true,
                            ..Field::default()
                        },
                        gates: None,
                        ready: true,
                        close_gates: None,
                    }
                })
                .collect::<Vec<_>>()
        };
        let nq = BTreeMap::from([
            ("long".into(), Field::default()),
            ("short".into(), Field::default()),
        ]);
        let mut v0 = Engine::new(&cfg, Ledger::default()).unwrap();
        for (q, expected) in [([0.99, 0.99], 1), ([0.01, 0.01], -1), ([0.99, 0.01], 0)] {
            assert_eq!(v0.decide(&points(q), &nq, 1).unwrap().0, expected);
        }

        let mut v1_cfg = cfg.clone();
        v1_cfg.position_algorithm = PositionAlgorithm::V1;
        v1_cfg.entry.factor_long_quantile = 0.5;
        v1_cfg.entry.factor_short_quantile = -0.5;
        v1_cfg.exits.factor_exit_quantile_long = -0.2;
        v1_cfg.exits.factor_exit_quantile_short = 0.2;
        v1_cfg.validate().unwrap();
        let mut v1 = Engine::new(&v1_cfg, Ledger::default()).unwrap();
        for (current, q, expected) in [
            (0, [0.99, 0.51], 0),
            (0, [0.99, 0.52], 1),
            (0, [0.01, 0.49], 0),
            (0, [0.01, 0.48], -1),
            (1, [0.4, 0.4], 1),
            (1, [0.39, 0.4], 0),
            (-1, [0.6, 0.6], -1),
            (-1, [0.61, 0.6], 0),
        ] {
            v1.ledger.target_direction = Some(current);
            assert_eq!(v1.decide(&points(q), &nq, 1).unwrap().0, expected);
        }
        v0.ledger.position_algorithm = PositionAlgorithm::V1;
        v0.ledger.target_direction = Some(1);
        v0.ledger.flags.insert(cfg.rules[0].key().into(), 1);
        assert_eq!(v0.decide(&points([0.5, 0.5]), &nq, 1).unwrap().0, 0);
    }

    /// v2: each factor ANDs its own NQ gate into a held +1/0/-1 position
    /// (strict hourly exits), then the equal-weight mean drives one held
    /// direction through the combination thresholds without NQ.
    #[test]
    fn v2_gates_each_factor_by_its_nq_before_the_held_mean_direction() {
        let mut cfg: Config = serde_json::from_str(include_str!(
            "../../tests/fixtures/cta_cn_futures_legacy.json"
        ))
        .unwrap();
        cfg.rules.truncate(3);
        cfg.position_algorithm = PositionAlgorithm::V2;
        cfg.validate().unwrap();
        let keys: Vec<String> = cfg.rules.iter().map(|r| r.key().to_owned()).collect();
        // `None` quantile = invalid score; `true` = gated by NQ 0.50/0.50.
        let points = |rows: [(Option<f64>, bool); 3]| {
            cfg.rules
                .iter()
                .zip(rows)
                .map(|(rule, (q, gated))| {
                    let mut rule = rule.clone();
                    rule.sign = 1;
                    ObservedRule {
                        rule,
                        field: Field {
                            value: q,
                            quantile: q,
                            ready: q.is_some(),
                            ..Field::default()
                        },
                        gates: gated.then_some((0.5, 0.5)),
                        ready: q.is_some(),
                        close_gates: None,
                    }
                })
                .collect::<Vec<_>>()
        };
        // Long NQ below its median (blocked); short NQ below its median (allowed).
        let side = |value: f64| Field {
            value: Some(value),
            median: Some(1.),
            quantile: Some(0.),
            ready: true,
            ..Field::default()
        };
        let nq = BTreeMap::from([("long".into(), side(0.)), ("short".into(), side(0.))]);
        let mut engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let mut run = |held: [i8; 3], direction: i8, rows| {
            engine.ledger.position_algorithm = PositionAlgorithm::V2;
            engine.ledger.target_direction = Some(direction);
            engine.ledger.flags = keys.iter().cloned().zip(held).collect();
            let (direction, flags) = engine.decide(&points(rows), &nq, 1).unwrap();
            (direction, keys.iter().map(|k| flags[k]).collect::<Vec<_>>())
        };
        let (hi, mid, lo) = (Some(0.95), Some(0.5), Some(0.05));
        // 2/3 long > 0.5 opens; 1/3 does not.
        assert_eq!(
            run([0; 3], 0, [(hi, false), (hi, false), (mid, false)]),
            (1, vec![1, 1, 0])
        );
        assert_eq!(
            run([0; 3], 0, [(hi, false), (mid, false), (mid, false)]),
            (0, vec![1, 0, 0])
        );
        // NQ blocks a long entry per factor before averaging; shorts pass.
        assert_eq!(
            run([0; 3], 0, [(hi, true), (hi, false), (hi, false)]),
            (1, vec![0, 1, 1])
        );
        assert_eq!(
            run([0; 3], 0, [(hi, true), (hi, true), (hi, false)]),
            (0, vec![0, 0, 1])
        );
        assert_eq!(
            run([0; 3], 0, [(lo, true), (lo, true), (mid, false)]),
            (-1, vec![-1, -1, 0])
        );
        // NQ never closes a held factor.
        assert_eq!(
            run([1, 1, 0], 1, [(mid, true), (mid, true), (mid, false)]),
            (1, vec![1, 1, 0])
        );
        // Strict factor exits: q == 0.30 holds, q < 0.30 closes.
        assert_eq!(run([1; 3], 1, [(Some(0.3), false); 3]), (1, vec![1, 1, 1]));
        assert_eq!(
            run([-1; 3], -1, [(Some(0.7), false); 3]),
            (-1, vec![-1, -1, -1])
        );
        // All factors flat: mean 0 is not below -0.2, so the long is held.
        assert_eq!(run([1; 3], 1, [(Some(0.29), false); 3]), (1, vec![0, 0, 0]));
        // One factor short (-1/3 < -0.2) closes the long without opening short.
        assert_eq!(
            run([1, 0, 0], 1, [(lo, false), (mid, false), (mid, false)]),
            (0, vec![-1, 0, 0])
        );
        // Factor and combination both reverse in the same bar.
        assert_eq!(run([1; 3], 1, [(lo, false); 3]), (-1, vec![-1, -1, -1]));
        // Invalid scores keep the previous factor position; a warming factor
        // stays 0 and still counts in the denominator.
        assert_eq!(
            run([1, 0, 0], 0, [(None, false), (hi, false), (None, false)]),
            (1, vec![1, 1, 0])
        );
        assert_eq!(
            run([0; 3], 0, [(None, false), (hi, false), (None, false)]),
            (0, vec![0, 1, 0])
        );
        // A v1 ledger's flags are votes, not positions: start factors flat.
        engine.ledger.position_algorithm = PositionAlgorithm::V1;
        engine.ledger.target_direction = Some(1);
        engine.ledger.flags = keys.iter().cloned().zip([1, 1, 1]).collect();
        let (direction, flags) = engine.decide(&points([(mid, false); 3]), &nq, 1).unwrap();
        assert_eq!((direction, flags.values().all(|&f| f == 0)), (1, true));

        let mut bad = cfg.clone();
        bad.combination.close_long = 0.6;
        assert!(bad.validate().is_err());
        let mut bad = cfg.clone();
        bad.entry.factor_short_quantile = -0.1;
        assert!(bad.validate().is_err());
    }
}
