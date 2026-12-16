//! New-library factors (`factor_library.cn_futures`) computed on HFQ bars of
//! their own frequency (hourly bars of the engine, daily bars of the day
//! files), with the shared operators and the close-based NQ of the research
//! formula document (2026-12-15).
//!
//! Every window counts bars of its own frequency and includes the current
//! bar. A window with any missing input yields no value. Variances and
//! correlations divide by the window length.
use std::collections::VecDeque;

/// Population moments below this are treated as zero.
const TINY: f64 = 1e-18;
/// Bars of input kept: the longest window (240) plus the bars before it that
/// autocorrelations and returns reach back to.
const KEPT_BARS: usize = 243;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Level {
    pub price: f64,
    pub qty: f64,
}

/// One HFQ bar. Missing values are NaN.
#[derive(Clone, Debug, PartialEq)]
pub struct Input {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub amount: f64,
    pub count: f64,
    pub buy_count: f64,
    pub sell_count: f64,
    pub buy_amount: f64,
    pub sell_amount: f64,
    pub large_order: f64,
    pub small_order: f64,
    pub large_buy: f64,
    pub large_sell: f64,
    pub medium_buy: f64,
    pub medium_sell: f64,
    pub small_buy: f64,
    pub small_sell: f64,
    pub net_buy_large: f64,
    pub avg_amount: f64,
    pub vwap: f64,
    pub twap: f64,
    pub mid: f64,
    /// Level 0 is the best bid / ask, level 4 the fifth.
    pub bids: [Level; 5],
    pub asks: [Level; 5],
}
impl Default for Input {
    fn default() -> Self {
        let nan = Level {
            price: f64::NAN,
            qty: f64::NAN,
        };
        Self {
            open: f64::NAN,
            high: f64::NAN,
            low: f64::NAN,
            close: f64::NAN,
            amount: f64::NAN,
            count: f64::NAN,
            buy_count: f64::NAN,
            sell_count: f64::NAN,
            buy_amount: f64::NAN,
            sell_amount: f64::NAN,
            large_order: f64::NAN,
            small_order: f64::NAN,
            large_buy: f64::NAN,
            large_sell: f64::NAN,
            medium_buy: f64::NAN,
            medium_sell: f64::NAN,
            small_buy: f64::NAN,
            small_sell: f64::NAN,
            net_buy_large: f64::NAN,
            avg_amount: f64::NAN,
            vwap: f64::NAN,
            twap: f64::NAN,
            mid: f64::NAN,
            bids: [nan; 5],
            asks: [nan; 5],
        }
    }
}

/// The per-bar quantity a factor rolls over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Atom {
    /// ln(C_t / C_{t-1}).
    CloseReturn,
    ShadowFlow,
    OpenClose,
    NotionalImbalance,
    FifthLevelSkew,
    TwapReturn,
    MidDeviation,
    LargeNetShare,
    SlopeDifference,
    AmountImbalance,
    TwapDeviation,
    LargeSmallShare,
    LargeBookImbalance,
    CountAmountImbalance,
    LogAverage,
    VwapReturn,
    LargeSmallImbalance,
    UpperShadow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    /// The atom of the current bar.
    Current,
    Mean(usize),
    Skew(usize),
    Acf(usize),
    Trend(usize),
    /// Correlation with the close log return.
    CorrReturn(usize),
    /// Correlation of the atom's sign with the close log return.
    SignCorr(usize),
    Turn(usize),
    Positive(usize),
    StdTerm(usize, usize),
    Tail(usize),
    Persist(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Factor {
    // Daily.
    SrCb388dfcc7,
    PxOcSigncorr15,
    Bk20NtlMean15,
    // Hourly.
    Lv4PskewSkew5,
    PxTwapretAcf60,
    PxMidTrend240,
    PxMidCorr60,
    FlLnetTurn5,
    Bk5SlopeAcf60,
    FlAmtSigncorr240,
    PxTwapAcf60,
    FlLsShareStdterm15_240,
    XLrgB5Pos90,
    FlCntAmtSigncorr15,
    FlLogavgAcf15,
    PxVwapretPersist15,
    FlLsTail240,
    PxUpperMean30,
}

impl Factor {
    pub const ALL: [Factor; 18] = [
        Self::SrCb388dfcc7,
        Self::PxOcSigncorr15,
        Self::Bk20NtlMean15,
        Self::Lv4PskewSkew5,
        Self::PxTwapretAcf60,
        Self::PxMidTrend240,
        Self::PxMidCorr60,
        Self::FlLnetTurn5,
        Self::Bk5SlopeAcf60,
        Self::FlAmtSigncorr240,
        Self::PxTwapAcf60,
        Self::FlLsShareStdterm15_240,
        Self::XLrgB5Pos90,
        Self::FlCntAmtSigncorr15,
        Self::FlLogavgAcf15,
        Self::PxVwapretPersist15,
        Self::FlLsTail240,
        Self::PxUpperMean30,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::SrCb388dfcc7 => "sr_cb388dfcc7",
            Self::PxOcSigncorr15 => "px_oc_signcorr15",
            Self::Bk20NtlMean15 => "bk20_ntl_mean15",
            Self::Lv4PskewSkew5 => "lv4_pskew_skew5",
            Self::PxTwapretAcf60 => "px_twapret_acf60",
            Self::PxMidTrend240 => "px_mid_trend240",
            Self::PxMidCorr60 => "px_mid_corr60",
            Self::FlLnetTurn5 => "fl_lnet_turn5",
            Self::Bk5SlopeAcf60 => "bk5_slope_acf60",
            Self::FlAmtSigncorr240 => "fl_amt_signcorr240",
            Self::PxTwapAcf60 => "px_twap_acf60",
            Self::FlLsShareStdterm15_240 => "fl_ls_share_stdterm_15_240",
            Self::XLrgB5Pos90 => "x_lrg_b5_pos90",
            Self::FlCntAmtSigncorr15 => "fl_cnt_amt_signcorr15",
            Self::FlLogavgAcf15 => "fl_logavg_acf15",
            Self::PxVwapretPersist15 => "px_vwapret_persist15",
            Self::FlLsTail240 => "fl_ls_tail240",
            Self::PxUpperMean30 => "px_upper_mean30",
        }
    }

    /// A new-library factor of the day frequency.
    pub fn daily(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|factor| factor.name() == name)
    }

    /// A new-library factor of an intraday frequency.
    pub fn intraday(name: &str) -> Option<Self> {
        Self::daily(name)
    }

    /// Bars of history the first value needs (window, plus the bar before
    /// it for lags and returns).
    pub fn bars(self) -> usize {
        let (kind, op) = self.formula();
        let lagged = usize::from(matches!(
            kind,
            Atom::TwapReturn | Atom::VwapReturn | Atom::CloseReturn
        ));
        match op {
            Op::Current => 1 + lagged,
            Op::Mean(w) | Op::Skew(w) | Op::Trend(w) | Op::Positive(w) | Op::Tail(w) => w + lagged,
            Op::Acf(w) | Op::Turn(w) | Op::Persist(w) => w + 1 + lagged,
            Op::CorrReturn(w) | Op::SignCorr(w) => w + 1,
            Op::StdTerm(_, long) => long + lagged,
        }
    }

    /// Calendar days of hourly history that fill the factor window and the
    /// full z-score (120) and quantile (48) windows, at the four hourly bars
    /// a day of a product without night session, with room for holidays.
    pub fn hourly_history_days(self) -> i64 {
        ((self.bars() + 120 + 48) as f64 / 4.0 * 1.6).ceil() as i64
    }

    fn formula(self) -> (Atom, Op) {
        use Atom::*;
        match self {
            Self::SrCb388dfcc7 => (ShadowFlow, Op::Current),
            Self::PxOcSigncorr15 => (OpenClose, Op::SignCorr(15)),
            Self::Bk20NtlMean15 => (NotionalImbalance, Op::Mean(15)),
            Self::Lv4PskewSkew5 => (FifthLevelSkew, Op::Skew(5)),
            Self::PxTwapretAcf60 => (TwapReturn, Op::Acf(60)),
            Self::PxMidTrend240 => (MidDeviation, Op::Trend(240)),
            Self::PxMidCorr60 => (MidDeviation, Op::CorrReturn(60)),
            Self::FlLnetTurn5 => (LargeNetShare, Op::Turn(5)),
            Self::Bk5SlopeAcf60 => (SlopeDifference, Op::Acf(60)),
            Self::FlAmtSigncorr240 => (AmountImbalance, Op::SignCorr(240)),
            Self::PxTwapAcf60 => (TwapDeviation, Op::Acf(60)),
            Self::FlLsShareStdterm15_240 => (LargeSmallShare, Op::StdTerm(15, 240)),
            Self::XLrgB5Pos90 => (LargeBookImbalance, Op::Positive(90)),
            Self::FlCntAmtSigncorr15 => (CountAmountImbalance, Op::SignCorr(15)),
            Self::FlLogavgAcf15 => (LogAverage, Op::Acf(15)),
            Self::PxVwapretPersist15 => (VwapReturn, Op::Persist(15)),
            Self::FlLsTail240 => (LargeSmallImbalance, Op::Tail(240)),
            Self::PxUpperMean30 => (UpperShadow, Op::Mean(30)),
        }
    }
}

/// `value > bound`, false for NaN.
fn exceeds(value: f64, bound: f64) -> bool {
    value > bound
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

/// (a - b) / (a + b); empty unless both and the sum are finite and the sum is not 0.
pub fn imbalance(a: f64, b: f64) -> Option<f64> {
    let sum = a + b;
    (a.is_finite() && b.is_finite() && sum.is_finite() && sum != 0.0)
        .then(|| (a - b) / sum)
        .and_then(finite)
}

fn log_ratio(numerator: f64, denominator: f64) -> Option<f64> {
    (numerator.is_finite() && denominator.is_finite() && numerator > 0.0 && denominator > 0.0)
        .then(|| (numerator / denominator).ln())
        .and_then(finite)
}

fn share(part: f64, amount: f64) -> Option<f64> {
    (part.is_finite() && amount.is_finite() && amount != 0.0)
        .then(|| part / amount)
        .and_then(finite)
}

fn deviation(price: f64, reference: f64) -> Option<f64> {
    (price.is_finite() && reference.is_finite() && price > 0.0 && reference > 0.0)
        .then(|| price / reference - 1.0)
        .and_then(finite)
}

/// (upper, lower) shadow ratios; empty when high equals low or a price is not finite.
fn shadows(bar: &Input) -> Option<(f64, f64)> {
    let (open, high, low, close) = (bar.open, bar.high, bar.low, bar.close);
    if ![open, high, low, close].iter().all(|v| v.is_finite()) || high == low {
        return None;
    }
    let range = high - low;
    let upper = finite((high - open.max(close)) / range)?;
    let lower = finite((open.min(close) - low) / range)?;
    Some((upper, lower))
}

/// All five levels on both sides: price finite and positive, quantity finite
/// and non-negative, best ask not below best bid.
fn book_qualified(bar: &Input) -> bool {
    bar.bids.iter().chain(&bar.asks).all(|level| {
        level.price.is_finite() && level.price > 0.0 && level.qty.is_finite() && level.qty >= 0.0
    }) && bar.asks[0].price >= bar.bids[0].price
}

/// Slope of ln(quantity) on the level number over the levels with quantity.
fn depth_slope(levels: &[Level; 5]) -> Option<f64> {
    let points: Vec<(f64, f64)> = levels
        .iter()
        .enumerate()
        .filter(|(_, level)| level.qty.is_finite() && level.qty > 0.0)
        .map(|(x, level)| (x as f64, level.qty.ln()))
        .collect();
    if points.len() < 2 {
        return None;
    }
    let n = points.len() as f64;
    let (sx, sy, sxy, sxx) = points.iter().fold((0.0, 0.0, 0.0, 0.0), |acc, (x, y)| {
        (acc.0 + x, acc.1 + y, acc.2 + x * y, acc.3 + x * x)
    });
    let denominator = n * sxx - sx * sx;
    (denominator != 0.0)
        .then(|| (n * sxy - sx * sy) / denominator)
        .and_then(finite)
}

fn atom(atom: Atom, bars: &VecDeque<Input>, i: usize) -> Option<f64> {
    let bar = &bars[i];
    let previous = || i.checked_sub(1).map(|j| &bars[j]);
    match atom {
        Atom::CloseReturn => log_ratio(bar.close, previous()?.close),
        Atom::ShadowFlow => {
            let (upper, lower) = shadows(bar)?;
            let flow = imbalance(bar.medium_buy, bar.medium_sell)?
                - imbalance(bar.small_buy, bar.small_sell)?;
            finite(-((upper - lower) * flow).powi(2))
        }
        Atom::OpenClose => log_ratio(bar.close, bar.open),
        Atom::NotionalImbalance => {
            if !book_qualified(bar) {
                return None;
            }
            let notional =
                |levels: &[Level; 5]| levels.iter().map(|l| l.price * l.qty).sum::<f64>();
            let (bid, ask) = (notional(&bar.bids), notional(&bar.asks));
            if !exceeds(bid + ask, 0.0) {
                return None;
            }
            imbalance(bid, ask)
        }
        Atom::FifthLevelSkew => {
            let (bid0, ask0) = (bar.bids[0].price, bar.asks[0].price);
            let (bid4, ask4) = (bar.bids[4].price, bar.asks[4].price);
            if ![bid0, ask0, bid4, ask4].iter().all(|p| p.is_finite())
                || bid4 <= 0.0
                || ask4 <= 0.0
                || ask0 < bid0
            {
                return None;
            }
            let mid = (bid0 + ask0) / 2.0;
            if !exceeds(mid, 0.0) {
                return None;
            }
            finite((ask4 - mid) / mid - (mid - bid4) / mid)
        }
        Atom::TwapReturn => log_ratio(bar.twap, previous()?.twap),
        Atom::MidDeviation => deviation(bar.close, bar.mid),
        Atom::LargeNetShare => share(bar.net_buy_large, bar.amount),
        Atom::SlopeDifference => {
            if !book_qualified(bar) {
                return None;
            }
            finite(depth_slope(&bar.bids)? - depth_slope(&bar.asks)?)
        }
        Atom::AmountImbalance => imbalance(bar.buy_amount, bar.sell_amount),
        Atom::TwapDeviation => deviation(bar.close, bar.twap),
        Atom::LargeSmallShare => {
            finite(share(bar.large_order, bar.amount)? - share(bar.small_order, bar.amount)?)
        }
        Atom::LargeBookImbalance => {
            let large = imbalance(bar.large_buy, bar.large_sell)?;
            if !book_qualified(bar) {
                return None;
            }
            let quantity = |levels: &[Level; 5]| levels.iter().map(|l| l.qty).sum::<f64>();
            finite(large - imbalance(quantity(&bar.bids), quantity(&bar.asks))?)
        }
        Atom::CountAmountImbalance => finite(
            imbalance(bar.buy_count, bar.sell_count)? - imbalance(bar.buy_amount, bar.sell_amount)?,
        ),
        Atom::LogAverage => {
            let average = bar.avg_amount;
            (average.is_finite() && average > 0.0)
                .then(|| average.ln_1p())
                .and_then(finite)
        }
        Atom::VwapReturn => log_ratio(bar.vwap, previous()?.vwap),
        Atom::LargeSmallImbalance => finite(
            imbalance(bar.large_buy, bar.large_sell)? - imbalance(bar.small_buy, bar.small_sell)?,
        ),
        Atom::UpperShadow => shadows(bar).map(|(upper, _)| upper),
    }
}

/// The atom over the `length` bars ending `lag` bars before the newest one,
/// oldest first; `None` when the history is shorter or any value is missing.
fn window(kind: Atom, bars: &VecDeque<Input>, length: usize, lag: usize) -> Option<Vec<f64>> {
    let end = bars.len().checked_sub(lag)?;
    let start = end.checked_sub(length)?;
    (start..end).map(|i| atom(kind, bars, i)).collect()
}

fn sign(value: f64) -> f64 {
    if value > 0.0 {
        1.0
    } else if value < 0.0 {
        -1.0
    } else {
        0.0
    }
}

pub fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// Population variance through raw moments, floored at 0.
fn variance(values: &[f64]) -> f64 {
    let m = mean(values);
    (values.iter().map(|v| v * v).sum::<f64>() / values.len() as f64 - m * m).max(0.0)
}

pub fn correlation(x: &[f64], z: &[f64]) -> Option<f64> {
    let n = x.len() as f64;
    let (mx, mz) = (mean(x), mean(z));
    let vx = x.iter().map(|v| v * v).sum::<f64>() / n - mx * mx;
    let vz = z.iter().map(|v| v * v).sum::<f64>() / n - mz * mz;
    if !(exceeds(vx, TINY) && exceeds(vz, TINY)) {
        return None;
    }
    let cov = x.iter().zip(z).map(|(a, b)| a * b).sum::<f64>() / n - mx * mz;
    finite(cov / (vx * vz).sqrt())
}

pub fn skew(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    let m1 = mean(values);
    let s2 = values.iter().map(|v| v * v).sum::<f64>() / n;
    let s3 = values.iter().map(|v| v * v * v).sum::<f64>() / n;
    let m2 = s2 - m1 * m1;
    if !exceeds(m2, TINY) {
        return None;
    }
    let m3 = s3 - 3.0 * m1 * s2 + 2.0 * m1.powi(3);
    finite(m3 / m2.powf(1.5))
}

pub fn trend(values: &[f64]) -> Option<f64> {
    let w = values.len() as f64;
    let centre = (w - 1.0) / 2.0;
    let numerator = values
        .iter()
        .enumerate()
        .map(|(k, y)| (k as f64 - centre) * y)
        .sum::<f64>();
    finite(numerator / (w * (w * w - 1.0) / 12.0))
}

pub fn tail(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    let m = mean(values);
    let m2 = values.iter().map(|v| v * v).sum::<f64>() / n - m * m;
    if !exceeds(m2, TINY) {
        return None;
    }
    let std = m2.sqrt();
    let total = values.iter().map(|v| v * v).sum::<f64>();
    if total == 0.0 {
        return Some(0.0);
    }
    let extreme = values
        .iter()
        .filter(|v| (**v - m).abs() > 2.0 * std)
        .map(|v| v * v)
        .sum::<f64>();
    finite(extreme / total)
}

fn evaluate(factor: Factor, bars: &VecDeque<Input>) -> Option<f64> {
    let (kind, op) = factor.formula();
    match op {
        Op::Current => atom(kind, bars, bars.len().checked_sub(1)?),
        Op::Mean(w) => finite(mean(&window(kind, bars, w, 0)?)),
        Op::Skew(w) => skew(&window(kind, bars, w, 0)?),
        Op::Acf(w) => {
            // y_t and y_{t-1} both finite on every bar: W + 1 consecutive values.
            let values = window(kind, bars, w + 1, 0)?;
            correlation(&values[1..], &values[..w])
        }
        Op::Trend(w) => trend(&window(kind, bars, w, 0)?),
        Op::CorrReturn(w) => correlation(
            &window(kind, bars, w, 0)?,
            &window(Atom::CloseReturn, bars, w, 0)?,
        ),
        Op::SignCorr(w) => {
            let signs: Vec<f64> = window(kind, bars, w, 0)?.into_iter().map(sign).collect();
            correlation(&signs, &window(Atom::CloseReturn, bars, w, 0)?)
        }
        Op::Turn(w) => {
            let values = window(kind, bars, w + 1, 0)?;
            let flips = values
                .windows(2)
                .filter(|pair| sign(pair[1]) != sign(pair[0]))
                .count();
            Some(flips as f64 / w as f64)
        }
        Op::Positive(w) => {
            let values = window(kind, bars, w, 0)?;
            Some(values.iter().filter(|v| **v > 0.0).count() as f64 / w as f64)
        }
        Op::StdTerm(short, long) => {
            let values = window(kind, bars, long, 0)?;
            let long_std = variance(&values).sqrt();
            if !exceeds(long_std, TINY) {
                return None;
            }
            finite(variance(&values[long - short..]).sqrt() / long_std)
        }
        Op::Tail(w) => tail(&window(kind, bars, w, 0)?),
        Op::Persist(w) => {
            let values = window(kind, bars, w, 0)?;
            // The leftmost pair reaches the bar before the window, which may be missing.
            let before = bars
                .len()
                .checked_sub(w + 1)
                .and_then(|i| atom(kind, bars, i));
            let (mut same, mut pairs) = (0usize, 0usize);
            for (k, value) in values.iter().enumerate() {
                let earlier = if k == 0 { before } else { Some(values[k - 1]) };
                let Some(earlier) = earlier else { continue };
                let (a, b) = (sign(*value), sign(earlier));
                if a != 0.0 && b != 0.0 {
                    pairs += 1;
                    same += usize::from(a == b);
                }
            }
            if (pairs as f64) < 3f64.max(w as f64 / 5.0) {
                return None;
            }
            Some(same as f64 / pairs as f64)
        }
    }
}

/// The bar history of one product at one frequency.
#[derive(Clone, Default)]
pub struct Series {
    bars: VecDeque<Input>,
}
impl Series {
    pub fn push(&mut self, bar: Input) {
        if self.bars.len() == KEPT_BARS {
            self.bars.pop_front();
        }
        self.bars.push_back(bar);
    }
    /// The factor's raw value on the newest bar.
    pub fn value(&self, factor: Factor) -> Option<f64> {
        evaluate(factor, &self.bars)
    }
}

const RANK_WINDOW: usize = 48;
const RANK_MIN: usize = 24;
/// z-scores this close count as equal. Mathematically equal z-scores (a
/// discrete factor whose window repeats) differ in the last bits depending on
/// summation order; without a tolerance their tie would be decided by rounding.
const TIE: f64 = 1e-9;

/// Inclusive rolling quantile of the z-score: the share of the last 48 finite
/// values at or below the current one; empty below 24 values or without a
/// current value.
#[derive(Clone, Default)]
pub struct Ranks {
    window: VecDeque<Option<f64>>,
}
impl Ranks {
    pub fn observe(&mut self, z: Option<f64>) -> Option<f64> {
        let z = z.filter(|v| v.is_finite());
        if self.window.len() == RANK_WINDOW {
            self.window.pop_front();
        }
        self.window.push_back(z);
        let current = z?;
        let values: Vec<f64> = self.window.iter().flatten().copied().collect();
        if values.len() < RANK_MIN {
            return None;
        }
        let below = values.iter().filter(|v| **v <= current + TIE).count();
        Some(below as f64 / values.len() as f64)
    }
}

const NQ_WINDOW: usize = 120;
const NQ_MIN: usize = 60;

/// Linear-interpolation quantile of sorted values (numpy's default).
fn quantile_linear(sorted: &[f64], q: f64) -> Option<f64> {
    let last = sorted.len().checked_sub(1)?;
    let h = last as f64 * q.clamp(0.0, 1.0);
    let (lo, hi) = (h.floor() as usize, h.ceil() as usize);
    Some(sorted[lo] + (h - lo as f64) * (sorted[hi] - sorted[lo]))
}

/// One bar's NQ inputs: the change from the window low and high and the
/// distributions of both over the last 120 valid samples.
#[derive(Clone, Debug, PartialEq)]
pub struct NqState {
    pub up: f64,
    pub down: f64,
    ups: Vec<f64>,
    downs: Vec<f64>,
}
impl NqState {
    /// Long gate: the rise from the low is at least its `long` quantile;
    /// short gate: the fall from the high is at most its `short` quantile.
    pub fn gates(&self, long: f64, short: f64) -> (bool, bool) {
        let ready = self.ups.len() >= NQ_MIN && self.downs.len() >= NQ_MIN;
        let long_open = ready && quantile_linear(&self.ups, long).is_some_and(|q| self.up >= q);
        let short_open =
            ready && quantile_linear(&self.downs, short).is_some_and(|q| self.down <= q);
        (long_open, short_open)
    }
}

/// NQ on the HFQ close: the window holds the last 120 valid closes (an
/// invalid price takes no slot); fewer than 60 close both gates.
#[derive(Clone, Default)]
pub struct CloseNq {
    closes: VecDeque<f64>,
    ups: VecDeque<f64>,
    downs: VecDeque<f64>,
}
impl CloseNq {
    /// Observes one bar's close; `None` (both gates closed) when it is invalid
    /// or the window is still short.
    pub fn observe(&mut self, close: f64) -> Option<NqState> {
        if !(close.is_finite() && close > 0.0) {
            return None;
        }
        if self.closes.len() == NQ_WINDOW {
            self.closes.pop_front();
        }
        self.closes.push_back(close);
        if self.closes.len() < NQ_MIN {
            return None;
        }
        let low = self.closes.iter().copied().fold(f64::INFINITY, f64::min);
        let high = self
            .closes
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let up = finite((close - low) / low)?;
        let down = finite((close - high) / high)?;
        for (window, value) in [(&mut self.ups, up), (&mut self.downs, down)] {
            if window.len() == NQ_WINDOW {
                window.pop_front();
            }
            window.push_back(value);
        }
        let sorted = |values: &VecDeque<f64>| {
            let mut values: Vec<f64> = values.iter().copied().collect();
            values.sort_by(f64::total_cmp);
            values
        };
        Some(NqState {
            up,
            down,
            ups: sorted(&self.ups),
            downs: sorted(&self.downs),
        })
    }
}

/// Hysteresis of one pre-signed factor: close below `close_long` / above
/// `close_short` first, then open above `open_long` / below `open_short`
/// through an open gate. A missing quantile keeps the position.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Thresholds {
    pub open_long: f64,
    pub open_short: f64,
    pub close_long: f64,
    pub close_short: f64,
}
impl Thresholds {
    pub const RESEARCH: Self = Self {
        open_long: 0.9,
        open_short: 0.1,
        close_long: 0.3,
        close_short: 0.7,
    };
    pub fn next(&self, current: i8, quantile: Option<f64>, gates: (bool, bool)) -> i8 {
        let Some(q) = quantile else {
            return current;
        };
        let mut position = current.signum();
        if (position > 0 && q < self.close_long) || (position < 0 && q > self.close_short) {
            position = 0;
        }
        if position == 0 {
            if q > self.open_long && gates.0 {
                position = 1;
            } else if q < self.open_short && gates.1 {
                position = -1;
            }
        }
        position
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bars(values: impl IntoIterator<Item = Input>) -> VecDeque<Input> {
        values.into_iter().collect()
    }
    fn close_bar(close: f64) -> Input {
        Input {
            close,
            ..Input::default()
        }
    }

    #[test]
    fn names_round_trip_and_trades_018_is_daily_only() {
        for factor in Factor::ALL {
            assert_eq!(Factor::daily(factor.name()), Some(factor));
        }
        assert_eq!(Factor::daily("factor_trades_018"), None);
        assert_eq!(
            Factor::intraday("px_mid_trend240"),
            Some(Factor::PxMidTrend240)
        );
        assert_eq!(Factor::daily("baseline_037"), None);
    }

    #[test]
    fn history_covers_the_longest_window() {
        assert_eq!(Factor::PxMidTrend240.bars(), 240);
        assert_eq!(Factor::FlAmtSigncorr240.bars(), 241);
        assert_eq!(Factor::PxTwapretAcf60.bars(), 62);
        assert_eq!(Factor::PxVwapretPersist15.bars(), 17);
        assert_eq!(Factor::FlAmtSigncorr240.hourly_history_days(), 164);
        assert!(Factor::Lv4PskewSkew5.hourly_history_days() <= 120);
        let longest = Factor::ALL.iter().map(|f| f.hourly_history_days()).max();
        assert!(longest <= Some(240));
    }

    #[test]
    fn moments_follow_the_population_formulas() {
        let y = [1.0, 2.0, 4.0, 8.0, 16.0];
        let n = 5.0;
        let m = y.iter().sum::<f64>() / n;
        let m2 = y.iter().map(|v| (v - m).powi(2)).sum::<f64>() / n;
        let m3 = y.iter().map(|v| (v - m).powi(3)).sum::<f64>() / n;
        assert!((skew(&y).unwrap() - m3 / m2.powf(1.5)).abs() < 1e-12);
        assert_eq!(skew(&[3.0; 5]), None);
        // Slope of y on k.
        assert!((trend(&[1.0, 3.0, 5.0, 7.0]).unwrap() - 2.0).abs() < 1e-12);
        let x = [1.0, 2.0, 3.0, 4.0];
        assert!((correlation(&x, &[2.0, 4.0, 6.0, 8.0]).unwrap() - 1.0).abs() < 1e-12);
        assert!((correlation(&x, &[8.0, 6.0, 4.0, 2.0]).unwrap() + 1.0).abs() < 1e-12);
        assert_eq!(correlation(&x, &[1.0; 4]), None);
    }

    #[test]
    fn tail_counts_squares_beyond_two_population_deviations() {
        let mut y = vec![0.0; 19];
        y.push(10.0);
        // mean 0.5, std ~2.18: only 10 is beyond 2 std.
        assert!((tail(&y).unwrap() - 1.0).abs() < 1e-12);
        let flat = [1.0, -1.0, 1.0, -1.0];
        assert_eq!(tail(&flat), Some(0.0));
        assert_eq!(tail(&[2.0; 4]), None);
    }

    #[test]
    fn signcorr_and_returns_need_every_bar() {
        // px_oc_signcorr15: sign(ln C/O) against ln(C_t/C_{t-1}).
        let mut series = Series::default();
        let mut expected_x = Vec::new();
        let mut expected_r = Vec::new();
        let mut previous_close = 100.0;
        series.push(Input {
            open: 100.0,
            close: previous_close,
            ..Input::default()
        });
        for i in 0..15 {
            let open = 100.0 + i as f64;
            let close = open
                + if i % 3 == 0 {
                    -1.5
                } else {
                    0.7 + i as f64 * 0.1
                };
            series.push(Input {
                open,
                close,
                ..Input::default()
            });
            expected_x.push(sign((close / open).ln()));
            expected_r.push((close / previous_close).ln());
            previous_close = close;
        }
        let value = series.value(Factor::PxOcSigncorr15).unwrap();
        assert!((value - correlation(&expected_x, &expected_r).unwrap()).abs() < 1e-12);
        // Without the bar before the window, the first return is missing.
        let mut short = Series::default();
        for bar in series.bars.iter().skip(1) {
            short.push(bar.clone());
        }
        assert_eq!(short.value(Factor::PxOcSigncorr15), None);
    }

    #[test]
    fn acf_turn_and_persist_reach_one_bar_before_the_window() {
        let vwaps = [
            100.0, 101.0, 102.0, 101.0, 103.0, 104.0, 104.0, 103.0, 105.0, 106.0, 105.0, 107.0,
            108.0, 109.0, 108.0, 110.0, 111.0,
        ];
        let series = bars(vwaps.iter().map(|v| Input {
            vwap: *v,
            ..Input::default()
        }));
        let returns: Vec<f64> = vwaps.windows(2).map(|w| (w[1] / w[0]).ln()).collect();
        // 16 returns: persist15 uses the last 15 plus the one before.
        let pairs: Vec<(f64, f64)> = returns
            .windows(2)
            .map(|w| (sign(w[0]), sign(w[1])))
            .filter(|(a, b)| *a != 0.0 && *b != 0.0)
            .collect();
        let same = pairs.iter().filter(|(a, b)| a == b).count();
        let value = evaluate(Factor::PxVwapretPersist15, &series).unwrap();
        assert!((value - same as f64 / pairs.len() as f64).abs() < 1e-12);

        // fl_lnet_turn5 needs six finite values; flips over five, divided by 5.
        let shares = [0.1, -0.2, -0.1, 0.0, 0.3, 0.2];
        let series = bars(shares.iter().map(|s| Input {
            net_buy_large: *s,
            amount: 1.0,
            ..Input::default()
        }));
        // sign changes: + -> - , - -> - , - -> 0, 0 -> +, + -> +  = 3
        assert_eq!(evaluate(Factor::FlLnetTurn5, &series), Some(0.6));
        let short = bars(series.iter().skip(1).cloned());
        assert_eq!(evaluate(Factor::FlLnetTurn5, &short), None);
    }

    #[test]
    fn book_atoms_follow_the_document() {
        let mut bar = Input::default();
        for i in 0..5 {
            bar.bids[i] = Level {
                price: 100.0 - i as f64,
                qty: 10.0 * (i + 1) as f64,
            };
            bar.asks[i] = Level {
                price: 101.0 + i as f64,
                qty: 5.0 * (i + 1) as f64,
            };
        }
        let series = bars([bar.clone()]);
        let notional = |levels: &[Level; 5]| levels.iter().map(|l| l.price * l.qty).sum::<f64>();
        let expected = imbalance(notional(&bar.bids), notional(&bar.asks)).unwrap();
        assert!((atom(Atom::NotionalImbalance, &series, 0).unwrap() - expected).abs() < 1e-12);
        let mid = 100.5;
        let skew = (105.0 - mid) / mid - (mid - 96.0) / mid;
        assert!((atom(Atom::FifthLevelSkew, &series, 0).unwrap() - skew).abs() < 1e-12);
        // ln(10 k) and ln(5 k) have the same slope on the level: difference 0.
        assert!(atom(Atom::SlopeDifference, &series, 0).unwrap().abs() < 1e-12);
        let mut crossed = bar.clone();
        crossed.asks[0].price = 99.0;
        assert_eq!(atom(Atom::NotionalImbalance, &bars([crossed]), 0), None);
        let mut missing = bar;
        missing.bids[3].qty = f64::NAN;
        assert_eq!(atom(Atom::SlopeDifference, &bars([missing]), 0), None);
    }

    #[test]
    fn shadow_flow_is_the_negative_square() {
        let bar = Input {
            open: 10.0,
            high: 14.0,
            low: 8.0,
            close: 12.0,
            medium_buy: 3.0,
            medium_sell: 1.0,
            small_buy: 1.0,
            small_sell: 3.0,
            ..Input::default()
        };
        let upper: f64 = (14.0 - 12.0) / 6.0;
        let lower: f64 = (10.0 - 8.0) / 6.0;
        let flow: f64 = 0.5 - (-0.5);
        let value = atom(Atom::ShadowFlow, &bars([bar.clone()]), 0).unwrap();
        assert!((value + ((upper - lower) * flow).powi(2)).abs() < 1e-12);
        let flat = Input {
            high: 10.0,
            low: 10.0,
            ..bar
        };
        assert_eq!(atom(Atom::ShadowFlow, &bars([flat]), 0), None);
        assert_eq!(
            atom(
                Atom::LargeSmallShare,
                &bars([Input {
                    large_order: 1.0,
                    small_order: 1.0,
                    amount: 0.0,
                    ..Input::default()
                }]),
                0
            ),
            None
        );
    }

    #[test]
    fn close_nq_uses_valid_closes_and_linear_quantiles() {
        let mut nq = CloseNq::default();
        for i in 0..59 {
            assert_eq!(nq.observe(100.0 + i as f64), None);
            // Invalid prices take no slot.
            assert_eq!(nq.observe(f64::NAN), None);
        }
        let state = nq.observe(200.0).unwrap();
        // One sample in each distribution: short of 60.
        assert_eq!(state.gates(0.5, 0.5), (false, false));
        let mut state = None;
        for i in 0..60 {
            state = nq.observe(150.0 + (i % 7) as f64);
        }
        let state = state.unwrap();
        let mut ups = state.ups.clone();
        ups.sort_by(f64::total_cmp);
        let q = quantile_linear(&ups, 0.2).unwrap();
        assert_eq!(state.gates(0.2, 0.8).0, state.up >= q);
        assert_eq!(quantile_linear(&[1.0, 2.0, 3.0, 4.0], 0.5), Some(2.5));
        assert_eq!(quantile_linear(&[1.0, 2.0, 3.0, 4.0], 0.2), Some(1.6));
    }

    #[test]
    fn ranks_are_inclusive_with_a_tie_tolerance() {
        let mut ranks = Ranks::default();
        for i in 0..23 {
            assert_eq!(ranks.observe(Some(i as f64)), None);
        }
        // 24 values: 0..=22 and 22 + 1e-12 (equal within the tolerance).
        assert_eq!(ranks.observe(Some(22.0 + 1e-12)), Some(1.0));
        assert_eq!(ranks.observe(None), None);
        assert_eq!(ranks.observe(Some(-1.0)), Some(1.0 / 25.0));
        for _ in 0..48 {
            ranks.observe(None);
        }
        assert_eq!(ranks.observe(Some(0.0)), None);
    }

    #[test]
    fn hysteresis_closes_before_it_opens_and_holds_without_a_quantile() {
        let t = Thresholds::RESEARCH;
        let open = (true, true);
        assert_eq!(t.next(0, Some(0.95), open), 1);
        assert_eq!(t.next(0, Some(0.95), (false, true)), 0);
        assert_eq!(t.next(1, Some(0.5), open), 1);
        assert_eq!(t.next(1, Some(0.3), open), 1);
        assert_eq!(t.next(1, Some(0.29), open), 0);
        // Closed and reversed on the same bar.
        assert_eq!(t.next(1, Some(0.05), open), -1);
        assert_eq!(t.next(-1, Some(0.71), open), 0);
        assert_eq!(t.next(-1, Some(0.95), open), 1);
        assert_eq!(t.next(-1, None, open), -1);
        assert_eq!(t.next(0, Some(0.9), open), 0);
    }

    #[test]
    fn closes_feed_the_series() {
        let series = bars([close_bar(1.0), close_bar(2.0)]);
        assert!((atom(Atom::CloseReturn, &series, 1).unwrap() - 2f64.ln()).abs() < 1e-12);
        assert_eq!(atom(Atom::CloseReturn, &series, 0), None);
    }
}
