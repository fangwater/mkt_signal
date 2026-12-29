//! Top6 and S41 per-symbol target positions (position algorithm v4).
//!
//! Every factor turns completed bars into the position to hold during the next
//! bar of its own frequency; a symbol target is the equal-weight mean of its
//! factors. Values are in units of the per-symbol notional, before sizing.
//! Python references live in `docs/reference/{top6,s41}_symbol_calc.py`.
pub mod bars;
pub mod config;
mod features;
pub mod live;
pub mod params;
mod stats;

use anyhow::{ensure, Context, Result};
use bars::{fold, Bar, Minute, DAY_SECS, MINUTE_SECS};
use features::{day_ranges, Features};
use params::Thresholds;
use serde::Deserialize;
use stats::{ewm_mean, rolling_mean, rolling_percentiles, rolling_std};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Verified equal to 171 days of history for every configured factor.
pub const HISTORY_DAYS: usize = 110;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
pub enum Frequency {
    #[serde(rename = "5m")]
    M5,
    #[serde(rename = "15m")]
    M15,
    #[serde(rename = "1h")]
    H1,
}

impl Frequency {
    pub fn minutes(self) -> usize {
        match self {
            Self::M5 => 5,
            Self::M15 => 15,
            Self::H1 => 60,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum Engine {
    C14,
    C30,
    RA2,
    RA3,
}

/// Selects how the volatility scale measures a day's return.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
pub enum Library {
    /// Close-to-close.
    #[serde(rename = "1408")]
    Book,
    /// Sum of bar returns.
    #[serde(rename = "720")]
    Trade,
    #[serde(rename = "740")]
    FiveMinute,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct FactorRule {
    #[serde(rename = "因子")]
    pub name: String,
    #[serde(rename = "符号")]
    pub sign: i8,
    #[serde(rename = "频率")]
    pub frequency: Frequency,
    #[serde(rename = "库")]
    pub library: Library,
    #[serde(rename = "引擎")]
    pub engine: Engine,
    #[serde(rename = "特征")]
    pub feature: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct SymbolRules {
    #[serde(rename = "条数")]
    pub count: usize,
    #[serde(rename = "因子")]
    pub factors: Vec<FactorRule>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct FactorBook {
    #[serde(rename = "组合")]
    pub symbols: BTreeMap<String, SymbolRules>,
}

impl FactorBook {
    pub fn parse(text: &str) -> Result<Self> {
        let book: Self = serde_json::from_str(text).context("parse Perp book")?;
        for (symbol, rules) in &book.symbols {
            ensure!(
                !rules.factors.is_empty() && rules.count == rules.factors.len(),
                "{symbol}: factor count does not match the list"
            );
            let mut names = BTreeSet::new();
            for rule in &rules.factors {
                ensure!(
                    names.insert(&rule.name),
                    "{symbol}: duplicate rule {}",
                    rule.name
                );
                ensure!(rule.sign.abs() == 1, "{symbol} {}: invalid sign", rule.name);
            }
        }
        Ok(book)
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct FactorTarget {
    pub factor: String,
    /// Latest feature value.
    pub feature: f64,
    /// Signed engine position before the volatility scale.
    pub raw: f64,
    /// Position to hold from the next bar.
    pub target: f64,
}

/// One factor on every bar of its own frequency. `target[i]` is known when bar
/// `i` closes and is held from then until the next bar closes.
#[derive(Debug, Clone)]
pub struct FactorSeries {
    pub feature: Vec<f64>,
    pub raw: Vec<f64>,
    pub target: Vec<f64>,
}

pub fn symbol_target(factors: &[FactorTarget]) -> f64 {
    factors.iter().map(|f| f.target).sum::<f64>() / factors.len() as f64
}

/// Compute all factors of one symbol from filled, contiguous minutes that start
/// at a UTC day boundary. Each frequency uses its latest completed bar.
pub fn factor_targets(
    minutes: &[Minute],
    rules: &[FactorRule],
    thresholds: &Thresholds,
) -> Result<Vec<FactorTarget>> {
    let last = |values: &[f64]| values.last().copied().context("no completed Perp bar");
    factor_series(minutes, rules, thresholds)?
        .iter()
        .zip(rules)
        .map(|(series, rule)| {
            Ok(FactorTarget {
                factor: rule.name.clone(),
                feature: last(&series.feature)?,
                raw: last(&series.raw)?,
                target: last(&series.target)?,
            })
        })
        .collect()
}

/// [`factor_targets`] at every completed bar of the same minutes.
pub fn factor_series(
    minutes: &[Minute],
    rules: &[FactorRule],
    thresholds: &Thresholds,
) -> Result<Vec<FactorSeries>> {
    let first = minutes.first().context("no Perp minutes")?;
    ensure!(
        first.ts.rem_euclid(DAY_SECS) == 0,
        "Perp history must start at a UTC day boundary"
    );
    ensure!(
        minutes.windows(2).all(|w| w[1].ts - w[0].ts == MINUTE_SECS),
        "Perp minutes are not contiguous"
    );
    let mut out: Vec<Option<FactorSeries>> = vec![None; rules.len()];
    for frequency in [Frequency::M5, Frequency::M15, Frequency::H1] {
        if !rules.iter().any(|r| r.frequency == frequency) {
            continue;
        }
        let width = frequency.minutes();
        let bars = fold(minutes, width);
        ensure!(!bars.is_empty(), "no completed Perp {width}m bar");
        let next_start = first.ts + (bars.len() * width) as i64 * MINUTE_SECS;
        let next_day = next_start.div_euclid(DAY_SECS);
        let mut features = Features::new(&bars, width);
        let mut series: HashMap<&str, Vec<f64>> = HashMap::new();
        for (slot, rule) in out.iter_mut().zip(rules) {
            if rule.frequency != frequency {
                continue;
            }
            if !series.contains_key(rule.feature.as_str()) {
                series.insert(&rule.feature, features.series(&rule.feature)?);
            }
            let x = &series[rule.feature.as_str()];
            // Entry `i` scales bar `i`; the last entry scales the bar to come.
            let scale = scales(&bars, rule.library, next_day);
            let positive = rule.sign > 0;
            let sign = f64::from(rule.sign);
            // Rank engines already apply the sign by selecting the percentile side.
            let (raw, scale): (Vec<f64>, &[f64]) = match rule.engine {
                Engine::C14 => (continuous(x, width, 4, 14, 12, sign), &scale),
                Engine::C30 => (continuous(x, width, 12, 30, 24, sign), &scale),
                Engine::RA2 => (ranked(x, width, 14, 30, positive, thresholds), &scale[1..]),
                Engine::RA3 => (ranked(x, width, 30, 60, positive, thresholds), &scale[1..]),
            };
            *slot = Some(FactorSeries {
                feature: x.clone(),
                target: raw.iter().zip(scale).map(|(r, s)| r * s).collect(),
                raw,
            });
        }
    }
    out.into_iter()
        .map(|v| v.context("Perp factor was not computed"))
        .collect()
}

fn continuous(
    x: &[f64],
    width: usize,
    smooth_hours: usize,
    z_days: usize,
    halflife_hours: usize,
    sign: f64,
) -> Vec<f64> {
    let per_hour = 60 / width;
    let smooth = smooth_hours * per_hour;
    let window = z_days * 24 * per_hour;
    let x = rolling_mean(x, smooth, (smooth / 4).max(1));
    let mean = rolling_mean(&x, window, (window / 4).max(8));
    let std = rolling_std(&x, window, (window / 4).max(8));
    let z: Vec<f64> = (0..x.len())
        .map(|i| {
            if std[i] > 1e-12 {
                ((x[i] - mean[i]) / std[i]).clamp(-3.0, 3.0)
            } else {
                f64::NAN
            }
        })
        .collect();
    ewm_mean(&z, (halflife_hours * per_hour) as f64)
        .into_iter()
        .map(|v| {
            if v.is_nan() {
                0.0
            } else {
                (v / 1.5).tanh() * sign
            }
        })
        .collect()
}

/// Rank engine; entry `i` is the position for bar `i + 1`.
fn ranked(
    x: &[f64],
    width: usize,
    z_days: usize,
    rank_days: usize,
    positive: bool,
    limits: &Thresholds,
) -> Vec<f64> {
    let per_hour = 60 / width;
    let smooth = 12 * per_hour;
    let window = z_days * 24 * per_hour;
    let min_z = ((window * 2) as f64 / 3.0).round_ties_even() as usize;
    let rank_window = rank_days * 24 * per_hour;
    // Shift by one bar, carrying the last finite value forward.
    let mut lagged = vec![f64::NAN];
    for value in rolling_mean(x, smooth, (smooth / 4).max(1)) {
        let value = f64::from(value as f32);
        let previous = lagged[lagged.len() - 1];
        lagged.push(if value.is_finite() { value } else { previous });
    }
    let z = clipped_zscore(&lagged, window, min_z.max(16));
    let ranks = rolling_percentiles(&z, rank_window, (rank_window / 2).max(12));
    let side = ranks
        .into_iter()
        .skip(1)
        .map(|(up, down)| if positive { up } else { down });
    hysteresis(side, limits)
}

fn hysteresis(percentiles: impl Iterator<Item = f64>, limits: &Thresholds) -> Vec<f64> {
    let mut position = 0.0;
    percentiles
        .map(|q| {
            // Comparisons with a missing percentile are false and keep the position.
            if (position == 1.0 && q < limits.close_long)
                || (position == -1.0 && q > limits.close_short)
            {
                position = 0.0;
            }
            if position == 0.0 {
                if q > limits.open_long {
                    position = 1.0;
                } else if q < limits.open_short {
                    position = -1.0;
                }
            }
            position
        })
        .collect()
}

/// Clip to three rolling deviations, standardize again and carry forward.
fn clipped_zscore(x: &[f64], window: usize, min_periods: usize) -> Vec<f64> {
    let mean = rolling_mean(x, window, min_periods);
    let std = rolling_std(x, window, min_periods);
    let clipped: Vec<f64> = (0..x.len())
        .map(|i| {
            if x[i].is_nan() || mean[i].is_nan() || std[i].is_nan() {
                f64::NAN
            } else {
                x[i].max(mean[i] - 3.0 * std[i]).min(mean[i] + 3.0 * std[i])
            }
        })
        .collect();
    let mean = rolling_mean(&clipped, window, min_periods);
    let std = rolling_std(&clipped, window, min_periods);
    let mut last = f64::NAN;
    (0..x.len())
        .map(|i| {
            let z = if std[i] <= 1e-12 {
                0.0
            } else {
                (clipped[i] - mean[i]) / std[i]
            };
            if !z.is_nan() {
                last = z;
            }
            last
        })
        .collect()
}

/// Volatility scale of every bar and, last, of the bar that follows them.
/// A day is scaled by the daily returns up to the day before it.
fn scales(bars: &[Bar], library: Library, next_day: i64) -> Vec<f64> {
    let days = day_ranges(bars);
    let returns: Vec<f64> = (0..days.len())
        .map(|i| {
            if i == 0 {
                return f64::NAN;
            }
            match library {
                Library::Book => {
                    let close = bars[days[i].end - 1].close;
                    let previous = bars[days[i - 1].end - 1].close;
                    if close > 0.0 && previous > 0.0 {
                        close / previous - 1.0
                    } else {
                        f64::NAN
                    }
                }
                Library::Trade | Library::FiveMinute => {
                    bars[days[i].clone()].iter().map(|b| b.ret).sum()
                }
            }
        })
        .collect();
    let deviation = rolling_std(&returns, 30, 10);
    let scale = |day: usize| {
        let volatility = day
            .checked_sub(1)
            .map(|previous| deviation[previous])
            .filter(|v| v.is_finite())
            .map_or(0.60, |v| v * 365f64.sqrt());
        (0.50 / volatility.max(0.18)).clamp(0.30, 1.80)
    };
    let mut out = Vec::with_capacity(bars.len() + 1);
    for (day, range) in days.iter().enumerate() {
        out.resize(range.end, scale(day));
    }
    let same_day = bars[bars.len() - 1].day == next_day;
    out.push(scale(days.len() - usize::from(same_day)));
    out
}

#[cfg(test)]
mod tests {
    use super::bars::{BookSide, TradeSide, OUTER_LEVELS};
    use super::*;

    const BOOK: &str = include_str!("../../../config/cta_perp/top6_symbol_deploy.json");

    fn synthetic(days: usize) -> Vec<Minute> {
        (0..days * 1440)
            .map(|i| {
                let t = i as f64;
                let wave = |period: f64| (t / period).sin();
                let mid = 100.0 + 3.0 * wave(900.0) + 0.2 * wave(7.0);
                let book = [0, 1].map(|s| {
                    let sign = if s == 0 { -1.0 } else { 1.0 };
                    let size = 1e5 * (1.5 + wave(311.0 + 40.0 * s as f64) + 0.3 * wave(5.0));
                    BookSide {
                        touch: mid + sign * 0.01,
                        notional: [1.0, 2.0, 4.0, 7.0, 20.0].map(|k| k * size),
                        levels: 500.0 + 50.0 * wave(97.0),
                        bps_to: [1.0, 2.0].map(|k| k + 0.5 * wave(61.0)),
                        outer: std::array::from_fn(|k| {
                            let step = 0.01 * (k + 6) as f64;
                            (mid + sign * step, 50.0 + 20.0 * wave(13.0 + k as f64))
                        }),
                        add: size,
                        sub: size * (1.0 + 0.2 * wave(29.0)),
                        add_count: 300.0 + 30.0 * wave(41.0),
                        sub_count: 310.0,
                        touch_add: 0.2 * size,
                        touch_sub: 0.1 * size,
                    }
                });
                let trade = [0, 1].map(|s| TradeSide {
                    vwap: mid + 0.02 * wave(17.0),
                    amount: 1e4 * (1.5 + wave(53.0 + 9.0 * s as f64)),
                    large: 5e3 * (1.5 + wave(67.0)),
                    small: 1e3,
                    count: 40.0,
                });
                Minute {
                    ts: i as i64 * MINUTE_SECS,
                    close: mid,
                    book,
                    trade,
                }
            })
            .collect()
    }

    #[test]
    fn configured_book_is_complete_and_every_feature_resolves() {
        let book = FactorBook::parse(BOOK).unwrap();
        let counts: Vec<_> = book.symbols.values().map(|s| s.count).collect();
        assert_eq!(counts.iter().sum::<usize>(), 117);
        let minutes = synthetic(35);
        for rules in book.symbols.values() {
            for f in factor_targets(&minutes, &rules.factors, &Thresholds::default()).unwrap() {
                assert!(f.feature.is_finite(), "{} has no value", f.factor);
                assert!(f.target.abs() <= 1.8);
            }
        }
    }

    #[test]
    fn s41_book_resolves_every_feature_in_original_order() {
        let book = FactorBook::parse(include_str!(
            "../../../config/cta_perp/s41_symbol_deploy.json"
        ))
        .unwrap();
        assert_eq!(book.symbols.len(), 18);
        assert_eq!(book.symbols.values().map(|r| r.count).sum::<usize>(), 220);
        let minutes = synthetic(34);
        for (name, rules) in book.symbols {
            let actual = factor_targets(&minutes, &rules.factors, &Thresholds::default()).unwrap();
            assert_eq!(actual.len(), rules.count);
            for (f, r) in actual.iter().zip(&rules.factors) {
                assert_eq!(f.factor, r.name);
                assert!(
                    f.feature.is_finite() && f.target.abs() <= 1.8,
                    "{name} {}",
                    f.factor
                );
            }
        }
    }

    /// A replay may read any bar of the series only if later minutes cannot
    /// change it.
    #[test]
    fn series_equal_the_targets_known_at_each_bar() {
        let book = FactorBook::parse(BOOK).unwrap();
        let minutes = synthetic(36);
        let limits = Thresholds::default();
        let check = |rules: &SymbolRules| {
            let series = factor_series(&minutes, &rules.factors, &limits).unwrap();
            for cut in [34 * 1440, 34 * 1440 + 725, 35 * 1440 + 60] {
                let known = factor_targets(&minutes[..cut], &rules.factors, &limits).unwrap();
                for ((s, k), r) in series.iter().zip(known).zip(&rules.factors) {
                    let bar = cut / r.frequency.minutes() - 1;
                    assert_eq!(
                        (s.raw[bar], s.target[bar]),
                        (k.raw, k.target),
                        "{}",
                        k.factor
                    );
                }
            }
        };
        std::thread::scope(|scope| {
            for rules in book.symbols.values() {
                scope.spawn(|| check(rules));
            }
        });
    }

    #[test]
    fn thresholds_are_strict_and_can_reverse_in_one_bar() {
        let limits = Thresholds::default();
        let run =
            |q: &[f64], limits: &Thresholds| hysteresis(q.iter().copied(), limits)[q.len() - 1];
        assert_eq!(run(&[0.90], &limits), 0.0);
        assert_eq!(run(&[0.91, f64::NAN, 0.30], &limits), 1.0);
        assert_eq!(run(&[0.91, 0.29], &limits), 0.0);
        assert_eq!(run(&[0.91, 0.09], &limits), -1.0);
        assert_eq!(run(&[0.09, 0.70], &limits), -1.0);
        assert_eq!(run(&[0.09, 0.71], &limits), 0.0);
        let wider = Thresholds {
            open_long: 0.80,
            ..limits
        };
        assert_eq!(run(&[0.85], &limits), 0.0);
        assert_eq!(run(&[0.85], &wider), 1.0);
    }

    #[test]
    fn gaps_and_unaligned_history_are_rejected() {
        let rules = &FactorBook::parse(BOOK).unwrap().symbols["SOLUSDT"].factors;
        let mut minutes = synthetic(1);
        assert!(factor_targets(&minutes[1..], rules, &Thresholds::default()).is_err());
        minutes.remove(100);
        assert!(factor_targets(&minutes, rules, &Thresholds::default()).is_err());
    }

    #[test]
    fn missing_state_carries_forward_and_missing_flow_is_zero() {
        let minutes = synthetic(1);
        let (previous, mut current) = (minutes[0], minutes[1]);
        current.close = f64::NAN;
        current.book[0].bps_to[1] = f64::NAN;
        current.book[1].outer[OUTER_LEVELS - 1].0 = f64::NAN;
        current.book[0].add = f64::NAN;
        current.trade[1].large = f64::NAN;
        current.fill_missing(Some(&previous));
        assert_eq!(current.close, previous.close);
        assert_eq!(current.book[0].bps_to[1], previous.book[0].bps_to[1]);
        assert_eq!(current.book[1].outer[14].0, previous.book[1].outer[14].0);
        assert_eq!((current.book[0].add, current.trade[1].large), (0.0, 0.0));
    }

    #[test]
    fn next_scale_uses_the_day_that_just_finished() {
        let bar = |day: i64, close: f64, ret: f64| Bar {
            day,
            close,
            ret,
            ..Default::default()
        };
        let mut close = 100.0;
        let bars: Vec<Bar> = (0..12)
            .map(|d| {
                let ret = if d % 2 == 0 { 0.03 } else { -0.03 };
                close *= 1.0 + ret;
                bar(d, close, ret)
            })
            .collect();
        let same_day = scales(&bars, Library::Trade, 11);
        assert_eq!(same_day.len(), 13);
        assert_eq!(same_day[11], same_day[12]);
        assert_ne!(scales(&bars, Library::Trade, 12)[12], same_day[11]);
        // Fewer than ten completed daily returns fall back to 60% volatility.
        assert_eq!(scales(&bars[..5], Library::Book, 5)[5], 0.50 / 0.60);
    }
}
