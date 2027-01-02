//! Price and volume formulas (qlib158 / qlib360, WorldQuant 101, GTJA 191) of
//! the chemical, black and rubber 1-minute list (2026-12-30). Windows run
//! over consecutive bars, across session breaks. A missing value is NaN here
//! and every window with one is missing; comparisons with it are false.
use super::{Atom, Atoms};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Formula {
    LowMin(usize),
    Rsv(usize),
    /// Quantile of the last five closes over the close, in tenths.
    CloseQuantile(usize),
    PreviousHigh,
    PreviousLow,
    SecondVwap,
    Residual(usize),
    CloseRank5,
    CloseShift,
    Wq005,
    Wq009,
    Wq010,
    Wq017,
    Wq018,
    Wq028,
    Wq032,
    Wq035,
    Wq038,
    Wq051,
    Gtja045,
    Gtja163,
    Gtja178,
    Gtja191,
    Wq025,
    Wq095,
    Kup2,
}

impl Formula {
    /// Bars the first value reads.
    pub fn bars(self) -> usize {
        match self {
            Self::LowMin(w) | Self::Rsv(w) | Self::Residual(w) => w,
            Self::CloseQuantile(_) | Self::CloseRank5 => 5,
            Self::PreviousHigh | Self::PreviousLow | Self::Gtja178 => 2,
            Self::SecondVwap => 3,
            Self::CloseShift => 1,
            Self::Wq005 => 29,
            Self::Wq009 => 6,
            Self::Wq010 => 24,
            Self::Wq017 => 43,
            Self::Wq018 => 29,
            Self::Wq028 => 43,
            Self::Wq032 => 254,
            Self::Wq035 => 33,
            Self::Wq038 => 29,
            Self::Wq051 => 21,
            Self::Gtja045 => 183,
            Self::Gtja163 | Self::Wq025 => 39,
            Self::Gtja191 => 24,
            Self::Wq095 => 100,
            Self::Kup2 => 1,
        }
    }
}

const NAN: f64 = f64::NAN;

/// The `w` values ending `lag` bars ago, newest first; `None` with a missing one.
fn view(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> Option<Vec<f64>> {
    (lag..lag + w)
        .map(|k| Some(f(k)).filter(|v| v.is_finite()))
        .collect()
}
/// Share of the window at or below its newest value.
fn rank(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    view(w, lag, f).map_or(NAN, |v| {
        v.iter().filter(|x| **x <= v[0]).count() as f64 / w as f64
    })
}
fn sum(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    view(w, lag, f).map_or(NAN, |v| v.iter().sum())
}
fn mean(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    sum(w, lag, f) / w as f64
}
fn min(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    view(w, lag, f).map_or(NAN, |v| v.into_iter().fold(f64::INFINITY, f64::min))
}
fn max(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    view(w, lag, f).map_or(NAN, |v| v.into_iter().fold(f64::NEG_INFINITY, f64::max))
}
fn constant(v: &[f64]) -> bool {
    v.iter().all(|x| *x == v[0])
}
/// Sample standard deviation.
fn std(w: usize, lag: usize, f: impl Fn(usize) -> f64) -> f64 {
    view(w, lag, f).map_or(NAN, |v| {
        if constant(&v) {
            return 0.0;
        }
        let m = v.iter().sum::<f64>() / w as f64;
        (v.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (w - 1) as f64).sqrt()
    })
}
/// Correlation; missing when either side is constant.
fn corr(w: usize, lag: usize, f: impl Fn(usize) -> f64, g: impl Fn(usize) -> f64) -> f64 {
    let (Some(x), Some(y)) = (view(w, lag, f), view(w, lag, g)) else {
        return NAN;
    };
    if constant(&x) || constant(&y) {
        return NAN;
    }
    let (mx, my) = (
        x.iter().sum::<f64>() / w as f64,
        y.iter().sum::<f64>() / w as f64,
    );
    let (mut xx, mut yy, mut xy) = (0.0, 0.0, 0.0);
    for (a, b) in x.iter().zip(&y) {
        xx += (a - mx) * (a - mx);
        yy += (b - my) * (b - my);
        xy += (a - mx) * (b - my);
    }
    xy / (xx * yy).sqrt()
}
/// The value over the sum of the last 20 absolute values.
fn scale(f: impl Fn(usize) -> f64) -> f64 {
    let Some(v) = view(20, 0, f) else { return NAN };
    divide(v[0], v.iter().map(|x| x.abs()).sum())
}
fn divide(a: f64, b: f64) -> f64 {
    if b == 0.0 {
        NAN
    } else {
        a / b
    }
}
/// The change itself after a one-sided run of changes, else its opposite.
fn run_or_reverse(w: usize, lag: usize, change: impl Fn(usize) -> f64 + Copy) -> f64 {
    let now = change(lag);
    if min(w, lag, change) > 0.0 || max(w, lag, change) < 0.0 {
        now
    } else {
        -now
    }
}

pub fn evaluate(formula: Formula, bars: &impl Atoms) -> Option<f64> {
    let last = bars.count().checked_sub(1)?;
    // The value `lag` bars ago.
    let at = |kind: Atom, lag: usize| {
        last.checked_sub(lag)
            .and_then(|i| bars.value(kind, i))
            .unwrap_or(NAN)
    };
    let open = |k: usize| at(Atom::Open, k);
    let high = |k: usize| at(Atom::High, k);
    let low = |k: usize| at(Atom::Low, k);
    let close = |k: usize| at(Atom::Close, k);
    let vwap = |k: usize| at(Atom::Vwap, k);
    let volume = |k: usize| at(Atom::Volume, k);
    let amount = |k: usize| at(Atom::Amount, k);
    let change = |k: usize| close(k) - close(k + 1);
    let returns = |k: usize| close(k) / close(k + 1) - 1.0;
    let value = match formula {
        Formula::LowMin(w) => divide(min(w, 0, low), close(0)),
        Formula::Rsv(w) => {
            let bottom = min(w, 0, low);
            divide(close(0) - bottom, max(w, 0, high) - bottom + 1e-12)
        }
        Formula::CloseQuantile(tenths) => {
            let mut v = view(5, 0, close)?;
            v.sort_by(f64::total_cmp);
            let place = 4.0 * tenths as f64 / 10.0;
            let i = place.floor() as usize;
            let q = v[i] + (v[(i + 1).min(4)] - v[i]) * (place - i as f64);
            divide(q, close(0))
        }
        Formula::PreviousHigh => divide(high(1), close(0)),
        Formula::PreviousLow => divide(low(1), close(0)),
        Formula::SecondVwap => divide(vwap(2), close(0)),
        Formula::Residual(w) => {
            // Distance of the close from the window's fitted line at its end.
            let v = view(w, 0, close)?;
            let m = v.iter().sum::<f64>() / w as f64;
            let centre = (w - 1) as f64 / 2.0;
            let (mut num, mut den) = (0.0, 0.0);
            for (k, y) in v.iter().enumerate() {
                let x = centre - k as f64;
                num += x * (y - m);
                den += x * x;
            }
            divide(v[0] - (m + num / den * centre), close(0))
        }
        Formula::CloseRank5 => rank(5, 0, close),
        Formula::CloseShift => divide(2.0 * close(0) - high(0) - low(0), open(0)),
        Formula::Wq005 => {
            rank(20, 0, |k| open(k) - sum(10, k, vwap) / 10.0)
                * -rank(20, 0, |k| close(k) - vwap(k)).abs()
        }
        Formula::Wq009 => run_or_reverse(5, 0, change),
        Formula::Wq010 => rank(20, 0, |k| run_or_reverse(4, k, change)),
        Formula::Wq017 => {
            -rank(20, 0, |k| rank(10, k, close))
                * rank(20, 0, |k| change(k) - change(k + 1))
                * rank(20, 0, |k| {
                    rank(5, k, |j| divide(volume(j), mean(20, j, amount)))
                })
        }
        Formula::Wq018 => -rank(20, 0, |k| {
            std(5, k, |j| (close(j) - open(j)).abs())
                + (close(k) - open(k))
                + corr(10, k, close, open)
        }),
        Formula::Wq028 => scale(|k| {
            corr(5, k, |j| mean(20, j, amount), low) + (high(k) + low(k)) / 2.0 - close(k)
        }),
        Formula::Wq032 => {
            scale(|k| sum(7, k, close) / 7.0 - close(k))
                + 20.0 * scale(|k| corr(230, k, vwap, |j| close(j + 5)))
        }
        Formula::Wq035 => {
            rank(32, 0, volume)
                * (1.0 - rank(16, 0, |k| close(k) + high(k) - low(k)))
                * (1.0 - rank(32, 0, returns))
        }
        Formula::Wq038 => {
            -rank(20, 0, |k| rank(10, k, close)) * rank(20, 0, |k| divide(close(k), open(k)))
        }
        Formula::Wq051 => {
            let slowdown = (close(20) - close(10)) / 10.0 - (close(10) - close(0)) / 10.0;
            if slowdown < -0.05 {
                1.0
            } else {
                -change(0)
            }
        }
        Formula::Gtja045 => {
            let price = |k: usize| close(k) * 0.6 + open(k) * 0.4;
            rank(20, 0, |k| price(k) - price(k + 1))
                * rank(20, 0, |k| corr(15, k, vwap, |j| mean(150, j, volume)))
        }
        Formula::Gtja163 => rank(20, 0, |k| {
            -returns(k) * mean(20, k, volume) * vwap(k) * (high(k) - close(k))
        }),
        Formula::Gtja178 => divide(change(0), close(1)) * volume(0),
        Formula::Gtja191 => {
            corr(5, 0, |k| mean(20, k, volume), low) + (high(0) + low(0)) / 2.0 - close(0)
        }
        Formula::Wq025 => rank(20, 0, |k| {
            -returns(k) * mean(20, k, amount) * vwap(k) * (high(k) - close(k))
        }),
        Formula::Kup2 => divide(high(0) - open(0).max(close(0)), high(0) - low(0) + 1e-12),
        Formula::Wq095 => {
            // Each stage once per lag; nested windows would repeat them.
            let stage = |n: usize, f: &dyn Fn(usize) -> f64| (0..n).map(f).collect::<Vec<_>>();
            let traded = stage(61, &|k| mean(40, k, amount));
            let traded = stage(43, &|k| sum(19, k, |j| traded[j]));
            let middle = stage(43, &|k| sum(19, k, |j| (high(j) + low(j)) / 2.0));
            let linked = stage(31, &|k| corr(13, k, |j| middle[j], |j| traded[j]));
            let ranked = stage(12, &|k| rank(20, k, |j| linked[j]).powi(5));
            let start = rank(20, 0, |k| open(k) - min(12, k, open));
            // A missing side compares false.
            f64::from(u8::from(start < rank(12, 0, |k| ranked[k])))
        }
    };
    super::finite(value)
}
