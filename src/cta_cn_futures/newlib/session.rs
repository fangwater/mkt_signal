//! Old-library factors of the chemical, black and rubber 1-minute list
//! (2026-12-30). They only see bars whose best bid and ask are valid, and
//! their history starts again at every break of the trading session.
use super::{finite, Input, Level};
use std::collections::VecDeque;

/// The longest window (`td_ti_033`).
pub const LONGEST: usize = 300;
const FLAT: f64 = 1e-12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    TdTi033,
    Factor010,
    Baseline123,
    Trades032,
    TdMt020,
    Trades005,
    Trades008,
    Factor177,
    Trades038,
    Baseline191,
    Factor004,
    Baseline194,
    Trades022,
    TdPr016,
    Trades020,
    Baseline137,
    Baseline136,
    Factor161,
    Trades045,
    Baseline027,
    Baseline110,
    Baseline160,
    Factor098,
    Factor124,
}

/// The kept bars of the running session, oldest first.
#[derive(Clone, Default)]
pub struct Session {
    bars: VecDeque<Input>,
    /// Whether the newest bar of the series was kept.
    kept: bool,
}

/// Lunch, the day-night gap and a new trading day are at least 30 minutes;
/// the 10:15 break is shorter and recognised by its clock.
fn breaks(previous: i64, next: i64) -> bool {
    let gap = next - previous;
    let clock = |time: i64| (time + 8 * 3600).rem_euclid(86_400) / 60;
    gap >= 1800
        || (gap >= 480
            && (610..620).contains(&clock(previous))
            && (625..636).contains(&clock(next)))
}

impl Session {
    pub fn push(&mut self, bar: &Input) {
        // False for a missing price too.
        self.kept = bar.bids[0].price.is_finite()
            && bar.asks[0].price.is_finite()
            && bar.asks[0].price >= bar.bids[0].price;
        if !self.kept {
            return;
        }
        if self.bars.back().is_some_and(|b| breaks(b.time, bar.time)) {
            self.bars.clear();
        }
        if self.bars.len() == LONGEST {
            self.bars.pop_front();
        }
        self.bars.push_back(bar.clone());
    }

    /// The last `length` values, oldest first; `None` when the session is
    /// shorter or any is missing.
    fn tail(&self, length: usize, value: impl Fn(&Input) -> f64) -> Option<Vec<f64>> {
        let start = self.bars.len().checked_sub(length)?;
        self.bars
            .range(start..)
            .map(|bar| finite(value(bar)))
            .collect()
    }

    pub fn value(&self, kind: Kind) -> Option<f64> {
        if !self.kept {
            return None;
        }
        let bar = self.bars.back()?;
        let back = |lag: usize| self.bars.len().checked_sub(lag + 1).map(|i| &self.bars[i]);
        finite(match kind {
            Kind::TdTi033 => {
                if self.bars.len() < 100 {
                    return None;
                }
                let open = self.tail(self.bars.len(), |b| b.open)?;
                let volume = self.tail(self.bars.len(), |b| b.volume)?;
                let (mo, mv) = (mean(&open), mean(&volume));
                let sum = |f: &dyn Fn(f64, f64) -> f64| {
                    open.iter()
                        .zip(&volume)
                        .map(|(o, v)| f(o - mo, v - mv))
                        .sum::<f64>()
                };
                let (vo, vv) = (sum(&|o, _| o * o), sum(&|_, v| v * v));
                if vo <= FLAT || vv <= FLAT {
                    return Some(0.0);
                }
                sum(&|o, v| o * v) / (vo.sqrt() * vv.sqrt())
            }
            Kind::Factor010 => bid_cost(&bar.bids)? - bid_cost(&back(1)?.bids)?,
            Kind::Baseline123 => {
                let p = back(1)?;
                ((bar.high - p.high) + (bar.low - p.low) + (bar.close - p.close)) / 3.0
            }
            Kind::Trades032 => (bar.close / (bar.open + 1e-6)).ln(),
            Kind::TdMt020 => {
                let typical = self.tail(14, |b| (b.high + b.low + b.close) / 3.0)?;
                let m = mean(&typical);
                let std = (typical.iter().map(|v| (v - m).powi(2)).sum::<f64>() / 13.0).sqrt();
                if std <= FLAT {
                    return None;
                }
                (typical[13] - m) / std
            }
            Kind::Trades005 => ratio(bar.buy_volume, bar.volume)?,
            Kind::Trades008 => bar.buy_volume - bar.sell_volume,
            Kind::Factor177 => bar.mid - back(3)?.mid,
            Kind::Trades038 => bar.close - back(5)?.close,
            Kind::Baseline191 => {
                let k: Vec<f64> = (0..5).map(|lag| self.fast_k(lag)).collect::<Option<_>>()?;
                let slow = |lag: usize| (k[lag] + k[lag + 1] + k[lag + 2]) / 3.0;
                slow(0) - (slow(0) + slow(1) + slow(2)) / 3.0
            }
            Kind::Factor004 => 0.5 * (bar.bids[0].price + bar.asks[0].price) - bar.buy_vwap,
            Kind::Baseline194 => ratio(
                bar.buy_amount - bar.sell_amount,
                bar.buy_amount + bar.sell_amount,
            )?,
            Kind::Trades022 => ratio(bar.net_buy_large, bar.large_order)?,
            Kind::TdPr016 => {
                let body = mean(&self.tail(90, |b| b.open - b.close)?);
                let volume = mean(&self.tail(90, |b| b.volume)?);
                if body.abs() <= FLAT || volume.abs() <= FLAT {
                    return Some(0.0);
                }
                super::sign(bar.close - bar.open)
                    * ((bar.open - bar.close) / body)
                    * (bar.volume / volume)
            }
            Kind::Trades020 => bar.net_buy_medium,
            Kind::Baseline137 => ratio(bar.close - bar.open, bar.volume)?,
            Kind::Baseline136 => {
                let (open, close) = (finite(bar.open)?, finite(bar.close)?);
                let body = (close - open).abs();
                let upper = finite(bar.high)? - close.max(open);
                let lower = close.min(open) - finite(bar.low)?;
                f64::from(u8::from(upper > body * 2.0 && lower < body))
            }
            Kind::Factor161 => bar.bids[0].price - back(1)?.bids[0].price,
            Kind::Trades045 => {
                let average = mean(&self.tail(self.bars.len().min(5), |b| b.close)?);
                ratio(bar.close - average, average)?
            }
            Kind::Baseline027 => {
                // The script starts at the fourth bar though it reads three.
                back(3)?;
                let range = self.tail(3, |b| b.high - b.low)?;
                let before = range[1] - range[0];
                if before.abs() <= FLAT {
                    return Some(0.0);
                }
                let change = (range[2] - range[1] - before) / before;
                finite(change).unwrap_or(0.0)
            }
            Kind::Baseline110 => self
                .tail(14, |b| b.open.min(b.close) - b.low)?
                .iter()
                .sum::<f64>(),
            Kind::Baseline160 => {
                let previous = back(1)?.close;
                if !(bar.close > 0.0 && previous > 0.0) {
                    return None;
                }
                (bar.close / previous).ln().cos()
            }
            Kind::Factor098 => {
                let prices = bar.bids.iter().map(|l| finite(l.price));
                let prices = prices.collect::<Option<Vec<_>>>()?;
                let high = prices.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                let range = high - prices.iter().copied().fold(f64::INFINITY, f64::min);
                // Equal numbers of ticks must stay equal, or rounding residue ranks them.
                (range * 1e9).round() / 1e9
            }
            Kind::Factor124 => {
                let spread = |levels: &[Level; 5]| {
                    let m = levels.iter().map(|l| l.qty).sum::<f64>() / 5.0;
                    levels.iter().map(|l| (l.qty - m).powi(2)).sum::<f64>() / 5.0
                };
                let (bid, ask) = (finite(spread(&bar.bids))?, finite(spread(&bar.asks))?);
                if ask <= FLAT {
                    return None;
                }
                bid / ask
            }
        })
    }

    /// The 14-bar stochastic %K, `lag` kept bars ago.
    fn fast_k(&self, lag: usize) -> Option<f64> {
        let end = self.bars.len().checked_sub(lag)?;
        let window = self.bars.range(end.checked_sub(14)?..end);
        let (mut low, mut high) = (f64::INFINITY, f64::NEG_INFINITY);
        for bar in window {
            low = low.min(finite(bar.low)?);
            high = high.max(finite(bar.high)?);
        }
        let range = high - low;
        if range.abs() <= FLAT {
            return None;
        }
        finite(100.0 * (self.bars[end - 1].close - low) / range)
    }
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// A ratio that is 0 on a zero denominator.
fn ratio(numerator: f64, denominator: f64) -> Option<f64> {
    let denominator = finite(denominator)?;
    if denominator.abs() <= FLAT {
        return Some(0.0);
    }
    finite(numerator / denominator)
}

/// Quantity-weighted bid price of the five levels.
fn bid_cost(levels: &[Level; 5]) -> Option<f64> {
    let quantity = finite(levels.iter().map(|l| l.qty).sum::<f64>())?;
    let notional = finite(levels.iter().map(|l| l.price * l.qty).sum::<f64>())?;
    (quantity.abs() > FLAT).then(|| notional / quantity)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(time: i64, i: usize) -> Input {
        let price = 100.0 + (i as f64 * 0.7).sin();
        let mut bar = Input {
            time,
            open: price,
            high: price + 1.0,
            low: price - 1.0,
            close: price + 0.5,
            volume: price,
            ..Input::default()
        };
        bar.bids[0].price = price - 0.5;
        bar.asks[0].price = price + 0.5;
        bar
    }
    fn at(clock: (i64, i64)) -> i64 {
        1_798_560_000 / 86_400 * 86_400 + clock.0 * 3600 + clock.1 * 60 - 8 * 3600
    }

    #[test]
    fn history_restarts_at_every_session_break() {
        assert!(breaks(at((10, 14)), at((10, 30))));
        assert!(breaks(at((11, 29)), at((13, 30))));
        assert!(breaks(at((14, 59)), at((21, 0))));
        // A quiet quarter of an hour elsewhere is not a break.
        assert!(!breaks(at((9, 30)), at((9, 45))));
        assert!(!breaks(at((23, 59)), at((24, 0))));
        let mut session = Session::default();
        for i in 0..120 {
            session.push(&bar(at((21, 0)) + i as i64 * 60, i));
            // The hundredth bar is the first with a value; volume follows open.
            let value = session.value(Kind::TdTi033);
            assert_eq!(value.is_some(), i >= 99);
            assert!(value.is_none_or(|v| (v - 1.0).abs() < 1e-9));
        }
        session.push(&bar(at((33, 0)), 0));
        assert_eq!(session.value(Kind::TdTi033), None);
        assert_eq!(session.value(Kind::Baseline123), None);
        assert!(session.value(Kind::Trades032).is_some());
    }

    #[test]
    fn a_bar_without_a_valid_best_quote_is_skipped() {
        let mut session = Session::default();
        session.push(&bar(at((9, 0)), 0));
        let mut crossed = bar(at((9, 1)), 1);
        crossed.bids[0].price = 1e6;
        session.push(&crossed);
        assert_eq!(session.value(Kind::Trades032), None);
        session.push(&bar(at((9, 2)), 2));
        // The change is against the bar of 09:00.
        let want = bar(0, 2).close - bar(0, 0).close;
        assert!((session.value(Kind::Baseline123).unwrap() - want).abs() < 1e-12);
    }
}
