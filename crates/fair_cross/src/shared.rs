//! 同一经济单位的合约与现货共同定价。Binance 只提供坐标原点和实际 RX 对冲报价。
//! 价格源顺序固定，不能用下单场所编号索引此表。
use crate::{basis, discovery::Estimate, Price, Scores, Top, MAX_AGE};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

const N: usize = 5;
pub const SOURCES: [&str; N] = ["binance", "bitget", "gate", "spot", "bybit"];
const H: i64 = 100_000;
type Vector = [f64; N];

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct SharedPrice {
    pub weights: Vector,
    pub normalized_bp: Vector,
    pub trend_bp: Vector,
    pub error_bp: Vector,
    pub prior_ratio: Vector,
    pub age_us: [i64; N],
    pub width_bp: Vector,
    pub center: f64,
    pub fair: f64,
    /// 以 Binance mid 为单位，便于在原价差及逐单归因中精确加回。
    pub adjustment_bp: f64,
}

#[derive(Default, Clone, Copy, Serialize)]
pub struct Stats {
    pub prices: u64,
    pub multi: u64,
    pub included: [u64; N],
    pub weight_sum: Vector,
    pub abs_adjustment_sum: f64,
    pub discarded: u64,
    pub comparison: Scores,
    pub binance: Scores,
}

#[derive(Clone, Copy, Default)]
struct Error {
    n: f64,
    total: f64,
    last: i64,
}
impl Error {
    fn add(&mut self, end: i64, error: f64) {
        if end - self.last > 30_000_000 {
            *self = Self::default();
        }
        let decay = (-((end - self.last) as f64) / 300_000_000.).exp2();
        self.n = self.n * decay + 1.;
        self.total = self.total * decay + error.abs().min(20.);
        self.last = end;
    }
    fn shrunk(&self, now: i64, prior: f64) -> f64 {
        if self.n == 0. || now - self.last > 30_000_000 {
            return prior;
        }
        (self.total + 32. * prior) / (self.n + 32.)
    }
}

#[derive(Clone, Copy)]
struct Start {
    end: i64,
    book: [Option<Top>; N],
    normalized: Vector,
    forecasts: Vector,
    states: [usize; N],
    fair_bp: f64,
}

pub(crate) struct Pool {
    // 全部样本、常态、可见的净被动量变化、双侧反向调量。
    errors: [[Error; 4]; N],
    pending: VecDeque<Start>,
    next: i64,
    prev: [Option<Top>; N],
    pub stats: Stats,
}
impl Pool {
    pub fn new() -> Self {
        Self {
            errors: Default::default(),
            pending: VecDeque::with_capacity(16),
            next: 0,
            prev: [None; N],
            stats: Stats::default(),
        }
    }
    pub fn reset(&mut self, source: usize) {
        if source == 0 {
            self.errors = Default::default();
            self.prev = [None; N];
            self.stats.discarded += self.pending.len() as u64;
            self.pending.clear();
            self.next = 0;
        } else {
            self.errors[source] = Default::default();
            self.prev[source] = None;
            // 信息中断前的起点不能拿恢复后的这条腿评分。
            let before = self.pending.len();
            self.pending.retain(|a| a.book[source].is_none());
            self.stats.discarded += (before - self.pending.len()) as u64;
        }
    }
    fn learn(&mut self, now: i64, books: [Option<Top>; N]) {
        // D+h 的本地可见快照。不借用越过终点的第一条更新。
        while self.pending.front().is_some_and(|a| a.end < now) {
            let a = self.pending.pop_front().unwrap();
            let mut targets = [0.; N];
            let mut used = [false; N];
            let mut n = 0;
            let mut bn = 0.;
            for (i, (old, current)) in a.book.iter().zip(self.prev).enumerate() {
                let Some((u, v)) = old.zip(current.filter(|q| q.fresh(a.end, MAX_AGE))) else {
                    continue;
                };
                let delta = 1e4 * (v.mid() / u.mid()).ln();
                if !delta.is_finite() {
                    continue;
                }
                // 冻结起点 Basis，避免把平滑中心追上报价算成价格发现。
                if i == 0 {
                    bn = delta;
                }
                targets[n] = a.normalized[i] + delta;
                n += 1;
                used[i] = true;
            }
            if !used[0] || n < 2 || now - a.end > MAX_AGE || n != a.book.iter().flatten().count() {
                self.stats.discarded += 1;
                continue;
            }
            targets[..n].sort_unstable_by(f64::total_cmp);
            let y = (targets[(n - 1) / 2] + targets[n / 2]) * 0.5;
            for (i, &ok) in used.iter().enumerate() {
                if ok {
                    let e = a.forecasts[i] - y;
                    self.errors[i][0].add(a.end, e);
                    self.errors[i][a.states[i]].add(a.end, e);
                }
            }
            self.stats.comparison.record(y, a.forecasts[0], a.fair_bp);
            self.stats.binance.record(bn, a.forecasts[0], a.fair_bp);
        }
        self.prev = books;
    }
    pub fn project(
        &mut self,
        p: &Price,
        spot: Option<Top>,
        bybit: Option<(Top, f64)>,
        stop: i64,
    ) -> Option<SharedPrice> {
        let now = p.decision_us;
        let mut books = [
            Some(p.bn),
            p.bitget.and_then(|l| l.quote),
            p.gate.and_then(|l| l.quote),
            spot,
            bybit.map(|x| x.0),
        ];
        let basis = [
            Some(0.),
            p.bitget.and_then(|l| l.basis_bp),
            p.gate.and_then(|l| l.basis_bp),
            p.spot
                .filter(|s| s.residual_bp.is_some())
                .and_then(|s| s.basis_bp),
            bybit.map(|x| x.1),
        ];
        let Some(d) = p
            .fair_price_100ms
            .filter(|_| p.status == "ok" && p.bn.fresh(now, MAX_AGE))
        else {
            self.learn(now, books);
            return None;
        };
        let mut out = SharedPrice {
            weights: [0.; N],
            normalized_bp: [0.; N],
            trend_bp: [0.; N],
            error_bp: [0.; N],
            prior_ratio: [1.; N],
            age_us: [0; N],
            width_bp: [0.; N],
            center: p.bn.mid(),
            fair: d.fair,
            adjustment_bp: 0.,
        };
        let mut states = [1; N];
        let mut forecasts = [0.; N];
        let mut sum = 0.;
        let mut active = 0;
        let bg = p.discovery.and_then(|a| a.bitget_100ms_bp);
        for i in 0..N {
            let Some((q, b)) = books[i].filter(|q| q.fresh(now, MAX_AGE)).zip(basis[i]) else {
                books[i] = None;
                continue;
            };
            let x = 1e4 * ((q.mid() / p.bn.mid()) / (1. + b * 1e-4)).ln();
            if !x.is_finite() {
                books[i] = None;
                continue;
            }
            let trend = match i {
                0 => d.online_bp,
                1 => bg.unwrap_or(0.),
                _ => 0.,
            };
            let z = 1e4 * (trend * 1e-4).ln_1p();
            let flow = p.discovery.and_then(|a| match i {
                0 => a.binance,
                1 => a.bitget,
                _ => None,
            });
            states[i] = flow.map_or(1, |f| {
                if f.rotation != 0 {
                    3
                } else if f.bid_change != f.ask_change {
                    2
                } else {
                    1
                }
            });
            let history = if matches!(i, 1 | 2) {
                p.discovery
                    .and_then(|a| a.pairs[i - 1])
                    .map_or(1., |v| relative(v.minute, x, now))
            } else {
                1.
            };
            let error = self.errors[i][states[i]].shrunk(now, self.errors[i][0].shrunk(now, 0.));
            let age = (now - q.source_us) as f64 / MAX_AGE as f64;
            // 无预设交易所份额。0.5 bp 为共同精度底噪，单位统一为 bp。
            let raw = history * (1. - age).max(0.) / (0.5 + 0.5 * q.spread_bp() + error);
            if !(raw > 0. && raw.is_finite()) {
                books[i] = None;
                continue;
            }
            out.normalized_bp[i] = x;
            out.trend_bp[i] = z;
            forecasts[i] = x + z;
            out.prior_ratio[i] = history;
            out.age_us[i] = now - q.source_us;
            out.width_bp[i] = q.spread_bp();
            out.error_bp[i] = error;
            out.weights[i] = raw;
            sum += raw;
            active += 1;
        }
        if sum <= 0. || out.weights[0] <= 0. {
            self.learn(now, books);
            return None;
        }
        let mut level = 0.;
        let mut prediction = 0.;
        for (i, w) in out.weights.iter_mut().enumerate() {
            *w /= sum;
            self.stats.weight_sum[i] += *w;
            self.stats.included[i] += u64::from(*w > 0.);
            level += *w * out.normalized_bp[i];
            prediction += *w * forecasts[i];
        }
        if active > 1 {
            out.center = p.bn.mid() * (level * 1e-4).exp();
            out.fair = p.bn.mid() * (prediction * 1e-4).exp();
            out.adjustment_bp = 1e4 * (prediction * 1e-4).exp_m1() - d.online_bp;
            self.stats.multi += 1;
        }
        self.stats.prices += 1;
        self.stats.abs_adjustment_sum += out.adjustment_bp.abs();
        // 必须先输出权重，再确认终点，下一次报价才能用本次误差。
        self.learn(now, books);
        if active > 1 && now >= self.next && now + H < stop {
            self.pending.push_back(Start {
                end: now + H,
                book: books,
                normalized: out.normalized_bp,
                forecasts,
                states,
                fair_bp: prediction,
            });
            self.next = now + 10_000;
        }
        Some(out)
    }
}

fn relative(m: Estimate, x: f64, now: i64) -> f64 {
    if m.end_us == 0 || !(0..60_000_000 + MAX_AGE).contains(&(now - m.end_us)) {
        return 1.;
    }
    let prior = m
        .bn_closer
        .filter(|_| x.abs() >= 3. && m.gap_bp.is_some_and(|v| v * x > 0.))
        .map_or(1., |p| {
            let p = p.clamp(0.1, 0.9);
            ((1. - p) / p).sqrt()
        });
    let speed = m
        .bn_reversion
        .zip(m.venue_reversion)
        .filter(|(b, v)| b + v > 0.)
        .map_or(1., |(b, v)| {
            ((1. + b.clamp(0., 1.)) / (1. + v.clamp(0., 1.))).sqrt()
        });
    prior * speed
}

/// 可选的只读 Bybit 参考源，绝不映射到下单场所或资金账户。
pub(crate) struct ReferenceBook {
    pub top: Option<Top>,
    pub bars: basis::Minutes,
    fast: basis::Fast,
}
impl ReferenceBook {
    pub fn new(min: u8) -> Self {
        Self {
            top: None,
            bars: basis::Minutes::new(min),
            fast: Default::default(),
        }
    }
    pub fn current(&mut self, now: i64, bn: Top) -> Option<(Top, f64)> {
        self.bars.anchor(bn);
        let b = self
            .fast
            .update(now, self.bars.slow(now), Some(bn), self.top)?;
        Some((self.top?, b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn supervision_never_picks_a_fixed_winner_or_crosses_the_session() {
        let t = 10_000_000_000;
        let mut m = Estimate {
            end_us: t,
            gap_bp: Some(-4.),
            bn_closer: Some(0.2),
            ..Default::default()
        };
        assert!(relative(m, -4., t + 1) > 1.);
        m.bn_closer = Some(0.8);
        assert!(relative(m, -4., t + 1) < 1.);
        assert_eq!(relative(m, 4., t + 1), 1.);
        assert_eq!(relative(m, -4., t + 61_000_000), 1.);
        m.bn_closer = None;
        m.bn_reversion = Some(0.5);
        m.venue_reversion = Some(0.1);
        assert!(relative(m, -4., t + 1) > 1.);
    }
}
