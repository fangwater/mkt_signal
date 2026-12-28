//! 参考价模型。Binance 与卫星所对称取样，外盘只在生成盘前参数时出现。
use crate::{midnight, Top, DAY_US, MAX_AGE};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const MIN: i64 = 60_000_000;
const N: usize = 27;
const FEATURES: [&str; N] = [
    "K_gap",
    "K_ret",
    "K_ret_sat",
    "K_change",
    "K_range_diff",
    "K_b_range",
    "K_b_body",
    "K_b_vol",
    "K_b_5m",
    "K_s_range",
    "K_s_body",
    "K_s_vol",
    "K_s_5m",
    "K_both",
    "K_history",
    "Q_gap",
    "Q_agree",
    "Q_return",
    "Q_return_sat",
    "Q_b_age",
    "Q_s_age",
    "Q_b_width",
    "Q_s_width",
    "Q_b_last",
    "Q_s_last",
    "Q_invert",
    "sign",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub day: String,
    history: [String; 10],
    columns: [String; N],
    bitget: Parameters,
    gate: Parameters,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    mean: [f64; N],
    scale: [f64; N],
    beta: [f64; N],
    symbols: BTreeMap<String, Intercept>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Intercept {
    offsets: [f64; 5],
    samples: u32,
}
#[derive(Clone)]
pub(super) struct Calibration {
    offsets: [f64; 5],
    samples: u32,
    mean: [f64; N],
    scale: [f64; N],
    beta: [f64; N],
}
impl Release {
    pub fn validate(&self, day: &str) -> Result<()> {
        let today = midnight(day)?;
        ensure!(
            self.day == day && self.columns == FEATURES,
            "discovery release day or factor order mismatch"
        );
        let mut prior = 0;
        for d in &self.history {
            let t = midnight(d)?;
            ensure!(
                t > prior && t <= today - 7 * DAY_US,
                "discovery labels exceed T-7 cutoff or dates unordered"
            );
            prior = t;
        }
        // 同一周的滚动校准。无最近一周可交付的外盘时允许纯在线运行。
        ensure!(prior > today - 14 * DAY_US, "stale discovery release");
        for p in [&self.bitget, &self.gate] {
            ensure!(
                p.mean.iter().chain(&p.beta).all(|a| a.is_finite())
                    && p.scale.iter().all(|s| s.is_finite() && *s >= 0.05)
                    && !p.symbols.is_empty()
                    && p.symbols.iter().all(|(s, a)| !s.is_empty()
                        && a.samples > 0
                        && a.offsets.iter().all(|x| x.is_finite())),
                "invalid discovery calibration"
            );
        }
        Ok(())
    }
    pub(super) fn get(&self, asset: &str, venue: usize) -> Option<Calibration> {
        let p = [&self.bitget, &self.gate][venue];
        let s = p.symbols.get(asset)?;
        Some(Calibration {
            offsets: s.offsets,
            samples: s.samples,
            mean: p.mean,
            scale: p.scale,
            beta: p.beta,
        })
    }
}

#[derive(Clone, Copy, Default)]
struct Candle {
    first: i64,
    last: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}
impl Candle {
    fn add(&mut self, t: i64, p: f64, q: f64) {
        if self.first == 0 || t < self.first {
            self.first = t;
            self.open = p;
        }
        if t >= self.last {
            self.last = t;
            self.close = p;
        }
        self.low = if self.low == 0. { p } else { self.low.min(p) };
        self.high = self.high.max(p);
        self.volume += q;
    }
    fn range(self) -> f64 {
        bp(self.high, self.low).ln_1p()
    }
    fn features(self, sign: f64, old: f64) -> [f64; 4] {
        if self.last == 0 {
            return [f64::NAN; 4];
        }
        [
            self.range(),
            (sign * bp(self.close, self.open)).asinh(),
            (self.close * self.volume).ln_1p(),
            (sign * bp(self.close, old)).asinh(),
        ]
    }
}
#[derive(Clone, Copy, Default)]
struct Bin {
    end: i64,
    quotes: [Option<Top>; 2],
    trades: [Candle; 2],
}
#[derive(Default, Clone, Copy)]
struct Row {
    end: i64,
    mid: [f64; 2],
    close: [f64; 2],
    dev: Option<f64>,
}
fn bp(x: f64, y: f64) -> f64 {
    if x > 0. && y > 0. {
        1e4 * (x / y).ln()
    } else {
        f64::NAN
    }
}
fn sign(x: f64) -> f64 {
    if x == 0. {
        0.
    } else {
        x.signum()
    }
}
#[derive(Default, Clone, Copy)]
struct Response {
    xx: f64,
    xb: f64,
    xs: f64,
    n: f64,
}
impl Response {
    fn learn(&mut self, old: Row, new: Row, elapsed: i64) {
        let decay = (-(elapsed as f64) / 1500.).exp2();
        self.xx *= decay;
        self.xb *= decay;
        self.xs *= decay;
        self.n *= decay;
        let Some(x) = old.dev.filter(|x| x.abs() >= 3.) else {
            return;
        };
        let x = x.clamp(-15., 15.);
        let [b, s] = std::array::from_fn(|i| bp(new.mid[i], old.mid[i]).clamp(-50., 50.));
        if b.is_finite() && s.is_finite() {
            self.xx += x * x;
            self.xb += x * b;
            self.xs -= x * s;
            self.n += 1.;
        }
    }
}
/// 只有已闭合分钟能更新。n 是指数衰减后的有效分钟权重。
#[derive(Default, Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Estimate {
    pub end_us: i64,
    pub basis_bp: Option<f64>,
    pub gap_bp: Option<f64>,
    pub bn_closer: Option<f64>,
    pub historical_samples: u32,
    pub weight: f64,
    pub bn_reversion: Option<f64>,
    pub venue_reversion: Option<f64>,
}
impl Estimate {
    pub(super) fn signals(self, now: i64, x: f64) -> [f64; 2] {
        if self.end_us == 0 || now < self.end_us || now - self.end_us >= MIN + MAX_AGE {
            return [0.; 2];
        }
        // 只把同向偏离下的前一分钟统计当作条件变量。概率不能直接换算成 bp。
        let dislocation = self
            .bn_closer
            .filter(|_| x.abs() >= 3. && self.gap_bp.is_some_and(|g| g * x > 0.))
            .map_or(0., |p| x * (1. - 2. * p));
        let response = self
            .bn_reversion
            .zip(self.venue_reversion)
            .filter(|(b, s)| b + s > 0.)
            .map_or(0., |(b, s)| x * (b - s).clamp(-1., 1.));
        [dislocation, response]
    }
}
pub(super) struct Minutes {
    open: Option<i64>,
    model: Option<Calibration>,
    pending: [Bin; 2],
    rows: [Row; 30],
    current: Estimate,
    response: Response,
    start: i64,
}
impl Minutes {
    pub fn new(open: Option<i64>, model: Option<Calibration>) -> Self {
        Self {
            open,
            model,
            pending: Default::default(),
            rows: Default::default(),
            current: Default::default(),
            response: Default::default(),
            start: 0,
        }
    }
    pub fn reset(&mut self) {
        *self = Self::new(self.open, self.model.take());
    }
    pub fn calibrated(&self) -> bool {
        self.open.is_some() && self.model.is_some()
    }
    pub fn historical_samples(&self) -> u32 {
        self.model.as_ref().map_or(0, |c| c.samples)
    }
    fn bin(&mut self, t: i64) -> Option<&mut Bin> {
        let end = (t / MIN + 1) * MIN;
        if end <= self.current.end_us {
            return None;
        }
        if self.start == 0 {
            self.start = t
        }
        let b = &mut self.pending[(end / MIN % 2) as usize];
        if b.end > end {
            return None;
        }
        if b.end != end {
            *b = Bin {
                end,
                ..Default::default()
            }
        }
        Some(b)
    }
    pub fn trade(&mut self, i: usize, t: i64, p: f64, q: f64) {
        if let Some(b) = self.bin(t) {
            b.trades[i].add(t, p, q)
        }
    }
    pub fn quote(&mut self, i: usize, q: Top) {
        let t = q.source_us;
        if t % MIN >= MIN - 5_000_000 {
            if let Some(b) = self.bin(t) {
                b.quotes[i] = Some(q)
            }
        } else if self.start == 0 {
            self.start = t
        }
    }
    fn center(&self, end: i64, close: bool) -> Option<f64> {
        let mut values = [0.; 30];
        let mut n = 0;
        for r in &self.rows {
            if r.end < end - 30 * MIN || r.end >= end {
                continue;
            }
            let [a, b] = if close { r.close } else { r.mid };
            let gap = bp(b, a);
            if gap.is_finite() {
                values[n] = gap;
                n += 1;
            }
        }
        if n < 15 {
            return None;
        }
        values[..n].sort_unstable_by(f64::total_cmp);
        Some((values[(n - 1) / 2] + values[n / 2]) * 0.5)
    }
    fn previous(&self, end: i64) -> Row {
        let r = self.rows[(end / MIN).rem_euclid(30) as usize];
        if r.end == end {
            r
        } else {
            Row::default()
        }
    }
    pub fn flush(&mut self, now: i64) -> Estimate {
        let end = (now - MAX_AGE) / MIN * MIN;
        if end <= self.current.end_us || self.start == 0 || end < self.start {
            if self.open.is_some_and(|o| now >= o + 300 * MIN) {
                self.current.bn_closer = None;
            }
            return self.current;
        }
        if self
            .open
            .is_some_and(|o| self.current.end_us <= o && end > o)
        {
            self.rows = Default::default();
            self.response = Response::default();
        }
        let b = self.pending[(end / MIN % 2) as usize];
        // 冷启动的残缺 K 线不能冒充完整的一分钟。
        let b = if b.end == end && self.start <= end - MIN {
            b
        } else {
            Bin::default()
        };
        let mut r = Row {
            end,
            close: b.trades.map(|c| c.close),
            ..Default::default()
        };
        for (i, q) in b.quotes.iter().enumerate() {
            if let Some(q) = q.filter(|q| q.source_us < end && q.fresh(end, 5_000_000)) {
                r.mid[i] = q.mid()
            }
        }
        let center = self.center(end, false);
        let gap = bp(r.mid[1], r.mid[0]);
        r.dev = center.map(|c| gap - c).filter(|v| v.is_finite());
        let prev = self.previous(end - MIN);
        let elapsed = if self.current.end_us > 0 {
            (end - self.current.end_us) / MIN
        } else {
            1
        };
        self.response.learn(prev, r, elapsed);
        let fit = self.response;
        let ready = fit.n >= 10. && fit.xx > 0.;
        let prediction = self
            .open
            .filter(|&o| end > o && now < o + 300 * MIN)
            .zip(self.model.as_ref())
            .zip(r.dev.filter(|x| x.abs() >= 3.))
            .and_then(|((o, m), x)| {
                let hour = ((end - o - MIN) / (60 * MIN)) as usize;
                let [qb, qs] = [b.quotes[0]?, b.quotes[1]?];
                let [cb, cs] = r.close;
                let [mb, ms] = r.mid;
                let cg = bp(cs, cb);
                let cx = cg - self.center(end, true).unwrap_or(f64::NAN);
                let (d, s) = (sign(cx), sign(x));
                let [a, l] = b.trades;
                let old = self.previous(end - 5 * MIN).close;
                let [ar, ab, av, am] = a.features(d, old[0]);
                let [lr, lb, lv, lm] = l.features(d, old[1]);
                let age =
                    |q: Top| ((end - q.source_us.div_euclid(1000) * 1000) as f64 / 1000.).ln_1p();
                let f = [
                    cx.abs().asinh(),
                    (d * bp(cb, prev.close[0])).asinh(),
                    (d * bp(cs, prev.close[1])).asinh(),
                    (d * (cg - bp(prev.close[1], prev.close[0]))).asinh(),
                    ar - lr,
                    ar,
                    ab,
                    av,
                    am,
                    lr,
                    lb,
                    lv,
                    lm,
                    f64::from(cb > 0. && cs > 0.),
                    f64::from(cx.is_finite()),
                    x.abs().asinh(),
                    (s * cx).asinh(),
                    (s * bp(mb, prev.mid[0])).asinh(),
                    (s * bp(ms, prev.mid[1])).asinh(),
                    age(qb),
                    age(qs),
                    qb.spread_bp().ln_1p(),
                    qs.spread_bp().ln_1p(),
                    (s * bp(mb, cb)).asinh(),
                    (s * bp(ms, cs)).asinh(),
                    f64::from(s * gap < -1e-7),
                    s,
                ];
                let mut z = m.offsets[hour];
                for (k, u) in f.into_iter().enumerate() {
                    if u.is_finite() {
                        z += m.beta[k] * ((u - m.mean[k]) / m.scale[k]).clamp(-5., 5.)
                    }
                }
                z.is_finite().then(|| 1. / (1. + (-z).exp()))
            });
        self.rows[(end / MIN % 30) as usize] = r;
        self.current = Estimate {
            end_us: end,
            basis_bp: self.center(end + MIN, false),
            gap_bp: r.dev,
            bn_closer: prediction,
            historical_samples: self.historical_samples(),
            weight: fit.n,
            bn_reversion: ready.then(|| fit.xb / fit.xx),
            venue_reversion: ready.then(|| fit.xs / fit.xx),
        };
        self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fitted() -> Release {
        let params = || Parameters {
            mean: [0.; N],
            scale: [1.; N],
            beta: [0.; N],
            symbols: BTreeMap::from([(
                "AAA".into(),
                Intercept {
                    offsets: [0.; 5],
                    samples: 9,
                },
            )]),
        };
        Release {
            day: "2026-10-07".into(),
            history: std::array::from_fn(|i| format!("2026-09-{}", 21 + i)),
            columns: FEATURES.map(String::from),
            bitget: params(),
            gate: params(),
        }
    }
    #[test]
    fn release_rejects_wrong_day_future_history_or_swapped_features() {
        let mut r = fitted();
        assert!(r.validate("2026-10-07").is_ok());
        assert!(r.get("BBB", 0).is_none());
        assert!(r.validate("2026-10-08").is_err());
        r.history[9] = "2026-10-01".into();
        assert!(r.validate("2026-10-07").is_err());
        r.history[9] = "2026-09-29".into();
        assert!(r.validate("2026-10-07").is_err());
        let mut r = fitted();
        r.columns.swap(0, 1);
        assert!(r.validate("2026-10-07").is_err());
        let mut r = fitted();
        r.day = "2026-10-14".into();
        assert!(r.validate(&r.day).is_err());
    }
    #[test]
    fn sequence_and_response_use_only_closed_minutes() {
        let start = midnight("2026-10-07").unwrap() + 48_600_000_000;
        let mut m = Minutes::new(Some(start), fitted().get("AAA", 0));
        m.trade(0, start, 100., 1.);
        m.trade(0, start + 2000, 101., 1.);
        m.trade(0, start + 1000, 99., 1.);
        assert_eq!(m.flush(start + MIN + MAX_AGE - 1).end_us, start);
        m.flush(start + MIN + MAX_AGE);
        m.trade(0, start + 3000, 95., 1.);
        assert_eq!(m.previous(start + MIN).close, [101., 0.]);
        for i in 2..=18 {
            let end = start + i * MIN;
            for (k, mid) in [
                if i == 18 { 100.04 } else { 100. },
                if i >= 17 { 100.06 } else { 100. },
            ]
            .into_iter()
            .enumerate()
            {
                m.quote(
                    k,
                    Top {
                        source_us: end - 1_000,
                        bid: mid - 0.01,
                        ask: mid + 0.01,
                        bid_size: 1.,
                        ask_size: 1.,
                    },
                );
            }
            let a = m.flush(end + MAX_AGE);
            if i == 17 {
                assert_eq!(a.bn_closer, Some(0.5));
                assert_eq!(a.weight, 0.);
                assert_eq!(a.signals(end + MAX_AGE, 4.), [0.; 2]);
            } else if i == 18 {
                assert_eq!(a.weight, 1.);
                assert!(m.response.xb > 0. && m.response.xs == 0.);
                assert!(a.bn_reversion.is_none());
            } else {
                assert!(a.bn_closer.is_none());
            }
        }
        let e = Estimate {
            end_us: start + MIN,
            gap_bp: Some(4.),
            bn_closer: Some(0.75),
            bn_reversion: Some(0.25),
            venue_reversion: Some(0.75),
            ..Default::default()
        };
        assert_eq!(e.signals(start + MIN + 1, 4.), [-2., -2.]);
        assert_eq!(e.signals(start + MIN + 1, -4.), [0., 2.]);
        assert_eq!(e.signals(start + 2 * MIN + MAX_AGE, 4.), [0.; 2]);
        m.current.end_us = start + 299 * MIN;
        m.current.bn_closer = Some(0.8);
        assert!(m.flush(start + 300 * MIN).bn_closer.is_none());
        m.reset();
        assert!(m.calibrated() && m.current.end_us == 0);
    }
}
