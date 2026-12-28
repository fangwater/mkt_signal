//! 按首腿买/卖分别学习 Binance bid/ask 相对已知预测的残差。只有过去样本可作验证。
use crate::{fair_price::factor, window::Window, Counts, Scores, Top};
use serde::{Deserialize, Serialize};

const N: usize = 10;
const WARM: u64 = 256;
const HALF: f64 = 300_000_000.;
type Vector = [f64; N];
fn dot(x: &[f64], b: &[f64]) -> f64 {
    x.iter().zip(b).map(|(a, b)| a * b).sum()
}

#[derive(Default)]
struct Fit {
    g: [[f64; N]; N],
    cross: [Vector; 2],
    beta: Option<[Vector; 2]>,
    n: u64,
    last: i64,
}
impl Fit {
    fn update(&mut self, end: i64, x: Vector, y: [f64; 2]) {
        let w = (-((end - self.last) as f64) / HALF).exp2();
        self.last = end;
        self.n += 1;
        for i in 0..N {
            for j in 0..=i {
                self.g[i][j] = w * self.g[i][j] + x[i] * x[j]
            }
            for (v, out) in self.cross.iter_mut().zip(y) {
                v[i] = w * v[i] + x[i] * out.clamp(-10., 10.)
            }
        }
        // 每 16 个已成熟样本求解一次，两个方向共用 Cholesky 分解。
        if self.n >= WARM && self.n.is_multiple_of(16) {
            self.beta = factor(self.g, 0.025, 1.)
                .map(|a| {
                    self.cross.map(|mut v| {
                        for i in 0..N {
                            v[i] = (v[i] - dot(&a[i][..i], &v[..i])) / a[i][i]
                        }
                        for i in (0..N).rev() {
                            let u: f64 = (i + 1..N).map(|j| a[j][i] * v[j]).sum();
                            v[i] = (v[i] - u) / a[i][i];
                        }
                        v
                    })
                })
                .filter(|a| a.iter().flatten().all(|x| x.is_finite()));
        }
    }
}
/// 以首腿方向为索引，0 先买再卖给 Binance bid，1 先卖再买 Binance ask。正数为成本上升。
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Forecast {
    pub labels: u64,
    pub prior_checks: u64,
    pub reference_bp: [f64; 2],
    pub worse_bp: [f64; 2],
    pub common_bp: [f64; 2],
    pub flow_bp: [f64; 2],
    pub venue_bp: [f64; 2],
    pub validated: [bool; 2],
}
#[derive(Clone, Copy)]
struct Start {
    book: Top,
    reference: [f64; 2],
    prediction: Option<Forecast>,
    x: Vector,
    event: usize,
}
#[derive(Default, Clone, Copy)]
struct Check {
    n: u64,
    gain: [f64; 2],
    vs_static: [f64; 2],
}
impl Check {
    fn learn(&mut self, y: [f64; 2], pred: Forecast) {
        self.n += 1;
        for (i, a) in y.into_iter().enumerate() {
            let e = (a - pred.worse_bp[i]).abs();
            self.gain[i] = 0.995 * self.gain[i] + (a - pred.reference_bp[i]).abs() - e;
            self.vs_static[i] = 0.995 * self.vs_static[i] + a.abs() - e;
        }
    }
    fn valid(&self, i: usize) -> bool {
        self.n >= WARM && self.gain[i] > 0. && self.vs_static[i] > 0.
    }
}
#[derive(Serialize)]
pub struct RiskStats {
    pub horizon_ms: i64,
    pub counts: Counts,
    pub score: [Scores; 2],
    /// 互斥分组，依次为普通报价、Binance 调量、Bitget 调量、两所同时调量。
    pub by_rotation: [[Scores; 2]; 4],
    /// 历史起点出分时已通过本组两条基线的次数，记录分侧预测，不代表下单。
    pub qualified: [[u64; 2]; 4],
}
pub(super) struct Risk {
    horizon: i64,
    fit: Fit,
    pending: Window<Start>,
    next: i64,
    score: [Scores; 2],
    by_rotation: [[Scores; 2]; 4],
    qualified: [[u64; 2]; 4],
    check: [Check; 4],
}
pub(super) struct Observation {
    pub now: i64,
    pub stop: i64,
    pub book: Top,
    pub reference: [f64; 2],
    pub x: Vector,
    pub event: usize,
    pub new_event: bool,
    pub sample: bool,
}
impl Risk {
    pub fn new(ms: i64) -> Self {
        Self {
            horizon: ms * 1000,
            fit: Default::default(),
            pending: Window::new(256),
            next: 0,
            score: Default::default(),
            by_rotation: Default::default(),
            qualified: Default::default(),
            check: Default::default(),
        }
    }
    pub fn stats(&self) -> RiskStats {
        RiskStats {
            horizon_ms: self.horizon / 1000,
            counts: self.pending.counts(),
            score: self.score,
            by_rotation: self.by_rotation,
            qualified: self.qualified,
        }
    }
    pub fn reset(&mut self) {
        self.pending.reset();
        self.fit = Fit::default();
        self.next = 0;
        self.check = Default::default();
    }
    pub fn expire(&mut self, now: i64) {
        self.pending.expire(now);
        if self.fit.last > 0 && now - self.fit.last > 30_000_000 {
            self.reset()
        }
    }
    pub fn confirm(&mut self, prev: Option<Top>, watermark: i64) {
        self.pending.confirm(prev, watermark, |end, s, q| {
            let scale = 1e4 / s.book.mid();
            let y = [(s.book.bid - q.bid) * scale, (q.ask - s.book.ask) * scale];
            if !y.iter().all(|v| v.is_finite()) {
                return;
            }
            if let Some(d) = s.prediction {
                for (i, a) in y.into_iter().enumerate() {
                    self.score[i].record(a, d.reference_bp[i], d.worse_bp[i]);
                    self.by_rotation[s.event][i].record(a, d.reference_bp[i], d.worse_bp[i]);
                    self.qualified[s.event][i] += u64::from(d.validated[i]);
                }
                self.check[s.event].learn(y, d);
            }
            self.fit
                .update(end, s.x, [y[0] - s.reference[0], y[1] - s.reference[1]]);
        })
    }
    pub fn predict(&mut self, o: Observation) -> Option<Forecast> {
        let Observation {
            now,
            stop,
            book,
            reference,
            x,
            event,
            new_event,
            sample,
        } = o;
        let end = now + self.horizon;
        if end >= stop || !x.iter().chain(&reference).all(|v| v.is_finite()) {
            return None;
        }
        let prediction = self.fit.beta.as_ref().map(|b| {
            let common = std::array::from_fn(|i| dot(&b[i][..2], &x[..2]));
            let flow = std::array::from_fn(|i| dot(&b[i][6..], &x[6..]));
            let venue = std::array::from_fn(|i| dot(&b[i][2..6], &x[2..6]));
            let worse = std::array::from_fn(|i| {
                reference[i] + (common[i] + flow[i] + venue[i]).clamp(-10., 10.)
            });
            Forecast {
                labels: self.fit.n,
                prior_checks: self.check[event].n,
                reference_bp: reference,
                worse_bp: worse,
                common_bp: common,
                flow_bp: flow,
                venue_bp: venue,
                validated: std::array::from_fn(|i| self.check[event].valid(i)),
            }
        });
        // 事件与常规起点共用一份训练。卫星所的瞬时事件无需等待下一条 Binance 行情。
        if new_event || (sample && now >= self.next && event == 0) {
            self.pending.push(
                end,
                Start {
                    book,
                    reference,
                    prediction,
                    x,
                    event,
                },
            );
            self.next = now + 10_000;
        }
        prediction
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn quote(t: i64) -> Top {
        Top {
            source_us: t,
            bid: 99.99,
            ask: 100.01,
            bid_size: 10.,
            ask_size: 10.,
        }
    }
    #[test]
    fn executable_sides_are_distinct_and_learn_strictly_after_the_label() {
        let mut risk = Risk::new(16);
        let mut x = [0.; N];
        x[0] = 1.;
        let mut now = 1_000_000;
        for i in 0..=512 {
            let b = quote(now);
            let f = risk.predict(Observation {
                now,
                stop: i64::MAX,
                book: b,
                reference: [0.; 2],
                x,
                event: 0,
                new_event: false,
                sample: true,
            });
            assert_eq!(f.is_some(), i >= 256);
            if let Some(f) = f {
                assert!(f.worse_bp[0] > 0.9 && f.worse_bp[1] < -0.9);
                assert_eq!(f.validated, [i >= 512; 2]);
            }
            let end = now + 16_000;
            risk.confirm(Some(b), end);
            assert_eq!(risk.fit.n, i);
            risk.confirm(
                Some(Top {
                    bid: 99.98,
                    ask: 100.,
                    ..quote(end)
                }),
                end + 1,
            );
            assert_eq!(risk.fit.n, i + 1);
            now += 20_000;
        }
        assert!(risk.stats().score[0].online.absolute < 10.);
        assert!(!risk.check[1].valid(0));
        let event = risk
            .predict(Observation {
                now,
                stop: i64::MAX,
                book: quote(now),
                reference: [0.; 2],
                x,
                event: 2,
                new_event: true,
                sample: true,
            })
            .unwrap();
        assert_eq!((event.prior_checks, event.validated), (0, [false; 2]));
        assert_eq!(risk.stats().qualified[0], [1, 1]);
        risk.expire(now + 30_000_001);
        assert!(risk.fit.beta.is_none() && !risk.check[0].valid(0));
    }
}
