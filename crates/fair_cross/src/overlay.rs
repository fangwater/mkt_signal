//! 只读决策参考价。用已成熟的 100 ms 残差学习增量，保留原中心作对照。
use crate::{cross_section::Adjustment, window::Window, Prediction, Top};
use serde::Serialize;

const STEP: i64 = 100_000;
const MIN_SAMPLES: u32 = 256;
const HALF_LIFE: f64 = 1_800_000_000.;

#[derive(Debug, Copy, Clone, Serialize)]
pub struct Reference {
    /// 1 = 已去基差的 Spot，2 = 通过盘前及行情检查的美股有向增量。
    pub sources: u8,
    pub labels: u32,
    pub weights: Option<[f64; 2]>,
    pub spot_bp: f64,
    pub us_bp: f64,
    pub fair: f64,
}

#[derive(Default, Clone, Copy)]
struct Fit {
    n: u32,
    last: i64,
    g: [f64; 3],
    b: [f64; 2],
    beta: Option<[f64; 2]>,
}

impl Fit {
    fn add(&mut self, end: i64, x: [f64; 2], y: f64) {
        let decay = (-((end - self.last) as f64) / HALF_LIFE).exp2();
        if decay < 0.5 {
            *self = Self::default();
        }
        self.last = end;
        self.n = self.n.saturating_add(1);
        for (v, d) in self
            .g
            .iter_mut()
            .zip([x[0] * x[0], x[0] * x[1], x[1] * x[1]])
        {
            *v = *v * decay + d;
        }
        for (v, a) in self.b.iter_mut().zip(x) {
            *v = *v * decay + a * y.clamp(-10., 10.);
        }
        if self.n < MIN_SAMPLES {
            return;
        }
        // 正则化防止同一个冲击在两个来源间重复放大。零变化列自然取得零权重。
        let [a, b, c] = self.g;
        let (aa, cc) = (a * 1.025 + 1., c * 1.025 + 1.);
        let det = aa * cc - b * b;
        let beta = [
            (cc * self.b[0] - b * self.b[1]) / det,
            (aa * self.b[1] - b * self.b[0]) / det,
        ];
        self.beta = (det > 0. && beta.iter().all(|v| v.is_finite()))
            .then(|| beta.map(|v| v.clamp(-1., 1.)));
    }
}
#[derive(Clone, Copy)]
struct Sample {
    mid: f64,
    predicted: f64,
    inputs: [(u8, [f64; 2]); 2],
}
type Candidate = (Prediction, f64, Option<f64>, [Option<Adjustment>; 2]);
pub(crate) struct Overlay {
    // 买卖两侧分开。单源不可继承双源估计，避免缺路时把另一列误当零值。
    fits: [[Fit; 4]; 2],
    window: Window<Sample>,
    next: i64,
}
impl Overlay {
    pub(crate) fn new() -> Self {
        Self {
            fits: Default::default(),
            window: Window::new(32),
            next: 0,
        }
    }
    pub(crate) fn reset(&mut self) {
        self.fits = Default::default();
        self.window.reset();
        self.next = 0;
    }
    /// 先出分，再让严格超过终点的 Binance 源时间确认标签。
    pub(crate) fn tick(
        &mut self,
        now: i64,
        book: Top,
        prev: Option<Top>,
        candidate: Option<Candidate>,
        origin: bool,
    ) -> Option<[Reference; 2]> {
        self.window.expire(now);
        let result = candidate.and_then(|(d, base, spot, us)| {
            let inputs = std::array::from_fn(|i| {
                let a = us[i].filter(|a| a.status == "active").map(|a| {
                    if i == 0 {
                        a.us_adjustment_bp
                    } else {
                        -a.us_adjustment_bp
                    }
                });
                let mask = u8::from(spot.is_some()) + 2 * u8::from(a.is_some());
                (
                    mask,
                    [
                        spot.unwrap_or_default(),
                        a.unwrap_or_default().clamp(-25., 25.),
                    ],
                )
            });
            if inputs.iter().all(|(m, _)| *m == 0) {
                return None;
            }
            if origin && now >= self.next {
                self.next = now + STEP;
                self.window.push(
                    now + STEP,
                    Sample {
                        mid: book.mid(),
                        predicted: d.online_bp,
                        inputs,
                    },
                );
            }
            Some(std::array::from_fn(|i| {
                let (sources, x) = inputs[i];
                let fit = self.fits[i][sources as usize];
                let weights = fit.beta.filter(|_| now - fit.last <= HALF_LIFE as i64);
                let w = weights.unwrap_or_default();
                let (s, u) = (x[0] * w[0], x[1] * w[1]);
                let scale = 10. / (s + u).abs().max(10.);
                let (spot_bp, us_bp) = (s * scale, u * scale);
                Reference {
                    sources,
                    labels: fit.n,
                    weights,
                    spot_bp,
                    us_bp,
                    fair: base + book.mid() * 1e-4 * (spot_bp + us_bp),
                }
            }))
        });
        if !origin {
            return result;
        }
        self.window.confirm(prev, book.source_us, |end, p, q| {
            let residual = 1e4 * (q.mid() / p.mid).ln() - p.predicted;
            for (i, (mask, x)) in p.inputs.into_iter().enumerate() {
                if mask != 0 {
                    self.fits[i][mask as usize].add(end, x, residual);
                }
            }
        });
        result
    }
}
