//! 分所对冲报价预测，mid / bid / ask 独立回归，永远不加回 FairPrice。
use crate::{
    window::{Counts, Scores, Window},
    Top,
};
use serde::{Deserialize, Serialize};

pub const HORIZONS: [i64; 7] = [5, 10, 16, 50, 100, 500, 1000];

#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Coefficients {
    pub alpha: f64,
    pub phi: f64,
    pub gamma: f64,
}
impl Coefficients {
    fn predict(self, x: f64, z: f64) -> f64 {
        self.alpha + self.phi * x + self.gamma * z
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Touch {
    pub price: f64,
    pub online_bp: f64,
    pub reversion_only_bp: f64,
    pub coefficients: Coefficients,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Forecast {
    pub horizon_ms: i64,
    pub gap_bp: f64,
    pub mid: Option<Touch>,
    pub bid: Option<Touch>,
    pub ask: Option<Touch>,
    pub coherent: Option<bool>,
    pub effective_n: f64,
}
#[derive(Default)]
struct Ridge {
    w: f64,
    w2: f64,
    x: f64,
    z: f64,
    y: f64,
    xx: f64,
    zz: f64,
    xz: f64,
    xy: f64,
    zy: f64,
    fit: Option<(Coefficients, Coefficients)>,
}
impl Ridge {
    fn effective_n(&self) -> f64 {
        if self.w2 > 0. {
            self.w * self.w / self.w2
        } else {
            0.
        }
    }
    fn learn(&mut self, decay: f64, x: f64, z: f64, y: f64) {
        self.w = self.w * decay + 1.;
        self.w2 = self.w2 * decay * decay + 1.;
        let (dx, dz, dy) = (x - self.x, z - self.z, y.clamp(-50., 50.) - self.y);
        self.x += dx / self.w;
        self.z += dz / self.w;
        self.y += dy / self.w;
        self.xx = decay * self.xx + dx * (x - self.x);
        self.zz = decay * self.zz + dz * (z - self.z);
        self.xz = decay * self.xz + dx * (z - self.z);
        self.xy = decay * self.xy + dx * dy * (1. - 1. / self.w);
        self.zy = decay * self.zy + dz * dy * (1. - 1. / self.w);
        self.fit = None;
        if self.effective_n() < 256.
            || self.xx.min(self.zz) < self.w * 0.0001
            || self.xz.abs() >= 0.995 * (self.xx * self.zz).sqrt()
        {
            return;
        }
        let (a, b) = (self.xx + 0.03 * self.w, self.zz + 0.03 * self.w);
        let d = a * b - self.xz * self.xz;
        let phi = (b * self.xy - self.xz * self.zy) / d;
        let gamma = (a * self.zy - self.xz * self.xy) / d;
        self.fit = Some((
            Coefficients {
                alpha: self.y - phi * self.x - gamma * self.z,
                phi,
                gamma,
            },
            Coefficients {
                alpha: self.y - self.xy / a * self.x,
                phi: self.xy / a,
                gamma: 0.,
            },
        ));
    }
    fn predict(&self, visible: f64, x: f64, z: f64) -> Option<Touch> {
        let (coefficients, mr) = self.fit?;
        let online_bp = coefficients.predict(x, z);
        let price = visible * (online_bp * 1e-4).exp();
        (price.is_finite() && price > 0.).then_some(Touch {
            price,
            online_bp,
            reversion_only_bp: mr.predict(x, z),
            coefficients,
        })
    }
}
struct Sample {
    visible: [f64; 3],
    x: f64,
    z: f64,
    pred: [Option<Touch>; 3],
}
pub(crate) struct Horizon {
    h: i64,
    window: Window<Sample>,
    models: [Ridge; 3],
    scores: [Scores; 3],
    last: Option<(i64, i64)>,
    pairs: u64,
    crossed: u64,
}
#[derive(Serialize)]
pub struct VenueStats {
    pub horizon_ms: i64,
    pub counts: Counts,
    pub pairs: u64,
    pub crossed: u64,
    pub mid: Scores,
    pub bid: Scores,
    pub ask: Scores,
}
impl Horizon {
    pub fn new(h: i64) -> Self {
        Self {
            h,
            window: Window::new(64),
            models: Default::default(),
            scores: Default::default(),
            last: None,
            pairs: 0,
            crossed: 0,
        }
    }
    pub fn stats(&self) -> VenueStats {
        VenueStats {
            horizon_ms: self.h,
            counts: self.window.counts(),
            pairs: self.pairs,
            crossed: self.crossed,
            mid: self.scores[0],
            bid: self.scores[1],
            ask: self.scores[2],
        }
    }
    pub fn reset(&mut self) {
        self.window.reset();
        self.last = None;
        self.models = Default::default();
    }
    pub fn expire(&mut self, now: i64) {
        self.window.expire(now);
        if self.last.is_some_and(|(_, t)| now - t > 30_000_000) {
            self.reset();
        }
    }
    pub fn confirm(&mut self, prev: Option<Top>, current: Top, now: i64) {
        self.expire(now);
        self.window
            .confirm(prev, current.source_us, |end, s, target| {
                let decay = self
                    .last
                    .map_or(0., |(t, _)| (-((end - t) as f64) / 300_000_000.).exp2());
                self.last = Some((end, now));
                for (i, p) in target.prices().into_iter().enumerate() {
                    let y = 1e4 * (p / s.visible[i]).ln();
                    if let Some(d) = s.pred[i] {
                        self.scores[i].record(y, d.reversion_only_bp, d.online_bp);
                    }
                    self.models[i].learn(decay, s.x, s.z, y);
                }
            });
    }
    pub fn sample(&mut self, now: i64, stop: i64, book: Top, x: f64, z: f64) -> Option<Forecast> {
        let end = now + self.h * 1000;
        self.expire(now);
        if end >= stop {
            return None;
        }
        let visible = book.prices();
        let pred = std::array::from_fn(|i| self.models[i].predict(visible[i], x, z));
        let [mid, bid, ask] = pred;
        let coherent = bid.zip(ask).map(|(b, a)| b.price < a.price);
        if let Some(ok) = coherent {
            self.pairs += 1;
            self.crossed += u64::from(!ok);
        }
        self.window.push(
            end,
            Sample {
                visible,
                x,
                z,
                pred,
            },
        );
        Some(Forecast {
            horizon_ms: self.h,
            gap_bp: x,
            mid,
            bid,
            ask,
            coherent,
            effective_n: self.models[0].effective_n(),
        })
    }
}
