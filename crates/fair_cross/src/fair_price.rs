//! fair_price 是 Binance 联合定价模型。micro_trend 与 cross_section 共同预测未来 mid。
//! 两段基准单独记录，只有成熟的标签能更新在线模型。
use crate::{
    window::{Counts, Scores, Window},
    Top, DAY_US,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const COLUMNS: [&str; 14] = [
    "imbalance",
    "cube",
    "micro_bps",
    "imb_pulse",
    "ofi8",
    "ofi32",
    "mid8",
    "mid32",
    "net_trades",
    "micro_move",
    "fast_pulse",
    "spread_imb",
    "peer_imbalance",
    "peer_move",
];
pub const FAIR_PRICE_MS: [i64; 2] = [100, 16];
pub const ONLINE_MIN_LABELS: u64 = 256;
const HALF_LIFE_US: f64 = 1_800_000_000.;
type Vector = [f64; 14];
type Matrix = [Vector; 14];

#[derive(Deserialize)]
pub struct Prior {
    pub version: String,
    pub status: String,
    pub clock: String,
    pub day: String,
    pub symbol: String,
    pub instrument: String,
    pub peers: BTreeMap<String, i8>,
    pub history: Vec<String>,
    pub columns: Vec<String>,
    pub primary_ms: i64,
    pub horizons_ms: [i64; 2],
    pub half_life_ms: i64,
    pub start_ms: i64,
    pub stop_ms: i64,
    pub available_ms: i64,
    pub historical_fixture: bool,
    pub gram: Matrix,
    pub cross: [[f64; 2]; 14],
}
#[derive(Deserialize, Clone)]
pub struct Baseline {
    pub symbol: String,
    pub day: String,
    pub status: String,
    pub horizon: String,
    pub peers: BTreeMap<String, i8>,
    pub history: Vec<String>,
    #[serde(rename = "beta_L")]
    pub local: [f64; 12],
    #[serde(rename = "beta_P")]
    pub peer: [f64; 2],
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct BasePrice {
    pub microprice: f64,
    pub micro_trend_bp: f64,
    pub cross_section_bp: f64,
    pub fair: f64,
}
impl Baseline {
    pub(crate) fn price(&self, book: Top, x: &Vector) -> BasePrice {
        let microprice = book.microprice();
        let local_bp = dot(&self.local, &x[..12]).clamp(-5., 5.);
        let peer_bp = dot(&self.peer, &x[12..]).clamp(-5., 5.);
        BasePrice {
            microprice,
            micro_trend_bp: local_bp,
            cross_section_bp: peer_bp,
            fair: microprice * (1. + (local_bp + peer_bp) * 1e-4),
        }
    }
}
fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}
fn valid_history(history: &[String], day: &str) -> bool {
    history.len() == 5
        && history.windows(2).all(|d| d[0] < d[1])
        && history
            .iter()
            .all(|d| d.as_str() < day && crate::midnight(d).is_ok())
}
impl Prior {
    pub(crate) fn check(
        &self,
        day: &str,
        asset: &str,
        instrument: &str,
        peers: &BTreeMap<String, i8>,
        replay: bool,
        base: Option<&Baseline>,
    ) -> Result<()> {
        let start = crate::midnight(day)? / 1000;
        let end = start + DAY_US / 1000;
        // 沿用研究端先验的文件标识，因子列序和模型系数保持不变。
        ensure!(
            self.version == "direct14-decision-v1"
                && self.status == "shadow"
                && self.clock == "decision_to_source"
                && self.primary_ms == 100
                && self.horizons_ms == FAIR_PRICE_MS
                && self.half_life_ms == 1_800_000
                && self.columns == COLUMNS
                && (replay || !self.historical_fixture),
            "wrong fair_price release or historical fixture on IPC"
        );
        ensure!(
            self.day == day
                && valid_history(&self.history, day)
                && self.symbol == asset
                && self.instrument == instrument
                && self.peers == *peers
                && start <= self.start_ms
                && self.start_ms < self.stop_ms
                && self.stop_ms <= end
                && (start..self.stop_ms).contains(&self.available_ms),
            "fair_price session, history, instrument or peers mismatch"
        );
        ensure!(
            self.gram
                .iter()
                .flatten()
                .chain(self.cross.iter().flatten())
                .all(|v| v.is_finite())
                && (0..14).any(|i| self.gram[i][i] > 0.)
                && (0..14)
                    .all(|i| (0..14).all(|j| (self.gram[i][j] - self.gram[j][i]).abs() <= 1e-8)),
            "invalid prior moments"
        );
        // Test positive semidefiniteness separately from the penalised system.
        factor(self.gram, 0., 1e-6).context("indefinite Gram matrix")?;
        if let Some(z) = base {
            z.check(day, asset, peers)?;
        }
        Ok(())
    }
}
impl Baseline {
    pub(crate) fn check(&self, day: &str, asset: &str, peers: &BTreeMap<String, i8>) -> Result<()> {
        let z = self;
        ensure!(
            z.symbol == asset
                && z.day == day
                && z.peers == *peers
                && z.status == "shadow"
                && z.horizon == "u16"
                && valid_history(&z.history, day)
                && z.local.iter().chain(&z.peer).all(|b| b.is_finite()),
            "incompatible two-stage baseline"
        );
        Ok(())
    }
}

// Fixed-size Cholesky; the diagonal penalty is proportional to each column's sum of squares.
pub(crate) fn factor<const N: usize>(
    mut g: [[f64; N]; N],
    ridge: f64,
    jitter: f64,
) -> Option<[[f64; N]; N]> {
    for i in 0..N {
        g[i][i] += ridge * g[i][i].max(1e-6) + jitter;
        for j in 0..=i {
            let a = g[i][j] - dot(&g[i][..j], &g[j][..j]);
            g[i][j] = if i == j {
                if !a.is_finite() || a <= 0. {
                    return None;
                }
                a.sqrt()
            } else {
                a / g[j][j]
            };
        }
    }
    Some(g)
}
#[derive(Clone, Copy)]
struct Moments {
    g: Matrix,
    b: Vector,
}
impl Moments {
    fn solve(&self) -> Option<Vector> {
        let a = factor(self.g, 0.025, 0.)?;
        let mut v = self.b;
        for i in 0..14 {
            v[i] = (v[i] - dot(&a[i][..i], &v[..i])) / a[i][i];
        }
        for i in (0..14).rev() {
            let d: f64 = (i + 1..14).map(|j| a[j][i] * v[j]).sum();
            v[i] = (v[i] - d) / a[i][i];
        }
        v.iter().all(|x| x.is_finite()).then_some(v)
    }
    fn add(&mut self, x: &Vector, y: f64, decay: f64) {
        for i in 0..14 {
            self.b[i] = self.b[i] * decay + x[i] * y.clamp(-10., 10.);
            for j in 0..=i {
                self.g[i][j] = self.g[i][j] * decay + x[i] * x[j];
            }
        }
    }
}
#[derive(Debug, Serialize, Clone, Copy)]
pub struct Prediction {
    pub horizon_ms: i64,
    pub fixed_bp: f64,
    pub online_bp: f64,
    pub fair: f64,
    pub labels_used: u64,
}
struct Pending {
    source_ms: i64,
    mid: f64,
    x: Vector,
    d: Prediction,
}

pub(crate) struct FairPrice {
    horizon: i64,
    prior: Moments,
    cold_start: bool,
    online: Moments,
    fixed: Vector,
    beta: Vector,
    window: Window<Pending>,
    updated: Option<i64>,
    dirty: bool,
    learned: u64,
    scores: Scores,
}
impl FairPrice {
    pub fn new(p: &Prior, k: usize) -> Result<Self> {
        let prior = Moments {
            g: p.gram,
            b: p.cross.map(|v| v[k]),
        };
        Self::from_moments(prior, k)
    }
    fn from_moments(prior: Moments, k: usize) -> Result<Self> {
        let fixed = prior.solve().context("invalid fair_price fit")?;
        Ok(Self {
            horizon: FAIR_PRICE_MS[k],
            prior,
            cold_start: false,
            online: prior,
            fixed,
            beta: fixed,
            window: Window::new(2304),
            updated: None,
            dirty: false,
            learned: 0,
            scores: Scores::default(),
        })
    }
    /// 当日在线模式从空矩阵启动，与五日先验互斥。两个时距分别等待成熟样本。
    pub fn online() -> Result<[Self; 2]> {
        let empty = Moments {
            g: [[0.; 14]; 14],
            b: [0.; 14],
        };
        let mut heads = [Self::from_moments(empty, 0)?, Self::from_moments(empty, 1)?];
        for head in &mut heads {
            head.cold_start = true;
        }
        Ok(heads)
    }
    pub fn reset(&mut self) {
        self.online = self.prior;
        self.beta = self.fixed;
        self.dirty = false;
        self.learned = 0;
        self.updated = None;
        self.window.reset();
    }
    pub fn expire(&mut self, now: i64) {
        self.window.expire(now);
    }
    pub fn stats(&self) -> (Counts, Scores) {
        (self.window.counts(), self.scores)
    }
    pub fn coefficients(&self) -> Vector {
        self.beta
    }
    pub fn contributions(&self, x: Vector) -> Vector {
        std::array::from_fn(|i| self.beta[i] * x[i])
    }
    pub fn tick(
        &mut self,
        now: i64,
        stop: i64,
        book: Top,
        prev: Option<Top>,
        x: Option<&Vector>,
    ) -> Option<Prediction> {
        let end = now + self.horizon * 1000;
        self.window.expire(now);
        let source_ms = book.source_us / 1000;
        if prev.is_some_and(|b| b.source_us / 1000 == source_ms) {
            // 报价到达即出分。同毫秒末帧替换未成熟的样本，终点从本帧到达算起。
            self.window.withdraw_last(|p| p.source_ms == source_ms);
        }
        let pred = if let Some(x) = x.filter(|_| end < stop) {
            if self.dirty {
                self.beta = self.online.solve()?;
                self.dirty = false;
            }
            self.updated.get_or_insert(now);
            let online_bp = dot(x, &self.beta).clamp(-10., 10.);
            let d = Prediction {
                horizon_ms: self.horizon,
                fixed_bp: dot(x, &self.fixed).clamp(-10., 10.),
                online_bp,
                fair: book.mid() * (1. + online_bp * 1e-4),
                labels_used: self.learned,
            };
            self.window.push(
                end,
                Pending {
                    source_ms,
                    mid: book.mid(),
                    x: *x,
                    d,
                },
            );
            Some(d)
        } else {
            None
        };
        // Predict first. A newly matured observation affects the following prediction.
        self.window.confirm(prev, book.source_us, |_, p, q| {
            let y = 1e4 * (q.mid() / p.mid).ln();
            if !self.cold_start || p.d.labels_used >= ONLINE_MIN_LABELS {
                self.scores.record(y, p.d.fixed_bp, p.d.online_bp);
            }
            let decay = self
                .updated
                .map_or(1., |last| (-((now - last) as f64) / HALF_LIFE_US).exp2());
            self.updated = Some(now);
            self.online.add(&p.x, y, decay);
            self.learned += 1;
            self.dirty = true;
        });
        pred.filter(|d| !self.cold_start || d.labels_used >= ONLINE_MIN_LABELS)
    }
}

/// 仅限独立 Shadow 核对。没有五日先验的当日冷启动，不生成可发布的 Prior。
/// 输入是同标的按可见时刻排序的 Binance 更新。先预测再处理成熟标签。
pub struct IntradayShadow {
    heads: [FairPrice; 2],
    last: Option<Top>,
    now: i64,
    start: i64,
    stop: i64,
}
impl IntradayShadow {
    pub fn new(day: &str) -> Result<Self> {
        let start = crate::midnight(day)?;
        Ok(Self {
            heads: FairPrice::online()?,
            last: None,
            now: 0,
            start,
            stop: start + DAY_US,
        })
    }
    pub fn update(
        &mut self,
        now: i64,
        top: Top,
        inputs: Option<crate::Inputs>,
    ) -> Result<[Option<Prediction>; 2]> {
        self.mark(now, top, inputs, false)
    }
    /// 同源毫秒的新序号须由回放端核实。普通 update 仍拒绝重复行。
    pub fn mark(
        &mut self,
        now: i64,
        top: Top,
        inputs: Option<crate::Inputs>,
        revision: bool,
    ) -> Result<[Option<Prediction>; 2]> {
        ensure!(
            (self.start..self.stop).contains(&now)
                && now >= self.now
                && top.valid()
                && top.source_us <= now
                && self.last.map_or(!revision, |q| if revision {
                    q.source_us == top.source_us
                } else {
                    q.source_us < top.source_us
                }),
            "out of order or invalid shadow quote"
        );
        let x = inputs
            .filter(|_| top.fresh(now, crate::MAX_AGE))
            .map(crate::Inputs::vector);
        let scores = self
            .heads
            .each_mut()
            .map(|m| m.tick(now, self.stop, top, self.last, x.as_ref()));
        self.now = now;
        self.last = Some(top);
        Ok(scores)
    }
    pub fn terms(&self, input: crate::Inputs) -> [f64; 14] {
        self.heads[0].contributions(input.vector())
    }
}
