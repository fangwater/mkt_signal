//! 报价价值、跨所同成压力与成交回报前的排队预测。冷端绑定后只读分格表。
use crate::{midnight, Top, DAY_US, MAX_AGE};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub day: String,
    pub days: Vec<String>,
    pub joint: [u64; 2],
    /// 单独核准，默认仅记录机会成本。仍须满足策略执行开关。
    #[serde(default)]
    pub apply_discovery: bool,
    pub cells: Vec<[f64; 6]>,
    pub fifo: Vec<[f64; 5]>,
    opens: Vec<i64>,
    ivp: Vec<Volume>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Volume {
    symbol: String,
    through_us: i64,
    trained_us: i64,
    beta: [f64; 4],
    gamma: [f64; 4],
    center: f64,
    values: Vec<Option<f64>>,
    proxy: bool,
}
pub struct Tables {
    profile: Profile,
    mapping: Vec<Option<usize>>,
    pub joint_probability: f64,
}
impl Profile {
    pub fn prepare(self, symbols: &[&str], start: i64) -> Result<Tables> {
        let day = midnight(&self.day)?;
        ensure!(
            day <= start
                && start - day < DAY_US
                && self.days.len() == 5
                && self.days.windows(2).all(|w| w[0] < w[1])
                && self.days.iter().all(|s| midnight(s).is_ok_and(|t| t < day))
                && self.joint[1] <= self.joint[0]
                && self.cells.len() == 576
                && self.fifo.len() == 96,
            "invalid action table date or dimensions"
        );
        let prob = |v: f64| (0.0..=1.0).contains(&v);
        for &[n, f, m, p, s, e] in &self.cells {
            ensure!(
                n >= 0.
                    && n.fract() == 0.
                    && prob(f)
                    && prob(p)
                    && prob(s)
                    && m.abs() <= 50.00001
                    && e.abs() <= 50.00001,
                "invalid fill or conditional loss"
            );
        }
        for &[n, p, mu, se, days] in &self.fifo {
            ensure!(
                n >= 0.
                    && n.fract() == 0.
                    && prob(p)
                    && mu.abs() <= 30.
                    && (0.0..=30.).contains(&se)
                    && days.fract() == 0.
                    && (0.0..=5.).contains(&days),
                "invalid FIFO prior"
            );
        }
        ensure!(
            self.opens.len() <= 2
                && self
                    .opens
                    .windows(2)
                    .all(|w| w[1] - w[0] >= 192 * 300_000_000)
                && self.opens.iter().all(|t| *t > day - DAY_US
                    && *t < day + DAY_US
                    && *t + 192 * 300_000_000 > day
                    && matches!((*t % DAY_US) / 1_000_000, 28800 | 32400)),
            "invalid IVP sessions"
        );
        for (i, p) in self.ivp.iter().enumerate() {
            ensure!(
                p.through_us > 0
                    && p.trained_us <= day
                    && p.trained_us >= 8 * DAY_US
                    && p.through_us <= p.trained_us - 8 * DAY_US
                    && p.values.len() == 192
                    && p.values[66..144].iter().all(Option::is_some)
                    && p.beta.iter().chain(&p.gamma).all(|x| x.abs() <= 1000.)
                    && p.center.abs() < 100.
                    && p.values.iter().flatten().all(|v| v.abs() <= 100.)
                    && !self.ivp[..i].iter().any(|q| q.symbol == p.symbol),
                "invalid IVP history"
            );
        }
        let mapping = symbols
            .iter()
            .map(|s| self.ivp.iter().position(|p| p.symbol == *s))
            .collect();
        let joint_probability = self.joint[1] as f64 / (self.joint[0] as f64 + 250.);
        Ok(Tables {
            profile: self,
            mapping,
            joint_probability,
        })
    }
}
#[derive(Clone, Copy, Serialize, Debug, Default)]
pub struct Factors {
    pub move10_bp: Option<f64>,
    pub move50_bp: Option<f64>,
    pub peer_bp: Option<f64>,
    pub peer_z: Option<f64>,
    pub ivp_bp: Option<f64>,
    pub proxy: bool,
}
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Value {
    pub cell: usize,
    pub support: u64,
    pub fraction: f64,
    pub markout_bp: f64,
    pub loss_bp: f64,
    pub joint_bp: f64,
    pub cover_bp: f64,
    pub edge_bp: f64,
    pub value_bp: f64,
    pub p40: f64,
    pub share: f64,
    pub erosion_bp: f64,
    pub risk_bp: f64,
    pub peer_cancel: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting: Option<crate::discovery::WaitingCost>,
    pub discovery_penalty_bp: f64,
    pub alternative_value_bp: f64,
    pub discovery_applied: bool,
}
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Ahead {
    pub cell: usize,
    pub queue: Fifo,
    pub support: u64,
    pub probability: f64,
    pub mean_bp: f64,
    pub error_bp: f64,
    pub days: u8,
    pub allow: bool,
}
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Sweep {
    pub cash_bp: f64,
    pub adjusted_bp: f64,
    pub local_bp: f64,
    pub threshold_bp: f64,
    pub value_bp: f64,
}
/// 同侧盘口已越过有效挂单价。记录可见时点和证据，不代替私报。
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Through {
    pub venue: usize,
    pub parent: u64,
    pub version: u32,
    pub order_price: f64,
    pub touch: f64,
    pub source_us: i64,
    pub visible_us: i64,
    pub print_us: Option<i64>,
    pub cancel_us: Option<i64>,
    pub remaining: u32,
    pub outcome: &'static str,
}
#[derive(Clone, Copy, Serialize, Debug, Default)]
pub struct Evidence {
    pub factors: Factors,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maker: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fifo: Option<Ahead>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub through: Option<Through>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sweep: Option<Sweep>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_decision: Option<u64>,
}
pub struct Candidate {
    pub venue: usize,
    pub side: i8,
    pub width_bp: f64,
    pub cover_bp: f64,
    pub queue_ratio: f64,
    pub margin_bp: f64,
    pub buffer_bp: f64,
    pub weight: f64,
    pub other_weight: f64,
    pub review: bool,
}
impl Tables {
    pub fn coverage(&self) -> (usize, usize, &str) {
        (
            self.mapping.iter().flatten().count(),
            self.profile.opens.len(),
            &self.profile.days[4],
        )
    }
    pub fn score(&self, f: Factors, c: Candidate) -> Option<Value> {
        self.revalue(f, c, None)
    }
    pub fn revalue(
        &self,
        f: Factors,
        c: Candidate,
        waiting: Option<crate::discovery::WaitingCost>,
    ) -> Option<Value> {
        if c.venue > 1
            || !matches!(c.side, -1 | 1)
            || !(c.weight > 0. && c.queue_ratio >= 0. && c.other_weight >= 0.)
        {
            return None;
        }
        let s = f64::from(c.side);
        let m = f
            .move10_bp
            .map_or(3, |r| usize::from(s * r >= -1.) + usize::from(s * r >= 1.));
        let e = [1.4, 3.4, 6.4].partition_point(|x| *x <= c.cover_bp);
        let w = [5., 20.].partition_point(|x| *x <= c.width_bp);
        let q = [1., 10.].partition_point(|x| *x <= c.queue_ratio);
        let cell = 288 * usize::from(c.review) + (((c.venue * 4 + e) * 4 + m) * 3 + w) * 3 + q;
        let [n, fraction, markout_bp, p40, share, erosion_bp] = self.profile.cells[cell];
        let joint_bp = 10. * self.joint_probability * c.other_weight;
        // 不用全所先验替代该格的损耗证据。样本稀疏时只展示估计，保留独立的同成压力。
        let loss_bp = if n >= 200. {
            (-markout_bp - c.buffer_bp).max(0.)
        } else {
            0.
        };
        let edge_bp = c.margin_bp + if c.review { 0.5 } else { 0. } - loss_bp - joint_bp;
        // 买入首腿关心未来可卖 bid，卖出首腿关心可买 ask。原预测、缓冲与历史损耗不能重复扣。
        let discovery_penalty_bp = waiting
            .filter(|w| w.validated && n >= 200.)
            .map_or(0., |w| {
                let ivp = -s * f.ivp_bp.unwrap_or_default();
                let reserved = (w.reference_bp + ivp + w.shared_cost_bp.max(0.)).max(0.)
                    + c.buffer_bp.max(0.)
                    + loss_bp;
                (w.worse_bp - reserved).max(0.)
            });
        let alternative_value_bp = c.weight * fraction * (edge_bp - discovery_penalty_bp);
        let discovery_applied = self.profile.apply_discovery && discovery_penalty_bp > 0.;
        let edge_bp = if discovery_applied {
            edge_bp - discovery_penalty_bp
        } else {
            edge_bp
        };
        let risk_bp = p40 * share * (erosion_bp - c.cover_bp).max(0.);
        let peer_cancel = c.review
            && n >= 200.
            && f.peer_z.is_some_and(|z| s * z <= -2.)
            && f.peer_bp.is_some_and(|b| s * b < 0.)
            && p40 >= 0.001
            && risk_bp >= 0.001;
        Some(Value {
            cell,
            support: n as u64,
            fraction,
            markout_bp,
            loss_bp,
            joint_bp,
            cover_bp: c.cover_bp,
            edge_bp,
            value_bp: c.weight * fraction * edge_bp,
            p40,
            share,
            erosion_bp,
            risk_bp,
            peer_cancel,
            waiting,
            discovery_penalty_bp,
            alternative_value_bp,
            discovery_applied,
        })
    }
    pub fn ahead(
        &self,
        v: usize,
        q: Fifo,
        parent: f64,
        depth: f64,
        adverse: bool,
    ) -> Option<Ahead> {
        if v > 1 || q.ahead > parent || q.traded <= 0. || !depth.is_finite() || depth <= 0. {
            return None;
        }
        let rank = 2 * usize::from(q.later) + usize::from(q.ahead > 1e-9);
        let cell = (((v * 4 + rank) * 3 + usize::from(depth > 2.) + usize::from(depth > 10.)) * 2
            + usize::from(q.traded + 1e-9 >= parent))
            * 2
            + usize::from(adverse);
        let [n, p, mu, se, days] = self.profile.fifo[cell];
        Some(Ahead {
            cell,
            queue: q,
            support: n as u64,
            probability: p,
            mean_bp: mu,
            error_bp: se,
            days: days as u8,
            allow: n >= 250. && p >= 0.02 && days >= 2. && mu > se,
        })
    }
    fn volume(&self, i: usize, now: i64, b: Top, terms: [f64; 2], r: f64) -> Option<(f64, bool)> {
        let profile = &self.profile;
        let p = &profile.ivp[(*self.mapping.get(i)?)?];
        let t = *profile
            .opens
            .iter()
            .find(|&&t| t <= now && now < t + 192 * 300_000_000 - 100_000)?;
        if b.source_us < t + 50_000 {
            return None;
        }
        let j = ((now - t) / 300_000_000) as usize;
        let z = p.values[j]? - p.center;
        let x = [
            (1e4 * (b.microprice() / b.mid() - 1.)).clamp(-10., 10.),
            terms[0].clamp(-5., 5.),
            terms[1].clamp(-5., 5.),
            r.clamp(-10., 10.),
        ];
        let pred = |a: f64| {
            (0..4)
                .map(|k| x[k] * (p.beta[k] + a * p.gamma[k]))
                .sum::<f64>()
                .clamp(-10., 10.)
        };
        Some((
            (pred(z) - pred(0.)).clamp(-1., 1.),
            p.proxy && !(66..144).contains(&j),
        ))
    }
}

/// 每个源毫秒只保留最后一个已经观测到的报价。固定容量，不分配也不等待另一条流。
pub struct History {
    history: [(i64, f64); 128],
    last: i64,
    idx: usize,
    n: usize,
    mean: f64,
    var: f64,
    count: u32,
    pending_peer: Option<f64>,
}
impl Default for History {
    fn default() -> Self {
        Self {
            history: [(0, 0.); 128],
            last: 0,
            idx: 0,
            n: 0,
            mean: 0.,
            var: 0.,
            count: 0,
            pending_peer: None,
        }
    }
}
impl History {
    pub fn observe(
        &mut self,
        table: &Tables,
        i: usize,
        now: i64,
        b: Top,
        terms: Option<[f64; 2]>,
    ) -> Factors {
        if !b.valid() || !b.fresh(now, MAX_AGE) || b.source_us < self.last {
            *self = Self::default();
            return Factors::default();
        }
        if b.source_us - self.last > MAX_AGE {
            self.n = 0;
            self.count = 0;
            self.pending_peer = None;
            self.mean = 0.;
            self.var = 0.;
        }
        // 仅源毫秒前进时，向截面分布提交上一毫秒最后一帧。
        // 同毫秒变价和卫星所复核都使用同一份历史均值与方差。
        if b.source_us / 1000 > self.last / 1000 {
            if let Some(peer) = self.pending_peer.take() {
                let alpha = 1. / f64::from(self.count.saturating_add(1).min(512));
                let d = peer - self.mean;
                self.mean += alpha * d;
                self.var = (1. - alpha) * (self.var + alpha * d * d);
                self.count = self.count.saturating_add(1);
            }
        }
        let ret = |ms: i64| {
            // 在源时钟上向后取最近一笔，禁止借用目标时距之后的报价。
            let age = ms * 1000;
            let mut lo = 0;
            let mut hi = self.n;
            while lo < hi {
                let k = (lo + hi) / 2;
                if self.history[(self.idx + 128 - k) % 128].0 > b.source_us - age {
                    lo = k + 1
                } else {
                    hi = k
                }
            }
            if lo == self.n {
                return None;
            }
            let (t, m) = self.history[(self.idx + 128 - lo) % 128];
            (b.source_us - t <= if ms == 50 { 100_000 } else { MAX_AGE + age })
                .then(|| 1e4 * (b.mid() / m - 1.))
        };
        let mut out = Factors {
            move10_bp: ret(10),
            move50_bp: ret(50),
            ..Default::default()
        };
        if self.n == 0 || self.last / 1000 != b.source_us / 1000 {
            self.idx = (self.idx + 1) % 128;
            self.n = (self.n + 1).min(128);
        }
        self.history[self.idx] = (b.source_us, b.mid());
        self.last = b.source_us;
        if let Some(a) = terms.filter(|a| a.iter().all(|v| v.is_finite())) {
            out.peer_bp = Some(a[1]);
            if self.count >= 256 && self.var > 1e-10 {
                out.peer_z = Some((a[1] - self.mean) / self.var.sqrt());
            }
            self.pending_peer = Some(a[1]);
            if let Some((delta, proxy)) = out.move50_bp.and_then(|r| table.volume(i, now, b, a, r))
            {
                out.ivp_bp = Some(delta);
                out.proxy = proxy;
            }
        }
        out
    }
}
/// FIFO 使用队尾先撤的保守上界。晚到的旧成交不重复扣除已反映到 BBO 的数量。
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Fifo {
    pub ahead: f64,
    pub traded: f64,
    pub later: bool,
    pub level_us: i64,
    pub trade_us: i64,
    pub seen: bool,
    pub ack_us: i64,
}
impl Fifo {
    pub fn join(b: Top, s: i8, t: i64) -> Self {
        Self {
            ahead: if s == 1 { b.bid_size } else { b.ask_size },
            traded: 0.,
            later: false,
            level_us: b.source_us,
            trade_us: 0,
            seen: false,
            ack_us: t,
        }
    }
    pub fn level(&mut self, t: i64, size: f64) -> bool {
        if t < self.level_us || t - self.level_us > MAX_AGE || !size.is_finite() || size <= 0. {
            return false;
        }
        self.ahead = self.ahead.min(size);
        self.level_us = t;
        true
    }
    pub fn print(&mut self, t: i64, size: f64) -> bool {
        if t <= self.ack_us
            || t <= self.level_us
            || t < self.trade_us
            || t - self.level_us > MAX_AGE
            || !size.is_finite()
            || size <= 0.
        {
            return false;
        }
        self.later |= self.trade_us > 0 && t / 1000 > self.trade_us / 1000;
        self.trade_us = t;
        self.ahead = (self.ahead - size).max(0.);
        self.traded += size;
        true
    }
}
