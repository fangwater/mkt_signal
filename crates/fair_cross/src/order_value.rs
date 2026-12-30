//! 报价价值、跨所同成压力与成交回报前的排队预测。冷端绑定后只读分格表。
use crate::{midnight, sizing::PreHedgeSize, Top, DAY_US, MAX_AGE};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum FifoDepthRule {
    HeadroomV1,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub day: String,
    pub days: Vec<String>,
    pub joint: [u64; 2],
    /// 单独核准，默认仅记录机会成本。仍须满足策略执行开关。
    #[serde(default)]
    pub apply_discovery: bool,
    /// 仅允许在原对冲风险之上额外收紧新增库存的 Maker 估值。
    #[serde(default)]
    pub apply_spectrum: bool,
    pub cells: Vec<[f64; 6]>,
    pub fifo: Vec<[f64; 5]>,
    /// 校准样本实际采用的可吃深度比例。未记录或与组合不符时禁止 FIFO 预挂。
    #[serde(default)]
    pub fifo_depth_fraction: Option<f64>,
    /// 旧表的第一个深度档只覆盖恰好两倍的可执行单，不能直接复用。
    #[serde(default)]
    fifo_depth_rule: Option<FifoDepthRule>,
    /// 仅用首次接近之后的状态迁移样本校准。缺表只复核父单，不新增预挂。
    #[serde(default)]
    pub fifo_progress: Option<Vec<[f64; 5]>>,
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
            !self.apply_spectrum || self.apply_discovery,
            "spectrum requires applied discovery"
        );
        ensure!(
            day <= start
                && start - day < DAY_US
                && self.days.len() == 5
                && self.days.windows(2).all(|w| w[0] < w[1])
                && self.days.iter().all(|s| midnight(s).is_ok_and(|t| t < day))
                && self.joint[1] <= self.joint[0]
                && self.cells.len() == 576
                && self.fifo.len() == 96
                && self.fifo_depth_fraction.is_none_or(|f| f > 0. && f <= 1.)
                && self.fifo_progress.as_ref().is_none_or(|v| v.len() == 96),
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
        for &[n, p, mu, se, days] in self.fifo.iter().chain(self.fifo_progress.iter().flatten()) {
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
    pub spectrum_penalty_bp: f64,
    pub spectrum_value_bp: f64,
    pub spectrum_applied: bool,
}
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Ahead {
    pub cell: usize,
    pub size: PreHedgeSize,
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
        let (discovery_penalty_bp, spectrum_penalty_bp) = waiting
            .filter(|w| w.validated && n >= 200.)
            .map_or((0., 0.), |w| {
                let ivp = -s * f.ivp_bp.unwrap_or_default();
                let reserved = (w.reference_bp + ivp + w.shared_cost_bp.max(0.)).max(0.)
                    + c.buffer_bp.max(0.)
                    + loss_bp;
                let base = (w.worse_bp - reserved).max(0.);
                // 两个预测都含全部成本，频谱只能补扣比原模型多出的未覆盖部分。
                let extra = w
                    .spectral
                    .filter(|s| s.validated && s.prior_checks >= 256 && s.full_worse_bp.is_finite())
                    .map_or(0., |s| {
                        ((s.full_worse_bp - reserved).max(0.) - base).max(0.)
                    });
                (base, extra)
            });
        let alternative_value_bp = c.weight * fraction * (edge_bp - discovery_penalty_bp);
        let spectrum_value_bp =
            c.weight * fraction * (edge_bp - discovery_penalty_bp - spectrum_penalty_bp);
        let discovery_applied = self.profile.apply_discovery && discovery_penalty_bp > 0.;
        let spectrum_applied = self.profile.apply_spectrum && spectrum_penalty_bp > 0.;
        let edge_bp = if discovery_applied {
            edge_bp - discovery_penalty_bp
        } else {
            edge_bp
        };
        let edge_bp = if spectrum_applied {
            edge_bp - spectrum_penalty_bp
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
            spectrum_penalty_bp,
            spectrum_value_bp,
            spectrum_applied,
        })
    }
    pub fn ahead(
        &self,
        v: usize,
        q: Fifo,
        parent: f64,
        size: PreHedgeSize,
        adverse: bool,
    ) -> Option<Ahead> {
        if self.profile.fifo_depth_rule != Some(FifoDepthRule::HeadroomV1)
            || self.profile.fifo_depth_fraction != Some(size.depth_fraction)
            || v > 1
            || !parent.is_finite()
            || parent <= 0.
            || !q.ahead.is_finite()
            || q.ahead < 0.
            || q.ahead > parent
            || !q.traded.is_finite()
            || q.traded <= 0.
        {
            return None;
        }
        // 第一档为预算已用尽，包含不足下一原生步长的零头。
        let depth_bin = if size.has_depth_headroom() {
            1 + usize::from(size.depth_ratio > 10.)
        } else {
            0
        };
        let rank = 2 * usize::from(q.later) + usize::from(q.ahead > 1e-9);
        let cell = (((v * 4 + rank) * 3 + depth_bin) * 2 + usize::from(q.traded + 1e-9 >= parent))
            * 2
            + usize::from(adverse);
        let table = if q.progress {
            self.profile.fifo_progress.as_ref()?
        } else {
            &self.profile.fifo
        };
        let [n, p, mu, se, days] = table[cell];
        Some(Ahead {
            cell,
            size,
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
    /// 同价反向逐笔中，扣完当时估计的队前量后还剩多少。仅为公开流证据。
    pub past_front: f64,
    pub later: bool,
    pub level_us: i64,
    pub trade_us: i64,
    /// 首次进入之后的复核必须走独立样本表。
    pub progress: bool,
    #[serde(skip)]
    last_state: u8,
    #[serde(skip)]
    fill_state: u8,
    /// 交易所 New 事件时间、用来估计队前量的盘口时间及该档显示量。
    pub entry_us: i64,
    pub anchor_us: i64,
    pub initial_ahead: f64,
    /// 本地首次知道该订单版本已经生效的时间。
    pub ack_us: i64,
}
impl Fifo {
    pub fn join(b: Top, s: i8, t: i64) -> Self {
        Self::at_entry(
            b.source_us,
            if s == 1 { b.bid_size } else { b.ask_size },
            t,
            t,
        )
    }
    pub(crate) fn at_entry(source: i64, size: f64, entry_us: i64, ack_us: i64) -> Self {
        Self {
            ahead: size,
            traded: 0.,
            past_front: 0.,
            later: false,
            level_us: source,
            trade_us: 0,
            progress: false,
            last_state: 0,
            fill_state: 0,
            entry_us,
            anchor_us: source,
            initial_ahead: size,
            ack_us,
        }
    }
    fn state(&self, parent: f64) -> Option<u8> {
        if !(parent.is_finite() && parent > 0. && self.traded > 0. && self.ahead <= parent) {
            return None;
        }
        Some(
            1 | (u8::from(self.ahead <= 1e-9) << 1)
                | (u8::from(self.traded + 1e-9 >= parent) << 2)
                | (u8::from(self.later) << 3),
        )
    }
    /// 父单单独记状态。恰好吃完队前量后，同毫秒的下一笔也能推进预测。
    /// 每版本最多五次，不能占用或增加动作层的复核机会。
    pub fn fill_checkpoint(&mut self, parent: f64) -> Option<crate::queue::Checkpoint> {
        use crate::queue::{Checkpoint, Position};
        let state = self.state(parent)? | (u8::from(self.past_front > 1e-9) << 4);
        if state & !self.fill_state == 0 {
            return None;
        }
        let progress = self.fill_state != 0;
        self.fill_state |= state;
        let position = if self.ahead > 1e-9 {
            Position::Ahead
        } else if self.past_front > 1e-9 {
            Position::PastFront
        } else {
            Position::AtFront
        };
        Some(Checkpoint { progress, position })
    }
    /// 仅在接受新的同价反向逐笔时调用。三个条件都单调，每版本至多四次动作复核。
    pub fn checkpoint(&mut self, parent: f64) -> bool {
        let Some(state) = self.state(parent) else {
            return false;
        };
        if state & !self.last_state == 0 {
            return false;
        }
        self.progress = self.last_state != 0;
        self.last_state |= state;
        true
    }
    pub fn level(&mut self, t: i64, size: f64) -> bool {
        if t < self.level_us || t - self.level_us > MAX_AGE || !size.is_finite() || size <= 0. {
            return false;
        }
        if t < self.entry_us {
            // 私报比行情先到。仍在入队前的同价补量排在我们前面。
            // 若逐笔先于该盘口送达，按已见逐笔重算一次，不能再次扣量。
            self.initial_ahead = size;
            self.anchor_us = t;
            self.ahead = (size - self.traded).max(0.);
            self.past_front = (self.traded - size).max(0.);
        } else {
            self.ahead = self.ahead.min(size);
        }
        self.level_us = t;
        true
    }
    pub fn print(&mut self, t: i64, size: f64) -> bool {
        if t <= self.entry_us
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
        // 显示量减少只收紧队前上界。恰好吃完队前量时，past_front 仍为零。
        self.past_front += (size - self.ahead).max(0.);
        self.ahead = (self.ahead - size).max(0.);
        self.traded += size;
        true
    }
}
