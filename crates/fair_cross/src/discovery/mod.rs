//! Venue Price Discovery 与可执行报价风险。共享单写者，所有历史缓冲均在启动时分配。
mod behavior;
mod minutes;
mod risk;
mod spectrum;
use crate::cross_section::History;
use crate::{fair_price::FairPrice, Counts, Inputs, Price, Scores, Top, Venue, MAX_AGE};
use anyhow::Result;
pub use behavior::Behavior;
use behavior::Flow;
use minutes::Minutes;
pub use minutes::{Estimate, Release};
use risk::Context;
pub use risk::{Confirmation, LocalStats, Regime};
pub use risk::{Forecast, RiskStats, SpectralForecast, SpectralStats};
use risk::{Observation, Risk};
use serde::{Deserialize, Serialize};
pub use spectrum::LocalSpectrum;
use spectrum::Spectrum;

#[derive(Clone, Copy, Debug, Serialize, serde::Deserialize)]
pub struct View {
    pub until_us: i64,
    pub minute: Estimate,
    pub deviation_bp: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_move_bp: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regime: Option<Regime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<Confirmation>,
    pub rx_16ms: Option<Forecast>,
    pub rx_100ms: Option<Forecast>,
}
#[derive(Clone, Copy, Debug, Serialize, serde::Deserialize)]
pub struct Snapshot {
    #[serde(default)]
    pub shared_bp: f64,
    pub at_us: i64,
    pub binance: Option<Behavior>,
    pub bitget: Option<Behavior>,
    pub bitget_16ms_bp: Option<f64>,
    pub bitget_100ms_bp: Option<f64>,
    /// Binance 的 33 ms 能量与净冲击，后接 50 / 53 ms 实部、虚部、模平方。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectrum: Option<[f64; 8]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub localized: Option<LocalSpectrum>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub us_move_bp: Option<f64>,
    pub pairs: [Option<View>; 2],
}
impl Snapshot {
    pub fn signals(&self, now: i64) -> [Option<Signal>; 2] {
        std::array::from_fn(|i| {
            let v = self.pairs[i]?;
            if self.at_us != now || v.until_us <= now {
                return None;
            }
            Some(Signal {
                shared_bp: self.shared_bp,
                at_us: self.at_us,
                until_us: v.until_us,
                bn_rotation: self.binance.map_or(0, |b| b.rotation),
                venue_rotation: if i == 0 {
                    self.bitget.map_or(0, |b| b.rotation)
                } else {
                    0
                },
                forecast: v.rx_100ms?,
            })
        })
    }
}
/// 订单只保留本次对冲估计的决策时刻、到期点和方向。明细在同一行情快照里。
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Signal {
    pub shared_bp: f64,
    pub at_us: i64,
    pub until_us: i64,
    pub bn_rotation: i8,
    pub venue_rotation: i8,
    pub forecast: Forecast,
}
#[derive(Clone, Copy, Debug, Serialize, serde::Deserialize)]
pub struct SpectralCost {
    pub prior_checks: u64,
    pub energy_worse_bp: f64,
    pub full_worse_bp: f64,
    pub validated: bool,
}
#[derive(Clone, Copy, Debug, Serialize, serde::Deserialize)]
pub struct WaitingCost {
    pub shared_cost_bp: f64,
    pub at_us: i64,
    pub until_us: i64,
    pub prior_checks: u64,
    pub reference_bp: f64,
    pub worse_bp: f64,
    pub common_bp: f64,
    pub flow_bp: f64,
    pub venue_bp: f64,
    pub validated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectral: Option<SpectralCost>,
    #[serde(default)]
    pub local_selected: bool,
    pub bn_rotation: i8,
    pub venue_rotation: i8,
}
impl Signal {
    pub fn cost(&self, now: i64, side: i8) -> Option<WaitingCost> {
        if !matches!(side, 1 | -1)
            || !(self.at_us..self.until_us).contains(&now)
            || self.at_us <= 0
            || self.until_us - self.at_us > 100_000
        {
            return None;
        }
        let i = usize::from(side < 0);
        let p = self.forecast;
        let validated = p.validated[i] && p.labels >= 256 && p.prior_checks >= 256;
        // 缺候选或候选数据不完整时，保留原预测的时效和审批结果。
        let project = |s: SpectralForecast| {
            (s.energy_worse_bp[i].is_finite() && s.full_worse_bp[i].is_finite()).then_some(
                SpectralCost {
                    prior_checks: s.prior_checks,
                    energy_worse_bp: s.energy_worse_bp[i],
                    full_worse_bp: s.full_worse_bp[i],
                    validated: validated
                        && s.validated[i]
                        && s.labels >= 256
                        && s.prior_checks >= 256,
                },
            )
        };
        // 全局和短窗是同一笔等待风险的竞争估计。每个方向最多选一套。
        let fixed = p.spectral.and_then(project);
        let local = p
            .localized
            .and_then(project)
            .filter(|s| s.validated && fixed.is_some());
        let spectral = local.or(fixed);
        [
            self.shared_bp,
            p.reference_bp[i],
            p.worse_bp[i],
            p.common_bp[i],
            p.flow_bp[i],
            p.venue_bp[i],
        ]
        .iter()
        .all(|x| x.is_finite())
        .then_some(WaitingCost {
            shared_cost_bp: -f64::from(side) * self.shared_bp,
            at_us: self.at_us,
            until_us: self.until_us,
            prior_checks: p.prior_checks,
            reference_bp: p.reference_bp[i],
            worse_bp: p.worse_bp[i],
            common_bp: p.common_bp[i],
            flow_bp: p.flow_bp[i],
            venue_bp: p.venue_bp[i],
            validated,
            spectral,
            local_selected: local.is_some(),
            bn_rotation: self.bn_rotation,
            venue_rotation: self.venue_rotation,
        })
    }
}
#[derive(Serialize)]
pub struct Stats {
    pub rotations: [u64; 2],
    pub late_prints: [u64; 2],
    pub bitget_micro: Option<[(Counts, Scores); 2]>,
    pub pairs: [Option<PairStats>; 2],
}
#[derive(Serialize)]
pub struct PairStats {
    pub calibrated: bool,
    pub historical_samples: u32,
    pub minutes: u64,
    pub probabilities: u64,
    pub rx: [RiskStats; 2],
}
struct Pair {
    history: History,
    bars: Minutes,
    heads: [Risk; 2],
    last_end: i64,
    minutes: u64,
    probabilities: u64,
}
impl Pair {
    fn reset(&mut self) {
        self.history.clear();
        self.bars.reset();
        for h in &mut self.heads {
            h.reset()
        }
    }
    fn stats(&self) -> PairStats {
        PairStats {
            calibrated: self.bars.calibrated(),
            historical_samples: self.bars.historical_samples(),
            minutes: self.minutes,
            probabilities: self.probabilities,
            rx: self.heads.each_ref().map(Risk::stats),
        }
    }
}
/// 复用 Binance 的在线 Ridge 求解器。Bitget 只输入本所 12 列，截面保留在 Binance。
struct Local {
    heads: [FairPrice; 2],
    prev: Option<Top>,
    at: i64,
    pred: [Option<f64>; 2],
}
impl Local {
    fn update(&mut self, now: i64, stop: i64, q: Top, local: Option<[f32; 12]>) {
        let x = local.and_then(|a| {
            let mut f = [0.; 14];
            f[..12].copy_from_slice(&a);
            Inputs::checked(&f).map(Inputs::vector)
        });
        self.pred = self.heads.each_mut().map(|h| {
            h.tick(now, stop, q, self.prev, x.as_ref())
                .map(|p| p.online_bp)
        });
        self.at = now;
        self.prev = Some(q);
    }
    fn current(&self, now: i64, k: usize) -> Option<f64> {
        self.pred[k].filter(|_| {
            (0..crate::FAIR_PRICE_MS[k] * 1000).contains(&(now - self.at))
                && self.prev.is_some_and(|q| q.fresh(now, MAX_AGE))
        })
    }
}
pub(crate) struct Engine {
    pairs: [Option<Pair>; 2],
    spectrum: Spectrum,
    flow: [Flow; 2],
    local: Option<Local>,
    new_event: [bool; 2],
    last_bn: Option<Top>,
    bn_changed: bool,
    market_changed: [bool; 2],
    anchor_at: i64,
}
impl Engine {
    pub fn new(
        legs: [bool; 2],
        asset: &str,
        open: Option<i64>,
        release: Option<&Release>,
    ) -> Result<Self> {
        let local = if legs[0] {
            Some(Local {
                heads: FairPrice::online()?,
                prev: None,
                at: 0,
                pred: [None; 2],
            })
        } else {
            None
        };
        Ok(Self {
            pairs: std::array::from_fn(|i| {
                legs[i].then(|| Pair {
                    history: History::new(512),
                    bars: Minutes::new(open, release.and_then(|r| r.get(asset, i))),
                    heads: crate::FAIR_PRICE_MS.map(Risk::new),
                    last_end: 0,
                    minutes: 0,
                    probabilities: 0,
                })
            }),
            flow: Default::default(),
            spectrum: Spectrum::new(),
            local,
            new_event: [false; 2],
            last_bn: None,
            bn_changed: false,
            market_changed: [false; 2],
            anchor_at: 0,
        })
    }
    pub fn stats(&self) -> Stats {
        Stats {
            rotations: self.flow.each_ref().map(|f| f.events),
            late_prints: self.flow.each_ref().map(|f| f.late),
            bitget_micro: self
                .local
                .as_ref()
                .map(|l| l.heads.each_ref().map(FairPrice::stats)),
            pairs: self.pairs.each_ref().map(|p| p.as_ref().map(Pair::stats)),
        }
    }
    pub fn reset_leg(&mut self, v: Venue) {
        if let Some(Some(p)) = self.pairs.get_mut(v as usize) {
            self.market_changed[v as usize] = false;
            p.reset()
        }
        if v == Venue::Bitget {
            if let Some(l) = &mut self.local {
                for h in &mut l.heads {
                    h.reset()
                }
                l.prev = None;
                l.at = 0;
                l.pred = [None; 2];
            }
            self.flow[1].reset();
            self.new_event[1] = false;
        }
    }
    pub fn reset_bn(&mut self) {
        self.flow[0].reset();
        self.spectrum.reset();
        self.last_bn = None;
        self.bn_changed = false;
        self.market_changed = [false; 2];
        self.new_event = [false; 2];
        self.anchor_at = 0;
    }
    pub fn expire(&mut self, now: i64) {
        for p in self.pairs.iter_mut().flatten() {
            for h in &mut p.heads {
                h.expire(now)
            }
        }
        if let Some(l) = &mut self.local {
            for h in &mut l.heads {
                h.expire(now)
            }
        }
    }
    pub fn trade(&mut self, v: Option<Venue>, t: i64, s: i8, p: f64, q: f64) {
        match v {
            None => {
                self.flow[0].trade(t, s, p, q);
                for pair in self.pairs.iter_mut().flatten() {
                    pair.bars.trade(0, t, p, q)
                }
            }
            Some(Venue::Spot) => (),
            Some(v) => {
                if let Some(pair) = &mut self.pairs[v as usize] {
                    pair.bars.trade(1, t, p, q)
                }
                if v == Venue::Bitget {
                    self.flow[1].trade(t, s, p, q)
                }
            }
        }
    }
    pub fn quote(&mut self, v: Venue, now: i64, stop: i64, q: Top, x: Option<[f32; 12]>) {
        if let Some(Some(pair)) = self.pairs.get_mut(v as usize) {
            pair.history.push(now, Some(q));
            pair.bars.quote(1, q)
        }
        if v == Venue::Bitget {
            self.new_event[1] = self.flow[1].quote(q);
            if let Some(l) = &mut self.local {
                l.update(now, stop, q, x)
            }
        }
        self.market_changed[v as usize] = true;
    }
    pub fn binance(&mut self, now: i64, bn: Top) {
        self.anchor_at = now;
        self.bn_changed = true;
        self.market_changed = [true; 2];
        self.new_event[0] = self.flow[0].quote(bn);
        self.spectrum.quote(bn);
        for p in self.pairs.iter_mut().flatten() {
            p.bars.quote(0, bn)
        }
    }
    pub fn project(&mut self, p: &Price, stop: i64) -> Snapshot {
        let now = p.decision_us;
        let bn = p.bn;
        // 共用这一刻已可见的 Binance 源序列，卫星所更新不重复计入增量。
        let spectrum = self.spectrum.features(now);
        let localized = self.spectrum.localized(now);
        let us_move_bp =
            p.us.and_then(|u| u.self_move_100ms_bp)
                .filter(|x| x.is_finite());
        let [binance, bitget] = self.flow.each_ref().map(|f| f.visible(now));
        let bg =
            std::array::from_fn::<_, 2, _>(|k| self.local.as_ref().and_then(|l| l.current(now, k)));
        let mut out = Snapshot {
            shared_bp: 0.,
            at_us: now,
            binance,
            bitget,
            bitget_100ms_bp: bg[0],
            bitget_16ms_bp: bg[1],
            spectrum,
            localized,
            us_move_bp,
            pairs: [None; 2],
        };
        let b = binance.unwrap_or_default();
        for (v, leg) in [p.bitget.as_ref(), p.gate.as_ref()].iter().enumerate() {
            let (Some(pair), Some(l)) = (&mut self.pairs[v], leg) else {
                continue;
            };
            let minute = pair.bars.flush(now);
            if minute.end_us > pair.last_end {
                pair.last_end = minute.end_us;
                pair.minutes += u64::from(minute.gap_bp.is_some());
                pair.probabilities += u64::from(minute.bn_closer.is_some());
            }
            let fresh = l
                .quote
                .filter(|q| q.fresh(now, MAX_AGE) && bn.fresh(now, MAX_AGE));
            let dev = fresh.and_then(|q| {
                let center = minute
                    .basis_bp
                    .or_else(|| l.slow_bp.map(|z| 1e4 * (z * 1e-4).ln_1p()))?;
                let g = 1e4 * (q.mid() / bn.mid()).ln() - center;
                g.is_finite().then_some(g)
            });
            let r = if v == 0 {
                bitget.unwrap_or_default()
            } else {
                Behavior::default()
            };
            let event = usize::from(b.rotation != 0) | (usize::from(r.rotation != 0) << 1);
            let new_event = (self.new_event[0] && b.rotation != 0)
                || (v == 0 && self.new_event[1] && r.rotation != 0);
            let venue_move_bp = fresh.and_then(|q| {
                let old = pair.history.at(now - 100_000, false)?;
                old.fresh(now - 100_000, MAX_AGE)
                    .then(|| (1e4 * (q.mid() / old.mid()).ln()).clamp(-25., 25.))
            });
            let context = localized.zip(spectrum).and_then(|(short, long)| {
                Context::new(
                    short,
                    long,
                    b.rotation,
                    r.rotation,
                    venue_move_bp,
                    us_move_bp,
                )
            });
            let mut preds = [None; 2];
            for (k, head) in pair.heads.iter_mut().enumerate() {
                head.expire(now);
                if let Some((d, g)) = [p.fair_price_100ms, p.fair_price_16ms][k].zip(dev) {
                    let gap = g.clamp(-15., 15.);
                    let [role, response] = minute.signals(now, gap);
                    let z = d.online_bp;
                    let reference = std::array::from_fn(|i| {
                        let extra = if k == 0 {
                            l.decision_fair.map_or(0., |a| a[i].spot_bp + a[i].us_bp)
                        } else {
                            0.
                        };
                        if i == 0 {
                            -(z + extra)
                        } else {
                            z + extra
                        }
                    });
                    let local = if v == 0 { bg[k].unwrap_or(0.) } else { 0. };
                    let rotation = |u: Behavior| f64::from(u.rotation) * (1. + u.strength.min(1.));
                    let x = [
                        1.,
                        z,
                        gap,
                        role,
                        response,
                        local,
                        b.pressure(),
                        r.pressure(),
                        rotation(b),
                        rotation(r),
                    ];
                    preds[k] = head.predict(Observation {
                        now,
                        stop,
                        book: bn,
                        reference,
                        x,
                        features: spectrum,
                        context,
                        event,
                        new_event,
                        sample: self.market_changed[v],
                    });
                }
                if self.bn_changed {
                    head.confirm(self.last_bn, bn.source_us)
                }
            }
            let mut until_us = (self.anchor_at + 100_000)
                .min(bn.source_us + MAX_AGE)
                .min(stop);
            if let Some(q) = fresh {
                until_us = until_us.min(q.source_us + MAX_AGE)
            }
            for u in [b, r] {
                if u.source_us > 0 {
                    until_us = until_us.min(u.source_us + 100_000)
                }
            }
            if v == 0 && bg[0].is_some() {
                if let Some(l) = &self.local {
                    until_us = until_us.min(l.at + 100_000)
                }
            }
            out.pairs[v] = Some(View {
                until_us,
                minute,
                deviation_bp: dev,
                venue_move_bp,
                regime: context.map(|c| c.regime),
                confirmation: context.map(|c| c.confirmation),
                rx_100ms: preds[0],
                rx_16ms: preds[1],
            });
        }
        if self.bn_changed {
            self.last_bn = Some(bn)
        }
        self.bn_changed = false;
        self.market_changed = [false; 2];
        self.new_event = [false; 2];
        out
    }
}
