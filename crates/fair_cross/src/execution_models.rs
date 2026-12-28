//! 卫星 Maker 的执行模型。只在有候选或存续订单时求分，不修改 Binance FairPrice。
//! 盘前构造固定维度参数。每个标的只保留两所最近一次成熟的传导系数。
use crate::{decision::Test, midnight, Coefficients, Forecast, Top, DAY_US, HORIZONS, MAX_AGE};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

pub const WAIT_US: i64 = 5_000_000;
const BINS: [f64; 3] = [1.4, 3.4, 6.4];
// 不将单日的密集报价当作独立交易日。只用于离线对照。
const MIN_DAYS: u64 = 5;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub train_end: String,
    pub bitget: Parameters,
    pub gate: Parameters,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameters {
    pub horizon_ms: i64,
    pub gmm: Mixture,
    pub holding: Holding,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mixture {
    pub center: [f64; 5],
    pub scale: [f64; 5],
    pub mean: [[f64; 5]; 3],
    pub prior: [f64; 3],
    pub var: [[f64; 5]; 3],
    /// [价差档][隐状态][正覆盖、尾损、路径不完整]，其余为中性。
    pub rates: [[[f64; 3]; 3]; 4],
    pub count: [u64; 4],
    pub complete: [u64; 4],
    pub days: [u64; 4],
    pub net_bp: [[f64; 3]; 4],
    pub optimistic_bp: [[f64; 3]; 4],
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holding {
    pub tau_ms: f64,
    pub beta: f64,
    pub mean: [f64; 10],
    pub tail: [f64; 10],
}

pub struct Model {
    p: Parameters,
    log_weight: [f64; 3],
    precision: [[f64; 5]; 3],
    response: [f64; 4],
}
impl Profile {
    pub fn prepare(self, start_us: i64) -> Result<[Model; 2]> {
        ensure!(
            midnight(&self.train_end)? + DAY_US <= start_us,
            "training overlaps evaluation"
        );
        Ok([Model::new(self.bitget)?, Model::new(self.gate)?])
    }
}

#[derive(Clone, Copy, Default)]
pub struct Observation<'a> {
    pub basis_bp: Option<f64>,
    /// None 表示该事件不是抽样点。抽样点的空预测则明确清空旧系数。
    pub transmission: Option<&'a [Option<Forecast>]>,
}
#[derive(Default, Clone, Copy)]
pub struct State {
    basis_bp: Option<f64>,
    fit: Option<(i64, [Coefficients; 2])>,
}
impl State {
    pub fn update(&mut self, now: i64, horizon_ms: i64, input: Observation<'_>) {
        self.basis_bp = input.basis_bp.filter(|v| v.is_finite());
        if self.basis_bp.is_none() {
            self.fit = None;
        } else if let Some(samples) = input.transmission {
            self.fit = samples
                .iter()
                .flatten()
                .find(|s| s.horizon_ms == horizon_ms)
                .filter(|s| s.coherent == Some(true) && s.effective_n >= 256.)
                .and_then(|s| Some((now, [s.bid?.coefficients, s.ask?.coefficients])));
        }
    }
    fn predict(self, c: &Context, gap: f64) -> Option<Transmission> {
        let (at, coefficients) = self.fit?;
        let age = c.now_us.checked_sub(at)?;
        if !(0..50_000).contains(&age) {
            return None;
        }
        let bp = coefficients.map(|b| b.alpha - b.phi * gap + b.gamma * c.binance_bp);
        if !bp.iter().all(|x| x.is_finite()) || bp[0] - bp[1] >= 1e4 * (c.sat.ask / c.sat.bid).ln()
        {
            return None;
        }
        let i = usize::from(c.side < 0);
        Some(Transmission {
            age_us: age,
            touch_bp: bp[i],
            coefficients: coefficients[i],
        })
    }
}

pub struct Context {
    pub now_us: i64,
    pub side: i8,
    pub sat: Top,
    pub bn: Top,
    pub qty: f64,
    pub binance_bp: f64,
    pub test: Test,
    pub taker_bp: f64,
    /// 未来五秒内的两腿净收入，按反向减仓方向和 Binance mid 折算。
    pub funding_bp: Option<f64>,
    pub unwind: bool,
    pub may_defer: bool,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Transmission {
    pub age_us: i64,
    pub touch_bp: f64,
    pub coefficients: Coefficients,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Protection {
    pub bin: usize,
    pub support: u64,
    pub posterior: [f64; 3],
    pub cover: f64,
    pub tail: f64,
    pub incomplete: f64,
    pub complete: u64,
    pub days: u64,
    pub net_bp: Option<f64>,
    pub optimistic_bp: Option<f64>,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Waiting {
    pub response_50ms: f64,
    pub response_250ms: f64,
    pub response_1s: f64,
    pub response_5s: f64,
    pub recovery_bp: f64,
    pub opportunity_bp: f64,
    pub residual_bp: f64,
    pub tail_bp: f64,
    pub funding_bp: Option<f64>,
    pub value_bp: Option<f64>,
    pub may_defer: bool,
}
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Advice {
    Pass,
    AdverseTouch,
    PoorCoverage,
    DeferUnwind,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Score {
    pub qty: f64,
    pub horizon_ms: i64,
    pub gap_bp: Option<f64>,
    pub transmission: Option<Transmission>,
    pub protection: Option<Protection>,
    pub waiting: Option<Waiting>,
    pub advice: Advice,
    pub applied: bool,
}
impl Model {
    pub fn horizon_ms(&self) -> i64 {
        self.p.horizon_ms
    }
    fn new(p: Parameters) -> Result<Self> {
        let g = &p.gmm;
        let h = &p.holding;
        let finite = |x: &f64| x.is_finite() && x.abs() < 1e8;
        ensure!(
            HORIZONS.contains(&p.horizon_ms)
                && (0.1..=1e6).contains(&h.tau_ms)
                && (0.01..=1.).contains(&h.beta)
                && h.mean
                    .iter()
                    .chain(&h.tail)
                    .chain(&g.center)
                    .chain(g.mean.iter().flatten())
                    .all(finite),
            "invalid execution coefficients"
        );
        ensure!(
            g.scale
                .iter()
                .chain(g.var.iter().flatten())
                .all(|v| finite(v) && *v >= 1e-8)
                && g.prior.iter().all(|v| *v > 0. && *v <= 1.)
                && (g.prior.iter().sum::<f64>() - 1.).abs() < 1e-8
                && (0..4).all(|i| g.days[i] <= g.complete[i]
                    && g.complete[i] <= g.count[i]
                    && (0..3).all(|k| finite(&g.net_bp[i][k])
                        && finite(&g.optimistic_bp[i][k])
                        && g.optimistic_bp[i][k] >= g.net_bp[i][k]))
                && g.rates
                    .iter()
                    .flatten()
                    .all(|r| r.iter().all(|v| (0.0..=1.).contains(v))
                        && r.iter().sum::<f64>() <= 1. + 1e-9),
            "invalid GMM distribution"
        );
        let log_weight = std::array::from_fn(|k| {
            g.prior[k].ln() - 0.5 * g.var[k].iter().map(|v| v.ln()).sum::<f64>()
        });
        let precision = g.var.map(|row| row.map(|v| 0.5 / v));
        let response =
            [50., 250., 1000., 5000.].map(|ms| -(-(ms / h.tau_ms).powf(h.beta)).exp_m1());
        Ok(Self {
            p,
            log_weight,
            precision,
            response,
        })
    }
    fn protection(&self, edge: f64, x: [f64; 5]) -> Option<Protection> {
        let g = &self.p.gmm;
        let z: [f64; 5] = std::array::from_fn(|j| (x[j].ln_1p() - g.center[j]) / g.scale[j]);
        let mut ll = self.log_weight;
        for (k, v) in ll.iter_mut().enumerate() {
            for (j, &a) in z.iter().enumerate() {
                *v -= (a - g.mean[k][j]).powi(2) * self.precision[k][j];
            }
        }
        let top = ll.into_iter().fold(f64::NEG_INFINITY, f64::max);
        let w = ll.map(|v| (v - top).exp());
        let sum = w.iter().sum::<f64>();
        if !sum.is_finite() || sum <= 0. {
            return None;
        }
        let posterior = w.map(|v| v / sum);
        let bin = BINS.partition_point(|b| edge >= *b);
        let [cover, tail, incomplete] = std::array::from_fn(|i| {
            (0..3)
                .map(|k| posterior[k] * g.rates[bin][k][i])
                .sum::<f64>()
        });
        let support = g.count[bin];
        // 仅在完整 RX 路径上定义价差。按各状态可观察到该路径的概率重加权。
        let complete = g.complete[bin];
        let days = g.days[bin];
        let matched = |bp: [f64; 3]| {
            (days >= MIN_DAYS && 1. - incomplete > 1e-8).then(|| {
                (0..3)
                    .map(|k| posterior[k] * (1. - g.rates[bin][k][2]) * bp[k])
                    .sum::<f64>()
                    / (1. - incomplete)
            })
        };
        Some(Protection {
            bin,
            support,
            posterior,
            cover,
            tail,
            incomplete,
            complete,
            days,
            net_bp: matched(g.net_bp[bin]),
            optimistic_bp: matched(g.optimistic_bp[bin]),
        })
    }

    /// 未配完不等于尾损。KWW 只在已配平的反向报价中估计多等五秒的价值。
    pub fn score(&self, state: State, c: Context) -> Option<Score> {
        let (b, q) = (c.bn, c.sat);
        if ![b, q]
            .iter()
            .all(|x| x.valid() && x.fresh(c.now_us, MAX_AGE))
            || !matches!(c.side, 1 | -1)
            || !c.qty.is_finite()
            || c.qty <= 0.
            || !c.test.hedge_bp.is_finite()
            || !c.test.local_bp.is_finite()
        {
            return None;
        }
        let s = f64::from(c.side);
        let depth = |t: Top| if c.side > 0 { t.bid_size } else { t.ask_size };
        let age = |t: Top| (c.now_us - t.source_us) as f64 * 1e-3;
        let cover = depth(b) / c.qty;
        let gap_bp = state
            .basis_bp
            .map(|basis| 1e4 * (q.mid() / b.mid() - 1.) - basis)
            .filter(|v| v.is_finite());
        let transmission = gap_bp.and_then(|x| state.predict(&c, x));
        let protection = if c.unwind {
            None
        } else {
            self.protection(
                c.test.hedge_bp,
                [
                    q.spread_bp(),
                    b.spread_bp(),
                    cover,
                    age(b),
                    b.imbalance().abs() * b.spread_bp() * 0.5,
                ],
            )
        };
        let waiting = gap_bp.filter(|_| c.unwind).and_then(|gap| {
            let z = [
                1.,
                (s * gap).asinh(),
                q.spread_bp().ln_1p(),
                b.spread_bp().ln_1p(),
                s * b.imbalance(),
                s * q.imbalance(),
                age(b).ln_1p(),
                age(q).ln_1p(),
                cover.ln_1p(),
                (depth(q) / c.qty).ln_1p(),
            ];
            let dot = |w: &[f64; 10]| z.iter().zip(w).map(|(a, b)| a * b).sum::<f64>();
            let recovery_bp = s * gap * self.response[3];
            let t = c.test;
            let opportunity_bp = (s * 1e4 * (t.opposite - t.touch) - t.maker_bp * t.touch
                + c.taker_bp * t.opposite)
                / b.mid();
            let residual_bp = dot(&self.p.holding.mean);
            let tail_bp = dot(&self.p.holding.tail).max(0.);
            if ![recovery_bp, opportunity_bp, residual_bp, tail_bp]
                .iter()
                .all(|v| v.is_finite())
            {
                return None;
            }
            let value_bp = c
                .funding_bp
                .map(|f| recovery_bp - opportunity_bp + residual_bp - tail_bp + f)
                .filter(|v| v.is_finite());
            Some(Waiting {
                response_50ms: self.response[0],
                response_250ms: self.response[1],
                response_1s: self.response[2],
                response_5s: self.response[3],
                recovery_bp,
                opportunity_bp,
                residual_bp,
                tail_bp,
                funding_bp: c.funding_bp,
                value_bp,
                may_defer: c.may_defer,
            })
        });
        let advice = if c.unwind {
            if c.may_defer && waiting.and_then(|v| v.value_bp).is_some_and(|x| x > 0.) {
                Advice::DeferUnwind
            } else {
                Advice::Pass
            }
        } else if transmission.is_some_and(|v| {
            s * v.touch_bp < 0. && c.test.local_bp + s * v.touch_bp <= c.test.buffer_bp
        }) {
            Advice::AdverseTouch
        } else if protection
            .and_then(|p| p.optimistic_bp)
            .is_some_and(|x| x < 0.)
        {
            Advice::PoorCoverage
        } else {
            Advice::Pass
        };
        Some(Score {
            qty: c.qty,
            horizon_ms: self.horizon_ms(),
            gap_bp,
            transmission,
            protection,
            waiting,
            advice,
            applied: false,
        })
    }
}
