//! Per-symbol formulas shared by Top6 and S41.
use super::bars::{Bar, EPS};
use super::stats::{
    canonical, column_scale, cross_product, eigen_symmetric, rolling_mean, shrink, standardize,
    zscore_fill0,
};
use anyhow::{bail, Result};
use std::collections::HashMap;
use std::ops::Range;

const HISTORY_DAYS: usize = 30;
const MIN_HISTORY_ROWS: usize = 30;

fn ln_div_within(num: f64, den: f64, limit: f64) -> f64 {
    if num.is_finite() && den.is_finite() && num > 0.0 && den > 0.0 {
        (num / den).ln().clamp(-limit, limit)
    } else {
        f64::NAN
    }
}

fn ln_div(num: f64, den: f64) -> f64 {
    ln_div_within(num, den, 5.0)
}

/// `ln_div(f(bid), f(ask))`.
fn asymmetry(f: impl Fn(usize) -> f64) -> f64 {
    ln_div(f(0), f(1))
}

fn half_life(b: &Bar, s: usize) -> f64 {
    let x = &b.side[s];
    (x.all + EPS) / churn(b, s)
}

fn churn(b: &Bar, s: usize) -> f64 {
    0.5 * (b.side[s].add + b.side[s].sub) + EPS
}

fn count_half_life(b: &Bar, s: usize) -> f64 {
    let x = &b.side[s];
    (x.n + 1.0) / (0.5 * (x.add_count + x.sub_count) + 1.0)
}

/// Book features `Txx`, selected by their numeric identifier.
fn book_feature(b: &Bar, id: u32) -> Option<f64> {
    let side = |s: usize| &b.side[s];
    let tau = |s: usize| half_life(b, s);
    let stock = |s: usize| side(s).all + EPS;
    let average_add = |s: usize| side(s).add / (side(s).add_count + 1.0) + EPS;
    let average_sub = |s: usize| side(s).sub / (side(s).sub_count + 1.0) + EPS;
    Some(match id {
        1 => asymmetry(|s| stock(s) / (side(s).add + EPS)),
        2 => asymmetry(|s| stock(s) / (side(s).sub + EPS)),
        4 => asymmetry(|s| count_half_life(b, s)),
        5 => (ln_div_within(tau(0), tau(1), 50.0)
            - ln_div_within(count_half_life(b, 0), count_half_life(b, 1), 50.0))
        .clamp(-5.0, 5.0),
        6 => b.ltau_diff_med.clamp(-5.0, 5.0),
        7 => (side(0).ltau_q10 - side(1).ltau_q10).clamp(-5.0, 5.0),
        9 => asymmetry(|s| side(s).s1 / churn(b, s)),
        12 => asymmetry(|s| side(s).s4 / churn(b, s)),
        13 => book_feature(b, 12)? - book_feature(b, 9)?,
        15 | 16 => {
            let [x, y] = [0, 1].map(|s| {
                let stock = if id == 15 { side(s).s2 } else { side(s).gt50 };
                tau(s) * (stock + 1.0)
            });
            (x - y) / (x + y + EPS)
        }
        17 => asymmetry(|s| tau(s) / (side(s).i100 + 1e-3)),
        18 => asymmetry(|s| tau(s) / (side(s).i50 + 1e-3)),
        19 => {
            let [x, y] = [0, 1].map(|s| churn(b, s) * (side(s).i100 + 1e-3));
            ln_div(y, x)
        }
        21 => {
            let [x, y] = [0, 1].map(|s| (side(s).i100_q90 + 1e-3) * (side(s).gt50 + 1.0));
            ln_div(y, x)
        }
        23 => asymmetry(|s| tau(s) * (side(s).wall + 1.0) / (side(s).wall_bps + 1.0)),
        24 => asymmetry(|s| tau(s) * (side(s).hhi + 1e-4)),
        25 => {
            let [x, y] = [0, 1].map(|s| (side(s).max_gap + 1e-3) / tau(s));
            ln_div(y, x)
        }
        26 => asymmetry(|s| tau(s) / (side(s).com + 1.0)),
        27 => asymmetry(|s| (side(s).wall + 1.0) / stock(s)),
        28 => asymmetry(|s| average_add(s) * tau(s)),
        29 => asymmetry(|s| average_sub(s) / stock(s)),
        30 => asymmetry(|s| average_add(s) / stock(s)),
        32 => asymmetry(|s| churn(b, s) / (side(s).n + 1.0)),
        35 => ln_div(tau(0), tau(1)),
        39 => side(0).path - side(1).path,
        40 => ((side(0).dlog_all - side(0).dlog_n) - (side(1).dlog_all - side(1).dlog_n))
            .clamp(-3.0, 3.0),
        41 => ((side(0).s3 + 1.0) / (side(1).s3 + 1.0))
            .ln()
            .clamp(-5.0, 5.0),
        42 => b.imb12 - b.imb4,
        43 => (side(0).gt50 + side(1).gt50 + 2.0).ln(),
        44 => (0.5 * (tau(0) + tau(1)) + EPS).ln(),
        45 => ((side(1).churn_cv + 1e-3) / (side(0).churn_cv + 1e-3))
            .ln()
            .clamp(-5.0, 5.0),
        _ => return None,
    })
}

/// Trade-against-book ratios. Stocks and flows carry a one-unit offset here.
fn trade_ratio(b: &Bar, name: &str) -> f64 {
    // Bids are consumed by sells and asks by buys.
    let versus = |stock: &dyn Fn(usize) -> f64, flow: &dyn Fn(usize) -> f64| {
        ((stock(0) + 1.0) / flow(0) / ((stock(1) + 1.0) / flow(1))).ln()
    };
    let traded = |s: usize| b.side[1 - s].amount + 1.0;
    let quoted = |s: usize| 0.5 * (b.side[s].add + b.side[s].sub) + 1.0;
    let all = |s: usize| b.side[s].all;
    let gt50 = |s: usize| b.side[s].gt50;
    let near = |s: usize| b.side[s].s1;
    let far = |s: usize| b.side[s].s4;
    match name {
        "trade_all" => versus(&all, &traded),
        "trade_gt50" => versus(&gt50, &traded),
        "trade_large" => versus(&gt50, &|s| b.side[1 - s].large + 1.0),
        "trade_slope" => versus(&far, &traded) - versus(&near, &traded),
        "quote_all" => versus(&all, &quoted),
        "quote_slope" => versus(&far, &quoted) - versus(&near, &quoted),
        "add_size" => {
            let [x, y] = [0, 1].map(|s| {
                let side = &b.side[s];
                (side.add + 1.0) / (side.add_count + 1.0) / (side.gt50 + 1.0)
            });
            (x / y).ln()
        }
        _ => unreachable!("trade ratio {name}"),
    }
    .clamp(-5.0, 5.0)
}

fn activity(b: &Bar, name: &str) -> f64 {
    let [buy, sell] = &b.side;
    let deep = (buy.gt50 + 1.0) + (sell.gt50 + 1.0);
    let total = (buy.amount + 1.0) + (sell.amount + 1.0);
    let large = (buy.large + 1.0) + (sell.large + 1.0);
    match name {
        "total" => (total / deep).ln(),
        "large" => (large / deep).ln(),
        "large_share" => large / total,
        "slip" => ((buy.slip.max(0.05) + sell.slip.max(0.05))
            / ((buy.i100 + 1e-3) + (sell.i100 + 1e-3)))
            .ln(),
        _ => unreachable!("activity {name}"),
    }
}

/// Index range of every UTC day.
pub fn day_ranges(bars: &[Bar]) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    for (i, bar) in bars.iter().enumerate() {
        match out.last_mut() {
            Some(range) if bars[range.start].day == bar.day => range.end = i + 1,
            _ => out.push(i..i + 1),
        }
    }
    out
}

pub struct Features<'a> {
    bars: &'a [Bar],
    bars_per_day: usize,
    days: Vec<Range<usize>>,
    gates: HashMap<(&'static str, usize), Vec<f64>>,
    spectrum: Option<Vec<f64>>,
}

impl<'a> Features<'a> {
    pub fn new(bars: &'a [Bar], minutes: usize) -> Self {
        Self {
            bars,
            bars_per_day: 1440 / minutes,
            days: day_ranges(bars),
            gates: HashMap::new(),
            spectrum: None,
        }
    }

    /// Feature series rounded through f32, as the engines expect.
    pub fn series(&mut self, name: &str) -> Result<Vec<f64>> {
        Ok(self
            .raw(name)?
            .into_iter()
            .map(|v| {
                if v.is_finite() {
                    f64::from(v as f32)
                } else {
                    f64::NAN
                }
            })
            .collect())
    }

    fn raw(&mut self, name: &str) -> Result<Vec<f64>> {
        let tanh = |z: f64| 1.0 + 0.5 * (z / 1.5).tanh();
        let sigmoid = |z: f64| 1.0 / (1.0 + (-z.clamp(-5.0, 5.0)).exp());
        match name {
            "HLG_T17_Impact100_Adj_HL_Asym" => {
                let level = self.book(44)?;
                let z = zscore_fill0(&level, 14 * self.bars_per_day);
                return Ok(product(&self.book(17)?, &z, |z| {
                    1.0 + 0.55 * (z / 1.5).tanh()
                }));
            }
            "P38_V3_OrthRes_TermSlope" | "Q22_15m_V3_OrthRes_TermSlope" => {
                return self.orthogonal_term_slope()
            }
            "V3_16_Gate_CCA_x_T13" => {
                let cca = self.daily(|b, s| b.side[s].l20_logmean.to_vec());
                let z = zscore_fill0(&cca.0, 24 * 14);
                return Ok(product(&self.book(13)?, &z, tanh));
            }
            "M15_08_L20_CCA1_30d" => return Ok(self.daily(|b, s| b.side[s].l20.to_vec()).0),
            "G04_MultiInfo_L20_VEL"
            | "VEL_P16_L20_SpecEntropy_Asym"
            | "V3_17_Gate_HL_x_VEL_P16" => {
                if self.spectrum.is_none() {
                    let bid = self.book_pca(0, true);
                    let ask = self.book_pca(1, true);
                    self.spectrum = Some(bid.iter().zip(ask).map(|(b, a)| b - a).collect());
                }
                let p16 = self.spectrum.as_deref().unwrap();
                let vel = if name == "G04_MultiInfo_L20_VEL" {
                    velocity(
                        &p16.iter()
                            .map(|x| (-0.5 * x).clamp(-5.0, 5.0))
                            .collect::<Vec<_>>(),
                    )
                } else {
                    velocity(p16)
                };
                if name == "V3_17_Gate_HL_x_VEL_P16" {
                    return Ok(product(&vel, &zscore_fill0(&self.book(44)?, 336), tanh));
                }
                return Ok(vel);
            }
            "R10_5m_L20_ReconErr2_Asym" => {
                return Ok(self
                    .book_pca(0, false)
                    .into_iter()
                    .zip(self.book_pca(1, false))
                    .map(|(bid, ask)| ln_div(bid, ask))
                    .collect());
            }
            "DT01_TradeHL_All_Asym" => return Ok(self.ratio("trade_all")),
            "DT02_TradeHL_gt50_Asym" => return Ok(self.ratio("trade_gt50")),
            "DT03_TradeHL_Large_gt50_Asym" => return Ok(self.ratio("trade_large")),
            "DT08_Intra1m_TradeHL_Med_Asym" => {
                return Ok(self
                    .bars
                    .iter()
                    .map(|b| b.trade_hl_med.clamp(-5.0, 5.0))
                    .collect());
            }
            "DT26_TradeVol_Per_DeepStock" => {
                return Ok(self.bars.iter().map(|b| activity(b, "total")).collect());
            }
            "DT5_09_Asym_SweepFrac_Asym" => {
                return Ok(self
                    .bars
                    .iter()
                    .map(|b| {
                        let [bid, ask] = &b.side;
                        ((bid.amount + 1.0) / (ask.gt20 + 1.0)
                            - (ask.amount + 1.0) / (bid.gt20 + 1.0))
                            .clamp(-5.0, 5.0)
                    })
                    .collect());
            }
            "DT23_RealizedSlip_x_HL_Asym" => {
                return Ok(self
                    .bars
                    .iter()
                    .map(|b| {
                        (0.1 * (b.side[0].slip.max(0.0) - b.side[1].slip.max(0.0))
                            + 0.5 * trade_ratio(b, "quote_all"))
                        .clamp(-5.0, 5.0)
                    })
                    .collect())
            }
            "SG24_CalmGate_x_TradeHL_All" => {
                let z = self.gate("total", 14).to_vec();
                return Ok(product(&self.ratio("trade_all"), &z, |z| {
                    1.0 - 0.5 * (z / 1.5).tanh()
                }));
            }
            _ => {}
        }
        if let Some(id) = name
            .strip_prefix('T')
            .and_then(|rest| rest.split('_').next())
            .and_then(|id| id.parse().ok())
        {
            return self.book(id);
        }
        // DT5/DT15 and DD5/DD15 share formulas; only the bar width differs.
        let key = ["DT15_", "DT5_", "DD15_", "DD5_"]
            .iter()
            .find_map(|p| name.strip_prefix(p).map(|rest| (&p[..2], rest)));
        let ungated = match key {
            Some(("DT", "01_TradeHL_All_Asym")) => Some("trade_all"),
            Some(("DT", "02_TradeHL_gt50_Asym")) => Some("trade_gt50"),
            Some(("DT", "03_TradeHL_Large_gt50_Asym")) => Some("trade_large"),
            Some(("DT", "04_TradeHL_TermSlope")) => Some("trade_slope"),
            Some(("DT", "05_TradeHL_x_QuoteHL_Asym")) => {
                let (trade, quote) = (self.ratio("trade_all"), self.ratio("quote_all"));
                return Ok(trade
                    .iter()
                    .zip(&quote)
                    .map(|(t, q)| 0.5 * (t + q))
                    .collect());
            }
            _ => None,
        };
        if let Some(ratio) = ungated {
            return Ok(self.ratio(ratio));
        }
        let (ratio, gate, days, sigmoid_gate) = match key.map_or(name, |k| k.1) {
            "21_GateTot30_x_TradeHL_All" | "SG01_GateTot30_x_TradeHL_All" => {
                ("trade_all", "total", 30, false)
            }
            "22_GateTot14_x_TradeHL_gt50" | "SG02_GateTot14_x_TradeHL_gt50" => {
                ("trade_gt50", "total", 14, false)
            }
            "23_GateTot14_x_TradeHL_Large" | "SG03_GateTot14_x_TradeHL_Large" => {
                ("trade_large", "total", 14, false)
            }
            "24_GateTot14_x_TradeHL_Slope" => ("trade_slope", "total", 14, false),
            "25_GateLrg14_x_TradeHL_All" | "SG05_GateLrg14_x_TradeHL_All" => {
                ("trade_all", "large", 14, false)
            }
            "26_GateLrg14_x_TradeHL_Large" => ("trade_large", "large", 14, false),
            "SG06_GateLrg14_x_TradeHL_gt50" => ("trade_gt50", "large", 14, false),
            "27_GateLrgSh14_x_TradeHL_All" => ("trade_all", "large_share", 14, false),
            "28_GateTot14_x_QuoteHL_All" | "SG10_GateTot14_x_QuoteHL_All" => {
                ("quote_all", "total", 14, false)
            }
            "29_GateTot14_x_QuoteHL_Slope" => ("quote_slope", "total", 14, false),
            "30_GateTot14_x_AddSzRelStk" => ("add_size", "total", 14, false),
            "31_GateLrg14_x_AddSzRelStk" => ("add_size", "large", 14, false),
            "32_Gate_SweepVol_x_TradeHL" | "DT48_Gate_SweepVol_x_TradeHL" => {
                ("trade_all", "total", 14, false)
            }
            "33_GateSlip14_x_TradeHL_All" | "SG16_GateSlip14_x_TradeHL_All" => {
                ("trade_all", "slip", 14, false)
            }
            "35_SigTot14_x_TradeHL_All" => ("trade_all", "total", 14, true),
            "36_SigLrg14_x_TradeHL_All" => ("trade_all", "large", 14, true),
            "37_SigTot14_x_AddSzRelStk" | "SG23_SigTot14_x_AddSzRelStk" => {
                ("add_size", "total", 14, true)
            }
            "39_GateMI_x_TradeHL_All" => ("trade_all", "joint_mi", 14, false),
            "SG17_GateSlip14_x_QuoteHL_All" => ("quote_all", "slip", 14, false),
            "SG18_GateSlip14_x_AddSzRelStk" => ("add_size", "slip", 14, false),
            _ => bail!("unknown Perp feature {name}"),
        };
        let values = self.ratio(ratio);
        let z = self.gate(gate, days);
        Ok(if sigmoid_gate {
            product(&values, z, sigmoid)
        } else {
            product(&values, z, tanh)
        })
    }

    fn book(&self, id: u32) -> Result<Vec<f64>> {
        self.bars
            .iter()
            .map(|b| {
                book_feature(b, id)
                    .ok_or_else(|| anyhow::anyhow!("unknown Perp book feature T{id}"))
            })
            .collect()
    }

    fn ratio(&self, name: &str) -> Vec<f64> {
        self.bars.iter().map(|b| trade_ratio(b, name)).collect()
    }

    fn gate(&mut self, name: &'static str, days: usize) -> &[f64] {
        if !self.gates.contains_key(&(name, days)) {
            let values = if name == "joint_mi" {
                self.joint_information()
            } else {
                self.bars.iter().map(|b| activity(b, name)).collect()
            };
            let z = zscore_fill0(&values, days * self.bars_per_day);
            self.gates.insert((name, days), z);
        }
        &self.gates[&(name, days)]
    }

    /// Apply a statistic of the previous 30 days to every bar of the day.
    fn map_prior_days<T: Clone>(
        &self,
        missing: T,
        f: impl Fn(Range<usize>) -> T,
    ) -> impl Iterator<Item = (Range<usize>, T)> {
        let values: Vec<_> = self
            .days
            .iter()
            .enumerate()
            .map(|(i, day)| {
                let value = if i < HISTORY_DAYS {
                    missing.clone()
                } else {
                    f(self.days[i - HISTORY_DAYS].start..day.start)
                };
                (day.clone(), value)
            })
            .collect();
        values.into_iter()
    }

    /// Daily bid/ask canonical correlation and mutual information.
    fn daily(&self, columns: impl Fn(&Bar, usize) -> Vec<f64>) -> (Vec<f64>, Vec<f64>) {
        self.canonical_days(|b| columns(b, 0), |b| columns(b, 1))
    }

    fn canonical_days(
        &self,
        left: impl Fn(&Bar) -> Vec<f64>,
        right: impl Fn(&Bar) -> Vec<f64>,
    ) -> (Vec<f64>, Vec<f64>) {
        let a: Vec<Vec<f64>> = self.bars.iter().map(left).collect();
        let b: Vec<Vec<f64>> = self.bars.iter().map(right).collect();
        self.map_prior_days((f64::NAN, f64::NAN), |h| canonical(&a[h.clone()], &b[h]))
            .flat_map(|(day, value)| std::iter::repeat_n(value, day.len()))
            .unzip()
    }

    fn joint_information(&self) -> Vec<f64> {
        let side = |s: usize| {
            let depth = move |b: &Bar| {
                let x = &b.side[s];
                let churn = 0.5 * (x.add + x.sub) + 1.0;
                vec![
                    (x.s1 + 1.0).ln(),
                    (x.s3 + 1.0).ln(),
                    (x.s4 + 1.0).ln(),
                    (x.n + 1.0).ln(),
                    (x.i100 + 1e-3).ln(),
                    ((x.all + 1.0) / churn).ln(),
                ]
            };
            let flow = move |b: &Bar| {
                let (x, t) = (&b.side[s], &b.side[1 - s]);
                [t.amount, t.large, t.small, t.count, x.add, x.sub]
                    .map(|v| (v + 1.0).ln())
                    .to_vec()
            };
            self.canonical_days(depth, flow).1
        };
        let zero = |v: f64| if v.is_nan() { 0.0 } else { v };
        side(0)
            .into_iter()
            .zip(side(1))
            .map(|(b, a)| zero(b) + zero(a))
            .collect()
    }

    /// Train on the previous 30 complete UTC days. The hourly spectrum uses
    /// log(mean(notional)+1), while the 5m error uses mean(log1p(notional)).
    /// Both the eigenvalues and squared scores are invariant to PC signs.
    fn book_pca(&self, side: usize, entropy: bool) -> Vec<f64> {
        let rows: Vec<&[f64]> = self
            .bars
            .iter()
            .map(|bar| {
                let b = &bar.side[side];
                if entropy {
                    b.l20_logmean.as_slice()
                } else {
                    b.l20.as_slice()
                }
            })
            .collect();
        let k = rows[0].len();
        let mut out = vec![f64::NAN; rows.len()];
        for i in HISTORY_DAYS..self.days.len() {
            let today = self.days[i].clone();
            let history = &rows[self.days[i - HISTORY_DAYS].start..today.start];
            let finite: Vec<_> = history
                .iter()
                .copied()
                .filter(|r| r.iter().all(|v| v.is_finite()))
                .collect();
            if finite.len() < MIN_HISTORY_ROWS.max(k + 2) {
                continue;
            }
            let scale = column_scale(&finite);
            let z: Vec<_> = finite.iter().map(|r| standardize(r, &scale)).collect();
            let mut corr = cross_product(&z, &z);
            corr.iter_mut()
                .flatten()
                .for_each(|x| *x = x.clamp(-1.0, 1.0));
            let (values, vectors) = eigen_symmetric(shrink(corr));
            if entropy {
                let sum: f64 = values.iter().map(|x| x.max(1e-6)).sum();
                let h: f64 = values
                    .iter()
                    .map(|x| {
                        let p = x.max(1e-6) / sum;
                        -p * (p + 1e-12).ln()
                    })
                    .sum();
                out[today].fill(h);
            } else {
                let mut indices: Vec<_> = (0..k).collect();
                indices.sort_by(|&a, &b| values[b].total_cmp(&values[a]));
                for t in today {
                    let row = standardize(rows[t], &scale);
                    if !row.iter().all(|v| v.is_finite()) {
                        continue;
                    }
                    let residual: f64 = indices[2..]
                        .iter()
                        .map(|&j| {
                            let score: f64 = row.iter().zip(&vectors).map(|(x, w)| x * w[j]).sum();
                            score * score
                        })
                        .sum();
                    out[t] = residual.max(1e-8) / k as f64;
                }
            }
        }
        out
    }

    /// T13 after removing the first principal component of the prior 30 days.
    fn orthogonal_term_slope(&self) -> Result<Vec<f64>> {
        const COLUMNS: [u32; 16] = [35, 30, 13, 41, 17, 23, 39, 4, 5, 7, 19, 24, 27, 32, 40, 45];
        const TERM_SLOPE: usize = 2;
        let columns = COLUMNS
            .iter()
            .map(|id| self.book(*id))
            .collect::<Result<Vec<_>>>()?;
        let rows: Vec<Vec<f64>> = (0..self.bars.len())
            .map(|i| columns.iter().map(|c| c[i]).collect())
            .collect();
        let fitted = self.map_prior_days(None, |history| {
            let finite: Vec<&[f64]> = rows[history]
                .iter()
                .filter(|r| r.iter().all(|v| v.is_finite()))
                .map(Vec::as_slice)
                .collect();
            if finite.len() < MIN_HISTORY_ROWS {
                return None;
            }
            let scale = column_scale(&finite);
            let z: Vec<Vec<f64>> = finite.iter().map(|r| standardize(r, &scale)).collect();
            let mut correlation = cross_product(&z, &z);
            correlation
                .iter_mut()
                .flatten()
                .for_each(|v| *v = v.clamp(-1.0, 1.0));
            let (values, vectors) = eigen_symmetric(shrink(correlation));
            let first = (0..values.len()).max_by(|a, b| values[*a].total_cmp(&values[*b]))?;
            // The residual is unchanged by the component's sign.
            let loading: Vec<f64> = vectors.iter().map(|r| r[first]).collect();
            Some((scale, loading))
        });
        let mut out = vec![f64::NAN; rows.len()];
        for (day, fit) in fitted {
            let Some((scale, loading)) = fit else {
                continue;
            };
            for i in day {
                let z = standardize(&rows[i], &scale);
                let score: f64 = z.iter().zip(&loading).map(|(a, b)| a * b).sum();
                out[i] = z[TERM_SLOPE] - score * loading[TERM_SLOPE];
            }
        }
        Ok(out)
    }
}

fn velocity(x: &[f64]) -> Vec<f64> {
    rolling_mean(x, 6, 1)
        .into_iter()
        .zip(rolling_mean(x, 72, 18))
        .map(|(short, long)| short - long)
        .collect()
}

fn product(values: &[f64], z: &[f64], gate: impl Fn(f64) -> f64) -> Vec<f64> {
    values.iter().zip(z).map(|(v, z)| v * gate(*z)).collect()
}
