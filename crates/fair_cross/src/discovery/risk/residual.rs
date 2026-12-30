//! 三个模型必须共享同一决策起点、执行侧和成熟标签。只学习原预测当时没解释的部分。
use super::{dot, Fit, Forecast, WARM};
use serde::{Deserialize, Serialize};

pub(super) type Features = [f64; 8];

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SpectralForecast {
    pub labels: u64,
    pub prior_checks: u64,
    /// 两项都是完整的报价恶化预测，单位 bp。不可与原预测相加。
    pub energy_worse_bp: [f64; 2],
    pub full_worse_bp: [f64; 2],
    pub validated: [bool; 2],
}

/// 同一批起点上，依次为原预测、加能量与净冲击、再加两频点、经事前验证且只收紧的预测。
#[derive(Default, Debug, Clone, Copy, Serialize)]
pub struct Comparison {
    pub n: u64,
    pub adverse: u64,
    pub absolute: [f64; 4],
    pub square: [f64; 4],
    pub warnings: [u64; 4],
    pub hits: [u64; 4],
}
impl Comparison {
    pub(super) fn record(&mut self, y: f64, values: [f64; 4]) {
        self.n += 1;
        self.adverse += u64::from(y >= 1.);
        for (j, p) in values.into_iter().enumerate() {
            self.absolute[j] += (p - y).abs();
            self.square[j] += (p - y).powi(2);
            self.warnings[j] += u64::from(p >= 1.);
            self.hits[j] += u64::from(p >= 1. && y >= 1.);
        }
    }
}

#[derive(Default, Debug, Clone, Copy, Serialize)]
pub struct SpectralStats {
    pub matched: [Comparison; 2],
    pub rotation: [Comparison; 2],
    pub qualified: [Comparison; 2],
}

#[derive(Clone, Copy, Default)]
struct Check {
    n: u64,
    // 与原模型、时域对照、中心预测、报价不变比较绝对误差。
    gain: [[f64; 4]; 2],
}
impl Check {
    fn valid(&self, i: usize) -> bool {
        self.n >= WARM && self.gain[i].iter().all(|v| *v > 0.)
    }
    fn learn(&mut self, y: [f64; 2], p: Forecast, s: SpectralForecast) {
        self.n += 1;
        for (i, actual) in y.into_iter().enumerate() {
            let err = (actual - s.full_worse_bp[i]).abs();
            let refs = [p.worse_bp[i], s.energy_worse_bp[i], p.reference_bp[i], 0.];
            for (v, r) in self.gain[i].iter_mut().zip(refs) {
                *v = 0.995 * *v + ((actual - r).abs() - err);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Residual {
    energy: Fit<2>,
    full: Fit<8>,
    check: [Check; 4],
    pub stats: SpectralStats,
}
impl Residual {
    pub fn reset(&mut self) {
        self.energy = Fit::default();
        self.full = Fit::default();
        self.check = Default::default();
    }
    pub fn expire(&mut self, now: i64) {
        if self.full.last > 0 && now - self.full.last > 30_000_000 {
            self.reset();
        }
    }
    pub fn predict(&self, x: Features, event: usize, p: &Forecast) -> Option<SpectralForecast> {
        let a = self.energy.beta.as_ref()?;
        let b = self.full.beta.as_ref()?;
        let cost = |i: usize, correction: f64| {
            let base = p.reference_bp[i];
            base + (p.worse_bp[i] - base + correction).clamp(-10., 10.)
        };
        let check = &self.check[event];
        Some(SpectralForecast {
            labels: self.full.n,
            prior_checks: check.n,
            energy_worse_bp: std::array::from_fn(|i| cost(i, dot(&x[..2], &a[i]))),
            full_worse_bp: std::array::from_fn(|i| cost(i, dot(&x, &b[i]))),
            validated: std::array::from_fn(|i| p.validated[i] && check.valid(i)),
        })
    }
    pub fn confirm(&mut self, end: i64, x: Features, event: usize, y: [f64; 2], p: Forecast) {
        if let Some(s) = p.spectral {
            for (i, actual) in y.into_iter().enumerate() {
                let base = p.worse_bp[i];
                let full = s.full_worse_bp[i];
                let guarded = if s.validated[i] { full.max(base) } else { base };
                let v = [base, s.energy_worse_bp[i], full, guarded];
                self.stats.matched[i].record(actual, v);
                if event != 0 {
                    self.stats.rotation[i].record(actual, v);
                }
                if s.validated[i] {
                    self.stats.qualified[i].record(actual, v);
                }
            }
            self.check[event].learn(y, p, s);
        }
        let residual = std::array::from_fn(|i| y[i] - p.worse_bp[i]);
        self.energy.update(end, [x[0], x[1]], residual);
        self.full.update(end, x, residual);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cannot_pass_by_repeating_energy_and_checks_are_side_specific() {
        let mut check = Check::default();
        let p = Forecast {
            labels: 512,
            prior_checks: 256,
            reference_bp: [0.; 2],
            worse_bp: [0.5; 2],
            common_bp: [0.; 2],
            flow_bp: [0.; 2],
            venue_bp: [0.; 2],
            validated: [true; 2],
            spectral: None,
            localized: None,
        };
        let s = SpectralForecast {
            labels: 256,
            prior_checks: 0,
            energy_worse_bp: [1., 2.],
            full_worse_bp: [2.; 2],
            validated: [false; 2],
        };
        for _ in 0..WARM {
            assert!(!check.valid(0));
            check.learn([2.; 2], p, s);
        }
        assert!(check.valid(0) && !check.valid(1));
        for _ in 0..WARM {
            check.learn([0.; 2], p, s);
        }
        assert!(!check.valid(0));
    }
}
