//! 与原模型、固定一秒频谱在相同起点比较。短时谱只竞争同一个成本位置。
use super::{dot, residual::Comparison, Fit, Forecast, SpectralForecast, WARM};
use crate::discovery::LocalSpectrum;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Regime {
    Quiet,
    Onset,
    Fading,
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confirmation {
    None,
    Us,
    Venue,
}

const TIME: usize = 9;
const ALL: usize = 17;
#[derive(Clone, Copy)]
pub(in crate::discovery) struct Context {
    pub regime: Regime,
    pub confirmation: Confirmation,
    rotation: bool,
    retreat: [bool; 2],
    x: [f64; ALL],
}
impl Context {
    pub fn new(
        a: LocalSpectrum,
        long: [f64; 8],
        bn: i8,
        leg: i8,
        venue: Option<f64>,
        us: Option<f64>,
    ) -> Option<Self> {
        let power = a.power_delta;
        let change = a.haar_energy;
        // 相邻两段能量至少约 4:1，且相干功率同方向变化至少 0.10。
        let regime = if change >= 0.6 && power >= 0.10 {
            Regime::Onset
        } else if change <= -0.6 && power <= -0.10 {
            Regime::Fading
        } else if change.abs() >= 0.6 || power.abs() >= 0.10 {
            Regime::Mixed
        } else {
            Regime::Quiet
        };
        let direction = f64::from((bn + leg).signum());
        // 若同名美股可见，不能以交易所自身的变化推翻相反的外盘证据。
        let confirmation = match us {
            Some(u) if u * direction >= 0.5 => Confirmation::Us,
            None if venue.is_some_and(|v| v * direction >= 0.5) => Confirmation::Venue,
            _ => Confirmation::None,
        };
        let confirmed = if confirmation != Confirmation::None {
            direction
        } else {
            0.
        };
        let clip = |b: Option<f64>| b.unwrap_or_default().clamp(-5., 5.) / 5.;
        let x = [
            long[0],
            long[1],
            change,
            a.haar_flow,
            a.bid_retreat,
            a.ask_retreat,
            clip(venue),
            clip(us),
            confirmed * change,
            a.short_50[0],
            a.short_50[1],
            a.short_50[2],
            a.short_53[0],
            a.short_53[1],
            a.short_53[2],
            power,
            power * (confirmed + a.ask_retreat - a.bid_retreat),
        ];
        x.iter().all(|x| x.is_finite()).then_some(Self {
            regime,
            confirmation,
            rotation: bn != 0 || leg != 0,
            retreat: [a.bid_retreat >= 0.5, a.ask_retreat >= 0.5],
            x,
        })
    }
    fn enabled(&self, i: usize) -> bool {
        matches!(self.regime, Regime::Onset | Regime::Fading)
            && (self.retreat[i] || self.confirmation != Confirmation::None)
    }
    fn group(&self) -> usize {
        self.regime as usize * 2 + usize::from(self.rotation)
    }
}

type Sides = [Comparison; 2];
#[derive(Default, Clone, Copy, Serialize, Debug)]
pub struct LocalStats {
    // 列顺序：原风险、固定一秒、局部时域和深度、局部时域和深度再加短时频谱。
    pub matched: Sides,
    pub onset: Sides,
    pub fading: Sides,
    pub mixed: Sides,
    pub quiet: Sides,
    pub rotation: Sides,
    pub us: Sides,
    pub venue: Sides,
    pub retreat: Sides,
    pub eligible: Sides,
    pub selected: Sides,
}
impl LocalStats {
    fn record(&mut self, c: Context, i: usize, y: f64, v: [f64; 4], selected: bool) {
        self.matched[i].record(y, v);
        let group = match c.regime {
            Regime::Onset => &mut self.onset,
            Regime::Fading => &mut self.fading,
            Regime::Mixed => &mut self.mixed,
            Regime::Quiet => &mut self.quiet,
        };
        group[i].record(y, v);
        if c.rotation {
            self.rotation[i].record(y, v);
        }
        if c.retreat[i] {
            self.retreat[i].record(y, v);
        }
        match c.confirmation {
            Confirmation::Us => self.us[i].record(y, v),
            Confirmation::Venue => self.venue[i].record(y, v),
            Confirmation::None => (),
        }
        if c.enabled(i) {
            self.eligible[i].record(y, v);
        }
        if selected {
            self.selected[i].record(y, v);
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Check {
    n: u64,
    gains: [[f64; 5]; 2],
}
#[derive(Default)]
pub(super) struct Localized {
    time: Fit<TIME>,
    full: Fit<ALL>,
    checks: [Check; 8],
    pub stats: LocalStats,
}
impl Localized {
    pub fn reset(&mut self) {
        self.time = Fit::default();
        self.full = Fit::default();
        self.checks = Default::default();
    }
    pub fn expire(&mut self, now: i64) {
        if self.full.last > 0 && now - self.full.last > 30_000_000 {
            self.reset();
        }
    }
    pub fn predict(&self, c: &Context, p: &Forecast) -> Option<SpectralForecast> {
        p.spectral?;
        let a = self.time.beta.as_ref()?;
        let b = self.full.beta.as_ref()?;
        let cost = |i: usize, e: f64| {
            p.reference_bp[i] + (p.worse_bp[i] - p.reference_bp[i] + e).clamp(-10., 10.)
        };
        let check = &self.checks[c.group()];
        Some(SpectralForecast {
            labels: self.full.n,
            prior_checks: check.n,
            energy_worse_bp: std::array::from_fn(|i| cost(i, dot(&c.x[..TIME], &a[i]))),
            full_worse_bp: std::array::from_fn(|i| cost(i, dot(&c.x, &b[i]))),
            validated: std::array::from_fn(|i| {
                p.validated[i]
                    && c.enabled(i)
                    && check.n >= WARM
                    && check.gains[i].iter().all(|&g| g > 0.)
            }),
        })
    }
    pub fn confirm(&mut self, end: i64, c: Context, y: [f64; 2], p: Forecast) {
        let Some(fixed) = p.spectral else {
            return;
        };
        if let Some(s) = p.localized {
            let check = &mut self.checks[c.group()];
            check.n += 1;
            for (i, actual) in y.into_iter().enumerate() {
                let v = [
                    p.worse_bp[i],
                    fixed.full_worse_bp[i],
                    s.energy_worse_bp[i],
                    s.full_worse_bp[i],
                ];
                self.stats.record(c, i, actual, v, s.validated[i]);
                let err = (actual - v[3]).abs();
                for (g, r) in
                    check.gains[i]
                        .iter_mut()
                        .zip([v[0], v[1], v[2], p.reference_bp[i], 0.])
                {
                    *g = 0.995 * *g + ((actual - r).abs() - err);
                }
            }
        }
        let error = std::array::from_fn(|i| y[i] - p.worse_bp[i]);
        self.time
            .update(end, std::array::from_fn(|j| c.x[j]), error);
        self.full.update(end, c.x, error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn pulse(z: f64) -> LocalSpectrum {
        LocalSpectrum {
            short_50: [z, 0., 1.],
            short_53: [0., 0., 0.],
            power_delta: 0.5,
            haar_energy: 0.8,
            haar_flow: 0.,
            bid_retreat: 0.7,
            ask_retreat: 0.2,
        }
    }
    #[test]
    fn distinguishes_directional_retreat_us_and_trading_venue() {
        let make = |p, b, r, venue, us| Context::new(p, [0.; 8], b, r, venue, us).unwrap();
        let x = make(pulse(1.), 0, 0, Some(-1.), None);
        assert_eq!(
            (x.regime, x.confirmation),
            (Regime::Onset, Confirmation::None)
        );
        assert!(x.enabled(0) && !x.enabled(1));
        let x = make(pulse(1.), 1, 0, Some(1.), None);
        assert_eq!(x.confirmation, Confirmation::Venue);
        assert!(x.enabled(0) && x.enabled(1));
        let x = make(pulse(1.), 1, 0, Some(1.), Some(-1.));
        assert_eq!(x.confirmation, Confirmation::None);
        assert_eq!(
            make(pulse(1.), 1, -1, None, Some(1.)).confirmation,
            Confirmation::None
        );
        assert_eq!(
            make(pulse(1.), -1, 0, None, Some(-0.5)).confirmation,
            Confirmation::Us
        );
        let mut z = pulse(1.);
        z.power_delta = -0.1;
        let x = make(z, 0, -1, None, Some(-1.));
        assert_eq!(x.regime, Regime::Mixed);
        assert!(!x.enabled(0));
        z.haar_energy = -0.6;
        assert_eq!(make(z, 0, 0, None, None).regime, Regime::Fading);
        z.haar_energy = 0.;
        z.power_delta = 0.;
        assert_eq!(make(z, 0, 0, None, None).regime, Regime::Quiet);
        z.power_delta = f64::NAN;
        assert!(Context::new(z, [0.; 8], 0, 0, None, None).is_none());
    }
    #[test]
    fn checks_only_mature_predictions_in_the_same_regime_and_drops_stale_fit() {
        let mut learner = Localized::default();
        let p = Forecast {
            labels: 800,
            prior_checks: 500,
            reference_bp: [0.; 2],
            worse_bp: [2.; 2],
            common_bp: [0.; 2],
            flow_bp: [0.; 2],
            venue_bp: [0.; 2],
            validated: [true; 2],
            spectral: Some(SpectralForecast {
                labels: 400,
                prior_checks: 300,
                energy_worse_bp: [2.; 2],
                full_worse_bp: [2.; 2],
                validated: [true; 2],
            }),
            localized: None,
        };
        for i in 0..=512 {
            let z = if i % 2 == 0 { 1. } else { -1. };
            let c = Context::new(pulse(z), [1.; 8], 0, 0, None, None).unwrap();
            let local = learner.predict(&c, &p);
            assert_eq!(local.is_some(), i >= 256);
            if let Some(s) = local {
                assert_eq!(s.prior_checks, i - 256);
                assert_eq!(s.validated, [i >= 512, false]);
                assert!((s.full_worse_bp[0] - 2. - z).abs() < 0.08);
                assert!((s.energy_worse_bp[0] - 2.).abs() < 0.08);
            }
            let t = 1_000_000 + i as i64 * 10_000;
            learner.confirm(
                t,
                c,
                [2. + z; 2],
                Forecast {
                    localized: local,
                    ..p
                },
            );
        }
        assert_eq!(learner.stats.selected[0].n, 1);
        assert_eq!(learner.stats.selected[1].n, 0);
        let mut c = Context::new(pulse(1.), [1.; 8], 0, 0, None, None).unwrap();
        c.regime = Regime::Fading;
        assert_eq!(learner.predict(&c, &p).unwrap().prior_checks, 0);
        learner.expire(40_000_000);
        assert!(learner.predict(&c, &p).is_none());
        assert_eq!(learner.stats.matched[0].n, 257);
    }
}
