//! 只用已闭合分钟配对。Fast Basis 在上个可见价差上积分。
use crate::{Top, MAX_AGE};
use serde::{Deserialize, Serialize};

const MIN: i64 = 60_000_000;
pub(crate) const LEG_AGE: i64 = 1_500_000;

#[derive(Deserialize, Clone, Copy, Debug)]
pub struct Bar {
    pub end_us: i64,
    pub close: f64,
    pub anchor: f64,
    pub turnover: f64,
}
#[derive(Default, Clone, Copy)]
struct Bucket {
    end: i64,
    source: i64,
    close: f64,
    turnover: f64,
    anchor: f64,
}
#[derive(Default)]
pub(crate) struct Minutes {
    samples: [(i64, f64); 15],
    last: i64,
    active: bool,
    cache: Option<(i64, Option<f64>)>,
    buckets: [Bucket; 2],
}
impl Minutes {
    pub fn add(&mut self, now: i64, b: Bar) -> bool {
        if b.end_us <= self.last
            || b.end_us > now
            || b.end_us % MIN != 0
            || [b.anchor, b.close, b.turnover]
                .iter()
                .any(|x| !x.is_finite() || *x < 0.)
        {
            return false;
        }
        self.last = b.end_us;
        self.cache = None;
        self.active = b.anchor > 0. && b.close > 0. && b.turnover > 0.;
        if self.active {
            let gap = 1e4 * (b.close / b.anchor - 1.);
            if !gap.is_finite() {
                self.active = false;
                return false;
            }
            self.samples[(b.end_us / MIN % 15) as usize] = (b.end_us, gap);
        }
        true
    }
    // Keep the current and preceding UTC minute until the receipt grace period expires.
    fn bucket(&mut self, source: i64) -> Option<&mut Bucket> {
        let end = (source / MIN + 1) * MIN;
        if end <= self.last {
            return None;
        }
        let b = &mut self.buckets[(end / MIN % 2) as usize];
        if b.end != end {
            *b = Bucket {
                end,
                ..Default::default()
            };
        }
        Some(b)
    }
    pub fn anchor(&mut self, q: Top) {
        if let Some(b) = self.bucket(q.source_us) {
            if b.end - q.source_us <= 5_000_000 {
                b.anchor = q.mid();
            }
        }
    }
    pub fn trade(&mut self, t: i64, price: f64, qty: f64) {
        if let Some(b) = self.bucket(t) {
            b.turnover += price * qty;
            if t >= b.source {
                b.close = price;
                b.source = t;
            }
        }
    }
    fn flush(&mut self, now: i64) {
        let end = (now - MAX_AGE) / MIN * MIN;
        if end <= self.last {
            return;
        }
        let b = self.buckets[(end / MIN % 2) as usize];
        if b.end == end {
            self.add(
                now,
                Bar {
                    end_us: end,
                    close: b.close,
                    turnover: b.turnover,
                    anchor: b.anchor,
                },
            );
        } else if self.last > 0 {
            self.last = end;
            self.active = false;
            self.cache = None;
        }
    }
    pub fn slow(&mut self, now: i64) -> Option<f64> {
        self.flush(now);
        if !self.active {
            return None;
        }
        let end = now / MIN * MIN;
        if self.last < end - MIN {
            return None;
        }
        if let Some((t, v)) = self.cache {
            if t == end {
                return v;
            }
        }
        let mut x = [0.; 15];
        let mut n = 0;
        for (t, gap) in self.samples {
            if t > 0 && end - 15 * MIN < t && t <= end {
                x[n] = gap;
                n += 1;
            }
        }
        let v = if n < 12 {
            None
        } else {
            x[..n].sort_unstable_by(f64::total_cmp);
            Some((x[(n - 1) / 2] + x[n / 2]) * 0.5)
        };
        self.cache = Some((end, v));
        v
    }
}
#[derive(Default)]
pub(crate) struct Fast {
    state: Option<Running>,
}
struct Running {
    since: i64,
    updated: i64,
    until: i64,
    value: f64,
    held: f64,
}
impl Fast {
    pub fn update(
        &mut self,
        now: i64,
        slow: Option<f64>,
        bn: Option<Top>,
        leg: Option<Top>,
    ) -> Option<f64> {
        let Some(((initial, a), v)) = slow
            .zip(bn)
            .zip(leg)
            .filter(|((_, a), v)| a.fresh(now, LEG_AGE) && v.fresh(now, LEG_AGE))
        else {
            self.state = None;
            return None;
        };
        let held = 1e4 * (v.mid() / a.mid() - 1.);
        let until = v.source_us.min(a.source_us) + LEG_AGE;
        if let Some(r) = self.state.as_mut().filter(|r| now <= r.until) {
            let dt = (now - r.updated) as f64;
            r.value += (r.held - r.value) * dt / (30_000_000. + dt);
            r.held = held;
            r.until = until;
            r.updated = now;
            (now - r.since >= 10_000_000).then_some(r.value)
        } else {
            self.state = Some(Running {
                since: now,
                updated: now,
                until,
                value: initial,
                held,
            });
            None
        }
    }
}
#[derive(Serialize, Debug, Clone, Copy)]
pub struct Spot {
    pub status: &'static str,
    pub basis_bp: Option<f64>,
    pub residual_bp: Option<f64>,
}
pub(crate) fn spot(now: i64, bn: Top, q: Option<Top>, bars: &mut Minutes) -> Spot {
    let mut out = Spot {
        status: "missing_spot",
        basis_bp: None,
        residual_bp: None,
    };
    let Some(q) = q else { return out };
    if !q.fresh(now, MAX_AGE) || (q.source_us - bn.source_us).abs() > 250_000 {
        out.status = "stale_or_skew";
    } else if q.spread_bp() > 10. {
        out.status = "wide_spread";
    } else if let Some(b) = bars.slow(now) {
        out.basis_bp = Some(b);
        let gap = 1e4 * (q.mid() / bn.mid() - 1.) - b;
        if gap.abs() <= 12. {
            out.status = "ok";
            out.residual_bp = Some(gap);
        } else {
            out.status = "outlier";
        }
    } else {
        out.status = "insufficient_bars";
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn requires_twelve_distinct_closed_paired_minutes_and_drops_inactive() {
        let mut m = Minutes::default();
        let t = 100 * MIN;
        let bar = |i| Bar {
            end_us: t + i * MIN,
            anchor: 100.,
            close: 100.02,
            turnover: 10.,
        };
        for i in -11..0 {
            assert!(m.add(t, bar(i)));
        }
        assert!(m.slow(t).is_none());
        assert!(!m.add(t, bar(-1)) && !m.add(t, bar(1)));
        assert!(m.add(t, bar(0)));
        assert!((m.slow(t).unwrap() - 2.).abs() < 1e-8);
        assert!(m.add(
            t + MIN,
            Bar {
                turnover: 0.,
                ..bar(1)
            }
        ));
        assert!(m.slow(t + MIN).is_none());
    }
    #[test]
    fn trade_close_cannot_use_the_next_minute_or_late_corrections() {
        let mut m = Minutes::default();
        let t = 100 * MIN;
        for i in 1..=12 {
            let end = t + i * MIN;
            m.anchor(Top {
                source_us: end - 100,
                bid: 99.,
                ask: 101.,
                bid_size: 1.,
                ask_size: 1.,
            });
            m.trade(end - 10, 100.03, 1.);
            m.trade(end, 110., 1.);
            assert!(m.slow(end + MAX_AGE - 1).is_none());
            let r = m.slow(end + MAX_AGE);
            if i == 12 {
                assert!((r.unwrap() - 3.).abs() < 1e-8);
            }
            m.trade(end - 1, 90., 1.);
        }
        assert!(m.slow(t + 13 * MIN + MAX_AGE).is_none());
    }
}
