//! 跨所价差的行情校准。独立于订单簿撮合、成交和仓位，不能授权报撤。
use crate::{basis::Fast, Top, MAX_AGE};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const WINDOW: usize = 15;
const MIN_PAIRS: usize = 10;
const SKEW: i64 = 250_000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MidBasis {
    pub end_us: i64,
    pub paired3_bp: f64,
    pub paired15_bp: f64,
    pub short_minutes: u8,
    pub minutes: u8,
}

pub struct PairedBasis {
    last: i64,
    event_us: i64,
    fast: Fast,
    values: [f64; 60],
    n: usize,
    history: [(i64, f64); WINDOW],
    current: Option<MidBasis>,
}
impl Default for PairedBasis {
    fn default() -> Self {
        Self {
            last: 0,
            event_us: 0,
            fast: Fast::default(),
            values: [0.; 60],
            n: 0,
            history: [(0, 0.); WINDOW],
            current: None,
        }
    }
}

fn median(x: &mut [f64]) -> f64 {
    x.sort_unstable_by(f64::total_cmp);
    (x[(x.len() - 1) / 2] + x[x.len() / 2]) * 0.5
}

impl PairedBasis {
    /// 每秒第 500 ms 调用，传入此时已经收到的两侧 L1。跳秒不回填，封口后不能重写。
    pub fn sample(&mut self, now: i64, bn: Option<Top>, leg: Option<Top>) -> Option<MidBasis> {
        if now <= self.last || now < self.event_us || now % SECOND != SECOND / 2 {
            return None;
        }
        let minute = now / MINUTE;
        if minute != self.last / MINUTE {
            self.current = if minute == self.last / MINUTE + 1 && self.n >= MIN_PAIRS {
                Some(self.close(minute))
            } else {
                None
            };
            self.n = 0;
        }
        self.last = now;
        if let Some((b, v)) = bn.zip(leg).filter(|(b, v)| {
            b.valid()
                && v.valid()
                && b.fresh(now, MAX_AGE)
                && v.fresh(now, MAX_AGE)
                && (b.source_us - v.source_us).abs() <= SKEW
        }) {
            let gap = 1e4 * (v.mid() / b.mid() - 1.);
            if gap.is_finite() {
                self.values[self.n] = gap;
                self.n += 1;
            }
        }
        self.current
    }
    /// 每次 BBO 到达立即递推。旧样本不能回写，缺分钟或断流重新预热。
    pub fn update_fast(&mut self, now: i64, bn: Option<Top>, leg: Option<Top>) -> Option<f64> {
        if now < self.event_us || now < self.last {
            return None;
        }
        self.event_us = now;
        let slow = self
            .current
            .filter(|b| b.valid_at(now))
            .map(|b| b.paired15_bp);
        self.fast.update(
            now,
            slow,
            bn.filter(|q| q.valid()),
            leg.filter(|q| q.valid()),
        )
    }
    fn close(&mut self, minute: i64) -> MidBasis {
        let x = median(&mut self.values[..self.n]);
        self.history[minute as usize % WINDOW] = (minute, x);
        let mut xs = [0.; WINDOW];
        let (mut n, mut count, mut short) = (0, 0, 0.);
        for offset in 0..WINDOW {
            let m = minute - offset as i64;
            let (t, value) = self.history[m.rem_euclid(WINDOW as i64) as usize];
            if t > 0 && t == m {
                xs[n] = value;
                n += 1;
            }
            if offset == 2 {
                count = n;
                short = median(&mut xs[..n]);
            }
        }
        MidBasis {
            end_us: minute * MINUTE,
            paired3_bp: short,
            paired15_bp: median(&mut xs[..n]),
            short_minutes: count as u8,
            minutes: n as u8,
        }
    }
}

impl MidBasis {
    fn valid_at(&self, now: i64) -> bool {
        self.end_us > 0
            && (SECOND / 2..MINUTE + SECOND / 2).contains(&now.saturating_sub(self.end_us))
    }
    /// 正数表示原始价差预计下降，负数表示预计上升。期限由传入系数决定。
    pub fn recovery_bp(&self, now: i64, gap_bp: f64, fast_bp: f64, k: [f64; 2]) -> Option<f64> {
        if !(self.valid_at(now) && k.iter().all(|v| (0.0..=1.0).contains(v))) {
            return None;
        }
        let recovery = k[0] * (gap_bp - fast_bp) + k[1] * (fast_bp - self.paired15_bp);
        recovery.is_finite().then_some(recovery)
    }
}
