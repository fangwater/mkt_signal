//! Binance 同价失衡增量。按交易所毫秒定相位，按已送达的报价和当前决策时钟截窗。
use crate::{Top, MAX_AGE};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, f64::consts::TAU, sync::LazyLock};

const SECOND: i64 = 1000;
const RECENT: i64 = 33;
const SHORT: i64 = 160;
const HAAR: i64 = 32;
const EPS: f64 = 1e-16;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct LocalSpectrum {
    /// 当前 160 ms，依次为实部、虚部和模平方。
    pub short_50: [f64; 3],
    pub short_53: [f64; 3],
    /// 两个频点的平均模平方，当前 160 ms 减前 160 ms。
    pub power_delta: f64,
    /// 相邻两段 32 ms 的能量差除以总能量。
    pub haar_energy: f64,
    /// 对 64 个毫秒格的增量做归一化 Haar 投影，近期买一失衡增加为正。
    pub haar_flow: f64,
    /// 同价 32 ms 内相对峰值的回落比例，两个方向分别重置。
    pub bid_retreat: f64,
    pub ask_retreat: f64,
}

fn cycle<const N: usize>() -> [[f64; 2]; N] {
    std::array::from_fn(|i| {
        let (s, c) = (TAU * i as f64 / N as f64).sin_cos();
        [c, s]
    })
}
static FIFTY: LazyLock<[[f64; 2]; 50]> = LazyLock::new(cycle);
static FIFTY_THREE: LazyLock<[[f64; 2]; 53]> = LazyLock::new(cycle);
fn phase(ms: i64) -> [[f64; 2]; 2] {
    [FIFTY[(ms % 50) as usize], FIFTY_THREE[(ms % 53) as usize]]
}

// 长时间滑动加减时保留舍入余量，尤其是大脉冲移出后的小能量窗口。
#[derive(Default, Clone, Copy)]
struct Sum {
    hi: f64,
    lo: f64,
}
impl Sum {
    fn add(&mut self, x: f64) {
        let t = self.hi + x;
        self.lo += if self.hi.abs() >= x.abs() {
            (self.hi - t) + x
        } else {
            (x - t) + self.hi
        };
        self.hi = t;
    }
    fn value(self) -> f64 {
        self.hi + self.lo
    }
}

#[derive(Clone, Copy)]
struct Pulse {
    ms: i64,
    d: f64,
}
impl Pulse {
    fn project(self, sums: &mut [Sum; 5], sign: f64) {
        let z = sign * self.d;
        sums[0].add(z * self.d);
        for (pair, [c, s]) in sums[1..].chunks_exact_mut(2).zip(phase(self.ms)) {
            pair[0].add(z * c);
            pair[1].add(z * s);
        }
    }
    fn local(self, sums: &mut [Sum; 2], sign: f64) {
        sums[0].add(sign * self.d * self.d);
        sums[1].add(sign * self.d);
    }
}

// 当前与上一等宽矩形窗。两个游标都指向同一秒历史中的首个在窗增量。
#[derive(Clone, Copy)]
struct Adjacent<const MS: i64, const N: usize> {
    start: [usize; 2],
    sums: [[Sum; N]; 2],
}
impl<const MS: i64, const N: usize> Adjacent<MS, N> {
    fn new() -> Self {
        Self {
            start: [0; 2],
            sums: [[Sum::default(); N]; 2],
        }
    }
    fn push(&mut self, ms: i64, p: Pulse, add: fn(Pulse, &mut [Sum; N], f64)) {
        if p.ms > ms - MS {
            add(p, &mut self.sums[0], 1.);
        } else {
            self.start[0] += 1;
            if p.ms > ms - 2 * MS {
                add(p, &mut self.sums[1], 1.);
            } else {
                self.start[1] += 1;
            }
        }
    }
    fn advance(&mut self, ms: i64, history: &VecDeque<Pulse>, add: fn(Pulse, &mut [Sum; N], f64)) {
        while let Some(&p) = history.get(self.start[0]) {
            if p.ms > ms - MS {
                break;
            }
            add(p, &mut self.sums[0], -1.);
            add(p, &mut self.sums[1], 1.);
            self.start[0] += 1;
        }
        while let Some(&p) = history.get(self.start[1]) {
            if p.ms > ms - 2 * MS {
                break;
            }
            add(p, &mut self.sums[1], -1.);
            self.start[1] += 1;
        }
        if self.start[0] == history.len() {
            self.sums[0] = [Sum::default(); N];
        }
        if self.start[0] == self.start[1] {
            self.sums[1] = [Sum::default(); N];
        }
    }
    fn discard(&mut self) {
        self.start[0] -= 1;
        self.start[1] -= 1;
    }
}

// 各侧独立的同价单调队列。按前一帧展示量被替换的时刻记入，可跨越窗左端。
struct Peak(VecDeque<(i64, f64)>);
impl Peak {
    fn advance(&mut self, ms: i64) {
        while self.0.front().is_some_and(|x| x.0 <= ms - HAAR) {
            self.0.pop_front();
        }
    }
    fn quote(&mut self, ms: i64, through: i64, changed: bool, next_ms: bool, previous: f64) {
        if changed {
            self.0.clear();
        } else if next_ms && ms > through - HAAR {
            while self.0.back().is_some_and(|x| x.1 <= previous) {
                self.0.pop_back();
            }
            self.0.push_back((ms, previous));
        }
    }
    fn retreat(&self, size: f64) -> f64 {
        let peak = self.0.front().map_or(size, |x| x.1.max(size));
        1. - size / peak
    }
}

fn projection(sums: [Sum; 5], n: usize, ms: i64) -> Option<[[f64; 3]; 2]> {
    let energy = sums[0].value();
    if n < 4 || energy <= EPS {
        return None;
    }
    let norm = (n as f64 * energy).sqrt();
    let mut out = [[0.; 3]; 2];
    for (k, [c, s]) in phase(ms).into_iter().enumerate() {
        let a = sums[1 + 2 * k].value();
        let b = sums[2 + 2 * k].value();
        let re = (c * a + s * b) / norm;
        let im = (s * a - c * b) / norm;
        out[k] = [re, im, re * re + im * im];
    }
    Some(out)
}

pub(super) struct Spectrum {
    last: Option<Top>,
    base: Option<Top>,
    // 当前毫秒的增量可被后续同毫秒报价替换。跨毫秒才写入历史。
    pending: Option<Pulse>,
    history: VecDeque<Pulse>,
    recent_start: usize,
    total: [Sum; 5],
    recent: [Sum; 2],
    through_ms: i64,
    first_us: i64,
    short: Adjacent<SHORT, 5>,
    haar: Adjacent<HAAR, 2>,
    peaks: [Peak; 2],
}
impl Spectrum {
    pub(super) fn new() -> Self {
        LazyLock::force(&FIFTY);
        LazyLock::force(&FIFTY_THREE);
        Self {
            last: None,
            base: None,
            pending: None,
            history: VecDeque::with_capacity(SECOND as usize),
            recent_start: 0,
            total: Default::default(),
            recent: Default::default(),
            through_ms: 0,
            first_us: 0,
            short: Adjacent::new(),
            haar: Adjacent::new(),
            peaks: std::array::from_fn(|_| Peak(VecDeque::with_capacity(HAAR as usize))),
        }
    }
    pub(super) fn reset(&mut self) {
        self.last = None;
        self.base = None;
        self.pending = None;
        self.history.clear();
        self.recent_start = 0;
        self.total = Default::default();
        self.recent = Default::default();
        self.through_ms = 0;
        self.first_us = 0;
        self.short = Adjacent::new();
        self.haar = Adjacent::new();
        for peak in &mut self.peaks {
            peak.0.clear();
        }
    }
    // 各窗口共用稀疏队列。每个非零增量在各窗口至多进出一次。
    fn advance(&mut self, ms: i64) {
        if ms <= self.through_ms {
            return;
        }
        self.through_ms = ms;
        self.short.advance(ms, &self.history, Pulse::project);
        self.haar.advance(ms, &self.history, Pulse::local);
        for peak in &mut self.peaks {
            peak.advance(ms);
        }
        while let Some(p) = self.history.get(self.recent_start) {
            if p.ms > ms - RECENT {
                break;
            }
            p.local(&mut self.recent, -1.);
            self.recent_start += 1;
        }
        while let Some(p) = self.history.front() {
            if p.ms > ms - SECOND {
                break;
            }
            p.project(&mut self.total, -1.);
            self.history.pop_front();
            self.recent_start -= 1;
            self.short.discard();
            self.haar.discard();
        }
        if self.recent_start == self.history.len() {
            self.recent = Default::default();
        }
        if self.history.is_empty() {
            self.total = Default::default();
        }
    }
    pub(super) fn quote(&mut self, q: Top) {
        if !q.valid() || self.last.is_some_and(|b| q.source_us < b.source_us) {
            self.reset();
            return;
        }
        let ms = q.source_us / 1000;
        if let Some(last) = self.last {
            if q.source_us - last.source_us > MAX_AGE {
                self.reset();
            } else if ms != last.source_us / 1000 {
                self.advance(ms);
                // 新到的源时间可以落后于此前决策。已经过期的增量不能重入短窗。
                if let Some(p) = self.pending.filter(|p| p.ms > self.through_ms - SECOND) {
                    p.project(&mut self.total, 1.);
                    self.short.push(self.through_ms, p, Pulse::project);
                    self.haar.push(self.through_ms, p, Pulse::local);
                    if p.ms > self.through_ms - RECENT {
                        p.local(&mut self.recent, 1.);
                    } else {
                        self.recent_start += 1;
                    }
                    self.history.push_back(p);
                }
                self.base = Some(last);
            }
        }
        if let Some(last) = self.last {
            let next = ms != last.source_us / 1000;
            self.peaks[0].quote(ms, self.through_ms, q.bid != last.bid, next, last.bid_size);
            self.peaks[1].quote(ms, self.through_ms, q.ask != last.ask, next, last.ask_size);
        } else {
            self.first_us = q.source_us;
        }
        // 同毫秒内任一侧换价后即使换回，也不把换档前后的数量当作同价冲击。
        self.base = self
            .base
            .filter(|b| b.bid == q.bid && b.ask == q.ask && q.source_us - b.source_us <= MAX_AGE);
        self.pending = self.base.and_then(|b| {
            let d = q.imbalance() - b.imbalance();
            (d != 0.).then_some(Pulse { ms, d })
        });
        self.last = Some(q);
    }
    /// 33 ms 的平方和、净增量，随后依次为 50 和 53 ms 的实部、虚部、模平方。
    /// 正方向为买一失衡增加。相位为正的报价年龄，窗口左开右闭。
    pub(super) fn features(&mut self, now_us: i64) -> Option<[f64; 8]> {
        let ms = now_us / 1000;
        if !self.last?.fresh(now_us, MAX_AGE) || ms < self.through_ms {
            return None;
        }
        self.advance(ms);
        let mut n = self.history.len();
        let (mut total, mut recent) = (self.total, self.recent);
        if let Some(p) = self.pending {
            n += 1;
            p.project(&mut total, 1.);
            if p.ms > ms - RECENT {
                p.local(&mut recent, 1.);
            }
        }
        let [a, b] = projection(total, n, ms)?;
        let mut out = [0.; 8];
        out[0] = recent[0].value().max(0.);
        out[1] = recent[1].value();
        out[2..5].copy_from_slice(&a);
        out[5..].copy_from_slice(&b);
        Some(out)
    }
    /// 首帧后预热完整 320 ms。两个 160 ms 窗至少一窗可估计，另一窗稀疏时记零。
    pub(super) fn localized(&mut self, now_us: i64) -> Option<LocalSpectrum> {
        let ms = now_us / 1000;
        let q = self.last?;
        if !q.fresh(now_us, MAX_AGE)
            || ms < self.through_ms
            || now_us - self.first_us < 2 * SHORT * 1000
        {
            return None;
        }
        self.advance(ms);
        let (mut short, mut haar) = (self.short, self.haar);
        let mut n = self.history.len();
        if let Some(p) = self.pending {
            short.push(ms, p, Pulse::project);
            haar.push(ms, p, Pulse::local);
            n += 1;
        }
        let [a, b] = short.start;
        let cur = projection(short.sums[0], n - a, ms);
        let prev = projection(short.sums[1], a - b, ms);
        if cur.is_none() && prev.is_none() {
            return None;
        }
        let [short_50, short_53] = cur.unwrap_or_default();
        let [old_50, old_53] = prev.unwrap_or_default();
        let [[e0, d0], [e1, d1]] = haar.sums.map(|[e, d]| [e.value().max(0.), d.value()]);
        Some(LocalSpectrum {
            short_50,
            short_53,
            power_delta: 0.5 * ((short_50[2] + short_53[2]) - (old_50[2] + old_53[2])),
            haar_energy: (e0 - e1) / (e0 + e1 + EPS),
            haar_flow: (d0 - d1) / (64. * (e0 + e1) + EPS).sqrt(),
            bid_retreat: self.peaks[0].retreat(q.bid_size),
            ask_retreat: self.peaks[1].retreat(q.ask_size),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(ms: i64, imbalance: f64) -> Top {
        Top {
            source_us: ms * 1000,
            bid: 100.,
            ask: 101.,
            bid_size: 1. + imbalance,
            ask_size: 1. - imbalance,
        }
    }
    fn close(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-12, "{a} != {b}");
    }

    // 独立逐项求和，只看本次决策前实际送达的连续有效报价。
    fn direct(tape: &[Top], now_us: i64) -> Option<[f64; 8]> {
        let mut out = [0.; 8];
        let mut n = 0;
        let mut energy = 0.;
        let mut prev = None;
        for group in tape.chunk_by(|a, b| a.source_us / 1000 == b.source_us / 1000) {
            let y = *group.last()?;
            let Some(x) = prev.replace(y) else { continue };
            let age = now_us / 1000 - y.source_us / 1000;
            if !(0..1000).contains(&age) || group.iter().any(|t| t.bid != x.bid || t.ask != x.ask) {
                continue;
            }
            let d = y.imbalance() - x.imbalance();
            if d == 0. {
                continue;
            }
            n += 1;
            energy += d * d;
            if age < 33 {
                out[0] += d * d;
                out[1] += d;
            }
            for (i, period) in [(2, 50.), (5, 53.)] {
                let angle = TAU * age as f64 / period;
                out[i] += d * angle.cos();
                out[i + 1] += d * angle.sin();
            }
        }
        if n < 4 || energy <= 1e-16 {
            return None;
        }
        for i in [2, 5] {
            let norm = (n as f64 * energy).sqrt();
            out[i] /= norm;
            out[i + 1] /= norm;
            out[i + 2] = out[i].powi(2) + out[i + 1].powi(2);
        }
        Some(out)
    }

    fn direct_local(tape: &[Top], now: i64) -> Option<LocalSpectrum> {
        if now - tape.first()?.source_us < 320_000 {
            return None;
        }
        let mut result = [[[0.; 3]; 2]; 2];
        let mut energy = [0.; 2];
        let mut n = [0; 2];
        let mut haar = [0.; 2];
        let mut flow = 0.;
        let mut peaks = [0.0_f64; 2];
        let mut prev = None;
        for group in tape.chunk_by(|a, b| a.source_us / 1000 == b.source_us / 1000) {
            let y = *group.last()?;
            let Some(x) = prev.replace(y) else { continue };
            let age = now / 1000 - y.source_us / 1000;
            if !(0..320).contains(&age) {
                continue;
            }
            let changed = [
                group.iter().any(|q| q.bid != x.bid),
                group.iter().any(|q| q.ask != x.ask),
            ];
            if age < 32 {
                for (k, size) in [x.bid_size, x.ask_size].into_iter().enumerate() {
                    peaks[k] = if changed[k] { 0. } else { peaks[k].max(size) };
                }
            }
            let d = y.imbalance() - x.imbalance();
            if changed[0] || changed[1] || d == 0. {
                continue;
            }
            if age < 64 {
                haar[usize::from(age >= 32)] += d * d;
                flow += if age < 32 { d } else { -d };
            }
            let k = usize::from(age >= 160);
            n[k] += 1;
            energy[k] += d * d;
            for (j, period) in [50., 53.].into_iter().enumerate() {
                let angle = TAU * age as f64 / period;
                result[k][j][0] += d * angle.cos();
                result[k][j][1] += d * angle.sin();
            }
        }
        let mut usable = false;
        for k in 0..2 {
            if n[k] < 4 || energy[k] <= 1e-16 {
                result[k] = [[0.; 3]; 2];
                continue;
            }
            usable = true;
            for z in &mut result[k] {
                let norm = (n[k] as f64 * energy[k]).sqrt();
                z[0] /= norm;
                z[1] /= norm;
                z[2] = z[0].powi(2) + z[1].powi(2);
            }
        }
        let q = tape.last()?;
        let e = haar[0] + haar[1];
        let power = result.map(|[x, y]| (x[2] + y[2]) / 2.);
        usable.then_some(LocalSpectrum {
            short_50: result[0][0],
            short_53: result[0][1],
            power_delta: power[0] - power[1],
            haar_energy: (haar[0] - haar[1]) / (e + 1e-16),
            haar_flow: flow / (64. * e + 1e-16).sqrt(),
            bid_retreat: 1. - q.bid_size / q.bid_size.max(peaks[0]),
            ask_retreat: 1. - q.ask_size / q.ask_size.max(peaks[1]),
        })
    }
    fn check_local(f: &mut Spectrum, tape: &[Top], now: i64) {
        let actual = f.localized(now);
        let expected = direct_local(tape, now);
        assert_eq!(actual.is_some(), expected.is_some());
        if let (Some(x), Some(y)) = (actual, expected) {
            for j in 0..3 {
                close(x.short_50[j], y.short_50[j]);
                close(x.short_53[j], y.short_53[j]);
            }
            close(x.power_delta, y.power_delta);
            close(x.haar_energy, y.haar_energy);
            close(x.haar_flow, y.haar_flow);
            close(x.bid_retreat, y.bid_retreat);
            close(x.ask_retreat, y.ask_retreat);
        }
    }

    #[test]
    fn sparse_and_dense_windows_match_direct_sum_across_ring_wraps() {
        let mut f = Spectrum::new();
        let capacity = f.history.capacity();
        let mut tape = Vec::new();
        let start = 1_796_123_456_789;
        for i in 0..3300 {
            if i > 2000 && i % 13 != 0 {
                continue;
            }
            for k in 0..=i64::from(i % 17 == 0) {
                let mut b = q(start + i, ((i * 19 + k * 7) % 23 - 11) as f64 / 16.);
                b.source_us += 200 + 300 * k;
                if i > 1500 && (i % 137 == 0 || (i % 51 == 0 && k == 0)) {
                    b.ask += 1.;
                }
                let now = b.source_us + 1759;
                tape.push(b);
                f.quote(b);
                let x = f.features(now);
                assert_eq!(x, f.features(now));
                if i < 12 || i % 19 == 0 || k == 1 {
                    check_local(&mut f, &tape, now);
                    assert_eq!(x, f.features(now));
                    let expected = direct(&tape, now);
                    assert_eq!(x.is_some(), expected.is_some());
                    if let (Some(x), Some(expected)) = (x, expected) {
                        for (a, b) in x.into_iter().zip(expected) {
                            close(a, b);
                        }
                    }
                }
            }
        }
        assert_eq!(f.history.capacity(), capacity);
    }
    #[test]
    fn local_power_requires_warmup_detects_fading_and_expires_independently() {
        let mut f = Spectrum::new();
        f.quote(q(1, 0.));
        for j in 1..=4 {
            f.quote(q(120 + j * 50, j as f64 / 8.));
        }
        assert!(f.features(320_999).is_some());
        assert!(f.localized(320_999).is_none());
        let burst = f.localized(321_000).unwrap();
        close(burst.short_50[2], 1.);
        assert!(burst.power_delta > 0.9);
        let fade = f.localized(480_000).unwrap();
        assert_eq!(fade.short_50, [0.; 3]);
        assert_eq!(fade.short_53, [0.; 3]);
        close(fade.power_delta, -burst.power_delta);
        assert!(f.localized(490_000).is_none());
        assert!(f.features(490_000).is_some());
    }
    #[test]
    fn haar_uses_adjacent_non_overlapping_32ms_windows_and_signed_changes() {
        let mut f = Spectrum::new();
        for (t, x) in [
            (1, 0.),
            (170, -0.5),
            (180, 0.),
            (200, 0.25),
            (220, 0.375),
            (250, 0.5),
            (368, 0.25),
            (400, 0.75),
        ] {
            f.quote(q(t, x));
        }
        let x = f.localized(400_000).unwrap();
        close(x.haar_energy, 0.6);
        close(x.haar_flow, 0.75 / 20_f64.sqrt());
        let y = f.localized(432_000).unwrap();
        close(y.haar_energy, -1.);
        close(y.haar_flow, -0.125);
    }
    #[test]
    fn retreat_tracks_each_side_without_counting_superseded_same_ms_sizes() {
        let mut f = Spectrum::new();
        f.quote(q(1, 0.));
        for t in 200..=205 {
            f.quote(q(t, (t - 200) as f64 / 8.));
        }
        let depth = |t, bid_size, ask_size| Top {
            bid_size,
            ask_size,
            ..q(t, 0.)
        };
        f.quote(depth(340, 10., 20.));
        f.quote(depth(380, 4., 10.));
        let x = f.localized(380_000).unwrap();
        close(x.bid_retreat, 0.6);
        close(x.ask_retreat, 0.5);
        f.quote(depth(380, 30., 60.));
        f.quote(depth(380, 5., 7.));
        let y = f.localized(380_000).unwrap();
        close(y.bid_retreat, 0.5);
        close(y.ask_retreat, 0.65);
        f.quote(Top {
            bid: 99.,
            ..depth(381, 6., 10.)
        });
        f.quote(depth(381, 6., 10.));
        let z = f.localized(381_000).unwrap();
        close(z.bid_retreat, 0.);
        close(z.ask_retreat, 0.5);
        close(f.localized(412_000).unwrap().ask_retreat, 0.);
    }
    #[test]
    fn local_windows_handle_delayed_arrivals_and_restart_after_invalid_sources() {
        for invalid in [q(399, 0.), q(401, f64::NAN), q(901, 0.)] {
            let mut f = Spectrum::new();
            let mut tape = vec![q(1, 0.)];
            f.quote(tape[0]);
            for t in [
                100, 110, 120, 130, 170, 210, 299, 351, 352, 353, 369, 370, 400,
            ] {
                let b = q(t, (t % 19) as f64 / 20.);
                tape.push(b);
                f.quote(b);
                check_local(&mut f, &tape, 400_000);
            }
            assert!(f.localized(400_000).is_some());
            f.quote(invalid);
            assert!(f.localized(901_000).is_none());
            for t in 902..=907 {
                f.quote(q(t, (t - 902) as f64 / 8.));
            }
            assert!(f.features(907_000).is_some());
            assert!(f.localized(907_000).is_none());
            f.reset();
            assert!(f.localized(907_000).is_none());
        }
    }
    #[test]
    fn repeated_pulses_have_unit_power_and_positive_age_phase() {
        for (period, offset) in [(50, 2), (53, 5)] {
            let mut f = Spectrum::new();
            for j in 0..=4 {
                f.quote(q(1000 + j * period, j as f64 / 4. - 0.5));
            }
            let t = (1000 + 4 * period) * 1000;
            for age in [0, 12, 32, 33] {
                let x = f.features(t + age * 1000 + 999).unwrap();
                let angle = TAU * age as f64 / period as f64;
                close(x[0], if age < 33 { 0.0625 } else { 0. });
                close(x[1], if age < 33 { 0.25 } else { 0. });
                close(x[offset], angle.cos());
                close(x[offset + 1], angle.sin());
                close(x[offset + 2], 1.);
            }
        }
    }
    #[test]
    fn same_millisecond_replaces_the_visible_delta_and_remembers_price_switches() {
        let mut f = Spectrum::new();
        for t in 1..=4 {
            f.quote(q(t, t as f64 / 8.));
        }
        for _ in 0..5 {
            f.quote(q(4, 0.25));
            assert!(f.features(4000).is_none());
        }
        f.quote(q(5, 0.5));
        close(f.features(5000).unwrap()[1], 0.375);
        f.quote(q(5, 0.25));
        assert!(f.features(5000).is_none());
        f.quote(Top {
            bid: 99.,
            ..q(5, 0.75)
        });
        f.quote(q(5, 0.75));
        assert!(f.features(5000).is_none());
        f.quote(q(6, 0.5));
        close(f.features(6000).unwrap()[1], -0.125);
    }
    #[test]
    fn delayed_in_order_arrivals_never_revive_expired_local_flow() {
        let mut f = Spectrum::new();
        for t in 1..=7 {
            f.quote(q(t, t as f64 / 16.));
            if t >= 5 {
                let x = f.features(80_000).unwrap();
                assert_eq!(&x[..2], &[0., 0.]);
            }
        }
        f.quote(q(48, 0.));
        let x = f.features(80_000).unwrap();
        close(x[0], (7. / 16.) * (7. / 16.));
        close(x[1], -7. / 16.);
    }
    #[test]
    fn large_expired_impulse_does_not_cancel_small_remaining_energy() {
        let mut f = Spectrum::new();
        let mut tape = vec![q(1, 0.), q(2, 0.75)];
        for i in 1..=4 {
            tape.push(q(100 + 200 * i, 0.75 - i as f64 * 6e-9));
        }
        for &b in &tape {
            f.quote(b);
        }
        let now = 1_002_000;
        for (a, b) in f
            .features(now)
            .unwrap()
            .into_iter()
            .zip(direct(&tape, now).unwrap())
        {
            close(a, b);
        }
    }
    #[test]
    fn expiry_low_energy_and_discontinuities_drop_the_signal() {
        let mut f = Spectrum::new();
        let prime = |f: &mut Spectrum| {
            f.reset();
            for (i, t) in [1, 100, 300, 600, 800].into_iter().enumerate() {
                f.quote(q(t, i as f64 / 8.));
            }
            assert!(f.features(799_999).is_none());
            assert!(f.features(800_000).is_some());
        };
        prime(&mut f);
        assert!(f.features(1_099_999).is_some());
        assert!(f.features(1_100_000).is_none());
        f.reset();
        for t in 1..=5 {
            f.quote(q(t, t as f64 / 8.));
        }
        assert!(f.features(505_000).is_some());
        assert!(f.features(505_001).is_none());
        for b in [q(799, 0.), q(801, f64::NAN), q(1301, 0.)] {
            prime(&mut f);
            f.quote(b);
            assert!(f.features(1_301_000).is_none());
            assert!(f.history.is_empty());
        }
        prime(&mut f);
        f.reset();
        assert!(f.features(800_000).is_none());
        for t in 1..=6 {
            f.quote(q(t, t as f64 * 1e-10));
        }
        assert!(f.features(6000).is_none());
    }
}
