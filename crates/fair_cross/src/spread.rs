//! 跨所往返与配对估值。盘前按合约、场所和时段整理，盘中不分配、不查文件。
use crate::{midnight, Top, DAY_US};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Regime {
    Insufficient,
    Asymmetric,
    Unconfirmed,
    TwoSided,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub days: u8,
    pub starts: u32,
    pub low: u32,
    pub high: u32,
    pub low_flip: u32,
    pub high_flip: u32,
    pub width_bp: Option<f64>,
    pub selected: bool,
}
impl History {
    pub fn regime(self) -> Regime {
        if self.days < 3 || self.starts < 30 || self.width_bp.is_none() {
            Regime::Insufficient
        } else if self.low.min(self.high) < 3 {
            Regime::Asymmetric
        } else if self.low_flip.min(self.high_flip) == 0 {
            Regime::Unconfirmed
        } else {
            Regime::TwoSided
        }
    }
    fn validate(self) -> Result<()> {
        ensure!(
            self.days <= 5
                && self.starts <= 5 * 1440
                && self.low.saturating_add(self.high) <= self.starts
                && self.low_flip <= self.low
                && self.high_flip <= self.high
                && self.width_bp.is_none_or(|w| w.is_finite() && w >= 0.)
                && (!self.selected || self.regime() == Regime::TwoSided),
            "invalid spread history"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub day: String,
    pub history_days: [String; 5],
    pub windows: Vec<Window>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub symbol: String,
    pub venue: usize,
    pub start_us: i64,
    pub end_us: i64,
    pub history: History,
}

#[derive(Clone, Copy, Debug)]
struct Block {
    start: i64,
    end: i64,
    history: History,
}
#[derive(Default)]
pub struct Calendar {
    windows: Vec<[Vec<Block>; 2]>,
}
impl Schedule {
    pub fn prepare(self, symbols: &[&str], start: i64) -> Result<Calendar> {
        let day = midnight(&self.day)?;
        ensure!(
            (day..day + DAY_US).contains(&start),
            "spread day and trading day differ"
        );
        let mut prior = None;
        for d in &self.history_days {
            let stamp = midnight(d)?;
            ensure!(
                stamp < day && prior.is_none_or(|p| p < stamp),
                "overlapping spread history"
            );
            prior = Some(stamp);
        }
        let mut windows = Vec::<[Vec<Block>; 2]>::with_capacity(symbols.len());
        windows.resize_with(symbols.len(), Default::default);
        for w in self.windows {
            let i = symbols
                .iter()
                .position(|s| *s == w.symbol)
                .ok_or_else(|| anyhow::anyhow!("unknown spread symbol"))?;
            ensure!(
                w.venue < 2
                    && w.start_us >= day
                    && w.end_us <= day + DAY_US
                    && w.start_us < w.end_us,
                "invalid spread venue or window"
            );
            w.history.validate()?;
            let list = &mut windows[i][w.venue];
            ensure!(list.len() < 24, "too many spread windows");
            list.push(Block {
                start: w.start_us,
                end: w.end_us,
                history: w.history,
            });
        }
        for v in windows.iter_mut().flatten() {
            v.sort_unstable_by_key(|b| b.start);
            ensure!(
                v.windows(2).all(|w| w[0].end <= w[1].start),
                "overlapping spread sessions"
            );
        }
        Ok(Calendar { windows })
    }
}
impl Calendar {
    #[inline]
    pub fn get(&self, asset: usize, venue: usize, now: i64) -> Option<History> {
        let list = self.windows.get(asset)?.get(venue)?;
        let block = list.get(list.partition_point(|b| b.end <= now))?;
        (block.start <= now).then_some(block.history)
    }
}

/// 仅有本所和 RX 同量反向库存时才用两腿持仓均价进行整组试算。
/// 订单回报只有累计数量与限价。买不高于限价、卖不低于限价，按最差边界及角色费率记账。
#[derive(Default, Clone, Copy, Debug)]
pub struct PositionCost {
    signed_lots: i64,
    cash: Option<f64>,
}
impl PositionCost {
    pub fn update(&mut self, delta: i64, after: i64, fill: Option<(f64, f64)>) {
        if delta == 0 {
            return;
        }
        if after == 0 {
            *self = Self::default();
            return;
        }
        let old = self.signed_lots;
        self.signed_lots = after;
        if old.checked_add(delta) != Some(after) || (old != 0 && after.signum() != old.signum()) {
            self.cash = None;
            return;
        }
        if old != 0 && delta.signum() != old.signum() {
            // 减仓沿用残余持仓的原始均价，绝不把平仓现金流再次记入剩余库存。
            return;
        }
        let next = fill.and_then(|(px, fee)| {
            let amount = px * (-(delta.signum() as f64) - fee * 1e-4);
            (px.is_finite() && px > 0. && fee.abs() < 1e4 && amount.is_finite()).then_some(amount)
        });
        self.cash = if old == 0 {
            next
        } else {
            self.cash
                .zip(next)
                .map(|(a, b)| a + (b - a) * (delta as f64 / after as f64))
                .filter(|c| c.is_finite())
        };
    }
    pub fn cash(self, lots: i64) -> Option<f64> {
        (lots != 0 && self.signed_lots == lots)
            .then_some(self.cash)
            .flatten()
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct RoundTrip {
    pub entry_bp: f64,
    pub close_maker_bp: f64,
    pub close_taker_bp: f64,
    pub maker_bp: f64,
    pub taker_bp: f64,
    pub funding_reserve_bp: f64,
    pub depth_ok: bool,
    pub clears: bool,
    pub applied: bool,
}
pub struct Exit {
    pub side: i8,
    pub quantity: f64,
    pub sat_price: f64,
    pub rx: Top,
    pub sat_maker_bp: f64,
    pub rx_maker_bp: f64,
    pub rx_taker_bp: f64,
    pub funding_reserve_bp: f64,
    pub buffer_bp: f64,
}
impl Exit {
    pub fn estimate(self, entry_cash: f64) -> Option<RoundTrip> {
        let s = f64::from(self.side);
        let p = self.sat_price;
        let (make, take, depth) = if self.side > 0 {
            (self.rx.ask, self.rx.bid, self.rx.bid_size)
        } else {
            (self.rx.bid, self.rx.ask, self.rx.ask_size)
        };
        if !self.rx.valid()
            || !matches!(self.side, -1 | 1)
            || !p.is_finite()
            || p <= 0.
            || !self.quantity.is_finite()
            || self.quantity <= 0.
            || !self.funding_reserve_bp.is_finite()
            || self.funding_reserve_bp < 0.
            || !self.buffer_bp.is_finite()
            || self.buffer_bp < 0.
        {
            return None;
        }
        let entry_bp = 1e4 * entry_cash / p;
        let close = |px, fee| (1e4 * s * (px - p) - fee * px) / p - self.sat_maker_bp;
        let close_maker_bp = close(make, self.rx_maker_bp);
        let close_taker_bp = close(take, self.rx_taker_bp);
        let maker_bp = entry_bp + close_maker_bp - self.funding_reserve_bp;
        let taker_bp = entry_bp + close_taker_bp - self.funding_reserve_bp;
        if ![entry_bp, close_maker_bp, close_taker_bp, maker_bp, taker_bp]
            .iter()
            .all(|v| v.is_finite())
        {
            return None;
        }
        let depth_ok = depth >= self.quantity;
        Some(RoundTrip {
            entry_bp,
            close_maker_bp,
            close_taker_bp,
            maker_bp,
            taker_bp,
            funding_reserve_bp: self.funding_reserve_bp,
            depth_ok,
            clears: depth_ok && maker_bp.min(taker_bp) > self.buffer_bp,
            applied: false,
        })
    }
}

/// 不把同一 RX 库存拆给不同卫星所。发生混仓后等真实持仓全平再建成本链。
#[derive(Default, Clone, Copy, Debug)]
pub struct PairCosts {
    legs: [PositionCost; 3],
    mixed: bool,
}
impl PairCosts {
    pub fn update(
        &mut self,
        venue: usize,
        delta: i64,
        positions: [i64; 3],
        fill: Option<(f64, f64)>,
    ) {
        if positions == [0; 3] {
            *self = Self::default();
            return;
        }
        self.mixed |= positions[0] != 0 && positions[1] != 0;
        self.legs[venue].update(delta, positions[venue], fill);
    }
    pub fn entry(&self, venue: usize, positions: [i64; 3]) -> Option<f64> {
        if self.mixed
            || venue >= 2
            || positions[1 - venue] != 0
            || positions[venue].checked_neg() != Some(positions[2])
        {
            return None;
        }
        Some(self.legs[venue].cash(positions[venue])? + self.legs[2].cash(positions[2])?)
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Spread {
    pub intraday: bool,
    pub slow_bp: Option<f64>,
    pub deviation_bp: Option<f64>,
    pub regime: Regime,
    pub width_bp: Option<f64>,
    pub selected: bool,
}
impl Spread {
    pub fn observe(history: Option<History>, slow: Option<f64>, raw: f64) -> Option<Self> {
        let slow_bp = slow.filter(|x| x.is_finite());
        if history.is_none() && slow_bp.is_none() {
            return None;
        }
        Some(Self {
            intraday: false,
            slow_bp,
            deviation_bp: slow_bp.map(|x| raw - x).filter(|x| x.is_finite()),
            regime: history.map_or(Regime::Insufficient, History::regime),
            width_bp: history.and_then(|h| h.width_bp),
            selected: history.is_some_and(|h| h.selected),
        })
    }
    /// 历史有证据且此刻在合适一侧才给建仓偏好，未观测将整次比较降为中性。
    pub fn preference(self, side: i8) -> Option<bool> {
        if self.regime == Regime::Insufficient {
            return None;
        }
        let aligned = f64::from(side) * self.deviation_bp? < 0.;
        Some(self.selected && self.regime == Regime::TwoSided && aligned)
    }
}

const MINUTE: i64 = 60_000_000;
/// 盘中冷启动。只统计当前连续交易段已完成的偏离，跨缺口不接续。
#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intraday {
    pub samples: u8,
    pub width_bp: Option<f64>,
    pub low: u8,
    pub high: u8,
    pub low_flip: u8,
    pub high_flip: u8,
}
impl Intraday {
    pub fn regime(self) -> Regime {
        if self.samples < 5 || self.width_bp.is_none_or(|x| !x.is_finite() || x < 0.) {
            Regime::Insufficient
        } else if self.low.min(self.high) < 3 {
            Regime::Asymmetric
        } else if self.low_flip.min(self.high_flip) == 0 {
            Regime::Unconfirmed
        } else {
            Regime::TwoSided
        }
    }
}
#[derive(Clone, Copy, Default)]
struct Sample {
    minute: i64,
    residual: f64,
    side: i8,
    flip: bool,
    done: bool,
}
#[derive(Default)]
pub(crate) struct Rolling {
    closed: i64,
    samples: [Sample; 15],
    snapshot: Intraday,
    active: Option<(i64, f64, i8)>,
    armed_after: Option<(f64, i8)>,
}
impl Rolling {
    fn snapshot(&mut self, minute: i64) {
        let mut s = Intraday::default();
        let mut a = [0.; 15];
        for row in self.samples {
            if row.minute == 0 || row.minute <= minute - 15 {
                continue;
            }
            a[s.samples as usize] = row.residual;
            s.samples += 1;
            if row.done {
                if row.side < 0 {
                    s.low += 1;
                    s.low_flip += u8::from(row.flip);
                }
                if row.side > 0 {
                    s.high += 1;
                    s.high_flip += u8::from(row.flip);
                }
            }
        }
        let n = s.samples as usize;
        if n >= 2 {
            a[..n].sort_unstable_by(f64::total_cmp);
            let q = |p: f64| {
                let r = p * (n - 1) as f64;
                let i = r as usize;
                a[i] + (a[i + 1] - a[i]) * r.fract()
            };
            s.width_bp = Some(q(0.9) - q(0.1));
        }
        self.snapshot = s;
    }
    /// 每次只处理已接收的盘口；闭合分钟的末笔升贴水只入样一次。
    pub(crate) fn update(
        &mut self,
        now: i64,
        bar: Option<(i64, f64, f64)>,
        raw: Option<f64>,
    ) -> Option<Intraday> {
        let raw = raw.filter(|x| x.is_finite());
        if let (Some(x), Some((center, side))) = (raw, self.armed_after) {
            if f64::from(side) * (x - center) <= 1. {
                self.armed_after = None;
            }
        }
        if let Some((t, center, side)) = self.active {
            let flip = now > t
                && now - t <= MINUTE
                && raw.is_some_and(|x| f64::from(side) * (x - center) <= -3.);
            if flip || now - t >= MINUTE {
                let idx = (self.closed % 15) as usize;
                self.samples[idx].flip = flip;
                self.samples[idx].done = true;
                self.active = None;
                self.snapshot(self.closed);
            }
        }
        let (end, close, slow) = bar?;
        let minute = end / MINUTE;
        if minute > self.closed {
            if minute > self.closed + 1 {
                *self = Self::default();
            }
            // 前一观察被新分钟截断时保留右删失，不把它记作未回归。
            self.active = None;
            self.closed = minute;
            let mut row = Sample {
                minute,
                residual: close - slow,
                ..Default::default()
            };
            if let Some(x) = raw.filter(|_| self.armed_after.is_none()) {
                let d = x - slow;
                if d.abs() >= 3. {
                    row.side = if d > 0. { 1 } else { -1 };
                    self.active = Some((now, slow, row.side));
                    self.armed_after = Some((slow, row.side));
                }
            }
            self.samples[(minute % 15) as usize] = row;
            self.snapshot(minute);
        }
        Some(self.snapshot)
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub struct Center {
    pub slow_bp: Option<f64>,
    pub intraday: Option<Intraday>,
}
impl Spread {
    pub fn from_center(h: Option<History>, center: Center, raw: f64) -> Option<Self> {
        let mut p = Self::observe(h, center.slow_bp, raw)?;
        if p.regime == Regime::Insufficient {
            if let Some(day) = center.intraday {
                p.intraday = true;
                p.regime = day.regime();
                p.width_bp = day.width_bp;
                p.selected = false;
            }
        }
        Some(p)
    }
    /// 仅比较同来源、同方向的机会。五日表用横截面入选标记，盘中用两所各自的有效振幅。
    pub fn priority(self, side: i8) -> Option<(bool, f64)> {
        if self.intraday {
            if self.regime != Regime::TwoSided || f64::from(side) * self.deviation_bp? >= 0. {
                return None;
            }
            Some((true, self.width_bp?))
        } else {
            Some((false, if self.preference(side)? { 1. } else { 0. }))
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn live_spread_uses_only_visible_crossings_and_distinct_bars() {
        let mut r = Rolling::default();
        for j in 0..6 {
            let t = (j + 100) * MINUTE;
            let d = if j % 2 == 0 { 4. } else { -4. };
            let bar = Some((t, d, 0.));
            let first = r.update(t + 500000, bar, Some(d)).unwrap();
            assert_eq!(first.samples, j as u8 + 1);
            assert_eq!(u64::from(first.high_flip + first.low_flip), j as u64);
            assert_ne!(first.regime(), Regime::TwoSided);
            let after = r.update(t + 1000000, bar, Some(-d)).unwrap();
            if j == 5 {
                assert_eq!(after.regime(), Regime::TwoSided);
                assert_eq!(after.width_bp, Some(8.));
                let s = Spread::from_center(
                    None,
                    Center {
                        intraday: Some(after),
                        slow_bp: Some(0.),
                    },
                    -5.,
                )
                .unwrap();
                assert_eq!(s.priority(1), Some((true, 8.)));
                assert_eq!(s.priority(-1), None);
            }
        }
        let t = 109 * MINUTE;
        let cold = r.update(t + 500000, Some((t, 0., 0.)), Some(0.)).unwrap();
        assert_eq!(cold.samples, 1);
        assert_eq!(cold.regime(), Regime::Insufficient);
        assert!(cold.width_bp.is_none());
    }
    #[test]
    fn no_flip_on_center_drift_or_expired_path() {
        let mut r = Rolling::default();
        let t = 99 * MINUTE;
        r.update(t + 500000, Some((t, -5., 0.)), Some(-5.));
        let v = r
            .update(t + MINUTE + 500001, Some((t + MINUTE, 5., 5.)), Some(5.))
            .unwrap();
        assert_eq!((v.low, v.low_flip), (1, 0));
    }
}
