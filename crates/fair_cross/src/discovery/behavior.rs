//! 一档只看得见净变化。扣除已送达的同价主动成交，保留被动补量和减量的方向。
use crate::{Top, MAX_AGE};
use serde::Serialize;

#[derive(Clone, Copy, Default, Debug, Serialize, serde::Deserialize)]
pub struct Behavior {
    pub source_us: i64,
    /// 当前价格不动，净增量为正，净减量为负，按上一帧该侧数量归一。
    pub bid_change: f64,
    pub ask_change: f64,
    pub print_bid: f64,
    pub print_ask: f64,
    pub refill_bid: f64,
    pub refill_ask: f64,
    /// 取值 -1、0、1。双边反向变化且区间内未观察到成交。
    pub rotation: i8,
    pub strength: f64,
}
impl Behavior {
    pub(super) fn pressure(self) -> f64 {
        (self.bid_change - self.ask_change).clamp(-2., 2.)
    }
}
#[derive(Default)]
pub(super) struct Flow {
    top: Option<Top>,
    last_print: i64,
    traded: [f64; 2],
    pulse: Option<Behavior>,
    first_second: Option<i64>,
    from: i64,
    pub events: u64,
    pub late: u64,
}
impl Flow {
    pub fn reset(&mut self) {
        *self = Self {
            events: self.events,
            late: self.late,
            ..Default::default()
        }
    }
    pub fn trade(&mut self, t: i64, side: i8, price: f64, qty: f64) {
        self.last_print = self.last_print.max(t);
        let Some(q) = self.top else { return };
        // 迟到成交不能倒改已发出的决策，只清除当前仍存活的提示。
        if t / 1000 >= self.from / 1000
            && t / 1000 <= q.source_us / 1000
            && self.pulse.take().is_some()
        {
            self.late += 1;
        }
        if t < q.source_us {
            return;
        }
        if side < 0 && price == q.bid {
            self.traded[0] += qty
        }
        if side > 0 && price == q.ask {
            self.traded[1] += qty
        }
    }
    pub fn quote(&mut self, q: Top) -> bool {
        let prev = self.top.replace(q);
        let [vb, va] = std::mem::take(&mut self.traded);
        self.pulse = None;
        let Some(p) = prev else { return false };
        self.from = p.source_us;
        // 成交流快于报价流时，无法将累计成交量拆给旧报价，跳过这次归因。
        if self.last_print == 0
            || self.last_print / 1000 > q.source_us / 1000
            || q.source_us / 1000 <= p.source_us / 1000
            || q.source_us - p.source_us > MAX_AGE
            || q.bid != p.bid
            || q.ask != p.ask
        {
            return false;
        }
        let b = (q.bid_size - p.bid_size) / p.bid_size;
        let a = (q.ask_size - p.ask_size) / p.ask_size;
        let pb = vb / p.bid_size;
        let pa = va / p.ask_size;
        if ![b, a, pb, pa, b + pb, a + pa].iter().all(|x| x.is_finite()) {
            return false;
        }
        let second = q.source_us / 1_000_000;
        let event = self.last_print / 1000 < p.source_us / 1000
            && self.first_second != Some(second)
            && b * a < 0.
            && b.abs().min(a.abs()) >= 0.1 - 1e-12;
        if event {
            self.events += 1;
            self.first_second = Some(second);
        }
        self.pulse = Some(Behavior {
            source_us: q.source_us,
            bid_change: b + pb,
            ask_change: a + pa,
            print_bid: pb,
            print_ask: pa,
            refill_bid: if pb > 0. { (b + pb).max(0.) } else { 0. },
            refill_ask: if pa > 0. { (a + pa).max(0.) } else { 0. },
            rotation: if event {
                if b > 0. {
                    1
                } else {
                    -1
                }
            } else {
                0
            },
            strength: if event { b.abs().min(a.abs()) } else { 0. },
        });
        event
    }
    pub fn visible(&self, now: i64) -> Option<Behavior> {
        self.pulse
            .filter(|p| (0..100_000).contains(&(now - p.source_us)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn q(t: i64, b: f64, a: f64) -> Top {
        Top {
            source_us: t,
            bid: 100.,
            ask: 101.,
            bid_size: b,
            ask_size: a,
        }
    }
    #[test]
    fn same_price_event_is_causal_unique_and_expires() {
        let mut f = Flow::default();
        f.trade(1000, 1, 101., 1.);
        f.quote(q(2000, 10., 10.));
        assert!(f.quote(q(3000, 11., 9.)));
        assert_eq!(f.visible(3000).unwrap().rotation, 1);
        assert!(f.visible(103000).is_none());
        f.trade(3000, 1, 101., 1.);
        assert!(f.visible(4000).is_none());
        assert_eq!(f.late, 1);
        assert!(!f.quote(q(5000, 8., 12.)));
        assert!(!f.quote(q(6000, 11., 9.)));
        assert_eq!(f.visible(6000).unwrap().rotation, 0);
        f.quote(q(1_002_000, 11., 9.));
        assert!(f.quote(q(1_003_000, 8., 12.)));
        assert_eq!(f.visible(1_003_000).unwrap().rotation, -1);
        f.reset();
        assert!(!f.quote(q(1_004_000, 11., 9.)));
        assert!(f.visible(1_004_000).is_none());
    }
    #[test]
    fn prints_explain_consumption_but_not_replenishment() {
        let mut f = Flow::default();
        f.quote(q(1000, 10., 10.));
        f.trade(2000, 1, 101., 4.);
        assert!(!f.quote(q(3000, 12., 8.)));
        let b = f.visible(3000).unwrap();
        assert_eq!(b.refill_ask, 0.2);
        assert_eq!(b.ask_change, 0.2);
        f.trade(3900, -1, 100., 2.);
        assert!(!f.quote(q(4000, 10., 12.)));
        assert_eq!(f.visible(4000).unwrap().bid_change, 0.);
        assert!(!f.quote(q(4001, 13., 9.)));
        assert!(f.visible(4001).is_none());
    }
}
