//! Same-symbol causal strict-cross estimate. Slots are addressed by absolute exchange time.
use super::{fresh, Quote, Side, REVIEW_US};

const LOOKBACK: i64 = 48 * 3600 * 1_000_000 / REVIEW_US;
const FIVE_MIN: i64 = 20;

#[derive(Clone, Copy, Default)]
struct Range {
    low: f64,
    high: f64,
}
impl Range {
    fn add(&mut self, price: f64) {
        if self.low == 0.0 || price < self.low {
            self.low = price;
        }
        self.high = self.high.max(price);
    }
    fn merge(&mut self, other: Self) {
        if other.low > 0.0 {
            self.add(other.low);
            self.add(other.high);
        }
    }
    fn extreme(self, side: Side) -> f64 {
        match side {
            Side::Buy => self.low,
            Side::Sell => self.high,
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Bar {
    slot: i64,
    trades: Range,
    after_delay: Range,
    bid: f64,
    ask: f64,
    quote_us: i64,
    arrival_bid: f64,
    arrival_ask: f64,
}

#[derive(Default)]
pub(in super::super) struct History {
    bars: Vec<Bar>,
}

impl History {
    fn bar_mut(&mut self, slot: i64) -> &mut Bar {
        if self.bars.is_empty() {
            self.bars
                .resize((LOOKBACK + FIVE_MIN + 1) as usize, Bar::default());
        }
        let index = slot as usize % self.bars.len();
        let bar = &mut self.bars[index];
        if bar.slot != slot {
            *bar = Bar {
                slot,
                ..Bar::default()
            };
        }
        bar
    }
    fn get(&self, slot: i64) -> Option<&Bar> {
        if slot < 0 || self.bars.is_empty() {
            return None;
        }
        self.bars
            .get(slot as usize % self.bars.len())
            .filter(|b| b.slot == slot)
    }
    pub(in super::super) fn trade(&mut self, ts: i64, price: f64) {
        if ts <= 0 || !price.is_finite() || price <= 0.0 {
            return;
        }
        let bar = self.bar_mut(ts / REVIEW_US);
        bar.trades.add(price);
        if ts % REVIEW_US >= 2_000_000 {
            bar.after_delay.add(price);
        }
    }
    pub(in super::super) fn quote(&mut self, now: i64, q: Quote) {
        if !fresh(&q, now) {
            return;
        }
        let bar = self.bar_mut(now / REVIEW_US);
        bar.bid = q.bid;
        bar.ask = q.ask;
        bar.quote_us = q.ts;
        if (1_000_000..2_000_000).contains(&(now % REVIEW_US)) {
            bar.arrival_bid = q.bid;
            bar.arrival_ask = q.ask;
        }
    }

    fn scale(&self, start: i64, tick: f64) -> Option<f64> {
        let mut range = Range::default();
        for slot in start - FIVE_MIN..start {
            let bar = self.get(slot)?;
            if bar.trades.low == 0.0 {
                return None;
            }
            range.merge(bar.trades);
        }
        Some((range.high - range.low).max(tick))
    }

    pub(super) fn improves(
        &self,
        now: i64,
        end: i64,
        side: Side,
        old: f64,
        top: f64,
        opposite: f64,
        tick: f64,
    ) -> bool {
        let slot = now / REVIEW_US;
        let horizon = (end - now) / REVIEW_US;
        if horizon <= 0 {
            return false;
        }
        let sign = if side == Side::Buy { 1.0 } else { -1.0 };
        let distance = sign * (top - old);
        if distance <= 0.0 {
            return false;
        }
        let Some(current) = self.scale(slot, tick) else {
            return false;
        };
        let mut keep = 0.0;
        let mut replace = 0.0;
        let mut weight = 0.0;
        let first = super::ceil_div((slot - LOOKBACK).max(FIVE_MIN), FIVE_MIN) * FIVE_MIN;
        for start in (first..=slot - horizon).step_by(FIVE_MIN as usize) {
            let Some(anchor) = self.get(start - 1) else {
                continue;
            };
            if anchor.quote_us < start * REVIEW_US - 1_000_000 {
                continue;
            }
            let Some(scale) = self.scale(start, tick) else {
                continue;
            };
            let price = if side == Side::Buy {
                anchor.bid
            } else {
                anchor.ask
            };
            if price <= 0.0 {
                continue;
            }
            let mut hold = Range::default();
            let mut repost = Range::default();
            let mut complete = true;
            for i in start..start + horizon {
                let Some(bar) = self.get(i).filter(|b| b.trades.low > 0.0) else {
                    complete = false;
                    break;
                };
                hold.merge(bar.trades);
                repost.merge(if i == start {
                    bar.after_delay
                } else {
                    bar.trades
                });
            }
            if !complete {
                continue;
            }
            let historical = scale / price;
            let relative = current / top;
            let w = historical.min(relative) / historical.max(relative);
            weight += w;
            let threshold = (distance * scale / current / tick).round().max(1.0);
            if (sign * (price - hold.extreme(side)) / tick).round() > threshold {
                keep += w;
            }
            let arrival = self.get(start).expect("complete sample");
            let passive = arrival.arrival_bid > 0.0
                && match side {
                    Side::Buy => price < arrival.arrival_ask,
                    Side::Sell => price > arrival.arrival_bid,
                };
            if passive && repost.low > 0.0 && sign * (price - repost.extreme(side)) > tick * 0.5 {
                replace += w;
            }
        }
        let saving = |px| sign * (opposite - px) + 0.0003 * opposite - 0.0001 * px;
        weight >= 1.0 && replace > keep && replace * saving(top) > keep * saving(old)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paired_strict_cross_needs_finished_windows_and_counts_touches_as_misses() {
        // One closed historical origin with scale identical to today's and an executable repost.
        for (side, old, top, opp, extreme, touch) in [
            (Side::Buy, 98., 100., 101., 99., 100.),
            (Side::Sell, 103., 101., 100., 102., 101.),
        ] {
            let mut h = History::default();
            for slot in 0..=60 {
                let ts = slot * REVIEW_US;
                h.trade(ts + 2_000_000, 100.);
                let bid = 100.;
                let ask = 101.;
                for t in [ts + 1_500_000, ts + REVIEW_US - 1] {
                    h.quote(
                        t,
                        Quote {
                            bid,
                            ask,
                            ts: t,
                            ..Default::default()
                        },
                    );
                }
            }
            // Baseline scale is one tick; no future sample may enter.
            let now = 60 * REVIEW_US;
            h.trade(now + 2_500_000, extreme);
            h.trade(40 * REVIEW_US + 2_500_000, touch);
            assert!(!h.improves(now, now + REVIEW_US, side, old, top, opp, 1.));
            h.trade(20 * REVIEW_US + 2_500_000, extreme);
            assert!(h.improves(now, now + REVIEW_US, side, old, top, opp, 1.));
            assert!(!h.improves(now, now + REVIEW_US - 1, side, old, top, opp, 1.));
            assert!(!h.improves(now, now + REVIEW_US, side, top, top, opp, 1.));
        }
    }
}
