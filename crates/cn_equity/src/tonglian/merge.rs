//! Puts each channel back into exchange order.
//!
//! SZSE numbers orders and executions of a channel together but Tonglian sends
//! them as two streams, so either may run ahead.

use super::mdl::{Market, Tick};
use std::collections::BTreeMap;

/// How long a channel waits for a number before it counts as lost.
pub const WAIT_US: i64 = 500_000;

struct Channel {
    next: u64,
    pending: BTreeMap<u64, Tick>,
    /// When `next` began to hold up `pending`.
    since_us: i64,
    missing: u64,
}
impl Default for Channel {
    fn default() -> Self {
        Self {
            next: 1,
            pending: BTreeMap::new(),
            since_us: 0,
            missing: 0,
        }
    }
}
impl Channel {
    fn drain(&mut self, now_us: i64, emit: &mut impl FnMut(&Tick, bool)) {
        while let Some(entry) = self.pending.first_entry() {
            if *entry.key() != self.next {
                self.since_us = now_us;
                return;
            }
            let tick = entry.remove();
            self.next += 1;
            emit(&tick, self.missing > 0);
        }
    }
}
/// Channel numbers are unique across both markets' ranges only by market.
pub struct Merge {
    channels: Vec<Option<Box<Channel>>>,
    /// Channels with something pending, to keep `expire` cheap.
    waiting: Vec<usize>,
}
impl Default for Merge {
    fn default() -> Self {
        Self {
            channels: (0..2 << 16).map(|_| None).collect(),
            waiting: Vec::new(),
        }
    }
}
impl Merge {
    /// Calls `emit` for every tick that is now in order, and whether its channel
    /// lost ticks before. Repeated numbers are dropped.
    pub fn push(&mut self, tick: Tick, now_us: i64, emit: &mut impl FnMut(&Tick, bool)) {
        let index = usize::from(tick.channel) | usize::from(tick.market == Market::Szse) << 16;
        let channel = self.channels[index].get_or_insert_default();
        if tick.seq < channel.next {
            return;
        }
        if tick.seq == channel.next {
            channel.next += 1;
            emit(&tick, channel.missing > 0);
            channel.drain(now_us, emit);
            return;
        }
        if channel.pending.is_empty() {
            channel.since_us = now_us;
            if !self.waiting.contains(&index) {
                self.waiting.push(index);
            }
        }
        channel.pending.insert(tick.seq, tick);
    }
    /// Gives up on numbers that are overdue. Call it regularly.
    pub fn expire(&mut self, now_us: i64, emit: &mut impl FnMut(&Tick, bool)) {
        let channels = &mut self.channels;
        self.waiting.retain(|&index| {
            let Some(channel) = channels[index].as_mut() else {
                return false;
            };
            if let Some((&first, _)) = channel.pending.first_key_value() {
                if now_us - channel.since_us >= WAIT_US {
                    channel.missing += first - channel.next;
                    channel.next = first;
                    channel.drain(now_us, emit);
                }
            }
            !channel.pending.is_empty()
        });
    }
    /// Market, channel, next number and lost ticks of each channel in use.
    pub fn status(&self) -> impl Iterator<Item = (Market, u16, u64, u64)> + '_ {
        self.channels.iter().enumerate().filter_map(|(i, channel)| {
            let channel = channel.as_ref()?;
            let market = if i >> 16 == 0 {
                Market::Sse
            } else {
                Market::Szse
            };
            Some((market, i as u16, channel.next, channel.missing))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::mdl::Event;
    use super::*;

    fn tick(channel: u16, seq: u64) -> Tick {
        Tick {
            market: Market::Szse,
            event: Event::Other,
            channel,
            symbol: *b"000001",
            seq,
            buy_id: 0,
            sell_id: 0,
            price_e4: 0,
            quantity: 0,
            exchange_ts_us: 0,
        }
    }
    #[test]
    fn restores_order_within_a_channel() {
        let mut merge = Merge::default();
        let mut out = Vec::new();
        for seq in [2, 3, 1, 1, 5, 4, 2, 6] {
            merge.push(tick(2011, seq), 0, &mut |t, gap| out.push((t.seq, gap)));
        }
        merge.push(tick(2012, 1), 0, &mut |t, gap| out.push((t.seq + 100, gap)));
        let want: Vec<_> = [1, 2, 3, 4, 5, 6, 101].map(|seq| (seq, false)).into();
        assert_eq!(out, want);
        merge.expire(i64::MAX / 2, &mut |_, _| panic!("nothing is pending"));
    }
    #[test]
    fn a_lost_number_holds_the_channel_only_for_a_while() {
        let mut merge = Merge::default();
        let mut out = Vec::new();
        let mut emit = |t: &Tick, gap| out.push((t.seq, gap));
        merge.push(tick(2011, 1), 0, &mut emit);
        merge.push(tick(2011, 4), 10, &mut emit);
        merge.push(tick(2011, 5), 20, &mut emit);
        merge.expire(9 + WAIT_US, &mut emit);
        merge.expire(10 + WAIT_US, &mut emit);
        merge.push(tick(2011, 3), 0, &mut emit);
        merge.push(tick(2011, 6), 0, &mut emit);
        assert_eq!(out, [(1, false), (4, true), (5, true), (6, true)]);
        let status: Vec<_> = merge.status().collect();
        assert_eq!(status, [(Market::Szse, 2011, 7, 2)]);
    }
}
