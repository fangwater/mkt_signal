//! From raw ticks to the published ten-level books.

use super::book::{Books, Side10};
use super::mdl::{Market, Side, Tick};
use super::merge::Merge;

/// Bids reach asks: a call auction or a halt. The best prices are not tradable.
pub const CROSSED: u8 = 1;
/// The channel lost ticks today, so the book may be wrong.
pub const GAP: u8 = 2;

/// An SZSE order arrives before its own trades and crosses the book for a
/// moment. Only a book that stays crossed this long is published as such.
const CROSSED_HOLD_US: i64 = 1_000_000;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Depth {
    pub exchange_ts_us: i64,
    /// When the tick behind this book was received.
    pub recv_ts_us: i64,
    /// Number of that tick in its channel.
    pub seq: u64,
    /// 1e-4 yuan; 0 before the first trade.
    pub last_e4: i64,
    pub volume: i64,
    pub turnover_e4: i64,
    pub trades: i64,
    pub bids: Side10,
    pub asks: Side10,
    pub channel: u16,
    /// `Market` as a number: 1 SSE, 2 SZSE.
    pub market: u8,
    /// `CROSSED`, `GAP`.
    pub flags: u8,
    pub symbol: [u8; 6],
    pub reserved: [u8; 6],
}
impl Depth {
    fn same_book(&self, other: &Self) -> bool {
        self.trades == other.trades
            && self.flags == other.flags
            && self.bids == other.bids
            && self.asks == other.asks
    }
}

#[derive(Default)]
struct Published {
    depth: Depth,
    crossed_since: Option<i64>,
}
/// Everything between the parser and the publisher.
pub struct Builder {
    merge: Merge,
    output: Output,
}
struct Output {
    books: Books,
    published: Vec<Published>,
}
impl Output {
    fn tick(&mut self, tick: &Tick, gap: bool, now_us: i64, emit: &mut impl FnMut(&Depth)) {
        let Some((index, book)) = self.books.apply(tick) else {
            return;
        };
        if index >= self.published.len() {
            self.published.resize_with(index + 1, Published::default);
        }
        let published = &mut self.published[index];
        let crossed = book.crossed();
        if crossed {
            let since = *published.crossed_since.get_or_insert(tick.exchange_ts_us);
            if tick.exchange_ts_us - since < CROSSED_HOLD_US {
                return;
            }
        } else {
            published.crossed_since = None;
        }
        let depth = Depth {
            exchange_ts_us: tick.exchange_ts_us,
            recv_ts_us: now_us,
            seq: tick.seq,
            last_e4: book.last_e4,
            volume: book.volume,
            turnover_e4: book.turnover_e4,
            trades: book.trades,
            bids: book.side(Side::Buy),
            asks: book.side(Side::Sell),
            channel: tick.channel,
            market: tick.market as u8,
            flags: u8::from(crossed) * CROSSED + u8::from(gap) * GAP,
            symbol: tick.symbol,
            reserved: [0; 6],
        };
        if !depth.same_book(&published.depth) {
            emit(&depth);
            published.depth = depth;
        }
    }
}
impl Builder {
    /// Books for `securities` only, or for every security when it is empty.
    pub fn new(securities: &[(Market, [u8; 6])]) -> Self {
        Self {
            merge: Merge::default(),
            output: Output {
                books: Books::new(securities),
                published: Vec::new(),
            },
        }
    }
    pub fn push(&mut self, tick: Tick, now_us: i64, emit: &mut impl FnMut(&Depth)) {
        let output = &mut self.output;
        self.merge.push(tick, now_us, &mut |tick, gap| {
            output.tick(tick, gap, now_us, emit)
        });
    }
    /// Gives up on overdue ticks. Call it regularly, also when nothing arrives.
    pub fn expire(&mut self, now_us: i64, emit: &mut impl FnMut(&Depth)) {
        let output = &mut self.output;
        self.merge.expire(now_us, &mut |tick, gap| {
            output.tick(tick, gap, now_us, emit)
        });
    }
    pub fn merge(&self) -> &Merge {
        &self.merge
    }
}

#[cfg(test)]
mod tests {
    use super::super::mdl::{Event, OrderType};
    use super::*;

    struct Fixture {
        builder: Builder,
        out: Vec<Depth>,
        seq: u64,
        now_us: i64,
    }
    impl Fixture {
        fn new() -> Self {
            Self {
                builder: Builder::new(&[]),
                out: Vec::new(),
                seq: 0,
                now_us: 0,
            }
        }
        fn push(&mut self, event: Event, buy: u64, sell: u64, price_e4: i64, quantity: i64) -> u64 {
            self.seq += 1;
            let (buy_id, sell_id) = match event {
                Event::Add(Side::Buy, _) => (self.seq, 0),
                Event::Add(Side::Sell, _) => (0, self.seq),
                _ => (buy, sell),
            };
            let tick = Tick {
                market: Market::Szse,
                event,
                channel: 2011,
                symbol: *b"300001",
                seq: self.seq,
                buy_id,
                sell_id,
                price_e4,
                quantity,
                exchange_ts_us: self.now_us,
            };
            let out = &mut self.out;
            self.builder.push(tick, self.now_us, &mut |d| out.push(*d));
            self.seq
        }
        fn add(&mut self, side: Side, kind: OrderType, price_e4: i64, quantity: i64) -> u64 {
            self.push(Event::Add(side, kind), 0, 0, price_e4, quantity)
        }
        /// Price, quantity and orders of the best levels last published.
        fn best(&self) -> [(i64, i64, i64); 2] {
            let last = self.out.last().unwrap();
            [last.bids[0], last.asks[0]].map(|l| (l.price_e4, l.quantity, l.orders))
        }
    }
    use OrderType::{BestOwn, Limit};
    use Side::*;

    #[test]
    fn market_orders_rest_at_the_opposite_best() {
        let mut x = Fixture::new();
        x.add(Buy, Limit, 100_000, 100);
        let ask = x.add(Sell, Limit, 100_500, 100);
        let published = x.out.len();
        let market = x.add(Buy, OrderType::Market, 0, 300);
        // Crossed until its trade arrives, so nothing is published.
        assert_eq!(x.out.len(), published);
        x.push(Event::Trade, market, ask, 100_500, 100);
        assert_eq!(x.best(), [(100_500, 200, 1), (0, 0, 0)]);
        let last = x.out.last().unwrap();
        assert_eq!((last.last_e4, last.volume, last.trades), (100_500, 100, 1));
        assert_eq!((last.turnover_e4, last.flags), (10_050_000, 0));
        x.add(Buy, BestOwn, 0, 50);
        assert_eq!(x.best()[0], (100_500, 250, 2));
        x.push(Event::Cancel, market, 0, 0, 200);
        assert_eq!(x.best()[0], (100_500, 50, 1));
    }
    #[test]
    fn an_order_without_a_reference_never_rests() {
        let mut x = Fixture::new();
        x.add(Sell, Limit, 100_500, 100);
        let own = x.add(Buy, BestOwn, 0, 100);
        assert_eq!(x.best()[0], (0, 0, 0));
        x.push(Event::Cancel, own, 0, 0, 100);
        assert_eq!(x.out.len(), 1);
        assert_eq!(x.best()[1], (100_500, 100, 1));
    }
    #[test]
    fn a_call_auction_is_published_as_crossed() {
        let mut x = Fixture::new();
        x.add(Sell, Limit, 100_000, 100);
        x.add(Buy, Limit, 101_000, 100);
        assert_eq!(x.out.len(), 1);
        x.now_us += CROSSED_HOLD_US;
        x.add(Buy, Limit, 99_000, 100);
        assert_eq!(x.out.last().unwrap().flags, CROSSED);
        assert_eq!(x.best(), [(101_000, 100, 1), (100_000, 100, 1)]);
    }
    #[test]
    fn a_lost_tick_marks_the_book() {
        let mut x = Fixture::new();
        x.add(Buy, Limit, 100_000, 100);
        x.seq += 1;
        x.add(Buy, Limit, 100_100, 100);
        assert_eq!(x.out.len(), 1);
        let out = &mut x.out;
        let overdue = super::super::merge::WAIT_US;
        x.builder.expire(overdue, &mut |d| out.push(*d));
        assert_eq!(x.out.last().unwrap().flags, GAP);
        assert_eq!(x.best()[0], (100_100, 100, 1));
    }
}
