//! Order books from raw ticks, for the thread that uses them.
//!
//! Prices are 1e-4 yuan, quantities 1e-3 of the exchange's unit.

use super::normalize::{Level, Market, Side};
use super::raw::*;
use super::trade::Symbol;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// Order ids are already well distributed in their low bits.
#[derive(Default)]
struct IdHasher(u64);
impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("order ids are u64")
    }
    fn write_u64(&mut self, id: u64) {
        self.0 = id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}
struct Order {
    side: Side,
    key: i64,
    quantity: i64,
}
/// Ascending keys, best level last: changes happen near the end. The key is
/// the price for bids and its negative for asks.
#[derive(Default)]
struct Levels(Vec<(i64, i64)>);
impl Levels {
    fn change(&mut self, key: i64, delta: i64) {
        let at = self.0.partition_point(|level| level.0 < key);
        match self.0.get_mut(at) {
            Some(level) if level.0 == key => {
                level.1 += delta;
                if level.1 <= 0 {
                    self.0.remove(at);
                }
            }
            _ if delta > 0 => self.0.insert(at, (key, delta)),
            _ => {}
        }
    }
    fn best(&self) -> Option<i64> {
        self.0.last().map(|level| level.0)
    }
}
#[derive(Default)]
pub struct Book {
    orders: HashMap<u64, Order, BuildHasherDefault<IdHasher>>,
    bids: Levels,
    asks: Levels,
    gap: bool,
    recv_ns: i64,
}
impl Book {
    /// When the last applied tick arrived.
    pub fn recv_ns(&self) -> i64 {
        self.recv_ns
    }
    /// True when the channel lost ticks today, so the book may be wrong.
    pub fn gap(&self) -> bool {
        self.gap
    }
    /// True during a call auction, and between an order and the trades it
    /// causes. The best prices are not tradable then.
    pub fn crossed(&self) -> bool {
        matches!((self.bids.best(), self.asks.best()), (Some(bid), Some(ask)) if bid >= -ask)
    }
    pub fn best(&self, side: Side) -> Option<Level> {
        self.levels(side).next()
    }
    /// Best first.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = Level> + '_ {
        let (levels, sign) = self.side(side);
        levels.0.iter().rev().map(move |level| Level {
            price_e4: level.0 * sign,
            quantity_e3: level.1,
        })
    }
    /// Quantity resting at a price; 0 when there is none.
    pub fn quantity_at(&self, side: Side, price_e4: i64) -> i64 {
        let (levels, sign) = self.side(side);
        let key = price_e4 * sign;
        let at = levels.0.binary_search_by_key(&key, |level| level.0);
        at.map_or(0, |at| levels.0[at].1)
    }
    fn side(&self, side: Side) -> (&Levels, i64) {
        match side {
            Side::Buy => (&self.bids, 1),
            Side::Sell => (&self.asks, -1),
        }
    }
    fn levels_mut(&mut self, side: Side) -> &mut Levels {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }
    fn add(&mut self, id: u64, side: Side, key: i64, quantity: i64) {
        if quantity > 0 {
            let order = Order {
                side,
                key,
                quantity,
            };
            self.orders.insert(id, order);
            self.levels_mut(side).change(key, quantity);
        }
    }
    /// An unknown id is normal: SSE does not publish an order that fills at once.
    fn reduce(&mut self, id: u64, quantity: i64) {
        let Some(order) = self.orders.get_mut(&id) else {
            return;
        };
        let quantity = quantity.min(order.quantity);
        order.quantity -= quantity;
        let (side, key, empty) = (order.side, order.key, order.quantity == 0);
        if empty {
            self.orders.remove(&id);
        }
        self.levels_mut(side).change(key, -quantity);
    }
    fn apply(&mut self, raw: &RawTick) {
        match raw.record {
            RECORD_SSE_TICK => {
                let quantity = raw.quantity as i64;
                match raw.tick_type {
                    b'A' if raw.side == 0 => {
                        self.add(raw.buy_id, Side::Buy, i64::from(raw.price) * 10, quantity)
                    }
                    b'A' => self.add(
                        raw.sell_id,
                        Side::Sell,
                        -i64::from(raw.price) * 10,
                        quantity,
                    ),
                    b'D' if raw.side == 0 => self.reduce(raw.buy_id, quantity),
                    b'D' => self.reduce(raw.sell_id, quantity),
                    b'T' => {
                        self.reduce(raw.buy_id, quantity);
                        self.reduce(raw.sell_id, quantity);
                    }
                    _ => {}
                }
            }
            RECORD_SZSE_ORDER => {
                let side = if raw.side == b'1' {
                    Side::Buy
                } else {
                    Side::Sell
                };
                let (own, other) = match side {
                    Side::Buy => (self.bids.best(), self.asks.best()),
                    Side::Sell => (self.asks.best(), self.bids.best()),
                };
                // A market order rests, if at all, at the best opposite price.
                // Without that side the exchange cancels it.
                let key = match (raw.order_type, side) {
                    (b'1', _) => other.map(|key| -key),
                    (b'U', _) => own,
                    (_, Side::Buy) => Some(i64::from(raw.price)),
                    (_, Side::Sell) => Some(-i64::from(raw.price)),
                };
                if let Some(key) = key {
                    self.add(raw.seq, side, key, raw.quantity as i64 * 10);
                }
            }
            // Execution or cancel; a cancel names one order, the other id is 0.
            RECORD_SZSE_EXECUTION => {
                self.reduce(raw.buy_id, raw.quantity as i64 * 10);
                self.reduce(raw.sell_id, raw.quantity as i64 * 10);
            }
            _ => {}
        }
    }
}

/// Books of the tracked securities, found by code without hashing.
pub struct Books {
    index: Vec<u32>,
    books: Vec<Book>,
}
impl Default for Books {
    fn default() -> Self {
        Self {
            index: vec![u32::MAX; 2_000_000],
            books: Vec::new(),
        }
    }
}
fn slot(szse: bool, code: &[u8]) -> Option<usize> {
    let mut slot = usize::from(szse);
    for digit in code {
        slot = slot * 10 + usize::from(digit.checked_sub(b'0').filter(|&d| d < 10)?);
    }
    Some(slot)
}
impl Books {
    pub fn track(&mut self, market: Market, symbol: &Symbol) {
        if let Some(slot) = slot(market == Market::Szse, symbol) {
            if self.index[slot] == u32::MAX {
                self.index[slot] = self.books.len() as u32;
                self.books.push(Book::default());
            }
        }
    }
    pub fn get(&self, market: Market, symbol: &Symbol) -> Option<&Book> {
        let index = self.index[slot(market == Market::Szse, symbol)?];
        self.books.get(index as usize)
    }
    /// Returns the updated book, `None` for a security that is not tracked.
    pub fn apply(&mut self, raw: &RawTick, gap: bool) -> Option<&Book> {
        let index = self.index[slot(raw.market == SZSE, &raw.symbol[..6])?];
        let book = self.books.get_mut(index as usize)?;
        book.gap = gap;
        book.recv_ns = raw.recv_ns;
        book.apply(raw);
        Some(book)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sse(kind: u8, side: u8, buy: u64, sell: u64, price: u32, quantity: u64) -> RawTick {
        RawTick {
            buy_id: buy,
            sell_id: sell,
            quantity,
            price,
            market: SSE,
            record: RECORD_SSE_TICK,
            tick_type: kind,
            side,
            symbol: *b"510050\0\0\0",
            ..Default::default()
        }
    }
    fn szse(seq: u64, side: u8, order_type: u8, price: u32, quantity: u64) -> RawTick {
        RawTick {
            seq,
            quantity,
            price,
            market: SZSE,
            record: RECORD_SZSE_ORDER,
            side,
            order_type,
            symbol: *b"000001\0\0\0",
            ..Default::default()
        }
    }
    fn execution(kind: u8, buy: u64, sell: u64, quantity: u64) -> RawTick {
        RawTick {
            buy_id: buy,
            sell_id: sell,
            quantity,
            market: SZSE,
            record: RECORD_SZSE_EXECUTION,
            tick_type: kind,
            symbol: *b"000001\0\0\0",
            ..Default::default()
        }
    }
    fn books() -> Books {
        let mut books = Books::default();
        books.track(Market::Sse, b"510050");
        books.track(Market::Szse, b"000001");
        books
    }
    /// Best bid and ask, `None` while they cross.
    fn best(book: &Book) -> Option<[(i64, i64); 2]> {
        let level = |side| {
            book.best(side)
                .map_or((0, 0), |l| (l.price_e4, l.quantity_e3))
        };
        (!book.crossed()).then(|| [level(Side::Buy), level(Side::Sell)])
    }

    #[test]
    fn sse_adds_trades_and_deletes() {
        let mut books = books();
        let mut apply = |tick| best(books.apply(&tick, false).unwrap());
        assert_eq!(
            apply(sse(b'A', 0, 1, 0, 2_500, 300)),
            Some([(25_000, 300), (0, 0)])
        );
        apply(sse(b'A', 0, 2, 0, 2_500, 200));
        apply(sse(b'A', 1, 0, 3, 2_501, 400));
        // Order 9 took 400 at once and was never published itself.
        assert_eq!(
            apply(sse(b'T', 1, 1, 9, 2_500, 300)),
            Some([(25_000, 200), (25_010, 400)])
        );
        assert_eq!(
            apply(sse(b'D', 0, 2, 0, 2_500, 200)),
            Some([(0, 0), (25_010, 400)])
        );
        // A product status changes nothing.
        assert_eq!(
            apply(sse(b'S', 3, 0, 0, 0, 0)),
            Some([(0, 0), (25_010, 400)])
        );
    }
    #[test]
    fn szse_holds_back_a_crossed_book() {
        let mut books = books();
        let mut apply = |tick| best(books.apply(&tick, false).unwrap());
        apply(szse(1, b'2', b'2', 100_000, 50));
        apply(szse(2, b'2', b'2', 100_100, 50));
        assert_eq!(apply(szse(3, b'1', b'2', 100_100, 80)), None);
        assert_eq!(apply(execution(b'F', 3, 1, 50)), None);
        assert_eq!(
            apply(execution(b'F', 3, 2, 30)),
            Some([(0, 0), (100_100, 200)])
        );
        // A market buy takes the 20 left and rests at that price.
        assert_eq!(apply(szse(5, b'1', b'1', 0, 100)), None);
        assert_eq!(
            apply(execution(b'F', 5, 2, 20)),
            Some([(100_100, 800), (0, 0)])
        );
        assert_eq!(
            apply(szse(6, b'1', b'U', 0, 10)),
            Some([(100_100, 900), (0, 0)])
        );
        assert_eq!(
            apply(execution(b'4', 5, 0, 80)),
            Some([(100_100, 100), (0, 0)])
        );
    }
    #[test]
    fn levels_are_sorted_and_searchable() {
        let mut books = books();
        for (id, price) in [(1, 1_001), (2, 1_003), (3, 1_002)] {
            books.apply(&sse(b'A', 1, 0, id, price, 100 * id), false);
        }
        let book = books.get(Market::Sse, b"510050").unwrap();
        let asks: Vec<_> = book.levels(Side::Sell).map(|l| l.price_e4).collect();
        assert_eq!(asks, [10_010, 10_020, 10_030]);
        assert_eq!(book.quantity_at(Side::Sell, 10_020), 300);
        assert_eq!(book.quantity_at(Side::Sell, 10_040), 0);
        assert_eq!(book.quantity_at(Side::Buy, 10_020), 0);
        assert!(!book.gap());

        let mut other = sse(b'A', 0, 9, 0, 1_000, 100);
        assert!(books.apply(&other, true).unwrap().gap());
        other.symbol = *b"600000\0\0\0";
        assert!(books.apply(&other, false).is_none());
        assert!(books.get(Market::Sse, b"600000").is_none());
    }
    /// `cargo test --release -- --ignored --nocapture book_speed`
    #[test]
    #[ignore = "measurement"]
    fn book_speed() {
        let mut books = Books::default();
        for code in 0..1_000 {
            let symbol = format!("{code:06}");
            books.track(Market::Szse, symbol.as_bytes().try_into().unwrap());
        }
        let ticks: Vec<_> = (1..=2_000_000u64)
            .map(|seq| {
                let noise = (seq.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40) as u32;
                let mut tick = if seq % 2 == 0 && seq > 4_000 {
                    execution(b'4', seq - 3_999, 0, 100)
                } else if noise & 1 == 0 {
                    szse(seq, b'1', b'2', 100_000 - (noise >> 1) % 200 * 100, 100)
                } else {
                    szse(seq, b'1', b'2', 100_000 - (noise >> 1) % 20 * 100, 100)
                };
                let code = format!("{:06}", seq / 2 % 1_000);
                tick.symbol[..6].copy_from_slice(code.as_bytes());
                tick
            })
            .collect();
        let start = std::time::Instant::now();
        let bids = ticks
            .iter()
            .filter_map(|tick| books.apply(tick, false)?.best(Side::Buy))
            .count();
        let ns = start.elapsed().as_nanos() as f64 / ticks.len() as f64;
        println!("{ns:.0} ns per tick, {bids} with a bid");
    }
}
