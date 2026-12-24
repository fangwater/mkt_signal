//! Ten-level books from ordered ticks.

use super::mdl::{Event, Market, OrderType, Side, Tick};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

pub const DEPTH: usize = 10;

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
/// `key` is the price for bids and its negative for asks.
struct Row {
    key: i64,
    quantity: i64,
    orders: i64,
}
/// Ascending keys, best level last: changes happen near the end.
#[derive(Default)]
struct Levels(Vec<Row>);
impl Levels {
    fn change(&mut self, key: i64, quantity: i64, orders: i64) {
        let at = self.0.partition_point(|row| row.key < key);
        match self.0.get_mut(at) {
            Some(row) if row.key == key => {
                row.quantity += quantity;
                row.orders += orders;
                if row.orders == 0 {
                    self.0.remove(at);
                }
            }
            _ => self.0.insert(
                at,
                Row {
                    key,
                    quantity,
                    orders,
                },
            ),
        }
    }
    fn best(&self) -> Option<i64> {
        self.0.last().map(|row| row.key)
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Level {
    pub price_e4: i64,
    pub quantity: i64,
    pub orders: i64,
}
/// Best first; unused levels are 0.
pub type Side10 = [Level; DEPTH];

#[derive(Default)]
pub struct Book {
    orders: HashMap<u64, Order, BuildHasherDefault<IdHasher>>,
    bids: Levels,
    asks: Levels,
    /// 0 before the first trade.
    pub last_e4: i64,
    pub volume: i64,
    pub turnover_e4: i64,
    pub trades: i64,
}
impl Book {
    /// True during a call auction, and between an SZSE order and the trades it
    /// causes. The best prices are not tradable then.
    pub fn crossed(&self) -> bool {
        matches!((self.bids.best(), self.asks.best()), (Some(bid), Some(ask)) if bid >= -ask)
    }
    pub fn side(&self, side: Side) -> Side10 {
        let (levels, sign) = match side {
            Side::Buy => (&self.bids, 1),
            Side::Sell => (&self.asks, -1),
        };
        let mut out = Side10::default();
        for (level, row) in out.iter_mut().zip(levels.0.iter().rev()) {
            *level = Level {
                price_e4: row.key * sign,
                quantity: row.quantity,
                orders: row.orders,
            };
        }
        out
    }
    fn levels(&mut self, side: Side) -> &mut Levels {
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
            self.levels(side).change(key, quantity, 1);
        }
    }
    /// An unknown id is normal: SSE does not publish an order that fills at once.
    fn reduce(&mut self, id: u64, quantity: i64) {
        let Some(order) = self.orders.get_mut(&id) else {
            return;
        };
        let quantity = quantity.min(order.quantity);
        order.quantity -= quantity;
        let (side, key, done) = (order.side, order.key, order.quantity == 0);
        if done {
            self.orders.remove(&id);
        }
        self.levels(side).change(key, -quantity, -i64::from(done));
    }
    pub fn apply(&mut self, tick: &Tick) {
        match tick.event {
            Event::Add(side, kind) => {
                let (id, sign, own, other) = match side {
                    Side::Buy => (tick.buy_id, 1, self.bids.best(), self.asks.best()),
                    Side::Sell => (tick.sell_id, -1, self.asks.best(), self.bids.best()),
                };
                // A market order rests, if at all, at the best opposite price.
                // Without the side it refers to, the exchange cancels it.
                let key = match kind {
                    OrderType::Limit => Some(tick.price_e4 * sign),
                    OrderType::Market => other.map(|key| -key),
                    OrderType::BestOwn => own,
                };
                if let Some(key) = key {
                    self.add(id, side, key, tick.quantity);
                }
            }
            Event::Cancel => self.reduce(tick.buy_id.max(tick.sell_id), tick.quantity),
            Event::Trade => {
                self.reduce(tick.buy_id, tick.quantity);
                self.reduce(tick.sell_id, tick.quantity);
                self.last_e4 = tick.price_e4;
                self.volume += tick.quantity;
                self.turnover_e4 += tick.price_e4 * tick.quantity;
                self.trades += 1;
            }
            Event::Other => {}
        }
    }
}

/// Books by security code, found without hashing.
pub struct Books {
    index: Vec<u32>,
    books: Vec<Book>,
    /// Build books for codes that were not tracked before.
    all: bool,
}
impl Books {
    /// Only `securities`, or every security when there are none.
    pub fn new(securities: &[(Market, [u8; 6])]) -> Self {
        let mut books = Self {
            index: vec![u32::MAX; 2_000_000],
            books: Vec::new(),
            all: securities.is_empty(),
        };
        for (market, symbol) in securities {
            books.track(*market, symbol);
        }
        books
    }
    fn slot(market: Market, symbol: &[u8; 6]) -> usize {
        let code = symbol
            .iter()
            .fold(0, |n, digit| n * 10 + usize::from(digit - b'0'));
        code + usize::from(market == Market::Szse) * 1_000_000
    }
    fn track(&mut self, market: Market, symbol: &[u8; 6]) -> u32 {
        let index = &mut self.index[Self::slot(market, symbol)];
        if *index == u32::MAX {
            *index = self.books.len() as u32;
            self.books.push(Book::default());
        }
        *index
    }
    /// Applies the tick. Returns the book and its position in creation order,
    /// `None` when there is nothing to update.
    pub fn apply(&mut self, tick: &Tick) -> Option<(usize, &Book)> {
        if tick.event == Event::Other {
            return None;
        }
        let mut index = self.index[Self::slot(tick.market, &tick.symbol)];
        if index == u32::MAX {
            if !self.all {
                return None;
            }
            index = self.track(tick.market, &tick.symbol);
        }
        let book = &mut self.books[index as usize];
        book.apply(tick);
        Some((index as usize, book))
    }
}
