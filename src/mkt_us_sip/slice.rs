//! Cuts quotes and trades into 3-second slices; quotes become added and cancelled volume.
//! Schema: scripts/us_stock_kafka/us_stock_slice.proto

use std::collections::BTreeMap;

use chrono::{TimeZone, Timelike};
use period_pbs::period::{period_upper_bound_ms, INIT_TP_MS};
use prost::Message;

use super::alpaca::Event;
use super::msg::{symbol_bytes, UsStockSipMsg, FLAG_IRREGULAR, FLAG_OFF_EXCHANGE, KIND_QUOTE};
use super::side::Tracker;

pub const PERIOD_MS: i64 = 3_000;
/// Prices closer than this are equal (the smallest step is $0.0001).
const SAME: f64 = 1e-5;

#[derive(Clone, PartialEq, Message)]
pub struct Trade {
    #[prost(int64, tag = "1")]
    pub timestamp: i64,
    #[prost(string, tag = "2")]
    pub side: String,
    #[prost(double, tag = "3")]
    pub price: f64,
    #[prost(double, tag = "4")]
    pub amount: f64,
    #[prost(string, tag = "5")]
    pub exchange: String,
    #[prost(uint32, tag = "6")]
    pub flags: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct QuoteFlow {
    #[prost(double, tag = "1")]
    pub price: f64,
    #[prost(double, tag = "2")]
    pub add: f64,
    #[prost(double, tag = "3")]
    pub cancel: f64,
    #[prost(uint32, tag = "4")]
    pub adds: u32,
    #[prost(uint32, tag = "5")]
    pub cancels: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Bbo {
    #[prost(int64, tag = "1")]
    pub timestamp: i64,
    #[prost(double, tag = "2")]
    pub bid: f64,
    #[prost(double, tag = "3")]
    pub bid_size: f64,
    #[prost(double, tag = "4")]
    pub ask: f64,
    #[prost(double, tag = "5")]
    pub ask_size: f64,
    #[prost(string, tag = "6")]
    pub bid_exchange: String,
    #[prost(string, tag = "7")]
    pub ask_exchange: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Symbol {
    #[prost(string, tag = "1")]
    pub symbol: String,
    #[prost(message, repeated, tag = "2")]
    pub trades: Vec<Trade>,
    #[prost(message, repeated, tag = "4")]
    pub bids: Vec<QuoteFlow>,
    #[prost(message, repeated, tag = "5")]
    pub asks: Vec<QuoteFlow>,
    #[prost(message, optional, tag = "6")]
    pub bbo: Option<Bbo>,
    #[prost(uint32, tag = "7")]
    pub quotes: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct UsStockSlice {
    #[prost(int64, tag = "1")]
    pub period: i64,
    #[prost(int64, tag = "2")]
    pub ts: i64,
    #[prost(int64, tag = "3")]
    pub post_ts: i64,
    #[prost(string, tag = "4")]
    pub poster_id: String,
    #[prost(message, repeated, tag = "5")]
    pub symbol_infos: Vec<Symbol>,
}

/// The slice that holds a time; its upper bound still belongs to it.
pub fn period_of_ns(ns: i64) -> i64 {
    (ns - INIT_TP_MS * 1_000_000 - 1).div_euclid(PERIOD_MS * 1_000_000)
}

/// The consolidated tape pauses from 20:00 to 21:00 New York time; quotes do not
/// carry over.
fn in_pause(ts_ms: i64) -> bool {
    let utc = chrono::Utc.timestamp_millis_opt(ts_ms).single();
    utc.is_some_and(|t| t.with_timezone(&chrono_tz::America::New_York).hour() == 20)
}

/// One exchange's displayed size at the current best price.
struct Venue {
    exchange: u8,
    size: f64,
    /// Executed there since `size` was shown.
    traded: f64,
}

/// One side of the best quote. The tape shows one exchange at a time and hops between
/// exchanges at an equal price, so each is compared only with its own last size.
#[derive(Default)]
struct Side {
    price: f64,
    venues: Vec<Venue>,
    /// Price in 1/10000 dollar -> changes in the open slice.
    flows: BTreeMap<i64, QuoteFlow>,
}

impl Side {
    fn flow(&mut self, price: f64, change: f64) {
        if change == 0.0 {
            return;
        }
        let f = self
            .flows
            .entry((price * 1e4).round() as i64)
            .or_insert_with(|| QuoteFlow {
                price,
                ..Default::default()
            });
        if change > 0.0 {
            f.add += change;
            f.adds += 1;
        } else {
            f.cancel -= change;
            f.cancels += 1;
        }
    }

    /// `up` is 1 for bids and -1 for asks: the direction of a better price.
    fn quote(&mut self, price: f64, size: f64, exchange: u8, up: f64) {
        let shown = Venue {
            exchange,
            size,
            traded: 0.0,
        };
        let better = (price - self.price) * up;
        if self.price > 0.0 && better.abs() < SAME {
            // An exchange seen for the first time at this price may have been there before.
            match self.venues.iter_mut().find(|v| v.exchange == exchange) {
                Some(v) => {
                    let change = size - v.size + v.traded;
                    *v = shown;
                    self.flow(price, change);
                }
                None => self.venues.push(shown),
            }
            return;
        }
        if self.price > 0.0 && better > 0.0 {
            self.flow(price, size);
        } else if self.price > 0.0 {
            let old = self.price;
            for v in std::mem::take(&mut self.venues) {
                self.flow(old, -(v.size - v.traded).max(0.0));
            }
        }
        self.price = price;
        self.venues.clear();
        self.venues.push(shown);
    }

    fn trade(&mut self, price: f64, size: f64, exchange: u8) {
        if (price - self.price).abs() < SAME {
            if let Some(v) = self.venues.iter_mut().find(|v| v.exchange == exchange) {
                v.traded += size;
            }
        }
    }

    fn forget(&mut self) {
        self.price = 0.0;
        self.venues.clear();
    }
}

#[derive(Default)]
struct Book {
    tracker: Tracker,
    bid: Side,
    ask: Side,
    last: Option<UsStockSipMsg>,
    trades: Vec<Trade>,
    quotes: u32,
}

impl Book {
    fn forget(&mut self) {
        self.tracker = Tracker::default();
        self.quote_gone();
    }

    fn quote_gone(&mut self) {
        self.tracker.quote_gone();
        self.bid.forget();
        self.ask.forget();
        self.last = None;
    }

    fn apply(&mut self, mut m: UsStockSipMsg) {
        self.tracker.apply(&mut m);
        if m.kind == KIND_QUOTE {
            self.quotes += 1;
            self.bid.quote(m.bid, m.bid_size, m.bid_exchange, 1.0);
            self.ask.quote(m.ask, m.ask_size, m.ask_exchange, -1.0);
            self.last = Some(m);
            return;
        }
        // Late and average-price reports did not hit the current quote.
        if m.flags & (FLAG_OFF_EXCHANGE | FLAG_IRREGULAR) == 0 {
            self.bid.trade(m.bid, m.bid_size, m.bid_exchange);
            self.ask.trade(m.bid, m.bid_size, m.bid_exchange);
        }
        self.trades.push(Trade {
            timestamp: m.sip_ns / 1000,
            side: text(m.inferred_side),
            price: m.bid,
            amount: m.bid_size,
            exchange: text(m.bid_exchange),
            flags: m.flags.into(),
        });
    }
}

fn text(code: u8) -> String {
    match code {
        0 => String::new(),
        c => char::from(c).to_string(),
    }
}

/// Events of one time window, in any order between tickers.
pub type Batch = Vec<Event>;

#[derive(Default)]
pub struct Slicer {
    books: BTreeMap<[u8; 16], Book>,
}

impl Slicer {
    /// Forgets tickers that left the list.
    pub fn keep(&mut self, tickers: &[String]) {
        self.books.retain(|t, _| {
            tickers
                .iter()
                .any(|k| symbol_bytes(k.as_bytes()) == Some(*t))
        });
    }

    /// Slices `first..=last`, all of them, also the empty ones. `batch` holds every event
    /// of exactly these periods; windows must follow each other.
    pub fn cut(&mut self, first: i64, last: i64, batch: Batch, post_ts: i64) -> Vec<UsStockSlice> {
        let mut events: Vec<(i64, bool, UsStockSipMsg, bool)> = batch
            .into_iter()
            .filter_map(|e| match e {
                Event::Data(m) => Some((m.sip_ns, m.kind == KIND_QUOTE, m, true)),
                Event::Invalid(m) => Some((m.sip_ns, m.kind == KIND_QUOTE, m, false)),
                Event::Revision | Event::Control => None,
            })
            .collect();
        // Stable: equal times keep the order of the feed, a trade before the quote it caused.
        events.sort_by_key(|e| (e.0, e.1));
        let mut events = events.into_iter().peekable();
        let mut out = Vec::with_capacity((last - first + 1) as usize);
        for period in first..=last {
            while let Some((_, quote, m, valid)) =
                events.next_if(|(ns, ..)| period_of_ns(*ns) <= period)
            {
                let book = self.books.entry(m.symbol).or_default();
                if valid {
                    book.apply(m);
                } else if quote {
                    book.quote_gone();
                }
            }
            out.push(self.close(period, post_ts));
        }
        out
    }

    fn close(&mut self, period: i64, post_ts: i64) -> UsStockSlice {
        let ts = period_upper_bound_ms(period, PERIOD_MS);
        let pause = in_pause(ts);
        let mut symbol_infos = Vec::with_capacity(self.books.len());
        for (symbol, book) in &mut self.books {
            let take = |s: &mut Side| std::mem::take(&mut s.flows).into_values().collect();
            let info = Symbol {
                symbol: String::from_utf8_lossy(symbol)
                    .trim_end_matches('\0')
                    .to_string(),
                trades: std::mem::take(&mut book.trades),
                bids: take(&mut book.bid),
                asks: take(&mut book.ask),
                bbo: book.last.map(|m| Bbo {
                    timestamp: m.sip_ns / 1000,
                    bid: m.bid,
                    bid_size: m.bid_size,
                    ask: m.ask,
                    ask_size: m.ask_size,
                    bid_exchange: text(m.bid_exchange),
                    ask_exchange: text(m.ask_exchange),
                }),
                quotes: std::mem::take(&mut book.quotes),
            };
            if info.bbo.is_some() || info.quotes > 0 || !info.trades.is_empty() {
                symbol_infos.push(info);
            }
            if pause {
                book.forget();
            }
        }
        UsStockSlice {
            period,
            ts,
            post_ts,
            poster_id: "us_stock_slice".into(),
            symbol_infos,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mkt_us_sip::msg::KIND_TRADE;

    const P: i64 = 31_000_000; // 2026-12-11, 09:20 UTC
    fn at(period: i64, ms: i64) -> i64 {
        (INIT_TP_MS + period * PERIOD_MS + ms) * 1_000_000
    }
    fn quote(ns: i64, bid: (f64, f64, u8), ask: (f64, f64, u8)) -> Event {
        Event::Data(UsStockSipMsg {
            kind: KIND_QUOTE,
            symbol: symbol_bytes(b"A").unwrap(),
            sip_ns: ns,
            bid: bid.0,
            bid_size: bid.1,
            bid_exchange: bid.2,
            ask: ask.0,
            ask_size: ask.1,
            ask_exchange: ask.2,
            ..Default::default()
        })
    }
    fn trade(ns: i64, price: f64, size: f64, exchange: u8, flags: u16) -> Event {
        Event::Data(UsStockSipMsg {
            kind: KIND_TRADE,
            symbol: symbol_bytes(b"A").unwrap(),
            sip_ns: ns,
            bid: price,
            bid_size: size,
            bid_exchange: exchange,
            flags,
            ..Default::default()
        })
    }
    fn flows(f: &[QuoteFlow]) -> Vec<(f64, f64, f64)> {
        f.iter().map(|f| (f.price, f.add, f.cancel)).collect()
    }

    #[test]
    fn volume_added_and_cancelled() {
        let ask = (10.1, 100.0, b'Q');
        let mut s = Slicer::default();
        let out = s.cut(
            P,
            P,
            vec![
                quote(at(P, 1), (10.0, 100.0, b'Q'), ask), // baseline
                quote(at(P, 2), (10.0, 300.0, b'Q'), ask), // +200
                quote(at(P, 3), (10.0, 500.0, b'Z'), ask), // another exchange: unknown
                quote(at(P, 4), (10.0, 250.0, b'Q'), ask), // -50 against its own 300
                trade(at(P, 5), 10.0, 100.0, b'Q', 0),
                trade(at(P, 5), 10.0, 100.0, b'D', FLAG_OFF_EXCHANGE),
                quote(at(P, 5), (10.0, 150.0, b'Q'), ask), // explained by the trade
                quote(at(P, 6), (10.05, 70.0, b'P'), ask), // better: +70 there
                trade(at(P, 7), 10.05, 30.0, b'P', 0),
                quote(at(P, 8), (10.0, 900.0, b'Z'), ask), // worse: -40 there, 900 is not new
            ],
            0,
        );
        let a = &out[0].symbol_infos[0];
        assert_eq!(flows(&a.bids), [(10.0, 200.0, 50.0), (10.05, 70.0, 40.0)]);
        assert!(a.asks.is_empty());
        assert_eq!((a.quotes, a.trades.len()), (7, 3));
        let sides: Vec<&str> = a.trades.iter().map(|t| t.side.as_str()).collect();
        assert_eq!(sides, ["S", "N", "S"]);
        assert_eq!(a.bbo.as_ref().unwrap().bid_size, 900.0);
    }

    #[test]
    fn asks_improve_downwards() {
        let bid = (10.0, 100.0, b'Q');
        let mut s = Slicer::default();
        let out = s.cut(
            P,
            P,
            vec![
                quote(at(P, 1), bid, (10.2, 10.0, b'Q')),
                quote(at(P, 2), bid, (10.1, 20.0, b'Q')),
                quote(at(P, 3), bid, (10.3, 30.0, b'Q')),
            ],
            0,
        );
        assert_eq!(flows(&out[0].symbol_infos[0].asks), [(10.1, 20.0, 20.0)]);
    }

    #[test]
    fn boundaries_gaps_and_encoding() {
        let mut s = Slicer::default();
        let ask = (10.1, 100.0, b'Q');
        let out = s.cut(
            P,
            P + 2,
            vec![
                quote(at(P + 1, 0) + 1, (10.0, 5.0, b'Q'), ask),
                quote(at(P + 1, 0), (10.0, 1.0, b'Q'), ask),
            ],
            9,
        );
        let quotes: Vec<u32> = out.iter().map(|x| x.symbol_infos[0].quotes).collect();
        assert_eq!(quotes, [1, 1, 0]);
        assert_eq!((out[2].period, out[2].post_ts), (P + 2, 9));
        assert_eq!(out[0].ts * 1_000_000, at(P + 1, 0));
        assert!(out[2].symbol_infos[0].bbo.is_some());
        let raw = out[1].encode_to_vec();
        assert_eq!(UsStockSlice::decode(&raw[..]).unwrap(), out[1]);
        // A PeriodMessage reader keeps working.
        let old = period_pbs::pb::PeriodMessage::decode(&raw[..]).unwrap();
        assert_eq!((old.period, old.ts), (P + 1, out[1].ts));
        assert_eq!(old.symbol_infos[0].symbol, "A");
        // One withdrawn side ends the quote.
        let mut gone = UsStockSipMsg {
            kind: KIND_QUOTE,
            symbol: symbol_bytes(b"A").unwrap(),
            sip_ns: at(P + 3, 5),
            ..Default::default()
        };
        gone.bid = 10.0;
        let out = s.cut(P + 3, P + 3, vec![Event::Invalid(gone)], 9);
        assert!(out[0].symbol_infos.is_empty());
        s.keep(&["B".into()]);
        assert!(s.books.is_empty());
    }

    #[test]
    fn quotes_end_with_the_session() {
        let ms = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .unwrap()
                .timestamp_millis()
        };
        assert!(in_pause(ms("2026-12-24T01:30:00Z")));
        assert!(!in_pause(ms("2026-12-24T02:00:00Z")));
        assert!(in_pause(ms("2026-07-01T00:30:00Z")));
        assert!(!in_pause(ms("2026-07-01T01:30:00Z")));
    }
}
