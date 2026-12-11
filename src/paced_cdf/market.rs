use super::message::{strict_edge, CrossingCdf, N};
use mkt_parsers::msg::mkt_msg::KlineMsg;
use runtime_common::symbol_util::normalize_symbol_for_internal;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use trade_signal::Quote;

use super::{MAX_QUOTE_AGE_US, PERIOD_US};
const WINDOW: i64 = N as i64;

#[derive(Default)]
struct RecentBars {
    // Immutable completed samples, and the opening books waiting for their candle.
    samples: BTreeMap<i64, CrossSample>,
    opening_books: BTreeMap<i64, Quote>,
}

#[derive(Debug, Clone, Copy)]
struct CrossSample {
    buy_edge: f64,
    sell_edge: f64,
}

impl RecentBars {
    fn window(&self, current: i64) -> Option<CrossingCdf> {
        let mut buy = [0.0; N];
        let mut sell = [0.0; N];
        let mut count = 0;
        for (i, (_, sample)) in self.samples.range(current - WINDOW..current).enumerate() {
            count += 1;
            buy[i] = sample.buy_edge;
            sell[i] = sample.sell_edge;
        }
        (count > 0).then(|| CrossingCdf::from_edges(current * PERIOD_US, count, buy, sell))
    }
}

#[derive(Default)]
pub(super) struct Market {
    symbols: HashMap<String, RecentBars>,
    publication_slot: i64,
    pending: VecDeque<String>,
    queued: HashSet<String>,
}

impl Market {
    pub(super) fn schedule_slot(&mut self, slot: i64) {
        if self.publication_slot != slot {
            self.publication_slot = slot;
            self.pending = self.symbols.keys().cloned().collect();
            self.queued = self.symbols.keys().cloned().collect();
        }
    }

    pub(super) fn request(&mut self, symbol: &str) {
        self.track(symbol);
        if self.symbols.contains_key(symbol) {
            self.queue(symbol);
        }
    }

    fn queue(&mut self, symbol: &str) {
        if !self.queued.contains(symbol) {
            self.queued.insert(symbol.to_owned());
            self.pending.push_back(symbol.to_owned());
        }
    }

    pub(super) fn next_update(&mut self) -> Option<String> {
        let symbol = self.pending.pop_front()?;
        self.queued.remove(&symbol);
        Some(symbol)
    }

    pub(super) fn track(&mut self, symbol: &str) {
        if (1..=super::message::MAX_SYMBOL).contains(&symbol.len())
            && !self.symbols.contains_key(symbol)
        {
            self.symbols
                .insert(symbol.to_owned(), RecentBars::default());
            self.queue(symbol);
        }
    }

    pub(super) fn window(&self, symbol: &str, current: i64) -> Option<CrossingCdf> {
        self.symbols.get(symbol)?.window(current)
    }

    pub(super) fn observe_quote(&mut self, symbol: &str, quote: Quote, seen_us: i64, start: i64) {
        let slot = start / PERIOD_US;
        let current = seen_us / PERIOD_US;
        if !(current - WINDOW..=current + 1).contains(&slot) {
            return;
        }
        self.track(symbol);
        let Some(bars) = self.symbols.get_mut(symbol) else {
            return;
        };
        if bars.samples.contains_key(&slot) {
            return;
        }
        if let Some(last) = bars.opening_books.get_mut(&slot) {
            // At equal venue timestamps retain feed order. A later invalid
            // quote also wins; never resurrect an older, valid book.
            if quote.ts >= last.ts {
                *last = quote;
            }
        } else {
            bars.opening_books.retain(|s, _| *s >= current - WINDOW);
            bars.opening_books.insert(slot, quote);
        }
    }

    pub(super) fn observe(&mut self, bar: &KlineMsg, now_us: i64) -> Option<String> {
        let period_ms = PERIOD_US / 1000;
        let current = now_us / PERIOD_US;
        let slot = bar.timestamp / period_ms;
        if bar.timestamp <= 0
            || bar.timestamp % period_ms != 0
            || !(current - WINDOW..current).contains(&slot)
            || bar.count == 0
            || !bar.low_price.is_finite()
            || !bar.high_price.is_finite()
            || bar.low_price <= 0.0
            || bar.high_price < bar.low_price
        {
            return None;
        }
        let symbol = normalize_symbol_for_internal(&bar.symbol);
        if !(1..=super::message::MAX_SYMBOL).contains(&symbol.len()) {
            return None;
        }
        self.track(&symbol);
        let bars = self.symbols.get_mut(&symbol)?;
        let book = bars.opening_books.remove(&slot)?;
        let (bid, ask) = (book.bid, book.ask);
        if !(bid > 0.0
            && bid.is_finite()
            && ask > bid
            && ask.is_finite()
            && book.bid_qty > 0.0
            && book.bid_qty.is_finite()
            && book.ask_qty > 0.0
            && book.ask_qty.is_finite())
        {
            return None;
        }
        bars.samples.retain(|s, _| *s >= current - WINDOW);
        bars.samples.insert(
            slot,
            CrossSample {
                buy_edge: strict_edge(bid, bid - bar.low_price),
                sell_edge: strict_edge(ask, bar.high_price - ask),
            },
        );
        self.queue(&symbol);
        Some(symbol)
    }
}

pub(super) fn next_book_boundary(event_us: i64) -> Option<i64> {
    // The opening quote is strictly before the boundary on the venue clock.
    let until = PERIOD_US - event_us.rem_euclid(PERIOD_US);
    if event_us <= 0 || until > MAX_QUOTE_AGE_US {
        return None;
    }
    event_us.checked_add(until)
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_common::Side;

    fn wire_bar(slot: i64, low: f64, high: f64) -> KlineMsg {
        let bar = KlineMsg::create_with_count(
            "BTC-USDT".into(),
            low,
            high,
            low,
            high,
            1.0,
            slot * PERIOD_US / 1000,
            1,
        );
        let mut payload = [0_u8; 128];
        let bytes = bar.to_bytes();
        payload[..bytes.len()].copy_from_slice(&bytes);
        KlineMsg::from_bytes(&payload).unwrap()
    }

    fn book(bid: f64, ask: f64, ts: i64) -> Quote {
        Quote {
            bid,
            ask,
            ts,
            bid_qty: 1.0,
            ask_qty: 1.0,
        }
    }

    fn record(market: &mut Market, slot: i64, bid: f64, ask: f64, low: f64, high: f64) {
        let start = slot * PERIOD_US;
        let seen = start - 1;
        market.observe_quote(
            "BTCUSDT",
            book(bid, ask, seen),
            seen,
            next_book_boundary(seen).unwrap(),
        );
        market.observe(&wire_bar(slot, low, high), start + PERIOD_US);
    }

    #[test]
    fn both_prices_use_the_same_twenty_opening_books() {
        let mut market = Market::default();
        for i in 0..20 {
            let bid = 100.0 + i as f64;
            let ask = bid + 0.03;
            let low = bid
                - if i < 4 {
                    0.04
                } else if i < 11 {
                    0.03
                } else {
                    0.0
                };
            let high = ask + if i < 2 { 0.03 } else { 0.0 };
            record(&mut market, 80 + i, bid, ask, low, high);
        }
        let bars = market.symbols["BTCUSDT"].window(100).unwrap();
        assert_eq!(bars.cross_probabilities(Side::Buy, 3.0, 0.01), (0.20, 0.55));
        assert_eq!(bars.cross_probabilities(Side::Sell, 3.0, 0.01), (0.0, 0.10));
        assert_eq!(bars.cross_probabilities(Side::Buy, 0.0, 0.01), (0.55, 0.55));
        // Duplicate candle cannot change a counted sample. Next closure evicts the oldest one.
        market.observe(&wire_bar(99, 1.0, 1000.0), 100 * PERIOD_US);
        assert_eq!(
            market.symbols["BTCUSDT"]
                .window(101)
                .unwrap()
                .sample_count(),
            19
        );
        record(&mut market, 100, 100.0, 101.0, 100.0, 101.0);
        let bars = market.symbols["BTCUSDT"].window(101).unwrap();
        assert_eq!(bars.cross_probabilities(Side::Buy, 3.0, 0.01), (0.15, 0.50));
    }

    #[test]
    fn last_event_before_open_wins_regardless_of_transport_order() {
        let mut market = Market::default();
        let slot = 80;
        let start = slot * PERIOD_US;
        assert_eq!(next_book_boundary(start - MAX_QUOTE_AGE_US - 1), None);
        assert_eq!(next_book_boundary(start - MAX_QUOTE_AGE_US), Some(start));
        assert_eq!(next_book_boundary(start), None);
        assert_eq!(next_book_boundary(start + 1), None);
        let key = "BTCUSDT";
        // Exchange clock leads local receipt, then an older event arrives after open.
        market.observe_quote(key, book(105.0, 106.0, start - 1), start - 50_000, start);
        market.observe_quote(key, book(95.0, 96.0, start - 2), start + 100_000, start);
        assert_eq!(market.symbols[key].opening_books[&slot].bid, 105.0);
        // A tie uses arrival order, including an invalid book.
        let mut invalid = book(104.0, 105.0, start - 1);
        invalid.ask_qty = 0.0;
        market.observe_quote(key, invalid, start + 150_000, start);
        market.observe_quote(key, book(90.0, 91.0, start - 2), start + 200_000, start);
        market.observe(&wire_bar(slot, 98.0, 103.0), start + PERIOD_US);
        assert!(market.symbols[key].samples.is_empty());
        // A missing opening book removes just that slot from the denominator.
        for i in 81..=100 {
            if i != 90 {
                record(&mut market, i, 100.0, 101.0, 99.0, 102.0);
            }
        }
        market.observe(&wire_bar(90, 98.0, 103.0), 101 * PERIOD_US);
        assert_eq!(market.symbols[key].window(101).unwrap().sample_count(), 19);
    }

    #[test]
    fn only_an_aligned_finished_candle_joins_its_own_book() {
        let mut market = Market::default();
        let start = 99 * PERIOD_US;
        let now = start + PERIOD_US;
        market.observe_quote("BTCUSDT", book(99.0, 101.0, start - 1), start - 1, start);
        market.observe(&wire_bar(99, 99.0, 101.0), now - 1);
        let mut invalid = wire_bar(99, 99.0, 101.0);
        invalid.timestamp += 1;
        market.observe(&invalid, now);
        let mut invalid = wire_bar(99, 99.0, 101.0);
        invalid.count = 0;
        market.observe(&invalid, now);
        market.observe(&wire_bar(99, 102.0, 101.0), now);
        market.observe(&wire_bar(99, 99.0, f64::NAN), now);
        assert!(market.symbols["BTCUSDT"].samples.is_empty());
        market.observe(&wire_bar(99, 98.0, 102.0), now);
        assert_eq!(
            market.symbols["BTCUSDT"].samples[&99].buy_edge,
            strict_edge(99.0, 1.0)
        );
        assert!(KlineMsg::from_bytes(&[0; 128]).is_err());
        let payload = wire_bar(99, 99.0, 101.0).to_bytes();
        assert!(KlineMsg::from_bytes(&payload[..payload.len() - 1]).is_err());
    }

    // BTCUSDT, Shanghai [2026-12-03 08:00:15, 08:05:15). Archive hashes in
    // the execution study's paced_twap_opening_l1_20261203_1207.json.
    #[test]
    fn archived_btc_cdf_roundtrip_matches_integer_tick_counts() {
        use crate::paced_cdf::message::{decode, Frame};
        use order_common::TradingVenue;
        // Opening bid/ask in venue ticks, trade low/high in cents.
        let rows: [(i64, i64, i64, i64); 20] = [
            (589275, 589276, 5890830, 5893400),
            (589288, 589289, 5892210, 5894240),
            (589364, 589365, 5892010, 5893650),
            (589201, 589202, 5892010, 5895400),
            (589539, 589540, 5895190, 5896770),
            (589660, 589661, 5896000, 5897400),
            (589739, 589740, 5897390, 5898360),
            (589839, 589840, 5897990, 5898600),
            (589859, 589860, 5898590, 5899200),
            (589919, 589920, 5898600, 5899800),
            (589979, 589980, 5896210, 5899800),
            (589943, 589944, 5898470, 5900200),
            (590019, 590020, 5900190, 5901940),
            (590099, 590100, 5901000, 5903980),
            (590360, 590361, 5903400, 5904200),
            (590419, 590420, 5903400, 5904200),
            (590419, 590420, 5904190, 5907000),
            (590699, 590700, 5906400, 5908000),
            (590640, 590641, 5905800, 5906980),
            (590697, 590698, 5906000, 5907800),
        ];
        let first = 1796256015000000 / PERIOD_US;
        let mut market = Market::default();
        for (i, (bid, ask, low, high)) in rows.iter().copied().enumerate() {
            record(
                &mut market,
                first + i as i64,
                bid as f64 * 0.1,
                ask as f64 * 0.1,
                low as f64 * 0.01,
                high as f64 * 0.01,
            );
        }
        let cdf = market.symbols["BTCUSDT"].window(first + 20).unwrap();
        let venue = TradingVenue::BinanceFutures;
        let bytes = cdf.encode(venue, "BTCUSDT").unwrap();
        let Frame::Curve("BTCUSDT", cdf) = decode(&bytes, venue).unwrap() else {
            panic!("missing BTC curve")
        };
        assert_eq!(bytes.len(), 16 + 7 + 8 * (14 + 17));
        for k in [0, 1, 10, 25, 50, 100] {
            let buys = rows
                .iter()
                .filter(|(bid, _, low, _)| (bid - k) * 10 > *low)
                .count();
            let sells = rows
                .iter()
                .filter(|(_, ask, _, high)| (ask + k) * 10 < *high)
                .count();
            assert_eq!(
                cdf.cross_probabilities(Side::Buy, k as f64, 0.1),
                (buys as f64 / 20.0, 0.70)
            );
            assert_eq!(
                cdf.cross_probabilities(Side::Sell, k as f64, 0.1),
                (sells as f64 / 20.0, 0.85)
            );
        }
    }
}
