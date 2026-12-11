//! Strict crosses of the L1 visible before each 15-second trade candle.
use anyhow::Result;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use mkt_parsers::msg::mkt_msg::KlineMsg;
use order_common::{Side, TradingVenue};
use runtime_common::{symbol_util::normalize_symbol_for_internal, time_util::get_timestamp_us};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use trade_signal::{MktChannel, Quote};

pub(crate) const PERIOD_US: i64 = 15_000_000;
const WINDOW: i64 = 20;
pub(crate) const MAX_QUOTE_AGE_US: i64 = 1_000_000;

#[derive(Default)]
pub(crate) struct RecentBars {
    // Immutable completed samples, and the opening books waiting for their candle.
    samples: BTreeMap<i64, CrossSample>,
    opening_books: BTreeMap<i64, (f64, f64)>,
}

struct CrossSample {
    bid: f64,
    ask: f64,
    low: f64,
    high: f64,
}

impl RecentBars {
    fn ready(&self, current: i64) -> bool {
        self.samples.len() == WINDOW as usize
            && self
                .samples
                .last_key_value()
                .is_some_and(|(&s, _)| s == current - 1)
            && self
                .samples
                .first_key_value()
                .is_some_and(|(&s, _)| s == current - WINDOW)
    }

    pub(crate) fn cross_probabilities(
        &self,
        side: Side,
        distance_ticks: f64,
        tick: f64,
    ) -> (f64, f64) {
        let offset = distance_ticks * tick;
        let mut keep = 0;
        let mut repost = 0;
        for sample in self.samples.values() {
            let (anchor, excursion) = match side {
                Side::Buy => (sample.bid, sample.bid - sample.low),
                Side::Sell => (sample.ask, sample.high - sample.ask),
            };
            let roundoff = 4.0 * f64::EPSILON * anchor;
            if excursion > roundoff {
                repost += 1;
                // Cancel floating point noise when an old price is touched exactly.
                if excursion - offset > roundoff {
                    keep += 1;
                }
            }
        }
        (
            f64::from(keep) / WINDOW as f64,
            f64::from(repost) / WINDOW as f64,
        )
    }
}

#[derive(Default)]
struct Market {
    symbols: HashMap<String, RecentBars>,
    last_prune: i64,
}

impl Market {
    fn prune(&mut self, current: i64) {
        if current - self.last_prune >= WINDOW {
            self.symbols.retain(|_, b| {
                b.samples
                    .last_key_value()
                    .is_some_and(|(&s, _)| s >= current - WINDOW)
                    || b.opening_books
                        .last_key_value()
                        .is_some_and(|(&s, _)| s >= current - WINDOW)
            });
            self.last_prune = current;
        }
    }

    fn observe_quote(&mut self, symbol: &str, quote: Quote, seen_us: i64, start: i64) {
        let slot = start / PERIOD_US;
        self.prune(seen_us / PERIOD_US);
        let valid = quote.ts >= start - MAX_QUOTE_AGE_US
            && quote.ts <= seen_us
            && quote.bid.is_finite()
            && quote.ask.is_finite()
            && quote.ask > quote.bid
            && quote.bid > 0.0
            && quote.bid_qty > 0.0
            && quote.ask_qty > 0.0;
        if !valid {
            if let Some(bars) = self.symbols.get_mut(symbol) {
                bars.opening_books.remove(&slot);
            }
            return;
        }
        let bars = if let Some(bars) = self.symbols.get_mut(symbol) {
            bars
        } else {
            self.symbols.entry(symbol.to_owned()).or_default()
        };
        if let Some(book) = bars.opening_books.get_mut(&slot) {
            *book = (quote.bid, quote.ask);
        } else {
            bars.opening_books.retain(|s, _| *s >= slot - WINDOW - 1);
            bars.opening_books.insert(slot, (quote.bid, quote.ask));
        }
    }

    fn observe(&mut self, bar: KlineMsg, now_us: i64) {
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
            return;
        }
        self.prune(current);
        let Some(bars) = self
            .symbols
            .get_mut(&normalize_symbol_for_internal(&bar.symbol))
        else {
            return;
        };
        let Some((bid, ask)) = bars.opening_books.remove(&slot) else {
            return;
        };
        bars.samples.retain(|s, _| *s >= current - WINDOW);
        bars.samples.insert(
            slot,
            CrossSample {
                bid,
                ask,
                low: bar.low_price,
                high: bar.high_price,
            },
        );
    }
}

fn next_book_boundary(seen_us: i64) -> Option<i64> {
    // A quote observed at the boundary cannot be used for the window starting there.
    let until = PERIOD_US - seen_us.rem_euclid(PERIOD_US);
    (until <= MAX_QUOTE_AGE_US).then(|| seen_us + until)
}

fn observe_bbo(venue: TradingVenue, symbol: &str, quote: Quote, seen_us: i64) {
    if let Some(start) = next_book_boundary(seen_us) {
        MARKETS.with_borrow_mut(|markets| {
            markets
                .entry(venue)
                .or_default()
                .observe_quote(symbol, quote, seen_us, start)
        });
    }
}

thread_local! {
    static MARKETS: RefCell<HashMap<TradingVenue, Market>> = RefCell::default();
}

pub(crate) fn with_window<T>(
    venue: TradingVenue,
    symbol: &str,
    now_us: i64,
    f: impl FnOnce(&RecentBars) -> T,
) -> Option<T> {
    MARKETS.with_borrow(|markets| {
        let bars = markets.get(&venue)?.symbols.get(symbol)?;
        bars.ready(now_us / PERIOD_US).then(|| f(bars))
    })
}

fn subscribe(venue: TradingVenue) -> Result<Subscriber<ipc::Service, [u8; 128], ()>> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let path = format!("dat_pbs/{}/kline_15s", venue.data_pub_slug());
    let service = node
        .service_builder(&ServiceName::new(&path)?)
        .publish_subscribe::<[u8; 128]>()
        .open()?;
    Ok(service.subscriber_builder().buffer_size(8192).create()?)
}

pub fn start(venues: &[TradingVenue]) {
    MktChannel::set_bbo_observer(observe_bbo);
    for &venue in venues {
        tokio::task::spawn_local(async move {
            let mut last_warning: Option<Instant> = None;
            loop {
                let subscriber = match subscribe(venue) {
                    Ok(sub) => sub,
                    Err(err) => {
                        if last_warning.is_none_or(|ts| ts.elapsed() >= Duration::from_secs(60)) {
                            log::debug!("Exec paced K-line unavailable venue={venue:?}: {err:#}");
                            last_warning = Some(Instant::now());
                        }
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                };
                log::info!(
                    "Exec paced TWAP subscribed to dat_pbs/{}/kline_15s",
                    venue.data_pub_slug()
                );
                'subscribed: loop {
                    for _ in 0..8192 {
                        match subscriber.receive() {
                            Ok(Some(sample)) => {
                                if let Ok(bar) = KlineMsg::from_bytes(sample.payload()) {
                                    MARKETS.with_borrow_mut(|markets| {
                                        markets
                                            .entry(venue)
                                            .or_default()
                                            .observe(bar, get_timestamp_us())
                                    });
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                log::warn!(
                                    "Exec paced K-line receive failed venue={venue:?}: {err:?}"
                                );
                                break 'subscribed;
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        market.observe(wire_bar(slot, low, high), start + PERIOD_US);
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
        let bars = &market.symbols["BTCUSDT"];
        assert!(bars.ready(100));
        assert_eq!(bars.cross_probabilities(Side::Buy, 3.0, 0.01), (0.20, 0.55));
        assert_eq!(bars.cross_probabilities(Side::Sell, 3.0, 0.01), (0.0, 0.10));
        assert_eq!(bars.cross_probabilities(Side::Buy, 0.0, 0.01), (0.55, 0.55));
        // Duplicate candle cannot change a counted sample. Next closure evicts the oldest one.
        market.observe(wire_bar(99, 1.0, 1000.0), 100 * PERIOD_US);
        assert!(!market.symbols["BTCUSDT"].ready(101));
        record(&mut market, 100, 100.0, 101.0, 100.0, 101.0);
        let bars = &market.symbols["BTCUSDT"];
        assert!(bars.ready(101));
        assert_eq!(bars.cross_probabilities(Side::Buy, 3.0, 0.01), (0.15, 0.50));
    }

    #[test]
    fn latest_visible_quote_at_a_boundary_can_invalidate_but_never_backfill() {
        let mut market = Market::default();
        let slot = 80;
        let start = slot * PERIOD_US;
        assert_eq!(next_book_boundary(start - MAX_QUOTE_AGE_US - 1), None);
        assert_eq!(next_book_boundary(start - MAX_QUOTE_AGE_US), Some(start));
        assert_eq!(next_book_boundary(start), None);
        assert_eq!(next_book_boundary(start + 1), None);
        let key = "BTCUSDT";
        let seen = start - 10;
        market.observe_quote(key, book(100.0, 101.0, seen), seen, start);
        for q in [
            book(0.0, 101.0, seen),
            book(100.0, 101.0, start - MAX_QUOTE_AGE_US - 1),
            book(100.0, 101.0, start + 1),
        ] {
            market.observe_quote(key, q, seen + 1, start);
            assert!(!market.symbols[key].opening_books.contains_key(&slot));
            market.observe_quote(key, book(102.0, 103.0, seen + 2), seen + 2, start);
        }
        let mut no_liquidity = book(102.0, 103.0, seen + 3);
        no_liquidity.ask_qty = 0.0;
        market.observe_quote(key, no_liquidity, seen + 3, start);
        market.observe(wire_bar(slot, 98.0, 103.0), start + PERIOD_US);
        assert!(market.symbols[key].samples.is_empty());
        // Candle with an absent book in the middle prevents a 20-slot window.
        for i in 81..=100 {
            if i != 90 {
                record(&mut market, i, 100.0, 101.0, 99.0, 102.0);
            }
        }
        market.observe(wire_bar(90, 98.0, 103.0), 101 * PERIOD_US);
        assert!(!market.symbols[key].ready(101));
    }

    #[test]
    fn only_an_aligned_finished_candle_joins_its_own_book() {
        let mut market = Market::default();
        let start = 99 * PERIOD_US;
        let now = start + PERIOD_US;
        market.observe_quote("BTCUSDT", book(99.0, 101.0, start - 1), start - 1, start);
        market.observe(wire_bar(99, 99.0, 101.0), now - 1);
        let mut invalid = wire_bar(99, 99.0, 101.0);
        invalid.timestamp += 1;
        market.observe(invalid, now);
        let mut invalid = wire_bar(99, 99.0, 101.0);
        invalid.count = 0;
        market.observe(invalid, now);
        market.observe(wire_bar(99, 102.0, 101.0), now);
        market.observe(wire_bar(99, 99.0, f64::NAN), now);
        assert!(market.symbols["BTCUSDT"].samples.is_empty());
        market.observe(wire_bar(99, 98.0, 102.0), now);
        assert_eq!(market.symbols["BTCUSDT"].samples[&99].bid, 99.0);
        assert!(KlineMsg::from_bytes(&[0; 128]).is_err());
        let payload = wire_bar(99, 99.0, 101.0).to_bytes();
        assert!(KlineMsg::from_bytes(&payload[..payload.len() - 1]).is_err());
    }
}
