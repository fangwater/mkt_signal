//! Rolling 15-second directional excursions from the shared closed-candle feed.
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

pub(crate) const PERIOD_US: i64 = 15_000_000;
const WINDOW: i64 = 20;

#[derive(Default)]
pub(crate) struct RecentBars {
    // Slot -> (low/open, high/open). Absolute slots deduplicate retries and expose gaps.
    ratios: BTreeMap<i64, (f64, f64)>,
}

impl RecentBars {
    fn ready(&self, current: i64) -> bool {
        self.ratios.len() == WINDOW as usize
            && self
                .ratios
                .last_key_value()
                .is_some_and(|(&slot, _)| slot == current - 1)
            && self
                .ratios
                .first_key_value()
                .is_some_and(|(&slot, _)| slot == current - WINDOW)
    }

    pub(crate) fn cross_probabilities(
        &self,
        side: Side,
        mid: f64,
        old: f64,
        top: f64,
    ) -> (f64, f64) {
        let limits = [old / mid, top / mid];
        let mut hits = [0u32; 2];
        for &(low, high) in self.ratios.values() {
            for (count, limit) in hits.iter_mut().zip(limits) {
                // Prices are f64. Treat roundoff in two equivalent ratios as a touch.
                let margin = match side {
                    Side::Buy => limit - low,
                    Side::Sell => high - limit,
                };
                if margin > 4.0 * f64::EPSILON * limit.abs().max(1.0) {
                    *count += 1;
                }
            }
        }
        (
            f64::from(hits[0]) / WINDOW as f64,
            f64::from(hits[1]) / WINDOW as f64,
        )
    }
}

#[derive(Default)]
struct Market {
    symbols: HashMap<String, RecentBars>,
    last_prune: i64,
}

impl Market {
    fn observe(&mut self, bar: KlineMsg, now_us: i64) {
        let period_ms = PERIOD_US / 1000;
        let current = now_us / PERIOD_US;
        let slot = bar.timestamp / period_ms;
        if bar.timestamp <= 0
            || bar.timestamp % period_ms != 0
            || !(current - WINDOW..current).contains(&slot)
            || bar.count == 0
            || bar.low_price <= 0.0
            || ![bar.low_price, bar.open_price, bar.high_price]
                .iter()
                .all(|p| p.is_finite())
            || !(bar.low_price..=bar.high_price).contains(&bar.open_price)
        {
            return;
        }
        if current - self.last_prune >= WINDOW {
            self.symbols.retain(|_, bars| {
                bars.ratios
                    .last_key_value()
                    .is_some_and(|(&last, _)| last >= current - WINDOW)
            });
            self.last_prune = current;
        }
        let bars = self
            .symbols
            .entry(normalize_symbol_for_internal(&bar.symbol))
            .or_default();
        bars.ratios.retain(|s, _| *s >= current - WINDOW);
        bars.ratios.entry(slot).or_insert((
            bar.low_price / bar.open_price,
            bar.high_price / bar.open_price,
        ));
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
            100.0,
            high,
            low,
            100.0,
            1.0,
            slot * PERIOD_US / 1000,
            1,
        );
        let mut payload = [0_u8; 128];
        let bytes = bar.to_bytes();
        payload[..bytes.len()].copy_from_slice(&bytes);
        KlineMsg::from_bytes(&payload).unwrap()
    }

    #[test]
    fn recent_window_is_causal_contiguous_and_deduplicated() {
        let mut market = Market::default();
        let now = 100 * PERIOD_US;
        for slot in 80..99 {
            market.observe(wire_bar(slot, 99.0, 101.0), now);
        }
        // A too-old bar, duplicate, and unfinished future bar cannot complete the window.
        for slot in [79, 80, 100] {
            market.observe(wire_bar(slot, 90.0, 110.0), now);
        }
        assert!(!market.symbols["BTCUSDT"].ready(100));
        market.observe(wire_bar(99, 100.0, 100.0), now + 1_100_000);
        let bars = &market.symbols["BTCUSDT"];
        assert!(bars.ready(100));
        assert!(!bars.ready(101));
        assert_eq!(
            bars.cross_probabilities(Side::Buy, 200.0, 198.0, 199.0),
            (0.0, 0.95)
        );
        market.observe(wire_bar(100, 100.0, 100.0), now + PERIOD_US);
        let bars = &market.symbols["BTCUSDT"];
        assert_eq!(bars.ratios.len(), 20);
        assert!(bars.ready(101));
        assert_eq!(
            bars.cross_probabilities(Side::Buy, 200.0, 198.0, 199.0),
            (0.0, 0.90)
        );
    }

    #[test]
    fn sides_use_their_own_tail_on_a_common_price_scale() {
        let mut market = Market::default();
        for i in 0..20 {
            // Four old buy crosses, seven near-only buy crosses, two near sell crosses.
            let low = if i < 4 {
                99.94
            } else if i < 11 {
                99.95
            } else {
                99.99
            };
            let high = if i < 2 { 100.05 } else { 100.01 };
            market.observe(wire_bar(80 + i, low, high), 100 * PERIOD_US);
        }
        let bars = &market.symbols["BTCUSDT"];
        assert_eq!(
            bars.cross_probabilities(Side::Buy, 100., 99.95, 99.99),
            (0.20, 0.55)
        );
        assert_eq!(
            bars.cross_probabilities(Side::Sell, 100., 100.05, 100.01),
            (0., 0.10)
        );
    }

    #[test]
    fn only_valid_closed_candles_can_fill_a_slot() {
        let mut market = Market::default();
        let now = 100 * PERIOD_US;
        let mut bar = wire_bar(99, 99.0, 101.0);
        bar.timestamp += 1;
        market.observe(bar, now);
        let mut bar = wire_bar(99, 99.0, 101.0);
        bar.count = 0;
        market.observe(bar, now);
        market.observe(wire_bar(99, 101.0, 102.0), now);
        market.observe(wire_bar(99, 99.0, f64::NAN), now);
        assert!(market.symbols.is_empty());
        assert!(KlineMsg::from_bytes(&[0; 128]).is_err());
        let payload = wire_bar(99, 99.0, 101.0).to_bytes();
        assert!(KlineMsg::from_bytes(&payload[..payload.len() - 1]).is_err());
    }
}
