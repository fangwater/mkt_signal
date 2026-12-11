//! The CDF frame updates the local lookup table and wakes matching active strategies.
use crate::paced_cdf::{connect, decode, supported, Client, CrossingCdf, Frame, PERIOD_US};
use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::runner::drive_symbol_strategy_clocks;
use crate::strategy::batch_exec_strategy::BatchExecStrategy;
use anyhow::Result;
use iceoryx2::{port::port_identifiers::UniquePublisherId, prelude::*};
use order_common::TradingVenue;
use runtime_common::time_util::get_timestamp_us;
use std::{cell::RefCell, collections::HashMap, rc::Rc, time::Duration};

#[derive(Default)]
struct Cache {
    slot: i64,
    curves: HashMap<String, Option<CrossingCdf>>,
    requests: HashMap<String, i64>,
}

impl Cache {
    fn advance(&mut self, now: i64) {
        if self.slot != now / PERIOD_US {
            self.slot = now / PERIOD_US;
            self.curves.clear();
            self.requests.clear();
        }
    }

    fn apply<'a>(&mut self, frame: Frame<'a>, now: i64) -> Option<&'a str> {
        self.advance(now);
        match frame {
            Frame::Reset => {
                self.curves.clear();
                self.requests.clear();
                None
            }
            Frame::NoSamples(symbol, end_us) if end_us / PERIOD_US == self.slot => {
                self.curves.insert(symbol.to_owned(), None);
                self.requests.remove(symbol);
                None
            }
            Frame::Curve(symbol, cdf) if cdf.end_us / PERIOD_US == self.slot => {
                let prior = self.curves.get(symbol).and_then(Option::as_ref);
                if prior.is_some_and(|old| old.sample_count() >= cdf.sample_count()) {
                    return None;
                }
                let first = prior.is_none();
                self.curves.insert(symbol.to_owned(), Some(cdf));
                self.requests.remove(symbol);
                first.then_some(symbol)
            }
            _ => None,
        }
    }

    fn should_request(&mut self, symbol: &str, now: i64) -> bool {
        if self
            .requests
            .get(symbol)
            .is_some_and(|last| now - last < 1_000_000)
        {
            return false;
        }
        self.requests.insert(symbol.to_owned(), now);
        true
    }
}

struct Feed {
    client: Rc<Client>,
    cache: Cache,
    publisher: Option<UniquePublisherId>,
}

thread_local! {
    static FEEDS: RefCell<HashMap<TradingVenue, Feed>> = RefCell::default();
}

// The registry must not outlive its receive loop, including task cancellation.
struct Subscription(TradingVenue);

impl Drop for Subscription {
    fn drop(&mut self) {
        FEEDS.with_borrow_mut(|feeds| feeds.remove(&self.0));
    }
}

/// A valid frame from the current live writer confirms this Exec's subscription.
/// A reset alone suffices before the first paired sample arrives.
pub(crate) fn subscribed(venue: TradingVenue) -> bool {
    FEEDS.with_borrow(|feeds| {
        feeds.get(&venue).is_some_and(|feed| {
            feed.publisher
                .is_some_and(|id| feed.client.publisher_alive(id))
        })
    })
}

pub(crate) fn with_cdf<T>(
    venue: TradingVenue,
    symbol: &str,
    now: i64,
    f: impl FnOnce(&CrossingCdf) -> T,
) -> Option<T> {
    FEEDS.with_borrow_mut(|feeds| {
        let feed = feeds.get_mut(&venue)?;
        feed.cache.advance(now);
        if let Some(cdf) = feed.cache.curves.get(symbol) {
            return cdf.as_ref().map(f);
        }
        if feed.cache.should_request(symbol, now) {
            if let Err(err) = feed.client.request(symbol) {
                log::debug!("paced CDF refresh {venue:?}/{symbol}: {err:#}");
            }
        }
        None
    })
}

pub(crate) async fn receive(venue: TradingVenue, builder: NodeBuilder) -> Result<()> {
    let node = builder.create::<ipc::Service>()?;
    let client = Rc::new(connect(&node, venue)?);
    FEEDS.with_borrow_mut(|feeds| {
        feeds.insert(
            venue,
            Feed {
                client: Rc::clone(&client),
                cache: Cache::default(),
                publisher: None,
            },
        )
    });
    let _subscription = Subscription(venue);
    log::info!(
        "Exec subscribed to paced_cdf_pbs/{}/cdf_15s",
        venue.data_pub_slug()
    );
    let mut ids = Vec::new();
    loop {
        for _ in 0..256 {
            let Some(sample) = client.updates.receive()? else {
                break;
            };
            let now = get_timestamp_us();
            match decode(sample.payload(), venue) {
                Ok(frame) => {
                    let changed = FEEDS.with_borrow_mut(|feeds| {
                        let feed = feeds.get_mut(&venue)?;
                        feed.publisher = Some(sample.origin());
                        feed.cache.apply(frame, now)
                    });
                    if let Some(symbol) = changed {
                        let manager = MonitorChannel::instance().strategy_mgr();
                        drive_symbol_strategy_clocks(&manager, symbol, &mut ids, now, |strategy| {
                            strategy
                                .as_any()
                                .downcast_ref::<BatchExecStrategy>()
                                .is_some_and(|exec| exec.paced_review_due(venue, now))
                        });
                    }
                }
                Err(err) => log::warn!("invalid paced CDF on {venue:?}: {err:#}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub fn start(venues: &[TradingVenue]) {
    for venue in venues.iter().copied().filter(|&v| supported(v)) {
        tokio::task::spawn_local(async move {
            loop {
                if let Err(err) = receive(venue, NodeBuilder::new()).await {
                    log::debug!("Exec paced CDF unavailable on {venue:?}: {err:#}");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cash_needs_no_subscriber_runtime() {
        start(&[TradingVenue::OkexMargin, TradingVenue::BinanceMargin]);
    }

    fn frame(symbol: &str, slot: u64, byte: u8) -> Vec<u8> {
        let mut bytes = b"XCDF".to_vec();
        bytes.extend_from_slice(&[TradingVenue::OkexFutures.to_u8(), symbol.len() as u8, 1, 0]);
        bytes.extend_from_slice(&(slot * PERIOD_US as u64).to_le_bytes());
        bytes.extend_from_slice(symbol.as_bytes());
        bytes.extend_from_slice(&f64::from(byte).to_le_bytes());
        bytes
    }

    #[test]
    fn zero_sample_status_and_later_current_curve_have_distinct_meanings() {
        let v = TradingVenue::OkexFutures;
        let now = 100 * PERIOD_US;
        let mut cache = Cache::default();
        let name = "BTCUSDT";
        cache.apply(Frame::NoSamples(name, now), now);
        assert!(matches!(cache.curves.get(name), Some(None)));
        let full = frame(name, 100, 1);
        assert_eq!(cache.apply(decode(&full, v).unwrap(), now), Some(name));
        cache.apply(Frame::NoSamples(name, now - PERIOD_US), now);
        assert!(matches!(cache.curves.get(name), Some(Some(_))));
        cache.apply(Frame::NoSamples(name, now + PERIOD_US), now + PERIOD_US);
        assert!(matches!(cache.curves.get(name), Some(None)));
    }

    #[test]
    fn only_first_current_frame_wakes_its_symbol_and_missing_requests_are_throttled() {
        let v = TradingVenue::OkexFutures;
        let now = 100 * PERIOD_US;
        let mut cache = Cache::default();
        cache.advance(now);
        assert!(cache.should_request("BTCUSDT", now));
        assert!(!cache.should_request("BTCUSDT", now + 1));
        assert!(cache.should_request("BTCUSDT", now + 1_000_000));
        for (name, slot, expected) in [
            ("ETHUSDT", 99, None),
            ("ETHUSDT", 101, None),
            ("BTCUSDT", 100, Some("BTCUSDT")),
            ("BTCUSDT", 100, None),
            ("ETHUSDT", 100, Some("ETHUSDT")),
        ] {
            let bytes = frame(name, slot, 1);
            assert_eq!(cache.apply(decode(&bytes, v).unwrap(), now), expected);
        }
        assert_eq!(cache.curves.len(), 2);
        cache.apply(Frame::Reset, now);
        assert!(cache.curves.is_empty());
        let bytes = frame("BTCUSDT", 100, 2);
        assert!(cache.apply(decode(&bytes, v).unwrap(), now).is_some());
        cache.advance(now + PERIOD_US);
        assert!(cache.curves.is_empty());
        assert!(cache
            .apply(decode(&bytes, v).unwrap(), now + PERIOD_US)
            .is_none());
    }
}
