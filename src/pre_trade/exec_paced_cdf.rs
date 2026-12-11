//! The CDF frame updates the local lookup table and wakes matching active strategies.
use crate::paced_cdf::{connect, decode, supported, Client, CrossingCdf, Frame, PERIOD_US};
use crate::pre_trade::monitor_channel::MonitorChannel;
use anyhow::Result;
use iceoryx2::prelude::*;
use order_common::TradingVenue;
use runtime_common::time_util::get_timestamp_us;
use std::{cell::RefCell, collections::HashMap, rc::Rc, time::Duration};

#[derive(Default)]
struct Cache {
    slot: i64,
    curves: HashMap<String, CrossingCdf>,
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
            Frame::Curve(symbol, cdf)
                if cdf.end_us / PERIOD_US == self.slot && !self.curves.contains_key(symbol) =>
            {
                self.curves.insert(symbol.to_owned(), cdf);
                self.requests.remove(symbol);
                Some(symbol)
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
}

thread_local! {
    static FEEDS: RefCell<HashMap<TradingVenue, Feed>> = RefCell::default();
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
            return Some(f(cdf));
        }
        if feed.cache.should_request(symbol, now) {
            if let Err(err) = feed.client.request(symbol) {
                log::debug!("paced CDF refresh {venue:?}/{symbol}: {err:#}");
            }
        }
        None
    })
}

async fn receive(venue: TradingVenue) -> Result<()> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let client = Rc::new(connect(&node, venue)?);
    FEEDS.with_borrow_mut(|feeds| {
        feeds.insert(
            venue,
            Feed {
                client: Rc::clone(&client),
                cache: Cache::default(),
            },
        )
    });
    log::info!(
        "Exec subscribed to paced_cdf_pbs/{}/cdf_15s",
        venue.data_pub_slug()
    );
    loop {
        for _ in 0..256 {
            let Some(sample) = client.updates.receive()? else {
                break;
            };
            let now = get_timestamp_us();
            match decode(sample.payload(), venue) {
                Ok(frame) => {
                    let changed = FEEDS
                        .with_borrow_mut(|feeds| feeds.get_mut(&venue)?.cache.apply(frame, now));
                    if let Some(symbol) = changed {
                        MonitorChannel::instance()
                            .strategy_mgr()
                            .borrow_mut()
                            .on_paced_cdf(venue, symbol, now);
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
                if let Err(err) = receive(venue).await {
                    log::debug!("Exec paced CDF unavailable on {venue:?}: {err:#}");
                }
                FEEDS.with_borrow_mut(|feeds| feeds.remove(&venue));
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
        let mut bytes = b"CDF1".to_vec();
        bytes.extend_from_slice(&[TradingVenue::OkexFutures.to_u8(), symbol.len() as u8, 1, 0]);
        bytes.extend_from_slice(&(slot * PERIOD_US as u64).to_le_bytes());
        bytes.extend_from_slice(symbol.as_bytes());
        bytes.extend_from_slice(&f64::from(byte).to_le_bytes());
        bytes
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
