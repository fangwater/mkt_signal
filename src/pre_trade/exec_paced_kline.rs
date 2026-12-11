//! Read the same retained per-venue crossing windows on startup and while running.
use crate::spread_pbs::paced_window::{snapshot_service, subscribe, CrossWindow, Snapshot};
pub(crate) use crate::spread_pbs::paced_window::{MAX_QUOTE_AGE_US, PERIOD_US};
use crate::spread_pbs::publisher::DEFAULT_DAT_SERVICE_ROOT;
use iceoryx2::prelude::*;
use order_common::TradingVenue;
use std::{cell::RefCell, collections::HashMap, time::Duration};

thread_local! {
    static MARKETS: RefCell<HashMap<TradingVenue, Snapshot>> = RefCell::default();
}

pub(crate) fn with_window<T>(
    venue: TradingVenue,
    symbol: &str,
    now_us: i64,
    f: impl FnOnce(&CrossWindow) -> T,
) -> Option<T> {
    MARKETS.with_borrow(|markets| markets.get(&venue)?.get(symbol, now_us).map(f))
}

pub fn start(venues: &[TradingVenue]) {
    for venue in venues.iter().copied().filter(TradingVenue::is_futures) {
        tokio::task::spawn_local(async move {
            let path = snapshot_service(DEFAULT_DAT_SERVICE_ROOT, venue);
            loop {
                match NodeBuilder::new()
                    .create::<ipc::Service>()
                    .map_err(anyhow::Error::from)
                    .and_then(|node| subscribe(&node, &path))
                {
                    Ok(sub) => {
                        log::info!("Exec paced TWAP subscribed to {path}");
                        loop {
                            match sub.receive() {
                                Ok(Some(sample)) => match Snapshot::decode(sample.payload()) {
                                    Ok(snapshot) => MARKETS.with_borrow_mut(|m| {
                                        m.insert(venue, snapshot);
                                    }),
                                    Err(err) => {
                                        log::warn!("invalid paced window on {path}: {err:#}");
                                        MARKETS.with_borrow_mut(|m| {
                                            m.remove(&venue);
                                        });
                                    }
                                },
                                Ok(None) => (),
                                Err(err) => {
                                    log::warn!(
                                        "Exec paced window receive failed on {path}: {err:?}"
                                    );
                                    break;
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    }
                    Err(err) => log::debug!("Exec paced window unavailable on {path}: {err:#}"),
                }
                MARKETS.with_borrow_mut(|m| {
                    m.remove(&venue);
                });
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cash_venues_need_no_subscriber_runtime() {
        // A subscriber task would require an active LocalSet, even with no publisher present.
        start(&[TradingVenue::OkexMargin, TradingVenue::BinanceMargin]);
    }
}
