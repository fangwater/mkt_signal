//! One retained, replaceable snapshot per native venue.
use super::{next_book_boundary, Market, Snapshot, PERIOD_US};
use crate::spread_pbs::publisher::SpreadPbsPublishRoots;
use crate::spread_pbs::zmq_forward::decode_bbo_meta;
use anyhow::Result;
use bincode::Options;
use iceoryx2::{
    port::{publisher::Publisher, subscriber::Subscriber, update_connections::UpdateConnections},
    prelude::*,
};
use mkt_parsers::msg::mkt_msg::{AskBidSpreadMsg, KlineMsg};
use order_common::TradingVenue;
use runtime_common::{symbol_util::normalize_symbol_for_internal, time_util::get_timestamp_us};
use std::{cell::RefCell, rc::Rc, time::Duration};
use trade_signal::Quote;

pub(crate) fn snapshot_service(root: &str, venue: TradingVenue) -> String {
    format!("{root}/{}/paced_window_15s", venue.data_pub_slug())
}

pub(crate) fn subscribe(
    node: &Node<ipc::Service>,
    name: &str,
) -> Result<Subscriber<ipc::Service, [u8], ()>> {
    let service = node
        .service_builder(&ServiceName::new(name)?)
        .publish_subscribe::<[u8]>()
        .open()?;
    Ok(service.subscriber_builder().buffer_size(1).create()?)
}

impl Snapshot {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        Ok(bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(bytes.len() as u64)
            .deserialize(bytes)?)
    }
}

pub(in crate::spread_pbs) struct WindowFeed {
    market: Rc<RefCell<Market>>,
    publisher: Publisher<ipc::Service, [u8], ()>,
    last_sent_slot: Option<i64>,
    dirty: bool,
    encoded: Vec<u8>,
}

impl WindowFeed {
    pub(in crate::spread_pbs) fn new(
        node: Node<ipc::Service>,
        venue: TradingVenue,
        roots: &SpreadPbsPublishRoots,
    ) -> Result<Self> {
        let name = snapshot_service(roots.dat_root(), venue);
        let service = node
            .service_builder(&ServiceName::new(&name)?)
            .publish_subscribe::<[u8]>()
            .max_publishers(1)
            .max_subscribers(128)
            .max_nodes(129)
            .history_size(1)
            .subscriber_max_buffer_size(1)
            .subscriber_max_borrowed_samples(1)
            .enable_safe_overflow(true)
            .open_or_create()?;
        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4096)
            .allocation_strategy(AllocationStrategy::PowerOfTwo)
            .max_loaned_samples(1)
            .create()?;
        let market = Rc::new(RefCell::new(Market::default()));
        let weak = Rc::downgrade(&market);
        let name = ServiceName::new(&format!(
            "{}/{}/ask_bid_spread",
            roots.spread_root(),
            venue.market_data_pub_slug()
        ))?;
        // The BBO writer may run in a separate bookticker process.
        tokio::task::spawn_local(async move {
            while weak.strong_count() > 0 {
                match open_bbo(&node, &name) {
                    Ok(sub) => {
                        while let Some(market) = weak.upgrade() {
                            if let Err(err) = drain_bbo(&sub, &market, venue, get_timestamp_us) {
                                log::warn!("paced window BBO receive failed ({venue:?}): {err:#}");
                                break;
                            }
                            drop(market);
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    }
                    Err(err) => log::debug!("paced window BBO unavailable ({venue:?}): {err:#}"),
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(Self {
            market,
            publisher,
            encoded: Vec::new(),
            dirty: true,
            last_sent_slot: None,
        })
    }

    pub(in crate::spread_pbs) fn observe(&mut self, bar: &KlineMsg, now_us: i64) {
        self.market.borrow_mut().observe(bar, now_us);
        self.dirty = true;
    }

    pub(in crate::spread_pbs) fn flush(&mut self, now_us: i64) -> Result<()> {
        // Deliver retained history even if no trades arrive after a consumer connects.
        self.publisher.update_connections()?;
        let slot = now_us / PERIOD_US;
        if self.last_sent_slot == Some(slot) && !self.dirty {
            return Ok(());
        }
        let snapshot = self.market.borrow_mut().snapshot(slot);
        self.encoded.clear();
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .serialize_into(&mut self.encoded, &snapshot)?;
        self.publisher
            .loan_slice_uninit(self.encoded.len())?
            .write_from_slice(&self.encoded)
            .send()?;
        self.last_sent_slot = Some(slot);
        self.dirty = false;
        Ok(())
    }
}

fn open_bbo(
    node: &Node<ipc::Service>,
    name: &ServiceName,
) -> Result<Subscriber<ipc::Service, [u8; 128], ()>> {
    let service = node
        .service_builder(name)
        .publish_subscribe::<[u8; 128]>()
        .open()?;
    Ok(service.subscriber_builder().buffer_size(8192).create()?)
}

fn drain_bbo(
    sub: &Subscriber<ipc::Service, [u8; 128], ()>,
    market: &RefCell<Market>,
    venue: TradingVenue,
    mut now: impl FnMut() -> i64,
) -> Result<()> {
    for _ in 0..8192 {
        let Some(sample) = sub.receive()? else { break };
        let seen = now();
        if let Some(start) = next_book_boundary(seen) {
            observe_bbo(
                &mut market.borrow_mut(),
                venue,
                sample.payload(),
                seen,
                start,
            );
        }
    }
    Ok(())
}

fn observe_bbo(market: &mut Market, venue: TradingVenue, bytes: &[u8; 128], seen: i64, start: i64) {
    let Ok(meta) = decode_bbo_meta(bytes) else {
        return;
    };
    if meta.symbol.len() + 48 > bytes.len()
        || venue.market_data_venue_for_symbol(meta.symbol) != venue
    {
        return;
    }
    let quote = Quote {
        ts: meta.event_ts_us,
        bid: AskBidSpreadMsg::get_bid_price(bytes),
        ask: AskBidSpreadMsg::get_ask_price(bytes),
        bid_qty: AskBidSpreadMsg::get_bid_amount(bytes),
        ask_qty: AskBidSpreadMsg::get_ask_amount(bytes),
    };
    market.observe_quote(
        &normalize_symbol_for_internal(meta.symbol),
        quote,
        seen,
        start,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spread_pbs::publisher::SpreadPbsPublisherPool;
    use order_common::Side;

    fn isolated_pool(dir: &std::path::Path) -> SpreadPbsPublisherPool {
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(dir.as_os_str().as_encoded_bytes()).unwrap(),
        );
        SpreadPbsPublisherPool::with_test_config(config)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn okx_exec_receives_separate_retained_windows_for_swap_and_spot() {
        use crate::spread_pbs::okex::normalize_okex_symbol;
        use runtime_common::{exec_market::runtime_venues, execution_backend::ExecBackend};

        let dir = tempfile::tempdir().unwrap();
        tokio::task::LocalSet::new()
            .run_until(async {
                let pool = isolated_pool(dir.path());
                let roots = SpreadPbsPublishRoots::test();
                let reader = pool.window_node().unwrap();
                let now = 100 * PERIOD_US;
                let mut publishers = Vec::new();
                let venues = runtime_venues(TradingVenue::OkexFutures, ExecBackend::Native);
                assert_eq!(
                    venues,
                    [TradingVenue::OkexFutures, TradingVenue::OkexMargin]
                );
                for venue in venues {
                    let (instrument, low, high, slug) = match venue {
                        TradingVenue::OkexFutures => ("BTC-USDT-SWAP", 99.0, 101.0, "okex-futures"),
                        TradingVenue::OkexMargin => ("BTC-USDT", 100.0, 102.0, "okex-margin"),
                        _ => unreachable!(),
                    };
                    let symbol = normalize_okex_symbol(instrument);
                    assert_eq!(symbol, "BTCUSDT");
                    let mut feed =
                        WindowFeed::new(pool.window_node().unwrap(), venue, &roots).unwrap();
                    let bbo = pool
                        .bbo_for(venue.data_pub_slug(), roots.spread_root())
                        .unwrap();
                    let bbo_name =
                        ServiceName::new(&format!("spread_pbs_test/{slug}/ask_bid_spread"))
                            .unwrap();
                    let quotes = open_bbo(&reader, &bbo_name).unwrap();
                    for slot in 80..100 {
                        let start = slot * PERIOD_US;
                        bbo.publish_bbo(&symbol, start - 10, 100.0, 1.0, 101.0, 1.0)
                            .unwrap();
                        drain_bbo(&quotes, &feed.market, venue, || start - 1).unwrap();
                        let bar = KlineMsg::create_with_count(
                            symbol.clone(),
                            100.0,
                            high,
                            low,
                            100.0,
                            1.0,
                            start / 1000,
                            1,
                        );
                        feed.observe(&bar, start + PERIOD_US);
                    }
                    feed.flush(now).unwrap();
                    publishers.push((venue, feed, slug));
                }
                for (venue, feed, slug) in &mut publishers {
                    let path = snapshot_service(roots.dat_root(), *venue);
                    assert_eq!(path, format!("dat_pbs_test/{slug}/paced_window_15s"));
                    let sub = subscribe(&reader, &path).unwrap();
                    feed.flush(now).unwrap();
                    let snapshot =
                        Snapshot::decode(sub.receive().unwrap().unwrap().payload()).unwrap();
                    let window = snapshot.get("BTCUSDT", now).unwrap();
                    let (buy, sell) = if *venue == TradingVenue::OkexFutures {
                        (1.0, 0.0)
                    } else {
                        (0.0, 1.0)
                    };
                    assert_eq!(window.cross_probabilities(Side::Buy, 0.0, 0.1), (buy, buy));
                    assert_eq!(
                        window.cross_probabilities(Side::Sell, 0.0, 0.1),
                        (sell, sell)
                    );
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn late_subscriber_gets_all_symbols_and_live_replaces_the_same_window() {
        let dir = tempfile::tempdir().unwrap();
        tokio::task::LocalSet::new()
            .run_until(async {
                let pool = isolated_pool(dir.path());
                let node = || pool.window_node().unwrap();
                let roots = SpreadPbsPublishRoots::test();
                let venue = TradingVenue::BinanceFutures;
                let bbo = pool
                    .bbo_for(venue.data_pub_slug(), roots.spread_root())
                    .unwrap();
                let reader_node = node();
                let quotes =
                    open_bbo(&reader_node, &ServiceName::new(bbo.service_name()).unwrap()).unwrap();
                let path = snapshot_service(roots.dat_root(), venue);
                let mut feed = WindowFeed::new(node(), venue, &roots).unwrap();
                let live = subscribe(&reader_node, &path).unwrap();
                let mut symbols: Vec<_> = (0..64).map(|i| format!("TEST{i}USDT")).collect();
                // Includes a COIN-M symbol on the shared BBO service, and a symbol missing a candle.
                symbols.extend(["BTCUSD_PERP".into(), "GAPUSDT".into()]);
                for slot in 80..100 {
                    let start = slot * PERIOD_US;
                    for symbol in &symbols {
                        bbo.publish_bbo(symbol, start - 10, 100.0, 1.0, 101.0, 1.0)
                            .unwrap();
                    }
                    drain_bbo(&quotes, &feed.market, venue, || start - 1).unwrap();
                    for symbol in &symbols {
                        if symbol == "GAPUSDT" && slot == 86 {
                            continue;
                        }
                        let low = if slot % 2 == 0 { 98.0 } else { 100.0 };
                        let bar = KlineMsg::create_with_count(
                            symbol.clone(),
                            100.0,
                            102.0,
                            low,
                            100.0,
                            1.0,
                            start / 1000,
                            1,
                        );
                        feed.observe(&bar, start + PERIOD_US);
                    }
                    feed.flush(start + PERIOD_US).unwrap();
                }
                let now = 100 * PERIOD_US;
                let sample = live.receive().unwrap().unwrap();
                let first = Snapshot::decode(sample.payload()).unwrap();
                drop(sample);
                assert_eq!(first.symbols.len(), 64);
                let expected =
                    first
                        .get("TEST0USDT", now)
                        .unwrap()
                        .cross_probabilities(Side::Buy, 1.0, 1.0);
                assert_eq!(expected, (0.5, 0.5));
                let late = subscribe(&reader_node, &path).unwrap();
                // Poll connections without emitting another sample.
                feed.flush(now).unwrap();
                let snapshot =
                    Snapshot::decode(late.receive().unwrap().unwrap().payload()).unwrap();
                for symbol in &symbols[..64] {
                    assert_eq!(
                        snapshot
                            .get(symbol, now)
                            .unwrap()
                            .cross_probabilities(Side::Buy, 1.0, 1.0),
                        expected
                    );
                }
                assert!(snapshot.get("BTCUSD", now).is_none());
                assert!(snapshot.get("GAPUSDT", now).is_none());
                assert!(snapshot.get("TEST0USDT", now + PERIOD_US).is_none());
                assert!(snapshot.get("TEST0USDT", now - PERIOD_US).is_none());
                // Only this symbol has a valid slot 100. Both clients replace the entire market.
                bbo.publish_bbo("TEST0USDT", now - 10, 100.0, 1.0, 101.0, 1.0)
                    .unwrap();
                drain_bbo(&quotes, &feed.market, venue, || now - 1).unwrap();
                let bar = KlineMsg::create_with_count(
                    "TEST0USDT".into(),
                    100.0,
                    102.0,
                    100.0,
                    101.0,
                    1.0,
                    now / 1000,
                    1,
                );
                let next = now + PERIOD_US;
                feed.observe(&bar, next);
                feed.flush(next).unwrap();
                for sub in [&live, &late] {
                    let snap = Snapshot::decode(sub.receive().unwrap().unwrap().payload()).unwrap();
                    assert_eq!(snap.symbols.len(), 1);
                    assert_eq!(
                        snap.get("TEST0USDT", next).unwrap().cross_probabilities(
                            Side::Buy,
                            1.0,
                            1.0
                        ),
                        (0.45, 0.45)
                    );
                }
                // Restart in the same slot. The live subscriber must discard that valid window.
                drop(feed);
                let mut restarted = WindowFeed::new(node(), venue, &roots).unwrap();
                restarted.flush(next).unwrap();
                assert!(Snapshot::decode(live.receive().unwrap().unwrap().payload())
                    .unwrap()
                    .symbols
                    .is_empty());
            })
            .await;
    }
}
