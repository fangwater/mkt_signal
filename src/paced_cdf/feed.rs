use super::market::{next_book_boundary, Market};
use super::message::{empty_frame, reset_frame, MAX_BYTES, MAX_SYMBOL};
use super::{supported, PERIOD_US};
use crate::spread_pbs::publisher::{DEFAULT_DAT_SERVICE_ROOT, DEFAULT_SPREAD_SERVICE_ROOT};
use crate::spread_pbs::zmq_forward::decode_bbo_meta;
use anyhow::{ensure, Context, Result};
use iceoryx2::{
    port::{
        port_identifiers::UniquePublisherId, publisher::Publisher, subscriber::Subscriber,
        update_connections::UpdateConnections,
    },
    prelude::*,
    service::port_factory::publish_subscribe::PortFactory as PubSubService,
};
use mkt_parsers::msg::mkt_msg::{AskBidSpreadMsg, KlineMsg};
use order_common::TradingVenue;
use runtime_common::{symbol_util::normalize_symbol_for_internal, time_util::get_timestamp_us};
use std::time::{Duration, Instant};
use trade_signal::Quote;

type Sub<T> = Subscriber<ipc::Service, T, ()>;
type Pub<T> = Publisher<ipc::Service, T, ()>;
const INPUT_BUFFER: usize = 8192;
const OUTPUT_BUFFER: usize = 256;
const REQUEST_BUFFER: usize = 64;

fn name(venue: TradingVenue, channel: &str) -> Result<ServiceName> {
    Ok(ServiceName::new(&format!(
        "paced_cdf_pbs/{}/{channel}",
        venue.data_pub_slug()
    ))?)
}

// The request port carries only a zero-padded UTF-8 symbol. Requests are idempotent.
pub struct Client {
    pub updates: Sub<[u8]>,
    live: PubSubService<ipc::Service, [u8], ()>,
    requests: Pub<[u8; MAX_SYMBOL]>,
}

impl Client {
    // Admission is infrequent. Check the actual writer of the received frame, including
    // node liveness after an ungraceful exit that left its IPC registration behind.
    pub(crate) fn publisher_alive(&self, origin: UniquePublisherId) -> bool {
        let mut writer = None;
        self.live.dynamic_config().list_publishers(|p| {
            if p.publisher_id == origin {
                writer = Some(p.node_id);
            }
            CallbackProgression::Continue
        });
        let Some(writer) = writer else { return false };
        let mut alive = false;
        let result = self.live.nodes(|state| {
            if *state.node_id() == writer {
                alive = matches!(state, NodeState::Alive(_));
                CallbackProgression::Stop
            } else {
                CallbackProgression::Continue
            }
        });
        result.is_ok() && alive
    }

    pub fn request(&self, symbol: &str) -> Result<()> {
        ensure!(
            (1..=MAX_SYMBOL).contains(&symbol.len()),
            "invalid refresh symbol length"
        );
        let mut payload = [0_u8; MAX_SYMBOL];
        payload[..symbol.len()].copy_from_slice(symbol.as_bytes());
        self.requests.send_copy(payload)?;
        Ok(())
    }
}

pub fn connect(node: &Node<ipc::Service>, venue: TradingVenue) -> Result<Client> {
    let live = node
        .service_builder(&name(venue, "cdf_15s")?)
        .publish_subscribe::<[u8]>()
        .open()?;
    let updates = live
        .subscriber_builder()
        .buffer_size(OUTPUT_BUFFER)
        .create()?;
    let service = node
        .service_builder(&name(venue, "refresh_15s")?)
        .publish_subscribe::<[u8; MAX_SYMBOL]>()
        .open()?;
    let requests = service.publisher_builder().create()?;
    Ok(Client {
        updates,
        requests,
        live,
    })
}

struct Output {
    publisher: Pub<[u8]>,
    requests: Sub<[u8; MAX_SYMBOL]>,
    venue: TradingVenue,
}

impl Output {
    fn new(node: &Node<ipc::Service>, venue: TradingVenue) -> Result<Self> {
        ensure!(
            supported(venue),
            "paced CDF requires a crypto futures venue"
        );
        let live = node
            .service_builder(&name(venue, "cdf_15s")?)
            .publish_subscribe::<[u8]>()
            .max_publishers(1)
            .max_subscribers(128)
            .max_nodes(129)
            .subscriber_max_buffer_size(OUTPUT_BUFFER)
            .subscriber_max_borrowed_samples(1)
            .history_size(1)
            .enable_safe_overflow(true)
            .open_or_create()?;
        let publisher = live
            .publisher_builder()
            .initial_max_slice_len(MAX_BYTES)
            .max_loaned_samples(1)
            .create()?;
        let refresh = node
            .service_builder(&name(venue, "refresh_15s")?)
            .publish_subscribe::<[u8; MAX_SYMBOL]>()
            .max_publishers(128)
            .max_subscribers(1)
            .max_nodes(129)
            .subscriber_max_buffer_size(REQUEST_BUFFER)
            .history_size(0)
            .enable_safe_overflow(true)
            .open_or_create()?;
        let requests = refresh
            .subscriber_builder()
            .buffer_size(REQUEST_BUFFER)
            .create()?;
        let output = Self {
            publisher,
            requests,
            venue,
        };
        output.send(&reset_frame(venue))?;
        Ok(output)
    }

    fn send(&self, bytes: &[u8]) -> Result<()> {
        self.publisher
            .loan_slice_uninit(bytes.len())?
            .write_from_slice(bytes)
            .send()?;
        Ok(())
    }

    fn publish(&mut self, market: &mut Market, now: i64) -> Result<()> {
        if let Err(err) = self.publisher.update_connections() {
            log::debug!("paced CDF connection update will retry: {err:?}");
        }
        let slot = now / PERIOD_US;
        market.schedule_slot(slot);
        for _ in 0..REQUEST_BUFFER {
            let Some(sample) = self.requests.receive()? else {
                break;
            };
            let bytes = sample.payload();
            let len = bytes.iter().position(|&x| x == 0).unwrap_or(bytes.len());
            if let Ok(symbol) = std::str::from_utf8(&bytes[..len]) {
                if (1..=MAX_SYMBOL).contains(&len) && !symbol.contains(char::is_control) {
                    market.request(symbol);
                }
            }
        }
        // Spread a full-market boundary over several input drains. A missing feed never stalls the clock.
        for _ in 0..32 {
            let Some(symbol) = market.next_update() else {
                break;
            };
            let bytes = match market.window(&symbol, slot) {
                Some(cdf) => cdf.encode(self.venue, &symbol)?,
                None => empty_frame(self.venue, &symbol, slot * PERIOD_US)?,
            };
            if let Err(err) = self.send(&bytes) {
                market.request(&symbol);
                log::warn!("paced CDF publish {:?}/{symbol}: {err:#}", self.venue);
                break;
            }
        }
        Ok(())
    }
}

struct Input {
    name: ServiceName,
    subscriber: Option<Sub<[u8; 128]>>,
    retry_at: Instant,
}

impl Input {
    fn new(name: String) -> Result<Self> {
        Ok(Self {
            name: ServiceName::new(&name)?,
            subscriber: None,
            retry_at: Instant::now(),
        })
    }

    fn open(&self, node: &Node<ipc::Service>) -> Result<Sub<[u8; 128]>> {
        let service = node
            .service_builder(&self.name)
            .publish_subscribe::<[u8; 128]>()
            .open()?;
        Ok(service
            .subscriber_builder()
            .buffer_size(INPUT_BUFFER)
            .create()?)
    }

    fn drain(
        &mut self,
        node: &Node<ipc::Service>,
        mut receive: impl FnMut(&[u8; 128]) -> Result<()>,
    ) -> Result<()> {
        if self.subscriber.is_none() && Instant::now() >= self.retry_at {
            self.retry_at = Instant::now() + Duration::from_secs(1);
            match self.open(node) {
                Ok(sub) => {
                    log::info!("paced CDF subscribed to {}", self.name);
                    self.subscriber = Some(sub);
                }
                Err(err) => log::debug!("paced CDF waiting for {}: {err:#}", self.name),
            }
        }
        if let Some(sub) = &self.subscriber {
            for _ in 0..INPUT_BUFFER {
                match sub.receive() {
                    Ok(Some(sample)) => receive(sample.payload())?,
                    Ok(None) => break,
                    Err(err) => {
                        log::warn!("paced CDF input {}: {err}", self.name);
                        self.subscriber = None;
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

fn observe_bbo(market: &mut Market, venue: TradingVenue, bytes: &[u8; 128], seen: i64) {
    let Ok(meta) = decode_bbo_meta(bytes) else {
        return;
    };
    if meta.symbol.len() + 48 > bytes.len()
        || venue.market_data_venue_for_symbol(meta.symbol) != venue
    {
        return;
    }
    let symbol = normalize_symbol_for_internal(meta.symbol);
    market.track(&symbol);
    let Some(start) = next_book_boundary(meta.event_ts_us) else {
        return;
    };
    let quote = Quote {
        ts: meta.event_ts_us,
        bid: AskBidSpreadMsg::get_bid_price(bytes),
        ask: AskBidSpreadMsg::get_ask_price(bytes),
        bid_qty: AskBidSpreadMsg::get_bid_amount(bytes),
        ask_qty: AskBidSpreadMsg::get_ask_amount(bytes),
    };
    market.observe_quote(&symbol, quote, seen, start);
}

/// Run one independent publisher for a native market, shared by all local Exec accounts.
pub fn run(venue: TradingVenue) -> Result<()> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let mut output = Output::new(&node, venue).context("create paced CDF outputs")?;
    let mut bbo = Input::new(format!(
        "{DEFAULT_SPREAD_SERVICE_ROOT}/{}/ask_bid_spread",
        venue.market_data_pub_slug()
    ))?;
    let mut bars = Input::new(format!(
        "{DEFAULT_DAT_SERVICE_ROOT}/{}/kline_15s",
        venue.data_pub_slug()
    ))?;
    let mut market = Market::default();
    log::info!("publishing {}", name(venue, "cdf_15s")?);
    loop {
        bbo.drain(&node, |bytes| {
            observe_bbo(&mut market, venue, bytes, get_timestamp_us());
            Ok(())
        })?;
        bars.drain(&node, |bytes| {
            if let Ok(bar) = KlineMsg::from_bytes(bytes) {
                if venue.market_data_venue_for_symbol(&bar.symbol) == venue {
                    market.observe(&bar, get_timestamp_us());
                }
            }
            Ok(())
        })?;
        output.publish(&mut market, get_timestamp_us())?;
        if node.wait(Duration::from_millis(2)).is_err() {
            return Ok(()); // Drop the single-writer ports on supervisor shutdown.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paced_cdf::message::{decode, Frame};
    use order_common::Side;

    fn packet(data: &[u8]) -> [u8; 128] {
        let mut bytes = [0; 128];
        bytes[..data.len()].copy_from_slice(data);
        bytes
    }

    fn isolated_config(dir: &tempfile::TempDir) -> iceoryx2::config::Config {
        let mut cfg = iceoryx2::config::Config::default();
        cfg.global.set_root_path(
            &iceoryx2::prelude::Path::new(dir.path().as_os_str().as_encoded_bytes()).unwrap(),
        );
        // POSIX shared-memory names use the prefix independently of the file root.
        let prefix = format!(
            "paced_{}_",
            dir.path().file_name().unwrap().to_string_lossy()
        );
        cfg.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
        cfg
    }

    #[tokio::test(flavor = "current_thread")]
    async fn exec_subscription_requires_a_frame_from_the_live_venue_publisher() {
        use crate::pre_trade::exec_paced_cdf::{receive, subscribed};
        let dir = tempfile::tempdir().unwrap();
        let cfg = isolated_config(&dir);
        let node = NodeBuilder::new()
            .config(&cfg)
            .create::<ipc::Service>()
            .unwrap();
        let venue = TradingVenue::BinanceFutures;
        let mut out = Output::new(&node, venue).unwrap();
        let mut subscriber = Box::pin(receive(venue, NodeBuilder::new().config(&cfg)));
        let wait_for_confirmation = || async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while !subscribed(venue) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("Exec should confirm the live writer");
        };
        tokio::select! {
            biased;
            result = &mut subscriber => panic!("subscriber exited: {result:?}"),
            _ = std::future::ready(()) => (),
        }
        // Creating a subscriber handle alone has not delivered the retained startup frame.
        assert!(!subscribed(venue));
        out.publish(&mut Market::default(), PERIOD_US).unwrap();
        tokio::select! {
            result = &mut subscriber => panic!("subscriber exited: {result:?}"),
            _ = wait_for_confirmation() => (),
        }
        assert!(subscribed(venue)); // cold publisher, no candles or symbols yet
        assert!(!subscribed(TradingVenue::OkexFutures));
        assert!(!subscribed(TradingVenue::BinanceMargin));
        drop(out);
        assert!(!subscribed(venue)); // Exec still owns both IPC ports
        let mut replacement = Output::new(&node, venue).unwrap();
        assert!(!subscribed(venue)); // old frame does not qualify the new process
        replacement
            .publish(&mut Market::default(), PERIOD_US)
            .unwrap();
        tokio::select! {
            result = &mut subscriber => panic!("subscriber exited: {result:?}"),
            _ = wait_for_confirmation() => (),
        }
        assert!(subscribed(venue));
        drop(subscriber);
        assert!(!subscribed(venue));
    }

    #[test]
    fn delayed_and_clock_leading_books_use_venue_time_for_the_open() {
        let venue = TradingVenue::BinanceFutures;
        let name = "BTCUSDT";
        let mut market = Market::default();
        for slot in 80..100 {
            let start = slot * PERIOD_US;
            let received = if slot % 2 == 0 {
                start - 20_000
            } else {
                start + 700_000
            };
            for (event, seen, bid) in [
                (start - 1, received, 100.0),
                (start - 2, start + 800_000, 95.0), // older event arrives second
                (start, start + 800_001, 90.0),     // belongs to the new interval
            ] {
                let quote = AskBidSpreadMsg::create(name.into(), event, bid, 1.0, bid + 1.0, 1.0);
                observe_bbo(&mut market, venue, &packet(&quote.to_bytes()), seen);
            }
            let bar = KlineMsg::create_with_count(
                name.into(),
                100.0,
                101.0,
                99.5,
                100.0,
                1.0,
                start / 1000,
                1,
            );
            let result = market.observe(&bar, start + PERIOD_US);
            if slot == 99 {
                let symbol = result.unwrap();
                let cdf = market.window(&symbol, slot + 1).unwrap();
                assert_eq!(
                    cdf.cross_probabilities(order_common::Side::Buy, 0.0, 1.0),
                    (1.0, 1.0)
                );
            }
        }
    }

    #[test]
    fn empty_and_partial_updates_continue_over_silent_slots() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = isolated_config(&dir);
        let node = NodeBuilder::new()
            .config(&cfg)
            .create::<ipc::Service>()
            .unwrap();
        let venue = TradingVenue::BinanceFutures;
        let mut out = Output::new(&node, venue).unwrap();
        let client = connect(&node, venue).unwrap();
        let mut market = Market::default();
        let symbol = "BTCUSDT";
        let observation = |slot: i64| {
            while let Some(packet) = client.updates.receive().unwrap() {
                match decode(packet.payload(), venue).unwrap() {
                    Frame::NoSamples(key, end) if key == symbol && end == slot * PERIOD_US => {
                        return (0, None)
                    }
                    Frame::Curve(key, cdf) if key == symbol && cdf.end_us == slot * PERIOD_US => {
                        return (
                            cdf.sample_count(),
                            Some(cdf.cross_probabilities(Side::Buy, 0.0, 1.0).1),
                        )
                    }
                    _ => (),
                }
            }
            panic!("no current symbol frame for slot {slot}");
        };
        client.request(symbol).unwrap(); // No input data, including before the first-ever quote.
        out.publish(&mut market, 80 * PERIOD_US).unwrap();
        assert_eq!(observation(80), (0, None));
        for slot in [80, 82] {
            let start = slot * PERIOD_US;
            let book = AskBidSpreadMsg::create(symbol.into(), start - 1, 100.0, 1.0, 101.0, 1.0);
            observe_bbo(&mut market, venue, &packet(&book.to_bytes()), start - 1);
            let low = if slot == 80 { 99.0 } else { 100.0 };
            let bar = KlineMsg::create_with_count(
                symbol.into(),
                100.0,
                102.0,
                low,
                101.0,
                1.0,
                start / 1000,
                1,
            );
            market.observe(&bar, start + PERIOD_US);
            out.publish(&mut market, start + PERIOD_US).unwrap();
            if slot == 80 {
                assert_eq!(observation(81), (1, Some(1.0)));
            } else {
                assert_eq!(observation(83), (2, Some(0.5)));
            }
        }
        for slot in 84..=104 {
            out.publish(&mut market, slot * PERIOD_US).unwrap();
            let expected = if slot <= 100 {
                (2, Some(0.5))
            } else if slot <= 102 {
                (1, Some(0.0))
            } else {
                (0, None)
            };
            assert_eq!(observation(slot), expected);
        }
    }

    // Use the production input reader and both binary output ports on isolated shared memory.
    #[test]
    fn warm_refresh_live_update_restart_and_market_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = isolated_config(&dir);
        let node = NodeBuilder::new()
            .config(&cfg)
            .create::<ipc::Service>()
            .unwrap();
        let bn = TradingVenue::BinanceFutures;
        let okx = TradingVenue::OkexFutures;
        let mut out = Output::new(&node, bn).unwrap();
        let mut okx_output = Output::new(&node, okx).unwrap();
        assert!(Output::new(&node, TradingVenue::OkexMargin).is_err());
        let other = connect(&node, okx).unwrap();
        let mut books = Input::new("spread_pbs/binance-futures/ask_bid_spread".into()).unwrap();
        let mut bars = Input::new("dat_pbs/binance-futures/kline_15s".into()).unwrap();
        let writer = |input: &Input| {
            node.service_builder(&input.name)
                .publish_subscribe::<[u8; 128]>()
                .subscriber_max_buffer_size(INPUT_BUFFER)
                .open_or_create()
                .unwrap()
                .publisher_builder()
                .create()
                .unwrap()
        };
        let book_tx = writer(&books);
        let bar_tx = writer(&bars);
        books.drain(&node, |_| Ok(())).unwrap();
        bars.drain(&node, |_| Ok(())).unwrap();
        let mut market = Market::default();
        let live = connect(&node, bn).unwrap();
        let symbols = ["BTCUSDT", "ETHUSDT", "BTCUSD_PERP", "GAPUSDT"];
        for slot in 80..100 {
            let start = slot * PERIOD_US;
            for symbol in symbols {
                let book =
                    AskBidSpreadMsg::create(symbol.into(), start - 10, 100.0, 1.0, 101.0, 1.0);
                book_tx.send_copy(packet(&book.to_bytes())).unwrap();
                if symbol != "GAPUSDT" || slot != 90 {
                    let bar = KlineMsg::create_with_count(
                        symbol.into(),
                        100.0,
                        102.0,
                        if symbol == "ETHUSDT" { 100.0 } else { 98.0 },
                        101.0,
                        1.0,
                        start / 1000,
                        1,
                    );
                    bar_tx.send_copy(packet(&bar.to_bytes())).unwrap();
                }
            }
            books
                .drain(&node, |b| {
                    observe_bbo(&mut market, bn, b, start - 1);
                    Ok(())
                })
                .unwrap();
            bars.drain(&node, |b| {
                let bar = KlineMsg::from_bytes(b)?;
                if bn.market_data_venue_for_symbol(&bar.symbol) == bn {
                    market.observe(&bar, start + PERIOD_US);
                }
                Ok(())
            })
            .unwrap();
        }
        out.publish(&mut market, 100 * PERIOD_US).unwrap();
        let drain = |client: &Client, venue| {
            let mut curves = Vec::new();
            while let Some(s) = client.updates.receive().unwrap() {
                if let Frame::Curve(symbol, cdf) = decode(s.payload(), venue).unwrap() {
                    curves.push((
                        symbol.to_owned(),
                        cdf.cross_probabilities(Side::Buy, 1.0, 1.0),
                    ));
                }
            }
            curves.sort_by(|a, b| a.0.cmp(&b.0));
            curves
        };
        assert_eq!(
            drain(&live, bn),
            vec![
                ("BTCUSDT".into(), (1.0, 1.0)),
                ("ETHUSDT".into(), (0.0, 0.0)),
                ("GAPUSDT".into(), (1.0, 1.0))
            ]
        );
        assert!(drain(&other, okx).is_empty());
        // The same internal key from an OKX swap has an independent book, curve and topic.
        let mut swaps = Market::default();
        for slot in 80..100 {
            let start = slot * PERIOD_US;
            let symbol = "BTC-USDT-SWAP";
            let book = AskBidSpreadMsg::create(symbol.into(), start - 10, 100.0, 1.0, 101.0, 1.0);
            observe_bbo(&mut swaps, okx, &packet(&book.to_bytes()), start - 1);
            let bar = KlineMsg::create_with_count(
                symbol.into(),
                100.0,
                102.0,
                99.0,
                101.0,
                1.0,
                start / 1000,
                1,
            );
            swaps.observe(&bar, start + PERIOD_US);
        }
        okx_output.publish(&mut swaps, 100 * PERIOD_US).unwrap();
        assert_eq!(drain(&other, okx), vec![("BTCUSDT".into(), (0.0, 1.0))]);
        assert!(drain(&live, bn).is_empty());
        let late = connect(&node, bn).unwrap();
        // A late reader can request BTC without new books/trades/candles.
        drain(&late, bn);
        late.request("BTCUSDT").unwrap();
        out.publish(&mut market, 100 * PERIOD_US).unwrap();
        // A late reader can also receive the retained frame for a different symbol.
        assert!(drain(&late, bn).contains(&("BTCUSDT".into(), (1.0, 1.0))));
        assert_eq!(drain(&live, bn).len(), 1);
        late.request("BTCUSDT").unwrap();
        out.publish(&mut market, 101 * PERIOD_US).unwrap();
        assert_eq!(drain(&late, bn).len(), 3);
        drain(&live, bn);
        drop(out);
        let _restarted = Output::new(&node, bn).unwrap();
        let reset = live.updates.receive().unwrap().unwrap();
        assert!(matches!(decode(reset.payload(), bn).unwrap(), Frame::Reset));
    }
}
