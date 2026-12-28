use anyhow::{bail, Context, Result};
use clap::Parser;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use std::cell::{Cell, RefCell};
use std::net::IpAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

use super::factors::{peer, Book, Update, LOCAL};
use super::logging;
use super::msg::{
    symbol_bytes, TfMsg, FACTORS, FLAG_LATE, FLAG_SAME_MS, FLAG_WARM, KIND_QUOTE, KIND_TRADE,
    VERSION,
};
use super::sbe;
use super::servers;
use super::stats::Hist;
use super::symbols::SymbolTable;
use crate::spread_pbs::adapter::{SubscriptionAckPolicy, VenueAdapter};
use crate::spread_pbs::binance::BinanceAdapter;
use crate::spread_pbs::bitget::BitgetAdapter;
use crate::spread_pbs::bybit::BybitAdapter;
use crate::spread_pbs::gate_sbe::GateSbeAdapter;
use crate::spread_pbs::ws::{
    run_public_ws_observed, ConnectionEvent, ConnectionObserver, FrameHandler, RollingRestartSpec,
    WsLoopParams,
};
use mkt_parsers::bitget::normalize_ts_to_us;
use order_common::TradingVenue;
use runtime_common::affinity::pin_to_core;
use runtime_common::fast_hash::{fast_hash_map, FastHashMap};
use runtime_common::time_util::get_timestamp_us;

const REPORT_EVERY: Duration = Duration::from_secs(30);
const COVERAGE_AFTER: Duration = Duration::from_secs(120);
/// Both legs of a stream reconnect twice a day, half a period apart, so the
/// venues' own 24 h disconnect never takes them down together.
const RECONNECT_PERIOD: Duration = Duration::from_secs(12 * 3600);
/// Subscription snapshots carry the time of the last change, not of delivery.
const STALE_US: i64 = 10_000_000;
const QUOTE_IDLE: Duration = Duration::from_secs(120);
const MOVE_TIMEOUT: Duration = Duration::from_secs(10);
const MOVE_OVERLAP: Duration = Duration::from_secs(3);
/// After a move, a line stays put this long unless its server fails.
const MOVE_REST: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Bn,
    Cross,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Venue {
    BinanceFutures = 0,
    BinanceSpot = 1,
    Bitget = 2,
    Gate = 3,
    Bybit = 4,
}

impl Venue {
    fn name(self) -> &'static str {
        match self {
            Self::BinanceFutures => "bn_futures",
            Self::BinanceSpot => "bn_spot",
            Self::Bitget => "bitget",
            Self::Gate => "gate",
            Self::Bybit => "bybit",
        }
    }

    /// Gate answers with servers in several zones; the nearest saves over 1 ms.
    fn picks_server(self) -> bool {
        self == Self::Gate
    }
}

/// How the market-data thread waits for the next packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Poll {
    /// Sleep in the kernel when nothing arrives.
    Block,
    /// Never sleep: poll the sockets continuously. The CPU always shows 100%.
    Spin,
    /// Alternate the two every report window, to compare them on the same connections.
    Ab,
}

#[derive(Parser)]
struct Args {
    /// Isolated CPU for the quote/trade thread.
    #[arg(long)]
    core: usize,
    /// Table written by scripts/tf_mkt/gen_symbols.py.
    #[arg(long)]
    symbols: PathBuf,
    #[arg(long)]
    primary_ip: String,
    #[arg(long)]
    secondary_ip: String,
    /// Publish to `tf_mkt_test/...` instead of `tf_mkt/...`.
    #[arg(long)]
    test: bool,
    #[arg(long, value_enum, default_value = "block")]
    poll: Poll,
}

pub fn main(role: Role) -> Result<()> {
    let args = Args::parse();
    logging::start()?;
    servers::remember_cpus();
    if args.primary_ip == args.secondary_ip {
        bail!("primary and secondary source addresses must differ");
    }
    let table = SymbolTable::load(&args.symbols)?;
    // Funding 和日志一样继承 housekeeping 核。与两路 BBO 共享同一份标的表。
    let funding = if role == Role::Cross {
        Some(super::funding::start(
            &table,
            args.primary_ip.parse()?,
            args.secondary_ip.parse()?,
            args.test,
        )?)
    } else {
        None
    };
    pin_to_core(args.core)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = tokio::task::LocalSet::new().block_on(&runtime, run(role, args, table));
    if let Some(worker) = funding {
        worker.stop();
    }
    logging::drain();
    result
}

/// Publication shared by every feed of the process.
struct Output {
    publisher: Publisher<ipc::Service, TfMsg, ()>,
    seq: Cell<u64>,
    errors: Cell<u64>,
}

impl Output {
    fn send(&self, mut msg: TfMsg) {
        msg.seq = self.seq.get();
        self.seq.set(msg.seq + 1);
        msg.publish_us = get_timestamp_us();
        let sent = self
            .publisher
            .loan_uninit()
            .map(|sample| sample.write_payload(msg))
            .map(|sample| sample.send().is_ok());
        if !matches!(sent, Ok(true)) {
            self.errors.set(self.errors.get() + 1);
        }
    }
}

#[derive(Default)]
struct StreamStats {
    /// Venue push time to local receive, first copy only.
    push: Hist,
    /// Matching time to venue push time: spent inside the exchange.
    inner: Hist,
    /// Matching time to local receive, first copy only.
    matched: Hist,
    /// Complete frame handling including publication, nanoseconds, every copy.
    handle: Hist,
    wins: [u64; 2],
    duplicates: u64,
    stale: u64,
    unknown: u64,
    invalid: u64,
}

#[derive(Default)]
struct FeedStats {
    quote: StreamStats,
    trade: StreamStats,
    disconnects: u64,
    resets: u64,
}

/// One statistics window. Two of these alternate between the receive thread,
/// which only swaps pointers, and the logger thread, which formats and clears.
struct Window {
    feeds: Vec<(&'static str, FeedStats)>,
    wall_ns: u128,
    spin: bool,
    published: u64,
    publish_errors: u64,
}

impl Window {
    fn log_and_clear(&mut self) {
        let mut busy = 0;
        let mut report = serde_json::Map::new();
        for (name, stats) in &mut self.feeds {
            let mut one = |s: &mut StreamStats| {
                busy += s.handle.sum();
                let out = serde_json::json!({
                    "inner_us": s.inner.json_and_reset(),
                    "push_us": s.push.json_and_reset(), "match_us": s.matched.json_and_reset(),
                    "handle_ns": s.handle.json_and_reset(), "wins": s.wins, "dup": s.duplicates,
                    "stale": s.stale, "unknown": s.unknown, "invalid": s.invalid,
                });
                (s.wins, s.duplicates, s.stale, s.unknown, s.invalid) = ([0; 2], 0, 0, 0, 0);
                out
            };
            let (quote, trade) = (one(&mut stats.quote), one(&mut stats.trade));
            report.insert(
                (*name).into(),
                serde_json::json!({
                    "quote": quote, "trade": trade,
                    "disconnects": stats.disconnects, "resets": stats.resets,
                }),
            );
            (stats.disconnects, stats.resets) = (0, 0);
        }
        log::info!(
            "tf_mkt_stats {}",
            serde_json::json!({
                "spin": self.spin,
                "handler_busy_pct": 100.0 * busy as f64 / self.wall_ns as f64,
                "published": self.published, "publish_errors": self.publish_errors,
                "log_dropped": logging::DROPPED.load(std::sync::atomic::Ordering::Relaxed),
                "feeds": report,
            })
        );
    }
}

#[derive(Clone, Copy)]
struct Slot {
    asset: u16,
    symbol: [u8; 16],
    /// Venue size unit to base units.
    size: f64,
    quote_id: i64,
    quote_match_us: i64,
    trade_id: i64,
    quotes: u64,
    trades: u64,
}

struct Feed {
    venue: Venue,
    /// One per leg: Bybit's parser merges partial updates into its own cache.
    adapters: [Box<dyn VenueAdapter>; 2],
    index: FastHashMap<String, usize>,
    native: Vec<String>,
    slots: RefCell<Vec<Slot>>,
    stats: RefCell<FeedStats>,
    /// Live connections carrying quotes / trades.
    live: [Cell<u32>; 2],
    factors: Option<Rc<Factors>>,
    out: Rc<Output>,
}

struct Factors {
    books: RefCell<Vec<Book>>,
    peers: Vec<Vec<(usize, f64)>>,
}

struct Quote {
    match_us: i64,
    send_us: i64,
    id: i64,
    reset: bool,
    px: [f64; 4],
}

/// Integer after a JSON key such as `"T":`, wherever the key sits.
fn json_i64(raw: &[u8], key: &[u8]) -> Option<i64> {
    let at = memchr::memmem::find(raw, key)? + key.len();
    let digits = raw[at..].iter().take_while(|b| b.is_ascii_digit());
    let mut n = 0i64;
    let mut any = false;
    for b in digits {
        n = n.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
        any = true;
    }
    any.then_some(n)
}

impl Feed {
    fn on_frame(&self, leg: usize, recv_us: i64, raw: &[u8]) -> Result<()> {
        let started = Instant::now();
        let adapter = &self.adapters[leg];
        let trade = match self.venue {
            Venue::BinanceFutures => {
                if let Some(q) = adapter.parse_bbo_raw_borrowed(raw) {
                    let match_us = json_i64(raw, b"\"T\":").map_or(0, |v| v * 1000);
                    self.on_quote(
                        leg,
                        recv_us,
                        q.symbol,
                        Quote {
                            match_us,
                            send_us: q.timestamp_us,
                            id: q.seq_id,
                            reset: false,
                            px: [q.bid_price, q.bid_amount, q.ask_price, q.ask_amount],
                        },
                    );
                    false
                } else if let Some(t) = adapter.parse_trade_raw_borrowed(raw) {
                    let base = self.trade_base(t.symbol);
                    self.on_trade(
                        leg,
                        recv_us,
                        t.symbol,
                        base,
                        [t.match_time_us, t.timestamp_us, t.trade_id],
                        t.side,
                        t.price,
                        t.amount,
                    );
                    true
                } else {
                    return Ok(());
                }
            }
            Venue::Bybit => {
                if let Some(q) = adapter.parse_bbo_raw_borrowed(raw) {
                    let send_us = json_i64(raw, b"\"ts\":").map_or(0, normalize_ts_to_us);
                    let match_us = json_i64(raw, b"\"cts\":").map_or(0, normalize_ts_to_us);
                    self.on_quote(
                        leg,
                        recv_us,
                        q.symbol,
                        Quote {
                            match_us,
                            send_us,
                            id: q.seq_id,
                            reset: q.reset_seq,
                            px: [q.bid_price, q.bid_amount, q.ask_price, q.ask_amount],
                        },
                    );
                    false
                } else {
                    let send_us = json_i64(raw, b"\"ts\":").map_or(0, normalize_ts_to_us);
                    let mut base = None;
                    let parsed = adapter.parse_trades_raw_borrowed(raw, &mut |t| {
                        let base = *base.get_or_insert_with(|| self.trade_base(t.symbol));
                        self.on_trade(
                            leg,
                            recv_us,
                            t.symbol,
                            base,
                            [t.match_time_us, send_us, t.seq_id],
                            t.side,
                            t.price,
                            t.amount,
                        );
                    });
                    if !parsed {
                        return Ok(());
                    }
                    true
                }
            }
            Venue::BinanceSpot | Venue::Bitget | Venue::Gate => {
                // Acks are JSON text; Bitget answers keepalives with a bare `pong`.
                if raw.first() == Some(&b'{') || raw == b"pong" {
                    return Ok(());
                }
                if let Some((symbol, quote)) = self.binary_quote(adapter.as_ref(), raw)? {
                    self.on_quote(leg, recv_us, symbol, quote);
                    false
                } else {
                    let layout = match self.venue {
                        Venue::Bitget => sbe::Layout::Bitget,
                        Venue::Gate => sbe::Layout::Gate,
                        _ => sbe::Layout::BinanceSpot,
                    };
                    let Some(trades) = sbe::trades(layout, raw) else {
                        return Ok(());
                    };
                    let base = self.trade_base(trades.symbol);
                    let send_us = normalize_ts_to_us(trades.push_time);
                    for t in trades.iter() {
                        let match_us = normalize_ts_to_us(t.match_us);
                        self.on_trade(
                            leg,
                            recv_us,
                            trades.symbol,
                            base,
                            [match_us, send_us, t.id],
                            if t.buy { 'B' } else { 'S' },
                            t.price,
                            t.size,
                        );
                    }
                    true
                }
            }
        };
        self.finish(trade, started);
        Ok(())
    }

    /// Zero prices for a quote the venue marked empty; `on_quote` counts them as invalid.
    fn binary_quote<'a>(
        &self,
        adapter: &dyn VenueAdapter,
        raw: &'a [u8],
    ) -> Result<Option<(&'a str, Quote)>> {
        if self.venue == Venue::BinanceSpot {
            return Ok(sbe::binance_spot_quote(raw).map(|q| {
                // The stream has no matching time; its event time is the push time.
                let quote = Quote {
                    match_us: 0,
                    send_us: q.event_us,
                    id: q.id,
                    reset: false,
                    px: q.px,
                };
                (q.symbol, quote)
            }));
        }
        let Some(q) = adapter.parse_sbe_bbo(raw)? else {
            return Ok(None);
        };
        // Both roots start with the other clock: Bitget match time, Gate push time.
        let root = normalize_ts_to_us(sbe::i64_at(raw, 8).unwrap_or(0));
        let view = normalize_ts_to_us(q.timestamp_us);
        let (match_us, send_us) = if self.venue == Venue::Bitget {
            (root, view)
        } else {
            (view, root)
        };
        let quote = Quote {
            match_us,
            send_us,
            id: q.seq_id,
            reset: false,
            px: [
                sbe::decimal(q.bid_price, q.price_exponent),
                sbe::decimal(q.bid_amount, q.size_exponent),
                sbe::decimal(q.ask_price, q.price_exponent),
                sbe::decimal(q.ask_amount, q.size_exponent),
            ],
        };
        Ok(Some((q.symbol, quote)))
    }

    fn finish(&self, trade: bool, started: Instant) {
        let ns = started.elapsed().as_nanos() as i64;
        let mut stats = self.stats.borrow_mut();
        let s = if trade {
            &mut stats.trade
        } else {
            &mut stats.quote
        };
        s.handle.add(ns);
    }

    /// Highest trade id before the current frame; ids inside one frame may repeat order.
    fn trade_base(&self, symbol: &str) -> i64 {
        self.index
            .get(symbol)
            .map_or(i64::MAX, |&i| self.slots.borrow()[i].trade_id)
    }

    fn accept(s: &mut StreamStats, leg: usize, recv_us: i64, match_us: i64, send_us: i64) {
        s.wins[leg] += 1;
        if recv_us - send_us.max(match_us) > STALE_US {
            s.stale += 1;
            return;
        }
        s.push.add(recv_us - send_us);
        if match_us > 0 {
            s.inner.add(send_us - match_us);
            s.matched.add(recv_us - match_us);
        }
    }

    fn on_quote(&self, leg: usize, recv_us: i64, symbol: &str, q: Quote) {
        let mut stats = self.stats.borrow_mut();
        let s = &mut stats.quote;
        let Some(&i) = self.index.get(symbol) else {
            s.unknown += 1;
            return;
        };
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots[i];
        let [bid, bid_size, ask, ask_size] = q.px;
        if !(bid > 0.0 && ask > bid && bid_size > 0.0 && ask_size > 0.0) {
            s.invalid += 1;
            return;
        }
        // Bybit labels every level-1 push a snapshot. Only a restarted sequence with a
        // newer matching time is a reset; an older id is the slower leg.
        let restarted = q.reset && q.id < slot.quote_id && q.match_us > slot.quote_match_us;
        if q.id <= slot.quote_id && !restarted {
            s.duplicates += 1;
            return;
        }
        slot.quote_id = q.id;
        slot.quote_match_us = q.match_us;
        slot.quotes += 1;
        Self::accept(s, leg, recv_us, q.match_us, q.send_us);
        let mut msg = TfMsg {
            version: VERSION,
            flags: 0,
            asset: slot.asset,
            kind: KIND_QUOTE,
            venue: self.venue as u8,
            side: 0,
            factor_mask: 0,
            seq: 0,
            symbol: slot.symbol,
            match_us: q.match_us,
            send_us: q.send_us,
            recv_us,
            publish_us: 0,
            update_id: q.id,
            bid,
            bid_size: bid_size * slot.size,
            ask,
            ask_size: ask_size * slot.size,
            factors: [0.0; FACTORS],
        };
        if let Some(f) = &self.factors {
            f.fill(&mut msg);
        }
        self.out.send(msg);
    }

    #[allow(clippy::too_many_arguments)]
    fn on_trade(
        &self,
        leg: usize,
        recv_us: i64,
        symbol: &str,
        base: i64,
        [match_us, send_us, id]: [i64; 3],
        side: char,
        price: f64,
        amount: f64,
    ) {
        let mut stats = self.stats.borrow_mut();
        let s = &mut stats.trade;
        let Some(&i) = self.index.get(symbol) else {
            s.unknown += 1;
            return;
        };
        if id <= base {
            s.duplicates += 1;
            return;
        }
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots[i];
        slot.trade_id = slot.trade_id.max(id);
        slot.trades += 1;
        Self::accept(s, leg, recv_us, match_us, send_us);
        let side = if side == 'B' { 1 } else { -1 };
        let size = amount * slot.size;
        if let Some(f) = &self.factors {
            f.books.borrow_mut()[usize::from(slot.asset)]
                .on_trade(match_us / 1000, f64::from(side) * size);
        }
        self.out.send(TfMsg {
            version: VERSION,
            flags: 0,
            asset: slot.asset,
            kind: KIND_TRADE,
            venue: self.venue as u8,
            side,
            factor_mask: 0,
            seq: 0,
            symbol: slot.symbol,
            match_us,
            send_us,
            recv_us,
            publish_us: 0,
            update_id: id,
            bid: price,
            bid_size: size,
            ask: 0.0,
            ask_size: 0.0,
            factors: [0.0; FACTORS],
        });
    }

    /// `carries` marks which of quotes / trades a connection delivers; `planned` closes
    /// are not counted as disconnects.
    fn on_connection(&self, carries: [bool; 2], event: ConnectionEvent, planned: bool) {
        for (live, _) in self.live.iter().zip(carries).filter(|(_, c)| *c) {
            match event {
                ConnectionEvent::Connected(_) => live.set(live.get() + 1),
                ConnectionEvent::Disconnected => {
                    live.set(live.get() - 1);
                    if live.get() == 0 {
                        // No leg covered the gap: windows must not span it.
                        self.stats.borrow_mut().resets += 1;
                        if let Some(f) = &self.factors {
                            f.books.borrow_mut().fill(Book::default());
                        }
                    }
                }
            }
        }
        if matches!(event, ConnectionEvent::Disconnected) && !planned {
            self.stats.borrow_mut().disconnects += 1;
        }
    }

    fn log_coverage(&self) {
        let slots = self.slots.borrow();
        let silent = |count: fn(&Slot) -> u64| -> Vec<&str> {
            slots
                .iter()
                .zip(&self.native)
                .filter(|(s, _)| count(s) == 0)
                .map(|(_, n)| n.as_str())
                .collect()
        };
        let (quotes, trades) = (silent(|s| s.quotes), silent(|s| s.trades));
        log::info!(
            "tf_mkt[{}] coverage symbols={} no_quote={} {:?} no_trade={}",
            self.venue.name(),
            slots.len(),
            quotes.len(),
            quotes,
            trades.len()
        );
    }
}

impl Factors {
    fn fill(&self, msg: &mut TfMsg) {
        let asset = usize::from(msg.asset);
        let t = msg.match_us / 1000;
        let mut books = self.books.borrow_mut();
        match books[asset].on_quote(t, msg.bid, msg.bid_size, msg.ask, msg.ask_size) {
            Update::Late => {
                msg.flags |= FLAG_LATE;
                return;
            }
            Update::SameMs => msg.flags |= FLAG_SAME_MS,
            Update::New => {}
        }
        if books[asset].is_warm() {
            msg.flags |= FLAG_WARM;
        }
        if let Some(local) = books[asset].local() {
            msg.factors[..LOCAL].copy_from_slice(&local);
            msg.factor_mask = (1 << LOCAL) - 1;
        }
        let (values, valid) = peer(&books, &self.peers[asset], t);
        if valid > 0 {
            msg.factors[LOCAL..LOCAL + 2].copy_from_slice(&values);
            msg.factor_mask |= 0b11 << LOCAL;
        }
    }
}

fn build_feed(
    venue: Venue,
    table: &SymbolTable,
    factors: Option<Rc<Factors>>,
    out: Rc<Output>,
) -> Feed {
    let adapter = || -> Box<dyn VenueAdapter> {
        match venue {
            Venue::BinanceFutures => Box::new(BinanceAdapter::new(TradingVenue::BinanceFutures)),
            Venue::BinanceSpot => Box::new(BinanceAdapter::new(TradingVenue::BinanceMargin)),
            Venue::Bitget => Box::new(BitgetAdapter::new(TradingVenue::BitgetFutures)),
            Venue::Gate => Box::new(GateSbeAdapter::new()),
            Venue::Bybit => Box::new(BybitAdapter::new(TradingVenue::BybitFutures)),
        }
    };
    let mut index = fast_hash_map();
    let (mut native, mut slots) = (Vec::new(), Vec::new());
    for (i, asset) in table.assets.iter().enumerate() {
        let (names, size): (Vec<&String>, f64) = match venue {
            Venue::BinanceFutures => (vec![&asset.bn], 1.0),
            Venue::BinanceSpot => (asset.spot.iter().collect(), 1.0),
            Venue::Bitget => (asset.bitget.iter().collect(), 1.0),
            Venue::Gate => (asset.gate.iter().collect(), asset.gate_size.unwrap_or(1.0)),
            Venue::Bybit => (asset.bybit.iter().collect(), 1.0),
        };
        for name in names {
            index.insert(name.clone(), slots.len());
            index.insert(name.replace('_', ""), slots.len());
            native.push(name.clone());
            slots.push(Slot {
                asset: i as u16,
                symbol: symbol_bytes(name),
                size,
                quote_id: i64::MIN,
                quote_match_us: 0,
                trade_id: i64::MIN,
                quotes: 0,
                trades: 0,
            });
        }
    }
    let adapters = [adapter(), adapter()];
    adapters.iter().for_each(|a| a.seed_symbols(&native));
    Feed {
        venue,
        adapters,
        index,
        native,
        slots: RefCell::new(slots),
        stats: RefCell::default(),
        live: Default::default(),
        factors,
        out,
    }
}

/// Subscribe messages per connection, and whether it carries quotes / trades.
fn connections(feed: &Feed) -> Vec<(Vec<serde_json::Value>, [bool; 2])> {
    let quotes = feed.adapters[0].build_subscribe(&feed.native);
    let trades = feed.adapters[0].build_trade_subscribe(&feed.native);
    match feed.venue {
        // A trade burst must not delay quotes inside the same TCP stream.
        Venue::BinanceFutures | Venue::Gate | Venue::Bybit => {
            vec![(quotes, [true, false]), (trades, [false, true])]
        }
        Venue::BinanceSpot => {
            let mut all = quotes;
            let first = all.len();
            all.extend(trades);
            for (i, msg) in all.iter_mut().enumerate().skip(first) {
                msg["id"] = (i as u64 + 1).into();
            }
            vec![(all, [true, true])]
        }
        // Venue advice: at most 50 channels per connection.
        Venue::Bitget => {
            let mut all = quotes;
            all.extend(trades);
            feed.adapters[0]
                .split_connections(all)
                .into_iter()
                .map(|msgs| (msgs, [true, true]))
                .collect()
        }
    }
}

fn open_output(name: &str) -> Result<Output> {
    let node = NodeBuilder::new()
        .name(&NodeName::new(&name.replace('/', "_"))?)
        .create::<ipc::Service>()?;
    let service = node
        .service_builder(&ServiceName::new(name)?)
        .publish_subscribe::<TfMsg>()
        .max_publishers(1)
        .max_subscribers(16)
        .max_nodes(32)
        .history_size(0)
        .subscriber_max_buffer_size(8192)
        .enable_safe_overflow(true)
        .open_or_create()
        .with_context(|| format!("open or create {name}"))?;
    let publisher = service.publisher_builder().create()?;
    log::info!("tf_mkt publisher {name} message={}B", size_of::<TfMsg>());
    Ok(Output {
        publisher,
        seq: Cell::new(0),
        errors: Cell::new(0),
    })
}

fn build_feeds(role: Role, table: &SymbolTable, out: &Rc<Output>) -> Result<Vec<Rc<Feed>>> {
    let feeds = match role {
        Role::Bn => {
            let factors = Rc::new(Factors {
                books: RefCell::new(vec![Book::default(); table.assets.len()]),
                peers: table.peers()?,
            });
            vec![
                build_feed(Venue::BinanceFutures, table, Some(factors), out.clone()),
                build_feed(Venue::BinanceSpot, table, None, out.clone()),
            ]
        }
        Role::Cross => [Venue::Bitget, Venue::Gate, Venue::Bybit]
            .map(|v| build_feed(v, table, None, out.clone()))
            .into(),
    };
    Ok(feeds.into_iter().map(Rc::new).collect())
}

/// Drives the receive path without a network; used by tests and benchmarks.
#[doc(hidden)]
pub struct Replay(Vec<Rc<Feed>>, Rc<Output>);

impl Replay {
    pub fn new(role: Role, table: &SymbolTable, service: &str) -> Result<Self> {
        let out = Rc::new(open_output(service)?);
        Ok(Self(build_feeds(role, table, &out)?, out))
    }

    pub fn frame(&self, venue: Venue, leg: usize, recv_us: i64, raw: &[u8]) -> Result<()> {
        let feed = self.0.iter().find(|f| f.venue == venue).context("venue")?;
        feed.on_frame(leg, recv_us, raw)
    }

    /// Messages published so far and failed publications.
    pub fn counts(&self) -> (u64, u64) {
        (self.1.seq.get(), self.1.errors.get())
    }
}

/// One running WebSocket session loop.
struct Link {
    stop: watch::Sender<bool>,
    retiring: Rc<Cell<bool>>,
    up: Rc<Cell<bool>>,
    server: Rc<Cell<Option<IpAddr>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Link {
    fn retire(&self) {
        self.retiring.set(true);
        let _ = self.stop.send(true);
    }
}

/// One fixed set of subscriptions on one leg; its link can be replaced while running.
struct Line {
    feed: Rc<Feed>,
    leg: usize,
    label: String,
    local_ip: String,
    subscribe_msgs: Vec<serde_json::Value>,
    carries: [bool; 2],
    origin: Instant,
    reconnect_after: Duration,
    link: RefCell<Option<Link>>,
}

impl Line {
    fn connect(&self, server: Option<IpAddr>) -> Link {
        let (feed, leg, carries) = (self.feed.clone(), self.leg, self.carries);
        let handler: FrameHandler = {
            let feed = feed.clone();
            Rc::new(move |recv_us, raw| feed.on_frame(leg, recv_us, raw))
        };
        let up = Rc::new(Cell::new(false));
        let retiring = Rc::new(Cell::new(false));
        let connected_to = Rc::new(Cell::new(server));
        let observer: ConnectionObserver = {
            let (feed, up, retiring) = (feed.clone(), up.clone(), retiring.clone());
            let connected_to = connected_to.clone();
            Rc::new(move |event| {
                up.set(matches!(event, ConnectionEvent::Connected(_)));
                if let ConnectionEvent::Connected(Some(ip)) = event {
                    connected_to.set(Some(ip));
                }
                feed.on_connection(carries, event, retiring.get());
            })
        };
        // Stay on the original schedule, so replaced links keep the legs staggered.
        let elapsed = self.origin.elapsed();
        let mut first = self.reconnect_after;
        while first <= elapsed {
            first += RECONNECT_PERIOD;
        }
        let params = WsLoopParams {
            label: self.label.clone(),
            url: feed.adapters[0].ws_url(),
            local_ip: self.local_ip.clone(),
            remote_ip: server.map(|ip| ip.to_string()),
            headers: feed.adapters[0].ws_headers(),
            subscribe_msgs: self.subscribe_msgs.clone(),
            keepalive: feed.adapters[0].keepalive(),
            parse_okex_notices: false,
            business_idle_timeout: (carries == [true, false]).then_some(QUOTE_IDLE),
            rolling_restart: Some(RollingRestartSpec {
                interval: RECONNECT_PERIOD,
                first_after: first - elapsed,
            }),
        };
        let (stop, rx) = watch::channel(false);
        let task = tokio::task::spawn_local(run_public_ws_observed(
            params,
            handler,
            rx,
            SubscriptionAckPolicy::None,
            Some(observer),
        ));
        Link {
            stop,
            retiring,
            up,
            server: connected_to,
            task,
        }
    }

    fn server(&self) -> Option<IpAddr> {
        self.link.borrow().as_ref().and_then(|l| l.server.get())
    }

    fn up(&self) -> bool {
        self.link.borrow().as_ref().is_some_and(|l| l.up.get())
    }

    /// Opens the new link first and drops the old one only once the new one delivers.
    async fn move_to(&self, server: IpAddr) -> bool {
        let fresh = self.connect(Some(server));
        let deadline = Instant::now() + MOVE_TIMEOUT;
        while !fresh.up.get() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if fresh.up.get() {
            // Subscriptions take effect while both links are open.
            tokio::time::sleep(MOVE_OVERLAP).await;
        }
        let ok = fresh.up.get();
        if !ok {
            fresh.retire();
        } else if let Some(old) = self.link.replace(Some(fresh)) {
            old.retire();
        }
        ok
    }
}

/// Moves the lines of one venue to its nearest servers, one line at a time.
async fn follow_servers(lines: Vec<Rc<Line>>, mut ranking: watch::Receiver<servers::Ranking>) {
    let per_leg = lines.len() / 2;
    let mut choosers: Vec<(servers::Chooser, Option<Instant>)> =
        lines.iter().map(|_| Default::default()).collect();
    while ranking.changed().await.is_ok() {
        for (i, line) in lines.iter().enumerate() {
            let twin = lines[(i + per_leg) % lines.len()].server();
            let (chooser, moved) = &mut choosers[i];
            let settled = moved.is_none_or(|at| at.elapsed() >= MOVE_REST);
            let from = line.server();
            let target = chooser.next(&ranking.borrow(), from, twin, line.up(), settled);
            if let Some(to) = target {
                let ok = line.move_to(to).await;
                *moved = Some(Instant::now());
                log::info!("{} server {from:?} -> {to} moved={ok}", line.label);
            }
        }
    }
}

async fn run(role: Role, args: Args, table: SymbolTable) -> Result<()> {
    let root = if args.test { "tf_mkt_test" } else { "tf_mkt" };
    let service = format!("{root}/{}", if role == Role::Bn { "bn" } else { "cross" });
    let out = Rc::new(open_output(&service)?);
    if role == Role::Bn && std::env::var_os("BINANCE_SBE_API_KEY").is_none() {
        bail!("BINANCE_SBE_API_KEY is required for the Binance spot feed");
    }
    let feeds = build_feeds(role, &table, &out)?;

    let origin = Instant::now();
    let mut lines: Vec<Rc<Line>> = Vec::new();
    for feed in &feeds {
        let first = lines.len();
        for (leg, ip) in [&args.primary_ip, &args.secondary_ip]
            .into_iter()
            .enumerate()
        {
            for (n, (subscribe_msgs, carries)) in connections(feed).into_iter().enumerate() {
                let line = Rc::new(Line {
                    feed: feed.clone(),
                    leg,
                    label: format!("tf_mkt:{}:{leg}:{n}", feed.venue.name()),
                    local_ip: ip.clone(),
                    subscribe_msgs,
                    carries,
                    origin,
                    reconnect_after: RECONNECT_PERIOD / 2 * (leg as u32 + 1)
                        + Duration::from_secs(20) * lines.len() as u32,
                    link: RefCell::new(None),
                });
                line.link.replace(Some(line.connect(None)));
                lines.push(line);
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }
        if feed.venue.picks_server() {
            let ranking = servers::start(
                feed.venue.name().into(),
                &feed.adapters[0].ws_url(),
                args.primary_ip.parse()?,
            )?;
            tokio::task::spawn_local(follow_servers(lines[first..].to_vec(), ranking));
        }
        log::info!(
            "tf_mkt[{}] subscribed symbols={}",
            feed.venue.name(),
            feed.native.len()
        );
    }

    // A task that is always ready keeps the runtime from ever parking in epoll_wait.
    let spinning = Rc::new(Cell::new(args.poll == Poll::Spin));
    let resume = Rc::new(tokio::sync::Notify::new());
    if args.poll != Poll::Block {
        let (spinning, resume) = (spinning.clone(), resume.clone());
        tokio::task::spawn_local(async move {
            loop {
                while spinning.get() {
                    tokio::task::yield_now().await;
                }
                resume.notified().await;
            }
        });
    }

    let started = Instant::now();
    let mut covered = false;
    let mut window = Instant::now();
    let (give_back, returned) = std::sync::mpsc::sync_channel(1);
    let _ = give_back.try_send(Box::new(Window {
        feeds: feeds
            .iter()
            .map(|f| (f.venue.name(), FeedStats::default()))
            .collect(),
        wall_ns: 0,
        spin: false,
        published: 0,
        publish_errors: 0,
    }));
    let mut ticker = tokio::time::interval(REPORT_EVERY);
    ticker.tick().await;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = term.recv() => break,
            _ = ticker.tick() => {
                // The logger still owns the spare after a stall: keep accumulating.
                if let Ok(mut spare) = returned.try_recv() {
                    for (feed, (_, stats)) in feeds.iter().zip(&mut spare.feeds) {
                        std::mem::swap(&mut *feed.stats.borrow_mut(), stats);
                    }
                    spare.wall_ns = window.elapsed().as_nanos();
                    window = Instant::now();
                    spare.spin = spinning.get();
                    if args.poll == Poll::Ab {
                        spinning.set(!spinning.get());
                        resume.notify_one();
                    }
                    (spare.published, spare.publish_errors) = (out.seq.get(), out.errors.get());
                    let give_back = give_back.clone();
                    logging::defer(Box::new(move || {
                        spare.log_and_clear();
                        let _ = give_back.try_send(spare);
                    }));
                }
                if !covered && started.elapsed() >= COVERAGE_AFTER {
                    covered = true;
                    feeds.iter().for_each(|f| f.log_coverage());
                }
            }
        }
    }
    let links: Vec<Link> = lines.iter().filter_map(|l| l.link.take()).collect();
    links.iter().for_each(Link::retire);
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        for link in links {
            let _ = link.task.await;
        }
    })
    .await;
    log::info!("tf_mkt stopped, published={}", out.seq.get());
    Ok(())
}
