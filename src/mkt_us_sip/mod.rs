//! `mkt_us_sip`: consolidated US-equity quotes and trades from Alpaca, published as
//! `UsStockSipMsg` over IPC (service `mkt_us_sip`) and ZMQ. No latency requirement:
//! the process is not pinned and sleeps when nothing arrives.

pub mod alpaca;
pub mod kafka_feed;
pub mod msg;
pub mod side;
pub mod slice;

use anyhow::{bail, Context, Result};
use clap::Parser;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::watch;

use crate::spread_pbs::adapter::{SubscriptionAckPolicy, VenueAdapter};
use crate::spread_pbs::ws::{run_public_ws_observed, ConnectionEvent, WsLoopParams};
use crate::tf_mkt::{logging, stats::Hist};
use alpaca::{AlpacaAdapter, Event, Subscription};
use msg::{symbol_bytes, UsStockSipMsg, KIND_QUOTE, KIND_TRADE};

const REPORT_EVERY: Duration = Duration::from_secs(30);
/// How often the ticker list is checked for changes.
const RELOAD_EVERY: Duration = Duration::from_secs(5);
/// Per ZMQ subscriber, several seconds of a busy US open.
const ZMQ_QUEUE: i32 = 200_000;

#[derive(Parser)]
struct Args {
    /// Asset -> US ticker, written by scripts/mkt_us_sip/gen_symbols.py.
    #[arg(long)]
    symbols: PathBuf,
    /// Redis set of US tickers that decides instead of the file; changes apply within seconds.
    #[arg(long)]
    redis_key: Option<String>,
    #[arg(long, default_value = "redis://127.0.0.1:6379/0")]
    redis_url: String,
    /// Local address of the connection to Alpaca.
    #[arg(long, default_value = "0.0.0.0")]
    source_ip: Ipv4Addr,
    /// Local address of the ZMQ PUB socket; IPC only when absent.
    #[arg(long)]
    zmq_bind_ip: Option<Ipv4Addr>,
    #[arg(long, default_value_t = 6321)]
    zmq_port: u16,
    /// IPC service `mkt_us_sip_test` instead of `mkt_us_sip`.
    #[arg(long)]
    test: bool,
}

#[derive(Default)]
struct Stats {
    quotes: u64,
    trades: u64,
    /// Trades inferred as buys / sells; the rest were not judged.
    sides: [u64; 2],
    invalid: u64,
    revised: u64,
    /// Failed IPC or ZMQ sends.
    errors: u64,
    disconnects: u64,
    /// Feed time to local receive, microseconds.
    delay: Hist,
    /// Complete frame handling, nanoseconds.
    handle: Hist,
}

#[derive(Default)]
struct Ticker {
    seen: bool,
    side: side::Tracker,
}

struct State {
    seq: u64,
    stats: Stats,
    tickers: HashMap<[u8; 16], Ticker>,
}

/// Receive path from the raw frame to both publications.
pub struct Relay {
    publisher: Publisher<ipc::Service, UsStockSipMsg, ()>,
    zmq: Option<zmq::Socket>,
    subscription: Rc<Subscription>,
    state: RefCell<State>,
}

impl Relay {
    pub fn new(service: &str, zmq_endpoint: Option<&str>, tickers: &[String]) -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let publisher = node
            .service_builder(&ServiceName::new(service)?)
            .publish_subscribe::<UsStockSipMsg>()
            .max_publishers(1)
            .max_subscribers(16)
            .max_nodes(32)
            .history_size(0)
            .subscriber_max_buffer_size(16_384)
            .enable_safe_overflow(true)
            .open_or_create()
            .with_context(|| format!("open or create {service}"))?
            .publisher_builder()
            .create()?;
        let zmq = zmq_endpoint
            .map(|endpoint| -> Result<_> {
                let socket = zmq::Context::new().socket(zmq::PUB)?;
                // A slow subscriber loses its own messages beyond this.
                socket.set_sndhwm(ZMQ_QUEUE)?;
                socket.set_linger(0)?;
                socket
                    .bind(endpoint)
                    .with_context(|| format!("bind ZMQ PUB on {endpoint}"))?;
                Ok(socket)
            })
            .transpose()?;
        log::info!("mkt_us_sip publishing IPC {service} ZMQ {zmq_endpoint:?}");
        Ok(Self {
            publisher,
            zmq,
            subscription: Rc::new(Subscription::new(tickers)),
            state: RefCell::new(State {
                seq: 0,
                stats: Stats::default(),
                tickers: tickers
                    .iter()
                    .map(|t| Ok((ticker_key(t)?, Ticker::default())))
                    .collect::<Result<_>>()?,
            }),
        })
    }

    /// Kept tickers go on undisturbed; the next keepalives tell the server.
    pub fn set_tickers(&self, tickers: &[String]) -> Result<()> {
        let keys: HashSet<_> = tickers
            .iter()
            .map(|t| ticker_key(t))
            .collect::<Result<_>>()?;
        let table = &mut self.state.borrow_mut().tickers;
        table.retain(|t, _| keys.contains(t));
        for key in keys {
            table.entry(key).or_default();
        }
        self.subscription.set_wanted(tickers);
        Ok(())
    }

    /// An error ends the session; the connection loop then reconnects with back-off.
    pub fn on_frame(&self, recv_us: i64, raw: &[u8]) -> Result<()> {
        let started = Instant::now();
        let mut control = false;
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let complete = alpaca::scan(raw, &mut |event| match event {
            Event::Data(mut m) => {
                // Removed from the list, not yet unsubscribed.
                let Some(ticker) = state.tickers.get_mut(&m.symbol) else {
                    return;
                };
                m.recv_us = recv_us;
                m.seq = state.seq;
                state.seq += 1;
                let s = &mut state.stats;
                ticker.seen = true;
                ticker.side.apply(&mut m);
                s.sides[0] += u64::from(m.inferred_side == side::BUY);
                s.sides[1] += u64::from(m.inferred_side == side::SELL);
                *(if m.kind == KIND_TRADE {
                    &mut s.trades
                } else {
                    &mut s.quotes
                }) += 1;
                s.delay.add(recv_us - m.sip_ns / 1000);
                s.errors += u64::from(!self.publish(&m));
            }
            Event::Invalid(m) => {
                state.stats.invalid += 1;
                if m.kind == KIND_QUOTE {
                    if let Some(ticker) = state.tickers.get_mut(&m.symbol) {
                        ticker.side.quote_gone();
                    }
                }
            }
            Event::Revision => state.stats.revised += 1,
            Event::Control => control = true,
        });
        if control {
            return self.subscription.on_frame(raw);
        }
        if complete.is_none() {
            state.stats.invalid += 1;
        }
        state.stats.handle.add(started.elapsed().as_nanos() as i64);
        Ok(())
    }

    /// What happened in between is unknown: quotes and prices must not span the gap.
    pub fn on_disconnect(&self) {
        let mut state = self.state.borrow_mut();
        state.stats.disconnects += 1;
        for ticker in state.tickers.values_mut() {
            ticker.side = Default::default();
        }
    }

    fn publish(&self, m: &UsStockSipMsg) -> bool {
        let ipc = self
            .publisher
            .loan_uninit()
            .is_ok_and(|sample| sample.write_payload(*m).send().is_ok());
        let zmq = self.zmq.as_ref().is_none_or(|socket| {
            let mut topic = [0; 23];
            let frames = [m.topic(&mut topic), m.as_bytes().as_slice()];
            socket.send_multipart(frames, zmq::DONTWAIT).is_ok()
        });
        ipc && zmq
    }

    fn report(&self) {
        let mut state = self.state.borrow_mut();
        let mut s = std::mem::take(&mut state.stats);
        let silent = state.tickers.values().filter(|t| !t.seen).count();
        log::info!(
            "mkt_us_sip_stats {}",
            serde_json::json!({
                "quotes": s.quotes, "trades": s.trades,
                "inferred_buys": s.sides[0], "inferred_sells": s.sides[1], "invalid": s.invalid,
                "revised": s.revised, "send_errors": s.errors, "disconnects": s.disconnects,
                "delay_us": s.delay.json_and_reset(), "handle_ns": s.handle.json_and_reset(),
                "published": state.seq, "silent_tickers": silent,
            })
        );
    }
}

fn ticker_key(ticker: &str) -> Result<[u8; 16]> {
    // Alpaca refuses a whole request for one malformed ticker.
    let valid = |b: u8| b.is_ascii_uppercase() || b == b'.';
    if ticker.is_empty() || !ticker.bytes().all(valid) {
        bail!("bad ticker {ticker:?}");
    }
    symbol_bytes(ticker.as_bytes()).with_context(|| format!("bad ticker {ticker}"))
}

/// The ticker file, read again whenever it is replaced.
struct TickerFile {
    path: PathBuf,
    modified: Option<SystemTime>,
    tickers: Vec<String>,
    redis_down: bool,
}

impl TickerFile {
    fn open(path: PathBuf) -> Result<Self> {
        let modified = std::fs::metadata(&path).and_then(|m| m.modified()).ok();
        let tickers = load_tickers(&path)?;
        Ok(Self {
            path,
            modified,
            tickers,
            redis_down: false,
        })
    }

    /// True when the list changed. A missing or broken file keeps the list in force.
    fn refresh(&mut self) -> bool {
        let modified = std::fs::metadata(&self.path)
            .and_then(|m| m.modified())
            .ok();
        if modified.is_none() || modified == self.modified {
            return false;
        }
        self.modified = modified;
        match load_tickers(&self.path) {
            Ok(new) => self.replace(new),
            Err(e) => {
                log::error!("ticker list unchanged: {e:#}");
                false
            }
        }
    }

    /// Follows the Redis set instead and keeps the file as a copy for a start without
    /// Redis. No answer or an empty set keeps the list in force.
    async fn refresh_from(&mut self, redis: &RedisSet) -> bool {
        let new = match redis.read().await {
            Ok(new) => new,
            Err(e) => {
                if !std::mem::replace(&mut self.redis_down, true) {
                    log::error!("ticker list unchanged: {e:#}");
                }
                return false;
            }
        };
        if std::mem::take(&mut self.redis_down) {
            log::info!("Redis set {} is readable again", redis.key);
        }
        if !self.replace(new) {
            return false;
        }
        if let Err(e) = self.save() {
            log::error!("ticker file not updated: {e:#}");
        }
        true
    }

    fn save(&self) -> Result<()> {
        let map: BTreeMap<_, _> = self.tickers.iter().map(|t| (t, t)).collect();
        let part = self.path.with_extension("tmp");
        std::fs::write(&part, serde_json::to_vec_pretty(&map)?)?;
        Ok(std::fs::rename(part, &self.path)?)
    }

    fn replace(&mut self, new: Vec<String>) -> bool {
        let missing = |a: &[String], b: &[String]| -> Vec<String> {
            a.iter().filter(|t| !b.contains(t)).cloned().collect()
        };
        let (added, removed) = (missing(&new, &self.tickers), missing(&self.tickers, &new));
        if added.is_empty() && removed.is_empty() {
            return false;
        }
        log::info!(
            "ticker list now {}: added {added:?} removed {removed:?}",
            new.len()
        );
        self.tickers = new;
        true
    }
}

struct RedisSet {
    client: redis::Client,
    key: String,
}

impl RedisSet {
    async fn read(&self) -> Result<Vec<String>> {
        let get = async {
            let mut c = self.client.get_multiplexed_async_connection().await?;
            redis::cmd("SMEMBERS")
                .arg(&self.key)
                .query_async(&mut c)
                .await
        };
        let mut tickers: Vec<String> = tokio::time::timeout(Duration::from_secs(2), get)
            .await
            .context("Redis timeout")?
            .with_context(|| format!("read Redis set {}", self.key))?;
        if tickers.is_empty() {
            bail!("Redis set {} is empty or missing", self.key);
        }
        for t in &tickers {
            ticker_key(t)?;
        }
        tickers.sort();
        Ok(tickers)
    }
}

fn load_tickers(path: &Path) -> Result<Vec<String>> {
    let raw = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let map: BTreeMap<String, String> =
        serde_json::from_slice(&raw).with_context(|| format!("parse {}", path.display()))?;
    let tickers: Vec<String> = map.into_values().collect();
    if tickers.is_empty() || tickers.iter().collect::<HashSet<_>>().len() != tickers.len() {
        bail!("{} is empty or maps a ticker twice", path.display());
    }
    for t in &tickers {
        ticker_key(t)?;
    }
    Ok(tickers)
}

pub fn main() -> Result<()> {
    let args = Args::parse();
    logging::start()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = tokio::task::LocalSet::new().block_on(&runtime, run(args));
    logging::drain();
    result
}

async fn run(args: Args) -> Result<()> {
    AlpacaAdapter::require_key()?;
    let mut file = TickerFile::open(args.symbols)?;
    let redis = args
        .redis_key
        .map(|key| {
            let client = redis::Client::open(args.redis_url.as_str()).context("--redis-url")?;
            anyhow::Ok(RedisSet { client, key })
        })
        .transpose()?;
    if let Some(redis) = &redis {
        file.refresh_from(redis).await;
    }
    let service = if args.test {
        "mkt_us_sip_test"
    } else {
        "mkt_us_sip"
    };
    let endpoint = args
        .zmq_bind_ip
        .map(|ip| format!("tcp://{ip}:{}", args.zmq_port));
    let relay = Rc::new(Relay::new(service, endpoint.as_deref(), &file.tickers)?);
    let adapter = AlpacaAdapter::from_env(relay.subscription.clone());
    let params = WsLoopParams {
        label: "mkt_us_sip".into(),
        url: adapter.ws_url(),
        local_ip: args.source_ip.to_string(),
        remote_ip: None,
        headers: adapter.ws_headers(),
        subscribe_msgs: adapter.build_subscribe(&file.tickers),
        keepalive: adapter.keepalive(),
        parse_okex_notices: false,
        business_idle_timeout: Some(alpaca::IDLE),
        // The only connection: a planned restart would lose data.
        rolling_restart: None,
    };
    let (handler, observer) = (relay.clone(), relay.clone());
    let (stop, stopped) = watch::channel(false);
    let session = tokio::task::spawn_local(run_public_ws_observed(
        params,
        Rc::new(move |recv_us, raw| handler.on_frame(recv_us, raw)),
        stopped,
        SubscriptionAckPolicy::None,
        Some(Rc::new(move |event| {
            if matches!(event, ConnectionEvent::Disconnected) {
                observer.on_disconnect();
            }
        })),
    ));
    let mut ticker = tokio::time::interval(REPORT_EVERY);
    ticker.tick().await;
    let mut reload = tokio::time::interval(RELOAD_EVERY);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = term.recv() => break,
            _ = ticker.tick() => relay.report(),
            _ = reload.tick() => {
                let changed = match &redis {
                    Some(redis) => file.refresh_from(redis).await,
                    None => file.refresh(),
                };
                if changed {
                    relay.set_tickers(&file.tickers)?;
                }
            }
        }
    }
    let _ = stop.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), session).await;
    relay.report();
    log::info!("mkt_us_sip stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticker_file_is_followed() {
        let path = std::env::temp_dir().join(format!("us_symbols_{}.json", std::process::id()));
        let mut time = SystemTime::UNIX_EPOCH;
        let mut write = |text: &str| {
            std::fs::write(&path, text).unwrap();
            time += Duration::from_secs(1);
            let f = std::fs::File::options().write(true).open(&path).unwrap();
            f.set_modified(time).unwrap();
        };
        write(r#"{"A":"A","BRKB":"BRK.B"}"#);
        let mut file = TickerFile::open(path.clone()).unwrap();
        assert!(!file.refresh());
        write(r#"{"A":"A","C":"C"}"#);
        assert!(file.refresh());
        assert_eq!(file.tickers, ["A", "C"]);
        for bad in [
            "{",
            "{}",
            r#"{"A":"A","B":"A"}"#,
            r#"{"A":"ABCDEFGHIJKLMNOPQ"}"#,
            r#"{"A":"a"}"#,
        ] {
            write(bad);
            assert!(!file.refresh(), "{bad}");
        }
        file.save().unwrap();
        assert_eq!(load_tickers(&path).unwrap(), ["A", "C"]);
        std::fs::remove_file(&path).unwrap();
        assert!(!file.refresh());
        assert_eq!(file.tickers, ["A", "C"]);
    }
}
