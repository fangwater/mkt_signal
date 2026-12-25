//! `mkt_us_sip`: consolidated US-equity quotes and trades from Alpaca, published as
//! `UsStockSipMsg` over IPC (service `mkt_us_sip`) and ZMQ. No latency requirement:
//! the process is not pinned and sleeps when nothing arrives.

pub mod alpaca;
pub mod msg;

use anyhow::{bail, Context, Result};
use clap::Parser;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

use crate::spread_pbs::adapter::{SubscriptionAckPolicy, VenueAdapter};
use crate::spread_pbs::ws::{run_public_ws_observed, ConnectionEvent, WsLoopParams};
use crate::tf_mkt::{logging, stats::Hist};
use alpaca::{AlpacaAdapter, Control, Event};
use msg::{symbol_bytes, UsStockSipMsg, KIND_TRADE};

const REPORT_EVERY: Duration = Duration::from_secs(30);
/// Per ZMQ subscriber, several seconds of a busy US open.
const ZMQ_QUEUE: i32 = 200_000;

#[derive(Parser)]
struct Args {
    /// Asset -> US ticker, written by scripts/mkt_us_sip/gen_symbols.py.
    #[arg(long)]
    symbols: PathBuf,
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

struct State {
    seq: u64,
    stats: Stats,
    /// Subscribed tickers without any message so far.
    silent: HashSet<[u8; 16]>,
}

/// Receive path from the raw frame to both publications.
pub struct Relay {
    publisher: Publisher<ipc::Service, UsStockSipMsg, ()>,
    zmq: Option<zmq::Socket>,
    control: Control,
    subscribed: usize,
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
        let silent = tickers
            .iter()
            .map(|t| symbol_bytes(t.as_bytes()).with_context(|| format!("bad ticker {t}")))
            .collect::<Result<_>>()?;
        Ok(Self {
            publisher,
            zmq,
            control: Control::default(),
            subscribed: tickers.len(),
            state: RefCell::new(State {
                seq: 0,
                stats: Stats::default(),
                silent,
            }),
        })
    }

    /// An error ends the session; the connection loop then reconnects with back-off.
    pub fn on_frame(&self, recv_us: i64, raw: &[u8]) -> Result<()> {
        let started = Instant::now();
        let mut control = false;
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let complete = alpaca::scan(raw, &mut |event| match event {
            Event::Data(mut m) => {
                m.recv_us = recv_us;
                m.seq = state.seq;
                state.seq += 1;
                if !state.silent.is_empty() {
                    state.silent.remove(&m.symbol);
                }
                let s = &mut state.stats;
                *(if m.kind == KIND_TRADE {
                    &mut s.trades
                } else {
                    &mut s.quotes
                }) += 1;
                s.delay.add(recv_us - m.sip_ns / 1000);
                s.errors += u64::from(!self.publish(&m));
            }
            Event::Invalid => state.stats.invalid += 1,
            Event::Revision => state.stats.revised += 1,
            Event::Control => control = true,
        });
        if control {
            return self.control.on_frame(raw, self.subscribed);
        }
        if complete.is_none() {
            state.stats.invalid += 1;
        }
        state.stats.handle.add(started.elapsed().as_nanos() as i64);
        Ok(())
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
        log::info!(
            "mkt_us_sip_stats {}",
            serde_json::json!({
                "quotes": s.quotes, "trades": s.trades, "invalid": s.invalid,
                "revised": s.revised, "send_errors": s.errors, "disconnects": s.disconnects,
                "delay_us": s.delay.json_and_reset(), "handle_ns": s.handle.json_and_reset(),
                "published": state.seq, "silent_tickers": state.silent.len(),
            })
        );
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
    let tickers = load_tickers(&args.symbols)?;
    let service = if args.test {
        "mkt_us_sip_test"
    } else {
        "mkt_us_sip"
    };
    let endpoint = args
        .zmq_bind_ip
        .map(|ip| format!("tcp://{ip}:{}", args.zmq_port));
    let relay = Rc::new(Relay::new(service, endpoint.as_deref(), &tickers)?);
    let adapter = AlpacaAdapter::from_env();
    adapter.seed_symbols(&tickers);
    let params = WsLoopParams {
        label: "mkt_us_sip".into(),
        url: adapter.ws_url(),
        local_ip: args.source_ip.to_string(),
        remote_ip: None,
        headers: adapter.ws_headers(),
        subscribe_msgs: adapter.build_subscribe(&tickers),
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
                observer.state.borrow_mut().stats.disconnects += 1;
            }
        })),
    ));
    let mut ticker = tokio::time::interval(REPORT_EVERY);
    ticker.tick().await;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = term.recv() => break,
            _ = ticker.tick() => relay.report(),
        }
    }
    let _ = stop.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), session).await;
    relay.report();
    log::info!("mkt_us_sip stopped");
    Ok(())
}
