//! Public data only. Keep subscription management, REST and decoding off the BBO cores.
use super::*;
use crate::spread_pbs::{
    adapter::VenueAdapter,
    bitget::BitgetAdapter,
    gate_sbe::GateSbeAdapter,
    ws::{run_public_ws, FrameHandler, RollingRestartSpec, WsLoopParams},
};
use crate::tf_mkt::symbols::SymbolTable;
use anyhow::{ensure, Context, Result};
use iceoryx2::{port::publisher::Publisher, prelude::*};
use mkt_parsers::msg::mkt_msg::{FundingRateMsg, MktMsgType};
use order_common::TradingVenue;
use runtime_common::time_util::get_timestamp_us as now;
use serde::Deserialize;
use std::{cell::RefCell, collections::HashMap, net::IpAddr, rc::Rc, thread, time::Duration};
use tokio::sync::watch;

const BN_SERVICE: &str = "dat_pbs/binance-futures/derivatives";
struct Contract {
    symbol: [u8; 32],
    asset: u16,
    gate_next: i64,
    live_us: i64,
    last: Option<FundingMsg>,
}

impl Contract {
    fn update(
        &mut self,
        v: usize,
        source: u8,
        ts: i64,
        rate: f64,
        next: i64,
        t: i64,
    ) -> Option<FundingMsg> {
        // Gate tickers have no settlement clock. Never add a guessed 4/8 hours.
        let next_us = if v == GATE && source == LIVE {
            self.gate_next
        } else {
            next
        };
        let msg = FundingMsg {
            version: VERSION,
            asset: self.asset,
            venue: v as u8,
            source,
            reserved: 0,
            symbol: self.symbol,
            source_us: ts,
            next_us,
            rate_bp: rate * 1e4,
        };
        if !msg.valid(t)
            || (source == LIVE && ts <= self.live_us)
            || self
                .last
                .is_some_and(|m| ts <= m.source_us || (m.next_us <= t && ts < m.next_us))
        {
            return None;
        }
        if source == GATE_CONTRACT {
            let roll = self.gate_next != next;
            self.gate_next = next;
            // Seed quiet contracts as well. A live ticker wins within the same period.
            if !roll && t - self.live_us <= 15_000_000 {
                return None;
            }
        } else {
            self.live_us = ts;
        }
        // Suppress duplicate Binance legs and identical ticks. Refresh for late subscribers.
        if self.last.is_some_and(|m| {
            m.source == source
                && m.next_us == next_us
                && m.rate_bp == msg.rate_bp
                && ts - m.source_us < 1_000_000
        }) {
            return None;
        }
        self.last = Some(msg);
        Some(msg)
    }
}

type Sink = Rc<RefCell<Feed>>;
struct Feed {
    contracts: [HashMap<String, Contract>; 3],
    output: Publisher<ipc::Service, FundingMsg, ()>,
    sent: [u64; 3],
    errors: u64,
}
impl Feed {
    fn tick(&mut self, v: usize, ts: i64, symbol: &str, rate: f64, next: i64, source: u8) {
        let Some(c) = self.contracts[v].get_mut(symbol) else {
            return;
        };
        if let Some(m) = c.update(v, source, ts, rate, next, now()) {
            if self.output.send_copy(m).is_ok() {
                self.sent[v] += 1
            } else {
                self.errors += 1
            }
        }
    }
    fn frame(&mut self, v: usize, b: &[u8]) {
        // Shared derivatives also carry index/mark/liquidation. Check the wire length
        // before using the existing zero-copy accessors on the 128-byte IPC payload.
        if b.len() < 32 || b[..4] != (MktMsgType::FundingRate as u32).to_le_bytes() {
            return;
        }
        let n = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
        if n == 0 || n > 32 || n + 32 > b.len() {
            return;
        }
        let Ok(s) = std::str::from_utf8(&b[8..8 + n]) else {
            return;
        };
        self.tick(
            v,
            FundingRateMsg::get_timestamp(b),
            s,
            FundingRateMsg::get_funding_rate(b),
            FundingRateMsg::get_next_funding_time(b),
            LIVE,
        );
    }
    fn report(&self) {
        let t = now();
        let counts = self.contracts.each_ref().map(|routes| {
            let valid = routes
                .values()
                .filter(|c| c.last.is_some_and(|m| m.next_us > t))
                .count();
            let live = routes.values().filter(|c| c.live_us > 0).count();
            [routes.len(), live, valid]
        });
        log::info!("funding [mapped,live,valid] bitget={:?} gate={:?} binance={:?} sent={:?} send_errors={}",
            counts[0],counts[1],counts[2], self.sent,self.errors);
    }
}

// Existing crypto deployments only cover part of TradFi on the satellite venues.
fn subscribe(
    feed: Sink,
    v: usize,
    adapter: Rc<dyn VenueAdapter>,
    ip: IpAddr,
    symbols: &[String],
    stop: watch::Receiver<bool>,
) {
    let handler: FrameHandler = Rc::new({
        let adapter = adapter.clone();
        move |_, raw| {
            let messages = if v == GATE {
                adapter.parse_derivatives_binary_frame(raw)?
            } else {
                adapter.parse_derivatives_frame(&serde_json::from_slice(raw)?)?
            };
            let mut f = feed.borrow_mut();
            for b in messages {
                f.frame(v, &b)
            }
            Ok(())
        }
    });
    // One Gate stream with adapter-side subscription batching. Keep Bitget at 50 topics.
    let chunks = if v == BITGET {
        50
    } else {
        symbols.len().max(1)
    };
    for (i, names) in symbols.chunks(chunks).enumerate() {
        let params = WsLoopParams {
            label: format!("tf_funding:{}:{i}", adapter.name()),
            url: adapter
                .derivatives_ws_url()
                .unwrap_or_else(|| adapter.ws_url()),
            local_ip: ip.to_string(),
            remote_ip: None,
            headers: adapter.ws_headers(),
            subscribe_msgs: adapter.build_derivatives_subscribe(names),
            keepalive: adapter.keepalive(),
            parse_okex_notices: false,
            business_idle_timeout: Some(Duration::from_secs(120)),
            rolling_restart: Some(RollingRestartSpec {
                interval: Duration::from_secs(43200),
                first_after: Duration::from_secs(43200 + 30 * i as u64),
            }),
        };
        tokio::task::spawn_local(run_public_ws(params, handler.clone(), stop.clone()));
    }
}

async fn binance(feed: Sink) -> Result<()> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let service = node
        .service_builder(&ServiceName::new(BN_SERVICE)?)
        .publish_subscribe::<[u8; 128]>()
        .open()?;
    let sub = service.subscriber_builder().buffer_size(8192).create()?;
    loop {
        for _ in 0..4096 {
            let Some(b) = sub.receive()? else { break };
            feed.borrow_mut().frame(BINANCE, b.payload());
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[derive(Deserialize)]
struct GateClock {
    name: String,
    funding_rate: Option<String>,
    funding_next_apply: Option<i64>,
}
async fn gate_clocks(feed: Sink, client: reqwest::Client) {
    loop {
        let res: Result<Vec<GateClock>, _> = async {
            client
                .get("https://api.gateio.ws/api/v4/futures/usdt/contracts")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        }
        .await;
        let t = now();
        match res {
            Ok(rows) => {
                let mut f = feed.borrow_mut();
                for row in rows {
                    if let (Some(next), Some(rate)) = (
                        row.funding_next_apply
                            .and_then(|s| s.checked_mul(1_000_000)),
                        row.funding_rate.and_then(|r| r.parse().ok()),
                    ) {
                        f.tick(GATE, t, &row.name, rate, next, GATE_CONTRACT);
                    }
                }
            }
            Err(e) => log::warn!("Gate public funding clock: {e}"),
        }
        let near = feed.borrow().contracts[GATE]
            .values()
            .any(|c| c.gate_next.abs_diff(t) <= 15_000_000);
        tokio::time::sleep(Duration::from_secs(if near { 2 } else { 15 })).await;
    }
}

/// Started before pinning the price thread. No queues, locks or callbacks on the BBO path.
pub(crate) struct Worker {
    stop: watch::Sender<bool>,
    worker: thread::JoinHandle<()>,
}
impl Worker {
    pub(crate) fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.worker.join();
    }
}

pub(crate) fn start(
    table: &SymbolTable,
    primary: IpAddr,
    secondary: IpAddr,
    test: bool,
) -> Result<Worker> {
    let mut contracts: [HashMap<String, Contract>; 3] = Default::default();
    let mut symbols: [Vec<String>; 3] = Default::default();
    for (i, asset) in table.assets.iter().enumerate() {
        for (v, name) in instruments(asset).into_iter().enumerate() {
            if let Some(s) = name {
                let c = Contract {
                    symbol: native(s)?,
                    asset: i as u16,
                    gate_next: 0,
                    live_us: 0,
                    last: None,
                };
                ensure!(
                    contracts[v].insert(s.to_owned(), c).is_none(),
                    "duplicate funding symbol {s}"
                );
                symbols[v].push(s.to_owned());
            }
        }
    }
    let (stop, rx) = watch::channel(false);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let worker = thread::Builder::new()
        .name("tf_funding".into())
        .spawn(move || {
            // A subscription or publisher failure must not interrupt BBO publication.
            let task = run(contracts, symbols, primary, secondary, test, rx);
            if let Err(e) = tokio::task::LocalSet::new().block_on(&rt, task) {
                log::error!("funding worker stopped: {e:#}");
            }
        })?;
    Ok(Worker { stop, worker })
}

async fn run(
    contracts: [HashMap<String, Contract>; 3],
    symbols: [Vec<String>; 3],
    primary: IpAddr,
    secondary: IpAddr,
    test: bool,
    mut rx: watch::Receiver<bool>,
) -> Result<()> {
    let name = if test { "tf_mkt_test/funding" } else { SERVICE };
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let output = node
        .service_builder(&ServiceName::new(name)?)
        .publish_subscribe::<FundingMsg>()
        .max_publishers(1)
        .max_subscribers(16)
        .max_nodes(32)
        .history_size(0)
        .subscriber_max_buffer_size(8192)
        .enable_safe_overflow(true)
        .open_or_create()?
        .publisher_builder()
        .create()?;
    let feed = Rc::new(RefCell::new(Feed {
        contracts,
        output,
        sent: [0; 3],
        errors: 0,
    }));
    let client = reqwest::Client::builder()
        .local_address(secondary)
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .context("Gate clock HTTP")?;
    tokio::task::spawn_local(gate_clocks(feed.clone(), client));
    let bn = feed.clone();
    tokio::task::spawn_local(async move {
        loop {
            if let Err(e) = binance(bn.clone()).await {
                log::warn!("Binance public IPC: {e}")
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    subscribe(
        feed.clone(),
        BITGET,
        Rc::new(BitgetAdapter::new(TradingVenue::BitgetFutures)),
        primary,
        &symbols[BITGET],
        rx.clone(),
    );
    subscribe(
        feed.clone(),
        GATE,
        Rc::new(GateSbeAdapter::new()),
        secondary,
        &symbols[GATE],
        rx.clone(),
    );
    let mut log = tokio::time::interval(Duration::from_secs(30));
    loop {
        tokio::select! {
            _ = rx.changed() => break,
            _ = log.tick() => feed.borrow().report(),
        }
    }
    feed.borrow().report();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    const T: i64 = 1_798_400_000_000_000;
    fn contract() -> Contract {
        Contract {
            symbol: native("XCU_USDT").unwrap(),
            asset: 11,
            gate_next: 0,
            live_us: 0,
            last: None,
        }
    }
    #[test]
    fn gate_needs_a_clock_and_must_not_carry_a_rate_across_it() {
        let mut c = contract();
        assert!(c.update(GATE, LIVE, T, -0.0001, 0, T).is_none());
        let next = T + 60_000_000;
        let seed = c.update(GATE, GATE_CONTRACT, T, 0.0005, next, T).unwrap();
        assert_eq!((seed.rate_bp, seed.source), (5., GATE_CONTRACT));
        let live = c.update(GATE, LIVE, T + 1, -0.0001, 0, T + 2).unwrap();
        assert_eq!((live.next_us, live.rate_bp, live.source), (next, -1., LIVE));
        assert!(c
            .update(GATE, GATE_CONTRACT, T + 3, 0.0007, next, T + 3)
            .is_none());
        assert!(c.update(GATE, LIVE, next - 1, 0.0002, 0, next).is_none());
        assert!(c
            .update(GATE, LIVE, next + 1, 0.0003, 0, next + 2)
            .is_none());
        let roll = c
            .update(
                GATE,
                GATE_CONTRACT,
                next + 3,
                0.0004,
                next + 3_600_000_000,
                next + 3,
            )
            .unwrap();
        assert_eq!(roll.rate_bp, 4.);
        assert!(c.update(GATE, LIVE, next - 1, 0., 0, next + 4).is_none());
    }
    #[test]
    fn duplicates_bad_units_future_ticks_and_quiet_contracts() {
        let mut c = contract();
        let next = T + 60_000_000;
        assert!(c.update(BITGET, LIVE, T, 0.0001, next / 1000, T).is_none());
        assert!(c.update(BITGET, LIVE, T, 0.0001, next, T - 1).is_none());
        assert!(c.update(BITGET, LIVE, T, f64::NAN, next, T).is_none());
        assert!(c.update(BITGET, LIVE, T, 0.0001, next, T).is_some());
        assert!(c.update(BITGET, LIVE, T, 0.0002, next, T + 1).is_none());
        assert!(c.update(BITGET, LIVE, T + 1, 0.0001, next, T + 1).is_none());
        // 即使同价帧被抑制，也不能让中途迟到的旧费率倒灌。
        assert!(c.update(BITGET, LIVE, T + 4, 0.0001, next, T + 4).is_none());
        assert!(c.update(BITGET, LIVE, T + 2, 0.0002, next, T + 5).is_none());
        assert!(c.update(BITGET, LIVE, T + 6, 0.0002, next, T + 6).is_some());
        assert!(c
            .update(BITGET, LIVE, T + 2_000_000, 0.0002, next, T + 2_000_000)
            .is_some());
    }
}
