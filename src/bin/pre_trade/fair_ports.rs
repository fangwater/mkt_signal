//! 只打开已有 IPC 端点。账户健康、下单连接、消息投递和交易所接受是四个独立事实。
use super::observer;
use account_monitor_common::order_stream_health::{OrderStreamHealth, OrderStreamSample};
use anyhow::{ensure, Context, Result};
use iceoryx2::{port::subscriber::Subscriber, prelude::*};
use ipc_common::iceoryx_publisher::{
    QUERY_REQ_PAYLOAD, QUERY_RESP_PAYLOAD, QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use mkt_parsers::msg::basic_account_msg::{
    split_basic_account_event, BasicAccountEventType as Kind, BASIC_ACCOUNT_EVENT_HEADER_LEN,
};
use rolling_common::health_snapshot::{
    HEALTH_FLAG_CONNECTED, HEALTH_MARKET_SPOT, HEALTH_SNAPSHOT_MSG_TYPE,
    HEALTH_SNAPSHOT_PAYLOAD_LEN, HEALTH_SNAPSHOT_SCHEMA_VER, HEALTH_STATE_HEALTHY,
};
use runtime_common::{
    exchange::Exchange, execution_backend::rapidx_portfolio_id,
    ipc_service_name::build_service_name, time_util::get_timestamp_us,
};
use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};
use trade_engine::trade_request::TradeRequestIpcPayload;

pub(super) const NAMES: [&str; 3] = ["bitget", "gate", "binance"];
pub(super) type Sub<T> = Subscriber<ipc::Service, T, ()>;
type Tcp = [u8; HEALTH_SNAPSHOT_PAYLOAD_LEN];
pub(super) type Response = [u8; 64];
pub(super) type QueryResponse = [u8; QUERY_RESP_PAYLOAD];
pub(super) type Query = [u8; QUERY_REQ_PAYLOAD];

pub(super) fn subscribe<T: std::fmt::Debug + ZeroCopySend + 'static>(
    name: &str,
    size: usize,
) -> Result<Sub<T>> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let f = node
        .service_builder(&ServiceName::new(name)?)
        .publish_subscribe::<T>()
        .open()
        .with_context(|| format!("unavailable feed: {name}"))?;
    ensure!(
        f.dynamic_config().number_of_publishers() == 1,
        "expected one publisher: {name}"
    );
    Ok(f.subscriber_builder().buffer_size(size).create()?)
}
fn check_request<T: std::fmt::Debug + ZeroCopySend + 'static>(
    name: &str,
    exclusive: bool,
) -> Result<()> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let f = node
        .service_builder(&ServiceName::new(&build_service_name(name))?)
        .publish_subscribe::<T>()
        .open()
        .with_context(|| format!("missing {name}"))?;
    ensure!(
        f.dynamic_config().number_of_subscribers() == 1 && f.static_config().history_size() == 0,
        "unsafe request channel: {name}"
    );
    ensure!(
        !exclusive || f.dynamic_config().number_of_publishers() == 0,
        "existing live order writer on {name}"
    );
    Ok(())
}
#[derive(Default)]
struct Endpoints(BTreeMap<u32, (i64, bool)>);
impl Endpoints {
    fn accept(&mut self, p: &Tcp) -> Result<()> {
        let field = |a| u32::from_le_bytes(p[a..a + 4].try_into().unwrap());
        ensure!(
            field(0) == HEALTH_SNAPSHOT_MSG_TYPE && field(4) == HEALTH_SNAPSHOT_SCHEMA_VER,
            "unknown execution health format"
        );
        if p[36] != HEALTH_MARKET_SPOT {
            let t = i64::from_le_bytes(p[16..24].try_into().unwrap());
            let ok = u16::from_le_bytes([p[38], p[39]]) & HEALTH_FLAG_CONNECTED != 0
                && p[37] == HEALTH_STATE_HEALTHY;
            self.0.insert(field(12), (t, ok));
        }
        Ok(())
    }
    fn ready(&self, now: i64) -> bool {
        self.0
            .values()
            .any(|&(ts, ok)| ok && (0..=3_000_000).contains(&(now - ts)))
    }
}
pub(super) struct Venue {
    pub responses: Sub<Response>,
    pub queries: Sub<QueryResponse>,
    private: observer::Sub,
    link: Sub<Tcp>,
    endpoints: Endpoints,
}
impl Venue {
    fn open(i: usize) -> Result<Self> {
        let name = NAMES[i];
        check_request::<TradeRequestIpcPayload>(&format!("order_reqs/{name}"), true)?;
        check_request::<Query>(&format!("query_reqs/{name}"), false)?;
        Ok(Self {
            responses: subscribe(&build_service_name(&format!("order_resps/{name}")), 256)?,
            queries: subscribe(
                &build_service_name(&format!("query_resps/{name}")),
                QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
            )?,
            private: observer::open([Exchange::Bitget, Exchange::Gate, Exchange::Binance][i])?,
            link: subscribe(&build_service_name(&format!("te_pubs/{name}/health")), 64)?,
            endpoints: Endpoints::default(),
        })
    }
}
#[derive(serde::Serialize, Debug, Copy, Clone, Default)]
pub(super) struct State {
    pub orders: [bool; 3],
    pub execution: [bool; 3],
    /// 下次停开能区分订阅断开、心跳过期与时钟异常。仅记录 Bitget、Gate。
    pub subscriptions: [OrderStreamSample; 2],
}
impl State {
    pub fn ready(self) -> bool {
        self.orders.into_iter().chain(self.execution).all(|v| v)
    }
}
pub(super) struct Ports {
    pub venues: [Venue; 3],
    health: OrderStreamHealth,
    rx_ready: Option<i64>,
    selector: String,
}
impl Ports {
    pub fn open() -> Result<Self> {
        ensure!(
            std::env::var("IPC_NAMESPACE").as_deref() == Ok("cross_tradfi"),
            "wrong trial namespace"
        );
        Ok(Self {
            venues: [Venue::open(0)?, Venue::open(1)?, Venue::open(2)?],
            health: OrderStreamHealth::open()?,
            rx_ready: None,
            selector: rapidx_portfolio_id()?,
        })
    }
    pub fn private(
        &mut self,
        mut deliver: impl FnMut(usize, Kind, &[u8]) -> Result<()>,
    ) -> Result<()> {
        for (i, v) in self.venues.iter().enumerate() {
            for _ in 0..256 {
                let Some(p) = v.private.receive()? else { break };
                let (kind, scope, b) =
                    split_basic_account_event(&p[..]).context("invalid account record")?;
                ensure!(
                    scope == observer::SCOPES[i],
                    "unexpected private stream scope"
                );
                if kind == Kind::RapidXFinancial && i == 2 {
                    let f = observer::rx_equity(b, &self.selector)?;
                    self.rx_ready = f.recovery_ready.then_some(f.published);
                } else {
                    deliver(i, kind, &p[..BASIC_ACCOUNT_EVENT_HEADER_LEN + b.len()])?;
                }
            }
        }
        Ok(())
    }
    pub fn state(&mut self) -> Result<State> {
        for v in &mut self.venues {
            while let Some(p) = v.link.receive()? {
                v.endpoints.accept(p.payload())?;
            }
        }
        let subscriptions = self.health.poll()?;
        let now = get_timestamp_us();
        let rx = self
            .rx_ready
            .is_some_and(|t| (0..=12_000).contains(&(now / 1000 - t)));
        Ok(State {
            orders: [subscriptions[0].ready, subscriptions[1].ready, rx],
            subscriptions,
            execution: self.venues.each_ref().map(|v| v.endpoints.ready(now)),
        })
    }
}

pub(super) fn check(seconds: u64) -> Result<()> {
    let mut ports = Ports::open()?;
    let start = Instant::now();
    let mut consecutive = 0;
    let mut state = State::default();
    while start.elapsed() < Duration::from_secs(seconds) {
        ports.private(|_, _, _| Ok(()))?;
        for v in &ports.venues {
            while v.queries.receive()?.is_some() {}
            while v.responses.receive()?.is_some() {}
        }
        state = ports.state()?;
        consecutive = if state.ready() { consecutive + 1 } else { 0 };
        thread::sleep(Duration::from_millis(20));
    }
    println!(
        "{}",
        serde_json::json!({"mode":"readiness","trading":false,"venues":NAMES,"state":state,"stable_polls":consecutive})
    );
    ensure!(
        consecutive >= 40,
        "incomplete execution or order stream coverage"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rolling_common::health_snapshot::{HealthSnapshotMsg, HEALTH_STATE_DISCONNECTED};
    #[test]
    fn execution_health_distinguishes_routes_and_expires() {
        let mut e = Endpoints::default();
        let mut s = HealthSnapshotMsg::new(1, 0, 1_000_000);
        s.flags = HEALTH_FLAG_CONNECTED;
        s.state = HEALTH_STATE_HEALTHY;
        s.market_id = HEALTH_MARKET_SPOT;
        e.accept(&s.into_bytes()).unwrap();
        assert!(!e.ready(1_000_001));
        s.market_id = 0;
        e.accept(&s.into_bytes()).unwrap();
        assert!(e.ready(1_000_001) && !e.ready(999_999) && !e.ready(4_000_001));
        s.state = HEALTH_STATE_DISCONNECTED;
        e.accept(&s.into_bytes()).unwrap();
        assert!(!e.ready(1_000_001));
        s.schema_ver = 2;
        assert!(e.accept(&s.into_bytes()).is_err());
    }
}
