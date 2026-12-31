use crate::binance_ws::{self, BinanceWsSigner, BINANCE_ED25519_API_KEY_ENV};
use crate::bitget_ws;
use crate::bybit;
use crate::bybit::BybitWsOrderResponse;
use crate::config::LimitConstants;
use crate::engine::{
    internal_open_terminated_outcome, record_internal_open_terminate_summary,
    take_internal_open_terminate, InternalOpenTerminateMap, InternalOpenTerminateSummary,
};
use crate::gate_ws;
use crate::hyperliquid_ws::{self, HyperliquidTradingClient};
use crate::ltp_ws::{self, LtpCredentials};
use crate::okex;
use crate::okex::{
    OkexCancelOrderParams, OkexModifyOrderParams, OkexNewOrderParams, OkexWsOrderResponse,
};
use crate::query_parsers::binance_margin_order::parse_binance_margin_order_query_json;
use crate::query_parsers::binance_um_order::parse_binance_um_order_query_json;
use crate::query_parsers::compact_order::ORDER_QUERY_NOT_FOUND_MARKER;
use crate::query_parsers::gate_order_status::{
    parse_gate_futures_order_status_json, parse_gate_spot_order_status_json,
};
use crate::query_parsers::hyperliquid_order_status::{
    parse_hyperliquid_order_status_value, HyperliquidOrderQueryResult,
};
use crate::query_request::{
    snapshot_begin_body, HyperliquidQueryParams, QueryRequestMsg, QueryRequestType,
    SNAPSHOT_COMPLETE_MARKER,
};
use crate::query_response_handle::QueryExecOutcome;
use crate::response_sink::{QueryResponseSink, TradeResponseSink};
use crate::tcp_loss_health::{TcpLossHealth, TcpLossHealthConfig};
use crate::trade_request::{
    BinanceNewOrderParamsRef, BitgetNewOrderParamsRef, GateNewOrderParamsRef, TradeRequestMsg,
    TradeRequestType,
};
use crate::trade_response_handle::TradeExecOutcome;
use account_common::bitget_auth::BitgetCredentials;
use account_common::bybit_auth::BybitCredentials;
use account_common::gate_auth::GateCredentials;
use account_common::okex_auth::OkexCredentials;
use account_common::ApiKey;
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use log::{debug, info, warn};
use order_common::trade_error_code::hyperliquid::{
    ACTION_AMBIGUOUS as HYPERLIQUID_ACTION_AMBIGUOUS, ACTION_REJECTED as HYPERLIQUID_LOCAL_REJECTED,
};
use rolling_common::health_snapshot::{
    HealthSnapshotMsg, HEALTH_FLAG_CONNECTED, HEALTH_FLAG_LAST_ROUTE_PROTECTED,
    HEALTH_FLAG_RECONNECTING, HEALTH_FLAG_RECONNECT_PENDING, HEALTH_FLAG_ROUTE_PAUSED,
    HEALTH_FLAG_TCP_LOSS_ACT, HEALTH_MARKET_FUTURES, HEALTH_MARKET_UNKNOWN,
    HEALTH_STATE_DISCONNECTED, HEALTH_STATE_DRAINING, HEALTH_STATE_HEALTHY, HEALTH_STATE_PAUSED,
    HEALTH_STATE_PROTECTED, HEALTH_STATE_RECONNECTING,
};
use runtime_common::exchange::Exchange;
use runtime_common::fast_hash::{fast_hash_map, fast_hash_set, FastHashMap, FastHashSet};
use runtime_common::socket_tuning::{
    read_tcp_retrans_snapshot, tune_tcp_stream, TcpRetransSnapshot, TcpSocketTuning,
    DEFAULT_WS_BUSY_POLL_US,
};
use runtime_common::time_util::get_timestamp_us;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{cell::RefCell, rc::Rc};
use tokio::net::{lookup_host, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio::time;
use tokio_tungstenite::{
    client_async,
    tungstenite::{
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
        protocol::{frame::coding::CloseCode, CloseFrame},
        Error as WsError, Message,
    },
    MaybeTlsStream, WebSocketStream,
};
use tokio_util::sync::CancellationToken;
use url::Url;

/// The response IPC message carries codes, not text: an accepted action needs no
/// JSON body. Rejections keep theirs for the log and the restriction hint.
#[inline]
fn accepted(status: u16, code: i32) -> bool {
    (200..300).contains(&status) && code == 0
}

fn extract_okex_login_timestamp(payload: &str) -> Option<String> {
    let v = serde_json::from_str::<Value>(payload).ok()?;
    v.get("args")?
        .get(0)?
        .get("timestamp")?
        .as_str()
        .map(|s| s.to_string())
}

fn is_bybit_pong_response(payload: &str) -> bool {
    let Ok(v) = serde_json::from_str::<Value>(payload) else {
        return false;
    };
    matches!(
        v.get("op").and_then(|x| x.as_str()),
        Some("pong") | Some("ping")
    ) || matches!(v.get("ret_msg").and_then(|x| x.as_str()), Some("pong"))
}

fn parse_bybit_auth_response(payload: &str) -> Option<bool> {
    let Ok(v) = serde_json::from_str::<Value>(payload) else {
        return None;
    };
    if v.get("op").and_then(|x| x.as_str()) != Some("auth") {
        return None;
    }

    if let Some(success) = v.get("success").and_then(|x| x.as_bool()) {
        return Some(success);
    }

    v.get("retCode")
        .and_then(|x| x.as_i64())
        .map(|code| code == 0)
}

fn is_bitget_pong_response(payload: &str) -> bool {
    payload.trim().eq_ignore_ascii_case("pong")
}

fn binance_ed25519_api_key_from_env() -> Result<String> {
    std::env::var(BINANCE_ED25519_API_KEY_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            anyhow!(
                "Binance Ed25519 session.logon requires {}",
                BINANCE_ED25519_API_KEY_ENV
            )
        })
}

fn bitget_ws_code_is_success(v: Option<&Value>) -> bool {
    match v {
        Some(Value::String(s)) => s == "0" || s == "00000",
        Some(Value::Number(n)) => n.as_i64() == Some(0),
        _ => false,
    }
}

fn parse_bitget_control_event(payload: &str) -> Option<(String, String, String, bool)> {
    let Ok(v) = serde_json::from_str::<Value>(payload) else {
        return None;
    };
    let event = v.get("event")?.as_str()?.trim();
    if event.eq_ignore_ascii_case("trade") {
        return None;
    }
    let code = match v.get("code") {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    };
    let msg = v
        .get("msg")
        .and_then(|x| x.as_str())
        .or_else(|| v.get("message").and_then(|x| x.as_str()))
        .unwrap_or_default()
        .trim()
        .to_string();
    Some((
        event.to_string(),
        code,
        msg,
        bitget_ws_code_is_success(v.get("code")),
    ))
}

fn truncate_for_log(text: &str, max_chars: usize) -> String {
    let mut truncated = String::new();
    for (idx, ch) in text.chars().enumerate() {
        if idx >= max_chars {
            truncated.push_str("...");
            break;
        }
        truncated.push(ch);
    }
    truncated
}

fn format_error_chain(err: &anyhow::Error) -> String {
    let mut parts = Vec::new();
    for cause in err.chain() {
        let part = cause.to_string();
        if parts.last() != Some(&part) {
            parts.push(part);
        }
    }
    parts.join(": ")
}

fn format_ws_error(err: &WsError) -> String {
    match err {
        WsError::Http(resp) => {
            let status = resp.status();
            let content_type = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-");
            let body = resp
                .body()
                .as_ref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .map(str::trim)
                .filter(|body| !body.is_empty())
                .map(|body| truncate_for_log(&body.replace(['\r', '\n'], " "), 256));
            match body {
                Some(body) => format!(
                    "HTTP {} content-type={} body={}",
                    status, content_type, body
                ),
                None => format!("HTTP {} content-type={}", status, content_type),
            }
        }
        _ => err.to_string(),
    }
}

const DEFAULT_TRADE_ENGINE_TCP_USER_TIMEOUT_MS: u32 = 30_000;
const DEFAULT_MODIFY_ACK_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_HYPERLIQUID_POST_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_HYPERLIQUID_NEW_ORDER_QUEUE_TTL_US: i64 = 2_000_000;

fn hyperliquid_new_order_expired_at(
    req_type: TradeRequestType,
    create_time_us: i64,
    now_us: i64,
    max_age_us: i64,
) -> bool {
    if !matches!(
        req_type,
        TradeRequestType::HyperliquidNewMarginOrder | TradeRequestType::HyperliquidNewUMOrder
    ) {
        return false;
    }
    create_time_us <= 0
        || max_age_us <= 0
        || now_us < create_time_us
        || now_us.saturating_sub(create_time_us) >= max_age_us
}

pub(crate) fn trade_engine_tcp_tuning() -> TcpSocketTuning {
    TcpSocketTuning {
        user_timeout_ms: Some(DEFAULT_TRADE_ENGINE_TCP_USER_TIMEOUT_MS),
        busy_poll_us: Some(DEFAULT_WS_BUSY_POLL_US),
        ..TcpSocketTuning::default()
    }
}

fn format_close_frame(frame: Option<&CloseFrame<'_>>) -> String {
    match frame {
        Some(frame) if frame.reason.is_empty() => {
            format!("websocket closed by remote (code={:?})", frame.code)
        }
        Some(frame) => format!(
            "websocket closed by remote (code={:?}, reason={})",
            frame.code,
            truncate_for_log(frame.reason.as_ref(), 256)
        ),
        None => format!("websocket closed by remote (code={:?})", CloseCode::Normal),
    }
}

#[derive(Debug)]
pub enum WsCommand {
    Send(TradeRequestMsg),
    SendQuery(QueryRequestMsg),
    Shutdown,
}

#[derive(Clone, Debug)]
pub(crate) struct WsCommandQueue {
    inner: Rc<RefCell<VecDeque<WsCommand>>>,
    notify: Rc<Notify>,
}

impl WsCommandQueue {
    pub(crate) fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(VecDeque::new())),
            notify: Rc::new(Notify::new()),
        }
    }

    fn push(&self, cmd: WsCommand) {
        self.inner.borrow_mut().push_back(cmd);
        self.notify.notify_one();
    }

    fn pop(&self) -> Option<WsCommand> {
        self.inner.borrow_mut().pop_front()
    }

    async fn next(&self) -> WsCommand {
        loop {
            if let Some(cmd) = self.pop() {
                return cmd;
            }
            self.notify.notified().await;
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct WsEndpointState {
    connected: bool,
    cooldown_until: Option<std::time::Instant>,
    tcp_loss_pause_until: Option<std::time::Instant>,
    proactive_reconnecting: bool,
}

impl WsEndpointState {
    fn mark_connected(&mut self) {
        self.connected = true;
    }

    fn mark_disconnected(&mut self) {
        self.connected = false;
    }

    fn is_available_at(&mut self, now: std::time::Instant) -> bool {
        if !self.connected || self.proactive_reconnecting {
            return false;
        }
        if let Some(until) = self.cooldown_until {
            if now < until {
                return false;
            }
            self.cooldown_until = None;
        }
        if let Some(until) = self.tcp_loss_pause_until {
            if now < until {
                return false;
            }
            self.tcp_loss_pause_until = None;
        }
        true
    }
}

#[derive(Clone, Debug)]
pub struct WsEndpointHandle {
    cmd_queue: WsCommandQueue,
    state: Rc<RefCell<WsEndpointState>>,
}

impl WsEndpointHandle {
    pub(crate) fn new(cmd_queue: WsCommandQueue, state: Rc<RefCell<WsEndpointState>>) -> Self {
        Self { cmd_queue, state }
    }

    pub(crate) fn send(&self, cmd: WsCommand) -> Result<(), ()> {
        if !self.is_available() {
            return Err(());
        }
        self.enqueue_available(cmd);
        Ok(())
    }

    pub(crate) fn enqueue_available(&self, cmd: WsCommand) {
        self.cmd_queue.push(cmd);
    }

    pub(crate) fn is_available(&self) -> bool {
        self.state
            .borrow_mut()
            .is_available_at(std::time::Instant::now())
    }

    #[cfg(test)]
    pub(crate) fn mark_connected(&self) {
        self.state.borrow_mut().mark_connected();
    }
}

#[derive(Debug)]
struct WsHealthEntry {
    endpoint_id: u32,
    local_ip: IpAddr,
    remote_addr: Option<SocketAddr>,
    market_id: u8,
    group_id: u32,
    sample_interval_ms: u32,
    window_ms: u32,
    window_data_segs_out: u64,
    window_retrans: u64,
    total_retrans: u32,
    rtt_us: u32,
    rttvar_us: u32,
    last_retrans_at: Option<std::time::Instant>,
    pending: u32,
    inflight: u32,
    query_pending: u32,
    query_inflight: u32,
    reconnect_pending: bool,
    last_route_protected: bool,
    tcp_loss_act: bool,
    endpoint_state: Rc<RefCell<WsEndpointState>>,
}

impl WsHealthEntry {
    fn snapshot(&self, venue_id: u32, now: std::time::Instant) -> HealthSnapshotMsg {
        let mut msg = HealthSnapshotMsg::new(venue_id, self.endpoint_id, get_timestamp_us());
        msg.sample_interval_ms = self.sample_interval_ms;
        msg.window_ms = self.window_ms;
        msg.group_id = self.group_id;
        msg.market_id = self.market_id;
        msg.set_local_ip(self.local_ip);
        msg.set_remote_addr(self.remote_addr);
        msg.window_data_segs_out = self.window_data_segs_out;
        msg.window_retrans = self.window_retrans;
        msg.total_retrans = self.total_retrans;
        msg.rtt_us = self.rtt_us;
        msg.rttvar_us = self.rttvar_us;
        msg.last_retrans_age_ms = self
            .last_retrans_at
            .map(|at| {
                now.saturating_duration_since(at)
                    .as_millis()
                    .min(u32::MAX as u128) as u32
            })
            .unwrap_or(u32::MAX);
        msg.pending = self.pending;
        msg.inflight = self.inflight;
        msg.query_pending = self.query_pending;
        msg.query_inflight = self.query_inflight;

        let state = self.endpoint_state.borrow();
        let route_paused = state
            .tcp_loss_pause_until
            .map(|until| now < until)
            .unwrap_or(false);
        if state.connected {
            msg.flags |= HEALTH_FLAG_CONNECTED;
        }
        if route_paused {
            msg.flags |= HEALTH_FLAG_ROUTE_PAUSED;
        }
        if self.reconnect_pending {
            msg.flags |= HEALTH_FLAG_RECONNECT_PENDING;
        }
        if state.proactive_reconnecting {
            msg.flags |= HEALTH_FLAG_RECONNECTING;
        }
        if self.tcp_loss_act {
            msg.flags |= HEALTH_FLAG_TCP_LOSS_ACT;
        }
        if self.last_route_protected {
            msg.flags |= HEALTH_FLAG_LAST_ROUTE_PROTECTED;
        }
        msg.state = if !state.connected {
            HEALTH_STATE_DISCONNECTED
        } else if state.proactive_reconnecting {
            HEALTH_STATE_RECONNECTING
        } else if self.last_route_protected {
            HEALTH_STATE_PROTECTED
        } else if self.reconnect_pending
            && (self.pending + self.inflight + self.query_pending + self.query_inflight > 0)
        {
            HEALTH_STATE_DRAINING
        } else if route_paused || self.reconnect_pending {
            HEALTH_STATE_PAUSED
        } else {
            HEALTH_STATE_HEALTHY
        };
        msg
    }
}

#[derive(Clone, Default)]
pub(crate) struct WsHealthRegistry {
    entries: Rc<RefCell<Vec<Rc<RefCell<WsHealthEntry>>>>>,
}

impl WsHealthRegistry {
    fn register(
        &self,
        endpoint_id: usize,
        local_ip: IpAddr,
        endpoint_state: Rc<RefCell<WsEndpointState>>,
    ) -> WsHealthHandle {
        let entry = Rc::new(RefCell::new(WsHealthEntry {
            endpoint_id: endpoint_id as u32,
            local_ip,
            remote_addr: None,
            market_id: HEALTH_MARKET_UNKNOWN,
            group_id: u32::MAX,
            sample_interval_ms: 250,
            window_ms: 1_000,
            window_data_segs_out: 0,
            window_retrans: 0,
            total_retrans: 0,
            rtt_us: 0,
            rttvar_us: 0,
            last_retrans_at: None,
            pending: 0,
            inflight: 0,
            query_pending: 0,
            query_inflight: 0,
            reconnect_pending: false,
            last_route_protected: false,
            tcp_loss_act: false,
            endpoint_state,
        }));
        self.entries.borrow_mut().push(entry.clone());
        WsHealthHandle { entry }
    }

    pub(crate) fn snapshots(&self, venue_id: u32) -> Vec<HealthSnapshotMsg> {
        let now = std::time::Instant::now();
        self.entries
            .borrow()
            .iter()
            .map(|entry| entry.borrow().snapshot(venue_id, now))
            .collect()
    }
}

#[derive(Clone)]
struct WsHealthHandle {
    entry: Rc<RefCell<WsHealthEntry>>,
}

#[derive(Debug)]
struct WsReconnectGroupState {
    endpoints: Vec<Rc<RefCell<WsEndpointState>>>,
    active_reconnect: Option<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct WsReconnectGroup {
    inner: Rc<RefCell<WsReconnectGroupState>>,
}

impl WsReconnectGroup {
    pub(crate) fn new(endpoints: Vec<Rc<RefCell<WsEndpointState>>>) -> Self {
        Self {
            inner: Rc::new(RefCell::new(WsReconnectGroupState {
                endpoints,
                active_reconnect: None,
            })),
        }
    }

    fn has_other_available(&self, endpoint_idx: usize, now: std::time::Instant) -> bool {
        let inner = self.inner.borrow();
        inner
            .endpoints
            .iter()
            .enumerate()
            .any(|(idx, state)| idx != endpoint_idx && state.borrow_mut().is_available_at(now))
    }

    fn try_begin(&self, endpoint_idx: usize, now: std::time::Instant) -> bool {
        if !self.has_other_available(endpoint_idx, now) {
            return false;
        }
        let mut inner = self.inner.borrow_mut();
        if inner.active_reconnect.is_some() {
            return false;
        }
        inner.active_reconnect = Some(endpoint_idx);
        if let Some(state) = inner.endpoints.get(endpoint_idx) {
            state.borrow_mut().proactive_reconnecting = true;
        }
        true
    }

    fn finish(&self, endpoint_idx: usize) {
        let mut inner = self.inner.borrow_mut();
        if inner.active_reconnect == Some(endpoint_idx) {
            inner.active_reconnect = None;
        }
        if let Some(state) = inner.endpoints.get(endpoint_idx) {
            state.borrow_mut().proactive_reconnecting = false;
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct InflightRequestFlags {
    ws_open_update_enabled: bool,
}

#[derive(Clone, Debug)]
struct TradeInflightMeta {
    req_type: TradeRequestType,
    client_order_id: i64,
    ws_open_update_enabled: bool,
    sent_at: Instant,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct HyperliquidActionTail {
    order_id: i64,
    order_status_u8: u8,
    order_update_time: i64,
    executed_qty: f64,
    response_price: f64,
}

#[derive(Clone, Copy, Debug)]
struct QueryInflightMeta {
    req_type: QueryRequestType,
    client_query_id: i64,
    sent_at: Instant,
}

#[derive(Debug, Deserialize)]
struct OkexInstrumentsResponse {
    code: String,
    msg: String,
    data: Vec<OkexInstrumentEntry>,
}

#[derive(Debug, Deserialize)]
struct OkexInstrumentEntry {
    #[serde(rename = "instId")]
    inst_id: String,
    #[serde(rename = "instIdCode")]
    inst_id_code: Value,
}

pub struct TradeWsClient {
    id: usize,
    exchange: Exchange,
    logical_exchange: Exchange,
    use_ltp_backend: bool,
    local_ip: IpAddr,
    url: String,
    current_remote_addr: Option<SocketAddr>,
    // 当前连接底层 TCP fd + 上一次 TCP_INFO 快照，用于观测 retrans 率（仅 Linux）。
    current_tcp_fd: Option<std::os::fd::RawFd>,
    tcp_health_last: Option<TcpRetransSnapshot>,
    connect_timeout_ms: u64,
    ping_interval_ms: u64,
    max_inflight: usize,
    hyperliquid_post_timeout: Duration,
    hyperliquid_new_order_queue_ttl_us: i64,
    login_payload: Option<String>,
    binance_creds: Option<ApiKey>,
    binance_ws_signer: Option<BinanceWsSigner>,
    binance_session_logon_transport_id: Option<i64>,
    binance_waiting_session_logon: bool,
    bitget_creds: Option<BitgetCredentials>,
    bybit_creds: Option<BybitCredentials>,
    okex_creds: Option<OkexCredentials>,
    gate_creds: Option<GateCredentials>,
    hyperliquid_client: Option<Arc<HyperliquidTradingClient>>,
    ltp_creds: Option<LtpCredentials>,
    ltp_waiting_pong: bool,
    ltp_portfolio_id: Option<String>,
    okex_http_client: Option<reqwest::Client>,
    okex_inst_id_code_cache: FastHashMap<String, i64>,
    okex_loaded_inst_types: FastHashSet<&'static str>,
    gate_ws_kind: Option<gate_ws::GateWsKind>,
    cmd_queue: WsCommandQueue,
    resp_sink: TradeResponseSink,
    query_resp_sink: Option<QueryResponseSink>,
    internal_open_terminates: InternalOpenTerminateMap,
    internal_open_terminate_summary: InternalOpenTerminateSummary,
    pending: VecDeque<TradeRequestMsg>,
    pending_query: VecDeque<QueryRequestMsg>,
    inflight: FastHashMap<i64, TradeInflightMeta>,
    query_inflight: FastHashMap<i64, QueryInflightMeta>,
    next_binance_transport_id: i64,
    engine_shutdown: CancellationToken,
    endpoint_state: Rc<RefCell<WsEndpointState>>,
    health: WsHealthHandle,
    reconnect_group: Option<WsReconnectGroup>,
    reconnect_group_index: usize,
    health_reconnect_pending: bool,
    shutdown_on_rate_limit: bool,
    rate_limit_cooldown_until: Option<std::time::Instant>,
    binance_request_weight_count: Option<u32>,
    shutdown: bool,
    should_reconnect: bool, // 标记是否需要重连（用于 notice 触发的重连）
    planned_reconnect_period_ms: Option<u64>,
    planned_reconnect_offset_ms: u64,
    bitget_waiting_pong: bool,
    bybit_waiting_auth: bool,
    bybit_waiting_pong: bool,
    last_okex_login_ts: Option<String>,
    last_gate_login_req_id: Option<String>,
    binance_um_route_group_id: Option<u32>,
    // dispatch 路由：允许 TCP 丢包健康度真正驱动 软暂停(route-away)+硬重连。
    // 仅当 ws_route=dispatch 时为 true；RR 恒为 false（只观测、只打日志）。
    tcp_loss_act: bool,
}

impl TradeWsClient {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        id: usize,
        exchange: Exchange,
        logical_exchange: Exchange,
        use_ltp_backend: bool,
        local_ip: IpAddr,
        url: String,
        connect_timeout_ms: u64,
        ping_interval_ms: u64,
        max_inflight: usize,
        login_payload: Option<String>,
        binance_creds: Option<ApiKey>,
        gate_ws_kind: Option<gate_ws::GateWsKind>,
        query_resp_sink: Option<QueryResponseSink>,
        cmd_queue: WsCommandQueue,
        resp_sink: TradeResponseSink,
        internal_open_terminates: InternalOpenTerminateMap,
        internal_open_terminate_summary: InternalOpenTerminateSummary,
        engine_shutdown: CancellationToken,
        endpoint_state: Rc<RefCell<WsEndpointState>>,
        shutdown_on_rate_limit: bool,
        health_registry: WsHealthRegistry,
    ) -> Self {
        let (login_payload, bitget_creds, bybit_creds, okex_creds, gate_creds, ltp_creds) =
            if use_ltp_backend {
                let creds = LtpCredentials::from_env().unwrap_or_else(|e| {
                    panic!(
                        "LTP backend requires environment variables LTP_API_KEY and LTP_API_SECRET: {}",
                        e
                    )
                });
                info!(
                    "LTP credentials loaded from environment for ws client id={} logical_exchange={}",
                    id, logical_exchange
                );
                let only_trade = std::env::var("LTP_WS_ONLY_TRADE")
                    .ok()
                    .map(|v| {
                        matches!(
                            v.trim().to_ascii_lowercase().as_str(),
                            "1" | "true" | "yes" | "on"
                        )
                    })
                    .unwrap_or(false);
                let login_payload = creds
                    .build_login_payload(only_trade)
                    .unwrap_or_else(|e| panic!("build LTP login payload failed: {}", e));
                (Some(login_payload), None, None, None, None, Some(creds))
            } else {
                match exchange {
                    Exchange::Bitget => {
                        let creds = BitgetCredentials::from_env().unwrap_or_else(|e| {
                            panic!(
                                "Bitget requires environment variables BITGET_API_KEY, BITGET_API_SECRET, BITGET_API_PASSPHRASE: {}",
                                e
                            )
                        });
                        info!(
                            "Bitget credentials loaded from environment for ws client id={}",
                            id
                        );
                        let login_payload = bitget_ws::build_login_payload(&creds)
                            .unwrap_or_else(|e| panic!("build Bitget login payload failed: {}", e));
                        (Some(login_payload), Some(creds), None, None, None, None)
                    }
                    Exchange::Bybit => {
                        let creds = BybitCredentials::from_env().unwrap_or_else(|e| {
                            panic!(
                                "Bybit requires environment variables BYBIT_API_KEY, BYBIT_API_SECRET: {}",
                                e
                            )
                        });
                        info!(
                            "Bybit credentials loaded from environment for ws client id={}",
                            id
                        );
                        (None, None, Some(creds), None, None, None)
                    }
                    Exchange::Okex => {
                        // OKX login must use a fresh timestamp (signed) on each connect/reconnect.
                        let creds = OkexCredentials::from_env().unwrap_or_else(|e| {
                            panic!(
                                "OKEx requires environment variables OKX_API_KEY, OKX_API_SECRET, OKX_PASSPHRASE: {}",
                                e
                            )
                        });
                        info!(
                            "OKEx credentials loaded from environment for ws client id={}",
                            id
                        );
                        (None, None, None, Some(creds), None, None)
                    }
                    Exchange::Gate => {
                        let creds = GateCredentials::from_env().unwrap_or_else(|e| {
                            panic!(
                                "Gate requires environment variables GATE_API_KEY, GATE_API_SECRET: {}",
                                e
                            )
                        });
                        info!(
                            "Gate credentials loaded from environment for ws client id={}",
                            id
                        );
                        (None, None, None, None, Some(creds), None)
                    }
                    _ => (login_payload, None, None, None, None, None),
                }
            };

        let binance_ws_signer = if exchange == Exchange::Binance && !use_ltp_backend {
            match binance_creds.as_ref() {
                Some(creds) => {
                    let signer = BinanceWsSigner::from_env_or_secret(creds.secret.clone())
                        .unwrap_or_else(|e| panic!("build Binance WS signer failed: {}", e));
                    if let Some(source) = signer.ed25519_source() {
                        info!(
                            "Binance WS signer loaded for client id={} algorithm={} source={}",
                            id,
                            signer.algorithm(),
                            source
                        );
                    } else {
                        info!(
                            "Binance WS signer loaded for client id={} algorithm={}",
                            id,
                            signer.algorithm()
                        );
                    }
                    Some(signer)
                }
                None => {
                    warn!(
                        "trade ws client id={} missing Binance credentials; ws requests will fail",
                        id
                    );
                    None
                }
            }
        } else {
            None
        };

        let health = health_registry.register(id, local_ip, endpoint_state.clone());

        Self {
            id,
            exchange,
            logical_exchange,
            use_ltp_backend,
            local_ip,
            url,
            current_remote_addr: None,
            current_tcp_fd: None,
            tcp_health_last: None,
            connect_timeout_ms,
            ping_interval_ms,
            max_inflight,
            hyperliquid_post_timeout: Duration::from_millis(DEFAULT_HYPERLIQUID_POST_TIMEOUT_MS),
            hyperliquid_new_order_queue_ttl_us: DEFAULT_HYPERLIQUID_NEW_ORDER_QUEUE_TTL_US,
            login_payload,
            binance_creds,
            binance_ws_signer,
            binance_session_logon_transport_id: None,
            binance_waiting_session_logon: false,
            bitget_creds,
            bybit_creds,
            okex_creds,
            gate_creds,
            hyperliquid_client: None,
            ltp_creds,
            ltp_waiting_pong: false,
            ltp_portfolio_id: if use_ltp_backend {
                runtime_common::execution_backend::rapidx_portfolio_id().ok()
            } else {
                None
            },
            okex_http_client: (exchange == Exchange::Okex).then(runtime_common::rest::client),
            okex_inst_id_code_cache: fast_hash_map(),
            okex_loaded_inst_types: fast_hash_set(),
            gate_ws_kind,
            cmd_queue,
            resp_sink,
            query_resp_sink,
            internal_open_terminates,
            internal_open_terminate_summary,
            pending: VecDeque::new(),
            pending_query: VecDeque::new(),
            inflight: fast_hash_map(),
            query_inflight: fast_hash_map(),
            next_binance_transport_id: ((id as i64) << 48) + 1,
            engine_shutdown,
            endpoint_state,
            health,
            reconnect_group: None,
            reconnect_group_index: 0,
            health_reconnect_pending: false,
            shutdown_on_rate_limit,
            rate_limit_cooldown_until: None,
            binance_request_weight_count: None,
            shutdown: false,
            should_reconnect: false,
            planned_reconnect_period_ms: None,
            planned_reconnect_offset_ms: 0,
            bitget_waiting_pong: false,
            bybit_waiting_auth: false,
            bybit_waiting_pong: false,
            last_okex_login_ts: None,
            last_gate_login_req_id: None,
            binance_um_route_group_id: None,
            tcp_loss_act: false,
        }
    }

    pub(crate) fn with_planned_reconnect(mut self, period_ms: u64, offset_ms: u64) -> Self {
        if period_ms > 0 {
            self.planned_reconnect_period_ms = Some(period_ms);
            self.planned_reconnect_offset_ms = offset_ms % period_ms;
        }
        self
    }

    pub(crate) fn with_hyperliquid_client(mut self, client: Arc<HyperliquidTradingClient>) -> Self {
        self.hyperliquid_client = Some(client);
        self
    }

    pub(crate) fn with_hyperliquid_post_timeout(mut self, timeout: Duration) -> Self {
        self.hyperliquid_post_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub(crate) fn with_binance_um_route_group_id(mut self, route_group_id: u32) -> Self {
        self.binance_um_route_group_id = Some(route_group_id);
        {
            let mut health = self.health.entry.borrow_mut();
            health.market_id = HEALTH_MARKET_FUTURES;
            health.group_id = route_group_id;
        }
        self
    }

    pub(crate) fn with_health_market(self, market_id: u8) -> Self {
        self.health.entry.borrow_mut().market_id = market_id;
        self
    }

    pub(crate) fn with_reconnect_group(
        mut self,
        group: WsReconnectGroup,
        endpoint_idx: usize,
    ) -> Self {
        self.reconnect_group = Some(group);
        self.reconnect_group_index = endpoint_idx;
        self
    }

    /// Dispatch routing treats any kernel retransmission as an immediate anomaly.
    pub(crate) fn with_tcp_loss_act(mut self, enabled: bool) -> Self {
        self.tcp_loss_act = enabled;
        self.health.entry.borrow_mut().tcp_loss_act = enabled;
        self
    }

    pub fn local_ip(&self) -> IpAddr {
        self.local_ip
    }

    fn waiting_for_binance_session_logon(&self) -> bool {
        self.exchange == Exchange::Binance && self.binance_waiting_session_logon
    }

    fn reset_binance_session_logon(&mut self) {
        self.binance_session_logon_transport_id = None;
        self.binance_waiting_session_logon = false;
    }

    fn next_planned_reconnect_deadline(&self) -> Option<time::Instant> {
        let period_ms = self.planned_reconnect_period_ms?;
        if period_ms == 0 {
            return None;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let period_ms = period_ms as u128;
        let offset_ms = (self.planned_reconnect_offset_ms as u128) % period_ms;
        let current_slot_ms = now_ms % period_ms;
        let delay_ms = if current_slot_ms < offset_ms {
            offset_ms - current_slot_ms
        } else {
            period_ms - (current_slot_ms - offset_ms)
        };
        let delay_ms = delay_ms.max(1).min(u64::MAX as u128) as u64;
        Some(time::Instant::now() + Duration::from_millis(delay_ms))
    }

    fn can_planned_reconnect_now(&self) -> bool {
        self.pending.is_empty()
            && self.pending_query.is_empty()
            && self.inflight.is_empty()
            && self.query_inflight.is_empty()
            && !self.waiting_for_binance_session_logon()
    }

    fn update_health_queue_depths(&self) {
        let mut health = self.health.entry.borrow_mut();
        health.pending = self.pending.len().min(u32::MAX as usize) as u32;
        health.inflight = self.inflight.len().min(u32::MAX as usize) as u32;
        health.query_pending = self.pending_query.len().min(u32::MAX as usize) as u32;
        health.query_inflight = self.query_inflight.len().min(u32::MAX as usize) as u32;
        health.reconnect_pending = self.health_reconnect_pending;
    }

    fn has_other_available_connection(&self, now: std::time::Instant) -> bool {
        self.reconnect_group
            .as_ref()
            .map(|group| group.has_other_available(self.reconnect_group_index, now))
            .unwrap_or(true)
    }

    fn try_begin_proactive_reconnect(&mut self, now: std::time::Instant) -> bool {
        let allowed = self
            .reconnect_group
            .as_ref()
            .map(|group| group.try_begin(self.reconnect_group_index, now))
            .unwrap_or_else(|| {
                self.endpoint_state.borrow_mut().proactive_reconnecting = true;
                true
            });
        if allowed {
            let mut health = self.health.entry.borrow_mut();
            health.last_route_protected = false;
            health.reconnect_pending = self.health_reconnect_pending;
        }
        allowed
    }

    fn finish_proactive_reconnect(&mut self, remote_addr: SocketAddr) {
        if let Some(group) = self.reconnect_group.as_ref() {
            group.finish(self.reconnect_group_index);
        } else {
            self.endpoint_state.borrow_mut().proactive_reconnecting = false;
        }
        self.health_reconnect_pending = false;
        {
            let mut state = self.endpoint_state.borrow_mut();
            state.tcp_loss_pause_until = None;
        }
        let mut health = self.health.entry.borrow_mut();
        health.remote_addr = Some(remote_addr);
        health.reconnect_pending = false;
        health.last_route_protected = false;
    }

    fn build_binance_session_logon_payload(&mut self) -> Result<Option<String>> {
        if self.exchange != Exchange::Binance || self.use_ltp_backend {
            return Ok(None);
        }
        self.reset_binance_session_logon();
        let Some(true) = self
            .binance_ws_signer
            .as_ref()
            .map(|signer| signer.uses_session_logon())
        else {
            return Ok(None);
        };
        let api_key = binance_ed25519_api_key_from_env()?;
        let transport_id = self.next_transport_id();
        let signer = self
            .binance_ws_signer
            .as_ref()
            .ok_or_else(|| anyhow!("missing binance ws signer"))?;
        let payload = binance_ws::build_session_logon_payload(transport_id, &api_key, signer)?;
        self.binance_session_logon_transport_id = Some(transport_id);
        self.binance_waiting_session_logon = true;
        Ok(Some(payload))
    }

    fn binance_rate_limit_payload(
        status: Option<u16>,
        error_code: Option<i32>,
        text: &str,
    ) -> bool {
        matches!(status, Some(418 | 429))
            || matches!(error_code, Some(-1003))
            || text.contains("HTTP 418")
            || text.contains("HTTP 429")
            || text.contains("\"code\":-1003")
            || text.contains("Too Many Requests")
            || text.contains("Way too many requests")
    }

    fn enter_rate_limit_cooldown(&mut self, cooldown_ms: u64) {
        let until = std::time::Instant::now() + Duration::from_millis(cooldown_ms);
        // An in-flight response must not shorten an existing 429/418 cooldown.
        let until = self.rate_limit_cooldown_until.unwrap_or(until).max(until);
        self.rate_limit_cooldown_until = Some(until);
        let mut state = self.endpoint_state.borrow_mut();
        state.cooldown_until = Some(state.cooldown_until.unwrap_or(until).max(until));
    }

    fn update_binance_request_weight(&mut self, rate_limits: &[binance_ws::BinanceWsRateLimit]) {
        let mut request_weights = rate_limits
            .iter()
            .filter(|limit| limit.rate_limit_type == "REQUEST_WEIGHT");
        let Some(limit) = request_weights
            .clone()
            .find(|limit| limit.interval == "MINUTE" && limit.interval_num == 1)
            .or_else(|| request_weights.next())
        else {
            return;
        };
        self.binance_request_weight_count = Some(limit.count);
        if limit.count >= LimitConstants::WS_REQUEST_WEIGHT_COOL_THRESHOLD {
            self.enter_rate_limit_cooldown(LimitConstants::WS_REQUEST_WEIGHT_PROACTIVE_COOL_MS);
            warn!(
                "trade ws client id={} exchange=binance entering endpoint cooldown path=proactive_2100 request_weight_count={} interval={} interval_num={} cooldown_ms={}",
                self.id,
                limit.count,
                limit.interval,
                limit.interval_num,
                LimitConstants::WS_REQUEST_WEIGHT_PROACTIVE_COOL_MS
            );
        }
    }

    fn handle_binance_rate_limit(
        &mut self,
        status: Option<u16>,
        error_code: Option<i32>,
        text: &str,
        context: &str,
    ) {
        if self.exchange != Exchange::Binance || self.engine_shutdown.is_cancelled() {
            return;
        }
        if !Self::binance_rate_limit_payload(status, error_code, text) {
            return;
        }
        if self.shutdown_on_rate_limit {
            warn!(
                "trade ws client id={} exchange=binance tripping trade_engine shutdown due to rate limit at {} status={:?} code={:?} detail={}",
                self.id,
                context,
                status,
                error_code,
                text
            );
            self.engine_shutdown.cancel();
            self.shutdown = true;
            return;
        }

        let cooldown_ms = if matches!(status, Some(418)) {
            LimitConstants::BAN_BACKOFF_MS_418
        } else {
            LimitConstants::COOLDOWN_MS_429
        };
        self.enter_rate_limit_cooldown(cooldown_ms);
        warn!(
            "trade ws client id={} exchange=binance entering endpoint cooldown path=429/418/-1003 at {} status={:?} code={:?} cooldown_ms={} detail={}",
            self.id,
            context,
            status,
            error_code,
            cooldown_ms,
            text
        );
    }

    fn clear_rate_limit_cooldown_if_elapsed(&mut self) {
        let now = std::time::Instant::now();
        if self
            .rate_limit_cooldown_until
            .map(|until| now >= until)
            .unwrap_or(false)
        {
            self.rate_limit_cooldown_until = None;
            let mut state = self.endpoint_state.borrow_mut();
            if state
                .cooldown_until
                .map(|until| now >= until)
                .unwrap_or(false)
            {
                state.cooldown_until = None;
            }
        }
    }

    fn in_rate_limit_cooldown(&mut self) -> bool {
        self.clear_rate_limit_cooldown_if_elapsed();
        self.rate_limit_cooldown_until
            .map(|until| std::time::Instant::now() < until)
            .unwrap_or(false)
    }

    async fn next_command(&self) -> WsCommand {
        self.cmd_queue.next().await
    }

    fn queue_disconnected_command(&mut self, cmd: WsCommand, context: &str) {
        match cmd {
            WsCommand::Send(msg) => {
                if (self.exchange == Exchange::Hyperliquid || self.use_ltp_backend)
                    && msg.req_type.is_new_order()
                {
                    let reason = format!(
                        "new order reached a disconnected endpoint {context}; refusing delayed replay"
                    );
                    warn!(
                        "trade ws client id={} rejecting disconnected Hyperliquid new order client_order_id={}: {}",
                        self.id, msg.client_order_id, reason
                    );
                    self.notify_rejected(&msg, &reason);
                    return;
                }
                if self.exchange == Exchange::Hyperliquid && self.hyperliquid_post_limit_reached() {
                    let reason = self.hyperliquid_post_limit_reason();
                    warn!(
                        "trade ws client id={} rejecting disconnected Hyperliquid order {}: {}",
                        self.id, msg.client_order_id, reason
                    );
                    self.notify_rejected(&msg, &reason);
                    return;
                }
                debug!(
                    "trade ws client id={} queued order {} client_order_id={}",
                    self.id, context, msg.client_order_id
                );
                self.pending.push_back(msg);
            }
            WsCommand::SendQuery(msg) => {
                if self.exchange == Exchange::Hyperliquid && self.hyperliquid_post_limit_reached() {
                    warn!(
                        "trade ws client id={} rejecting disconnected Hyperliquid query {}: {}",
                        self.id,
                        msg.client_query_id,
                        self.hyperliquid_post_limit_reason()
                    );
                    self.notify_query_rejected(&msg);
                    return;
                }
                debug!(
                    "trade ws client id={} queued query {} client_query_id={}",
                    self.id, context, msg.client_query_id
                );
                self.pending_query.push_back(msg);
            }
            WsCommand::Shutdown => {
                info!(
                    "trade ws client id={} shutdown requested {}",
                    self.id, context
                );
                self.shutdown = true;
            }
        }
    }

    pub async fn run(mut self) {
        let mut backoff_ms = 500u64;
        while !self.shutdown {
            if let Some(until) = self.rate_limit_cooldown_until {
                let now = std::time::Instant::now();
                if now < until {
                    let sleep_until = tokio::time::Instant::from_std(until);
                    tokio::select! {
                        biased;
                        _ = self.engine_shutdown.cancelled() => {
                            info!("trade ws client id={} observed trade_engine shutdown during rate-limit cooldown", self.id);
                            self.shutdown = true;
                        }
                        cmd = self.next_command() => {
                            self.queue_disconnected_command(cmd, "during rate-limit cooldown");
                        }
                        _ = time::sleep_until(sleep_until) => {
                            self.clear_rate_limit_cooldown_if_elapsed();
                        }
                    }
                    if self.shutdown {
                        break;
                    }
                    if self.in_rate_limit_cooldown() {
                        continue;
                    }
                } else {
                    self.clear_rate_limit_cooldown_if_elapsed();
                }
            }

            let local_ip = self.local_ip;
            let url = self.url.clone();
            let connect_timeout_ms = self.connect_timeout_ms;
            let ws_headers = self.ws_handshake_headers();
            tokio::select! {
                biased;
                _ = self.engine_shutdown.cancelled() => {
                    info!("trade ws client id={} observed trade_engine shutdown while disconnected", self.id);
                    self.shutdown = true;
                    break;
                }
                cmd = self.next_command() => {
                    self.queue_disconnected_command(cmd, "while disconnected");
                    if self.shutdown {
                        break;
                    }
                    continue;
                }
                res = Self::establish_connection_with(local_ip, &url, connect_timeout_ms, &ws_headers) => {
                    match res {
                        Ok((mut ws, remote_addr, raw_fd)) => {
                            if !self.use_ltp_backend {
                                self.endpoint_state.borrow_mut().mark_connected();
                            }
                            self.current_remote_addr = Some(remote_addr);
                            self.current_tcp_fd = Some(raw_fd);
                            self.tcp_health_last = None;
                            debug!(
                                "trade ws client id={} established connection to {} via {} remote_addr={}",
                                self.id, self.url, self.local_ip, remote_addr
                            );

                            let login_payload = if self.use_ltp_backend {
                                self.ltp_creds.as_ref().and_then(|c| {
                                    let only_trade = std::env::var("LTP_WS_ONLY_TRADE")
                                        .ok()
                                        .map(|v| {
                                            matches!(
                                                v.trim().to_ascii_lowercase().as_str(),
                                                "1" | "true" | "yes" | "on"
                                            )
                                        })
                                        .unwrap_or(false);
                                    c.build_login_payload(only_trade).ok()
                                })
                            } else if self.exchange == Exchange::Bitget {
                                self.bitget_creds
                                    .as_ref()
                                    .and_then(|c| bitget_ws::build_login_payload(c).ok())
                            } else if self.exchange == Exchange::Bybit {
                                self.bybit_creds
                                    .as_ref()
                                    .map(|c| c.build_auth_message().to_string())
                            } else if self.exchange == Exchange::Okex {
                                self.okex_creds
                                    .as_ref()
                                    .map(|c| c.build_login_message().to_string())
                            } else if self.exchange == Exchange::Gate {
                                self.gate_creds.as_ref().map(|c| {
                                    let kind = self
                                        .gate_ws_kind
                                        .unwrap_or(gate_ws::GateWsKind::SpotUnified);
                                    let (payload, req_id) = if kind
                                        == gate_ws::GateWsKind::SpotUnified
                                    {
                                        gate_ws::build_login_message(c)
                                    } else {
                                        gate_ws::build_login_message_with_kind(c, kind)
                                    };
                                    self.last_gate_login_req_id = Some(req_id);
                                    payload
                                })
                            } else if self.exchange == Exchange::Binance {
                                self.build_binance_session_logon_payload()
                                    .unwrap_or_else(|e| panic!("build Binance session.logon payload failed: {}", e))
                            } else {
                                self.login_payload.clone()
                            };

                            if let Some(payload) = login_payload {
                                if self.exchange == Exchange::Bitget {
                                    self.bitget_waiting_pong = false;
                                }
                                self.last_okex_login_ts = extract_okex_login_timestamp(&payload);
                                if self.exchange == Exchange::Bybit {
                                    self.bybit_waiting_auth = true;
                                }
                                let now_s = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_secs())
                                    .unwrap_or(0);
                                let now_ms = chrono::Utc::now().timestamp_millis();
                                match self.exchange {
                                    Exchange::Okex => {
                                        info!(
                                            "trade ws client id={} exchange={} sending login payload ({} bytes) okx_ts={:?} local_unix_s={} local_unix_ms={}",
                                            self.id,
                                            self.exchange,
                                            payload.len(),
                                            self.last_okex_login_ts.as_deref(),
                                            now_s,
                                            now_ms
                                        );
                                    }
                                    Exchange::Gate => {
                                        info!(
                                            "trade ws client id={} exchange={} sending login payload ({} bytes) gate_req_id={:?} local_unix_s={} local_unix_ms={}",
                                            self.id,
                                            self.exchange,
                                            payload.len(),
                                            self.last_gate_login_req_id.as_deref(),
                                            now_s,
                                            now_ms
                                        );
                                    }
                                    Exchange::Bybit => {
                                        info!(
                                            "trade ws client id={} exchange={} sending auth payload ({} bytes) local_unix_s={} local_unix_ms={}",
                                            self.id,
                                            self.exchange,
                                            payload.len(),
                                            now_s,
                                            now_ms
                                        );
                                    }
                                    _ => {
                                        info!(
                                            "trade ws client id={} exchange={} sending login payload ({} bytes) local_unix_s={} local_unix_ms={}",
                                            self.id,
                                            self.exchange,
                                            payload.len(),
                                            now_s,
                                            now_ms
                                        );
                                    }
                                }
                                if let Err(err) = ws.send(Message::Text(payload)).await {
                                    warn!(
                                        "trade ws client id={} send login payload failed: {}",
                                        self.id, err
                                    );
                                    self.reset_binance_session_logon();
                                    let _ = ws.close(None).await;
                                    self.endpoint_state.borrow_mut().mark_disconnected();
                                    self.current_remote_addr = None;
                                    self.current_tcp_fd = None;
                            self.health.entry.borrow_mut().remote_addr = None;
                                    continue;
                                }
                            }

                            if self.use_ltp_backend {
                                self.ltp_waiting_pong = false;
                                let authenticated = time::timeout(
                                    Duration::from_secs(10),
                                    Self::await_ltp_login(&mut ws),
                                ).await;
                                if !matches!(authenticated, Ok(Ok(()))) {
                                    warn!("RapidX login failed or timed out: endpoint={} result={:?}", self.id, authenticated);
                                    let _ = ws.close(None).await;
                                    self.endpoint_state.borrow_mut().mark_disconnected();
                                    self.current_remote_addr = None;
                                    self.current_tcp_fd = None;
                                    self.health.entry.borrow_mut().remote_addr = None;
                                    time::sleep(Duration::from_millis(backoff_ms)).await;
                                    backoff_ms = (backoff_ms * 2).min(30_000);
                                    continue;
                                }
                                info!(
                                    "trade ws client id={} LTP login successful logical_exchange={}",
                                    self.id, self.logical_exchange
                                );
                                self.endpoint_state.borrow_mut().mark_connected();
                            }
                            self.finish_proactive_reconnect(remote_addr);
                            self.update_health_queue_depths();
                            backoff_ms = 500;
                            if let Err(err) = self.event_loop(&mut ws).await {
                                warn!(
                                    "trade ws client id={} exchange={} url={} connection loop exited: {}",
                                    self.id,
                                    self.exchange,
                                    self.url,
                                    format_error_chain(&err)
                                );
                            }
                            self.fail_hyperliquid_trades_after_disconnect();
                            self.fail_hyperliquid_queries_after_disconnect();
                            self.fail_modifies_after_disconnect();
                            if self.use_ltp_backend {
                                for meta in Self::drain_trade_inflight(&mut self.inflight) {
                                    self.publish_ltp_ambiguous(&meta, "connection lost before action acknowledgement");
                                }
                                while let Some(request) = self.pending.pop_front() {
                                    self.notify_rejected(&request, "RapidX connection lost before queued request was sent");
                                }
                            }
                            self.reset_binance_session_logon();
                            self.endpoint_state.borrow_mut().mark_disconnected();
                            self.current_remote_addr = None;
                            self.current_tcp_fd = None;
                            self.health.entry.borrow_mut().remote_addr = None;
                            self.update_health_queue_depths();
                        }
                        Err(err) => {
                            self.endpoint_state.borrow_mut().mark_disconnected();
                            self.current_remote_addr = None;
                            self.current_tcp_fd = None;
                            self.health.entry.borrow_mut().remote_addr = None;
                            self.update_health_queue_depths();
                            let err_text = format_error_chain(&err);
                            self.handle_binance_rate_limit(
                                None,
                                None,
                                &err_text,
                                "connect",
                            );
                            warn!(
                                "trade ws client id={} exchange={} url={} failed to connect ({}), retrying in {} ms",
                                self.id,
                                self.exchange,
                                self.url,
                                err_text,
                                backoff_ms
                            );
                        }
                    }
                }
            }
            if self.shutdown {
                break;
            }
            if self.in_rate_limit_cooldown() {
                continue;
            }
            tokio::select! {
                biased;
                _ = self.engine_shutdown.cancelled() => {
                    info!("trade ws client id={} observed trade_engine shutdown during backoff", self.id);
                    self.shutdown = true;
                }
                cmd = self.next_command() => {
                    self.queue_disconnected_command(cmd, "during backoff");
                }
                _ = time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = (backoff_ms * 2).min(30_000);
        }
        info!("trade ws client id={} stopped", self.id);
    }

    async fn event_loop(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        let mut ping_interval = time::interval(Duration::from_millis(self.ping_interval_ms));
        ping_interval.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        let tcp_health_sample_ms = std::env::var("TRADE_ENGINE_TCP_HEALTH_SAMPLE_INTERVAL_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(250)
            .max(1);
        let mut tcp_loss_health = TcpLossHealth::new(TcpLossHealthConfig::from_env());
        {
            let mut health = self.health.entry.borrow_mut();
            health.sample_interval_ms = tcp_health_sample_ms.min(u32::MAX as u64) as u32;
            health.window_ms = tcp_loss_health
                .window_duration()
                .as_millis()
                .min(u32::MAX as u128) as u32;
        }
        let mut tcp_health_interval = time::interval(Duration::from_millis(tcp_health_sample_ms));
        tcp_health_interval.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        tcp_health_interval.tick().await;
        let action_timeout_poll = self
            .hyperliquid_post_timeout
            .min(Duration::from_millis(DEFAULT_MODIFY_ACK_TIMEOUT_MS))
            .min(Duration::from_millis(1_000));
        let mut action_timeout_interval = time::interval(action_timeout_poll);
        action_timeout_interval.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        action_timeout_interval.tick().await;
        let mut planned_reconnect_deadline = self.next_planned_reconnect_deadline();
        self.flush_pending(ws).await?;
        loop {
            let planned_reconnect_sleep_until = planned_reconnect_deadline
                .unwrap_or_else(|| time::Instant::now() + Duration::from_secs(365 * 24 * 60 * 60));
            tokio::select! {
                biased;
                _ = self.engine_shutdown.cancelled() => {
                    info!("trade ws client id={} observed trade_engine shutdown in event loop", self.id);
                    self.shutdown = true;
                    let _ = ws.close(None).await;
                    return Ok(());
                }
                _ = action_timeout_interval.tick(), if matches!(self.exchange, Exchange::Hyperliquid | Exchange::Binance | Exchange::Bitget | Exchange::Gate) || self.use_ltp_backend => {
                    if self.use_ltp_backend {
                        for meta in Self::take_expired_trade_inflight(&mut self.inflight, Instant::now(), Duration::from_secs(10)) {
                            self.publish_ltp_ambiguous(&meta, "action acknowledgement timed out");
                        }
                    } else if self.exchange == Exchange::Hyperliquid {
                        self.expire_hyperliquid_posts(Instant::now());
                    } else {
                        self.expire_modifies(Instant::now());
                    }
                }
                cmd = self.next_command() => {
                    self.handle_command_connected(cmd, ws).await?;
                    if self.shutdown {
                        return Ok(());
                    }
                }
                message = ws.next() => {
                    match message {
                        Some(Ok(msg)) => {
                            self.handle_incoming(ws, msg).await?;
                            self.flush_pending(ws).await?;
                        }
                        Some(Err(err)) => {
                            return Err(anyhow!("websocket errored: {}", format_ws_error(&err)));
                        }
                        None => {
                            return Err(anyhow!("websocket stream ended without close frame"));
                        }
                    }
                }
                _ = ping_interval.tick() => {
                    if self.use_ltp_backend && self.ltp_waiting_pong {
                        return Err(anyhow!("RapidX pong timeout"));
                    }
                    if self.exchange == Exchange::Bitget && self.bitget_waiting_pong {
                        warn!(
                            "trade ws client id={} Bitget ping timeout, reconnecting",
                            self.id
                        );
                        let _ = ws.close(None).await;
                        return Err(anyhow!("bitget ping timeout"));
                    }
                    self.send_ping(ws).await?;
                }
                _ = tcp_health_interval.tick() => {
                    self.eval_tcp_health(&mut tcp_loss_health);
                }
                _ = time::sleep_until(planned_reconnect_sleep_until), if planned_reconnect_deadline.is_some() => {
                    if self.can_planned_reconnect_now()
                        && self.try_begin_proactive_reconnect(std::time::Instant::now())
                    {
                        debug!(
                            "trade ws client id={} exchange={} planned reconnect url={} local_ip={} remote_addr={:?} period_ms={} offset_ms={}",
                            self.id,
                            self.exchange,
                            self.url,
                            self.local_ip,
                            self.current_remote_addr,
                            self.planned_reconnect_period_ms.unwrap_or(0),
                            self.planned_reconnect_offset_ms
                        );
                        let _ = ws.close(None).await;
                        return Ok(());
                    }
                    debug!(
                        "trade ws client id={} exchange={} planned reconnect deferred pending={} pending_query={} inflight={} query_inflight={} waiting_logon={}",
                        self.id,
                        self.exchange,
                        self.pending.len(),
                        self.pending_query.len(),
                        self.inflight.len(),
                        self.query_inflight.len(),
                        self.waiting_for_binance_session_logon()
                    );
                    planned_reconnect_deadline = Some(time::Instant::now() + Duration::from_millis(1_000));
                }
            }

            if self.should_reconnect {
                let already_guarded = self.endpoint_state.borrow().proactive_reconnecting;
                let can_reconnect = self.can_planned_reconnect_now()
                    && (already_guarded
                        || self.try_begin_proactive_reconnect(std::time::Instant::now()));
                if can_reconnect {
                    warn!(
                        "trade ws client id={} reconnecting after guarded trigger",
                        self.id
                    );
                    self.should_reconnect = false;
                    let _ = ws.close(None).await;
                    return Err(anyhow!("reconnecting after guarded trigger"));
                }
            }

            if self.shutdown {
                return Ok(());
            }
        }
    }

    async fn handle_command_connected(
        &mut self,
        cmd: WsCommand,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        match cmd {
            WsCommand::Send(msg) => {
                debug!(
                    "trade ws client id={} received order client_order_id={}",
                    self.id, msg.client_order_id
                );
                self.handle_send(msg, ws).await?;
            }
            WsCommand::SendQuery(msg) => {
                debug!(
                    "trade ws client id={} received query client_query_id={}",
                    self.id, msg.client_query_id
                );
                self.handle_send_query(msg, ws).await?;
            }
            WsCommand::Shutdown => {
                info!("trade ws client id={} received shutdown signal", self.id);
                self.shutdown = true;
                let _ = ws.close(None).await;
            }
        }
        Ok(())
    }

    fn ws_handshake_headers(&self) -> Vec<(String, String)> {
        if self.exchange == Exchange::Gate
            && self.gate_ws_kind == Some(gate_ws::GateWsKind::FuturesUsdt)
        {
            vec![("X-Gate-Size-Decimal".to_string(), "1".to_string())]
        } else {
            Vec::new()
        }
    }

    async fn establish_connection_with(
        local_ip: IpAddr,
        url_str: &str,
        connect_timeout_ms: u64,
        headers: &[(String, String)],
    ) -> Result<(
        WebSocketStream<MaybeTlsStream<TcpStream>>,
        SocketAddr,
        std::os::fd::RawFd,
    )> {
        let url = Url::parse(url_str).with_context(|| "invalid websocket url")?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow!("websocket url missing host"))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| anyhow!("websocket url missing port"))?;

        let target = {
            let mut candidates = lookup_host((host, port))
                .await
                .with_context(|| format!("resolve {}:{}", host, port))?;
            candidates
                .find(|addr| {
                    matches!(
                        (addr, local_ip),
                        (SocketAddr::V4(_), IpAddr::V4(_)) | (SocketAddr::V6(_), IpAddr::V6(_))
                    )
                })
                .ok_or_else(|| anyhow!("no compatible address family for {}", local_ip))?
        };

        let socket = match local_ip {
            IpAddr::V4(ip) => {
                let s = TcpSocket::new_v4()?;
                s.bind((ip, 0).into())
                    .with_context(|| format!("bind local ipv4 {}", ip))?;
                s
            }
            IpAddr::V6(ip) => {
                let s = TcpSocket::new_v6()?;
                s.bind((ip, 0).into())
                    .with_context(|| format!("bind local ipv6 {}", ip))?;
                s
            }
        };
        let _ = socket.set_send_buffer_size(1 << 20);
        let _ = socket.set_recv_buffer_size(1 << 20);

        let connect_timeout = Duration::from_millis(connect_timeout_ms);
        let stream = tokio::time::timeout(connect_timeout, socket.connect(target))
            .await
            .map_err(|_| anyhow!("connect timeout {}", url_str))?
            .with_context(|| format!("connect {}", target))?;
        tune_tcp_stream(&stream, "trade_engine ws", trade_engine_tcp_tuning());
        // 在 TLS/WS 包装前捕获底层 TCP fd，供 TCP_INFO 健康观测使用。
        // 该 fd 在连接存活期间有效；重连时旧连接关闭、新连接会重新捕获。
        let raw_fd = {
            use std::os::fd::AsRawFd;
            stream.as_raw_fd()
        };

        let mut request = url.clone().into_client_request()?;
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .with_context(|| format!("invalid websocket header name {}", name))?;
            let value = HeaderValue::from_str(value)
                .with_context(|| format!("invalid websocket header value for {}", name))?;
            request.headers_mut().insert(name, value);
        }

        let (ws_stream, _resp) = if url.scheme().eq_ignore_ascii_case("wss") {
            let connector = runtime_common::tls::shared_connector()?;
            let tls = connector
                .connect(host, stream)
                .await
                .with_context(|| "tls handshake failed")?;
            client_async(request, MaybeTlsStream::NativeTls(tls))
                .await
                .map_err(|err| anyhow!("websocket handshake (wss): {}", format_ws_error(&err)))?
        } else {
            client_async(request, MaybeTlsStream::Plain(stream))
                .await
                .map_err(|err| anyhow!("websocket handshake (ws): {}", format_ws_error(&err)))?
        };

        Ok((ws_stream, target, raw_fd))
    }

    async fn handle_send(
        &mut self,
        msg: TradeRequestMsg,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        if self.try_internal_terminate_order(&msg, "ws_handle_send") {
            return Ok(());
        }
        if self.reject_expired_hyperliquid_new_order(&msg, "ws_handle_send") {
            return Ok(());
        }
        let limit_reached = if self.exchange == Exchange::Hyperliquid {
            self.hyperliquid_post_limit_reached()
        } else {
            Self::at_inflight_limit(self.pending.len(), self.inflight.len(), self.max_inflight)
        };
        if limit_reached {
            let reason = if self.exchange == Exchange::Hyperliquid {
                self.hyperliquid_post_limit_reason()
            } else {
                format!(
                    "ws inflight limit exceeded (limit={}, pending={}, inflight={})",
                    self.max_inflight,
                    self.pending.len(),
                    self.inflight.len()
                )
            };
            warn!(
                "trade ws client id={} rejecting order {}: {}",
                self.id, msg.client_order_id, reason
            );
            self.notify_rejected(&msg, &reason);
            return Ok(());
        }
        self.pending.push_back(msg);
        self.flush_pending(ws).await
    }

    async fn handle_send_query(
        &mut self,
        msg: QueryRequestMsg,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        if self.query_resp_sink.is_none() {
            return Ok(());
        }
        let limit_reached = if self.exchange == Exchange::Hyperliquid {
            self.hyperliquid_post_limit_reached()
        } else {
            Self::at_inflight_limit(
                self.pending_query.len(),
                self.query_inflight.len(),
                self.max_inflight,
            )
        };
        if limit_reached {
            let reason = if self.exchange == Exchange::Hyperliquid {
                self.hyperliquid_post_limit_reason()
            } else {
                format!(
                    "ws query inflight limit exceeded (limit={}, pending={}, inflight={})",
                    self.max_inflight,
                    self.pending_query.len(),
                    self.query_inflight.len()
                )
            };
            warn!(
                "trade ws client id={} rejecting query {}: {}",
                self.id, msg.client_query_id, reason
            );
            self.notify_query_rejected(&msg);
            return Ok(());
        }
        self.pending_query.push_back(msg);
        self.flush_pending(ws).await
    }

    async fn flush_pending(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        if (self.exchange == Exchange::Binance && self.in_rate_limit_cooldown())
            || self.waiting_for_binance_session_logon()
        {
            return Ok(());
        }
        while let Some(msg) = self.pending.pop_front() {
            if self.try_internal_terminate_order(&msg, "ws_flush_pending") {
                continue;
            }
            if self.reject_expired_hyperliquid_new_order(&msg, "ws_flush_pending") {
                continue;
            }
            if let Err(err) = self.send_one(ws, &msg).await {
                warn!(
                    "trade ws client id={} send failed for order {}: {}",
                    self.id, msg.client_order_id, err
                );
                if !self.use_ltp_backend
                    && !Self::is_native_modify(msg.req_type)
                    && Self::requeue_after_send_failure(self.exchange)
                {
                    self.pending.push_front(msg);
                }
                return Err(err);
            }
        }
        while let Some(msg) = self.pending_query.pop_front() {
            if let Err(err) = self.send_one_query(ws, &msg).await {
                warn!(
                    "trade ws client id={} send failed for query {}: {}",
                    self.id, msg.client_query_id, err
                );
                if !self.use_ltp_backend && Self::requeue_after_send_failure(self.exchange) {
                    self.pending_query.push_front(msg);
                }
                return Err(err);
            }
        }
        Ok(())
    }

    fn try_internal_terminate_order(&self, msg: &TradeRequestMsg, stage: &'static str) -> bool {
        if !msg.req_type.is_new_order() {
            return false;
        }
        let Some(state) =
            take_internal_open_terminate(&self.internal_open_terminates, msg.client_order_id)
        else {
            return false;
        };
        info!(
            "trade ws client id={} internal open terminate hit stage={} exchange={} req_type={:?} client_order_id={} trigger_ts={}",
            self.id,
            stage,
            self.exchange,
            msg.req_type,
            msg.client_order_id,
            state.trigger_ts
        );
        record_internal_open_terminate_summary(&self.internal_open_terminate_summary, msg);
        let _ = self.resp_sink.send(internal_open_terminated_outcome(
            msg.req_type,
            msg.client_order_id,
            self.exchange,
            state,
            stage,
        ));
        true
    }

    fn reject_expired_hyperliquid_new_order(
        &self,
        msg: &TradeRequestMsg,
        stage: &'static str,
    ) -> bool {
        if self.exchange != Exchange::Hyperliquid
            || !hyperliquid_new_order_expired_at(
                msg.req_type,
                msg.create_time,
                get_timestamp_us(),
                self.hyperliquid_new_order_queue_ttl_us,
            )
        {
            return false;
        }
        let reason = format!(
            "Hyperliquid new order expired before send at {stage}: create_time_us={} max_queue_age_us={}",
            msg.create_time, self.hyperliquid_new_order_queue_ttl_us
        );
        warn!(
            "trade ws client id={} rejecting stale Hyperliquid new order client_order_id={}: {}",
            self.id, msg.client_order_id, reason
        );
        self.notify_rejected(msg, &reason);
        true
    }

    async fn send_one(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
        msg: &TradeRequestMsg,
    ) -> Result<()> {
        let transport_id = self.next_transport_id();
        let payload = match self.build_payload(msg, transport_id).await {
            Ok(payload) => payload,
            Err(error) if self.use_ltp_backend => {
                self.notify_rejected(msg, &format!("RapidX request rejected locally: {error:#}"));
                return Ok(());
            }
            Err(error) if Self::is_native_modify(msg.req_type) => {
                self.notify_rejected(msg, &format!("invalid amendment: {error:#}"));
                return Ok(());
            }
            Err(error) if self.exchange == Exchange::Hyperliquid => {
                let body = json!({
                    "transport": "ws",
                    "exchange": "hyperliquid",
                    "code": HYPERLIQUID_LOCAL_REJECTED,
                    "msg": error.to_string(),
                    "endpointId": self.id,
                    "localIp": self.local_ip.to_string(),
                })
                .to_string();
                let _ = self.resp_sink.send(TradeExecOutcome {
                    req_type: msg.req_type,
                    client_order_id: msg.client_order_id,
                    status: 400,
                    body,
                    exchange: self.exchange,
                    order_id: 0,
                    order_status_u8: 0,
                    order_update_time: 0,
                    executed_qty: 0.0,
                    response_price: 0.0,
                });
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if self.exchange == Exchange::Gate {
            debug!(
                "trade ws client id={} exchange={} sending order client_order_id={} transport_id={} payload_bytes={}",
                self.id,
                self.exchange,
                msg.client_order_id,
                transport_id,
                payload.len()
            );
        } else if self.exchange == Exchange::Binance {
            debug!(
                "trade ws client id={} exchange={} sending {} req_type={:?} client_order_id={} transport_id={} payload_bytes={}",
                self.id,
                self.exchange,
                Self::binance_trade_action(msg.req_type),
                msg.req_type,
                msg.client_order_id,
                transport_id,
                payload.len()
            );
        } else if self.exchange == Exchange::Bitget {
            debug!(
                "trade ws client id={} exchange={} sending order req_type={:?} client_order_id={} transport_id={} payload: {}",
                self.id,
                self.exchange,
                msg.req_type,
                msg.client_order_id,
                transport_id,
                payload
            );
        }
        let track_first = self.exchange == Exchange::Hyperliquid
            || self.use_ltp_backend
            || Self::is_native_modify(msg.req_type);
        if track_first {
            self.track_inflight(msg, transport_id);
        }
        ws.send(Message::Text(payload)).await?;
        crate::order_latency::sent(self.logical_exchange, msg);
        if !track_first {
            self.track_inflight(msg, transport_id);
        }
        Ok(())
    }

    async fn send_one_query(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
        msg: &QueryRequestMsg,
    ) -> Result<()> {
        let transport_id = self.next_transport_id();
        let payload = match self.build_query_payload(msg, transport_id) {
            Ok(payload) => payload,
            Err(err) if self.exchange == Exchange::Hyperliquid => {
                warn!(
                    "trade ws client id={} rejected malformed Hyperliquid query req_type={:?} client_query_id={} err={err:#}",
                    self.id, msg.req_type, msg.client_query_id
                );
                self.notify_query_rejected(msg);
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        if self.exchange == Exchange::Gate {
            info!(
                "trade ws client id={} exchange={} sending query client_query_id={} transport_id={} payload: {}",
                self.id, self.exchange, msg.client_query_id, transport_id, payload
            );
        } else if self.exchange == Exchange::Binance {
            info!(
                "trade ws client id={} exchange={} sending {} req_type={:?} client_query_id={} transport_id={} payload_bytes={}",
                self.id,
                self.exchange,
                Self::binance_query_action(msg.req_type),
                msg.req_type,
                msg.client_query_id,
                transport_id,
                payload.len()
            );
        }
        if self.exchange == Exchange::Hyperliquid {
            self.track_inflight_query(msg, transport_id);
            ws.send(Message::Text(payload)).await?;
        } else {
            ws.send(Message::Text(payload)).await?;
            self.track_inflight_query(msg, transport_id);
        }
        Ok(())
    }

    fn binance_trade_action(req_type: TradeRequestType) -> &'static str {
        match req_type {
            TradeRequestType::BinanceWsNewUMOrder | TradeRequestType::BinanceWsNewMarginOrder => {
                "new_order"
            }
            TradeRequestType::BinanceWsCancelUMOrder
            | TradeRequestType::BinanceWsCancelMarginOrder => "cancel_order",
            TradeRequestType::BinanceWsModifyUMOrder => "modify_order",
            _ => "trade_request",
        }
    }

    fn binance_query_action(req_type: QueryRequestType) -> &'static str {
        match req_type {
            QueryRequestType::BinanceWsUMQuery | QueryRequestType::BinanceWsMarginQuery => {
                "order_query"
            }
            _ => "query_request",
        }
    }

    async fn build_payload(&mut self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        if self.use_ltp_backend {
            return self.build_ltp_payload(msg, transport_id);
        }
        match self.exchange {
            Exchange::Bitget => self.build_bitget_payload(msg, transport_id),
            Exchange::Bybit => self.build_bybit_payload(msg, transport_id),
            Exchange::Okex => self.build_okex_payload(msg, transport_id).await,
            Exchange::Gate => self.build_gate_payload(msg, transport_id),
            Exchange::Binance => self.build_binance_payload(msg, transport_id),
            Exchange::Hyperliquid => self
                .hyperliquid_client
                .as_ref()
                .context("missing Hyperliquid trading client")?
                .build_payload(msg, transport_id),
            _ => {
                let params_b64 = BASE64_STANDARD.encode(&msg.params);
                let payload = json!({
                    "transport": "ws",
                    "reqType": msg.req_type as u32,
                    "clientOrderId": msg.client_order_id,
                    "createTime": msg.create_time,
                    "paramsB64": params_b64,
                });
                serde_json::to_string(&payload).with_context(|| "serialize ws payload")
            }
        }
    }

    fn build_bitget_payload(&self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        bitget_ws::build_order_payload(msg, transport_id)
    }

    fn build_ltp_payload(&self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        ltp_ws::build_order_payload(self.logical_exchange, msg, transport_id)
    }

    fn build_query_payload(&self, msg: &QueryRequestMsg, transport_id: i64) -> Result<String> {
        if self.use_ltp_backend {
            return Err(anyhow!(
                "LTP backend query websocket is not implemented for {:?}",
                msg.req_type
            ));
        }
        match self.exchange {
            Exchange::Gate => gate_ws::build_query_payload(msg, transport_id),
            Exchange::Binance => self.build_binance_query_payload(msg, transport_id),
            Exchange::Hyperliquid => self
                .hyperliquid_client
                .as_ref()
                .context("missing Hyperliquid trading client")?
                .build_info_payload(msg, transport_id),
            _ => Err(anyhow!(
                "unsupported query ws payload for exchange {:?}",
                self.exchange
            )),
        }
    }

    fn build_bybit_payload(&self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        let req_id = transport_id.to_string();
        let timestamp_ms = chrono::Utc::now().timestamp_millis();

        match msg.req_type {
            TradeRequestType::BybitNewMarginOrder | TradeRequestType::BybitNewUMOrder => {
                bybit::build_new_ws_json_from_parts(
                    msg.req_type,
                    msg.client_order_id,
                    &msg.params,
                    &req_id,
                    timestamp_ms,
                )
                .ok_or_else(|| {
                    anyhow!(
                        "failed to build bybit ws payload (req_type={:?}, client_order_id={})",
                        msg.req_type,
                        msg.client_order_id
                    )
                })
            }
            TradeRequestType::BybitCancelMarginOrder | TradeRequestType::BybitCancelUMOrder => {
                bybit::build_cancel_ws_json_from_parts(
                    msg.req_type,
                    &msg.params,
                    &req_id,
                    timestamp_ms,
                )
                .ok_or_else(|| {
                    anyhow!(
                        "failed to build bybit ws payload (req_type={:?}, client_order_id={})",
                        msg.req_type,
                        msg.client_order_id
                    )
                })
            }
            _ => Err(anyhow!(
                "failed to build bybit ws payload (req_type={:?}, client_order_id={})",
                msg.req_type,
                msg.client_order_id
            )),
        }
    }

    async fn build_okex_payload(
        &mut self,
        msg: &TradeRequestMsg,
        transport_id: i64,
    ) -> Result<String> {
        let inst_id_code = self.resolve_okex_inst_id_code_for_trade_msg(msg).await?;
        let payload = match msg.req_type {
            TradeRequestType::OkexNewMarginOrder | TradeRequestType::OkexNewUMOrder => {
                okex::build_new_ws_json_from_parts(
                    msg.req_type,
                    &msg.params,
                    inst_id_code,
                    transport_id,
                )
            }
            TradeRequestType::OkexCancelMarginOrder | TradeRequestType::OkexCancelUMOrder => {
                okex::build_cancel_ws_json_from_parts(
                    msg.req_type,
                    msg.client_order_id,
                    &msg.params,
                    inst_id_code,
                    transport_id,
                )
            }
            TradeRequestType::OkexModifyUMOrder => okex::build_modify_ws_json_from_parts(
                msg.req_type,
                &msg.params,
                inst_id_code,
                transport_id,
            ),
            _ => None,
        };

        payload.ok_or_else(|| {
            anyhow!(
                "failed to build okex ws payload (req_type={:?}, client_order_id={})",
                msg.req_type,
                msg.client_order_id
            )
        })
    }

    async fn resolve_okex_inst_id_code_for_trade_msg(
        &mut self,
        msg: &TradeRequestMsg,
    ) -> Result<i64> {
        let inst_type = Self::okex_inst_type_for_req(msg.req_type)?;
        let inst_id = match msg.req_type {
            TradeRequestType::OkexNewMarginOrder | TradeRequestType::OkexNewUMOrder => {
                OkexNewOrderParams::from_bytes(&msg.params)
                    .map(|params| params.symbol)
                    .ok_or_else(|| anyhow!("decode okex new order params failed"))?
            }
            TradeRequestType::OkexCancelMarginOrder | TradeRequestType::OkexCancelUMOrder => {
                OkexCancelOrderParams::from_bytes(&msg.params)
                    .map(|params| params.inst_id)
                    .ok_or_else(|| anyhow!("decode okex cancel order params failed"))?
            }
            TradeRequestType::OkexModifyUMOrder => OkexModifyOrderParams::from_bytes(&msg.params)
                .map(|params| params.inst_id)
                .ok_or_else(|| anyhow!("decode okex modify order params failed"))?,
            _ => {
                return Err(anyhow!(
                    "unsupported okex trade request for instIdCode resolution: {:?}",
                    msg.req_type
                ));
            }
        };

        self.resolve_okex_inst_id_code(inst_type, &inst_id).await
    }

    fn okex_inst_type_for_req(req_type: TradeRequestType) -> Result<&'static str> {
        match req_type {
            TradeRequestType::OkexNewMarginOrder | TradeRequestType::OkexCancelMarginOrder => {
                // acctLv 3/4 cash trading is cross SPOT, including automatic
                // borrowing. MARGIN describes the separate futures-mode path.
                Ok("SPOT")
            }
            TradeRequestType::OkexNewUMOrder
            | TradeRequestType::OkexCancelUMOrder
            | TradeRequestType::OkexModifyUMOrder => Ok("SWAP"),
            _ => Err(anyhow!(
                "unsupported okex request type for instIdCode resolution: {:?}",
                req_type
            )),
        }
    }

    fn okex_inst_cache_key(inst_type: &str, inst_id: &str) -> String {
        format!("{inst_type}:{inst_id}")
    }

    async fn resolve_okex_inst_id_code(
        &mut self,
        inst_type: &'static str,
        inst_id: &str,
    ) -> Result<i64> {
        let cache_key = Self::okex_inst_cache_key(inst_type, inst_id);
        if let Some(code) = self.okex_inst_id_code_cache.get(&cache_key).copied() {
            return Ok(code);
        }

        self.refresh_okex_inst_id_code_cache(inst_type).await?;
        self.okex_inst_id_code_cache
            .get(&cache_key)
            .copied()
            .ok_or_else(|| {
                anyhow!(
                    "okex instIdCode not found after refresh: instType={} instId={}",
                    inst_type,
                    inst_id
                )
            })
    }

    async fn refresh_okex_inst_id_code_cache(&mut self, inst_type: &'static str) -> Result<()> {
        if self.okex_loaded_inst_types.contains(inst_type) {
            return Ok(());
        }

        let client = self
            .okex_http_client
            .get_or_insert_with(runtime_common::rest::client);
        let base = std::env::var("OKX_BASE_URL")
            .unwrap_or_else(|_| crate::okex_query::OKEX_REST_BASE.to_string());
        let url = format!("{base}/api/v5/public/instruments?instType={inst_type}");
        let (status, body) = runtime_common::rest::fetch_complete(client.get(&url))
            .await
            .with_context(|| format!("fetch okex instruments failed: instType={inst_type}"))?;
        if !(200..300).contains(&status) {
            return Err(anyhow!(
                "fetch okex instruments failed: instType={} status={} body={}",
                inst_type,
                status,
                truncate_for_log(&body, 256)
            ));
        }

        let response: OkexInstrumentsResponse = serde_json::from_str(&body)
            .with_context(|| format!("parse okex instruments failed: instType={inst_type}"))?;
        if response.code != "0" {
            return Err(anyhow!(
                "okex instruments api error: instType={} code={} msg={}",
                inst_type,
                response.code,
                response.msg
            ));
        }

        let mut loaded = 0usize;
        for inst in response.data {
            let Some(inst_id_code) = Self::parse_okex_inst_id_code_value(&inst.inst_id_code) else {
                continue;
            };
            let cache_key = Self::okex_inst_cache_key(inst_type, &inst.inst_id);
            self.okex_inst_id_code_cache.insert(cache_key, inst_id_code);
            loaded += 1;
        }

        if loaded == 0 {
            return Err(anyhow!(
                "okex instruments response did not include any instIdCode values: instType={}",
                inst_type
            ));
        }

        self.okex_loaded_inst_types.insert(inst_type);
        info!(
            "trade ws client id={} loaded okex instIdCode cache: instType={} entries={}",
            self.id, inst_type, loaded
        );
        Ok(())
    }

    fn parse_okex_inst_id_code_value(value: &Value) -> Option<i64> {
        if let Some(n) = value.as_i64() {
            return Some(n);
        }
        if let Some(n) = value.as_u64() {
            return i64::try_from(n).ok();
        }
        value.as_str()?.parse::<i64>().ok()
    }

    fn build_gate_payload(&self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        gate_ws::build_api_payload(msg, transport_id)
    }

    fn build_binance_payload(&self, msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
        let creds = self
            .binance_creds
            .as_ref()
            .ok_or_else(|| anyhow!("missing binance ws credentials"))?;
        let signer = self
            .binance_ws_signer
            .as_ref()
            .ok_or_else(|| anyhow!("missing binance ws signer"))?;
        binance_ws::build_order_payload(msg, transport_id, creds.key.trim(), signer)
    }

    fn build_binance_query_payload(
        &self,
        msg: &QueryRequestMsg,
        transport_id: i64,
    ) -> Result<String> {
        let creds = self
            .binance_creds
            .as_ref()
            .ok_or_else(|| anyhow!("missing binance ws credentials"))?;
        let signer = self
            .binance_ws_signer
            .as_ref()
            .ok_or_else(|| anyhow!("missing binance ws signer"))?;
        binance_ws::build_query_payload(msg, transport_id, creds.key.trim(), signer)
    }

    fn next_transport_id(&mut self) -> i64 {
        let id = self.next_binance_transport_id;
        self.next_binance_transport_id = self.next_binance_transport_id.saturating_add(1);
        id
    }

    fn track_inflight(&mut self, msg: &TradeRequestMsg, transport_id: i64) {
        let flags = Self::inflight_request_flags(msg);
        self.inflight.insert(
            transport_id,
            TradeInflightMeta {
                req_type: msg.req_type,
                client_order_id: msg.client_order_id,
                ws_open_update_enabled: flags.ws_open_update_enabled,
                sent_at: Instant::now(),
            },
        );
    }

    fn inflight_request_flags(msg: &TradeRequestMsg) -> InflightRequestFlags {
        match msg.req_type {
            TradeRequestType::BinanceWsNewUMOrder | TradeRequestType::BinanceNewUMOrder => {
                let Some(params) = BinanceNewOrderParamsRef::from_bytes(&msg.params) else {
                    return InflightRequestFlags::default();
                };
                InflightRequestFlags {
                    ws_open_update_enabled: params.order_type.is_limit(),
                }
            }
            TradeRequestType::BinanceWsNewMarginOrder
            | TradeRequestType::BinanceNewMarginOrder
            | TradeRequestType::BinanceLtpNewSpotOrder => InflightRequestFlags {
                ws_open_update_enabled: BinanceNewOrderParamsRef::from_bytes(&msg.params)
                    .map(|params| params.ws_margin_limit_maker && params.order_type.is_limit())
                    .or_else(|| {
                        std::str::from_utf8(&msg.params)
                            .ok()
                            .map(|raw| raw.contains("price=") && !raw.contains("timeInForce="))
                    })
                    .unwrap_or(false),
            },
            _ => InflightRequestFlags {
                ws_open_update_enabled: Self::ws_open_update_enabled_for_request(msg),
            },
        }
    }

    fn is_supported_ws_open_update_req_type(req_type: TradeRequestType) -> bool {
        matches!(
            req_type,
            TradeRequestType::BinanceWsNewUMOrder
                | TradeRequestType::BinanceWsNewMarginOrder
                | TradeRequestType::BinanceNewUMOrder
                | TradeRequestType::BinanceNewMarginOrder
                | TradeRequestType::BinanceLtpNewSpotOrder
                | TradeRequestType::BybitNewMarginOrder
                | TradeRequestType::BybitNewUMOrder
                | TradeRequestType::OkexNewMarginOrder
                | TradeRequestType::OkexNewUMOrder
                | TradeRequestType::GateUnifiedNewOrder
                | TradeRequestType::GateFuturesNewOrder
        )
    }

    fn ws_open_update_enabled_for_request(msg: &TradeRequestMsg) -> bool {
        match msg.req_type {
            TradeRequestType::BinanceWsNewUMOrder | TradeRequestType::BinanceNewUMOrder => {
                BinanceNewOrderParamsRef::from_bytes(&msg.params)
                    .map(|params| params.order_type.is_limit())
                    .or_else(|| {
                        std::str::from_utf8(&msg.params)
                            .ok()
                            .map(|raw| raw.contains("timeInForce=GTX"))
                    })
                    .unwrap_or(false)
            }
            TradeRequestType::BinanceWsNewMarginOrder
            | TradeRequestType::BinanceNewMarginOrder
            | TradeRequestType::BinanceLtpNewSpotOrder => {
                BinanceNewOrderParamsRef::from_bytes(&msg.params)
                    .map(|params| params.ws_margin_limit_maker && params.order_type.is_limit())
                    .or_else(|| {
                        std::str::from_utf8(&msg.params)
                            .ok()
                            .map(|raw| raw.contains("price=") && !raw.contains("timeInForce="))
                    })
                    .unwrap_or(false)
            }
            TradeRequestType::BybitNewMarginOrder | TradeRequestType::BybitNewUMOrder => {
                bybit::BybitNewOrderParams::ref_from_bytes(&msg.params)
                    .map(|params| params.order_type.is_limit() && params.price_qv.get_count() > 0)
                    .unwrap_or(false)
            }
            TradeRequestType::OkexNewMarginOrder | TradeRequestType::OkexNewUMOrder => {
                OkexNewOrderParams::from_bytes(&msg.params)
                    .map(|params| {
                        matches!(
                            params.order_type,
                            crate::okex::OkexOrderType::PostOnly
                                | crate::okex::OkexOrderType::MmpAndPostOnly
                        )
                    })
                    .unwrap_or(false)
            }
            TradeRequestType::GateUnifiedNewOrder | TradeRequestType::GateFuturesNewOrder => {
                GateNewOrderParamsRef::from_bytes(&msg.params)
                    .map(|params| params.order_type.is_limit())
                    .unwrap_or(false)
            }
            TradeRequestType::BitgetNewMarginOrder
            | TradeRequestType::BitgetNewUMOrder
            | TradeRequestType::BitgetNewSpotOrder
            | TradeRequestType::BitgetNewCoinFuturesOrder => {
                BitgetNewOrderParamsRef::from_bytes(&msg.params)
                    .map(|params| params.order_type.is_limit())
                    .unwrap_or(false)
            }
            _ => false,
        }
    }

    fn should_publish_ws_open_update(
        req_type: TradeRequestType,
        status: u16,
        ws_open_update_enabled: bool,
    ) -> bool {
        if !Self::is_supported_ws_open_update_req_type(req_type) {
            return true;
        }
        if !(200..300).contains(&(status as u32)) {
            return true;
        }
        ws_open_update_enabled
    }

    fn track_inflight_query(&mut self, msg: &QueryRequestMsg, transport_id: i64) {
        self.query_inflight.insert(
            transport_id,
            QueryInflightMeta {
                req_type: msg.req_type,
                client_query_id: msg.client_query_id,
                sent_at: Instant::now(),
            },
        );
    }

    fn take_query_inflight_by_transport_id(
        query_inflight: &mut FastHashMap<i64, QueryInflightMeta>,
        transport_id: i64,
    ) -> Option<QueryInflightMeta> {
        (transport_id > 0)
            .then(|| query_inflight.remove(&transport_id))
            .flatten()
    }

    fn drain_query_inflight(
        query_inflight: &mut FastHashMap<i64, QueryInflightMeta>,
    ) -> Vec<QueryInflightMeta> {
        query_inflight.drain().map(|(_, meta)| meta).collect()
    }

    fn take_expired_query_inflight(
        query_inflight: &mut FastHashMap<i64, QueryInflightMeta>,
        now: Instant,
        timeout: Duration,
    ) -> Vec<QueryInflightMeta> {
        let expired_ids: Vec<_> = query_inflight
            .iter()
            .filter_map(|(transport_id, meta)| {
                (now.saturating_duration_since(meta.sent_at) >= timeout).then_some(*transport_id)
            })
            .collect();
        expired_ids
            .into_iter()
            .filter_map(|transport_id| query_inflight.remove(&transport_id))
            .collect()
    }

    fn resolve_gate_query_identity(
        query_inflight: &mut FastHashMap<i64, QueryInflightMeta>,
        default_req_type: QueryRequestType,
        transport_id: i64,
    ) -> (QueryRequestType, i64) {
        if transport_id > 0 {
            if let Some(meta) = query_inflight.remove(&transport_id) {
                return (meta.req_type, meta.client_query_id);
            }
            return (default_req_type, transport_id);
        }
        (default_req_type, 0)
    }

    fn take_trade_inflight_by_transport_id(
        &mut self,
        transport_id: i64,
    ) -> Option<TradeInflightMeta> {
        if transport_id <= 0 {
            return None;
        }
        self.inflight.remove(&transport_id)
    }

    fn at_inflight_limit(pending_len: usize, inflight_len: usize, max_inflight: usize) -> bool {
        pending_len.saturating_add(inflight_len) >= max_inflight
    }

    fn hyperliquid_post_count(
        pending_actions: usize,
        inflight_actions: usize,
        pending_queries: usize,
        inflight_queries: usize,
    ) -> usize {
        pending_actions
            .saturating_add(inflight_actions)
            .saturating_add(pending_queries)
            .saturating_add(inflight_queries)
    }

    fn at_hyperliquid_post_limit(
        pending_actions: usize,
        inflight_actions: usize,
        pending_queries: usize,
        inflight_queries: usize,
        max_inflight: usize,
    ) -> bool {
        Self::hyperliquid_post_count(
            pending_actions,
            inflight_actions,
            pending_queries,
            inflight_queries,
        ) >= max_inflight
    }

    fn hyperliquid_post_limit_reached(&self) -> bool {
        Self::at_hyperliquid_post_limit(
            self.pending.len(),
            self.inflight.len(),
            self.pending_query.len(),
            self.query_inflight.len(),
            self.max_inflight,
        )
    }

    fn hyperliquid_post_limit_reason(&self) -> String {
        format!(
            "Hyperliquid combined WS post limit exceeded (per_connection_limit={}, pending_actions={}, inflight_actions={}, pending_queries={}, inflight_queries={})",
            self.max_inflight,
            self.pending.len(),
            self.inflight.len(),
            self.pending_query.len(),
            self.query_inflight.len()
        )
    }

    fn requeue_after_send_failure(exchange: Exchange) -> bool {
        exchange != Exchange::Hyperliquid
    }

    fn drain_trade_inflight(
        inflight: &mut FastHashMap<i64, TradeInflightMeta>,
    ) -> Vec<TradeInflightMeta> {
        inflight.drain().map(|(_, meta)| meta).collect()
    }

    fn take_expired_trade_inflight(
        inflight: &mut FastHashMap<i64, TradeInflightMeta>,
        now: Instant,
        timeout: Duration,
    ) -> Vec<TradeInflightMeta> {
        let expired_ids: Vec<_> = inflight
            .iter()
            .filter_map(|(transport_id, meta)| {
                (now.saturating_duration_since(meta.sent_at) >= timeout).then_some(*transport_id)
            })
            .collect();
        expired_ids
            .into_iter()
            .filter_map(|transport_id| inflight.remove(&transport_id))
            .collect()
    }

    fn is_native_modify(req: TradeRequestType) -> bool {
        matches!(
            req,
            TradeRequestType::BinanceWsModifyUMOrder
                | TradeRequestType::GateFuturesModifyOrder
                | TradeRequestType::BitgetModifyUMOrder
        )
    }

    fn take_expired_modify_inflight(
        inflight: &mut FastHashMap<i64, TradeInflightMeta>,
        now: Instant,
        timeout: Duration,
    ) -> Vec<TradeInflightMeta> {
        let expired_ids: Vec<_> = inflight
            .iter()
            .filter_map(|(transport_id, meta)| {
                (Self::is_native_modify(meta.req_type)
                    && now.saturating_duration_since(meta.sent_at) >= timeout)
                    .then_some(*transport_id)
            })
            .collect();
        expired_ids
            .into_iter()
            .filter_map(|transport_id| inflight.remove(&transport_id))
            .collect()
    }

    fn take_all_modify_inflight(
        inflight: &mut FastHashMap<i64, TradeInflightMeta>,
    ) -> Vec<TradeInflightMeta> {
        let transport_ids: Vec<_> = inflight
            .iter()
            .filter_map(|(transport_id, meta)| {
                Self::is_native_modify(meta.req_type).then_some(*transport_id)
            })
            .collect();
        transport_ids
            .into_iter()
            .filter_map(|transport_id| inflight.remove(&transport_id))
            .collect()
    }

    fn hyperliquid_action_tail(
        req_type: TradeRequestType,
        resp: &hyperliquid_ws::HyperliquidActionOutcome,
    ) -> Result<HyperliquidActionTail> {
        if !(200..300).contains(&(resp.status as u32)) {
            return Ok(HyperliquidActionTail::default());
        }
        if req_type.is_new_order() && resp.order_id <= 0 {
            return Err(anyhow!(
                "successful Hyperliquid new-order acknowledgement lacks a positive oid"
            ));
        }
        Ok(HyperliquidActionTail {
            order_id: resp.order_id,
            ..HyperliquidActionTail::default()
        })
    }

    fn hyperliquid_ambiguous_outcome(
        exchange: Exchange,
        endpoint_id: usize,
        local_ip: IpAddr,
        meta: &TradeInflightMeta,
        reason: &str,
    ) -> TradeExecOutcome {
        let body = json!({
            "transport": "ws",
            "exchange": "hyperliquid",
            "state": "ambiguous",
            "requiresQuery": true,
            "code": HYPERLIQUID_ACTION_AMBIGUOUS,
            "msg": reason,
            "endpointId": endpoint_id,
            "localIp": local_ip.to_string(),
        })
        .to_string();
        TradeExecOutcome {
            req_type: meta.req_type,
            client_order_id: meta.client_order_id,
            status: 503,
            body,
            exchange,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
        }
    }

    fn take_trade_inflight_by_client_order_id(
        &mut self,
        client_order_id: i64,
    ) -> Option<TradeInflightMeta> {
        if client_order_id <= 0 {
            return None;
        }
        let transport_id = self.inflight.iter().find_map(|(transport_id, meta)| {
            (meta.client_order_id == client_order_id && !Self::is_native_modify(meta.req_type))
                .then_some(*transport_id)
        })?;
        self.inflight.remove(&transport_id)
    }

    fn take_trade_inflight(
        &mut self,
        transport_id: Option<i64>,
        client_order_id: Option<i64>,
    ) -> Option<TradeInflightMeta> {
        transport_id
            .and_then(|id| self.take_trade_inflight_by_transport_id(id))
            .or_else(|| {
                client_order_id
                    .and_then(|client_id| self.take_trade_inflight_by_client_order_id(client_id))
            })
    }

    // An amend and a cancel share a client ID. A late packet must not consume
    // a different action's acknowledgement, even after the original timed out.
    fn take_venue_response(
        inflight: &mut FastHashMap<i64, TradeInflightMeta>,
        transport: Option<i64>,
        client: Option<i64>,
        amend: Option<bool>,
    ) -> Option<TradeInflightMeta> {
        let id = match transport.filter(|id| *id > 0 && inflight.contains_key(id)) {
            Some(id) => id,
            // Preserve client-ID correlation for ordinary orders. An
            // amendment always needs its own matching transport ID.
            None if amend == Some(false) => {
                let cid = client.filter(|id| *id > 0)?;
                let mut possible = inflight.iter().filter_map(|(&key, meta)| {
                    (meta.client_order_id == cid && !Self::is_native_modify(meta.req_type))
                        .then_some(key)
                });
                let first = possible.next()?;
                if possible.next().is_some() {
                    return None;
                }
                first
            }
            None => return None,
        };
        let meta = inflight.get(&id)?;
        if amend.is_some_and(|flag| flag != Self::is_native_modify(meta.req_type))
            || client.is_some_and(|c| c != meta.client_order_id)
        {
            return None;
        }
        inflight.remove(&id)
    }

    fn warn_uncorrelated_trade_payload(&self, payload: &str) {
        warn!(
            "trade ws client id={} exchange={:?} dropping uncorrelated payload: {}",
            self.id,
            self.exchange,
            truncate_for_log(&payload.replace(['\r', '\n'], " "), 512)
        );
    }

    fn warn_uncorrelated_binary_payload(&self, len: usize) {
        warn!(
            "trade ws client id={} exchange={:?} dropping uncorrelated non-utf8 payload: {} bytes",
            self.id, self.exchange, len
        );
    }

    fn notify_rejected(&self, msg: &TradeRequestMsg, reason: &str) {
        let body = json!({
            "transport": "ws",
            "state": "rejected",
            "reason": reason,
            "clientOrderId": msg.client_order_id,
            "endpointId": self.id,
            "localIp": self.local_ip.to_string(),
        })
        .to_string();
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type: msg.req_type,
            client_order_id: msg.client_order_id,
            status: 429,
            body,
            exchange: self.exchange,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
        });
    }

    fn notify_query_rejected(&self, msg: &QueryRequestMsg) {
        self.publish_query_error(msg.req_type, msg.client_query_id);
    }

    fn publish_hyperliquid_ambiguous(&self, meta: &TradeInflightMeta, reason: &str) {
        let _ = self.resp_sink.send(Self::hyperliquid_ambiguous_outcome(
            self.exchange,
            self.id,
            self.local_ip,
            meta,
            reason,
        ));
    }

    fn expire_hyperliquid_posts(&mut self, now: Instant) {
        if self.exchange != Exchange::Hyperliquid {
            return;
        }

        let expired_actions = Self::take_expired_trade_inflight(
            &mut self.inflight,
            now,
            self.hyperliquid_post_timeout,
        );
        if !expired_actions.is_empty() {
            warn!(
                "trade ws client id={} marking {} Hyperliquid actions ambiguous after post response timeout {:?}; actions will not be replayed",
                self.id,
                expired_actions.len(),
                self.hyperliquid_post_timeout
            );
            for meta in expired_actions {
                self.publish_hyperliquid_ambiguous(
                    &meta,
                    "Hyperliquid WS action response timed out; orderStatus query required",
                );
            }
        }

        let expired_queries = Self::take_expired_query_inflight(
            &mut self.query_inflight,
            now,
            self.hyperliquid_post_timeout,
        );
        if !expired_queries.is_empty() {
            warn!(
                "trade ws client id={} failing {} Hyperliquid queries after post response timeout {:?}",
                self.id,
                expired_queries.len(),
                self.hyperliquid_post_timeout
            );
            for meta in expired_queries {
                self.publish_query_error(meta.req_type, meta.client_query_id);
            }
        }

        self.update_health_queue_depths();
    }

    fn fail_hyperliquid_trades_after_disconnect(&mut self) {
        if self.exchange != Exchange::Hyperliquid || self.inflight.is_empty() {
            return;
        }
        let failed = Self::drain_trade_inflight(&mut self.inflight);
        warn!(
            "trade ws client id={} marking {} Hyperliquid actions ambiguous after disconnect; actions will not be replayed",
            self.id,
            failed.len()
        );
        for meta in failed {
            self.publish_hyperliquid_ambiguous(
                &meta,
                "Hyperliquid WS disconnected after action send; orderStatus query required",
            );
        }
    }

    fn modify_ambiguous_outcome(
        exchange: Exchange,
        endpoint_id: usize,
        local_ip: IpAddr,
        meta: &TradeInflightMeta,
        reason: &str,
    ) -> TradeExecOutcome {
        TradeExecOutcome {
            req_type: meta.req_type,
            client_order_id: meta.client_order_id,
            status: 503,
            body: json!({
                "transport": "ws",
                "exchange": exchange.as_str(),
                "state": "ambiguous",
                "requiresQuery": true,
                "code": order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
                "msg": reason,
                "endpointId": endpoint_id,
                "localIp": local_ip.to_string(),
            })
            .to_string(),
            exchange,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
        }
    }

    fn publish_modify_ambiguous(&self, meta: &TradeInflightMeta, reason: &str) {
        let _ = self.resp_sink.send(Self::modify_ambiguous_outcome(
            self.exchange,
            self.id,
            self.local_ip,
            meta,
            reason,
        ));
    }

    fn expire_modifies(&mut self, now: Instant) {
        let expired = Self::take_expired_modify_inflight(
            &mut self.inflight,
            now,
            Duration::from_millis(DEFAULT_MODIFY_ACK_TIMEOUT_MS),
        );
        if expired.is_empty() {
            return;
        }
        warn!(
            "trade ws client id={} marking {} modify actions ambiguous after ACK timeout",
            self.id,
            expired.len()
        );
        for meta in expired {
            self.publish_modify_ambiguous(
                &meta,
                "Modify acknowledgement timed out; order query required",
            );
        }
        self.update_health_queue_depths();
    }

    fn fail_modifies_after_disconnect(&mut self) {
        if self.use_ltp_backend || self.inflight.is_empty() {
            return;
        }
        let failed = Self::take_all_modify_inflight(&mut self.inflight);
        if failed.is_empty() {
            return;
        }
        warn!(
            "trade ws client id={} marking {} modify actions ambiguous after disconnect",
            self.id,
            failed.len()
        );
        for meta in failed {
            self.publish_modify_ambiguous(
                &meta,
                "WS disconnected after modify send; order query required",
            );
        }
    }

    fn fail_hyperliquid_queries_after_disconnect(&mut self) {
        if self.exchange != Exchange::Hyperliquid || self.query_inflight.is_empty() {
            return;
        }
        let failed = Self::drain_query_inflight(&mut self.query_inflight);
        warn!(
            "trade ws client id={} failing {} Hyperliquid queries after disconnect",
            self.id,
            failed.len()
        );
        for meta in failed {
            self.publish_query_error(meta.req_type, meta.client_query_id);
        }
    }

    async fn handle_incoming(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
        msg: Message,
    ) -> Result<()> {
        match msg {
            Message::Text(text) => {
                self.process_incoming_payload(&text);
                if self.exchange == Exchange::Binance && self.in_rate_limit_cooldown() {
                    let _ = ws.close(None).await;
                    return Err(anyhow!("binance ws endpoint cooling down after rate limit"));
                }
            }
            Message::Binary(bin) => match std::str::from_utf8(&bin) {
                Ok(text) => {
                    self.process_incoming_payload(text);
                    if self.exchange == Exchange::Binance && self.in_rate_limit_cooldown() {
                        let _ = ws.close(None).await;
                        return Err(anyhow!("binance ws endpoint cooling down after rate limit"));
                    }
                }
                Err(_) => {
                    self.warn_uncorrelated_binary_payload(bin.len());
                }
            },
            Message::Ping(data) => {
                debug!("trade ws client id={} received ping", self.id);
                ws.send(Message::Pong(data)).await?;
            }
            Message::Pong(_) => {
                debug!("trade ws client id={} received pong", self.id);
            }
            Message::Close(frame) => {
                return Err(anyhow!("{}", format_close_frame(frame.as_ref())));
            }
            Message::Frame(_) => {}
        }
        Ok(())
    }

    fn process_incoming_payload(&mut self, payload: &str) {
        if self.use_ltp_backend {
            if ltp_ws::is_text_pong(payload) {
                self.ltp_waiting_pong = false;
                debug!("trade ws client id={} LTP received pong", self.id);
                return;
            }
            self.handle_ltp_payload(payload);
            return;
        }

        if self.exchange == Exchange::Hyperliquid {
            if hyperliquid_ws::is_pong(payload) {
                debug!("trade ws client id={} Hyperliquid received pong", self.id);
                return;
            }
            if let Some(transport_id) = hyperliquid_ws::post_response_id(payload) {
                if let Some(meta) = Self::take_query_inflight_by_transport_id(
                    &mut self.query_inflight,
                    transport_id,
                ) {
                    let Some(resp) = hyperliquid_ws::parse_info_response(payload) else {
                        warn!(
                            "trade ws client id={} Hyperliquid malformed info response req_type={:?} client_query_id={} transport_id={}",
                            self.id, meta.req_type, meta.client_query_id, transport_id
                        );
                        self.publish_query_error(meta.req_type, meta.client_query_id);
                        return;
                    };
                    self.publish_hyperliquid_query_response(meta, &resp);
                    return;
                }
                let Some(meta) = self.take_trade_inflight_by_transport_id(transport_id) else {
                    self.warn_uncorrelated_trade_payload(payload);
                    return;
                };
                let Some(resp) = hyperliquid_ws::parse_action_response(payload, meta.req_type)
                else {
                    warn!(
                        "trade ws client id={} Hyperliquid malformed correlated action response req_type={:?} client_order_id={} transport_id={}",
                        self.id, meta.req_type, meta.client_order_id, transport_id
                    );
                    self.publish_hyperliquid_ambiguous(
                        &meta,
                        "malformed correlated Hyperliquid action response; orderStatus query required",
                    );
                    return;
                };
                self.publish_hyperliquid_ws_response(meta.client_order_id, meta.req_type, &resp);
                return;
            }
        }

        if self.exchange == Exchange::Bitget {
            if is_bitget_pong_response(payload) {
                self.bitget_waiting_pong = false;
                debug!("trade ws client id={} Bitget received pong", self.id);
                return;
            }
            if let Some(resp) = bitget_ws::BitgetWsOrderResponse::from_json_str(payload) {
                let amend =
                    (!resp.topic.is_empty()).then_some(resp.topic == bitget_ws::MODIFY_ORDER);
                let meta = Self::take_venue_response(
                    &mut self.inflight,
                    Some(resp.id),
                    resp.client_order_id(),
                    amend,
                );
                let Some(meta) = meta else {
                    self.warn_uncorrelated_trade_payload(payload);
                    return;
                };
                let client_order_id = resp.client_order_id().unwrap_or(meta.client_order_id);
                if resp.is_cancel() {
                    // Bitget cancel-order success lacks sufficient order-state detail; rely on
                    // account stream for terminal state reconciliation and only keep error payloads.
                    if !resp.is_success() {
                        self.publish_bitget_ws_response(
                            client_order_id,
                            meta.req_type,
                            meta.ws_open_update_enabled,
                            &resp,
                        );
                    }
                    return;
                }
                self.publish_bitget_ws_response(
                    client_order_id,
                    meta.req_type,
                    meta.ws_open_update_enabled,
                    &resp,
                );
                return;
            }
            if let Some((event, code, msg, success)) = parse_bitget_control_event(payload) {
                if event.eq_ignore_ascii_case("login") {
                    if success {
                        info!("trade ws client id={} Bitget login successful", self.id);
                    } else {
                        warn!(
                            "trade ws client id={} Bitget login failed: event={} code={} msg={} payload={}",
                            self.id, event, code, msg, payload
                        );
                    }
                } else if !success && (!code.is_empty() || !msg.is_empty()) {
                    warn!(
                        "trade ws client id={} Bitget control event failed: event={} code={} msg={} payload={}",
                        self.id, event, code, msg, payload
                    );
                } else {
                    debug!(
                        "trade ws client id={} Bitget control event: {}",
                        self.id, payload
                    );
                }
                return;
            }
        }

        if self.exchange == Exchange::Bybit {
            if is_bybit_pong_response(payload) {
                self.bybit_waiting_pong = false;
                return;
            }

            if let Some(success) = parse_bybit_auth_response(payload) {
                self.bybit_waiting_auth = false;
                if success {
                    info!(
                        "trade ws client id={} Bybit auth successful: {}",
                        self.id, payload
                    );
                } else {
                    warn!(
                        "trade ws client id={} Bybit auth failed: {}",
                        self.id, payload
                    );
                }
                return;
            }
        }

        // 处理 OKEx 的 notice 消息（服务升级通知等）
        if self.exchange == Exchange::Okex {
            if let Ok(json_val) = serde_json::from_str::<Value>(payload) {
                if let Some(event) = json_val.get("event").and_then(|v| v.as_str()) {
                    // OKX will send control-plane events (login/subscribe/error/notice) with no clOrdId.
                    // Those should not be forwarded into the trade response stream (otherwise they look like
                    // "order responses" with client_order_id=0).
                    if event.eq_ignore_ascii_case("notice") {
                        let code = json_val
                            .get("code")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        let msg = json_val
                            .get("msg")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        warn!(
                            "trade ws client id={} received OKEx notice: code={}, msg={}",
                            self.id, code, msg
                        );
                        // code=64008 表示服务升级，需要重连
                        if code == "64008" {
                            warn!(
                                "trade ws client id={} service upgrade notice, will reconnect",
                                self.id
                            );
                            self.should_reconnect = true; // 标记需要重连
                        }
                        return;
                    }
                    // 处理登录响应
                    if event.eq_ignore_ascii_case("login") {
                        let code = json_val
                            .get("code")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        if code == "0" {
                            info!("trade ws client id={} OKEx login successful", self.id);
                        } else {
                            let msg = json_val
                                .get("msg")
                                .and_then(|v| v.as_str())
                                .unwrap_or_default();
                            let now_s = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0);
                            let now_ms = chrono::Utc::now().timestamp_millis();
                            warn!(
                                "trade ws client id={} OKEx login failed: code={}, msg={} okx_ts={:?} local_unix_s={} local_unix_ms={}",
                                self.id,
                                code,
                                msg,
                                self.last_okex_login_ts.as_deref(),
                                now_s,
                                now_ms
                            );
                        }
                        return;
                    }

                    if event.eq_ignore_ascii_case("error") {
                        let code = json_val
                            .get("code")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        let msg = json_val
                            .get("msg")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        let now_s = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0);
                        let now_ms = chrono::Utc::now().timestamp_millis();
                        warn!(
                            "trade ws client id={} OKEx error event: code={}, msg={} okx_ts={:?} local_unix_s={} local_unix_ms={}",
                            self.id,
                            code,
                            msg,
                            self.last_okex_login_ts.as_deref(),
                            now_s,
                            now_ms
                        );
                        if code == "60006" {
                            warn!(
                                "trade ws client id={} OKEx reports timestamp expired; check system clock/NTP",
                                self.id
                            );
                        }

                        // 从 error 事件中提取 transport_id，并回查业务 client_order_id
                        let transport_id = json_val
                            .get("id")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or(0);

                        if transport_id > 0 {
                            // 解析错误码
                            let error_code = code.parse::<i32>().unwrap_or(0);
                            let Some(meta) = self.take_trade_inflight_by_transport_id(transport_id)
                            else {
                                self.warn_uncorrelated_trade_payload(payload);
                                return;
                            };

                            // 发送错误响应
                            let outcome = TradeExecOutcome {
                                req_type: meta.req_type,
                                exchange: self.exchange,
                                client_order_id: meta.client_order_id,
                                status: 400, // Bad Request
                                body: msg.to_string(),
                                order_id: 0,
                                order_status_u8: 0,
                                order_update_time: 0,
                                executed_qty: 0.0,
                                response_price: 0.0,
                            };

                            let _ = self.resp_sink.send(outcome);
                            info!(
                                "trade ws client id={} sent error response to strategy: client_order_id={} error_code={}",
                                self.id, meta.client_order_id, error_code
                            );
                        }

                        return;
                    }

                    debug!(
                        "trade ws client id={} OKEx event ignored: event={}",
                        self.id, event
                    );
                    return;
                }
            }
        }

        if self.exchange == Exchange::Gate && self.handle_gate_payload(payload) {
            return;
        }

        if self.exchange == Exchange::Binance && self.handle_binance_payload(payload) {
            return;
        }

        if self.exchange == Exchange::Bybit {
            if let Some(resp) = BybitWsOrderResponse::from_json_str(payload) {
                let Some(meta) =
                    self.take_trade_inflight(resp.transport_id(), resp.client_order_id())
                else {
                    self.warn_uncorrelated_trade_payload(payload);
                    return;
                };
                let client_order_id = resp.client_order_id().unwrap_or(meta.client_order_id);
                if resp.order_link_id.is_empty() {
                    if resp.ret_code == 0 {
                        warn!(
                            "trade ws client id={} bybit response missing orderLinkId: req_type={:?} req_id={} client_order_id={} ret_code={} ret_msg={}",
                            self.id,
                            meta.req_type,
                            resp.req_id,
                            client_order_id,
                            resp.ret_code,
                            resp.ret_msg
                        );
                    } else {
                        debug!(
                            "trade ws client id={} bybit error response missing orderLinkId: req_type={:?} req_id={} client_order_id={} ret_code={} ret_msg={}",
                            self.id,
                            meta.req_type,
                            resp.req_id,
                            client_order_id,
                            resp.ret_code,
                            resp.ret_msg
                        );
                    }
                }
                self.publish_bybit_ws_response(
                    client_order_id,
                    meta.req_type,
                    meta.ws_open_update_enabled,
                    &resp,
                );
                return;
            }
        }

        if self.exchange == Exchange::Okex {
            if let Some(resp) = OkexWsOrderResponse::from_json_str(payload) {
                let Some(meta) = self.take_trade_inflight(Some(resp.id), resp.client_order_id())
                else {
                    self.warn_uncorrelated_trade_payload(payload);
                    return;
                };
                let client_order_id = resp.client_order_id().unwrap_or(meta.client_order_id);
                self.publish_okex_ws_response(
                    client_order_id,
                    meta.req_type,
                    meta.ws_open_update_enabled,
                    &resp,
                );
                return;
            }
        }
        if let Some((req_type, client_order_id)) = self.extract_correlated(payload) {
            self.publish_generic_response(client_order_id, req_type, payload.to_string(), false);
        } else {
            self.warn_uncorrelated_trade_payload(payload);
        }
    }

    async fn await_ltp_login(ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> Result<()> {
        loop {
            let message = ws
                .next()
                .await
                .context("RapidX disconnected during login")??;
            let payload = match message {
                Message::Text(text) => text,
                Message::Binary(bytes) => String::from_utf8(bytes).context("RapidX login UTF-8")?,
                Message::Ping(bytes) => {
                    ws.send(Message::Pong(bytes)).await?;
                    continue;
                }
                Message::Pong(_) => continue,
                Message::Close(_) => return Err(anyhow!("RapidX closed during login")),
                Message::Frame(_) => continue,
            };
            let response = ltp_ws::LtpWsResponse::from_json_str(&payload)
                .context("RapidX malformed login response")?;
            if !response.is_login() || !response.is_success() {
                return Err(anyhow!(
                    "RapidX expected successful login, received event={:?} code={}",
                    response.event,
                    response.code
                ));
            }
            return Ok(());
        }
    }

    fn publish_ltp_ambiguous(&self, meta: &TradeInflightMeta, reason: &str) {
        let _ = self.resp_sink.send(Self::ltp_ambiguous_outcome(
            self.logical_exchange,
            meta,
            reason,
        ));
    }

    fn ltp_ambiguous_outcome(
        exchange: Exchange,
        meta: &TradeInflightMeta,
        reason: &str,
    ) -> TradeExecOutcome {
        TradeExecOutcome {
            req_type: meta.req_type,
            client_order_id: meta.client_order_id,
            status: 503,
            body: json!({"backend":"ltp", "code":order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
                "state":"ambiguous", "requiresQuery":true, "msg":reason}).to_string(),
            exchange,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
        }
    }

    fn handle_ltp_payload(&mut self, payload: &str) -> bool {
        let Some(resp) = ltp_ws::LtpWsResponse::from_json_str(payload) else {
            return false;
        };

        if resp.is_login() {
            if resp.is_success() {
                info!(
                    "trade ws client id={} LTP login successful logical_exchange={}",
                    self.id, self.logical_exchange
                );
            } else {
                warn!(
                    "trade ws client id={} LTP login failed code={} msg={} payload={}",
                    self.id, resp.code, resp.msg, payload
                );
            }
            return true;
        }

        if resp.is_trade_ack() {
            let Some(meta) = resp.id.and_then(|id| self.inflight.remove(&id)) else {
                self.warn_uncorrelated_trade_payload(payload);
                return true;
            };
            let client_order_id = meta.client_order_id;
            if !resp.has_code
                || resp.code == 0
                || resp
                    .client_order_id_i64()
                    .is_some_and(|id| id != client_order_id)
                || !resp.action_matches_request(meta.req_type)
            {
                self.publish_ltp_ambiguous(&meta, "malformed or mismatched action acknowledgement");
                return true;
            }
            if resp.requires_order_query() {
                self.publish_ltp_ambiguous(
                    &meta,
                    "exchange reports an existing or completed order; query lifecycle",
                );
            } else if resp.is_success() {
                self.publish_ltp_ws_response(client_order_id, &meta, &resp, false);
            } else {
                self.publish_ltp_ws_response(client_order_id, &meta, &resp, true);
            }
            return true;
        }

        if resp.is_order_push() {
            let Ok(order) = ltp_ws::LtpOrderPush::from_data(&resp.data) else {
                warn!("RapidX malformed order push: endpoint={}", self.id);
                return true;
            };
            if self.ltp_portfolio_id.as_deref() != Some(order.portfolio_id.as_str()) {
                return true;
            }
            if order.action == "AMEND_PENDING" {
                return true;
            }
            let lifecycle_req_type = match (
                self.logical_exchange,
                order.exchange_type.as_str(),
                order.business_type.as_str(),
            ) {
                (Exchange::Binance, "BINANCE", "PERP") => TradeRequestType::BinanceNewUMOrder,
                (Exchange::Binance, "BINANCE", "SPOT") => TradeRequestType::BinanceLtpNewSpotOrder,
                (Exchange::Binance, "BINANCE", "MARGIN") => TradeRequestType::BinanceNewMarginOrder,
                (Exchange::Okex, "OKX", "PERP") => TradeRequestType::OkexNewUMOrder,
                (Exchange::Okex, "OKX", "SPOT" | "MARGIN") => TradeRequestType::OkexNewMarginOrder,
                _ => return true,
            };
            let req_type = if matches!(order.action.as_str(), "AMEND_COMPLETED" | "AMEND_FAILED") {
                match lifecycle_req_type {
                    TradeRequestType::BinanceNewUMOrder => TradeRequestType::BinanceModifyUMOrder,
                    TradeRequestType::OkexNewUMOrder => TradeRequestType::OkexModifyUMOrder,
                    _ => return true,
                }
            } else {
                lifecycle_req_type
            };
            let Ok(client_order_id) = order.client_order_id.parse::<i64>() else {
                return true;
            };
            if client_order_id <= 0 || order.order_state == "NEW" {
                return true;
            }
            // Lifecycle pushes are independent of any endpoint's request correlation table.
            let meta = TradeInflightMeta {
                req_type,
                client_order_id,
                ws_open_update_enabled: true,
                sent_at: Instant::now(),
            };
            self.publish_ltp_ws_response(client_order_id, &meta, &resp, true);
            return true;
        }

        false
    }

    fn publish_ltp_ws_response(
        &self,
        client_order_id: i64,
        meta: &TradeInflightMeta,
        resp: &ltp_ws::LtpWsResponse,
        force_publish: bool,
    ) {
        let status = ltp_ws::ltp_status_for_response(resp);
        if !force_publish
            && !Self::should_publish_ws_open_update(
                meta.req_type,
                status,
                meta.ws_open_update_enabled,
            )
        {
            return;
        }
        let code = resp.error_code_for_trade_response();
        let body_payload = if accepted(status, code) {
            String::new()
        } else {
            json!({
                "transport": "ws",
                "backend": "ltp",
                "exchange": self.logical_exchange.as_str(),
                "event": resp.event.as_deref(),
                "channel": resp.channel.as_deref(),
                "code": code,
                "msg": resp.msg.as_str(),
                "data": &resp.data,
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        };
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type: meta.req_type,
            client_order_id,
            status,
            body: body_payload,
            exchange: self.logical_exchange,
            order_id: resp.order_id_i64(),
            order_status_u8: if resp.is_order_push() {
                resp.order_status_u8()
            } else {
                0
            },
            order_update_time: if resp.is_order_push() {
                resp.order_update_time_ms()
            } else {
                0
            },
            executed_qty: if resp.is_order_push() {
                resp.executed_qty()
            } else {
                0.0
            },
            response_price: if resp.is_order_push() {
                resp.response_price()
            } else {
                0.0
            },
        });
    }

    fn publish_bybit_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        ws_open_update_enabled: bool,
        resp: &BybitWsOrderResponse,
    ) {
        let status = if resp.ret_code == 0 { 206 } else { 400 };
        if !Self::should_publish_ws_open_update(req_type, status, ws_open_update_enabled) {
            return;
        }
        let body_payload = if accepted(status, resp.ret_code) {
            String::new()
        } else {
            json!({
                "transport": "ws",
                "exchange": "bybit",
                "code": resp.ret_code,
                "msg": resp.ret_msg,
                "data": [{
                    "orderId": resp.order_id,
                    "orderLinkId": resp.order_link_id,
                }],
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        };

        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status,
            body: body_payload,
            exchange: self.exchange,
            order_id: resp.order_id_i64(),
            order_status_u8: resp.order_status_u8(),
            order_update_time: resp.time_now_ms,
            executed_qty: 0.0,
            response_price: 0.0,
        });
    }

    fn publish_bitget_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        ws_open_update_enabled: bool,
        resp: &bitget_ws::BitgetWsOrderResponse,
    ) {
        let is_modify = req_type == TradeRequestType::BitgetModifyUMOrder;
        let status = if !resp.is_success() {
            400
        } else if is_modify {
            202
        } else {
            206
        };
        if !Self::should_publish_ws_open_update(req_type, status, ws_open_update_enabled) {
            return;
        }
        let body_payload = if resp.is_success() {
            String::new()
        } else {
            json!({
                "transport": "ws",
                "exchange": "bitget",
                "event": resp.event,
                "topic": resp.topic,
                "code": resp.code,
                "msg": resp.msg,
                "args": [{
                    "orderId": resp.order_id,
                    "clientOid": resp.client_oid,
                    "cTime": resp.create_time_ms,
                    "category": resp.category,
                }],
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        };
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status,
            body: body_payload,
            exchange: self.exchange,
            order_id: resp.order_id_i64(),
            order_status_u8: if resp.is_success() && !is_modify {
                1
            } else {
                0
            },
            order_update_time: resp.create_time_ms,
            executed_qty: 0.0,
            response_price: 0.0,
        });
    }

    fn extract_correlated(&mut self, payload: &str) -> Option<(TradeRequestType, i64)> {
        if let Ok(json_val) = serde_json::from_str::<Value>(payload) {
            if let Some(id) = Self::extract_client_order_id(&json_val) {
                // Unrecognised frames cannot establish an amendment outcome.
                if self
                    .inflight
                    .get(&id)
                    .is_some_and(|m| Self::is_native_modify(m.req_type))
                {
                    return None;
                }
                if let Some(meta) = self.take_trade_inflight_by_transport_id(id) {
                    return Some((meta.req_type, meta.client_order_id));
                }
                if let Some(meta) = self.take_trade_inflight_by_client_order_id(id) {
                    return Some((meta.req_type, meta.client_order_id));
                }
            }
        }
        None
    }

    fn extract_client_order_id(val: &Value) -> Option<i64> {
        fn parse_i64_value(v: &Value) -> Option<i64> {
            if let Some(n) = v.as_i64() {
                return Some(n);
            }
            if let Some(n) = v.as_u64() {
                return Some(n as i64);
            }
            if let Some(s) = v.as_str() {
                let s = s.trim();
                if let Ok(parsed) = s.parse::<i64>() {
                    return Some(parsed);
                }
                if let Some(rest) = s.strip_prefix("t-") {
                    if let Ok(parsed) = rest.parse::<i64>() {
                        return Some(parsed);
                    }
                }
            }
            None
        }

        for key in ["clientOrderId", "origClientOrderId", "id", "clOrdId"] {
            if let Some(id) = val.get(key) {
                if let Some(parsed) = parse_i64_value(id) {
                    return Some(parsed);
                }
            }
        }

        if let Some(arr) = val.get("data").and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(id) = item.get("clOrdId").or_else(|| item.get("id")) {
                    if let Some(parsed) = parse_i64_value(id) {
                        return Some(parsed);
                    }
                }
            }
        }
        None
    }

    fn handle_gate_payload(&mut self, payload: &str) -> bool {
        let Ok(json_val) = serde_json::from_str::<Value>(payload) else {
            return false;
        };

        let channel = json_val
            .get("channel")
            .and_then(|v| v.as_str())
            .or_else(|| {
                json_val
                    .get("header")
                    .and_then(|h| h.get("channel"))
                    .and_then(|v| v.as_str())
            })
            .unwrap_or("");

        if channel.eq_ignore_ascii_case("spot.login")
            || channel.eq_ignore_ascii_case("futures.login")
        {
            let errs = json_val
                .get("data")
                .and_then(|d| d.get("errs"))
                .and_then(|v| v.as_object());
            if let Some(errs) = errs {
                let label = errs.get("label").and_then(|v| v.as_str()).unwrap_or("");
                let msg = errs.get("message").and_then(|v| v.as_str()).unwrap_or("");
                warn!(
                    "trade ws client id={} Gate login failed: label={} msg={}",
                    self.id, label, msg
                );
            } else {
                info!(
                    "trade ws client id={} Gate login ok req_id={:?}",
                    self.id,
                    self.last_gate_login_req_id.as_deref()
                );
            }
            return true;
        }

        if channel.eq_ignore_ascii_case("spot.order_status")
            || channel.eq_ignore_ascii_case("futures.order_status")
        {
            return self.handle_gate_order_status(&json_val, payload, channel);
        }

        if channel != "spot.order_place"
            && channel != "spot.order_cancel"
            && channel != "futures.order_place"
            && channel != "futures.order_cancel"
            && channel != gate_ws::CHANNEL_FUTURES_ORDER_AMEND
        {
            return false;
        }

        if Self::extract_gate_ack(&json_val) == Some(true) {
            return true;
        }

        let client = Self::extract_gate_client_order_id(&json_val);
        let amend = channel == gate_ws::CHANNEL_FUTURES_ORDER_AMEND;
        let meta = Self::take_venue_response(
            &mut self.inflight,
            Self::gate_transport_id(&json_val),
            client,
            Some(amend),
        );
        let Some(meta) = meta else {
            self.warn_uncorrelated_trade_payload(payload);
            return true;
        };
        self.publish_gate_ws_response(
            meta.client_order_id,
            meta.req_type,
            meta.ws_open_update_enabled,
            &json_val,
            channel,
        );
        true
    }

    fn handle_binance_payload(&mut self, payload: &str) -> bool {
        let Some(resp) = binance_ws::parse_ws_response(payload) else {
            return false;
        };
        self.handle_binance_rate_limit(
            resp.status,
            resp.error_code,
            payload,
            "binance_ws_response",
        );
        self.update_binance_request_weight(&resp.rate_limits);
        let id = resp.id.unwrap_or(0);
        if id <= 0 {
            return false;
        }

        if self.binance_session_logon_transport_id == Some(id) {
            self.binance_session_logon_transport_id = None;
            let status = Self::binance_status(&resp);
            let success =
                (200..300).contains(&(status as u32)) && resp.error_code.unwrap_or(0) == 0;
            if success {
                self.binance_waiting_session_logon = false;
                info!(
                    "trade ws client id={} exchange=binance session.logon successful transport_id={} status={} rate_limits={}",
                    self.id,
                    id,
                    status,
                    resp.rate_limits.len()
                );
            } else {
                warn!(
                    "trade ws client id={} exchange=binance session.logon failed transport_id={} status={} code={} msg={}",
                    self.id,
                    id,
                    status,
                    resp.error_code.unwrap_or(0),
                    resp.error_msg.as_deref().unwrap_or("")
                );
                self.should_reconnect = true;
            }
            return true;
        }

        if let Some(meta) = Self::take_query_inflight_by_transport_id(&mut self.query_inflight, id)
        {
            self.publish_binance_query_response(meta.req_type, meta.client_query_id, &resp);
            return true;
        }

        let Some(meta) = self.take_trade_inflight_by_transport_id(id) else {
            self.warn_uncorrelated_trade_payload(payload);
            return true;
        };
        self.publish_binance_ws_response(
            meta.client_order_id,
            meta.req_type,
            meta.ws_open_update_enabled,
            &resp,
        );
        true
    }

    fn binance_status(resp: &binance_ws::BinanceWsResponse) -> u16 {
        match resp.status {
            Some(status) if status > 0 => status,
            _ if resp.error_code.is_some() => 400,
            _ => 206,
        }
    }

    fn is_binance_post_only_reject_response(
        req_type: TradeRequestType,
        resp: &binance_ws::BinanceWsResponse,
    ) -> bool {
        if !req_type.is_new_order() {
            return false;
        }
        if !matches!(resp.error_code, Some(-2010) | Some(-5022)) {
            return false;
        }
        let Some(msg) = resp.error_msg.as_deref() else {
            return resp.error_code == Some(-5022);
        };
        let msg = msg.to_ascii_lowercase();
        msg.contains("would immediately match and take") || msg.contains("post only")
    }

    fn publish_binance_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        ws_open_update_enabled: bool,
        resp: &binance_ws::BinanceWsResponse,
    ) {
        let status = Self::binance_status(resp);
        if !Self::should_publish_ws_open_update(req_type, status, ws_open_update_enabled) {
            return;
        }
        let (order_id, order_status_u8, order_update_time, executed_qty, response_price) =
            binance_ws::extract_order_info(resp);
        let error_code = resp.error_code.unwrap_or(0);
        let suppress_error_log = Self::is_binance_post_only_reject_response(req_type, resp);
        if (200..300).contains(&(status as u32)) && error_code == 0 {
            debug!(
                "trade ws client id={} exchange=binance recv {} response req_type={:?} client_order_id={} status={} code={} order_id={} executed_qty={:.8}",
                self.id,
                Self::binance_trade_action(req_type),
                req_type,
                client_order_id,
                status,
                error_code,
                order_id,
                executed_qty
            );
        } else if !suppress_error_log {
            warn!(
                "trade ws client id={} exchange=binance recv {} response req_type={:?} client_order_id={} status={} code={} order_id={} executed_qty={:.8}",
                self.id,
                Self::binance_trade_action(req_type),
                req_type,
                client_order_id,
                status,
                error_code,
                order_id,
                executed_qty
            );
        }
        #[derive(serde::Serialize)]
        struct BinanceWsBody<'a> {
            transport: &'static str,
            exchange: &'static str,
            status: u16,
            code: i32,
            msg: &'a str,
            result: Option<&'a RawValue>,
            #[serde(rename = "endpointId")]
            endpoint_id: usize,
            #[serde(rename = "localIp")]
            local_ip: String,
        }
        let body = BinanceWsBody {
            transport: "ws",
            exchange: "binance",
            status: resp.status.unwrap_or(0),
            code: resp.error_code.unwrap_or(0),
            msg: resp.error_msg.as_deref().unwrap_or(""),
            result: resp.result.as_deref(),
            endpoint_id: self.id,
            local_ip: self.local_ip.to_string(),
        };
        let body_payload = match (!accepted(status, error_code))
            .then(|| serde_json::to_string(&body))
            .transpose()
        {
            Ok(payload) => payload.unwrap_or_default(),
            Err(err) => {
                warn!(
                    "trade ws client id={} exchange=binance failed to serialize response body: {}",
                    self.id, err
                );
                "{}".to_string()
            }
        };
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status,
            body: body_payload,
            exchange: self.exchange,
            order_id,
            order_status_u8,
            order_update_time,
            executed_qty,
            response_price,
        });
    }

    fn publish_binance_query_response(
        &self,
        req_type: QueryRequestType,
        client_query_id: i64,
        resp: &binance_ws::BinanceWsResponse,
    ) {
        let status = Self::binance_status(resp);
        info!(
            "trade ws client id={} exchange=binance recv {} response req_type={:?} client_query_id={} status={} code={}",
            self.id,
            Self::binance_query_action(req_type),
            req_type,
            client_query_id,
            status,
            resp.error_code.unwrap_or(0)
        );
        if resp.error_code == Some(-2013) {
            self.publish_query_response(
                req_type,
                client_query_id,
                status,
                Bytes::from_static(ORDER_QUERY_NOT_FOUND_MARKER),
            );
            return;
        }
        if !(200..300).contains(&(status as u32)) || resp.error_code.unwrap_or(0) != 0 {
            self.publish_query_error(req_type, client_query_id);
            return;
        }

        let Some(result) = resp.result.as_deref() else {
            self.publish_query_error(req_type, client_query_id);
            return;
        };
        // `result` 已是原始 JSON 分片，直接把切片喂给解析器，省掉 Value→String 往返。
        let result_json = result.get();

        let parsed = match req_type {
            QueryRequestType::BinanceWsMarginQuery => {
                parse_binance_margin_order_query_json(result_json)
            }
            _ => parse_binance_um_order_query_json(result_json),
        };

        if let Some(parsed) = parsed {
            self.publish_query_response(req_type, client_query_id, status, parsed.to_bytes());
        } else {
            self.publish_query_error(req_type, client_query_id);
        }
    }

    fn handle_gate_order_status(&mut self, json_val: &Value, payload: &str, channel: &str) -> bool {
        if Self::extract_gate_ack(json_val) == Some(true) {
            return true;
        }

        let default_req_type = if channel.eq_ignore_ascii_case("futures.order_status") {
            QueryRequestType::GateFuturesOrderQuery
        } else {
            QueryRequestType::GateUnifiedOrderQuery
        };

        let transport_id = Self::extract_gate_request_id(json_val).unwrap_or(0);
        let (req_type, client_query_id) = Self::resolve_gate_query_identity(
            &mut self.query_inflight,
            default_req_type,
            transport_id,
        );

        let status = Self::extract_gate_status(json_val);
        info!(
            "trade ws client id={} exchange=gate recv {} response req_type={:?} client_query_id={} transport_id={} status={}",
            self.id, channel, req_type, client_query_id, transport_id, status
        );
        if !(200..300).contains(&(status as u32)) {
            self.publish_query_error(req_type, client_query_id);
            return true;
        }

        let parsed = if channel.eq_ignore_ascii_case("futures.order_status") {
            parse_gate_futures_order_status_json(payload)
        } else {
            parse_gate_spot_order_status_json(payload)
        };

        if let Some(parsed) = parsed {
            self.publish_query_response(req_type, client_query_id, status, parsed.to_bytes());
        } else {
            self.publish_query_error(req_type, client_query_id);
        }

        true
    }

    fn extract_gate_ack(val: &Value) -> Option<bool> {
        val.get("ack").and_then(|v| v.as_bool()).or_else(|| {
            val.get("payload")
                .and_then(|v| v.get("ack"))
                .and_then(|v| v.as_bool())
        })
    }

    fn gate_transport_id(val: &Value) -> Option<i64> {
        [
            "/request_id",
            "/payload/request_id",
            "/payload/req_id",
            "/header/request_id",
            "/req_id",
        ]
        .into_iter()
        .filter_map(|key| val.pointer(key))
        .find_map(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
    }

    fn extract_gate_request_id(val: &Value) -> Option<i64> {
        Self::gate_transport_id(val)
            .or_else(|| Self::extract_gate_client_order_id(val))
            .or_else(|| Some(Self::extract_gate_order_id(val)).filter(|id| *id > 0))
    }

    fn extract_gate_client_order_id(val: &Value) -> Option<i64> {
        fn parse_i64_value(v: &Value) -> Option<i64> {
            if let Some(n) = v.as_i64() {
                return Some(n);
            }
            if let Some(n) = v.as_u64() {
                return Some(n as i64);
            }
            if let Some(s) = v.as_str() {
                let s = s.trim();
                if let Ok(parsed) = s.parse::<i64>() {
                    return Some(parsed);
                }
                if let Some(rest) = s.strip_prefix("t-") {
                    if let Ok(parsed) = rest.parse::<i64>() {
                        return Some(parsed);
                    }
                }
            }
            None
        }

        val.pointer("/data/result/text")
            .and_then(parse_i64_value)
            .or_else(|| {
                val.pointer("/payload/data/result/text")
                    .and_then(parse_i64_value)
            })
    }

    fn extract_gate_status(val: &Value) -> u16 {
        let status = val
            .get("header")
            .and_then(|h| h.get("status"))
            .and_then(|v| {
                if let Some(n) = v.as_u64() {
                    return u16::try_from(n).ok();
                }
                if let Some(n) = v.as_i64() {
                    return u16::try_from(n).ok();
                }
                if let Some(s) = v.as_str() {
                    return s.parse::<u16>().ok();
                }
                None
            })
            .unwrap_or(0);

        let has_errs = val.pointer("/data/errs").is_some_and(|e| !e.is_null());

        if has_errs && (200..300).contains(&(status as u32)) {
            return 400;
        }

        if status == 0 {
            206
        } else {
            status
        }
    }

    fn extract_gate_order_id(val: &Value) -> i64 {
        fn parse_i64_value(v: &Value) -> Option<i64> {
            if let Some(n) = v.as_i64() {
                return Some(n);
            }
            if let Some(n) = v.as_u64() {
                return Some(n as i64);
            }
            if let Some(s) = v.as_str() {
                return s.trim().parse::<i64>().ok();
            }
            None
        }

        val.pointer("/data/result/id")
            .and_then(parse_i64_value)
            .or_else(|| {
                val.pointer("/data/result/order_id")
                    .and_then(parse_i64_value)
            })
            .or_else(|| {
                val.pointer("/payload/data/result/id")
                    .and_then(parse_i64_value)
            })
            .or_else(|| {
                val.pointer("/payload/data/result/order_id")
                    .and_then(parse_i64_value)
            })
            .unwrap_or(0)
    }

    fn extract_gate_order_update_time_ms(val: &Value) -> i64 {
        fn parse_i64_ms(v: &Value) -> Option<i64> {
            if let Some(n) = v.as_i64() {
                if n >= 1_000_000_000_000 {
                    return Some(n);
                }
                return Some(n.saturating_mul(1_000));
            }
            if let Some(n) = v.as_u64() {
                let n = n as i64;
                if n >= 1_000_000_000_000 {
                    return Some(n);
                }
                return Some(n.saturating_mul(1_000));
            }
            if let Some(s) = v.as_str() {
                let s = s.trim();
                if let Ok(parsed_i64) = s.parse::<i64>() {
                    if parsed_i64 >= 1_000_000_000_000 {
                        return Some(parsed_i64);
                    }
                    return Some(parsed_i64.saturating_mul(1_000));
                }
                if let Ok(parsed_f64) = s.parse::<f64>() {
                    if parsed_f64 >= 1_000_000_000_000.0 {
                        return Some(parsed_f64 as i64);
                    }
                    return Some((parsed_f64 * 1_000.0).round() as i64);
                }
            }
            None
        }

        val.pointer("/data/result/update_time")
            .and_then(parse_i64_ms)
            .or_else(|| {
                val.pointer("/data/result/update_time_ms")
                    .and_then(parse_i64_ms)
            })
            .or_else(|| {
                val.pointer("/data/result/create_time")
                    .and_then(parse_i64_ms)
            })
            .or_else(|| val.pointer("/header/response_time").and_then(parse_i64_ms))
            .unwrap_or(0)
    }

    fn gate_live_amend_price(resp: &Value) -> Option<f64> {
        let result = resp.pointer("/data/result")?;
        if Self::extract_gate_ack(resp) == Some(true)
            || Self::extract_gate_status(resp) != 200
            || Self::extract_gate_order_id(resp) <= 0
            || result.get("status")?.as_str()? != "open"
        {
            return None;
        }
        let raw = result.get("price")?;
        raw.as_f64()
            .or_else(|| raw.as_str()?.parse().ok())
            .filter(|px| px.is_finite() && *px > 0.)
    }

    fn publish_gate_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        ws_open_update_enabled: bool,
        resp: &Value,
        channel: &str,
    ) {
        let mut status = Self::extract_gate_status(resp);
        let mut response_price = 0.;
        if req_type == TradeRequestType::GateFuturesModifyOrder && (200..300).contains(&status) {
            response_price = Self::gate_live_amend_price(resp).unwrap_or_default();
            if response_price == 0. {
                status = 202;
            }
        }
        if !Self::should_publish_ws_open_update(req_type, status, ws_open_update_enabled) {
            return;
        }
        let order_id = Self::extract_gate_order_id(resp);
        let order_update_time = Self::extract_gate_order_update_time_ms(resp);
        let order_status_u8 = if req_type == TradeRequestType::GateUnifiedNewOrder
            || req_type == TradeRequestType::GateFuturesNewOrder
        {
            1
        } else {
            0
        };
        debug!(
            "trade ws client id={} exchange=gate recv {} response req_type={:?} client_order_id={} status={} order_id={}",
            self.id, channel, req_type, client_order_id, status, order_id
        );
        let plain = ["code", "msg", "message", "label", "raw", "payload"]
            .iter()
            .all(|key| resp.get(*key).is_none());
        let body = if plain && accepted(status, 0) {
            String::new()
        } else {
            resp.to_string()
        };
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status,
            body,
            exchange: self.exchange,
            order_id,
            order_status_u8,
            order_update_time,
            executed_qty: 0.0,
            response_price,
        });
    }

    fn publish_generic_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        body: String,
        is_base64: bool,
    ) {
        let body_payload = if is_base64 {
            json!({
                "transport": "ws",
                "encoding": "base64",
                "payload": body,
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        } else {
            json!({
                "transport": "ws",
                "encoding": "text",
                "payload": body,
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        };
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status: 206,
            body: body_payload,
            exchange: self.exchange,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
        });
    }

    fn publish_hyperliquid_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        resp: &hyperliquid_ws::HyperliquidActionOutcome,
    ) {
        let tail = match Self::hyperliquid_action_tail(req_type, resp) {
            Ok(tail) => tail,
            Err(err) => {
                let meta = TradeInflightMeta {
                    req_type,
                    client_order_id,
                    ws_open_update_enabled: false,
                    sent_at: Instant::now(),
                };
                warn!(
                    "trade ws client id={} Hyperliquid invalid successful action response req_type={:?} client_order_id={} transport_id={} err={err:#}",
                    self.id, req_type, client_order_id, resp.transport_id
                );
                self.publish_hyperliquid_ambiguous(&meta, &err.to_string());
                return;
            }
        };
        let body = json!({
            "transport": "ws",
            "exchange": "hyperliquid",
            "state": if (200..300).contains(&(resp.status as u32)) { "acknowledged" } else { "rejected" },
            "code": resp.code,
            "msg": resp.message,
            "endpointId": self.id,
            "localIp": self.local_ip.to_string(),
        })
        .to_string();
        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status: resp.status,
            body,
            exchange: self.exchange,
            order_id: tail.order_id,
            order_status_u8: tail.order_status_u8,
            order_update_time: tail.order_update_time,
            executed_qty: tail.executed_qty,
            response_price: tail.response_price,
        });
    }

    fn publish_query_response(
        &self,
        req_type: QueryRequestType,
        client_query_id: i64,
        status: u16,
        body: Bytes,
    ) {
        let Some(tx) = &self.query_resp_sink else {
            return;
        };
        let body = if self.exchange == Exchange::Hyperliquid {
            let Some(client) = self.hyperliquid_client.as_ref() else {
                warn!(
                    "trade ws client id={} cannot publish Hyperliquid query response without account identity",
                    self.id
                );
                return;
            };
            HyperliquidQueryParams::create(client.account_hash(), body).to_bytes()
        } else {
            body
        };
        let _ = tx.send(QueryExecOutcome {
            req_type,
            client_query_id,
            status,
            body,
            exchange: self.exchange,
            ip_used_weight_1m: None,
            query_count_1m: None,
        });
    }

    fn publish_query_error(&self, req_type: QueryRequestType, client_query_id: i64) {
        self.publish_query_response(req_type, client_query_id, 400, Bytes::from_static(b"E"));
    }

    fn publish_hyperliquid_query_response(
        &self,
        meta: QueryInflightMeta,
        resp: &hyperliquid_ws::HyperliquidInfoOutcome,
    ) {
        if !(200..300).contains(&(resp.status as u32)) {
            warn!(
                "trade ws client id={} Hyperliquid info error req_type={:?} client_query_id={} transport_id={} detail={}",
                self.id,
                meta.req_type,
                meta.client_query_id,
                resp.transport_id,
                resp.message
            );
            self.publish_query_error(meta.req_type, meta.client_query_id);
            return;
        }
        let Some(payload) = resp.payload.as_ref() else {
            self.publish_query_error(meta.req_type, meta.client_query_id);
            return;
        };

        match meta.req_type {
            QueryRequestType::HyperliquidMarginQuery | QueryRequestType::HyperliquidUMQuery => {
                match parse_hyperliquid_order_status_value(payload) {
                    Ok(HyperliquidOrderQueryResult::Order(order)) => self.publish_query_response(
                        meta.req_type,
                        meta.client_query_id,
                        resp.status,
                        order.to_bytes(),
                    ),
                    Ok(HyperliquidOrderQueryResult::NotFound) => self.publish_query_response(
                        meta.req_type,
                        meta.client_query_id,
                        resp.status,
                        Bytes::from_static(ORDER_QUERY_NOT_FOUND_MARKER),
                    ),
                    Err(err) => {
                        warn!(
                            "trade ws client id={} Hyperliquid orderStatus parse failed client_query_id={} err={err:#}",
                            self.id, meta.client_query_id
                        );
                        self.publish_query_error(meta.req_type, meta.client_query_id);
                    }
                }
            }
            QueryRequestType::HyperliquidClearinghouseSnapshot
            | QueryRequestType::HyperliquidSpotStateSnapshot => {
                let result = self
                    .hyperliquid_client
                    .as_ref()
                    .context("missing Hyperliquid trading client")
                    .and_then(|client| {
                        let scope = client.snapshot_scope(meta.req_type)?;
                        let complete = client.query_snapshot_is_complete(meta.req_type);
                        let messages = client.process_snapshot(
                            meta.req_type,
                            payload,
                            chrono::Utc::now().timestamp_millis(),
                        )?;
                        Ok((scope, messages, complete))
                    });
                match result {
                    Ok((scope, messages, complete)) => {
                        if complete {
                            self.publish_query_response(
                                meta.req_type,
                                meta.client_query_id,
                                resp.status,
                                snapshot_begin_body(scope),
                            );
                        }
                        for body in messages {
                            self.publish_query_response(
                                meta.req_type,
                                meta.client_query_id,
                                resp.status,
                                body,
                            );
                        }
                        if complete {
                            self.publish_query_response(
                                meta.req_type,
                                meta.client_query_id,
                                resp.status,
                                Bytes::from_static(SNAPSHOT_COMPLETE_MARKER),
                            );
                        }
                    }
                    Err(err) => {
                        warn!(
                            "trade ws client id={} Hyperliquid account snapshot parse failed req_type={:?} client_query_id={} err={err:#}",
                            self.id, meta.req_type, meta.client_query_id
                        );
                        self.publish_query_error(meta.req_type, meta.client_query_id);
                    }
                }
            }
            QueryRequestType::HyperliquidUserAbstraction => {
                let result = self
                    .hyperliquid_client
                    .as_ref()
                    .context("missing Hyperliquid trading client")
                    .and_then(|client| client.validate_account_mode_response(payload));
                match result {
                    Ok(mode) => self.publish_query_response(
                        meta.req_type,
                        meta.client_query_id,
                        resp.status,
                        Bytes::copy_from_slice(mode.as_str().as_bytes()),
                    ),
                    Err(err) => {
                        warn!(
                            "trade ws client id={} Hyperliquid account mode validation failed client_query_id={} err={err:#}",
                            self.id, meta.client_query_id
                        );
                        self.publish_query_error(meta.req_type, meta.client_query_id);
                    }
                }
            }
            _ => self.publish_query_error(meta.req_type, meta.client_query_id),
        }
    }

    fn publish_okex_ws_response(
        &self,
        client_order_id: i64,
        req_type: TradeRequestType,
        ws_open_update_enabled: bool,
        resp: &OkexWsOrderResponse,
    ) {
        let status = if resp.code == 0
            && resp
                .data
                .as_ref()
                .map(|d| d.status_code == 0)
                .unwrap_or(true)
        {
            206
        } else {
            400
        };
        if !Self::should_publish_ws_open_update(req_type, status, ws_open_update_enabled) {
            return;
        }
        // Keep the body compact (no raw JSON), but keep a parseable structure for error extraction.
        let body_payload = if accepted(status, resp.code) {
            String::new()
        } else {
            json!({
                "transport": "ws",
                "exchange": "okex",
                "code": resp.code,
                "msg": resp.msg,
                "data": [{
                    "sCode": resp.data.as_ref().map(|d| d.status_code).unwrap_or(0),
                    "sMsg": resp.data.as_ref().map(|d| d.status_msg.as_str()).unwrap_or(""),
                }],
                "endpointId": self.id,
                "localIp": self.local_ip.to_string(),
            })
            .to_string()
        };

        let _ = self.resp_sink.send(TradeExecOutcome {
            req_type,
            client_order_id,
            status,
            body: body_payload,
            exchange: self.exchange,
            order_id: resp.order_id(),
            order_status_u8: resp.order_status_u8(),
            order_update_time: resp.order_update_time_ms(),
            executed_qty: 0.0,
            response_price: 0.0,
        });
    }

    /// Sample kernel TCP_INFO, update the one-second health window, and apply
    /// the hard anomaly rule: any retransmission immediately quarantines the
    /// connection and schedules a guarded drain-and-reconnect.
    fn eval_tcp_health(&mut self, health: &mut TcpLossHealth) {
        let Some(fd) = self.current_tcp_fd else {
            return;
        };
        let Some(snap) = read_tcp_retrans_snapshot(fd) else {
            return;
        };
        let Some(prev) = self.tcp_health_last else {
            self.tcp_health_last = Some(snap);
            let mut entry = self.health.entry.borrow_mut();
            entry.total_retrans = snap.total_retrans;
            entry.rtt_us = snap.rtt_us;
            entry.rttvar_us = snap.rttvar_us;
            drop(entry);
            self.update_health_queue_depths();
            return;
        };

        let d_retrans = snap.total_retrans.wrapping_sub(prev.total_retrans) as u64;
        let d_data_segs = snap.data_segs_out.wrapping_sub(prev.data_segs_out) as u64;
        self.tcp_health_last = Some(snap);

        let now = std::time::Instant::now();
        let verdict = health.record(d_retrans, d_data_segs, now);
        let (window_retrans, window_data_segs) = health.window_counts();
        let mut acted = "none";

        if d_retrans > 0 && self.tcp_loss_act {
            self.health_reconnect_pending = true;
            if self.has_other_available_connection(now) {
                self.endpoint_state.borrow_mut().tcp_loss_pause_until =
                    Some(now + health.pause_duration());
                let mut entry = self.health.entry.borrow_mut();
                entry.last_route_protected = false;
                acted = "pause";
            } else {
                self.endpoint_state.borrow_mut().tcp_loss_pause_until = None;
                self.health.entry.borrow_mut().last_route_protected = true;
                acted = "protect_last_route";
            }
        }

        if self.health_reconnect_pending && self.tcp_loss_act {
            if self.has_other_available_connection(now) {
                self.health.entry.borrow_mut().last_route_protected = false;
                if self.can_planned_reconnect_now() {
                    if self.try_begin_proactive_reconnect(now) {
                        self.should_reconnect = true;
                        acted = "reconnect";
                    }
                } else {
                    self.endpoint_state.borrow_mut().tcp_loss_pause_until =
                        Some(now + health.pause_duration());
                    acted = "draining";
                }
            } else {
                self.endpoint_state.borrow_mut().tcp_loss_pause_until = None;
                self.health.entry.borrow_mut().last_route_protected = true;
                acted = "protect_last_route";
            }
        }

        {
            let mut entry = self.health.entry.borrow_mut();
            entry.window_retrans = window_retrans;
            entry.window_data_segs_out = window_data_segs;
            entry.total_retrans = snap.total_retrans;
            entry.rtt_us = snap.rtt_us;
            entry.rttvar_us = snap.rttvar_us;
            if d_retrans > 0 {
                entry.last_retrans_at = Some(now);
            }
            entry.reconnect_pending = self.health_reconnect_pending;
        }
        self.update_health_queue_depths();

        if d_retrans > 0 {
            info!(
                "TcpHealthAnomaly: endpoint_id={} exchange={} url={} local_ip={} remote_addr={:?} d_data_segs_out={} d_retrans={} window_data_segs_out={} window_retrans={} window_bp={} total_retrans={} rtt_us={} rttvar_us={} route={} verdict={:?} acted={}",
                self.id,
                self.exchange,
                self.url,
                self.local_ip,
                self.current_remote_addr,
                d_data_segs,
                d_retrans,
                window_data_segs,
                window_retrans,
                health.window_bp(),
                snap.total_retrans,
                snap.rtt_us,
                snap.rttvar_us,
                if self.tcp_loss_act { "dispatch" } else { "rr" },
                verdict,
                acted,
            );
        }
    }

    async fn send_ping(
        &mut self,
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        debug!("trade ws client id={} sending ping", self.id);
        if self.use_ltp_backend {
            self.ltp_waiting_pong = true;
            ws.send(Message::Text("ping".to_string())).await?;
        } else if self.exchange == Exchange::Bitget {
            self.bitget_waiting_pong = true;
            ws.send(Message::Text("ping".to_string())).await?;
        } else if self.exchange == Exchange::Bybit {
            self.bybit_waiting_pong = true;
            ws.send(Message::Text(
                json!({
                    "req_id": format!("ping-{}-{}", self.id, chrono::Utc::now().timestamp_millis()),
                    "op": "ping"
                })
                .to_string(),
            ))
            .await?;
        } else if self.exchange == Exchange::Hyperliquid {
            ws.send(Message::Text(r#"{"method":"ping"}"#.to_string()))
                .await?;
        } else {
            ws.send(Message::Ping(Vec::new())).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::trade_request::BinanceMarginBorrow;
    #[test]
    fn unified_okx_cash_uses_spot_instrument_codes() {
        use crate::trade_request::TradeRequestType;
        for request in [
            TradeRequestType::OkexNewMarginOrder,
            TradeRequestType::OkexCancelMarginOrder,
        ] {
            assert_eq!(
                super::TradeWsClient::okex_inst_type_for_req(request).unwrap(),
                "SPOT"
            );
        }
        assert_eq!(
            super::TradeWsClient::okex_inst_type_for_req(TradeRequestType::OkexNewUMOrder).unwrap(),
            "SWAP"
        );
    }

    #[tokio::test]
    async fn ltp_login_gate_requires_explicit_login_success() {
        use futures_util::SinkExt;
        use tokio_tungstenite::{client_async, tungstenite::Message, MaybeTlsStream};
        for (payload, expected) in [
            (r#"{"event":"login","code":0}"#, true),
            (r#"{"event":"login"}"#, false),
            (r#"{"event":"login","code":200000}"#, false),
            (r#"{"event":"place_order","code":200000}"#, false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                ws.send(Message::Text(payload.into())).await.unwrap();
            });
            let socket = tokio::net::TcpStream::connect(address).await.unwrap();
            let (mut ws, _) =
                client_async(format!("ws://{address}"), MaybeTlsStream::Plain(socket))
                    .await
                    .unwrap();
            assert_eq!(
                super::TradeWsClient::await_ltp_login(&mut ws).await.is_ok(),
                expected
            );
            server.await.unwrap();
        }
    }

    #[test]
    fn ltp_disconnect_outcome_requires_query_for_open_and_cancel() {
        for req_type in [
            super::TradeRequestType::BinanceNewUMOrder,
            super::TradeRequestType::OkexCancelUMOrder,
        ] {
            let meta = super::TradeInflightMeta {
                req_type,
                client_order_id: 42,
                ws_open_update_enabled: true,
                sent_at: std::time::Instant::now(),
            };
            let outcome = super::TradeWsClient::ltp_ambiguous_outcome(
                super::Exchange::Binance,
                &meta,
                "disconnect",
            );
            let body: serde_json::Value = serde_json::from_str(&outcome.body).unwrap();
            assert_eq!(
                body["code"],
                order_common::trade_error_code::ACTION_RESULT_UNKNOWN
            );
            assert_eq!(outcome.client_order_id, 42);
            assert_eq!(outcome.status, 503);
            assert_eq!(outcome.executed_qty, 0.0);
        }
    }
    use super::{
        binance_ed25519_api_key_from_env, hyperliquid_new_order_expired_at,
        is_bitget_pong_response, parse_bitget_control_event, HyperliquidActionTail,
        QueryInflightMeta, TradeInflightMeta, TradeWsClient, WsEndpointState, WsReconnectGroup,
        DEFAULT_HYPERLIQUID_NEW_ORDER_QUEUE_TTL_US,
    };
    use crate::binance_ws::BINANCE_ED25519_API_KEY_ENV;
    use crate::hyperliquid_ws::HyperliquidActionOutcome;
    use crate::query_request::QueryRequestType;
    use crate::trade_request::{
        BinanceNewOrderParams, BitgetNewOrderParams, GateNewOrderParams, TradeRequestMsg,
        TradeRequestType,
    };
    use order_common::trade_error_code::hyperliquid::ACTION_AMBIGUOUS;
    use order_common::{OrderType, Side};
    use runtime_common::exchange::Exchange;
    use runtime_common::fast_hash::fast_hash_map;
    use serde_json::Value;
    use signal_common::tick_math::QuantizedValue;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};

    fn env_test_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    struct RateLimitTestIpc {
        node: Option<iceoryx2::prelude::Node<iceoryx2::service::ipc::Service>>,
        root: std::path::PathBuf,
    }

    impl Drop for RateLimitTestIpc {
        fn drop(&mut self) {
            self.node.take();
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn binance_rate_limit_test_client() -> (RateLimitTestIpc, TradeWsClient) {
        use iceoryx2::prelude::*;

        let root =
            std::env::temp_dir().join(format!("binance_rate_limit_{}", uuid::Uuid::new_v4()));
        let mut config = Config::default();
        config
            .global
            .set_root_path(&Path::new(root.as_os_str().as_encoded_bytes()).unwrap());
        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let name =
            ServiceName::new(&format!("test/binance_rate_limit/{}", uuid::Uuid::new_v4())).unwrap();
        let service = node
            .service_builder(&name)
            .publish_subscribe::<[u8; 64]>()
            .create()
            .unwrap();
        let mut client = TradeWsClient::new(
            0,
            Exchange::Binance,
            Exchange::Binance,
            false,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            "ws://127.0.0.1".into(),
            1_000,
            15_000,
            128,
            None,
            None,
            None,
            None,
            super::WsCommandQueue::new(),
            super::TradeResponseSink::new(service.publisher_builder().create().unwrap()),
            Default::default(),
            Default::default(),
            tokio_util::sync::CancellationToken::new(),
            Default::default(),
            false,
            super::WsHealthRegistry::default(),
        );
        // Keep tests independent of production credentials and signer environment variables.
        client.binance_creds = Some(crate::config::ApiKey {
            name: "test".into(),
            key: "test-key".into(),
            secret: "test-secret".into(),
        });
        client.binance_ws_signer = Some(super::BinanceWsSigner::HmacSha256 {
            secret: "test-secret".into(),
        });
        client.endpoint_state.borrow_mut().mark_connected();
        (
            RateLimitTestIpc {
                node: Some(node),
                root,
            },
            client,
        )
    }

    fn request_weight_response(count: u32) -> String {
        serde_json::json!({
            "status": 200,
            "rateLimits": [{
                "rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1,
                "limit": 2400, "count": count
            }]
        })
        .to_string()
    }

    fn assert_binance_cooldown(client: &mut TradeWsClient, before: Instant, seconds: u64) {
        let until = client.rate_limit_cooldown_until.expect("endpoint cooldown");
        assert!(until >= before + Duration::from_secs(seconds));
        assert!(until <= Instant::now() + Duration::from_secs(seconds));
        assert_eq!(client.endpoint_state.borrow().cooldown_until, Some(until));
        assert!(client.in_rate_limit_cooldown());
        assert!(!client
            .endpoint_state
            .borrow_mut()
            .is_available_at(Instant::now()));
        assert!(!client.engine_shutdown.is_cancelled());
        assert!(!client.shutdown);
    }

    #[test]
    fn binance_request_weight_cools_at_2100_without_shutdown() {
        for count in [2099, 2100, 2101] {
            for shutdown_on_rate_limit in [false, true] {
                let (_node, mut client) = binance_rate_limit_test_client();
                client.shutdown_on_rate_limit = shutdown_on_rate_limit;
                let before = Instant::now();

                client.handle_binance_payload(&request_weight_response(count));

                assert_eq!(client.binance_request_weight_count, Some(count));
                if count >= 2100 {
                    assert_binance_cooldown(&mut client, before, 60);
                } else {
                    assert!(!client.in_rate_limit_cooldown());
                    assert!(!client.engine_shutdown.is_cancelled());
                    assert!(client
                        .endpoint_state
                        .borrow_mut()
                        .is_available_at(Instant::now()));
                }
            }
        }
    }

    #[test]
    fn binance_request_weight_prefers_one_minute_and_retains_last_count() {
        let (_node, mut client) = binance_rate_limit_test_client();
        client.handle_binance_payload(r#"{"status":200,"rateLimits":[
            {"rateLimitType":"ORDERS","interval":"MINUTE","intervalNum":1,"limit":2400,"count":2200},
            {"rateLimitType":"REQUEST_WEIGHT","interval":"DAY","intervalNum":1,"limit":100000,"count":2200},
            {"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":2,"limit":4800,"count":2200},
            {"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":2400,"count":2099}
        ]}"#);
        assert_eq!(client.binance_request_weight_count, Some(2099));
        assert!(!client.in_rate_limit_cooldown());

        client.handle_binance_payload(r#"{"status":200}"#);
        client.handle_binance_payload(
            r#"{"status":200,"rateLimits":[
            {"rateLimitType":"ORDERS","interval":"MINUTE","intervalNum":1,"limit":2400,"count":2200}
        ]}"#,
        );
        assert_eq!(client.binance_request_weight_count, Some(2099));
        assert!(!client.in_rate_limit_cooldown());

        let before = Instant::now();
        client.handle_binance_payload(r#"{"status":200,"rateLimits":[
            {"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":2,"limit":4800,"count":2100}
        ]}"#);
        assert_eq!(client.binance_request_weight_count, Some(2100));
        assert_binance_cooldown(&mut client, before, 60);
    }

    #[test]
    fn binance_um_rate_limit_responses_cool_for_five_minutes_without_shutdown() {
        for (status, error_code) in [(429, None), (418, None), (400, Some(-1003))] {
            let (_node, mut client) = binance_rate_limit_test_client();
            let before = Instant::now();
            let mut payload: Value = serde_json::from_str(&request_weight_response(2400)).unwrap();
            payload["status"] = status.into();
            if let Some(code) = error_code {
                payload["error"] = serde_json::json!({"code": code, "msg": "rate limited"});
            }
            client.handle_binance_payload(&payload.to_string());

            assert_binance_cooldown(&mut client, before, 300);
            let until = client.rate_limit_cooldown_until;
            client.handle_binance_payload(&request_weight_response(2100));
            client.handle_binance_payload(&request_weight_response(1));
            assert_eq!(client.rate_limit_cooldown_until, until);
            assert_eq!(client.binance_request_weight_count, Some(1));
        }
    }

    #[test]
    fn binance_um_handshake_rate_limits_cool_without_shutdown() {
        for text in [
            "HTTP 429 Too Many Requests",
            "HTTP 418",
            r#"{"code":-1003}"#,
        ] {
            let (_node, mut client) = binance_rate_limit_test_client();
            let before = Instant::now();
            client.handle_binance_rate_limit(None, None, text, "connect");
            assert_binance_cooldown(&mut client, before, 300);
        }
    }

    #[tokio::test]
    async fn binance_cooldown_queues_order_and_cancel_then_resumes_sending() {
        use futures_util::StreamExt;
        use tokio_tungstenite::{client_async, MaybeTlsStream};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (mut server, mut ws) = tokio::join!(
            async {
                let (socket, _) = listener.accept().await.unwrap();
                tokio_tungstenite::accept_async(socket).await.unwrap()
            },
            async {
                let socket = tokio::net::TcpStream::connect(address).await.unwrap();
                client_async(format!("ws://{address}"), MaybeTlsStream::Plain(socket))
                    .await
                    .unwrap()
                    .0
            }
        );
        let (_node, mut client) = binance_rate_limit_test_client();
        client.handle_binance_payload(&request_weight_response(2100));
        let order = BinanceNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            1,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -3, 250),
            QuantizedValue::from_parts(1, 0, 100000),
            false,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .unwrap();
        let cancel = crate::trade_request::BinanceCancelOrderParams {
            symbol: "BTCUSDT".into(),
            orig_client_order_id: 42,
        }
        .to_bytes()
        .unwrap();
        client
            .handle_send(TradeRequestMsg::parse(&order).unwrap(), &mut ws)
            .await
            .unwrap();
        client
            .handle_send(
                TradeRequestMsg::create(TradeRequestType::BinanceWsCancelUMOrder, 1, 43, &cancel)
                    .unwrap(),
                &mut ws,
            )
            .await
            .unwrap();

        assert_eq!(client.pending.len(), 2);
        assert!(client.inflight.is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), server.next())
                .await
                .is_err()
        );

        let expired = Instant::now() - Duration::from_secs(1);
        client.rate_limit_cooldown_until = Some(expired);
        client.endpoint_state.borrow_mut().cooldown_until = Some(expired);
        client.flush_pending(&mut ws).await.unwrap();

        assert!(client.pending.is_empty());
        assert_eq!(client.inflight.len(), 2);
        assert!(client.rate_limit_cooldown_until.is_none());
        assert!(client
            .endpoint_state
            .borrow_mut()
            .is_available_at(Instant::now()));
        assert!(!client.engine_shutdown.is_cancelled());
        for method in ["order.place", "order.cancel"] {
            let message = tokio::time::timeout(Duration::from_secs(1), server.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let payload: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(payload["method"], method);
        }
    }

    #[test]
    fn fair_cross_ack_is_not_amend_confirmation() {
        let mut gate = serde_json::json!({"request_id":"7","header":{"status":"200"},"ack":true,
            "data":{"result":{"id":"567","price":"32.5","status":"open","text":"t-42"}}});
        assert_eq!(TradeWsClient::gate_transport_id(&gate), Some(7));
        assert_eq!(TradeWsClient::extract_gate_client_order_id(&gate), Some(42));
        assert_eq!(TradeWsClient::gate_live_amend_price(&gate), None);
        gate["ack"] = false.into();
        assert_eq!(TradeWsClient::gate_live_amend_price(&gate), Some(32.5));
        gate["data"]["result"]["status"] = "finished".into();
        assert_eq!(TradeWsClient::gate_live_amend_price(&gate), None);
        let bg=crate::bitget_ws::BitgetWsOrderResponse::from_json_str(
            r#"{"event":"trade","id":"7","topic":"modify-order","args":[{"orderId":"567","clientOid":"42"}],"code":"0","msg":"Success"}"#).unwrap();
        assert_eq!(bg.id, 7);
        assert_eq!(bg.client_order_id(), Some(42));
        assert!(bg.is_success());
    }

    #[test]
    fn fair_cross_fallback_identifies_only_unambiguous_ordinary_actions() {
        use TradeRequestType::*;
        let mut map = fast_hash_map();
        for (id, req_type) in [(7, BitgetModifyUMOrder), (8, BitgetCancelUMOrder)] {
            map.insert(
                id,
                TradeInflightMeta {
                    req_type,
                    client_order_id: 42,
                    ws_open_update_enabled: false,
                    sent_at: Instant::now(),
                },
            );
        }
        assert!(TradeWsClient::take_venue_response(&mut map, None, Some(42), None).is_none());
        assert!(
            TradeWsClient::take_venue_response(&mut map, Some(7), Some(42), Some(false)).is_none()
        );
        assert_eq!(
            TradeWsClient::take_venue_response(&mut map, None, Some(42), Some(false))
                .unwrap()
                .req_type,
            BitgetCancelUMOrder
        );
        assert!(
            TradeWsClient::take_venue_response(&mut map, None, Some(42), Some(false)).is_none()
        );
        assert_eq!(
            TradeWsClient::take_venue_response(&mut map, Some(7), Some(42), Some(true))
                .unwrap()
                .req_type,
            BitgetModifyUMOrder
        );
    }

    #[test]
    fn fair_cross_late_amend_cannot_consume_cancel() {
        use TradeRequestType::*;
        for (amend, cancel) in [
            (GateFuturesModifyOrder, GateFuturesCancelOrder),
            (BitgetModifyUMOrder, BitgetCancelUMOrder),
        ] {
            let mut map = fast_hash_map();
            for (id, req_type) in [(7, amend), (8, cancel)] {
                map.insert(
                    id,
                    TradeInflightMeta {
                        req_type,
                        client_order_id: 42,
                        ws_open_update_enabled: false,
                        sent_at: Instant::now(),
                    },
                );
            }
            for (id, client) in [(None, 42), (Some(8), 42), (Some(7), 45)] {
                assert!(
                    TradeWsClient::take_venue_response(&mut map, id, Some(client), Some(true))
                        .is_none()
                );
            }
            assert_eq!(TradeWsClient::take_all_modify_inflight(&mut map).len(), 1);
            assert!(
                TradeWsClient::take_venue_response(&mut map, Some(7), Some(42), Some(true))
                    .is_none()
            );
            assert_eq!(
                TradeWsClient::take_venue_response(&mut map, Some(8), Some(42), Some(false))
                    .unwrap()
                    .req_type,
                cancel
            );
        }
    }

    #[test]
    fn binance_modify_timeout_is_ambiguous_and_does_not_drain_other_actions() {
        let now = Instant::now();
        let mut inflight = fast_hash_map();
        inflight.insert(
            7,
            TradeInflightMeta {
                req_type: TradeRequestType::BinanceWsModifyUMOrder,
                client_order_id: 42,
                ws_open_update_enabled: false,
                sent_at: now - Duration::from_secs(11),
            },
        );
        inflight.insert(
            8,
            TradeInflightMeta {
                req_type: TradeRequestType::BinanceWsNewUMOrder,
                client_order_id: 43,
                ws_open_update_enabled: true,
                sent_at: now - Duration::from_secs(11),
            },
        );

        let expired = TradeWsClient::take_expired_modify_inflight(
            &mut inflight,
            now,
            Duration::from_secs(10),
        );
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].client_order_id, 42);
        assert!(inflight.contains_key(&8));

        let outcome = TradeWsClient::modify_ambiguous_outcome(
            Exchange::Binance,
            3,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            &expired[0],
            "timeout",
        );
        let body: Value = serde_json::from_str(&outcome.body).unwrap();
        assert_eq!(outcome.req_type, TradeRequestType::BinanceWsModifyUMOrder);
        assert_eq!(outcome.client_order_id, 42);
        assert_eq!(outcome.status, 503);
        assert_eq!(
            body["code"],
            order_common::trade_error_code::ACTION_RESULT_UNKNOWN
        );
        assert_eq!(body["requiresQuery"], true);
    }

    #[test]
    fn hyperliquid_new_orders_expire_at_the_local_queue_deadline() {
        let created = 1_000_000;
        let ttl = DEFAULT_HYPERLIQUID_NEW_ORDER_QUEUE_TTL_US;
        assert!(!hyperliquid_new_order_expired_at(
            TradeRequestType::HyperliquidNewUMOrder,
            created,
            created + ttl - 1,
            ttl,
        ));
        assert!(hyperliquid_new_order_expired_at(
            TradeRequestType::HyperliquidNewUMOrder,
            created,
            created + ttl,
            ttl,
        ));
        assert!(hyperliquid_new_order_expired_at(
            TradeRequestType::HyperliquidNewMarginOrder,
            0,
            created,
            ttl,
        ));
        assert!(hyperliquid_new_order_expired_at(
            TradeRequestType::HyperliquidNewMarginOrder,
            created + 1,
            created,
            ttl,
        ));
        assert!(!hyperliquid_new_order_expired_at(
            TradeRequestType::HyperliquidCancelUMOrder,
            0,
            created,
            ttl,
        ));
        assert!(!hyperliquid_new_order_expired_at(
            TradeRequestType::BinanceWsNewUMOrder,
            0,
            created,
            ttl,
        ));
    }

    #[test]
    fn parses_bitget_login_failure_control_event() {
        let payload = r#"{"event":"login","code":"30005","msg":"Login failure"}"#;
        let parsed = parse_bitget_control_event(payload).expect("control event");
        assert_eq!(parsed.0, "login");
        assert_eq!(parsed.1, "30005");
        assert_eq!(parsed.2, "Login failure");
        assert!(!parsed.3);
    }

    #[test]
    fn ignores_bitget_trade_event_in_control_parser() {
        let payload = r#"{"event":"trade","topic":"place-order","code":"0","msg":"success"}"#;
        assert!(parse_bitget_control_event(payload).is_none());
    }

    #[test]
    fn recognizes_bitget_text_pong() {
        assert!(is_bitget_pong_response("pong"));
        assert!(is_bitget_pong_response(" pong "));
        assert!(!is_bitget_pong_response(r#"{"event":"pong"}"#));
    }

    #[test]
    fn binance_ed25519_api_key_has_no_hmac_fallback() {
        let _guard = env_test_lock();
        std::env::remove_var(BINANCE_ED25519_API_KEY_ENV);
        std::env::set_var("BINANCE_API_KEY", "hmac-key");
        let err = binance_ed25519_api_key_from_env().expect_err("ed25519 key must be required");
        assert!(err.to_string().contains(BINANCE_ED25519_API_KEY_ENV));

        std::env::set_var(BINANCE_ED25519_API_KEY_ENV, " ed-key ");
        assert_eq!(binance_ed25519_api_key_from_env().unwrap(), "ed-key");
        std::env::remove_var(BINANCE_ED25519_API_KEY_ENV);
        std::env::remove_var("BINANCE_API_KEY");
    }

    #[test]
    fn gate_order_status_uses_original_client_query_id() {
        let mut query_inflight = fast_hash_map();
        query_inflight.insert(
            5303,
            QueryInflightMeta {
                req_type: QueryRequestType::GateUnifiedOrderQuery,
                client_query_id: 7956522848229523457,
                sent_at: Instant::now(),
            },
        );

        let (req_type, client_query_id) = TradeWsClient::resolve_gate_query_identity(
            &mut query_inflight,
            QueryRequestType::GateFuturesOrderQuery,
            5303,
        );

        assert_eq!(req_type, QueryRequestType::GateUnifiedOrderQuery);
        assert_eq!(client_query_id, 7956522848229523457);
        assert!(query_inflight.is_empty());
    }

    #[test]
    fn gate_order_status_falls_back_to_transport_id_without_inflight() {
        let mut query_inflight = fast_hash_map();

        let (req_type, client_query_id) = TradeWsClient::resolve_gate_query_identity(
            &mut query_inflight,
            QueryRequestType::GateFuturesOrderQuery,
            281474976710779,
        );

        assert_eq!(req_type, QueryRequestType::GateFuturesOrderQuery);
        assert_eq!(client_query_id, 281474976710779);
    }

    #[test]
    fn hyperliquid_out_of_order_transport_ids_restore_business_query_ids() {
        let mut query_inflight = fast_hash_map();
        query_inflight.insert(
            101,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidSpotStateSnapshot,
                client_query_id: 1_001,
                sent_at: Instant::now(),
            },
        );
        query_inflight.insert(
            202,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidUMQuery,
                client_query_id: 2_002,
                sent_at: Instant::now(),
            },
        );

        let second =
            TradeWsClient::take_query_inflight_by_transport_id(&mut query_inflight, 202).unwrap();
        let first =
            TradeWsClient::take_query_inflight_by_transport_id(&mut query_inflight, 101).unwrap();
        assert_eq!(second.client_query_id, 2_002);
        assert_eq!(second.req_type, QueryRequestType::HyperliquidUMQuery);
        assert_eq!(first.client_query_id, 1_001);
        assert_eq!(
            first.req_type,
            QueryRequestType::HyperliquidSpotStateSnapshot
        );
        assert!(query_inflight.is_empty());
    }

    #[test]
    fn hyperliquid_disconnect_drains_all_outstanding_queries() {
        let mut query_inflight = fast_hash_map();
        query_inflight.insert(
            101,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidSpotStateSnapshot,
                client_query_id: 1_001,
                sent_at: Instant::now(),
            },
        );
        query_inflight.insert(
            202,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidUMQuery,
                client_query_id: 2_002,
                sent_at: Instant::now(),
            },
        );

        let mut failed = TradeWsClient::drain_query_inflight(&mut query_inflight);
        failed.sort_unstable_by_key(|meta| meta.client_query_id);
        assert!(query_inflight.is_empty());
        assert_eq!(failed.len(), 2);
        assert_eq!(failed[0].client_query_id, 1_001);
        assert_eq!(failed[1].client_query_id, 2_002);
    }

    #[test]
    fn ws_capacity_counts_pending_and_inflight() {
        assert!(!TradeWsClient::at_inflight_limit(2, 2, 5));
        assert!(TradeWsClient::at_inflight_limit(2, 3, 5));
        assert!(TradeWsClient::at_inflight_limit(usize::MAX, 1, 5));
    }

    #[test]
    fn hyperliquid_capacity_combines_action_and_info_posts() {
        assert!(!TradeWsClient::at_hyperliquid_post_limit(
            20, 30, 15, 24, 90
        ));
        assert!(TradeWsClient::at_hyperliquid_post_limit(20, 30, 15, 25, 90));
        assert_eq!(
            TradeWsClient::hyperliquid_post_count(usize::MAX, 1, 1, 1),
            usize::MAX
        );
    }

    #[test]
    fn hyperliquid_timeout_removes_only_expired_posts() {
        let now = Instant::now();
        let expired_at = now.checked_sub(Duration::from_secs(11)).unwrap();
        let active_at = now.checked_sub(Duration::from_secs(9)).unwrap();
        let timeout = Duration::from_secs(10);

        let mut actions = fast_hash_map();
        actions.insert(
            101,
            TradeInflightMeta {
                req_type: TradeRequestType::HyperliquidNewUMOrder,
                client_order_id: 1_001,
                ws_open_update_enabled: false,
                sent_at: expired_at,
            },
        );
        actions.insert(
            102,
            TradeInflightMeta {
                req_type: TradeRequestType::HyperliquidCancelMarginOrder,
                client_order_id: 1_002,
                ws_open_update_enabled: false,
                sent_at: active_at,
            },
        );
        let expired_actions =
            TradeWsClient::take_expired_trade_inflight(&mut actions, now, timeout);
        assert_eq!(expired_actions.len(), 1);
        assert_eq!(expired_actions[0].client_order_id, 1_001);
        assert!(!actions.contains_key(&101));
        assert!(actions.contains_key(&102));

        let mut queries = fast_hash_map();
        queries.insert(
            201,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidUMQuery,
                client_query_id: 2_001,
                sent_at: expired_at,
            },
        );
        queries.insert(
            202,
            QueryInflightMeta {
                req_type: QueryRequestType::HyperliquidMarginQuery,
                client_query_id: 2_002,
                sent_at: active_at,
            },
        );
        let expired_queries =
            TradeWsClient::take_expired_query_inflight(&mut queries, now, timeout);
        assert_eq!(expired_queries.len(), 1);
        assert_eq!(expired_queries[0].client_query_id, 2_001);
        assert!(!queries.contains_key(&201));
        assert!(queries.contains_key(&202));
    }

    #[test]
    fn hyperliquid_send_failure_is_never_requeued() {
        assert!(!TradeWsClient::requeue_after_send_failure(
            Exchange::Hyperliquid
        ));
        assert!(TradeWsClient::requeue_after_send_failure(Exchange::Binance));
    }

    #[test]
    fn hyperliquid_action_success_is_ack_only_and_requires_new_order_oid() {
        let filled = HyperliquidActionOutcome {
            transport_id: 7,
            status: 206,
            code: 0,
            message: String::new(),
            order_id: 123,
            order_status_u8: 3,
            executed_qty: 1.25,
            response_price: 100.5,
        };
        assert_eq!(
            TradeWsClient::hyperliquid_action_tail(
                TradeRequestType::HyperliquidNewUMOrder,
                &filled
            )
            .unwrap(),
            HyperliquidActionTail {
                order_id: 123,
                ..HyperliquidActionTail::default()
            }
        );

        let cancel = HyperliquidActionOutcome {
            transport_id: 8,
            status: 206,
            code: 0,
            message: String::new(),
            order_id: 0,
            order_status_u8: 4,
            executed_qty: 0.0,
            response_price: 0.0,
        };
        assert_eq!(
            TradeWsClient::hyperliquid_action_tail(
                TradeRequestType::HyperliquidCancelUMOrder,
                &cancel
            )
            .unwrap(),
            HyperliquidActionTail::default()
        );

        let missing_oid = HyperliquidActionOutcome {
            order_id: 0,
            ..filled
        };
        assert!(TradeWsClient::hyperliquid_action_tail(
            TradeRequestType::HyperliquidNewMarginOrder,
            &missing_oid
        )
        .is_err());
    }

    #[test]
    fn hyperliquid_disconnect_drains_inflight_to_query_required_outcomes() {
        let mut inflight = fast_hash_map();
        inflight.insert(
            7,
            TradeInflightMeta {
                req_type: TradeRequestType::HyperliquidNewUMOrder,
                client_order_id: 7001,
                ws_open_update_enabled: false,
                sent_at: Instant::now(),
            },
        );
        inflight.insert(
            8,
            TradeInflightMeta {
                req_type: TradeRequestType::HyperliquidCancelMarginOrder,
                client_order_id: 8001,
                ws_open_update_enabled: false,
                sent_at: Instant::now(),
            },
        );

        let drained = TradeWsClient::drain_trade_inflight(&mut inflight);
        assert!(inflight.is_empty());
        assert_eq!(drained.len(), 2);
        for meta in drained {
            let outcome = TradeWsClient::hyperliquid_ambiguous_outcome(
                Exchange::Hyperliquid,
                3,
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                &meta,
                "connection lost",
            );
            assert_eq!(outcome.status, 503);
            assert_eq!(outcome.order_id, 0);
            assert_eq!(outcome.order_status_u8, 0);
            assert_eq!(outcome.executed_qty, 0.0);
            assert_eq!(outcome.response_price, 0.0);
            let body: Value = serde_json::from_str(&outcome.body).unwrap();
            assert_eq!(body["state"], "ambiguous");
            assert_eq!(body["requiresQuery"], true);
            assert_eq!(body["code"], ACTION_AMBIGUOUS);
        }
    }

    #[test]
    fn ws_open_update_gate_uses_typed_params_only() {
        let typed_limit = GateNewOrderParams::request_bytes_from_parts(
            TradeRequestType::GateFuturesNewOrder,
            1,
            42,
            "BTC_USDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -3, 10),
            QuantizedValue::from_parts(1, 0, 100000),
            false,
            false,
        )
        .expect("typed gate request");
        let msg = TradeRequestMsg::parse(&typed_limit).expect("gate typed msg");
        assert!(TradeWsClient::ws_open_update_enabled_for_request(&msg));

        let typed_market = GateNewOrderParams::request_bytes_from_parts(
            TradeRequestType::GateFuturesNewOrder,
            1,
            43,
            "BTC_USDT",
            Side::Buy,
            OrderType::Market,
            QuantizedValue::from_parts(1, -3, 10),
            QuantizedValue::zero(),
            false,
            false,
        )
        .expect("typed gate request");
        let msg = TradeRequestMsg::parse(&typed_market).expect("gate typed msg");
        assert!(!TradeWsClient::ws_open_update_enabled_for_request(&msg));

        let raw_json = TradeRequestMsg::create(
            TradeRequestType::GateFuturesNewOrder,
            1,
            44,
            br#"{"contract":"BTC_USDT","tif":"poc"}"#,
        )
        .expect("raw gate msg");
        assert!(!TradeWsClient::ws_open_update_enabled_for_request(
            &raw_json
        ));
    }

    #[test]
    fn ws_open_update_bitget_uses_typed_params_only() {
        let typed_limit = BitgetNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BitgetNewUMOrder,
            1,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -3, 10),
            QuantizedValue::from_parts(1, 0, 100000),
            false,
        )
        .expect("typed bitget request");
        let msg = TradeRequestMsg::parse(&typed_limit).expect("bitget typed msg");
        assert!(TradeWsClient::ws_open_update_enabled_for_request(&msg));

        let typed_market = BitgetNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BitgetNewUMOrder,
            1,
            43,
            "BTCUSDT",
            Side::Buy,
            OrderType::Market,
            QuantizedValue::from_parts(1, -3, 10),
            QuantizedValue::zero(),
            false,
        )
        .expect("typed bitget request");
        let msg = TradeRequestMsg::parse(&typed_market).expect("bitget typed msg");
        assert!(!TradeWsClient::ws_open_update_enabled_for_request(&msg));

        let raw_json = TradeRequestMsg::create(
            TradeRequestType::BitgetNewUMOrder,
            1,
            44,
            br#"{"symbol":"BTCUSDT","orderType":"limit"}"#,
        )
        .expect("raw bitget msg");
        assert!(!TradeWsClient::ws_open_update_enabled_for_request(
            &raw_json
        ));
    }

    #[test]
    fn binance_inflight_flags_use_single_typed_params_pass() {
        let limit_request = BinanceNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            1_000,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -3, 250),
            QuantizedValue::from_parts(1, 0, 100000),
            false,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .expect("typed binance limit request");
        let limit_msg = TradeRequestMsg::parse(&limit_request).expect("binance typed msg");
        let flags = TradeWsClient::inflight_request_flags(&limit_msg);
        assert!(flags.ws_open_update_enabled);

        let market_request = BinanceNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            2_000,
            43,
            "ETHUSDT",
            Side::Sell,
            OrderType::Market,
            QuantizedValue::from_parts(1, -3, 500),
            QuantizedValue::zero(),
            true,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .expect("typed binance market request");
        let market_msg = TradeRequestMsg::parse(&market_request).expect("binance typed msg");
        let flags = TradeWsClient::inflight_request_flags(&market_msg);
        assert!(!flags.ws_open_update_enabled);
    }
    #[test]
    fn reconnect_group_keeps_one_available_endpoint() {
        use std::cell::RefCell;
        use std::rc::Rc;
        use std::time::Instant;

        let states: Vec<_> = (0..3)
            .map(|_| Rc::new(RefCell::new(WsEndpointState::default())))
            .collect();
        for state in &states {
            state.borrow_mut().mark_connected();
        }
        let group = WsReconnectGroup::new(states.clone());
        let now = Instant::now();

        assert!(group.try_begin(0, now));
        assert!(!group.try_begin(1, now));
        assert!(states[0].borrow().proactive_reconnecting);

        group.finish(0);
        states[0].borrow_mut().mark_disconnected();
        assert!(group.try_begin(1, now));
        group.finish(1);
        states[1].borrow_mut().mark_disconnected();

        assert!(!group.try_begin(2, now));
        assert!(!states[2].borrow().proactive_reconnecting);
    }

    #[test]
    fn reconnect_group_serializes_proactive_reconnects() {
        use std::cell::RefCell;
        use std::rc::Rc;
        use std::time::Instant;

        let states: Vec<_> = (0..2)
            .map(|_| Rc::new(RefCell::new(WsEndpointState::default())))
            .collect();
        for state in &states {
            state.borrow_mut().mark_connected();
        }
        let group = WsReconnectGroup::new(states);
        let now = Instant::now();

        assert!(group.try_begin(0, now));
        assert!(!group.try_begin(1, now));
        group.finish(0);
        assert!(group.try_begin(1, now));
    }
}
