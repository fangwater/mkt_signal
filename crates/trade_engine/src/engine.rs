use crate::binance_fix::{
    is_binance_spot_fix_trade_request, spot_fix_enabled_from_env, BinanceSpotFixConfig,
    BinanceSpotFixHandle, BINANCE_SPOT_FIX_ENABLED_ENV,
};
use crate::bitget_query_rate_limiter::BitgetQueryRateLimiter;
use crate::config::WsConstants;
use crate::dispatcher::Dispatcher;
use crate::exec_backend::ExecBackend;
use crate::internal_terminate::{
    InternalOpenTerminateMsg, INTERNAL_OPEN_TERMINATED_ERROR_CODE, INTERNAL_OPEN_TERMINATE_TTL_US,
    ORDER_TERMINATE_PAYLOAD_LEN,
};
use crate::okex::OkexNewOrderParams;
use crate::okex_query_rate_limiter::OkexQueryRateLimiter;
use crate::query_parsers::binance_margin_order::parse_binance_margin_order_query_json;
use crate::query_parsers::binance_pm_balance_snapshot::parse_binance_pm_balance_snapshot;
use crate::query_parsers::binance_spot_account_snapshot_std::parse_binance_spot_account_snapshot_std;
use crate::query_parsers::binance_um_account_snapshot::{
    parse_binance_um_account_snapshot, parse_binance_um_account_snapshot_std,
};
use crate::query_parsers::binance_um_balance_snapshot_std::parse_binance_um_balance_snapshot_std;
use crate::query_parsers::binance_um_order::parse_binance_um_order_query_json;
use crate::query_parsers::bitget_account_balance_snapshot::parse_bitget_account_balance_snapshot;
use crate::query_parsers::bitget_capacity_snapshot::{
    parse_bitget_usdt_available_snapshot, parse_bitget_usdt_max_transferable,
};
use crate::query_parsers::bitget_order::{
    parse_bitget_order_query_json, BitgetOrderQueryParseErrorKind, BitgetOrderQueryParseResult,
};
use crate::query_parsers::bitget_positions_snapshot::parse_bitget_positions_snapshot;
use crate::query_parsers::bybit_account_balance_snapshot::parse_bybit_account_balance_snapshot;
use crate::query_parsers::bybit_order::{
    parse_bybit_order_query_json, BybitOrderQueryParseErrorKind, BybitOrderQueryParseResult,
};
use crate::query_parsers::bybit_positions_snapshot::parse_bybit_positions_snapshot_pages;
use crate::query_parsers::compact_order::ORDER_QUERY_NOT_FOUND_MARKER;
use crate::query_parsers::gate_positions_snapshot::parse_gate_positions_snapshot_with_meta;
use crate::query_parsers::gate_unified_balance_snapshot::parse_gate_unified_balance_snapshot;
use crate::query_parsers::okex_account_balance_snapshot::parse_okex_account_balance_snapshot;
use crate::query_parsers::okex_order::{
    parse_okex_order_query_json, OkexOrderQueryParseErrorKind, OkexOrderQueryParseResult,
};
use crate::query_parsers::okex_positions_snapshot::parse_okex_positions_snapshot;
use crate::query_request::{QueryRequestMsg, QueryRequestType};
use crate::query_response_handle::QueryExecOutcome;
use crate::query_type_mapping::QueryTypeMapping;
use crate::response_sink::{QueryResponseSink, TradeResponseSink};
use crate::trade_request::{
    BinanceBatchModifyOrdersParams, BinanceCancelOrderParams, BinanceMarginBorrow,
    BinanceModifyOrderParams, BinanceModifyOrderParamsRef, BinanceNewOrderParams,
    BinanceNewOrderParamsRef, BitgetNewOrderParams, GateNewOrderParams, HyperliquidNewOrderParams,
    TradeRequestIpcPayload, TradeRequestMsg, TradeRequestType,
};
use crate::trade_response_handle::TradeExecOutcome;
use crate::trade_type_mapping::TradeTypeMapping;
use crate::ws_client::{
    TradeWsClient, WsCommand, WsCommandQueue, WsEndpointHandle, WsEndpointState, WsHealthRegistry,
    WsReconnectGroup,
};
use account_common::ApiKey;
use account_common::{binance_account_mode, BinanceAccountMode};
use anyhow::{anyhow, Context, Result};
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use ipc_common::iceoryx_publisher::{
    QUERY_REQ_PAYLOAD, QUERY_RESP_PAYLOAD, QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use log::{debug, info, warn};
use mkt_parsers::msg::basic_account_msg::{get_basic_event_type, BasicAccountEventType};
use rolling_common::health_snapshot::{
    HealthSnapshotMsg, HEALTH_FLAG_CONNECTED, HEALTH_MARKET_FUTURES, HEALTH_MARKET_SPOT,
    HEALTH_SNAPSHOT_PAYLOAD_LEN, HEALTH_STATE_DISCONNECTED, HEALTH_STATE_DRAINING,
    HEALTH_STATE_HEALTHY, HEALTH_STATE_PAUSED, HEALTH_STATE_PROTECTED, HEALTH_STATE_RECONNECTING,
};
use runtime_common::exchange::Exchange;
use runtime_common::fast_hash::{fast_hash_map, FastHashMap};
use runtime_common::ipc_service_name::build_service_name;
use runtime_common::mkt_cfg::{binance_um_ip_whitelist_mode_enabled, WsRouteConfig, WsRouteKind};
use runtime_common::time_util::get_timestamp_us;
use serde_json::Value;
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{cell::RefCell, rc::Rc as StdRc};
use tokio_util::sync::CancellationToken;

const TRADE_REQ_IPC_RECV_SLOW_WARN_US: i64 = 50_000;
const ORDER_CONTROL_DRAIN_BUDGET: usize = 64;
// 单线程 runtime 上路由任务每次 poll 会连续空转这么多轮才 yield；期间连接任务
// 与 IO driver 都无法运行。64 轮把 idle 时对同线程任务的最大阻塞压到 ~2-3us，
// 同时保持 SPSC 拾取仍是亚微秒级。可用 TE_ROUTER_IDLE_SPIN_ITERS 覆盖。
const DEFAULT_TE_ROUTER_IDLE_SPIN_ITERS: usize = 64;
const NON_FAST_POLL_IDLE_SLEEP: Duration = Duration::from_millis(1);
const INTERNAL_OPEN_TERMINATE_SUMMARY_INTERVAL_SECS: u64 = 60;
const INTERNAL_OPEN_TERMINATE_SUMMARY_MAX_GROUPS: usize = 32;
const DEFAULT_TCP_HEALTH_LOG_INTERVAL_MS: u64 = 60_000;
const BINANCE_BASIC_WS_CONNECTIONS: usize = 4;
const BINANCE_BASIC_WS_RECONNECT_PERIOD_MS: u64 = 300_000;
const DEFAULT_HYPERLIQUID_WS_MAX_INFLIGHT_POSTS: usize = 90;
const HYPERLIQUID_WS_MAX_INFLIGHT_POSTS: usize = 100;
const DEFAULT_HYPERLIQUID_WS_POST_TIMEOUT_MS: u64 = 10_000;

#[derive(Debug, Default, PartialEq, Eq)]
struct TcpHealthSummary {
    endpoints: usize,
    connected: usize,
    healthy: usize,
    disconnected: usize,
    paused: usize,
    draining: usize,
    reconnecting: usize,
    protected: usize,
    spot_endpoints: usize,
    spot_connected: usize,
    futures_endpoints: usize,
    futures_connected: usize,
    window_data_segs_out: u64,
    window_retrans: u64,
    total_retrans: u64,
    rtt_us_sum: u64,
    rtt_samples: u64,
    rtt_us_max: u32,
    rttvar_us_max: u32,
    pending: u64,
    inflight: u64,
}

impl TcpHealthSummary {
    fn from_snapshots(snapshots: &[HealthSnapshotMsg]) -> Self {
        let mut summary = Self::default();
        for msg in snapshots {
            let connected = msg.flags & HEALTH_FLAG_CONNECTED != 0;
            summary.endpoints += 1;
            summary.connected += usize::from(connected);
            match msg.state {
                HEALTH_STATE_DISCONNECTED => summary.disconnected += 1,
                HEALTH_STATE_HEALTHY => summary.healthy += 1,
                HEALTH_STATE_PAUSED => summary.paused += 1,
                HEALTH_STATE_DRAINING => summary.draining += 1,
                HEALTH_STATE_RECONNECTING => summary.reconnecting += 1,
                HEALTH_STATE_PROTECTED => summary.protected += 1,
                _ => {}
            }
            match msg.market_id {
                HEALTH_MARKET_SPOT => {
                    summary.spot_endpoints += 1;
                    summary.spot_connected += usize::from(connected);
                }
                HEALTH_MARKET_FUTURES => {
                    summary.futures_endpoints += 1;
                    summary.futures_connected += usize::from(connected);
                }
                _ => {}
            }
            summary.window_data_segs_out = summary
                .window_data_segs_out
                .saturating_add(msg.window_data_segs_out);
            summary.window_retrans = summary.window_retrans.saturating_add(msg.window_retrans);
            summary.total_retrans = summary
                .total_retrans
                .saturating_add(u64::from(msg.total_retrans));
            if msg.rtt_us > 0 {
                summary.rtt_us_sum = summary.rtt_us_sum.saturating_add(u64::from(msg.rtt_us));
                summary.rtt_samples = summary.rtt_samples.saturating_add(1);
            }
            summary.rtt_us_max = summary.rtt_us_max.max(msg.rtt_us);
            summary.rttvar_us_max = summary.rttvar_us_max.max(msg.rttvar_us);
            summary.pending = summary
                .pending
                .saturating_add(u64::from(msg.pending) + u64::from(msg.query_pending));
            summary.inflight = summary
                .inflight
                .saturating_add(u64::from(msg.inflight) + u64::from(msg.query_inflight));
        }
        summary
    }

    fn window_bp(&self) -> u64 {
        if self.window_data_segs_out == 0 {
            0
        } else {
            self.window_retrans.saturating_mul(10_000) / self.window_data_segs_out
        }
    }

    fn rtt_us_avg(&self) -> u64 {
        if self.rtt_samples == 0 {
            0
        } else {
            self.rtt_us_sum / self.rtt_samples
        }
    }
}

#[derive(Clone, Debug)]
struct WsEndpointGroup {
    handles: Vec<WsEndpointHandle>,
    next_handle_idx: usize,
}

impl WsEndpointGroup {
    fn new(handles: Vec<WsEndpointHandle>) -> Self {
        Self {
            handles,
            next_handle_idx: 0,
        }
    }

    fn is_available(&self) -> bool {
        self.handles.iter().any(|handle| handle.is_available())
    }

    fn enqueue_available(&mut self, cmd: WsCommand) -> Option<usize> {
        if self.handles.is_empty() {
            return None;
        }
        let start = self.next_handle_idx % self.handles.len();
        self.next_handle_idx = (self.next_handle_idx + 1) % self.handles.len();
        for offset in 0..self.handles.len() {
            let idx = (start + offset) % self.handles.len();
            if self.handles[idx].is_available() {
                self.handles[idx].enqueue_available(cmd);
                return Some(idx);
            }
        }
        None
    }
}

fn binance_basic_ws_local_ips(local_ips: &[IpAddr]) -> Result<Vec<IpAddr>> {
    match local_ips.len() {
        1 => Ok(vec![local_ips[0]; BINANCE_BASIC_WS_CONNECTIONS]),
        2 => Ok(vec![local_ips[0], local_ips[1], local_ips[0], local_ips[1]]),
        4 => Ok(local_ips.to_vec()),
        n => Err(anyhow!(
            "Binance basic WS requires 1, 2, or 4 local IPs for {} connections; got {}",
            BINANCE_BASIC_WS_CONNECTIONS,
            n
        )),
    }
}

#[cfg(test)]
mod tcp_health_summary_tests {
    use super::TcpHealthSummary;
    use rolling_common::health_snapshot::{
        HealthSnapshotMsg, HEALTH_FLAG_CONNECTED, HEALTH_MARKET_FUTURES, HEALTH_MARKET_SPOT,
        HEALTH_STATE_DISCONNECTED, HEALTH_STATE_HEALTHY, HEALTH_STATE_PAUSED,
    };

    #[test]
    fn summarizes_endpoint_snapshots() {
        let mut spot = HealthSnapshotMsg::new(1, 0, 0);
        spot.flags = HEALTH_FLAG_CONNECTED;
        spot.market_id = HEALTH_MARKET_SPOT;
        spot.state = HEALTH_STATE_HEALTHY;
        spot.window_data_segs_out = 100;
        spot.window_retrans = 1;
        spot.total_retrans = 3;
        spot.rtt_us = 100;
        spot.rttvar_us = 20;
        spot.pending = 2;
        spot.query_inflight = 1;

        let mut futures = HealthSnapshotMsg::new(1, 1, 0);
        futures.flags = HEALTH_FLAG_CONNECTED;
        futures.market_id = HEALTH_MARKET_FUTURES;
        futures.state = HEALTH_STATE_PAUSED;
        futures.window_data_segs_out = 300;
        futures.window_retrans = 1;
        futures.total_retrans = 4;
        futures.rtt_us = 200;
        futures.rttvar_us = 30;
        futures.query_pending = 3;
        futures.inflight = 4;

        let mut disconnected = HealthSnapshotMsg::new(1, 2, 0);
        disconnected.market_id = HEALTH_MARKET_FUTURES;
        disconnected.state = HEALTH_STATE_DISCONNECTED;

        let summary = TcpHealthSummary::from_snapshots(&[spot, futures, disconnected]);

        assert_eq!(summary.endpoints, 3);
        assert_eq!(summary.connected, 2);
        assert_eq!(summary.healthy, 1);
        assert_eq!(summary.paused, 1);
        assert_eq!(summary.disconnected, 1);
        assert_eq!(summary.spot_connected, 1);
        assert_eq!(summary.spot_endpoints, 1);
        assert_eq!(summary.futures_connected, 1);
        assert_eq!(summary.futures_endpoints, 2);
        assert_eq!(summary.window_data_segs_out, 400);
        assert_eq!(summary.window_retrans, 2);
        assert_eq!(summary.window_bp(), 50);
        assert_eq!(summary.total_retrans, 7);
        assert_eq!(summary.rtt_us_avg(), 150);
        assert_eq!(summary.rtt_us_max, 200);
        assert_eq!(summary.rttvar_us_max, 30);
        assert_eq!(summary.pending, 5);
        assert_eq!(summary.inflight, 5);
    }
}

#[cfg(test)]
mod route_selection_tests {
    use super::{
        binance_basic_ws_local_ips, select_binance_um_ws_route, BinanceUmWsRouteCandidate,
        WsEndpointGroup,
    };
    use crate::ws_client::{WsCommand, WsCommandQueue, WsEndpointHandle, WsEndpointState};
    use std::cell::RefCell;
    use std::rc::Rc;

    fn candidate(base_available: bool) -> BinanceUmWsRouteCandidate {
        BinanceUmWsRouteCandidate { base_available }
    }

    fn connected_handle() -> WsEndpointHandle {
        let handle = WsEndpointHandle::new(
            WsCommandQueue::new(),
            Rc::new(RefCell::new(WsEndpointState::default())),
        );
        handle.mark_connected();
        handle
    }

    #[test]
    fn binance_basic_ws_local_ip_layout_is_fixed_width() {
        let ip0 = "172.31.0.10".parse().unwrap();
        let ip1 = "172.31.0.11".parse().unwrap();
        let ip2 = "172.31.0.12".parse().unwrap();
        let ip3 = "172.31.0.13".parse().unwrap();

        assert_eq!(
            binance_basic_ws_local_ips(&[ip0]).unwrap(),
            vec![ip0, ip0, ip0, ip0]
        );
        assert_eq!(
            binance_basic_ws_local_ips(&[ip0, ip1]).unwrap(),
            vec![ip0, ip1, ip0, ip1]
        );
        assert!(binance_basic_ws_local_ips(&[ip0, ip1, ip2]).is_err());
        assert_eq!(
            binance_basic_ws_local_ips(&[ip0, ip1, ip2, ip3]).unwrap(),
            vec![ip0, ip1, ip2, ip3]
        );
    }

    #[test]
    fn binance_um_endpoint_group_round_robins_handles() {
        let handles = vec![
            connected_handle(),
            connected_handle(),
            connected_handle(),
            connected_handle(),
        ];
        let mut group = WsEndpointGroup::new(handles);

        assert_eq!(group.enqueue_available(WsCommand::Shutdown), Some(0));
        assert_eq!(group.enqueue_available(WsCommand::Shutdown), Some(1));
        assert_eq!(group.enqueue_available(WsCommand::Shutdown), Some(2));
        assert_eq!(group.enqueue_available(WsCommand::Shutdown), Some(3));
        assert_eq!(group.enqueue_available(WsCommand::Shutdown), Some(0));
    }

    #[test]
    fn rr_route_picks_first_available_from_start() {
        let candidates = [candidate(true), candidate(true), candidate(true)];
        assert_eq!(select_binance_um_ws_route(&candidates, 1), Some(1));
    }

    #[test]
    fn rr_route_skips_unavailable_endpoints() {
        // start=0 但 0 不可用 → 轮到 1。
        let candidates = [candidate(false), candidate(true), candidate(false)];
        assert_eq!(select_binance_um_ws_route(&candidates, 0), Some(1));
    }

    #[test]
    fn rr_route_wraps_around() {
        // start=2 不可用，绕回到 0。
        let candidates = [candidate(true), candidate(false), candidate(false)];
        assert_eq!(select_binance_um_ws_route(&candidates, 2), Some(0));
    }

    #[test]
    fn rr_route_none_when_all_unavailable() {
        let candidates = [candidate(false), candidate(false)];
        assert_eq!(select_binance_um_ws_route(&candidates, 0), None);
    }

    #[test]
    fn rr_route_none_when_empty() {
        let candidates: [BinanceUmWsRouteCandidate; 0] = [];
        assert_eq!(select_binance_um_ws_route(&candidates, 0), None);
    }
}

/// WS 下单端点候选：统一只看 `is_available()`。
/// dispatch 路由下，`is_available()` 已无条件把 tcp_loss 软暂停的端点算作不可用，
/// 于是同一套 RR 选路天然绕开坏连接；RR 路由从不置软暂停，故行为不变。
#[derive(Clone, Copy, Debug)]
struct BinanceUmWsRouteCandidate {
    base_available: bool,
}

/// 统一的 round-robin 选路：从 `start` 起找到第一个可用端点的下标。
fn select_binance_um_ws_route(
    candidates: &[BinanceUmWsRouteCandidate],
    start: usize,
) -> Option<usize> {
    let len = candidates.len();
    if len == 0 {
        return None;
    }
    for offset in 0..len {
        let idx = (start + offset) % len;
        if candidates[idx].base_available {
            return Some(idx);
        }
    }
    None
}

/// 日志用：把候选可用性拼成 `[0{um=1,selected=1};1{um=0,selected=0}]`。
fn format_binance_um_route_candidates(
    candidates: &[BinanceUmWsRouteCandidate],
    selected_idx: Option<usize>,
) -> String {
    let mut out = String::from("[");
    for (idx, candidate) in candidates.iter().copied().enumerate() {
        if idx > 0 {
            out.push(';');
        }
        out.push_str(&format!(
            "{}{{avail={},selected={}}}",
            idx,
            candidate.base_available as u8,
            (selected_idx == Some(idx)) as u8
        ));
    }
    out.push(']');
    out
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct InternalOpenTerminateState {
    pub trigger_ts: i64,
    pub registered_at_us: i64,
}

pub(crate) type InternalOpenTerminateMap =
    Rc<RefCell<FastHashMap<i64, InternalOpenTerminateState>>>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct InternalOpenTerminateSummaryKey {
    symbol: String,
    dir: &'static str,
    venue: &'static str,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct InternalOpenTerminateSummaryBucket {
    count: u64,
    qty: f64,
}

pub(crate) type InternalOpenTerminateSummary =
    Rc<RefCell<FastHashMap<InternalOpenTerminateSummaryKey, InternalOpenTerminateSummaryBucket>>>;

#[derive(Debug, Clone)]
struct InternalOpenTerminateOrderMeta {
    symbol: String,
    dir: &'static str,
    venue: &'static str,
    qty: f64,
}

// 单线程 ingest：路由任务直接 poll iceoryx 订阅（无 te-ipc 线程、无 SPSC 中转）。
// fast_poll 只影响 idle 策略（spin/yield vs sleep）与慢接收告警，不再影响拓扑。
struct OrderReqIngress {
    subscriber: Subscriber<ipc::Service, TradeRequestIpcPayload, ()>,
    fast_poll: bool,
}

struct QueryReqIngress {
    subscriber: Subscriber<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()>,
}

enum OrderControlIngress {
    Disabled,
    Ipc(Subscriber<ipc::Service, [u8; ORDER_TERMINATE_PAYLOAD_LEN], ()>),
}

fn env_usize_or(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => match value.trim().parse::<usize>() {
            Ok(parsed) if parsed > 0 => parsed,
            Ok(_) => {
                warn!("{} must be > 0, using default {}", name, default);
                default
            }
            Err(err) => {
                warn!(
                    "invalid {}='{}', using default {}: {}",
                    name, value, default, err
                );
                default
            }
        },
        Err(_) => default,
    }
}

fn env_u64_or(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(value) => match value.trim().parse::<u64>() {
            Ok(parsed) if parsed > 0 => parsed,
            Ok(_) => {
                warn!("{} must be > 0, using default {}", name, default);
                default
            }
            Err(err) => {
                warn!(
                    "invalid {}='{}', using default {}: {}",
                    name, value, default, err
                );
                default
            }
        },
        Err(_) => default,
    }
}

fn parse_bool_env(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "y" | "on" => Some(true),
        "0" | "false" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

fn read_only_trade_rejection(msg: &TradeRequestMsg, exchange: Exchange) -> TradeExecOutcome {
    TradeExecOutcome {
        req_type: msg.req_type,
        client_order_id: msg.client_order_id,
        status: 403,
        body: "trade engine is in read-only mode".to_string(),
        exchange,
        order_id: 0,
        order_status_u8: 0,
        order_update_time: 0,
        executed_qty: 0.0,
        response_price: 0.0,
    }
}

fn configured_binance_ws_markets() -> (bool, bool) {
    if let Ok(Some(venue)) = runtime_common::exec_market::configured_venue() {
        return (venue == order_common::TradingVenue::BinanceFutures, false);
    }
    let venues: Vec<String> = [
        "OPEN_VENUE",
        "HEDGE_VENUE",
        "EXEC_VENUE",
        "EXEC_START_VENUE",
        "VENUE",
    ]
    .into_iter()
    .filter_map(|name| std::env::var(name).ok())
    .map(|value| value.trim().to_ascii_lowercase().replace('_', "-"))
    .filter(|value| !value.is_empty())
    .collect();
    if venues.is_empty() {
        return (true, true);
    }
    let um = venues.iter().any(|venue| venue == "binance-futures");
    let spot = venues.iter().any(|venue| venue == "binance-margin");
    (um, spot)
}

fn exec_trade_request_allowed(
    venue: order_common::TradingVenue,
    request: TradeRequestType,
) -> bool {
    use order_common::TradingVenue;
    use TradeRequestType::*;
    match venue {
        TradingVenue::BinanceFutures => matches!(
            request,
            BinanceNewUMOrder
                | BinanceNewUMConditionalOrder
                | BinanceCancelUMOrder
                | BinanceCancelAllUMOrders
                | BinanceCancelUMConditionalOrder
                | BinanceCancelAllUMConditionalOrders
                | BinanceModifyUMOrder
                | BinanceUMSetLeverage
                | BinanceWsNewUMOrder
                | BinanceWsCancelUMOrder
                | BinanceWsModifyUMOrder
                | BinanceStdModifyUMOrder
                | BinanceStdBatchModifyUMOrders
                | BinanceStdMainToUmTransfer
                | BinanceStdUmToMainTransfer
        ),
        TradingVenue::BinanceCoinFutures => matches!(
            request,
            BinanceNewCmOrder
                | BinanceCancelCmOrder
                | BinanceCmSetLeverage
                | BinancePmNewCmOrder
                | BinancePmCancelCmOrder
                | BinancePmCmSetLeverage
                | BinanceModifyCmOrder
                | BinancePmModifyCmOrder
        ),
        TradingVenue::OkexFutures => matches!(
            request,
            OkexNewUMOrder | OkexCancelUMOrder | OkexModifyUMOrder
        ),
        TradingVenue::BinanceMargin => matches!(
            request,
            BinanceNewMarginOrder
                | BinanceCancelMarginOrder
                | BinanceLtpNewSpotOrder
                | BinanceLtpCancelSpotOrder
                | BinanceWsNewMarginOrder
                | BinanceWsCancelMarginOrder
        ),
        TradingVenue::OkexMargin => matches!(request, OkexNewMarginOrder | OkexCancelMarginOrder),
        TradingVenue::BybitFutures => matches!(request, BybitNewUMOrder | BybitCancelUMOrder),
        TradingVenue::BitgetFutures => matches!(
            request,
            BitgetNewUMOrder | BitgetCancelUMOrder | BitgetModifyUMOrder
        ),
        TradingVenue::GateFutures => matches!(
            request,
            GateFuturesNewOrder | GateFuturesCancelOrder | GateFuturesModifyOrder
        ),
        venue if venue.is_cqg() => matches!(request, CqgNewOrder | CqgCancelOrder),
        _ => false,
    }
}

fn exec_query_request_allowed(
    venue: order_common::TradingVenue,
    request: QueryRequestType,
) -> bool {
    use order_common::TradingVenue;
    use QueryRequestType::*;
    match venue {
        // Portfolio balance and risk are shared collateral, not another market's positions.
        TradingVenue::BinanceFutures => matches!(
            request,
            BinanceUMQuery
                | BinanceWsUMQuery
                | BinanceUmApiTradingStatusStd
                | BinancePmUmApiTradingStatus
                | BinancePmBalanceSnapshot
                | BinancePmAccountSnapshot
                | BinanceUmAccountSnapshot
                | BinanceUmBalanceSnapshotStd
                | BinanceUmAccountSnapshotStd
        ),
        TradingVenue::BinanceCoinFutures => matches!(
            request,
            BinanceCmQuery
                | BinancePmCmQuery
                | BinancePmBalanceSnapshot
                | BinancePmAccountSnapshot
                | BinanceCmBalanceSnapshotStd
                | BinanceCmAccountSnapshotStd
                | BinancePmCmAccountSnapshot
        ),
        TradingVenue::BinanceMargin => matches!(
            request,
            BinanceMarginQuery
                | BinanceWsMarginQuery
                | BinancePmBalanceSnapshot
                | BinancePmAccountSnapshot
                | BinanceSpotAccountSnapshotStd
        ),
        TradingVenue::OkexMargin => matches!(
            request,
            OkexMarginQuery | OkexAccountBalanceSnapshot | OkexUsdtAvailableSnapshot
        ),
        TradingVenue::OkexFutures => matches!(
            request,
            OkexUMQuery
                | OkexAccountBalanceSnapshot
                | OkexPositionsSnapshot
                | OkexUsdtAvailableSnapshot
        ),
        TradingVenue::BybitFutures => matches!(
            request,
            BybitUMQuery | BybitAccountBalanceSnapshot | BybitPositionsSnapshot
        ),
        TradingVenue::BitgetFutures => matches!(
            request,
            BitgetUMQuery
                | BitgetAccountBalanceSnapshot
                | BitgetPositionsSnapshot
                | BitgetUsdtAvailableSnapshot
        ),
        TradingVenue::GateFutures => matches!(
            request,
            GateFuturesOrderQuery
                | GateUnifiedBalanceSnapshot
                | GateUnifiedPositionsSnapshot
                | GateUnifiedUsdtAvailableSnapshot
        ),
        venue if venue.is_cqg() => matches!(request, CqgOrderStatus | CqgHistoricalOrders),
        _ => false,
    }
}

fn enable_ipc_fast_poll() -> bool {
    for name in ["enable_ipc_fast_poll", "ENABLE_IPC_FAST_POLL"] {
        if let Ok(value) = std::env::var(name) {
            if let Some(enabled) = parse_bool_env(&value) {
                return enabled;
            }
            warn!(
                "invalid {}='{}', treating enable_ipc_fast_poll as disabled",
                name, value
            );
            return false;
        }
    }
    false
}

fn router_idle_spin_iters(fast_poll: bool) -> usize {
    if !fast_poll {
        return 0;
    }

    env_usize_or(
        "TE_ROUTER_IDLE_SPIN_ITERS",
        DEFAULT_TE_ROUTER_IDLE_SPIN_ITERS,
    )
}

fn parse_trade_request_payload(
    payload: &TradeRequestIpcPayload,
    fast_poll: bool,
) -> Option<TradeRequestMsg> {
    let Some(raw) = payload.as_request_slice() else {
        warn!(
            "invalid trade request ipc payload (capacity={})",
            TradeRequestIpcPayload::CAPACITY
        );
        return None;
    };
    let mut msg = match crate::trade_request::TradeRequestMsg::parse(raw) {
        Some(msg) => msg,
        None => {
            warn!("invalid trade request binary payload (len={})", raw.len());
            return None;
        }
    };
    let ipc_recv = Instant::now();
    if fast_poll {
        let ipc_recv_us = get_timestamp_us();
        let create_to_ipc_recv_us = ipc_recv_us.saturating_sub(msg.create_time);
        if msg.create_time > 0 && create_to_ipc_recv_us >= TRADE_REQ_IPC_RECV_SLOW_WARN_US {
            warn!(
                "IpcIngressLatency: trade ipc_recv_slow req_type={:?} client_order_id={} params_len={} create_time_us={} ipc_thread_recv_us={} create_to_ipc_thread_recv_us={}",
                msg.req_type,
                msg.client_order_id,
                msg.params.len(),
                msg.create_time,
                ipc_recv_us,
                create_to_ipc_recv_us
            );
        }
    }
    msg.ipc_recv = Some(ipc_recv);
    Some(msg)
}

type RestParamPairs = Vec<(String, String)>;

fn sorted_rest_pairs(mut pairs: RestParamPairs) -> RestParamPairs {
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    pairs
}

fn push_or_replace_pair(pairs: &mut RestParamPairs, key: String, value: String) {
    if key == "timestamp" || key == "recvWindow" || key == "signature" {
        return;
    }
    if let Some((_, existing_value)) = pairs
        .iter_mut()
        .find(|(existing_key, _)| existing_key == &key)
    {
        *existing_value = value;
    } else {
        pairs.push((key, value));
    }
}

fn parse_urlencoded_rest_pairs(raw: &[u8], context: &str) -> Result<RestParamPairs> {
    let raw = std::str::from_utf8(raw)
        .with_context(|| format!("{context} params must be utf-8 urlencoded pairs"))?;
    let mut pairs = Vec::with_capacity(8);
    for (key, value) in url::form_urlencoded::parse(raw.as_bytes()) {
        push_or_replace_pair(&mut pairs, key.into_owned(), value.into_owned());
    }
    Ok(sorted_rest_pairs(pairs))
}

fn binance_std_transfer_direction(req_type: TradeRequestType) -> Option<&'static str> {
    match req_type {
        TradeRequestType::BinanceStdMainToUmTransfer => Some("MAIN_UMFUTURE"),
        TradeRequestType::BinanceStdUmToMainTransfer => Some("UMFUTURE_MAIN"),
        _ => None,
    }
}

fn binance_std_usdt_transfer_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    let direction = binance_std_transfer_direction(msg.req_type).ok_or_else(|| {
        anyhow!(
            "unsupported Binance standard transfer req_type={:?}",
            msg.req_type
        )
    })?;
    let pairs = parse_urlencoded_rest_pairs(&msg.params, "Binance standard USDT transfer request")?;
    let amount = pairs
        .iter()
        .find(|(key, _)| key == "amount")
        .map(|(_, value)| value.as_str())
        .ok_or_else(|| anyhow!("Binance standard USDT transfer requires amount"))?;
    let parsed_amount = amount.parse::<f64>().with_context(|| {
        format!("Binance standard USDT transfer amount must be numeric: {amount}")
    })?;
    if !parsed_amount.is_finite() || parsed_amount <= 0.0 {
        return Err(anyhow!(
            "Binance standard USDT transfer amount must be positive: {amount}"
        ));
    }

    Ok(sorted_rest_pairs(vec![
        ("amount".to_string(), amount.to_string()),
        ("asset".to_string(), "USDT".to_string()),
        ("type".to_string(), direction.to_string()),
    ]))
}

fn binance_new_order_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    let params = BinanceNewOrderParamsRef::from_bytes(&msg.params).ok_or_else(|| {
        anyhow!(
            "Binance REST new order requires typed params, req_type={:?}",
            msg.req_type
        )
    })?;
    let is_margin = msg.req_type == TradeRequestType::BinanceNewMarginOrder;
    let mut pairs = Vec::with_capacity(10);

    pairs.push((
        "newClientOrderId".to_string(),
        msg.client_order_id.to_string(),
    ));
    if params.ws_response_full {
        pairs.push(("newOrderRespType".to_string(), "FULL".to_string()));
    }
    if params.order_type.is_limit() {
        pairs.push(("price".to_string(), params.price_qv.decimal_string()));
    }
    pairs.push(("quantity".to_string(), params.quantity_qv.decimal_string()));
    if !is_margin {
        pairs.push(("reduceOnly".to_string(), params.reduce_only.to_string()));
    }
    pairs.push(("side".to_string(), params.side.as_str().to_string()));
    if is_margin && params.margin_borrow.auto_borrows() {
        pairs.push(("sideEffectType".to_string(), "MARGIN_BUY".to_string()));
        if params.margin_borrow == BinanceMarginBorrow::KeepOnCancel {
            pairs.push(("autoRepayAtCancel".to_string(), "false".to_string()));
        }
    }
    pairs.push(("symbol".to_string(), params.symbol.to_string()));
    if params.order_type.is_limit() {
        pairs.push((
            "timeInForce".to_string(),
            if is_margin { "GTC" } else { "GTX" }.to_string(),
        ));
    }
    pairs.push(("type".to_string(), params.order_type.as_str().to_string()));
    Ok(pairs)
}

fn binance_cancel_order_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    let params = BinanceCancelOrderParams::from_bytes(&msg.params).ok_or_else(|| {
        anyhow!(
            "Binance REST cancel order requires typed params, req_type={:?}",
            msg.req_type
        )
    })?;
    Ok(vec![
        (
            "origClientOrderId".to_string(),
            params.orig_client_order_id.to_string(),
        ),
        ("symbol".to_string(), params.symbol),
    ])
}

fn binance_modify_order_rest_pairs_from_ref(
    params: &BinanceModifyOrderParamsRef<'_>,
) -> RestParamPairs {
    let mut pairs = Vec::with_capacity(8);
    if let Some(modify_id) = params.modify_id {
        pairs.push(("modifyId".to_string(), modify_id.to_string()));
    }
    if params.order_id > 0 {
        pairs.push(("orderId".to_string(), params.order_id.to_string()));
    }
    if params.orig_client_order_id > 0 {
        pairs.push((
            "origClientOrderId".to_string(),
            params.orig_client_order_id.to_string(),
        ));
    }
    if let Some(price_match) = params.price_match.as_str() {
        pairs.push(("priceMatch".to_string(), price_match.to_string()));
    } else {
        pairs.push(("price".to_string(), params.price_qv.decimal_string()));
    }
    pairs.push(("quantity".to_string(), params.quantity_qv.decimal_string()));
    pairs.push(("side".to_string(), params.side.as_str().to_string()));
    pairs.push(("symbol".to_string(), params.symbol.to_string()));
    sorted_rest_pairs(pairs)
}

fn binance_modify_order_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    let params = BinanceModifyOrderParamsRef::from_bytes(&msg.params).ok_or_else(|| {
        anyhow!(
            "Binance REST modify order requires valid typed params, req_type={:?}",
            msg.req_type
        )
    })?;
    let owned = BinanceModifyOrderParams::from_bytes(&msg.params)
        .ok_or_else(|| anyhow!("invalid Binance REST modify order values"))?;
    debug_assert_eq!(owned.symbol, params.symbol);
    Ok(binance_modify_order_rest_pairs_from_ref(&params))
}

fn binance_batch_modify_order_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    let params = BinanceBatchModifyOrdersParams::from_bytes(&msg.params)
        .ok_or_else(|| anyhow!("Binance REST batch modify requires 1..=5 valid typed orders"))?;
    let batch_orders = params
        .orders
        .iter()
        .map(|order| {
            let raw = order
                .to_bytes()
                .ok_or_else(|| anyhow!("invalid Binance batch order"))?;
            let params = BinanceModifyOrderParamsRef::from_bytes(&raw)
                .ok_or_else(|| anyhow!("invalid Binance batch order encoding"))?;
            Ok(binance_modify_order_rest_pairs_from_ref(&params)
                .into_iter()
                .map(|(key, value)| (key, Value::String(value)))
                .collect::<serde_json::Map<String, Value>>())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(vec![(
        "batchOrders".to_string(),
        serde_json::to_string(&batch_orders).with_context(|| "serialize Binance batchOrders")?,
    )])
}

fn json_i64(value: Option<&Value>) -> i64 {
    value
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
                .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        })
        .unwrap_or(0)
}

fn json_f64(value: Option<&Value>) -> f64 {
    value
        .and_then(|value| {
            value
                .as_f64()
                .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        })
        .unwrap_or(0.0)
}

fn binance_order_status_u8(value: Option<&Value>) -> u8 {
    match value.and_then(Value::as_str).unwrap_or_default() {
        "NEW" => 1,
        "PARTIALLY_FILLED" => 2,
        "FILLED" => 3,
        "CANCELED" | "CANCELLED" => 4,
        "EXPIRED" => 5,
        "EXPIRED_IN_MATCH" => 6,
        _ => 0,
    }
}

fn binance_unknown_trade_result_body(message: &str) -> String {
    serde_json::json!({
        "code": order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
        "msg": message,
    })
    .to_string()
}

fn binance_batch_modify_outcomes(
    params: &BinanceBatchModifyOrdersParams,
    status: u16,
    body: &str,
    exchange: Exchange,
) -> Vec<TradeExecOutcome> {
    let parsed = (200..300)
        .contains(&(status as u32))
        .then(|| serde_json::from_str::<Value>(body).ok())
        .flatten()
        .and_then(|value| value.as_array().cloned())
        .filter(|items| items.len() == params.orders.len());

    params
        .orders
        .iter()
        .enumerate()
        .map(|(index, order)| {
            let item = parsed.as_ref().and_then(|items| items.get(index));
            let (item_status, item_body) = if status == 0 {
                (
                    0,
                    binance_unknown_trade_result_body(&format!(
                        "Binance batch modify transport error: {body}"
                    )),
                )
            } else if !(200..300).contains(&(status as u32)) {
                (status, body.to_string())
            } else if let Some(item) = item {
                (status, item.to_string())
            } else {
                (
                    502,
                    binance_unknown_trade_result_body(
                        "Binance batch modify response is not an array matching the request count",
                    ),
                )
            };
            TradeExecOutcome {
                req_type: TradeRequestType::BinanceStdBatchModifyUMOrders,
                client_order_id: order.response_client_order_id,
                status: item_status,
                body: item_body,
                exchange,
                order_id: json_i64(item.and_then(|item| item.get("orderId"))),
                order_status_u8: binance_order_status_u8(item.and_then(|item| item.get("status"))),
                order_update_time: json_i64(
                    item.and_then(|item| {
                        item.get("updateTime").or_else(|| item.get("transactTime"))
                    }),
                ),
                executed_qty: json_f64(item.and_then(|item| item.get("executedQty"))),
                response_price: json_f64(item.and_then(|item| item.get("price"))),
            }
        })
        .collect()
}

fn binance_trade_transport_error_body(msg: &TradeRequestMsg, message: &str) -> String {
    let fr_borrow_order = msg.req_type == TradeRequestType::BinanceNewMarginOrder
        && BinanceNewOrderParamsRef::from_bytes(&msg.params)
            .is_some_and(|params| params.margin_borrow == BinanceMarginBorrow::KeepOnCancel);
    if matches!(
        msg.req_type,
        TradeRequestType::BinanceModifyUMOrder
            | TradeRequestType::BinanceStdModifyUMOrder
            | TradeRequestType::BinanceStdBatchModifyUMOrders
            | TradeRequestType::BinanceModifyCmOrder
            | TradeRequestType::BinancePmModifyCmOrder
    ) || fr_borrow_order
    {
        binance_unknown_trade_result_body(message)
    } else {
        message.to_string()
    }
}

fn trade_request_rest_pairs(msg: &TradeRequestMsg) -> Result<RestParamPairs> {
    match msg.req_type {
        TradeRequestType::BinanceNewUMOrder
        | TradeRequestType::BinanceNewMarginOrder
        | TradeRequestType::BinanceNewCmOrder
        | TradeRequestType::BinancePmNewCmOrder => binance_new_order_rest_pairs(msg),
        TradeRequestType::BinanceCancelUMOrder
        | TradeRequestType::BinanceCancelMarginOrder
        | TradeRequestType::BinanceCancelCmOrder
        | TradeRequestType::BinancePmCancelCmOrder => binance_cancel_order_rest_pairs(msg),
        TradeRequestType::BinanceModifyUMOrder
        | TradeRequestType::BinanceStdModifyUMOrder
        | TradeRequestType::BinanceModifyCmOrder
        | TradeRequestType::BinancePmModifyCmOrder => binance_modify_order_rest_pairs(msg),
        TradeRequestType::BinanceStdBatchModifyUMOrders => {
            binance_batch_modify_order_rest_pairs(msg)
        }
        TradeRequestType::BinanceStdMainToUmTransfer
        | TradeRequestType::BinanceStdUmToMainTransfer => binance_std_usdt_transfer_rest_pairs(msg),
        _ => parse_urlencoded_rest_pairs(&msg.params, "Binance REST trade request"),
    }
}

fn query_request_rest_pairs(msg: &QueryRequestMsg) -> Result<RestParamPairs> {
    parse_urlencoded_rest_pairs(&msg.params, "Binance REST query request")
}

fn parse_query_request_payload(payload: &[u8]) -> Option<QueryRequestMsg> {
    let Some(actual_len) = request_payload_len(payload) else {
        warn!(
            "invalid query request binary payload (min_len=24, buf_len={})",
            payload.len()
        );
        return None;
    };
    let msg = match crate::query_request::QueryRequestMsg::parse(&payload[..actual_len]) {
        Some(msg) => msg,
        None => {
            warn!("invalid query request binary payload (len={})", actual_len);
            return None;
        }
    };
    Some(msg)
}

fn parse_internal_open_terminate_payload(
    payload: &[u8],
    fast_poll: bool,
) -> Option<InternalOpenTerminateMsg> {
    let msg = InternalOpenTerminateMsg::parse(payload)?;
    if fast_poll {
        let ipc_recv_us = get_timestamp_us();
        let create_to_ipc_recv_us = ipc_recv_us.saturating_sub(msg.create_time);
        if msg.create_time > 0 && create_to_ipc_recv_us >= TRADE_REQ_IPC_RECV_SLOW_WARN_US {
            warn!(
                "IpcIngressLatency: internal_open_terminate ipc_recv_slow client_order_id={} create_time_us={} ipc_thread_recv_us={} create_to_ipc_thread_recv_us={}",
                msg.client_order_id,
                msg.create_time,
                ipc_recv_us,
                create_to_ipc_recv_us
            );
        }
    }
    Some(msg)
}

pub(crate) fn recv_trade_req_from_ipc(
    subscriber: &Subscriber<ipc::Service, TradeRequestIpcPayload, ()>,
    fast_poll: bool,
) -> Option<TradeRequestMsg> {
    match subscriber.receive() {
        Ok(Some(sample)) => {
            let msg = parse_trade_request_payload(sample.payload(), fast_poll);
            drop(sample);
            msg
        }
        Ok(None) => None,
        Err(err) => {
            warn!("trade request receive error: {err}");
            None
        }
    }
}

pub(crate) fn recv_query_req_from_ipc(
    subscriber: &Subscriber<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()>,
) -> Option<QueryRequestMsg> {
    match subscriber.receive() {
        Ok(Some(sample)) => {
            let msg = parse_query_request_payload(sample.payload());
            drop(sample);
            msg
        }
        Ok(None) => None,
        Err(err) => {
            warn!("query request receive error: {err}");
            None
        }
    }
}

fn recv_order_control_from_ipc(
    subscriber: &Subscriber<ipc::Service, [u8; ORDER_TERMINATE_PAYLOAD_LEN], ()>,
) -> Option<InternalOpenTerminateMsg> {
    match subscriber.receive() {
        Ok(Some(sample)) => {
            // control ingress 只在 fast_poll 部署下启用，慢接收告警恒开。
            let msg = parse_internal_open_terminate_payload(sample.payload(), true);
            drop(sample);
            msg
        }
        Ok(None) => None,
        Err(err) => {
            warn!("internal open terminate receive error: {err}");
            None
        }
    }
}

impl OrderReqIngress {
    fn try_recv(&mut self) -> Option<TradeRequestMsg> {
        recv_trade_req_from_ipc(&self.subscriber, self.fast_poll)
    }
}

impl QueryReqIngress {
    fn try_recv(&mut self) -> Option<QueryRequestMsg> {
        recv_query_req_from_ipc(&self.subscriber)
    }
}

impl OrderControlIngress {
    fn try_recv(&mut self) -> Option<InternalOpenTerminateMsg> {
        match self {
            Self::Disabled => None,
            Self::Ipc(subscriber) => recv_order_control_from_ipc(subscriber),
        }
    }
}

fn request_payload_len(payload: &[u8]) -> Option<usize> {
    // Layout: u32 msg_type, u32 params_length, i64 create_time, i64 client_id, params...
    if payload.len() < 24 {
        return None;
    }
    let params_len = u32::from_le_bytes(payload[4..8].try_into().ok()?) as usize;
    let total = 24usize.saturating_add(params_len);
    if total == 0 || total > payload.len() {
        return None;
    }
    Some(total)
}

fn summarize_bybit_response(body: &str) -> String {
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return format!("non_json body_len={}", body.len());
    };

    let ret_code = v
        .get("retCode")
        .and_then(|x| x.as_i64())
        .map(|x| x.to_string())
        .unwrap_or_else(|| "NA".to_string());
    let ret_msg = v
        .get("retMsg")
        .and_then(|x| x.as_str())
        .unwrap_or("<missing>");

    let list_len = v
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(|x| x.as_array())
        .map(|x| x.len().to_string())
        .unwrap_or_else(|| "NA".to_string());

    format!(
        "retCode={} retMsg={} result.list.len={} body_len={}",
        ret_code,
        ret_msg,
        list_len,
        body.len()
    )
}

fn register_internal_open_terminate(
    internal_terminates: &InternalOpenTerminateMap,
    msg: InternalOpenTerminateMsg,
) {
    let now_us = get_timestamp_us();
    internal_terminates.borrow_mut().insert(
        msg.client_order_id,
        InternalOpenTerminateState {
            trigger_ts: msg.trigger_ts,
            registered_at_us: now_us,
        },
    );
    debug!(
        "internal open terminate registered client_order_id={} trigger_ts={} registered_at_us={}",
        msg.client_order_id, msg.trigger_ts, now_us
    );
}

fn prune_internal_open_terminates(internal_terminates: &InternalOpenTerminateMap, now_us: i64) {
    internal_terminates
        .borrow_mut()
        .retain(|client_order_id, state| {
            let keep =
                now_us.saturating_sub(state.registered_at_us) <= INTERNAL_OPEN_TERMINATE_TTL_US;
            if !keep {
                debug!(
                    "internal open terminate expired client_order_id={} trigger_ts={} registered_at_us={} now_us={}",
                    client_order_id, state.trigger_ts, state.registered_at_us, now_us
                );
            }
            keep
        });
}

fn drain_order_control_ingress(
    ingress: &mut OrderControlIngress,
    internal_terminates: &InternalOpenTerminateMap,
) -> bool {
    let mut did_work = false;
    if !internal_terminates.borrow().is_empty() {
        prune_internal_open_terminates(internal_terminates, get_timestamp_us());
    }
    for _ in 0..ORDER_CONTROL_DRAIN_BUDGET {
        let Some(msg) = ingress.try_recv() else {
            break;
        };
        did_work = true;
        register_internal_open_terminate(internal_terminates, msg);
    }
    did_work
}

fn decode_internal_open_terminate_order_meta(
    msg: &TradeRequestMsg,
) -> Option<InternalOpenTerminateOrderMeta> {
    match msg.req_type {
        TradeRequestType::BinanceNewUMOrder | TradeRequestType::BinanceWsNewUMOrder => {
            let params = BinanceNewOrderParams::from_bytes(msg.limit_params()?.0)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "binance_um",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BinanceNewMarginOrder
        | TradeRequestType::BinanceWsNewMarginOrder
        | TradeRequestType::BinanceLtpNewSpotOrder => {
            let params = BinanceNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "binance_margin",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::OkexNewUMOrder => {
            let params = OkexNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "okex_um",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::OkexNewMarginOrder => {
            let params = OkexNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "okex_margin",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::GateFuturesNewOrder => {
            let params = GateNewOrderParams::from_bytes(msg.limit_params()?.0)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "gate_futures",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::GateUnifiedNewOrder => {
            let params = GateNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "gate_unified",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BybitNewUMOrder => {
            let params = crate::bybit::BybitNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "bybit_um",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BybitNewMarginOrder => {
            let params = crate::bybit::BybitNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "bybit_margin",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BitgetNewUMOrder => {
            let params = BitgetNewOrderParams::from_bytes(msg.limit_params()?.0)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "bitget_um",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BitgetNewCoinFuturesOrder => {
            let params = BitgetNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: "bitget_coin_futures",
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::BitgetNewMarginOrder | TradeRequestType::BitgetNewSpotOrder => {
            let params = BitgetNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: if msg.req_type == TradeRequestType::BitgetNewSpotOrder {
                    "bitget_spot"
                } else {
                    "bitget_margin"
                },
                qty: params.quantity_qv.get_val(),
            })
        }
        TradeRequestType::HyperliquidNewUMOrder | TradeRequestType::HyperliquidNewMarginOrder => {
            let params = HyperliquidNewOrderParams::from_bytes(&msg.params)?;
            Some(InternalOpenTerminateOrderMeta {
                symbol: params.symbol,
                dir: params.side.as_str(),
                venue: if msg.req_type == TradeRequestType::HyperliquidNewUMOrder {
                    "hyperliquid_perp"
                } else {
                    "hyperliquid_spot"
                },
                qty: params.quantity_qv.get_val(),
            })
        }
        _ => None,
    }
}

pub(crate) fn record_internal_open_terminate_summary(
    summary: &InternalOpenTerminateSummary,
    msg: &TradeRequestMsg,
) {
    let Some(meta) = decode_internal_open_terminate_order_meta(msg) else {
        return;
    };
    let key = InternalOpenTerminateSummaryKey {
        symbol: meta.symbol,
        dir: meta.dir,
        venue: meta.venue,
    };
    let mut summary = summary.borrow_mut();
    let bucket = summary.entry(key).or_default();
    bucket.count = bucket.count.saturating_add(1);
    bucket.qty += meta.qty;
}

fn flush_internal_open_terminate_summary(summary: &InternalOpenTerminateSummary) {
    let mut summary = summary.borrow_mut();
    if summary.is_empty() {
        return;
    }

    let mut items: Vec<_> = summary.drain().collect();
    items.sort_by(|(left_key, left_bucket), (right_key, right_bucket)| {
        right_bucket
            .count
            .cmp(&left_bucket.count)
            .then_with(|| left_key.venue.cmp(right_key.venue))
            .then_with(|| left_key.symbol.cmp(&right_key.symbol))
            .then_with(|| left_key.dir.cmp(right_key.dir))
    });

    let total_count: u64 = items.iter().map(|(_, bucket)| bucket.count).sum();
    let total_qty: f64 = items.iter().map(|(_, bucket)| bucket.qty).sum();
    let truncated = items
        .len()
        .saturating_sub(INTERNAL_OPEN_TERMINATE_SUMMARY_MAX_GROUPS);
    let details = items
        .iter()
        .take(INTERNAL_OPEN_TERMINATE_SUMMARY_MAX_GROUPS)
        .map(|(key, bucket)| {
            format!(
                "{{venue={} symbol={} dir={} count={} qty={:.8}}}",
                key.venue, key.symbol, key.dir, bucket.count, bucket.qty
            )
        })
        .collect::<Vec<_>>()
        .join(",");

    info!(
        "InternalOpenTerminateSummary: window_s={} total_count={} total_qty={:.8} groups={} truncated_groups={} details=[{}]",
        INTERNAL_OPEN_TERMINATE_SUMMARY_INTERVAL_SECS,
        total_count,
        total_qty,
        items.len(),
        truncated,
        details
    );
}

pub(crate) fn take_internal_open_terminate(
    internal_terminates: &InternalOpenTerminateMap,
    client_order_id: i64,
) -> Option<InternalOpenTerminateState> {
    internal_terminates.borrow_mut().remove(&client_order_id)
}

pub(crate) fn internal_open_terminated_outcome(
    req_type: TradeRequestType,
    client_order_id: i64,
    exchange: Exchange,
    state: InternalOpenTerminateState,
    stage: &'static str,
) -> TradeExecOutcome {
    let body = serde_json::json!({
        "transport": "internal",
        "state": "terminated",
        "code": INTERNAL_OPEN_TERMINATED_ERROR_CODE,
        "msg": "arb open internal terminate before exchange send",
        "reason": "arb open internal terminate before exchange send",
        "stage": stage,
        "clientOrderId": client_order_id,
        "triggerTs": state.trigger_ts,
        "registeredAtUs": state.registered_at_us,
        "ttlUs": INTERNAL_OPEN_TERMINATE_TTL_US,
    })
    .to_string();
    TradeExecOutcome {
        req_type,
        client_order_id,
        status: 499,
        body,
        exchange,
        order_id: 0,
        order_status_u8: 0,
        order_update_time: 0,
        executed_qty: 0.0,
        response_price: 0.0,
    }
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

async fn join_or_abort(name: &str, mut handle: tokio::task::JoinHandle<()>) {
    match tokio::time::timeout(Duration::from_secs(2), &mut handle).await {
        Ok(Ok(())) => info!("trade_engine worker stopped: {}", name),
        Ok(Err(err)) => warn!("trade_engine worker join error ({}): {}", name, err),
        Err(_) => {
            warn!("trade_engine worker shutdown timeout, aborting: {}", name);
            handle.abort();
            let _ = handle.await;
        }
    }
}

/// What one engine instance may do. Several can share a process, so the venue is
/// passed in instead of read from the process-wide Exec settings.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Standalone,
    /// Queries only; every trading request is rejected.
    Observer(order_common::TradingVenue),
    /// One futures venue among others on a pinned, always polling thread.
    Cross(order_common::TradingVenue),
}

impl Role {
    fn venue(self) -> Option<order_common::TradingVenue> {
        match self {
            Role::Standalone => None,
            Role::Observer(venue) | Role::Cross(venue) => Some(venue),
        }
    }
}

pub struct TradeEngine {
    /// Tests only: the exchange WebSocket to use, without account checks.
    mock_ws: Option<String>,
    local_ips: Vec<IpAddr>,
    accounts: Vec<ApiKey>,
    binance_um_whitelist_ip: Option<IpAddr>,
    ws_route: WsRouteConfig,
}

impl TradeEngine {
    pub fn new(
        local_ips: Vec<IpAddr>,
        accounts: Vec<ApiKey>,
        binance_um_whitelist_ip: Option<IpAddr>,
        ws_route: WsRouteConfig,
    ) -> Self {
        Self {
            local_ips,
            accounts,
            binance_um_whitelist_ip,
            ws_route,
            mock_ws: None,
        }
    }

    #[doc(hidden)]
    pub fn with_mock_ws(mut self, url: String) -> Self {
        self.mock_ws = Some(url);
        self
    }

    fn ws_url(&self, url: &str) -> String {
        self.mock_ws.clone().unwrap_or_else(|| url.to_string())
    }

    pub async fn run(self, exchange: Exchange) -> Result<()> {
        self.run_with_shutdown(exchange, CancellationToken::new())
            .await
    }

    pub async fn run_with_shutdown(
        self,
        exchange: Exchange,
        shutdown: CancellationToken,
    ) -> Result<()> {
        self.run_inner(exchange, shutdown, Role::Standalone).await
    }

    /// The caller supplies a futures venue per runtime. Never switch the
    /// process-wide Exec market to launch the next account.
    pub async fn run_futures_observer(
        self,
        venue: order_common::TradingVenue,
        shutdown: CancellationToken,
    ) -> Result<()> {
        use order_common::TradingVenue;
        anyhow::ensure!(
            matches!(
                venue,
                TradingVenue::BinanceFutures
                    | TradingVenue::BitgetFutures
                    | TradingVenue::GateFutures
            ),
            "unsupported futures observer market"
        );
        let exchange =
            Exchange::from_str(venue.trade_engine_exchange()).context("unknown exchange")?;
        self.run_inner(exchange, shutdown, Role::Observer(venue))
            .await
    }

    /// Trades one futures venue next to other engines on the same thread.
    /// Returns an error when any of its workers dies, so the caller can restart it.
    pub async fn run_cross(
        self,
        venue: order_common::TradingVenue,
        shutdown: CancellationToken,
    ) -> Result<()> {
        use order_common::TradingVenue::*;
        anyhow::ensure!(
            matches!(
                venue,
                BinanceFutures | OkexFutures | BitgetFutures | GateFutures | BybitFutures
            ),
            "unsupported cross trading market {}",
            venue.data_pub_slug()
        );
        let exchange =
            Exchange::from_str(venue.trade_engine_exchange()).context("unknown exchange")?;
        self.run_inner(exchange, shutdown, Role::Cross(venue)).await
    }

    async fn run_inner(
        self,
        exchange: Exchange,
        shutdown: CancellationToken,
        role: Role,
    ) -> Result<()> {
        let configured = runtime_common::exec_market::configured_venue()?;
        anyhow::ensure!(
            configured.is_none() || role == Role::Standalone,
            "EXEC_VENUE conflicts with a caller-supplied market"
        );
        let exec_venue = role.venue().or(configured);
        if let Some(venue) = exec_venue {
            anyhow::ensure!(
                venue.trade_engine_exchange() == exchange.as_str(),
                "Exec market {} does not match trade engine exchange {}",
                venue.data_pub_slug(),
                exchange
            );
        }
        if !matches!(
            exchange,
            Exchange::Binance
                | Exchange::Okex
                | Exchange::Bybit
                | Exchange::Bitget
                | Exchange::Gate
                | Exchange::Hyperliquid
                | Exchange::Cqg
        ) {
            return Err(anyhow!(
                "unsupported exchange '{}'. Allowed: binance, okex, bybit, bitget, gate, hyperliquid, cqg",
                exchange
            ));
        }
        let exec_backend = ExecBackend::for_exchange(exchange)?;
        if !exec_backend.supports_exchange(exchange) {
            return Err(anyhow!(
                "execution backend '{}' does not support exchange '{}'",
                exec_backend.as_str(),
                exchange
            ));
        }
        // Resolve once at startup; the request hot path needs no allocation.
        let exec_markets = exec_venue.map(|venue| {
            if role != Role::Standalone {
                return [Some(venue), None];
            }
            let markets = runtime_common::exec_market::runtime_venues(venue, exec_backend);
            [Some(venue), markets.get(1).copied()]
        });
        let use_ltp_backend = exec_backend == ExecBackend::Ltp;
        anyhow::ensure!(
            !use_ltp_backend || exec_venue != Some(order_common::TradingVenue::BinanceCoinFutures),
            "COIN-M execution requires the native Binance backend"
        );
        let rapidx_loan_disabled = use_ltp_backend
            && runtime_common::execution_backend::rapidx_exec_loan_disabled(exchange)?;
        anyhow::ensure!(
            !rapidx_loan_disabled || exec_venue == Some(order_common::TradingVenue::BinanceFutures),
            "RAPIDX_EXEC_DISABLE_LOAN requires Binance linear Exec"
        );
        if use_ltp_backend {
            runtime_common::execution_backend::rapidx_portfolio_id()?;
        }

        let canonical_exchange = exchange.as_str();
        let read_only = matches!(role, Role::Observer(_))
            || match std::env::var("TRADE_ENGINE_READ_ONLY") {
                Ok(value) => parse_bool_env(&value)
                    .ok_or_else(|| anyhow!("TRADE_ENGINE_READ_ONLY must be a boolean"))?,
                Err(std::env::VarError::NotPresent) => false,
                Err(err) => return Err(anyhow!("invalid TRADE_ENGINE_READ_ONLY: {err}")),
            };
        if read_only {
            info!("trade_engine read-only mode: all trade requests are rejected; queries remain enabled");
        }
        let cross = matches!(role, Role::Cross(_));
        let fast_poll = cross || enable_ipc_fast_poll();
        if exchange == Exchange::Cqg {
            let venue = exec_venue.context("CQG trade_engine requires EXEC_VENUE")?;
            return crate::cqg_ws::run(venue, read_only, fast_poll, shutdown).await;
        }
        // Spinning in one router would only delay the other exchanges' sockets.
        let router_idle_spin_iters = if cross {
            0
        } else {
            router_idle_spin_iters(fast_poll)
        };
        let internal_open_terminate_enabled = fast_poll;

        // 构建带命名空间的服务名
        let order_req_service = build_service_name(&format!("order_reqs/{}", canonical_exchange));
        let order_control_service =
            build_service_name(&format!("order_controls/{}", canonical_exchange));
        let order_resp_service = build_service_name(&format!("order_resps/{}", canonical_exchange));
        let query_req_service = build_service_name(&format!("query_reqs/{}", canonical_exchange));
        let query_resp_service = build_service_name(&format!("query_resps/{}", canonical_exchange));

        info!(
            "trade_engine starting; exchange={}, order_req='{}', order_control='{}', order_resp='{}', query_req='{}', query_resp='{}', enable_ipc_fast_poll={} router_idle_spin_iters={} internal_open_terminate_enabled={}",
            canonical_exchange,
            order_req_service,
            order_control_service,
            order_resp_service,
            query_req_service,
            query_resp_service,
            fast_poll,
            router_idle_spin_iters,
            internal_open_terminate_enabled
        );

        // Async thread owns outbound publishers and other network-facing IPC publications.
        let node_name = format!("trade_engine_{}_async", canonical_exchange);
        let node = NodeBuilder::new()
            .name(&NodeName::new(&node_name)?)
            .create::<ipc::Service>()?;

        let order_resp_service_obj = node
            .service_builder(&ServiceName::new(&order_resp_service)?)
            .publish_subscribe::<[u8; 64]>()
            .subscriber_max_buffer_size(256)
            .open_or_create()?;
        let order_resp_publisher: Publisher<ipc::Service, [u8; 64], ()> =
            order_resp_service_obj.publisher_builder().create()?;

        let query_resp_service_obj = node
            .service_builder(&ServiceName::new(&query_resp_service)?)
            .publish_subscribe::<[u8; QUERY_RESP_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?;
        let query_resp_publisher: Publisher<ipc::Service, [u8; QUERY_RESP_PAYLOAD], ()> =
            query_resp_service_obj.publisher_builder().create()?;

        // Connection health snapshots replace the request-latency KLL stream.
        // One 512-byte message is published per websocket endpoint every second.
        let health_service = build_service_name(&format!("te_pubs/{}/health", canonical_exchange));
        let health_service_obj = node
            .service_builder(&ServiceName::new(&health_service)?)
            .publish_subscribe::<[u8; HEALTH_SNAPSHOT_PAYLOAD_LEN]>()
            .subscriber_max_buffer_size(64)
            .open_or_create()?;
        let health_publisher: Publisher<ipc::Service, [u8; HEALTH_SNAPSHOT_PAYLOAD_LEN], ()> =
            health_service_obj.publisher_builder().create()?;
        debug!("publisher created for service: {}", health_service);
        // 直接使用传入的 exchange 枚举

        // 出站响应与入站请求都在本线程直连 iceoryx。

        if exchange == Exchange::Binance && !use_ltp_backend && self.accounts.is_empty() {
            return Err(anyhow!("Binance requires API keys in config"));
        }

        // 单线程 ingest：路由任务直接 poll iceoryx（fast/非 fast poll 拓扑一致，
        // 只有 idle 策略不同）。原 te-ipc 线程与 SPSC 中转已移除，
        // TRADE_ENGINE_IPC_CORE 不再需要。
        let (order_req_ingress, order_control_ingress, query_req_ingress) = {
            let order_service = node
                .service_builder(&ServiceName::new(&order_req_service)?)
                .publish_subscribe::<TradeRequestIpcPayload>()
                .subscriber_max_buffer_size(256)
                .open_or_create()?;
            let order_subscriber: Subscriber<ipc::Service, TradeRequestIpcPayload, ()> =
                order_service.subscriber_builder().create()?;

            let order_control_ingress = if internal_open_terminate_enabled {
                let control_service = node
                    .service_builder(&ServiceName::new(&order_control_service)?)
                    .publish_subscribe::<[u8; ORDER_TERMINATE_PAYLOAD_LEN]>()
                    .subscriber_max_buffer_size(256)
                    .open_or_create()?;
                let control_subscriber: Subscriber<
                    ipc::Service,
                    [u8; ORDER_TERMINATE_PAYLOAD_LEN],
                    (),
                > = control_service.subscriber_builder().create()?;
                OrderControlIngress::Ipc(control_subscriber)
            } else {
                OrderControlIngress::Disabled
            };

            let query_service = node
                .service_builder(&ServiceName::new(&query_req_service)?)
                .publish_subscribe::<[u8; QUERY_REQ_PAYLOAD]>()
                .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
                .open_or_create()?;
            let query_subscriber: Subscriber<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()> =
                query_service.subscriber_builder().create()?;

            info!(
                "trade_engine single-thread ingress; order_req='{}' order_control='{}' query_req='{}' fast_poll={}",
                order_req_service,
                if internal_open_terminate_enabled {
                    order_control_service.as_str()
                } else {
                    "-"
                },
                query_req_service,
                fast_poll
            );

            (
                OrderReqIngress {
                    subscriber: order_subscriber,
                    fast_poll,
                },
                order_control_ingress,
                QueryReqIngress {
                    subscriber: query_subscriber,
                },
            )
        };

        let health_registry = WsHealthRegistry::default();

        // 初始化 REST dispatcher（用于 Binance）
        let (binance_um_in_play, binance_spot_in_play) = if role != Role::Standalone {
            (true, false)
        } else {
            configured_binance_ws_markets()
        };
        let binance_um_ip_whitelist_mode = exchange == Exchange::Binance
            && !use_ltp_backend
            && binance_um_in_play
            && binance_um_ip_whitelist_mode_enabled();
        let rest_dispatcher = if exchange == Exchange::Binance && !use_ltp_backend {
            Some(Rc::new(tokio::sync::Mutex::new(Dispatcher::new(
                &self.local_ips,
                &self.accounts,
                binance_um_ip_whitelist_mode,
                self.binance_um_whitelist_ip,
            )?)))
        } else {
            None
        };
        if let (Some(dispatcher), Some(venue)) = (rest_dispatcher.as_ref(), exec_venue) {
            if self.mock_ws.is_none()
                && matches!(
                    venue,
                    order_common::TradingVenue::BinanceFutures
                        | order_common::TradingVenue::BinanceCoinFutures
                )
            {
                crate::exec_position_mode::ensure_binance_one_way(
                    dispatcher,
                    venue,
                    binance_account_mode(),
                )
                .await?;
            }
        }

        // 初始化 WebSocket 客户端（用于 OKEx/Gate/Binance）
        let binance_ws_enabled = exchange == Exchange::Binance
            && !use_ltp_backend
            && binance_account_mode() == BinanceAccountMode::Standard
            && (binance_um_in_play || binance_spot_in_play);
        if exchange == Exchange::Binance && !use_ltp_backend && !binance_ws_enabled {
            info!(
                "binance UM/Spot trade ws disabled account_mode={} um_in_play={} spot_in_play={}",
                binance_account_mode().as_str(),
                binance_um_in_play,
                binance_spot_in_play
            );
        }
        let binance_spot_fix_enabled = exchange == Exchange::Binance
            && !use_ltp_backend
            && binance_account_mode() == BinanceAccountMode::Standard
            && binance_spot_in_play
            && spot_fix_enabled_from_env()?;
        if exchange == Exchange::Binance && !use_ltp_backend {
            info!(
                "Binance Spot FIX mode: {}={} (default off)",
                BINANCE_SPOT_FIX_ENABLED_ENV,
                if binance_spot_fix_enabled {
                    "on"
                } else {
                    "off"
                }
            );
        }
        let mut worker_handles: Vec<(&'static str, tokio::task::JoinHandle<()>)> = Vec::new();

        let trade_resp_sink = TradeResponseSink::new(order_resp_publisher);
        let query_resp_sink = QueryResponseSink::new(query_resp_publisher);
        let internal_open_terminates: InternalOpenTerminateMap =
            Rc::new(RefCell::new(fast_hash_map()));
        let internal_open_terminate_summary: InternalOpenTerminateSummary =
            Rc::new(RefCell::new(fast_hash_map()));

        // Stable connection-health publisher. Each endpoint produces one
        // snapshot per tick, including while disconnected.
        {
            let health_registry_for_ticker = health_registry.clone();
            let venue_id = exchange.to_u8() as u32;
            let health_exchange = exchange.to_string();
            let shutdown_for_ticker = shutdown.clone();
            let snapshot_interval_ms = std::env::var("TRADE_ENGINE_HEALTH_SNAPSHOT_INTERVAL_MS")
                .ok()
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(1_000)
                .max(1);
            let tcp_health_log_interval = std::env::var("TRADE_ENGINE_TCP_HEALTH_LOG_INTERVAL_MS")
                .ok()
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(DEFAULT_TCP_HEALTH_LOG_INTERVAL_MS);
            let ticker = tokio::task::spawn_local(async move {
                let mut interval =
                    tokio::time::interval(Duration::from_millis(snapshot_interval_ms));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                let mut last_tcp_health_log = Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown_for_ticker.cancelled() => break,
                        _ = interval.tick() => {
                            let snapshots = health_registry_for_ticker.snapshots(venue_id);
                            if tcp_health_log_interval > 0
                                && last_tcp_health_log.elapsed()
                                    >= Duration::from_millis(tcp_health_log_interval)
                            {
                                let summary = TcpHealthSummary::from_snapshots(&snapshots);
                                if summary.endpoints > 0 {
                                    log::log!(
                                        if summary.disconnected > 0 || summary.paused > 0 || summary.protected > 0 {
                                            log::Level::Info
                                        } else {
                                            log::Level::Debug
                                        },
                                        "TcpHealthSummary: exchange={} endpoints={} connected={} healthy={} disconnected={} paused={} draining={} reconnecting={} protected={} spot_connected={}/{} futures_connected={}/{} window_data_segs_out={} window_retrans={} window_bp={} total_retrans={} rtt_us_avg={} rtt_us_max={} rttvar_us_max={} pending={} inflight={}",
                                        health_exchange,
                                        summary.endpoints,
                                        summary.connected,
                                        summary.healthy,
                                        summary.disconnected,
                                        summary.paused,
                                        summary.draining,
                                        summary.reconnecting,
                                        summary.protected,
                                        summary.spot_connected,
                                        summary.spot_endpoints,
                                        summary.futures_connected,
                                        summary.futures_endpoints,
                                        summary.window_data_segs_out,
                                        summary.window_retrans,
                                        summary.window_bp(),
                                        summary.total_retrans,
                                        summary.rtt_us_avg(),
                                        summary.rtt_us_max,
                                        summary.rttvar_us_max,
                                        summary.pending,
                                        summary.inflight,
                                    );
                                }
                                last_tcp_health_log = Instant::now();
                            }
                            for msg in snapshots {
                                if let Err(err) = health_publisher.send_copy(msg.into_bytes()) {
                                    warn!(
                                        "trade_engine: health snapshot publish failed: {}",
                                        err
                                    );
                                }
                            }
                        }
                    }
                }
                info!("trade_engine: health snapshot ticker stopped");
            });
            worker_handles.push(("health_snapshot_ticker", ticker));
        }

        if internal_open_terminate_enabled {
            let summary = internal_open_terminate_summary.clone();
            let shutdown_for_ticker = shutdown.clone();
            let ticker = tokio::task::spawn_local(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(
                    INTERNAL_OPEN_TERMINATE_SUMMARY_INTERVAL_SECS,
                ));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown_for_ticker.cancelled() => {
                            flush_internal_open_terminate_summary(&summary);
                            break;
                        }
                        _ = interval.tick() => {
                            flush_internal_open_terminate_summary(&summary);
                        }
                    }
                }
                info!("trade_engine: internal open terminate summary ticker stopped");
            });
            worker_handles.push(("internal_open_terminate_summary_ticker", ticker));
        }

        info!("WsRoute: route={}", self.ws_route.route.as_str());
        // dispatch 路由才允许 TCP 丢包健康度真正驱动 pause/reconnect（配合 act 模式）。
        let ws_route_dispatch = self.ws_route.route == WsRouteKind::Dispatch;

        let mut binance_spot_fix_handles: Vec<BinanceSpotFixHandle> = Vec::new();
        if binance_spot_fix_enabled {
            let creds = self
                .accounts
                .first()
                .ok_or_else(|| anyhow!("Binance Spot FIX requires Binance API key"))?;
            let session_count = crate::binance_fix::FIX_OE_SESSIONS;
            for session_index in 0..session_count {
                let cfg = BinanceSpotFixConfig::from_env(
                    creds.key.trim().to_string(),
                    self.local_ips.first().copied(),
                    session_index,
                    session_count,
                )?;
                info!(
                    "spawning Binance Spot FIX client session={}/{} url={} sender_comp_id={} source_ip={}",
                    session_index,
                    session_count,
                    cfg.url(),
                    cfg.sender_comp_id(),
                    cfg.source_ip()
                        .map(|ip| ip.to_string())
                        .unwrap_or_else(|| "system-default".to_string())
                );
                let (handle, task) = crate::binance_fix::spawn_binance_spot_fix_client(
                    cfg,
                    trade_resp_sink.clone(),
                    shutdown.clone(),
                );
                worker_handles.push(("binance_spot_fix_client", task));
                binance_spot_fix_handles.push(handle);
            }
        }
        let mut gate_futures_ws_endpoints: Option<Vec<WsEndpointHandle>> = None;
        let mut binance_spot_ws_endpoints: Option<Vec<WsEndpointHandle>> = None;
        let mut binance_um_ws_endpoint_groups: Option<Vec<WsEndpointGroup>> = None;

        let ws_endpoints = if use_ltp_backend {
            crate::ltp_ws::warn_if_unsupported_ltp_exchange(exchange)?;
            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("LTP ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            let ping_interval_ms = env_u64_or("LTP_WS_PING_INTERVAL_MS", 10_000);
            if !(1_000..=10_000).contains(&ping_interval_ms) {
                return Err(anyhow!(
                    "LTP_WS_PING_INTERVAL_MS must be between 1000 and 10000"
                ));
            }
            let max_inflight = WsConstants::MAX_INFLIGHT;
            let ltp_ws_url = std::env::var("LTP_WS_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or_else(|| crate::ltp_ws::DEFAULT_WS_URL.to_string());

            let mut endpoints = Vec::with_capacity(local_ips.len());
            for (idx, ip) in local_ips.into_iter().enumerate() {
                let cmd_queue = WsCommandQueue::new();
                let state = StdRc::new(RefCell::new(Default::default()));
                let client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    true,
                    ip,
                    ltp_ws_url.clone(),
                    connect_timeout_ms,
                    ping_interval_ms,
                    max_inflight,
                    None,
                    None,
                    None,
                    None,
                    cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    state.clone(),
                    false,
                    health_registry.clone(),
                );
                let client = client.with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning LTP ws client id={} logical_exchange={} ip={} url={} ping_interval_ms={} max_inflight={}",
                    idx,
                    exchange,
                    client.local_ip(),
                    ltp_ws_url,
                    ping_interval_ms,
                    max_inflight
                );
                let handle = tokio::task::spawn_local(async move {
                    client.run().await;
                });
                worker_handles.push(("ltp_ws_client", handle));
                endpoints.push(WsEndpointHandle::new(cmd_queue, state));
            }
            Some(endpoints)
        } else if exchange == Exchange::Hyperliquid {
            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("Hyperliquid ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }
            if local_ips.len() > 10 {
                return Err(anyhow!(
                    "Hyperliquid allows at most 10 websocket connections per IP; configured endpoints={}",
                    local_ips.len()
                ));
            }
            let max_inflight = env_usize_or(
                "HYPERLIQUID_WS_MAX_INFLIGHT_POSTS",
                DEFAULT_HYPERLIQUID_WS_MAX_INFLIGHT_POSTS,
            );
            if max_inflight > HYPERLIQUID_WS_MAX_INFLIGHT_POSTS {
                return Err(anyhow!(
                    "HYPERLIQUID_WS_MAX_INFLIGHT_POSTS={} exceeds Hyperliquid's absolute inflight post limit {}; connections sharing one public egress IP must also stay within that aggregate limit",
                    max_inflight,
                    HYPERLIQUID_WS_MAX_INFLIGHT_POSTS
                ));
            }
            let post_timeout_ms = env_u64_or(
                "HYPERLIQUID_WS_POST_TIMEOUT_MS",
                DEFAULT_HYPERLIQUID_WS_POST_TIMEOUT_MS,
            );
            let trading_client = Arc::new(
                crate::hyperliquid_ws::HyperliquidTradingClient::from_env(
                    local_ips.first().copied(),
                )
                .await?,
            );
            let ws_url = trading_client.ws_url().to_string();
            let mut endpoints = Vec::with_capacity(local_ips.len());
            for (idx, ip) in local_ips.into_iter().enumerate() {
                let cmd_queue = WsCommandQueue::new();
                let state = StdRc::new(RefCell::new(Default::default()));
                let client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    ws_url.clone(),
                    WsConstants::CONNECT_TIMEOUT_MS,
                    30_000,
                    max_inflight,
                    None,
                    None,
                    None,
                    Some(query_resp_sink.clone()),
                    cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    state.clone(),
                    false,
                    health_registry.clone(),
                )
                .with_hyperliquid_client(trading_client.clone())
                .with_hyperliquid_post_timeout(Duration::from_millis(post_timeout_ms))
                .with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning Hyperliquid ws client id={} ip={} url={} combined_post_limit={} post_timeout_ms={} limit_scope=connection configured_local_ip; all connections/processes sharing one public egress IP must aggregate to <=100 posts",
                    idx,
                    client.local_ip(),
                    ws_url,
                    max_inflight,
                    post_timeout_ms
                );
                let handle = tokio::task::spawn_local(async move {
                    client.run().await;
                });
                worker_handles.push(("hyperliquid_ws_client", handle));
                endpoints.push(WsEndpointHandle::new(cmd_queue, state));
            }
            Some(endpoints)
        } else if exchange == Exchange::Bitget {
            // 前置校验：Bitget 必须是 UTA + one-way 持仓模式；margin 路径还要求 Advanced。
            // Return startup errors rather than allowing an online process to repeatedly reject orders.
            if let Some(window_ms) = crate::order_expiry::init_bitget_from_env()? {
                info!("bitget opening limit orders expire after {window_ms}ms");
            }
            let bitget_precheck_creds = account_common::bitget_auth::BitgetCredentials::from_env()
                .context(
                    "bitget precheck: BITGET_API_KEY/BITGET_API_SECRET/BITGET_PASSPHRASE not set",
                )?;
            let uta_exec = !matches!(role, Role::Observer(_))
                && exec_venue == Some(order_common::TradingVenue::BitgetFutures);
            if self.mock_ws.is_some() {
                // No account behind a mock server.
            } else if uta_exec {
                crate::native_uta_exec::validate_startup(order_common::TradingVenue::BitgetFutures)
                    .await?;
            } else {
                crate::bitget_precheck::ensure_unified_account(
                    &runtime_common::rest::client(),
                    &bitget_precheck_creds,
                )
                .await
                .context("bitget precheck failed")?;
            }

            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("bitget ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            let ping_interval_ms = WsConstants::PING_INTERVAL_MS;
            let max_inflight = WsConstants::MAX_INFLIGHT;

            let mut endpoints = Vec::with_capacity(local_ips.len());
            for (idx, ip) in local_ips.into_iter().enumerate() {
                let cmd_queue = WsCommandQueue::new();
                let state = StdRc::new(RefCell::new(Default::default()));
                let client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    self.ws_url(WsConstants::BITGET_TRADE_WS_URL),
                    connect_timeout_ms,
                    ping_interval_ms,
                    max_inflight,
                    None,
                    None,
                    None,
                    None,
                    cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    state.clone(),
                    false,
                    health_registry.clone(),
                );
                let client = client.with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning bitget ws client id={} ip={} max_inflight={}",
                    idx,
                    client.local_ip(),
                    max_inflight
                );
                let handle = tokio::task::spawn_local(async move {
                    client.run().await;
                });
                worker_handles.push(("bitget_ws_client", handle));
                endpoints.push(WsEndpointHandle::new(cmd_queue, state));
            }
            Some(endpoints)
        } else if exchange == Exchange::Bybit {
            // 前置校验：账号必须升级到 UTA 且开启 spot margin，否则 isLeverage=1 的现货单会被交易所直接拒
            let bybit_precheck_creds = account_common::bybit_auth::BybitCredentials::from_env()
                .context("bybit precheck: BYBIT_API_KEY/BYBIT_API_SECRET not set")?;
            let bybit_rest_local_ip = self.local_ips.first().copied();
            let bybit_precheck_http =
                crate::bybit_query::build_bybit_rest_client(bybit_rest_local_ip)?;
            info!(
                "bybit precheck REST source local IP: {}",
                bybit_rest_local_ip
                    .map(|ip| ip.to_string())
                    .unwrap_or_else(|| "system default".to_string())
            );
            if self.mock_ws.is_some() {
                // No account behind a mock server.
            } else if exec_venue == Some(order_common::TradingVenue::BybitFutures) {
                crate::native_uta_exec::validate_startup(order_common::TradingVenue::BybitFutures)
                    .await?;
            } else {
                crate::bybit_precheck::ensure_uta_and_spot_margin(
                    &bybit_precheck_http,
                    &bybit_precheck_creds,
                )
                .await?;
            }

            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("bybit ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            let ping_interval_ms = WsConstants::PING_INTERVAL_MS;
            let max_inflight = WsConstants::MAX_INFLIGHT;

            let mut endpoints = Vec::with_capacity(local_ips.len());
            for (idx, ip) in local_ips.into_iter().enumerate() {
                let cmd_queue = WsCommandQueue::new();
                let state = StdRc::new(RefCell::new(Default::default()));
                let client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    self.ws_url(WsConstants::BYBIT_TRADE_WS_URL),
                    connect_timeout_ms,
                    ping_interval_ms,
                    max_inflight,
                    None,
                    None,
                    None,
                    None,
                    cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    state.clone(),
                    false,
                    health_registry.clone(),
                );
                let client = client.with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning bybit ws client id={} ip={} max_inflight={}",
                    idx,
                    client.local_ip(),
                    max_inflight
                );
                let handle = tokio::task::spawn_local(async move {
                    client.run().await;
                });
                worker_handles.push(("bybit_ws_client", handle));
                endpoints.push(WsEndpointHandle::new(cmd_queue, state));
            }
            Some(endpoints)
        } else if exchange == Exchange::Okex {
            // 前置校验：账户必须处于 Multi-currency margin (acctLv=3) 或 Portfolio margin (acctLv=4)，
            // 否则 tdMode=cross 的现货/合约单会被拒
            let okex_precheck_creds = account_common::okex_auth::OkexCredentials::from_env()
                .context("okex precheck: OKX_API_KEY/OKX_API_SECRET/OKX_PASSPHRASE not set")?;
            let okex_precheck_http = runtime_common::rest::client();
            if self.mock_ws.is_none() {
                crate::okex_precheck::ensure_unified_margin_mode(
                    &okex_precheck_http,
                    &okex_precheck_creds,
                )
                .await?;
            }
            if exec_venue == Some(order_common::TradingVenue::OkexFutures)
                && !use_ltp_backend
                && self.mock_ws.is_none()
            {
                crate::okex_precheck::ensure_exec_net_mode(
                    &okex_precheck_http,
                    &okex_precheck_creds,
                )
                .await?;
            }

            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("okex ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
                local_ips.push("0.0.0.0".parse()?);
            } else if local_ips.len() == 1 {
                local_ips.push(local_ips[0]);
                warn!(
                    "okex ws local_ips only 1 provided; duplicating {} for dual connection",
                    local_ips[0]
                );
            } else if local_ips.len() > 2 {
                local_ips.truncate(2);
                warn!(
                    "okex ws local_ips >2; truncating to first two ({}, {})",
                    local_ips[0], local_ips[1]
                );
            }

            let urls = vec![self.ws_url(WsConstants::OKEX_BUSINESS_WS_URL); 2];

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            let ping_interval_ms = WsConstants::PING_INTERVAL_MS;
            let max_inflight = WsConstants::MAX_INFLIGHT;

            let mut endpoints = Vec::with_capacity(urls.len());
            for (idx, (ip, url)) in local_ips.into_iter().zip(urls).enumerate() {
                let cmd_queue = WsCommandQueue::new();
                let state = StdRc::new(RefCell::new(Default::default()));
                let client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    url,
                    connect_timeout_ms,
                    ping_interval_ms,
                    max_inflight,
                    None, // OKEx 认证会自动从环境变量读取
                    None,
                    None,
                    None,
                    cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    state.clone(),
                    false,
                    health_registry.clone(),
                );
                let client = client.with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning ws client id={} ip={} max_inflight={}",
                    idx,
                    client.local_ip(),
                    max_inflight
                );
                let handle = tokio::task::spawn_local(async move {
                    client.run().await;
                });
                worker_handles.push(("ws_client", handle));
                endpoints.push(WsEndpointHandle::new(cmd_queue, state));
            }
            Some(endpoints)
        } else if exchange == Exchange::Gate {
            // 前置校验：账户必须升级到统一账户（mode != classic），否则 account=unified+auto_borrow 会被拒
            if let Some(window_ms) = crate::order_expiry::init_gate_from_env()? {
                info!(
                    "gate opening limit orders expire after {window_ms}ms (OMS 3.0 accounts only)"
                );
            }
            let gate_precheck_creds = account_common::gate_auth::GateCredentials::from_env()
                .context("gate precheck: GATE_API_KEY/GATE_API_SECRET not set")?;
            let gate_precheck_http = runtime_common::rest::client();
            if self.mock_ws.is_none() {
                crate::gate_precheck::ensure_unified_account(
                    &gate_precheck_http,
                    &gate_precheck_creds,
                )
                .await?;
            }

            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("gate ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            let ping_interval_ms = WsConstants::PING_INTERVAL_MS;
            let max_inflight = WsConstants::MAX_INFLIGHT;

            let mut spot_endpoints = Vec::with_capacity(local_ips.len());
            let mut futures_endpoints = Vec::with_capacity(local_ips.len());

            for (idx, ip) in local_ips.into_iter().enumerate() {
                if role == Role::Standalone {
                    let spot_cmd_queue = WsCommandQueue::new();
                    let spot_state = StdRc::new(RefCell::new(Default::default()));
                    let spot_client = TradeWsClient::new(
                        idx,
                        exchange,
                        exchange,
                        false,
                        ip,
                        WsConstants::GATE_SPOT_WS_URL.to_string(),
                        connect_timeout_ms,
                        ping_interval_ms,
                        max_inflight,
                        None,
                        None,
                        Some(crate::gate_ws::GateWsKind::SpotUnified),
                        Some(query_resp_sink.clone()),
                        spot_cmd_queue.clone(),
                        trade_resp_sink.clone(),
                        internal_open_terminates.clone(),
                        internal_open_terminate_summary.clone(),
                        shutdown.clone(),
                        spot_state.clone(),
                        false,
                        health_registry.clone(),
                    );
                    let spot_client = spot_client
                        .with_tcp_loss_act(ws_route_dispatch)
                        .with_health_market(HEALTH_MARKET_SPOT);
                    info!(
                        "spawning gate spot ws client id={} ip={} max_inflight={}",
                        idx,
                        spot_client.local_ip(),
                        max_inflight
                    );
                    let handle = tokio::task::spawn_local(async move {
                        spot_client.run().await;
                    });
                    worker_handles.push(("gate_spot_ws_client", handle));
                    spot_endpoints.push(WsEndpointHandle::new(spot_cmd_queue, spot_state));
                }

                let fut_cmd_queue = WsCommandQueue::new();
                let fut_state = StdRc::new(RefCell::new(Default::default()));
                let fut_client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    self.ws_url(WsConstants::GATE_FUTURES_WS_URL),
                    connect_timeout_ms,
                    ping_interval_ms,
                    max_inflight,
                    None,
                    None,
                    Some(crate::gate_ws::GateWsKind::FuturesUsdt),
                    Some(query_resp_sink.clone()),
                    fut_cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    fut_state.clone(),
                    false,
                    health_registry.clone(),
                );
                let fut_client = fut_client.with_tcp_loss_act(ws_route_dispatch);
                info!(
                    "spawning gate futures ws client id={} ip={} max_inflight={}",
                    idx,
                    fut_client.local_ip(),
                    max_inflight
                );
                let handle = tokio::task::spawn_local(async move {
                    fut_client.run().await;
                });
                worker_handles.push(("gate_futures_ws_client", handle));
                futures_endpoints.push(WsEndpointHandle::new(fut_cmd_queue, fut_state));
            }

            gate_futures_ws_endpoints = Some(futures_endpoints);
            Some(spot_endpoints)
        } else if exchange == Exchange::Binance && binance_ws_enabled {
            let mut local_ips = self.local_ips.clone();
            if local_ips.is_empty() {
                warn!("binance ws local_ips empty; using default binding 0.0.0.0");
                local_ips.push("0.0.0.0".parse()?);
            }

            let connect_timeout_ms = WsConstants::CONNECT_TIMEOUT_MS;
            // ping 频率仅作用于 trade_engine 的 Binance WS，UM(合约)与 spot 分开可调，
            // 避免探测/保活过频被 Binance 拒绝。未设时回退默认。
            let um_ping_interval_ms = env_u64_or(
                "TRADE_ENGINE_BINANCE_UM_PING_INTERVAL_MS",
                WsConstants::PING_INTERVAL_MS,
            );
            let spot_ping_interval_ms = env_u64_or(
                "TRADE_ENGINE_BINANCE_SPOT_PING_INTERVAL_MS",
                WsConstants::PING_INTERVAL_MS,
            );
            info!(
                "binance trade ws ping intervals: um_ping_interval_ms={} spot_ping_interval_ms={}",
                um_ping_interval_ms, spot_ping_interval_ms
            );
            let max_inflight = WsConstants::MAX_INFLIGHT;
            let binance_creds = self.accounts.first().cloned();
            let binance_um_ws_url = if binance_um_ip_whitelist_mode {
                WsConstants::BINANCE_UM_MM_WS_URL
            } else {
                WsConstants::BINANCE_UM_WS_URL
            };
            if binance_um_ip_whitelist_mode {
                info!(
                    "binance UM IP whitelist mode enabled; Binance UM WS url={} local_ip={:?}",
                    binance_um_ws_url, self.binance_um_whitelist_ip
                );
            }

            let (um_local_ips, spot_local_ips) = if binance_um_ip_whitelist_mode {
                let whitelist_ip = self.binance_um_whitelist_ip.ok_or_else(|| {
                    anyhow!("BINANCE_UM_IP_WHITELIST_MODE=on requires Binance UM whitelist IP for WS dispatch")
                })?;
                if !local_ips.contains(&whitelist_ip) {
                    return Err(anyhow!(
                        "Binance UM whitelist IP {} is not present in trade_engine local IPs",
                        whitelist_ip
                    ));
                }
                info!(
                    "binance UM IP whitelist mode enabled; Binance UM WS pinned to local_ip={}, Binance spot WS keeps all local_ips={:?}",
                    whitelist_ip, local_ips
                );
                (vec![whitelist_ip], local_ips.clone())
            } else {
                (local_ips.clone(), local_ips.clone())
            };

            // UM and Spot share the same four-connection basic WS layout.
            // Only the URL and UM whitelist selection differ.
            let basic_um_local_ips = binance_basic_ws_local_ips(&um_local_ips)?;
            let basic_spot_local_ips = if cross {
                Vec::new() // futures only
            } else {
                binance_basic_ws_local_ips(&spot_local_ips)?
            };
            let planned_um_connection_count = basic_um_local_ips.len();
            let planned_spot_connection_count = basic_spot_local_ips.len();
            info!(
                "binance UM WS DNS mode; spawning 1 logical endpoint group, {} connection(s), reconnect_period_ms={}, local_ips={}",
                planned_um_connection_count,
                BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                basic_um_local_ips
                    .iter()
                    .map(|ip| ip.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            );
            info!(
                "binance Spot WS DNS mode; spawning {} connection(s), reconnect_period_ms={}, local_ips={}",
                planned_spot_connection_count,
                BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                basic_spot_local_ips
                    .iter()
                    .map(|ip| ip.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            );

            let um_shutdown_on_rate_limit = false;
            let spot_shutdown_on_rate_limit = spot_local_ips.len() <= 1;
            let mut um_endpoints = Vec::with_capacity(planned_um_connection_count);
            let mut um_endpoint_groups = Vec::with_capacity(1);
            let mut spot_endpoints = Vec::with_capacity(planned_spot_connection_count);
            let um_states: Vec<_> = (0..planned_um_connection_count)
                .map(|_| StdRc::new(RefCell::new(WsEndpointState::default())))
                .collect();
            let um_reconnect_group = WsReconnectGroup::new(um_states.clone());
            let spot_states: Vec<_> = (0..planned_spot_connection_count)
                .map(|_| StdRc::new(RefCell::new(WsEndpointState::default())))
                .collect();
            let spot_reconnect_group = WsReconnectGroup::new(spot_states.clone());
            let mut um_client_id = 0usize;
            {
                let group_idx = 0usize;
                let mut group_handles = Vec::with_capacity(basic_um_local_ips.len());
                for (um_idx, &ip) in basic_um_local_ips.iter().enumerate() {
                    let um_cmd_queue = WsCommandQueue::new();
                    let endpoint_state = um_states[um_idx].clone();
                    let reconnect_offset_ms = if planned_um_connection_count > 0 {
                        BINANCE_BASIC_WS_RECONNECT_PERIOD_MS.saturating_mul(um_client_id as u64)
                            / planned_um_connection_count as u64
                    } else {
                        0
                    };
                    let mut um_client = TradeWsClient::new(
                        um_client_id,
                        exchange,
                        exchange,
                        false,
                        ip,
                        self.ws_url(binance_um_ws_url),
                        connect_timeout_ms,
                        um_ping_interval_ms,
                        max_inflight,
                        None,
                        binance_creds.clone(),
                        None,
                        Some(query_resp_sink.clone()),
                        um_cmd_queue.clone(),
                        trade_resp_sink.clone(),
                        internal_open_terminates.clone(),
                        internal_open_terminate_summary.clone(),
                        shutdown.clone(),
                        endpoint_state.clone(),
                        um_shutdown_on_rate_limit,
                        health_registry.clone(),
                    );
                    um_client = um_client.with_tcp_loss_act(ws_route_dispatch);
                    um_client = um_client.with_binance_um_route_group_id(group_idx as u32);
                    um_client = um_client.with_reconnect_group(um_reconnect_group.clone(), um_idx);
                    um_client = um_client.with_planned_reconnect(
                        BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                        reconnect_offset_ms,
                    );
                    info!(
                        "spawning binance um ws client id={} group_id={} ip={} source=dns max_inflight={} planned_reconnect_period_ms={} planned_reconnect_offset_ms={}",
                        um_client_id,
                        group_idx,
                        um_client.local_ip(),
                        max_inflight,
                        BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                        reconnect_offset_ms
                    );
                    let handle = tokio::task::spawn_local(async move {
                        um_client.run().await;
                    });
                    worker_handles.push(("binance_um_ws_client", handle));
                    let endpoint = WsEndpointHandle::new(um_cmd_queue, endpoint_state);
                    group_handles.push(endpoint.clone());
                    um_endpoints.push(endpoint);
                    um_client_id = um_client_id.saturating_add(1);
                }
                um_endpoint_groups.push(WsEndpointGroup::new(group_handles));
            }
            binance_um_ws_endpoint_groups = Some(um_endpoint_groups);

            for (idx, &ip) in basic_spot_local_ips.iter().enumerate() {
                let spot_cmd_queue = WsCommandQueue::new();
                let spot_state = spot_states[idx].clone();
                let reconnect_offset_ms = if planned_spot_connection_count > 0 {
                    BINANCE_BASIC_WS_RECONNECT_PERIOD_MS.saturating_mul(idx as u64)
                        / planned_spot_connection_count as u64
                } else {
                    0
                };
                let spot_client = TradeWsClient::new(
                    idx,
                    exchange,
                    exchange,
                    false,
                    ip,
                    WsConstants::BINANCE_SPOT_WS_URL.to_string(),
                    connect_timeout_ms,
                    spot_ping_interval_ms,
                    max_inflight,
                    None,
                    binance_creds.clone(),
                    None,
                    Some(query_resp_sink.clone()),
                    spot_cmd_queue.clone(),
                    trade_resp_sink.clone(),
                    internal_open_terminates.clone(),
                    internal_open_terminate_summary.clone(),
                    shutdown.clone(),
                    spot_state.clone(),
                    spot_shutdown_on_rate_limit,
                    health_registry.clone(),
                );
                let spot_client = spot_client
                    .with_tcp_loss_act(ws_route_dispatch)
                    .with_health_market(HEALTH_MARKET_SPOT)
                    .with_reconnect_group(spot_reconnect_group.clone(), idx)
                    .with_planned_reconnect(
                        BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                        reconnect_offset_ms,
                    );
                info!(
                    "spawning binance spot ws client id={} ip={} source=dns max_inflight={} planned_reconnect_period_ms={} planned_reconnect_offset_ms={}",
                    idx,
                    spot_client.local_ip(),
                    max_inflight,
                    BINANCE_BASIC_WS_RECONNECT_PERIOD_MS,
                    reconnect_offset_ms
                );
                let handle = tokio::task::spawn_local(async move {
                    spot_client.run().await;
                });
                worker_handles.push(("binance_spot_ws_client", handle));
                spot_endpoints.push(WsEndpointHandle::new(spot_cmd_queue, spot_state));
            }
            binance_spot_ws_endpoints = Some(spot_endpoints);
            Some(um_endpoints)
        } else {
            None
        };

        // Spawn unified request router
        let ws_endpoints_for_req_worker = ws_endpoints.clone();
        let binance_spot_fix_handles_for_req_worker = binance_spot_fix_handles.clone();
        let gate_futures_ws_endpoints_for_req_worker = gate_futures_ws_endpoints.clone();
        let binance_spot_ws_endpoints_for_req_worker = binance_spot_ws_endpoints.clone();
        let binance_um_ws_endpoint_groups_for_req_worker = binance_um_ws_endpoint_groups.clone();
        let ws_route_for_req_worker = self.ws_route.clone();
        let rest_dispatcher_for_orders = rest_dispatcher.clone();
        let trade_resp_sink_for_req_worker = trade_resp_sink.clone();
        let exchange_for_req_worker = exchange;
        let use_ltp_backend_for_req_worker = use_ltp_backend;
        let shutdown_for_req_worker = shutdown.clone();
        let internal_open_terminates_for_req_worker = internal_open_terminates.clone();
        let internal_open_terminate_summary_for_req_worker =
            internal_open_terminate_summary.clone();
        let fast_poll_for_req_worker = fast_poll;
        let router_idle_spin_iters_for_req_worker = router_idle_spin_iters;
        let req_worker = tokio::task::spawn_local(async move {
            let mut ws_endpoints = ws_endpoints_for_req_worker;
            let binance_spot_fix_handles = binance_spot_fix_handles_for_req_worker;
            let mut gate_futures_ws_endpoints = gate_futures_ws_endpoints_for_req_worker;
            let mut binance_spot_ws_endpoints = binance_spot_ws_endpoints_for_req_worker;
            let mut binance_um_ws_endpoint_groups = binance_um_ws_endpoint_groups_for_req_worker;
            let ws_route = ws_route_for_req_worker;
            let mut ws_rr_cursor = 0usize; // 轮询计数器
            let mut fix_rr_cursor = 0usize; // FIX 多会话轮询计数器
            let rest_dispatcher = rest_dispatcher_for_orders;
            let mut order_req_ingress = order_req_ingress;
            let mut order_control_ingress = order_control_ingress;
            let internal_open_terminates = internal_open_terminates_for_req_worker;
            let internal_open_terminate_summary = internal_open_terminate_summary_for_req_worker;
            let mut idle_spin_count = 0usize;
            let mut routed_since_yield = false;

            loop {
                if shutdown_for_req_worker.is_cancelled() {
                    break;
                }
                let _ = drain_order_control_ingress(
                    &mut order_control_ingress,
                    &internal_open_terminates,
                );
                let Some(msg) = order_req_ingress.try_recv() else {
                    // SPSC 排空后，若本轮 yield 周期内路由过消息，立刻让出线程：
                    // 单线程 runtime 上被 notify 的 WS/FIX 任务要拿到 CPU 才能真正
                    // 写 socket，继续空转等于把发送推迟整个 spin 窗口。
                    if routed_since_yield {
                        routed_since_yield = false;
                        idle_spin_count = 0;
                        tokio::task::yield_now().await;
                        continue;
                    }
                    if fast_poll_for_req_worker {
                        if idle_spin_count < router_idle_spin_iters_for_req_worker {
                            idle_spin_count += 1;
                            std::hint::spin_loop();
                        } else {
                            idle_spin_count = 0;
                            tokio::task::yield_now().await;
                        }
                    } else {
                        idle_spin_count = 0;
                        tokio::time::sleep(NON_FAST_POLL_IDLE_SLEEP).await;
                    }
                    continue;
                };
                idle_spin_count = 0;
                routed_since_yield = true;
                if read_only {
                    warn!(
                        "trade_engine read-only mode rejected request type={:?} client_order_id={}",
                        msg.req_type, msg.client_order_id
                    );
                    let _ = trade_resp_sink_for_req_worker
                        .send(read_only_trade_rejection(&msg, exchange_for_req_worker));
                    continue;
                }
                let market_rejected = exec_markets.is_some_and(|markets| {
                    !markets
                        .into_iter()
                        .flatten()
                        .any(|market| exec_trade_request_allowed(market, msg.req_type))
                });
                let reject_reason = if market_rejected {
                    Some("request does not belong to this Exec market")
                } else if rapidx_loan_disabled
                    && msg.req_type == TradeRequestType::BinanceNewMarginOrder
                {
                    Some("RapidX Exec loan disabled; margin order rejected")
                } else {
                    None
                };
                if let Some(reason) = reject_reason {
                    let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                        req_type: msg.req_type,
                        client_order_id: msg.client_order_id,
                        status: 400,
                        body: reason.to_string(),
                        exchange: exchange_for_req_worker,
                        order_id: 0,
                        order_status_u8: 0,
                        order_update_time: 0,
                        executed_qty: 0.0,
                        response_price: 0.0,
                    });
                    continue;
                }
                let _ = drain_order_control_ingress(
                    &mut order_control_ingress,
                    &internal_open_terminates,
                );
                debug!(
                    "routing request: type={:?}, client_order_id={}",
                    msg.req_type, msg.client_order_id
                );

                if msg.req_type.is_new_order() {
                    if let Some(state) =
                        take_internal_open_terminate(&internal_open_terminates, msg.client_order_id)
                    {
                        info!(
                            "trade_engine req_worker internal open terminate hit exchange={} req_type={:?} client_order_id={} trigger_ts={}",
                            exchange_for_req_worker,
                            msg.req_type,
                            msg.client_order_id,
                            state.trigger_ts
                        );
                        record_internal_open_terminate_summary(
                            &internal_open_terminate_summary,
                            &msg,
                        );
                        let _ =
                            trade_resp_sink_for_req_worker.send(internal_open_terminated_outcome(
                                msg.req_type,
                                msg.client_order_id,
                                exchange_for_req_worker,
                                state,
                                "req_worker",
                            ));
                        continue;
                    }
                }

                if exchange_for_req_worker == Exchange::Binance
                    && is_binance_spot_fix_trade_request(msg.req_type)
                    && !binance_spot_fix_handles.is_empty()
                {
                    // 多会话 RR：从游标起选第一条已 logon 的会话；全部不可用才报 503。
                    let session_count = binance_spot_fix_handles.len();
                    let start = fix_rr_cursor;
                    fix_rr_cursor = (fix_rr_cursor + 1) % session_count;
                    let selected = (0..session_count)
                        .map(|offset| (start + offset) % session_count)
                        .find(|idx| binance_spot_fix_handles[*idx].is_available());
                    if let Some(session_idx) = selected {
                        let client_order_id = msg.client_order_id;
                        match binance_spot_fix_handles[session_idx].enqueue(msg) {
                            Ok(()) => {
                                debug!(
                                    "routed Binance spot order to FIX session={} client_order_id={}",
                                    session_idx, client_order_id
                                );
                            }
                            Err(msg) => {
                                let body = serde_json::json!({
                                    "transport": "fix",
                                    "state": "error",
                                    "reason": "Binance Spot FIX command queue closed",
                                    "clientOrderId": msg.client_order_id,
                                })
                                .to_string();
                                let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                    req_type: msg.req_type,
                                    client_order_id: msg.client_order_id,
                                    status: 503,
                                    body,
                                    exchange: exchange_for_req_worker,
                                    order_id: 0,
                                    order_status_u8: 0,
                                    order_update_time: 0,
                                    executed_qty: 0.0,
                                    response_price: 0.0,
                                });
                            }
                        }
                    } else {
                        let last_error = binance_spot_fix_handles
                            .iter()
                            .find_map(|handle| handle.last_error())
                            .unwrap_or_else(|| "not logged on".to_string());
                        warn!(
                            "Binance Spot FIX unavailable ({} sessions) for client_order_id={} last_error={}",
                            session_count, msg.client_order_id, last_error
                        );
                        let body = serde_json::json!({
                            "transport": "fix",
                            "state": "error",
                            "reason": "Binance Spot FIX unavailable",
                            "lastError": last_error,
                            "clientOrderId": msg.client_order_id,
                        })
                        .to_string();
                        let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                            req_type: msg.req_type,
                            client_order_id: msg.client_order_id,
                            status: 503,
                            body,
                            exchange: exchange_for_req_worker,
                            order_id: 0,
                            order_status_u8: 0,
                            order_update_time: 0,
                            executed_qty: 0.0,
                            response_price: 0.0,
                        });
                    }
                    continue;
                }

                // 根据 mapping 判断是否走 WebSocket；LTP 后端统一从 WS 执行。
                if use_ltp_backend_for_req_worker || TradeTypeMapping::is_websocket(msg.req_type) {
                    let is_binance_um_latency_routed = exchange_for_req_worker == Exchange::Binance
                        && matches!(
                            msg.req_type,
                            TradeRequestType::BinanceWsNewUMOrder
                                | TradeRequestType::BinanceWsModifyUMOrder
                        );
                    if is_binance_um_latency_routed {
                        if let Some(groups) = binance_um_ws_endpoint_groups.as_mut() {
                            let len = groups.len();
                            if len == 0 {
                                warn!("no Binance UM websocket endpoint groups available");
                                continue;
                            }
                            let start = ws_rr_cursor;
                            ws_rr_cursor = (ws_rr_cursor + 1) % len;
                            // 统一 RR 选路：dispatch 下 is_available() 已把 tcp_loss 暂停的端点算作不可用。
                            let candidates: Vec<BinanceUmWsRouteCandidate> = groups
                                .iter()
                                .map(|group| BinanceUmWsRouteCandidate {
                                    base_available: group.is_available(),
                                })
                                .collect();
                            let selected_idx = select_binance_um_ws_route(&candidates, start);

                            if let Some(idx) = selected_idx {
                                let client_order_id = msg.client_order_id;
                                let req_type = msg.req_type;
                                let selected_handle =
                                    groups[idx].enqueue_available(WsCommand::Send(msg));
                                if selected_handle.is_none() {
                                    info!(
                                        "WsRouteDecision: client_order_id={} route={} route_type=group selected_group={} reason=enqueue_unavailable candidates={}",
                                        client_order_id,
                                        ws_route.route.as_str(),
                                        idx,
                                        format_binance_um_route_candidates(&candidates, selected_idx),
                                    );
                                    warn!(
                                        "selected Binance UM websocket endpoint group unavailable at enqueue for client_order_id={}",
                                        client_order_id
                                    );
                                    let body = serde_json::json!({
                                        "transport": "ws",
                                        "state": "error",
                                        "reason": "selected Binance UM websocket endpoint group unavailable at enqueue",
                                        "clientOrderId": client_order_id,
                                    })
                                    .to_string();
                                    let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                        req_type,
                                        client_order_id,
                                        status: 503,
                                        body,
                                        exchange: exchange_for_req_worker,
                                        order_id: 0,
                                        order_status_u8: 0,
                                        order_update_time: 0,
                                        executed_qty: 0.0,
                                        response_price: 0.0,
                                    });
                                    continue;
                                }
                            } else {
                                info!(
                                    "WsRouteDecision: client_order_id={} route={} route_type=group selected_group=NA reason=no_available_endpoint candidates={}",
                                    msg.client_order_id,
                                    ws_route.route.as_str(),
                                    format_binance_um_route_candidates(&candidates, None),
                                );
                                warn!(
                                    "no Binance UM websocket endpoint group available for client_order_id={}",
                                    msg.client_order_id
                                );
                                let body = serde_json::json!({
                                    "transport": "ws",
                                    "state": "error",
                                    "reason": "no Binance UM websocket endpoint group available",
                                    "clientOrderId": msg.client_order_id,
                                })
                                .to_string();
                                let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                    req_type: msg.req_type,
                                    client_order_id: msg.client_order_id,
                                    status: 503,
                                    body,
                                    exchange: exchange_for_req_worker,
                                    order_id: 0,
                                    order_status_u8: 0,
                                    order_update_time: 0,
                                    executed_qty: 0.0,
                                    response_price: 0.0,
                                });
                            }
                            continue;
                        }
                    }

                    let mut target_endpoints = if use_ltp_backend_for_req_worker {
                        ws_endpoints.as_mut()
                    } else if exchange_for_req_worker == Exchange::Gate
                        && matches!(
                            msg.req_type,
                            TradeRequestType::GateFuturesNewOrder
                                | TradeRequestType::GateFuturesCancelOrder
                                | TradeRequestType::GateFuturesModifyOrder
                        )
                    {
                        gate_futures_ws_endpoints.as_mut()
                    } else if exchange_for_req_worker == Exchange::Binance
                        && matches!(
                            msg.req_type,
                            TradeRequestType::BinanceWsNewMarginOrder
                                | TradeRequestType::BinanceWsCancelMarginOrder
                        )
                    {
                        binance_spot_ws_endpoints.as_mut()
                    } else {
                        ws_endpoints.as_mut()
                    };

                    // 走 WebSocket - 直接轮询分配
                    if let Some(ref mut endpoints) = target_endpoints {
                        let len = endpoints.len();
                        if len == 0 {
                            warn!("no websocket endpoints available");
                            continue;
                        }

                        let start = ws_rr_cursor;
                        ws_rr_cursor = (ws_rr_cursor + 1) % len;

                        let mut target_idx = None;
                        if is_binance_um_latency_routed {
                            // 统一 RR 选路（无 group 的回退路径）；dispatch 下 is_available() 已绕开丢包端点。
                            let candidates: Vec<BinanceUmWsRouteCandidate> = endpoints
                                .iter()
                                .map(|endpoint| BinanceUmWsRouteCandidate {
                                    base_available: endpoint.is_available(),
                                })
                                .collect();
                            target_idx = select_binance_um_ws_route(&candidates, start);
                            if target_idx.is_none() {
                                info!(
                                    "WsRouteDecision: client_order_id={} route={} route_type=endpoint selected_endpoint=NA reason=no_available_endpoint candidates={}",
                                    msg.client_order_id,
                                    ws_route.route.as_str(),
                                    format_binance_um_route_candidates(&candidates, None),
                                );
                            }
                        }

                        if target_idx.is_none() && !is_binance_um_latency_routed {
                            for offset in 0..len {
                                let idx = (start + offset) % len;
                                debug!(
                                    "routing order client_order_id={} to ws endpoint {}",
                                    msg.client_order_id, idx
                                );
                                if endpoints[idx].is_available() {
                                    target_idx = Some(idx);
                                    break;
                                } else {
                                    warn!(
                                        "ws endpoint {} not accepting messages, trying next",
                                        idx
                                    );
                                }
                            }
                        }

                        if let Some(idx) = target_idx {
                            endpoints[idx].enqueue_available(WsCommand::Send(msg));
                        } else {
                            let reason = if is_binance_um_latency_routed {
                                "no Binance UM websocket endpoint available"
                            } else {
                                "all websocket endpoints unavailable"
                            };
                            warn!("{} for client_order_id={}", reason, msg.client_order_id);
                            let body = serde_json::json!({
                                "transport": "ws",
                                "state": "error",
                                "reason": reason,
                                "clientOrderId": msg.client_order_id,
                            })
                            .to_string();
                            let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                req_type: msg.req_type,
                                client_order_id: msg.client_order_id,
                                status: 503,
                                body,
                                exchange: exchange_for_req_worker,
                                order_id: 0,
                                order_status_u8: 0,
                                order_update_time: 0,
                                executed_qty: 0.0,
                                response_price: 0.0,
                            });
                        }
                    } else {
                        warn!(
                            "request type {:?} requires WebSocket but no WS endpoints available",
                            msg.req_type
                        );
                    }
                } else {
                    // 走 REST
                    if let Some(dispatcher) = &rest_dispatcher {
                        let endpoint = TradeTypeMapping::get_endpoint(msg.req_type).to_string();
                        let method = TradeTypeMapping::get_method(msg.req_type).to_string();
                        let weight = TradeTypeMapping::get_weight(msg.req_type);
                        debug!(
                            "dispatch mapping: type={:?} -> {} {} (weight={})",
                            msg.req_type, method, endpoint, weight
                        );

                        let params = match trade_request_rest_pairs(&msg) {
                            Ok(params) => params,
                            Err(err) => {
                                warn!(
                                    "invalid REST trade params: req_type={:?} client_order_id={} err={}",
                                    msg.req_type, msg.client_order_id, err
                                );
                                let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                    req_type: msg.req_type,
                                    client_order_id: msg.client_order_id,
                                    status: 400,
                                    body: err.to_string(),
                                    exchange: exchange_for_req_worker,
                                    order_id: 0,
                                    order_status_u8: 0,
                                    order_update_time: 0,
                                    executed_qty: 0.0,
                                    response_price: 0.0,
                                });
                                continue;
                            }
                        };
                        let batch_modify_params = (msg.req_type
                            == TradeRequestType::BinanceStdBatchModifyUMOrders)
                            .then(|| BinanceBatchModifyOrdersParams::from_bytes(&msg.params))
                            .flatten();

                        let evt = crate::order_event::OrderRequestEvent {
                            req_type: Some(format!("{:?}", msg.req_type)),
                            endpoint,
                            method,
                            params,
                            weight: Some(weight),
                            account: None,
                            req_id: Some(msg.client_order_id.to_string()),
                            counts_toward_order_limit: TradeTypeMapping::counts_toward_order_limit(
                                msg.req_type,
                            ),
                            recv_window_ms: None,
                        };

                        let outcome = {
                            let mut dispatcher = dispatcher.lock().await;
                            dispatcher.dispatch(evt).await
                        };
                        match outcome {
                            Ok(outcome) => {
                                debug!(
                                    "http outcome: status={}, ip={}, body_len={}",
                                    outcome.status,
                                    outcome.ip,
                                    outcome.body.len()
                                );
                                if let Some(batch) = batch_modify_params.as_ref() {
                                    for item_outcome in binance_batch_modify_outcomes(
                                        batch,
                                        outcome.status,
                                        &outcome.body,
                                        exchange_for_req_worker,
                                    ) {
                                        let _ = trade_resp_sink_for_req_worker.send(item_outcome);
                                    }
                                } else {
                                    let order_id = if msg.req_type
                                        == TradeRequestType::BinanceNewMarginOrder
                                        && (200..300).contains(&outcome.status)
                                    {
                                        serde_json::from_str::<Value>(&outcome.body)
                                            .map_or(0, |body| json_i64(body.get("orderId")))
                                    } else {
                                        0
                                    };
                                    let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                        req_type: msg.req_type,
                                        client_order_id: msg.client_order_id,
                                        status: outcome.status,
                                        body: outcome.body,
                                        exchange: exchange_for_req_worker,
                                        order_id,
                                        order_status_u8: 0,
                                        order_update_time: 0,
                                        executed_qty: 0.0,
                                        response_price: 0.0,
                                    });
                                }
                            }
                            Err(e) => {
                                debug!("http error: {}", e);
                                if let Some(batch) = batch_modify_params.as_ref() {
                                    for item_outcome in binance_batch_modify_outcomes(
                                        batch,
                                        0,
                                        &e.to_string(),
                                        exchange_for_req_worker,
                                    ) {
                                        let _ = trade_resp_sink_for_req_worker.send(item_outcome);
                                    }
                                } else {
                                    let _ = trade_resp_sink_for_req_worker.send(TradeExecOutcome {
                                        req_type: msg.req_type,
                                        client_order_id: msg.client_order_id,
                                        status: 0,
                                        body: binance_trade_transport_error_body(
                                            &msg,
                                            &e.to_string(),
                                        ),
                                        exchange: exchange_for_req_worker,
                                        order_id: 0,
                                        order_status_u8: 0,
                                        order_update_time: 0,
                                        executed_qty: 0.0,
                                        response_price: 0.0,
                                    });
                                }
                            }
                        }
                    } else {
                        warn!(
                            "request type {:?} requires REST but no REST dispatcher available",
                            msg.req_type
                        );
                    }
                }
            }

            // Shutdown ws clients
            if let Some(ref endpoints) = ws_endpoints {
                for tx in endpoints {
                    let _ = tx.send(WsCommand::Shutdown);
                }
            }
            if let Some(ref endpoints) = binance_spot_ws_endpoints {
                for tx in endpoints {
                    let _ = tx.send(WsCommand::Shutdown);
                }
            }
        });
        worker_handles.push(("req_worker", req_worker));

        // Query request router
        {
            let rest_dispatcher = rest_dispatcher.clone();
            let exchange_copy = exchange;
            let query_resp_sink = query_resp_sink.clone();
            let binance_ws_endpoints = ws_endpoints.clone();
            let binance_spot_ws_endpoints = binance_spot_ws_endpoints.clone();
            let gate_spot_ws_endpoints = ws_endpoints.clone();
            let gate_futures_ws_endpoints = gate_futures_ws_endpoints.clone();
            let hyperliquid_ws_endpoints = ws_endpoints.clone();
            let use_ltp_backend_for_query_router = use_ltp_backend;
            let shutdown_for_query_router = shutdown.clone();
            let fast_poll_for_query_router = fast_poll;
            let router_idle_spin_iters_for_query_router = router_idle_spin_iters;
            let bybit_rest_local_ip = self.local_ips.first().copied();
            let native_uta = matches!(
                exec_venue,
                Some(
                    order_common::TradingVenue::BybitFutures
                        | order_common::TradingVenue::BitgetFutures
                )
            );
            let bybit_http = if native_uta {
                crate::native_uta_exec::account_client()?
            } else {
                crate::bybit_query::build_bybit_rest_client(bybit_rest_local_ip)?
            };
            let bitget_http = if native_uta {
                crate::native_uta_exec::account_client()?
            } else {
                runtime_common::rest::client()
            };
            let query_router = tokio::task::spawn_local(async move {
                let ltp_rest = if use_ltp_backend_for_query_router {
                    Some(
                        crate::ltp_rest::LtpRestClient::from_env()
                            .expect("LTP query requires LTP_API_KEY and LTP_API_SECRET"),
                    )
                } else {
                    None
                };
                let okex_http = runtime_common::rest::client();
                let okex_creds = account_common::okex_auth::OkexCredentials::from_env().ok();
                let bybit_creds = account_common::bybit_auth::BybitCredentials::from_env().ok();
                let bitget_creds = account_common::bitget_auth::BitgetCredentials::from_env().ok();
                let gate_http = runtime_common::rest::client();
                let gate_creds = account_common::gate_auth::GateCredentials::from_env().ok();
                let mut binance_query_rr = 0usize;
                let mut gate_query_rr = 0usize;
                let mut gate_futures_query_rr = 0usize;
                let mut hyperliquid_query_rr = 0usize;
                let mut okex_query_rate_limiter = OkexQueryRateLimiter::default();
                let mut bitget_query_rate_limiter = BitgetQueryRateLimiter::default();
                let mut query_req_ingress = query_req_ingress;
                let mut idle_spin_count = 0usize;
                let mut routed_since_yield = false;

                'query_router: loop {
                    if shutdown_for_query_router.is_cancelled() {
                        break;
                    }
                    let Some(msg) = query_req_ingress.try_recv() else {
                        // 与 req_worker 相同：路由过消息就先让出线程，
                        // 让 WS 任务/IO driver 及时处理刚入队的查询。
                        if routed_since_yield {
                            routed_since_yield = false;
                            idle_spin_count = 0;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        if fast_poll_for_query_router {
                            if idle_spin_count < router_idle_spin_iters_for_query_router {
                                idle_spin_count += 1;
                                std::hint::spin_loop();
                            } else {
                                idle_spin_count = 0;
                                tokio::task::yield_now().await;
                            }
                        } else {
                            idle_spin_count = 0;
                            tokio::time::sleep(NON_FAST_POLL_IDLE_SLEEP).await;
                        }
                        continue;
                    };
                    idle_spin_count = 0;
                    routed_since_yield = true;
                    if exec_markets.is_some_and(|markets| {
                        !markets
                            .into_iter()
                            .flatten()
                            .any(|market| exec_query_request_allowed(market, msg.req_type))
                    }) {
                        let _ = query_resp_sink.send(QueryExecOutcome {
                            req_type: msg.req_type,
                            client_query_id: msg.client_query_id,
                            status: 400,
                            body: bytes::Bytes::from_static(
                                b"query does not belong to this Exec market",
                            ),
                            exchange: exchange_copy,
                            ip_used_weight_1m: None,
                            query_count_1m: None,
                        });
                        continue;
                    }
                    debug!(
                        "routing query: type={:?} client_query_id={}",
                        msg.req_type, msg.client_query_id
                    );

                    if use_ltp_backend_for_query_router {
                        let Some(ltp_rest) = ltp_rest.as_ref() else {
                            let _ = query_resp_sink.send(QueryExecOutcome {
                                req_type: msg.req_type,
                                client_query_id: msg.client_query_id,
                                status: 503,
                                body: bytes::Bytes::from_static(b"LTP REST client unavailable"),
                                exchange: exchange_copy,
                                ip_used_weight_1m: None,
                                query_count_1m: None,
                            });
                            continue;
                        };
                        let rest = ltp_rest.clone();
                        let outcomes = runtime_common::hot_core::offload(async move {
                            rest.query_snapshot(&msg, exchange_copy).await
                        })
                        .await;
                        for outcome in outcomes {
                            let _ = query_resp_sink.send(outcome);
                        }
                        continue;
                    }

                    match exchange_copy {
                        Exchange::Binance => {
                            if msg.req_type == QueryRequestType::BinanceWsUMQuery
                                || msg.req_type == QueryRequestType::BinanceWsMarginQuery
                            {
                                let target_endpoints =
                                    if msg.req_type == QueryRequestType::BinanceWsMarginQuery {
                                        binance_spot_ws_endpoints.as_ref()
                                    } else {
                                        binance_ws_endpoints.as_ref()
                                    };

                                let Some(endpoints) = target_endpoints else {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"no binance ws endpoints available",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                    continue;
                                };
                                if endpoints.is_empty() {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"no binance ws endpoints available",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                    continue;
                                }

                                let len = endpoints.len();
                                let start = binance_query_rr;
                                binance_query_rr = (binance_query_rr + 1) % len;

                                let mut target_idx = None;
                                for offset in 0..len {
                                    let idx = (start + offset) % len;
                                    if endpoints[idx].is_available() {
                                        target_idx = Some(idx);
                                        break;
                                    }
                                }

                                if let Some(idx) = target_idx {
                                    endpoints[idx].enqueue_available(WsCommand::SendQuery(msg));
                                } else {
                                    warn!(
                                        "binance ws query endpoints unavailable req_type={:?} client_query_id={}",
                                        msg.req_type, msg.client_query_id
                                    );
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"binance ws endpoints unavailable",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                continue;
                            }

                            if !QueryTypeMapping::is_binance_rest(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(
                                        b"unsupported query type for binance engine",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(dispatcher) = &rest_dispatcher else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 503,
                                    body: bytes::Bytes::from_static(
                                        b"no rest dispatcher available",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };

                            let endpoint = QueryTypeMapping::get_endpoint(msg.req_type).to_string();
                            let method = QueryTypeMapping::get_method(msg.req_type).to_string();
                            let weight = QueryTypeMapping::get_weight(msg.req_type);
                            let params = match query_request_rest_pairs(&msg) {
                                Ok(params) => params,
                                Err(err) => {
                                    warn!(
                                        "invalid REST query params: req_type={:?} client_query_id={} err={}",
                                        msg.req_type, msg.client_query_id, err
                                    );
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 400,
                                        body: bytes::Bytes::from(err.to_string()),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                    continue;
                                }
                            };

                            let evt = crate::order_event::OrderRequestEvent {
                                req_type: Some(format!("{:?}", msg.req_type)),
                                endpoint,
                                method,
                                params,
                                weight: Some(weight),
                                account: None,
                                req_id: Some(msg.client_query_id.to_string()),
                                counts_toward_order_limit: false,
                                recv_window_ms: QueryTypeMapping::recv_window_ms(msg.req_type),
                            };

                            let outcome = {
                                let mut dispatcher = dispatcher.lock().await;
                                dispatcher.dispatch(evt).await
                            };
                            match outcome {
                                Ok(outcome) => {
                                    match msg.req_type {
                                        crate::query_request::QueryRequestType::BinanceUMQuery
                                        | crate::query_request::QueryRequestType::BinanceCmQuery
                                        | crate::query_request::QueryRequestType::BinancePmCmQuery
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(v) = parse_binance_um_order_query_json(&outcome.body) {
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: v.to_bytes(),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            } else {
                                                warn!(
                                                    "binance futures order query parse failed: req_type={:?} client_query_id={} body_len={}",
                                                    msg.req_type,
                                                    msg.client_query_id,
                                                    outcome.body.len()
                                                );
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(b"E"),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinanceMarginQuery
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(v) = parse_binance_margin_order_query_json(&outcome.body) {
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: v.to_bytes(),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            } else {
                                                warn!(
                                                    "binance margin order query parse failed: client_query_id={} body_len={}",
                                                    msg.client_query_id,
                                                    outcome.body.len()
                                                );
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(b"E"),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinancePmBalanceSnapshot
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(msgs) = parse_binance_pm_balance_snapshot(&outcome.body) {
                                                for payload in msgs {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: payload,
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                }
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(
                                                        crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                    ),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinanceUmBalanceSnapshotStd
                                        | crate::query_request::QueryRequestType::BinanceCmBalanceSnapshotStd
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_binance_um_balance_snapshot_std(&outcome.body)
                                            {
                                                for payload in msgs {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: payload,
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                }
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinanceUmAccountSnapshot
                                        | crate::query_request::QueryRequestType::BinancePmCmAccountSnapshot
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(msgs) = parse_binance_um_account_snapshot(&outcome.body) {
                                                if msgs.is_empty() {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: bytes::Bytes::new(),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                } else {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status: outcome.status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                            query_count_1m: outcome.order_count_1m,
                                                        });
                                                    }
                                                }
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(
                                                        crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                    ),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinanceUmAccountSnapshotStd
                                        | crate::query_request::QueryRequestType::BinanceCmAccountSnapshotStd
                                            if outcome.status == 200 =>
                                        {
                                            let parsed = if msg.req_type
                                                == crate::query_request::QueryRequestType::BinanceUmAccountSnapshotStd
                                            {
                                                parse_binance_um_account_snapshot_std(&outcome.body)
                                            } else {
                                                parse_binance_um_account_snapshot(&outcome.body)
                                            };
                                            if let Some(msgs) = parsed {
                                                let has_position = msgs.iter().any(|payload| {
                                                    get_basic_event_type(payload)
                                                        == BasicAccountEventType::PositionUpdate
                                                });
                                                if !has_position {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: bytes::Bytes::new(),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                }
                                                for payload in msgs {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: payload,
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                }
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(
                                                        crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                    ),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BinanceSpotAccountSnapshotStd
                                            if outcome.status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_binance_spot_account_snapshot_std(&outcome.body)
                                            {
                                                for payload in msgs {
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status: outcome.status,
                                                        body: payload,
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                        query_count_1m: outcome.order_count_1m,
                                                    });
                                                }
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: outcome.status,
                                                    body: bytes::Bytes::from_static(
                                                        crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                    ),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                    query_count_1m: outcome.order_count_1m,
                                                });
                                            }
                                        }
                                        _ => {
                                            let _ = query_resp_sink.send(QueryExecOutcome {
                                                req_type: msg.req_type,
                                                client_query_id: msg.client_query_id,
                                                status: outcome.status,
                                                body: bytes::Bytes::from(outcome.body),
                                                exchange: exchange_copy,
                                                ip_used_weight_1m: outcome.ip_used_weight_1m,
                                                query_count_1m: outcome.order_count_1m,
                                            });
                                        }
                                    }
                                }
                                        Err(_e) => {
                                            let _ = query_resp_sink.send(QueryExecOutcome {
                                                req_type: msg.req_type,
                                                client_query_id: msg.client_query_id,
                                                status: 0,
                                        body: bytes::Bytes::from_static(b"E"),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                            }
                        }
                        Exchange::Okex => {
                            if !QueryTypeMapping::is_okex_rest(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(
                                        b"unsupported query type for okex engine",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(creds) = &okex_creds else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 401,
                                    body: bytes::Bytes::from_static(
                                        b"missing OKX credentials in env",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };

                            let endpoint = QueryTypeMapping::get_endpoint(msg.req_type);
                            let qs = std::str::from_utf8(&msg.params).unwrap_or("");
                            let path_with_query = if qs.is_empty() {
                                endpoint.to_string()
                            } else {
                                format!("{}?{}", endpoint, qs)
                            };

                            while let Some(block) = okex_query_rate_limiter
                                .should_block(msg.req_type, std::time::Instant::now())
                            {
                                warn!(
                                    "okex query rate limited: req_type={:?} client_query_id={} wait_ms={} queued_in_window={} limit={} window_ms={}",
                                    msg.req_type,
                                    msg.client_query_id,
                                    block.wait_for.as_millis(),
                                    block.queued_in_window,
                                    block.max_requests,
                                    block.window.as_millis()
                                );
                                tokio::select! {
                                    biased;
                                    _ = shutdown_for_query_router.cancelled() => break 'query_router,
                                    _ = tokio::time::sleep(block.wait_for) => {}
                                }
                            }
                            if let Some(snapshot) = okex_query_rate_limiter
                                .record(msg.req_type, std::time::Instant::now())
                            {
                                debug!(
                                    "okex query rate recorded: req_type={:?} client_query_id={} count_in_window={} limit={} window_ms={}",
                                    msg.req_type,
                                    msg.client_query_id,
                                    snapshot.queued_in_window,
                                    snapshot.max_requests,
                                    snapshot.window.as_millis()
                                );
                            }

                            match crate::okex_query::okex_rest_get(
                                &okex_http,
                                creds,
                                &path_with_query,
                            )
                            .await
                            {
                                Ok((status, body)) => {
                                    let body_bytes = match msg.req_type {
                                        crate::query_request::QueryRequestType::OkexMarginQuery
                                            | crate::query_request::QueryRequestType::OkexUMQuery
                                            if status == 200 =>
                                        {
                                            match parse_okex_order_query_json(&body) {
                                                OkexOrderQueryParseResult::Success(v) => {
                                                    v.to_bytes()
                                                }
                                                OkexOrderQueryParseResult::Error {
                                                    kind: OkexOrderQueryParseErrorKind::OrderNotFound,
                                                    ..
                                                } => bytes::Bytes::from_static(
                                                    ORDER_QUERY_NOT_FOUND_MARKER,
                                                ),
                                                OkexOrderQueryParseResult::Error {
                                                    kind: OkexOrderQueryParseErrorKind::Other,
                                                    code: okx_code,
                                                    msg: okx_msg,
                                                } => {
                                                    const QUERY_RESP_HEADER_LEN: usize = 4 + 8;
                                                    let max_body_len = QUERY_RESP_PAYLOAD
                                                        .saturating_sub(QUERY_RESP_HEADER_LEN);
                                                    warn!(
                                                        "okex order query parse failed: client_query_id={} http_status={} okx_code={} okx_msg={} body_len={} max_body_len={}",
                                                        msg.client_query_id,
                                                        status,
                                                        okx_code,
                                                        okx_msg,
                                                        body.len(),
                                                        max_body_len
                                                    );
                                                    bytes::Bytes::from_static(b"E")
                                                }
                                            }
                                        }
                                        crate::query_request::QueryRequestType::OkexAccountBalanceSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_okex_account_balance_snapshot(&body)
                                            {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                            }
                                            warn!("okex account balance snapshot parse produced no basic msgs; skipping response body");
                                            bytes::Bytes::new()
                                        }
                                        crate::query_request::QueryRequestType::OkexPositionsSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) = parse_okex_positions_snapshot(&body) {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                            }
                                            warn!("okex positions snapshot parse produced no basic msgs; skipping response body");
                                            bytes::Bytes::new()
                                        }
                                        _ => bytes::Bytes::from(body),
                                    };
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status,
                                        body: body_bytes,
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                Err(e) => {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 0,
                                        body: bytes::Bytes::from(e.to_string()),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                            }
                        }
                        Exchange::Gate => {
                            if matches!(
                                msg.req_type,
                                crate::query_request::QueryRequestType::GateUnifiedOrderQuery
                                    | crate::query_request::QueryRequestType::GateFuturesOrderQuery
                            ) {
                                let target_endpoints = if matches!(
                                    msg.req_type,
                                    crate::query_request::QueryRequestType::GateFuturesOrderQuery
                                ) {
                                    gate_futures_ws_endpoints.as_ref()
                                } else {
                                    gate_spot_ws_endpoints.as_ref()
                                };

                                let Some(endpoints) = target_endpoints else {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"no gate ws endpoints available",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                    continue;
                                };
                                if endpoints.is_empty() {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"no gate ws endpoints available",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                    continue;
                                }

                                let (cursor, len) = if matches!(
                                    msg.req_type,
                                    crate::query_request::QueryRequestType::GateFuturesOrderQuery
                                ) {
                                    let len = endpoints.len();
                                    let start = gate_futures_query_rr;
                                    gate_futures_query_rr = (gate_futures_query_rr + 1) % len;
                                    (start, len)
                                } else {
                                    let len = endpoints.len();
                                    let start = gate_query_rr;
                                    gate_query_rr = (gate_query_rr + 1) % len;
                                    (start, len)
                                };

                                let mut target_idx = None;
                                for offset in 0..len {
                                    let idx = (cursor + offset) % len;
                                    if endpoints[idx].is_available() {
                                        target_idx = Some(idx);
                                        break;
                                    }
                                }

                                if let Some(idx) = target_idx {
                                    endpoints[idx].enqueue_available(WsCommand::SendQuery(msg));
                                } else {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 503,
                                        body: bytes::Bytes::from_static(
                                            b"gate ws query dispatch failed",
                                        ),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                continue;
                            }

                            if !QueryTypeMapping::is_gate_rest(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(
                                        b"unsupported query type for gate engine",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(creds) = &gate_creds else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 401,
                                    body: bytes::Bytes::from_static(
                                        b"missing Gate credentials in env",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };

                            let endpoint = QueryTypeMapping::get_endpoint(msg.req_type);
                            let qs = std::str::from_utf8(&msg.params).unwrap_or("");

                            let extra_headers = if matches!(
                                msg.req_type,
                                crate::query_request::QueryRequestType::GateUnifiedPositionsSnapshot
                            ) {
                                &[("X-Gate-Size-Decimal", "1")][..]
                            } else {
                                &[][..]
                            };
                            match crate::gate_query::gate_rest_get_with_headers(
                                &gate_http,
                                creds,
                                endpoint,
                                qs,
                                extra_headers,
                            )
                            .await
                            {
                                Ok((status, body)) => {
                                    let body_bytes = match msg.req_type {
                                        crate::query_request::QueryRequestType::GateUnifiedBalanceSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_gate_unified_balance_snapshot(&body)
                                            {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                            }
                                            warn!("gate unified balance snapshot parse produced no basic msgs; skipping response body");
                                            bytes::Bytes::new()
                                        }
                                        crate::query_request::QueryRequestType::GateUnifiedPositionsSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(parsed) =
                                                parse_gate_positions_snapshot_with_meta(&body)
                                            {
                                                if !parsed.msgs.is_empty() {
                                                    for payload in parsed.msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                                let no_positions = parsed.rows_total == 0
                                                    || (parsed.rows_with_inst > 0
                                                        && parsed.rows_with_nonzero_size == 0
                                                        && parsed.rows_with_pnl == 0);
                                                if no_positions {
                                                    info!(
                                                        "gate positions snapshot empty; rows_total={}, rows_with_inst={}, rows_nonzero_size={}, rows_with_pnl={}",
                                                        parsed.rows_total,
                                                        parsed.rows_with_inst,
                                                        parsed.rows_with_nonzero_size,
                                                        parsed.rows_with_pnl
                                                    );
                                                    bytes::Bytes::new()
                                                } else {
                                                    warn!(
                                                        "gate positions snapshot parse produced no basic msgs; rows_total={}, rows_with_inst={}, rows_nonzero_size={}, rows_with_pnl={}",
                                                        parsed.rows_total,
                                                        parsed.rows_with_inst,
                                                        parsed.rows_with_nonzero_size,
                                                        parsed.rows_with_pnl
                                                    );
                                                    bytes::Bytes::from_static(b"E")
                                                }
                                            } else {
                                                warn!(
                                                    "gate positions snapshot parse failed; body_len={}",
                                                    body.len()
                                                );
                                                bytes::Bytes::from_static(b"E")
                                            }
                                        }
                                        _ => bytes::Bytes::from(body),
                                    };
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status,
                                        body: body_bytes,
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                Err(e) => {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 0,
                                        body: bytes::Bytes::from(e.to_string()),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                            }
                        }
                        Exchange::Bybit => {
                            if !QueryTypeMapping::is_bybit_rest(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(
                                        b"unsupported query type for bybit engine",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(creds) = &bybit_creds else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 401,
                                    body: bytes::Bytes::from_static(
                                        b"missing Bybit credentials in env",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };

                            let endpoint = QueryTypeMapping::get_endpoint(msg.req_type);
                            let qs = std::str::from_utf8(&msg.params).unwrap_or("");
                            let is_bybit_snapshot = matches!(
                                msg.req_type,
                                crate::query_request::QueryRequestType::BybitAccountBalanceSnapshot
                                    | crate::query_request::QueryRequestType::BybitPositionsSnapshot
                            );
                            if !is_bybit_snapshot {
                                debug!(
                                    "trade_engine bybit query start req_type={:?} client_query_id={} endpoint={} qs={}",
                                    msg.req_type, msg.client_query_id, endpoint, qs
                                );
                            }

                            if matches!(
                                msg.req_type,
                                crate::query_request::QueryRequestType::BybitPositionsSnapshot
                            ) {
                                match crate::bybit_query::bybit_rest_get_position_list_pages(
                                    &bybit_http,
                                    creds,
                                    endpoint,
                                    qs,
                                )
                                .await
                                {
                                    Ok(pages) => {
                                        let page_refs: Vec<&str> =
                                            pages.iter().map(String::as_str).collect();
                                        if let Some(msgs) =
                                            parse_bybit_positions_snapshot_pages(page_refs)
                                        {
                                            if msgs.is_empty() {
                                                debug!(
                                                    "trade_engine bybit positions snapshot returned empty list req_type={:?} client_query_id={} pages={}",
                                                    msg.req_type,
                                                    msg.client_query_id,
                                                    pages.len()
                                                );
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: 200,
                                                    body: bytes::Bytes::new(),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: None,
                                                    query_count_1m: None,
                                                });
                                            } else {
                                                for payload in msgs {
                                                    let _ =
                                                        query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status: 200,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                }
                                                let _ = query_resp_sink.send(QueryExecOutcome {
                                                    req_type: msg.req_type,
                                                    client_query_id: msg.client_query_id,
                                                    status: 200,
                                                    body: bytes::Bytes::from_static(
                                                        crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                    ),
                                                    exchange: exchange_copy,
                                                    ip_used_weight_1m: None,
                                                    query_count_1m: None,
                                                });
                                            }
                                        } else {
                                            warn!(
                                                "trade_engine bybit positions snapshot parse failed req_type={:?} client_query_id={} pages={}",
                                                msg.req_type,
                                                msg.client_query_id,
                                                pages.len()
                                            );
                                            let _ = query_resp_sink.send(QueryExecOutcome {
                                                req_type: msg.req_type,
                                                client_query_id: msg.client_query_id,
                                                status: 200,
                                                body: bytes::Bytes::from_static(b"E"),
                                                exchange: exchange_copy,
                                                ip_used_weight_1m: None,
                                                query_count_1m: None,
                                            });
                                        }
                                    }
                                    Err(e) => {
                                        warn!(
                                            "trade_engine bybit positions snapshot failed req_type={:?} client_query_id={} endpoint={} qs={} err={:#}",
                                            msg.req_type,
                                            msg.client_query_id,
                                            endpoint,
                                            qs,
                                            e
                                        );
                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                            req_type: msg.req_type,
                                            client_query_id: msg.client_query_id,
                                            status: 0,
                                            body: bytes::Bytes::from(e.to_string()),
                                            exchange: exchange_copy,
                                            ip_used_weight_1m: None,
                                            query_count_1m: None,
                                        });
                                    }
                                }
                                continue;
                            }

                            match crate::bybit_query::bybit_rest_get(
                                &bybit_http,
                                creds,
                                endpoint,
                                qs,
                            )
                            .await
                            {
                                Ok((status, body)) => {
                                    let bybit_summary = summarize_bybit_response(&body);
                                    if !is_bybit_snapshot {
                                        debug!(
                                            "trade_engine bybit query response req_type={:?} client_query_id={} status={} {}",
                                            msg.req_type,
                                            msg.client_query_id,
                                            status,
                                            bybit_summary
                                        );
                                    }
                                    let body_bytes = match msg.req_type {
                                        crate::query_request::QueryRequestType::BybitMarginQuery
                                        | crate::query_request::QueryRequestType::BybitUMQuery
                                            if status == 200 =>
                                        {
                                            match parse_bybit_order_query_json(&body) {
                                                BybitOrderQueryParseResult::Success(v) => v.to_bytes(),
                                                BybitOrderQueryParseResult::Error {
                                                    kind: BybitOrderQueryParseErrorKind::OrderNotFound,
                                                    ..
                                                } => bytes::Bytes::from_static(ORDER_QUERY_NOT_FOUND_MARKER),
                                                BybitOrderQueryParseResult::Error { .. } => {
                                                    bytes::Bytes::from_static(b"E")
                                                }
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BybitAccountBalanceSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_bybit_account_balance_snapshot(&body)
                                            {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                            }
                                            warn!(
                                                "trade_engine bybit balance snapshot parse produced no basic msgs req_type={:?} client_query_id={} status={} {} body={}",
                                                msg.req_type,
                                                msg.client_query_id,
                                                status,
                                                bybit_summary,
                                                truncate_for_log(&body, 512)
                                            );
                                            bytes::Bytes::new()
                                        }
                                        _ => bytes::Bytes::from(body),
                                    };

                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status,
                                        body: body_bytes,
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                Err(e) => {
                                    warn!(
                                        "trade_engine bybit query failed req_type={:?} client_query_id={} endpoint={} qs={} err={:#}",
                                        msg.req_type,
                                        msg.client_query_id,
                                        endpoint,
                                        qs,
                                        e
                                    );
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 0,
                                        body: bytes::Bytes::from(e.to_string()),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                            }
                        }
                        Exchange::Bitget => {
                            if !QueryTypeMapping::is_bitget_rest(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(
                                        b"unsupported query type for bitget engine",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(creds) = &bitget_creds else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 401,
                                    body: bytes::Bytes::from_static(
                                        b"missing Bitget credentials in env",
                                    ),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };

                            let now = std::time::Instant::now();
                            if let Some(block) =
                                bitget_query_rate_limiter.should_block(msg.req_type, now)
                            {
                                warn!(
                                    "bitget query rate-limited: req_type={:?} client_query_id={} queued_in_window={} max_requests={} window_ms={} wait_ms={}",
                                    msg.req_type,
                                    msg.client_query_id,
                                    block.queued_in_window,
                                    block.max_requests,
                                    block.window.as_millis(),
                                    block.wait_for.as_millis()
                                );
                                tokio::time::sleep(block.wait_for).await;
                            }
                            let _ = bitget_query_rate_limiter
                                .record(msg.req_type, std::time::Instant::now());

                            let endpoint = QueryTypeMapping::get_endpoint(msg.req_type);
                            let qs = std::str::from_utf8(&msg.params).unwrap_or("");
                            match crate::bitget_query::bitget_rest_get(
                                &bitget_http,
                                creds,
                                endpoint,
                                qs,
                            )
                            .await
                            {
                                Ok((status, body)) => {
                                    let body_bytes = match msg.req_type {
                                        crate::query_request::QueryRequestType::BitgetMarginQuery
                                        | crate::query_request::QueryRequestType::BitgetUMQuery
                                        | crate::query_request::QueryRequestType::BitgetCoinFuturesQuery
                                            if status == 200 =>
                                        {
                                            match parse_bitget_order_query_json(&body) {
                                                BitgetOrderQueryParseResult::Success(v) => v.to_bytes(),
                                                BitgetOrderQueryParseResult::Error {
                                                    kind: BitgetOrderQueryParseErrorKind::OrderNotFound,
                                                    ..
                                                } => bytes::Bytes::from_static(ORDER_QUERY_NOT_FOUND_MARKER),
                                                BitgetOrderQueryParseResult::Error { .. } => {
                                                    bytes::Bytes::from_static(b"E")
                                                }
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BitgetAccountBalanceSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) =
                                                parse_bitget_account_balance_snapshot(&body)
                                            {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                            }
                                            warn!(
                                                "bitget account balance snapshot parse produced no basic msgs; body={}",
                                                truncate_for_log(&body, 512)
                                            );
                                            bytes::Bytes::new()
                                        }
                                        crate::query_request::QueryRequestType::BitgetPositionsSnapshot
                                        | crate::query_request::QueryRequestType::BitgetCoinPositionsSnapshot
                                            if status == 200 =>
                                        {
                                            if let Some(msgs) = parse_bitget_positions_snapshot(&body)
                                            {
                                                if !msgs.is_empty() {
                                                    for payload in msgs {
                                                        let _ = query_resp_sink.send(QueryExecOutcome {
                                                            req_type: msg.req_type,
                                                            client_query_id: msg.client_query_id,
                                                            status,
                                                            body: payload,
                                                            exchange: exchange_copy,
                                                            ip_used_weight_1m: None,
                                                            query_count_1m: None,
                                                        });
                                                    }
                                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                                        req_type: msg.req_type,
                                                        client_query_id: msg.client_query_id,
                                                        status,
                                                        body: bytes::Bytes::from_static(
                                                            crate::query_request::SNAPSHOT_COMPLETE_MARKER,
                                                        ),
                                                        exchange: exchange_copy,
                                                        ip_used_weight_1m: None,
                                                        query_count_1m: None,
                                                    });
                                                    continue;
                                                }
                                                bytes::Bytes::new()
                                            } else {
                                                warn!(
                                                    "bitget positions snapshot parse failed; body={}",
                                                    truncate_for_log(&body, 512)
                                                );
                                                bytes::Bytes::from_static(b"E")
                                            }
                                        }
                                        crate::query_request::QueryRequestType::BitgetUsdtAvailableSnapshot
                                            if status == 200 =>
                                        {
                                            parse_bitget_usdt_available_snapshot(&body)
                                                .map(|snapshot| snapshot.to_bytes())
                                                .unwrap_or_else(|| {
                                                    warn!(
                                                        "bitget USDT available snapshot parse failed; body={}",
                                                        truncate_for_log(&body, 512)
                                                    );
                                                    bytes::Bytes::from_static(b"E")
                                                })
                                        }
                                        crate::query_request::QueryRequestType::BitgetUsdtMaxTransferable
                                            if status == 200 =>
                                        {
                                            parse_bitget_usdt_max_transferable(&body)
                                                .map(|snapshot| snapshot.to_bytes())
                                                .unwrap_or_else(|| {
                                                    warn!(
                                                        "bitget USDT max transferable parse failed; body={}",
                                                        truncate_for_log(&body, 512)
                                                    );
                                                    bytes::Bytes::from_static(b"E")
                                                })
                                        }
                                        _ => bytes::Bytes::from(body),
                                    };

                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status,
                                        body: body_bytes,
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                                Err(e) => {
                                    let _ = query_resp_sink.send(QueryExecOutcome {
                                        req_type: msg.req_type,
                                        client_query_id: msg.client_query_id,
                                        status: 0,
                                        body: bytes::Bytes::from(e.to_string()),
                                        exchange: exchange_copy,
                                        ip_used_weight_1m: None,
                                        query_count_1m: None,
                                    });
                                }
                            }
                        }
                        Exchange::Hyperliquid => {
                            if !QueryTypeMapping::is_hyperliquid_ws(msg.req_type) {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 400,
                                    body: bytes::Bytes::from_static(b"E"),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }
                            let Some(endpoints) = hyperliquid_ws_endpoints.as_ref() else {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 503,
                                    body: bytes::Bytes::from_static(b"E"),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            };
                            if endpoints.is_empty() {
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 503,
                                    body: bytes::Bytes::from_static(b"E"),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                                continue;
                            }

                            let len = endpoints.len();
                            let start = hyperliquid_query_rr;
                            hyperliquid_query_rr = (hyperliquid_query_rr + 1) % len;
                            let target = (0..len)
                                .map(|offset| (start + offset) % len)
                                .find(|idx| endpoints[*idx].is_available());
                            if let Some(idx) = target {
                                endpoints[idx].enqueue_available(WsCommand::SendQuery(msg));
                            } else {
                                warn!(
                                    "hyperliquid ws query endpoints unavailable req_type={:?} client_query_id={}",
                                    msg.req_type, msg.client_query_id
                                );
                                let _ = query_resp_sink.send(QueryExecOutcome {
                                    req_type: msg.req_type,
                                    client_query_id: msg.client_query_id,
                                    status: 503,
                                    body: bytes::Bytes::from_static(b"E"),
                                    exchange: exchange_copy,
                                    ip_used_weight_1m: None,
                                    query_count_1m: None,
                                });
                            }
                        }
                        _ => {
                            let _ = query_resp_sink.send(QueryExecOutcome {
                                req_type: msg.req_type,
                                client_query_id: msg.client_query_id,
                                status: 400,
                                body: bytes::Bytes::from_static(b"E"),
                                exchange: exchange_copy,
                                ip_used_weight_1m: None,
                                query_count_1m: None,
                            });
                        }
                    }
                }
            });
            worker_handles.push(("query_router", query_router));
        }

        let mut failed = None;
        if cross {
            // Alone, a dead worker is caught by the process manager's checks. Here
            // the other exchanges keep the process alive, so report it.
            let mut check = tokio::time::interval(Duration::from_secs(1));
            check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while failed.is_none() {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = check.tick() => {
                        failed = worker_handles
                            .iter()
                            .find(|(_, handle)| handle.is_finished())
                            .map(|(name, _)| *name);
                    }
                }
            }
            shutdown.cancel();
        } else {
            shutdown.cancelled().await;
        }

        info!("trade_engine shutdown requested; stopping workers");

        // Give ws clients a direct shutdown signal to shorten reconnect/backoff delays.
        if let Some(endpoints) = &ws_endpoints {
            for tx in endpoints {
                let _ = tx.send(WsCommand::Shutdown);
            }
        }
        if let Some(endpoints) = &binance_spot_ws_endpoints {
            for tx in endpoints {
                let _ = tx.send(WsCommand::Shutdown);
            }
        }
        drop(ws_endpoints);

        for (name, handle) in worker_handles {
            join_or_abort(name, handle).await;
        }

        info!("trade_engine shutdown complete");
        match failed {
            Some(name) => Err(anyhow!("trade_engine worker {name} stopped unexpectedly")),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        binance_batch_modify_order_rest_pairs, binance_batch_modify_outcomes,
        binance_modify_order_rest_pairs, binance_std_usdt_transfer_rest_pairs,
        binance_trade_transport_error_body, configured_binance_ws_markets, enable_ipc_fast_poll,
        exec_query_request_allowed, exec_trade_request_allowed, parse_bool_env,
        read_only_trade_rejection, router_idle_spin_iters, trade_request_rest_pairs,
        DEFAULT_TE_ROUTER_IDLE_SPIN_ITERS,
    };
    use crate::query_request::QueryRequestType;
    use crate::trade_request::{
        BinanceBatchModifyOrdersParams, BinanceMarginBorrow, BinanceModifyOrderParams,
        BinanceNewOrderParams, BinancePriceMatch, TradeRequestMsg, TradeRequestType,
    };
    use order_common::Side;
    use runtime_common::exchange::Exchange;
    use serde_json::Value;
    use signal_common::tick_math::QuantizedValue;
    use std::sync::{Mutex, OnceLock};

    fn env_test_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    #[test]
    fn binance_pm_rest_order_keeps_borrow_only_when_requested() {
        for (borrow, margin_buy, keep_on_cancel) in [
            (BinanceMarginBorrow::None, false, false),
            (BinanceMarginBorrow::AutoBorrow, true, false),
            (BinanceMarginBorrow::KeepOnCancel, true, true),
        ] {
            let request = BinanceNewOrderParams::request_bytes_from_parts(
                TradeRequestType::BinanceNewMarginOrder,
                123,
                456,
                "BTCUSDT",
                Side::Buy,
                order_common::OrderType::Limit,
                QuantizedValue::from_decimal(0.01).unwrap(),
                QuantizedValue::from_decimal(60_000.0).unwrap(),
                false,
                borrow,
                false,
                false,
                false,
            )
            .unwrap();
            let msg = TradeRequestMsg::parse(&request).unwrap();
            let params = BinanceNewOrderParams::from_bytes(&msg.params).unwrap();
            assert_eq!(params.margin_borrow, borrow);
            let fields: std::collections::BTreeMap<_, _> = trade_request_rest_pairs(&msg)
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(fields.contains_key("sideEffectType"), margin_buy);
            assert_eq!(
                fields.get("autoRepayAtCancel").map(String::as_str),
                keep_on_cancel.then_some("false")
            );
            let error = binance_trade_transport_error_body(&msg, "timeout");
            assert_eq!(
                serde_json::from_str::<Value>(&error)
                    .ok()
                    .and_then(|body| body["code"].as_i64()),
                keep_on_cancel.then_some(i64::from(
                    order_common::trade_error_code::ACTION_RESULT_UNKNOWN
                ))
            );
        }
    }

    #[test]
    fn read_only_rejection_preserves_request_identity_for_orders_and_cancels() {
        for req_type in [
            TradeRequestType::OkexNewUMOrder,
            TradeRequestType::OkexCancelUMOrder,
        ] {
            let msg = TradeRequestMsg::create(req_type, 123, 456, b"{}").unwrap();
            let response = read_only_trade_rejection(&msg, Exchange::Okex);
            assert_eq!(response.req_type, req_type);
            assert_eq!(response.client_order_id, 456);
            assert_eq!(response.status, 403);
            assert_eq!(response.order_id, 0);
            assert_eq!(response.executed_qty, 0.0);
        }
    }

    #[test]
    fn fair_cross_modify_market_routing_and_read_only_rejection() {
        use order_common::TradingVenue::*;
        use QueryRequestType::*;
        use TradeRequestType::*;
        let routes = [
            (
                BitgetFutures,
                BitgetModifyUMOrder,
                BitgetUMQuery,
                Exchange::Bitget,
            ),
            (
                GateFutures,
                GateFuturesModifyOrder,
                GateFuturesOrderQuery,
                Exchange::Gate,
            ),
            (
                BinanceFutures,
                BinanceWsModifyUMOrder,
                BinanceWsUMQuery,
                Exchange::Binance,
            ),
        ];
        for (venue, request, query, exchange) in routes {
            assert!(crate::trade_type_mapping::TradeTypeMapping::is_websocket(
                request
            ));
            for (other, _, _, _) in routes {
                assert_eq!(exec_trade_request_allowed(other, request), venue == other);
                assert_eq!(exec_query_request_allowed(other, query), venue == other);
            }
            let msg = TradeRequestMsg::create(request, 123, 456, b"{}").unwrap();
            let rejected = read_only_trade_rejection(&msg, exchange);
            assert_eq!(rejected.status, 403);
            assert_eq!(rejected.req_type, request);
            assert_eq!(rejected.client_order_id, 456);
        }
        assert!(!exec_query_request_allowed(
            GateFutures,
            GateUnifiedOrderQuery
        ));
    }

    #[test]
    fn native_uta_exec_routes_orders_and_queries_without_cash_or_coin() {
        use order_common::TradingVenue::*;
        use QueryRequestType::*;
        use TradeRequestType::*;
        for (venue, new, cancel, query, position, spot) in [
            (
                BybitFutures,
                BybitNewUMOrder,
                BybitCancelUMOrder,
                BybitUMQuery,
                BybitPositionsSnapshot,
                BybitNewMarginOrder,
            ),
            (
                BitgetFutures,
                BitgetNewUMOrder,
                BitgetCancelUMOrder,
                BitgetUMQuery,
                BitgetPositionsSnapshot,
                BitgetNewMarginOrder,
            ),
        ] {
            assert!(exec_trade_request_allowed(venue, new));
            assert!(exec_trade_request_allowed(venue, cancel));
            assert!(exec_query_request_allowed(venue, query));
            assert!(exec_query_request_allowed(venue, position));
            assert!(!exec_trade_request_allowed(venue, spot));
            assert!(!exec_trade_request_allowed(
                venue,
                BitgetNewCoinFuturesOrder
            ));
            assert!(!exec_query_request_allowed(
                venue,
                BitgetCoinPositionsSnapshot
            ));
            assert!(!exec_query_request_allowed(venue, BinanceUmAccountSnapshot));
        }
    }

    #[test]
    fn binance_std_transfer_forces_direction_and_usdt_asset() {
        let msg = crate::trade_request::TradeRequestMsg::create(
            crate::trade_request::TradeRequestType::BinanceStdUmToMainTransfer,
            1,
            -1,
            b"amount=123.45&type=MAIN_UMFUTURE&asset=BTC",
        )
        .expect("trade msg");

        let pairs = binance_std_usdt_transfer_rest_pairs(&msg).expect("pairs");
        assert_eq!(
            pairs,
            vec![
                ("amount".to_string(), "123.45".to_string()),
                ("asset".to_string(), "USDT".to_string()),
                ("type".to_string(), "UMFUTURE_MAIN".to_string()),
            ]
        );
    }

    fn best_modify(client_order_id: i64, side: Side) -> BinanceModifyOrderParams {
        BinanceModifyOrderParams::at_best_price(
            "BTCUSDT",
            side,
            QuantizedValue::from_decimal(0.01).unwrap(),
            1000 + client_order_id,
            client_order_id,
            None,
        )
    }

    #[test]
    fn coin_modify_rest_serializes_native_symbol_and_contract_count() {
        for kind in [
            TradeRequestType::BinanceModifyCmOrder,
            TradeRequestType::BinancePmModifyCmOrder,
        ] {
            let params = BinanceModifyOrderParams::with_price(
                "BTCUSD_PERP",
                Side::Buy,
                QuantizedValue::from_decimal(5.0).unwrap(),
                QuantizedValue::from_decimal(50000.5).unwrap(),
                1042,
                42,
                None,
            );
            let bytes = params.request_bytes(kind, 1, 42).unwrap();
            let msg = TradeRequestMsg::parse(&bytes).unwrap();
            let pairs = trade_request_rest_pairs(&msg).unwrap();
            assert!(pairs.contains(&("symbol".to_string(), "BTCUSD_PERP".to_string())));
            assert!(pairs.contains(&("quantity".to_string(), "5".to_string())));
            assert!(pairs.contains(&("price".to_string(), "50000.5".to_string())));
        }
    }

    #[test]
    fn binance_modify_rest_pairs_select_price_or_queue() {
        let explicit = BinanceModifyOrderParams::with_price(
            "BTCUSDT",
            Side::Buy,
            QuantizedValue::from_decimal(0.01).unwrap(),
            QuantizedValue::from_decimal(65000.5).unwrap(),
            1042,
            42,
            Some(9),
        );
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceStdModifyUMOrder,
            1,
            42,
            &explicit.to_bytes().unwrap(),
        )
        .unwrap();
        let pairs = binance_modify_order_rest_pairs(&msg).unwrap();
        assert!(pairs.contains(&("price".to_string(), "65000.5".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "priceMatch"));

        let best = best_modify(43, Side::Sell);
        assert_eq!(best.price_match, BinancePriceMatch::Queue);
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceModifyUMOrder,
            1,
            43,
            &best.to_bytes().unwrap(),
        )
        .unwrap();
        let pairs = binance_modify_order_rest_pairs(&msg).unwrap();
        assert!(pairs.contains(&("priceMatch".to_string(), "QUEUE".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "price"));
    }

    #[test]
    fn binance_papi_modify_rejects_urlencoded_params() {
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceModifyUMOrder,
            1,
            42,
            b"symbol=BTCUSDT&side=BUY&quantity=0.01&priceMatch=QUEUE&origClientOrderId=42",
        )
        .unwrap();
        assert!(trade_request_rest_pairs(&msg).is_err());
    }

    #[test]
    fn binance_batch_modify_serializes_and_fans_out_partial_results() {
        let batch = BinanceBatchModifyOrdersParams {
            orders: vec![best_modify(42, Side::Buy), best_modify(43, Side::Sell)],
        };
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceStdBatchModifyUMOrders,
            1,
            99,
            &batch.to_bytes().unwrap(),
        )
        .unwrap();
        let pairs = binance_batch_modify_order_rest_pairs(&msg).unwrap();
        let encoded = pairs
            .iter()
            .find(|(key, _)| key == "batchOrders")
            .map(|(_, value)| value)
            .unwrap();
        let json: Value = serde_json::from_str(encoded).unwrap();
        assert_eq!(json.as_array().unwrap().len(), 2);
        assert_eq!(json[0]["priceMatch"], "QUEUE");
        assert!(json[0].get("response_client_order_id").is_none());

        let body = r#"[
            {"orderId":1042,"status":"NEW","updateTime":123,"executedQty":"0","price":"65000.0"},
            {"code":-2011,"msg":"Unknown order sent."}
        ]"#;
        let outcomes = binance_batch_modify_outcomes(&batch, 200, body, Exchange::Binance);
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0].client_order_id, 42);
        assert_eq!(outcomes[0].order_id, 1042);
        assert_eq!(outcomes[0].order_status_u8, 1);
        assert_eq!(outcomes[0].response_price, 65000.0);
        assert_eq!(outcomes[1].client_order_id, 43);
        assert!(outcomes[1].body.contains("-2011"));
    }

    #[test]
    fn coin_only_venue_disables_unrelated_binance_trade_websockets() {
        let _guard = env_test_lock();
        for name in ["OPEN_VENUE", "HEDGE_VENUE", "EXEC_START_VENUE", "VENUE"] {
            std::env::remove_var(name);
        }
        std::env::set_var("EXEC_VENUE", "binance-coin-futures");
        assert_eq!(configured_binance_ws_markets(), (false, false));
        std::env::set_var("OPEN_VENUE", "binance-margin");
        assert_eq!(configured_binance_ws_markets(), (false, false));
        std::env::remove_var("OPEN_VENUE");
        std::env::remove_var("EXEC_VENUE");
    }

    #[test]
    fn exec_rejects_foreign_market_orders_cancels_and_position_queries() {
        use order_common::TradingVenue::{BinanceCoinFutures as Cm, BinanceFutures as Um};
        for request in [
            TradeRequestType::BinanceNewCmOrder,
            TradeRequestType::BinancePmNewCmOrder,
            TradeRequestType::BinanceCancelCmOrder,
            TradeRequestType::BinancePmCancelCmOrder,
            TradeRequestType::BinanceModifyCmOrder,
            TradeRequestType::BinancePmModifyCmOrder,
        ] {
            assert!(exec_trade_request_allowed(Cm, request));
            assert!(!exec_trade_request_allowed(Um, request));
        }
        for request in [
            TradeRequestType::BinanceNewUMOrder,
            TradeRequestType::BinanceWsNewUMOrder,
            TradeRequestType::BinanceCancelUMOrder,
            TradeRequestType::BinanceWsCancelUMOrder,
            TradeRequestType::BinanceWsModifyUMOrder,
        ] {
            assert!(exec_trade_request_allowed(Um, request));
            assert!(!exec_trade_request_allowed(Cm, request));
        }
        for venue in [Cm, Um] {
            assert!(!exec_trade_request_allowed(
                venue,
                TradeRequestType::BinanceNewMarginOrder
            ));
            assert!(exec_query_request_allowed(
                venue,
                QueryRequestType::BinancePmAccountSnapshot
            ));
            assert!(exec_query_request_allowed(
                venue,
                QueryRequestType::BinancePmBalanceSnapshot
            ));
        }
        assert!(!exec_query_request_allowed(
            Cm,
            QueryRequestType::BinanceUmAccountSnapshot
        ));
        assert!(!exec_query_request_allowed(
            Um,
            QueryRequestType::BinancePmCmAccountSnapshot
        ));
    }

    #[test]
    fn parse_bool_env_accepts_common_values() {
        assert_eq!(parse_bool_env("1"), Some(true));
        assert_eq!(parse_bool_env("true"), Some(true));
        assert_eq!(parse_bool_env("on"), Some(true));
        assert_eq!(parse_bool_env("0"), Some(false));
        assert_eq!(parse_bool_env("false"), Some(false));
        assert_eq!(parse_bool_env("off"), Some(false));
        assert_eq!(parse_bool_env("maybe"), None);
    }

    #[test]
    fn enable_ipc_fast_poll_defaults_off() {
        let _guard = env_test_lock();
        std::env::remove_var("ENABLE_IPC_FAST_POLL");
        std::env::remove_var("enable_ipc_fast_poll");
        assert!(!enable_ipc_fast_poll());
    }

    #[test]
    fn enable_ipc_fast_poll_honors_env() {
        let _guard = env_test_lock();
        std::env::set_var("ENABLE_IPC_FAST_POLL", "1");
        assert!(enable_ipc_fast_poll());
        std::env::set_var("ENABLE_IPC_FAST_POLL", "off");
        assert!(!enable_ipc_fast_poll());
        std::env::remove_var("ENABLE_IPC_FAST_POLL");
    }

    #[test]
    fn enable_ipc_fast_poll_accepts_lowercase_env_name() {
        let _guard = env_test_lock();
        std::env::set_var("enable_ipc_fast_poll", "yes");
        assert!(enable_ipc_fast_poll());
        std::env::remove_var("enable_ipc_fast_poll");
    }

    #[test]
    fn router_idle_spin_iters_disables_spin_when_fast_poll_is_off() {
        let _guard = env_test_lock();
        std::env::remove_var("TE_ROUTER_IDLE_SPIN_ITERS");
        assert_eq!(
            router_idle_spin_iters(true),
            DEFAULT_TE_ROUTER_IDLE_SPIN_ITERS
        );
        assert_eq!(router_idle_spin_iters(false), 0);
    }

    #[test]
    fn router_idle_spin_iters_ignores_env_override_when_fast_poll_is_off() {
        let _guard = env_test_lock();
        std::env::set_var("TE_ROUTER_IDLE_SPIN_ITERS", "2048");
        assert_eq!(router_idle_spin_iters(true), 2048);
        assert_eq!(router_idle_spin_iters(false), 0);
        std::env::remove_var("TE_ROUTER_IDLE_SPIN_ITERS");
    }
}
