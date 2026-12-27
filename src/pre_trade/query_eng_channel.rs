use anyhow::{anyhow, Result};
use bytes::Bytes;
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use log::{debug, info, warn};
use std::borrow::Cow;
use std::cell::{OnceCell, RefCell};
use std::rc::Rc;

use crate::pre_trade::account_open_block::handle_account_open_block_query_response;
use crate::pre_trade::hyperliquid_account_hash_from_env;
use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::order_manager::OrderExecutionStatus;
use crate::pre_trade::response_reconcile::{
    apply_query_response_as_updates, is_hyperliquid_order_query,
};
use crate::pre_trade::PersistChannel;
use crate::strategy::order_query_parser::parse_compact_order_query_resp;
use crate::strategy::{OrphanStrategyManager, StrategyManager};
use ipc_common::iceoryx_publisher::{
    QUERY_REQ_PAYLOAD, QUERY_RESP_PAYLOAD, QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use mkt_parsers::msg::basic_account_msg::{
    get_basic_event_type, split_basic_account_event, BasicAccountEventType, BasicAccountRiskMsg,
    BasicAccountScope, BasicBalanceMsg, BasicBorrowInterestMsg, BasicPositionMsg,
    BasicUmUnrealizedMsg,
};
use order_common::{ExecutionType, OrderStatus, TimeInForce, TradingVenue};
use order_common::{OrderQueryOrderUpdate, OrderQueryTradeUpdate};
use order_common::{QueryEngineResponse, QueryEngineResponseMessage};
use runtime_common::exchange::Exchange;
use runtime_common::fast_hash::{fast_hash_map, FastHashMap};
use runtime_common::ipc_service_name::build_service_name;
use runtime_common::time_util::get_timestamp_us;
use trade_engine::query_request::{
    is_snapshot_complete_body, snapshot_begin_scope, HyperliquidQueryParams, QueryRequestType,
};

thread_local! {
    static QUERY_ENG_HUB: OnceCell<QueryEngHub> = const { OnceCell::new() };
}

const QUERY_REQ_PUBLISH_SLOW_WARN_US: i64 = 50_000;

fn query_request_create_time_us(bytes: &Bytes) -> Option<i64> {
    if bytes.len() < 16 {
        return None;
    }
    Some(i64::from_le_bytes(bytes[8..16].try_into().ok()?))
}

fn unwrap_hyperliquid_query_response(
    resp: QueryEngineResponseMessage,
    expected_hash: [u8; 32],
) -> Result<QueryEngineResponseMessage> {
    let bound = HyperliquidQueryParams::from_bytes(resp.body_bytes())
        .ok_or_else(|| anyhow!("Hyperliquid query response is missing account identity"))?;
    if bound.account_hash != expected_hash {
        return Err(anyhow!(
            "Hyperliquid query response account/network identity mismatch"
        ));
    }
    Ok(QueryEngineResponseMessage::new(
        resp.req_type(),
        resp.client_query_id(),
        bound.body,
    ))
}

fn is_hyperliquid_account_state_snapshot(req_type: Option<QueryRequestType>) -> bool {
    matches!(
        req_type,
        Some(
            QueryRequestType::HyperliquidClearinghouseSnapshot
                | QueryRequestType::HyperliquidSpotStateSnapshot
        )
    )
}

fn snapshot_initializes_exec_venue(
    req_type: QueryRequestType,
    venue: TradingVenue,
    binance_is_standard: bool,
) -> bool {
    match venue {
        TradingVenue::BinanceMargin => {
            if binance_is_standard {
                req_type == QueryRequestType::BinanceSpotAccountSnapshotStd
            } else {
                req_type == QueryRequestType::BinancePmBalanceSnapshot
            }
        }
        TradingVenue::BinanceFutures => {
            if binance_is_standard {
                req_type == QueryRequestType::BinanceUmAccountSnapshotStd
            } else {
                req_type == QueryRequestType::BinanceUmAccountSnapshot
            }
        }
        TradingVenue::BinanceCoinFutures => {
            if binance_is_standard {
                req_type == QueryRequestType::BinanceCmAccountSnapshotStd
            } else {
                req_type == QueryRequestType::BinancePmCmAccountSnapshot
            }
        }
        TradingVenue::OkexMargin => req_type == QueryRequestType::OkexAccountBalanceSnapshot,
        TradingVenue::OkexFutures => req_type == QueryRequestType::OkexPositionsSnapshot,
        TradingVenue::GateMargin => req_type == QueryRequestType::GateUnifiedBalanceSnapshot,
        TradingVenue::GateFutures => req_type == QueryRequestType::GateUnifiedPositionsSnapshot,
        TradingVenue::BybitMargin => req_type == QueryRequestType::BybitAccountBalanceSnapshot,
        TradingVenue::BybitFutures => req_type == QueryRequestType::BybitPositionsSnapshot,
        TradingVenue::BitgetMargin => req_type == QueryRequestType::BitgetAccountBalanceSnapshot,
        TradingVenue::BitgetFutures => req_type == QueryRequestType::BitgetPositionsSnapshot,
        TradingVenue::BitgetCoinFutures => {
            req_type == QueryRequestType::BitgetCoinPositionsSnapshot
        }
        TradingVenue::HyperliquidMargin => {
            req_type == QueryRequestType::HyperliquidSpotStateSnapshot
        }
        // `clearinghouseState` covers only the default perp DEX. The complete
        // all-DEX snapshot is owned exclusively by the private account stream.
        TradingVenue::HyperliquidFutures => false,
        _ => false,
    }
}

fn hyperliquid_scope_matches_venue(scope: BasicAccountScope, venue: TradingVenue) -> bool {
    match venue {
        TradingVenue::HyperliquidMargin => matches!(
            scope,
            BasicAccountScope::HyperliquidStdSpot
                | BasicAccountScope::HyperliquidUnified
                | BasicAccountScope::HyperliquidPortfolioMargin
        ),
        TradingVenue::HyperliquidFutures => matches!(
            scope,
            BasicAccountScope::HyperliquidStdPerp
                | BasicAccountScope::HyperliquidUnified
                | BasicAccountScope::HyperliquidPortfolioMargin
        ),
        _ => false,
    }
}

#[derive(Debug, Default)]
struct HyperliquidSnapshotReadiness {
    spot_complete: bool,
}

impl HyperliquidSnapshotReadiness {
    fn record_complete(&mut self, req_type: QueryRequestType) {
        if req_type == QueryRequestType::HyperliquidSpotStateSnapshot {
            self.spot_complete = true;
        }
    }

    fn initializes_venue(&self, scope: BasicAccountScope, venue: TradingVenue) -> bool {
        match scope {
            BasicAccountScope::HyperliquidStdSpot => {
                venue == TradingVenue::HyperliquidMargin && self.spot_complete
            }
            // The Info clearinghouse query only covers the default DEX. Only
            // the complete private stream can initialize perpetual or shared
            // collateral account state, even if a query emits COMPLETE.
            _ => false,
        }
    }
}

fn dispatch_query_response_to_strategy_manager(
    strategy_mgr: &Rc<RefCell<StrategyManager>>,
    strategy_id: i32,
    response: &dyn QueryEngineResponse,
) -> bool {
    let client_order_id = response.client_query_id();
    let strategy_opt = {
        let mut mgr = strategy_mgr.borrow_mut();
        if mgr.contains(strategy_id) {
            mgr.take(strategy_id)
        } else {
            None
        }
    };
    if let Some(mut strategy) = strategy_opt {
        let matched = strategy.is_strategy_order(client_order_id);
        if matched {
            let _ = apply_query_response_as_updates(strategy.as_mut(), response);
        }
        if strategy.is_active() {
            strategy_mgr.borrow_mut().insert(strategy);
        }
        matched
    } else {
        false
    }
}

fn dispatch_query_response_to_orphan_manager(
    orphan_strategy_mgr: &Rc<RefCell<OrphanStrategyManager>>,
    strategy_id: i32,
    response: &dyn QueryEngineResponse,
) -> bool {
    let client_order_id = response.client_query_id();
    let strategy_opt = {
        let mut mgr = orphan_strategy_mgr.borrow_mut();
        if let Some(strategy) = mgr.take_by_order_id(client_order_id) {
            Some(strategy)
        } else if mgr.contains(strategy_id) {
            mgr.take(strategy_id)
        } else {
            None
        }
    };
    if let Some(mut strategy) = strategy_opt {
        let matched = strategy.is_strategy_order(client_order_id);
        if matched {
            let _ = apply_query_response_as_updates(strategy.as_mut(), response);
        }
        if strategy.is_active() {
            orphan_strategy_mgr.borrow_mut().insert(strategy);
        }
        matched
    } else {
        false
    }
}

pub struct QueryEngHub {
    channels: RefCell<FastHashMap<String, QueryEngChannel>>,
}

impl QueryEngHub {
    pub fn with<F, R>(f: F) -> R
    where
        F: FnOnce(&QueryEngHub) -> R,
    {
        QUERY_ENG_HUB.with(|cell| {
            let hub = cell.get_or_init(|| {
                info!("Initializing QueryEngHub singleton with default exchange (binance)");
                let hub = QueryEngHub::new();
                hub.ensure_exchange("binance")
                    .expect("Failed to initialize default QueryEngHub");
                hub
            });
            f(hub)
        })
    }

    pub fn initialize<S>(exchanges: S) -> Result<()>
    where
        S: IntoIterator,
        S::Item: AsRef<str>,
    {
        QUERY_ENG_HUB.with(|cell| {
            if cell.get().is_some() {
                return Err(anyhow!("QueryEngHub already initialized"));
            }
            let hub = QueryEngHub::new();
            for exchange in exchanges {
                hub.ensure_exchange(exchange.as_ref())?;
            }
            cell.set(hub)
                .map_err(|_| anyhow!("Failed to set QueryEngHub (race condition)"))
        })
    }

    pub fn ensure_registered(exchange: &str) -> Result<()> {
        Self::with(|hub| hub.ensure_exchange(exchange))
    }

    pub fn publish_query_request(exchange: &str, bytes: &Bytes) -> Result<()> {
        Self::with(|hub| hub.publish_to_exchange(exchange, bytes))
    }

    pub fn drain_pending_responses() -> bool {
        Self::with(|hub| hub.drain_pending_responses_inner())
    }

    pub fn drain_pending_responses_limit(max_responses: usize) -> bool {
        Self::with(|hub| hub.drain_pending_responses_inner_limit(max_responses))
    }

    fn drain_pending_responses_inner(&self) -> bool {
        self.drain_pending_responses_inner_limit(usize::MAX)
    }

    fn drain_pending_responses_inner_limit(&self, max_responses: usize) -> bool {
        let mut any = false;
        let mut received = 0usize;
        for channel in self.channels.borrow_mut().values_mut() {
            if received >= max_responses {
                break;
            }
            let count = channel.drain_query_responses_limit(max_responses - received);
            received += count;
            any |= count > 0;
        }
        any
    }

    /// 发布 query 请求并同步刷新对应订单的最近一次发送时间戳（submit_t）。
    ///
    /// 调用方在 strategy 层有 `client_order_id` 时统一走该 helper：先把 OrderManager
    /// 中对应订单的 `submit_t` 覆写为当前本地时间（µs），随后通过 iceoryx 发布请求。
    pub fn publish_query_request_for(
        client_order_id: i64,
        exchange: &str,
        bytes: &Bytes,
    ) -> Result<()> {
        let publish_start_us = get_timestamp_us();
        let create_time_us = query_request_create_time_us(bytes);
        if let Some(om) = MonitorChannel::try_order_manager() {
            om.borrow_mut().update(client_order_id, |order| {
                order.set_submit_time(publish_start_us);
            });
        }
        let result = Self::publish_query_request(exchange, bytes);
        let publish_done_us = get_timestamp_us();
        let publish_cost_us = publish_done_us.saturating_sub(publish_start_us);
        let build_to_publish_done_us = create_time_us
            .filter(|create_time_us| *create_time_us > 0)
            .map(|create_time_us| publish_done_us.saturating_sub(create_time_us));
        let build_to_publish_slow = build_to_publish_done_us
            .map(|latency_us| latency_us >= QUERY_REQ_PUBLISH_SLOW_WARN_US)
            .unwrap_or(false);
        if publish_cost_us >= QUERY_REQ_PUBLISH_SLOW_WARN_US || build_to_publish_slow {
            let result_status = if result.is_ok() { "ok" } else { "err" };
            warn!(
                "QueryReqLatency: publish_slow client_order_id={} exchange={} bytes_len={} create_time_us={:?} publish_start_us={} publish_done_us={} publish_cost_us={} build_to_publish_done_us={:?} result={}",
                client_order_id,
                exchange,
                bytes.len(),
                create_time_us,
                publish_start_us,
                publish_done_us,
                publish_cost_us,
                build_to_publish_done_us,
                result_status
            );
        }
        result
    }

    fn new() -> Self {
        Self {
            channels: RefCell::new(fast_hash_map()),
        }
    }

    fn publish_to_exchange(&self, exchange: &str, bytes: &Bytes) -> Result<()> {
        let key = Self::normalize_exchange(exchange);
        {
            let channels = self.channels.borrow();
            if let Some(channel) = channels.get(key.as_ref()) {
                return channel.publish_query_request(bytes);
            }
        }
        self.ensure_exchange_key(key.as_ref())?;
        let channels = self.channels.borrow();
        let Some(channel) = channels.get(key.as_ref()) else {
            return Err(anyhow!("QueryEngHub: exchange '{}' not registered", key));
        };
        channel.publish_query_request(bytes)
    }

    fn ensure_exchange(&self, exchange: &str) -> Result<()> {
        let key = Self::normalize_exchange(exchange);
        self.ensure_exchange_key(key.as_ref())
    }

    fn ensure_exchange_key(&self, key: &str) -> Result<()> {
        if self.channels.borrow().contains_key(key) {
            return Ok(());
        }

        info!(
            "QueryEngHub: registering query engine channel for exchange '{}'",
            key
        );
        let channel = QueryEngChannel::new(key)?;
        self.channels.borrow_mut().insert(key.to_string(), channel);
        Ok(())
    }

    fn normalize_exchange(exchange: &str) -> Cow<'_, str> {
        let trimmed = exchange.trim();
        if trimmed.bytes().all(|b| !b.is_ascii_uppercase()) {
            Cow::Borrowed(trimmed)
        } else {
            Cow::Owned(trimmed.to_ascii_lowercase())
        }
    }
}

struct QueryEngChannel {
    exchange: String,
    exchange_enum: Exchange,
    query_req_publisher: Publisher<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()>,
    _resp_node: Node<ipc::Service>,
    resp_subscriber: Subscriber<ipc::Service, [u8; QUERY_RESP_PAYLOAD], ()>,
    active_hyperliquid_snapshots: FastHashMap<(u32, i64), BasicAccountScope>,
    hyperliquid_snapshot_readiness: HyperliquidSnapshotReadiness,
    hyperliquid_account_hash: Option<[u8; 32]>,
    cqg_queries: RefCell<FastHashMap<i64, (i64, i64)>>,
}

fn query_delivery_required(exchange: &str) -> bool {
    matches!(exchange, "binance" | "gate" | "bitget")
}

fn check_query_delivery(exchange: &str, delivered: usize) -> Result<()> {
    anyhow::ensure!(
        !query_delivery_required(exchange) || delivered > 0,
        "{exchange} trade engine did not receive query request"
    );
    Ok(())
}

impl QueryEngChannel {
    fn new(exchange: &str) -> Result<Self> {
        let query_req_service = build_service_name(&format!("query_reqs/{}", exchange));
        let query_resp_service = build_service_name(&format!("query_resps/{}", exchange));

        let req_node = NodeBuilder::new()
            .name(&NodeName::new(&format!(
                "pre_trade_query_req_{}",
                exchange
            ))?)
            .create::<ipc::Service>()?;

        let req_service = req_node
            .service_builder(&ServiceName::new(&query_req_service)?)
            .publish_subscribe::<[u8; QUERY_REQ_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?;

        if query_delivery_required(exchange) {
            anyhow::ensure!(
                req_service.static_config().history_size() == 0,
                "{exchange} query requests must not be replayed to new subscribers"
            );
        }
        let query_req_publisher = req_service.publisher_builder().create()?;
        info!(
            "QueryEngHub: query request publisher created on '{}' (exchange={})",
            query_req_service, exchange
        );

        let exchange_enum = Exchange::from_str(exchange)
            .ok_or_else(|| anyhow!("QueryEngHub: unsupported exchange '{}'", exchange))?;
        let hyperliquid_account_hash = if exchange_enum == Exchange::Hyperliquid {
            Some(hyperliquid_account_hash_from_env().map_err(anyhow::Error::msg)?)
        } else {
            None
        };
        let (resp_node, resp_subscriber) =
            Self::create_query_resp_subscriber(exchange, &query_resp_service)?;

        Ok(Self {
            exchange: exchange.to_string(),
            exchange_enum,
            query_req_publisher,
            _resp_node: resp_node,
            resp_subscriber,
            active_hyperliquid_snapshots: fast_hash_map(),
            hyperliquid_snapshot_readiness: HyperliquidSnapshotReadiness::default(),
            hyperliquid_account_hash,
            cqg_queries: RefCell::new(fast_hash_map()),
        })
    }

    fn publish_query_request(&self, bytes: &Bytes) -> Result<()> {
        let cqg = self.exchange_enum == Exchange::Cqg;
        let cqg_query = if cqg {
            anyhow::ensure!(
                bytes.len() <= QUERY_REQ_PAYLOAD,
                "CQG query exceeds IPC payload"
            );
            super::cqg_routing::validate_query_request(bytes)?
        } else {
            None
        };
        if bytes.is_empty() {
            return Ok(());
        }

        if bytes.len() > QUERY_REQ_PAYLOAD {
            anyhow::ensure!(
                !query_delivery_required(&self.exchange),
                "{} query exceeds IPC payload",
                self.exchange,
            );
            warn!(
                "Query request truncated: len={} capacity={}",
                bytes.len(),
                QUERY_REQ_PAYLOAD
            );
        }

        let mut buf = [0u8; QUERY_REQ_PAYLOAD];
        let copy_len = bytes.len().min(QUERY_REQ_PAYLOAD);
        buf[..copy_len].copy_from_slice(&bytes[..copy_len]);

        let sample = self.query_req_publisher.loan_uninit()?;
        let sample = sample.write_payload(buf);
        let delivered = sample.send()?;
        check_query_delivery(&self.exchange, delivered)?;
        if cqg {
            anyhow::ensure!(delivered != 0, "CQG query engine is not subscribed");
            if let Some((query_id, order_id)) = cqg_query {
                let now = get_timestamp_us();
                let mut queries = self.cqg_queries.borrow_mut();
                queries.retain(|_, (id, expiry)| *id != order_id && *expiry > now);
                queries.insert(query_id, (order_id, now + 300_000_000));
            }
        }
        Ok(())
    }

    fn create_query_resp_subscriber(
        exchange: &str,
        service_name: &str,
    ) -> Result<(
        Node<ipc::Service>,
        Subscriber<ipc::Service, [u8; QUERY_RESP_PAYLOAD], ()>,
    )> {
        let node = NodeBuilder::new()
            .name(&NodeName::new(&format!(
                "pre_trade_query_resp_{}",
                exchange
            ))?)
            .create::<ipc::Service>()?;

        let service = node
            .service_builder(&ServiceName::new(service_name)?)
            .publish_subscribe::<[u8; QUERY_RESP_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?;

        let subscriber: Subscriber<ipc::Service, [u8; QUERY_RESP_PAYLOAD], ()> =
            service.subscriber_builder().create()?;

        info!(
            "QueryEngHub: query response subscribed on '{}' (exchange={})",
            service_name, exchange
        );

        Ok((node, subscriber))
    }

    fn drain_query_responses_limit(&mut self, max_responses: usize) -> usize {
        let exchange = self.exchange.as_str();
        let exchange_enum = self.exchange_enum;
        let mut received = 0usize;
        while received < max_responses {
            match self.resp_subscriber.receive() {
                Ok(Some(sample)) => {
                    received += 1;
                    let payload = sample.payload();
                    match QueryEngineResponseMessage::from_payload(payload) {
                        Ok(resp) => {
                            let resp = if let Some(expected_hash) = self.hyperliquid_account_hash {
                                match unwrap_hyperliquid_query_response(resp, expected_hash) {
                                    Ok(resp) => resp,
                                    Err(err) => {
                                        warn!("ignore unbound Hyperliquid query response: {err:#}");
                                        continue;
                                    }
                                }
                            } else {
                                resp
                            };
                            let req_type = QueryRequestType::try_from(resp.req_type()).ok();
                            if self.exchange_enum == Exchange::Hyperliquid
                                && is_hyperliquid_account_state_snapshot(req_type)
                            {
                                warn!(
                                    "ignore Hyperliquid account snapshot query response; authenticated private stream is the sole balance/position writer: req_type={:?} client_query_id={}",
                                    req_type,
                                    resp.client_query_id()
                                );
                                continue;
                            }
                            let body = resp.body_bytes().as_ref();
                            let actual_len = body
                                .iter()
                                .rposition(|&b| b != 0)
                                .map(|pos| pos + 1)
                                .unwrap_or(0);
                            if exchange_enum == Exchange::Cqg {
                                if req_type == Some(QueryRequestType::CqgOrderStatus) {
                                    let query =
                                        self.cqg_queries.get_mut().get(&resp.client_query_id());
                                    if let Some(&(order_id, expires)) = query {
                                        if expires > get_timestamp_us() {
                                            super::cqg_routing::apply_query_response(
                                                order_id,
                                                &body[..actual_len],
                                            );
                                        }
                                    }
                                }
                                continue;
                            }
                            if matches!(
                                req_type,
                                Some(
                                    QueryRequestType::BinanceWsMarginQuery
                                        | QueryRequestType::BinanceWsUMQuery
                                        | QueryRequestType::BinanceMarginQuery
                                        | QueryRequestType::BinanceUMQuery
                                )
                            ) {
                                let body_kind = if actual_len == 0 {
                                    "empty"
                                } else if actual_len == 1 && body[0] == b'E' {
                                    "error_marker"
                                } else if actual_len == 1 && body[0] == b'N' {
                                    "not_found_marker"
                                } else if parse_compact_order_query_resp(resp.body_bytes())
                                    .is_some()
                                {
                                    "compact_order"
                                } else {
                                    "opaque"
                                };
                                info!(
                                    "QueryEngHub: recv binance query response req_type={:?} client_query_id={} body_kind={} body_len={}",
                                    req_type,
                                    resp.client_query_id(),
                                    body_kind,
                                    actual_len
                                );
                            }
                            if let Some(req_type) = req_type {
                                if crate::pre_trade::binance_pm_buy_capacity::handle_query_response(
                                    req_type,
                                    resp.client_query_id(),
                                    resp.body_bytes(),
                                ) {
                                    continue;
                                }
                                if crate::pre_trade::reduce_only_lock::handle_query_response(
                                    req_type,
                                    resp.client_query_id(),
                                    resp.body_bytes(),
                                ) {
                                    continue;
                                }
                                if handle_account_open_block_query_response(
                                    req_type,
                                    resp.client_query_id(),
                                    resp.body_bytes(),
                                ) {
                                    continue;
                                }
                            }

                            // Snapshot queries return basic account messages (no huge JSON body).
                            if matches!(
                                resp.req_type(),
                                6101 | 6102
                                    | 6103
                                    | 6104
                                    | 6105
                                    | 7101
                                    | 7102
                                    | 8101
                                    | 8102
                                    | 9101
                                    | 9102
                                    | 9203
                                    | 9204
                                    | 9401
                                    | 9402
                            ) {
                                let response_body = resp.body_bytes().as_ref();
                                let body_is_empty = response_body.iter().all(|b| *b == 0);

                                // Apply into MonitorChannel managers (same semantics as account_pubs basic stream).
                                let mc = MonitorChannel::instance();
                                let open_venue = mc.open_venue();
                                let hedge_venue = mc.hedge_venue();
                                let open_exchange =
                                    Exchange::from_str(open_venue.trade_engine_exchange())
                                        .unwrap_or(exchange_enum);
                                let hedge_exchange =
                                    Exchange::from_str(hedge_venue.trade_engine_exchange())
                                        .unwrap_or(exchange_enum);
                                let binance_is_standard =
                                    mc.order_manager().borrow().binance_is_standard();
                                let hyperliquid_snapshot_req = req_type.filter(|request_type| {
                                    matches!(
                                        request_type,
                                        QueryRequestType::HyperliquidClearinghouseSnapshot
                                            | QueryRequestType::HyperliquidSpotStateSnapshot
                                    )
                                });
                                if let (Some(request_type), Some(scope_u32)) = (
                                    hyperliquid_snapshot_req,
                                    snapshot_begin_scope(response_body),
                                ) {
                                    let account_scope = BasicAccountScope::from_u32(scope_u32);
                                    let valid_scope = match request_type {
                                        QueryRequestType::HyperliquidSpotStateSnapshot => matches!(
                                            account_scope,
                                            BasicAccountScope::HyperliquidStdSpot
                                                | BasicAccountScope::HyperliquidUnified
                                                | BasicAccountScope::HyperliquidPortfolioMargin
                                        ),
                                        QueryRequestType::HyperliquidClearinghouseSnapshot => {
                                            // Never clear all-DEX state using a default-DEX query.
                                            false
                                        }
                                        _ => false,
                                    };
                                    if !valid_scope {
                                        warn!(
                                            "Hyperliquid snapshot BEGIN has invalid scope req_type={request_type:?} scope={}",
                                            account_scope.as_str()
                                        );
                                        continue;
                                    }
                                    let request_type_u32 = request_type as u32;
                                    self.active_hyperliquid_snapshots.retain(
                                        |(active_type, _), _| *active_type != request_type_u32,
                                    );
                                    self.active_hyperliquid_snapshots.insert(
                                        (request_type_u32, resp.client_query_id()),
                                        account_scope,
                                    );

                                    let mut cleared = false;
                                    match request_type {
                                        QueryRequestType::HyperliquidSpotStateSnapshot => {
                                            if open_exchange == exchange_enum
                                                && hyperliquid_scope_matches_venue(
                                                    account_scope,
                                                    open_venue,
                                                )
                                            {
                                                if let Some(balance) = mc.open_balance_mgr() {
                                                    balance.borrow_mut().clear();
                                                    cleared = true;
                                                }
                                            }
                                            if hedge_exchange == exchange_enum
                                                && hedge_venue != open_venue
                                                && hyperliquid_scope_matches_venue(
                                                    account_scope,
                                                    hedge_venue,
                                                )
                                            {
                                                if let Some(balance) = mc.hedge_balance_mgr() {
                                                    balance.borrow_mut().clear();
                                                    cleared = true;
                                                }
                                            }
                                            if let Some(settlement) = mc.usdt_mgr(account_scope) {
                                                settlement.borrow_mut().clear();
                                                cleared = true;
                                            }
                                        }
                                        QueryRequestType::HyperliquidClearinghouseSnapshot => {
                                            if open_exchange == exchange_enum
                                                && hyperliquid_scope_matches_venue(
                                                    account_scope,
                                                    open_venue,
                                                )
                                            {
                                                if let Some((um, _)) = mc.open_um_mgr() {
                                                    um.borrow_mut().clear();
                                                    cleared = true;
                                                }
                                            }
                                            if hedge_exchange == exchange_enum
                                                && hedge_venue != open_venue
                                                && hyperliquid_scope_matches_venue(
                                                    account_scope,
                                                    hedge_venue,
                                                )
                                            {
                                                if let Some((um, _)) = mc.hedge_um_mgr() {
                                                    um.borrow_mut().clear();
                                                    cleared = true;
                                                }
                                            }
                                            if account_scope
                                                == BasicAccountScope::HyperliquidStdPerp
                                            {
                                                if let Some(settlement) = mc.usdt_mgr(account_scope)
                                                {
                                                    settlement.borrow_mut().clear();
                                                    cleared = true;
                                                }
                                            }
                                        }
                                        _ => {}
                                    }
                                    if cleared {
                                        MonitorChannel::mark_basic_state_dirty();
                                    }
                                    continue;
                                }
                                if is_snapshot_complete_body(response_body) {
                                    if let Some(request_type) = hyperliquid_snapshot_req {
                                        let key = (request_type as u32, resp.client_query_id());
                                        let Some(account_scope) =
                                            self.active_hyperliquid_snapshots.remove(&key)
                                        else {
                                            warn!(
                                                "Hyperliquid snapshot COMPLETE without matching BEGIN req_type={request_type:?} client_query_id={}",
                                                resp.client_query_id()
                                            );
                                            continue;
                                        };
                                        self.hyperliquid_snapshot_readiness
                                            .record_complete(request_type);
                                        if self
                                            .hyperliquid_snapshot_readiness
                                            .initializes_venue(account_scope, open_venue)
                                        {
                                            mc.mark_arb_startup_net_seen_for_venue(
                                                open_venue,
                                                "query_snapshot_complete",
                                            );
                                        }
                                        if hedge_venue != open_venue
                                            && self
                                                .hyperliquid_snapshot_readiness
                                                .initializes_venue(account_scope, hedge_venue)
                                        {
                                            mc.mark_arb_startup_net_seen_for_venue(
                                                hedge_venue,
                                                "query_snapshot_complete",
                                            );
                                        }
                                        if open_venue == hedge_venue
                                            && self
                                                .hyperliquid_snapshot_readiness
                                                .initializes_venue(account_scope, open_venue)
                                        {
                                            mc.mark_exec_position_snapshot_ready(
                                                open_venue,
                                                "query_snapshot_complete",
                                            );
                                        }
                                        continue;
                                    }
                                    for venue in [open_venue, hedge_venue] {
                                        if req_type.is_some_and(|req_type| {
                                            snapshot_initializes_exec_venue(
                                                req_type,
                                                venue,
                                                binance_is_standard,
                                            )
                                        }) {
                                            mc.mark_exec_position_snapshot_ready(
                                                venue,
                                                "query_snapshot_complete",
                                            );
                                        }
                                    }
                                    continue;
                                }
                                if hyperliquid_snapshot_req.is_some()
                                    && actual_len == 1
                                    && response_body[0] == b'E'
                                {
                                    let request_type = hyperliquid_snapshot_req.unwrap();
                                    self.active_hyperliquid_snapshots
                                        .remove(&(request_type as u32, resp.client_query_id()));
                                    continue;
                                }
                                if let Some(request_type) = hyperliquid_snapshot_req {
                                    let key = (request_type as u32, resp.client_query_id());
                                    if !self.active_hyperliquid_snapshots.contains_key(&key) {
                                        warn!(
                                            "ignore Hyperliquid partial snapshot row without a complete BEGIN/COMPLETE transaction req_type={request_type:?} client_query_id={}",
                                            resp.client_query_id()
                                        );
                                        continue;
                                    }
                                }
                                let wrapped = split_basic_account_event(response_body)
                                    .filter(|(_, scope, _)| *scope != BasicAccountScope::Unknown);
                                let event_type = wrapped
                                    .map(|(event_type, _, _)| event_type)
                                    .unwrap_or_else(|| get_basic_event_type(response_body));
                                let body = wrapped
                                    .map(|(_, _, payload)| payload)
                                    .unwrap_or(response_body);
                                if matches!(
                                    req_type,
                                    Some(
                                        QueryRequestType::BinanceUmAccountSnapshot
                                            | QueryRequestType::BinanceUmAccountSnapshotStd
                                            | QueryRequestType::BinanceCmAccountSnapshotStd
                                            | QueryRequestType::BinancePmCmAccountSnapshot
                                            | QueryRequestType::OkexPositionsSnapshot
                                            | QueryRequestType::GateUnifiedPositionsSnapshot
                                            | QueryRequestType::BybitPositionsSnapshot
                                            | QueryRequestType::BitgetPositionsSnapshot
                                            | QueryRequestType::BitgetCoinPositionsSnapshot
                                            | QueryRequestType::HyperliquidClearinghouseSnapshot
                                    )
                                ) && body_is_empty
                                {
                                    let mut cleared = false;
                                    if open_venue.is_futures()
                                        && exchange_enum == open_exchange
                                        && req_type.is_some_and(|request_type| {
                                            snapshot_initializes_exec_venue(
                                                request_type,
                                                open_venue,
                                                binance_is_standard,
                                            )
                                        })
                                    {
                                        if let Some((um, _)) = mc.open_um_mgr() {
                                            um.borrow_mut().clear();
                                            cleared = true;
                                            mc.mark_arb_startup_net_seen_for_venue(
                                                open_venue,
                                                "query_positions_empty",
                                            );
                                        }
                                    }
                                    if hedge_venue.is_futures()
                                        && exchange_enum == hedge_exchange
                                        && req_type.is_some_and(|request_type| {
                                            snapshot_initializes_exec_venue(
                                                request_type,
                                                hedge_venue,
                                                binance_is_standard,
                                            )
                                        })
                                    {
                                        if let Some((um, _)) = mc.hedge_um_mgr() {
                                            um.borrow_mut().clear();
                                            cleared = true;
                                            mc.mark_arb_startup_net_seen_for_venue(
                                                hedge_venue,
                                                "query_positions_empty",
                                            );
                                        }
                                    }
                                    if cleared {
                                        info!(
                                            "positions snapshot returned empty list; cleared pre_trade UM state exchange={} req_type={:?}",
                                            exchange, req_type
                                        );
                                        for venue in [open_venue, hedge_venue] {
                                            if req_type.is_some_and(|req_type| {
                                                snapshot_initializes_exec_venue(
                                                    req_type,
                                                    venue,
                                                    binance_is_standard,
                                                )
                                            }) {
                                                mc.mark_exec_position_snapshot_ready(
                                                    venue,
                                                    "query_positions_empty",
                                                );
                                            }
                                        }
                                    }
                                    continue;
                                }
                                let inferred_account_scope = match req_type {
                                    Some(QueryRequestType::BinanceWsMarginQuery) => {
                                        BasicAccountScope::BinanceStdSpot
                                    }
                                    Some(QueryRequestType::BinanceWsUMQuery) => {
                                        BasicAccountScope::BinanceStdUm
                                    }
                                    Some(QueryRequestType::BinanceUmBalanceSnapshotStd)
                                    | Some(QueryRequestType::BinanceUmAccountSnapshotStd) => {
                                        BasicAccountScope::BinanceStdUm
                                    }
                                    Some(QueryRequestType::BinanceCmQuery)
                                    | Some(QueryRequestType::BinanceCmBalanceSnapshotStd)
                                    | Some(QueryRequestType::BinanceCmAccountSnapshotStd) => {
                                        BasicAccountScope::BinanceStdCm
                                    }
                                    Some(QueryRequestType::BinanceSpotAccountSnapshotStd) => {
                                        BasicAccountScope::BinanceStdSpot
                                    }
                                    Some(QueryRequestType::BinanceMarginQuery)
                                    | Some(QueryRequestType::BinanceUMQuery) => {
                                        BasicAccountScope::BinanceUnified
                                    }
                                    Some(QueryRequestType::BinancePmCmQuery)
                                    | Some(QueryRequestType::BinancePmCmAccountSnapshot) => {
                                        BasicAccountScope::BinanceUnifiedCm
                                    }
                                    Some(QueryRequestType::OkexMarginQuery)
                                    | Some(QueryRequestType::OkexUMQuery) => {
                                        BasicAccountScope::OkexUnified
                                    }
                                    Some(QueryRequestType::BybitMarginQuery)
                                    | Some(QueryRequestType::BybitUMQuery) => {
                                        BasicAccountScope::BybitUnified
                                    }
                                    Some(QueryRequestType::GateUnifiedOrderQuery)
                                    | Some(QueryRequestType::GateFuturesOrderQuery) => {
                                        BasicAccountScope::GateUnified
                                    }
                                    Some(QueryRequestType::BitgetCoinFuturesQuery)
                                    | Some(QueryRequestType::BitgetCoinPositionsSnapshot) => {
                                        BasicAccountScope::BitgetUnifiedCoinFutures
                                    }
                                    _ => match exchange_enum {
                                        Exchange::Binance => {
                                            if binance_is_standard {
                                                BasicAccountScope::Unknown
                                            } else {
                                                BasicAccountScope::BinanceUnified
                                            }
                                        }
                                        Exchange::Okex => BasicAccountScope::OkexUnified,
                                        Exchange::Gate => BasicAccountScope::GateUnified,
                                        Exchange::Bitget => BasicAccountScope::BitgetUnified,
                                        Exchange::Bybit => BasicAccountScope::BybitUnified,
                                        _ => BasicAccountScope::Unknown,
                                    },
                                };
                                let account_scope = wrapped
                                    .map(|(_, scope, _)| scope)
                                    .unwrap_or(inferred_account_scope);
                                let scope_matches_venue =
                                    |scope: BasicAccountScope, venue: TradingVenue| match venue {
                                        TradingVenue::BinanceMargin => {
                                            if binance_is_standard {
                                                scope == BasicAccountScope::BinanceStdSpot
                                            } else {
                                                scope == BasicAccountScope::BinanceUnified
                                            }
                                        }
                                        TradingVenue::BinanceFutures => {
                                            if binance_is_standard {
                                                scope == BasicAccountScope::BinanceStdUm
                                            } else {
                                                scope == BasicAccountScope::BinanceUnified
                                            }
                                        }
                                        TradingVenue::BinanceCoinFutures => {
                                            if binance_is_standard {
                                                scope == BasicAccountScope::BinanceStdCm
                                            } else {
                                                scope == BasicAccountScope::BinanceUnifiedCm
                                            }
                                        }
                                        TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
                                            scope == BasicAccountScope::OkexUnified
                                        }
                                        TradingVenue::GateMargin | TradingVenue::GateFutures => {
                                            scope == BasicAccountScope::GateUnified
                                        }
                                        TradingVenue::BitgetMargin
                                        | TradingVenue::BitgetFutures => {
                                            scope == BasicAccountScope::BitgetUnified
                                        }
                                        TradingVenue::BitgetCoinFutures => {
                                            scope == BasicAccountScope::BitgetUnifiedCoinFutures
                                        }
                                        TradingVenue::BybitMargin | TradingVenue::BybitFutures => {
                                            scope == BasicAccountScope::BybitUnified
                                        }
                                        TradingVenue::HyperliquidMargin => matches!(
                                            scope,
                                            BasicAccountScope::HyperliquidStdSpot
                                                | BasicAccountScope::HyperliquidUnified
                                                | BasicAccountScope::HyperliquidPortfolioMargin
                                        ),
                                        TradingVenue::HyperliquidFutures => matches!(
                                            scope,
                                            BasicAccountScope::HyperliquidStdPerp
                                                | BasicAccountScope::HyperliquidUnified
                                                | BasicAccountScope::HyperliquidPortfolioMargin
                                        ),
                                        _ => false,
                                    };

                                match event_type {
                                    BasicAccountEventType::BalanceUpdate => {
                                        if let Ok(m) = BasicBalanceMsg::from_bytes(body) {
                                            let mut applied = false;
                                            if m.symbol.eq_ignore_ascii_case("USDT")
                                                || (exchange_enum == Exchange::Hyperliquid
                                                    && m.symbol.eq_ignore_ascii_case("USDC"))
                                            {
                                                if let Some(usdt) = mc.usdt_mgr(account_scope) {
                                                    usdt.borrow_mut().apply_balance(&m);
                                                    applied = true;
                                                }
                                            }
                                            if matches!(
                                                open_venue,
                                                TradingVenue::BinanceMargin
                                                    | TradingVenue::OkexMargin
                                                    | TradingVenue::GateMargin
                                                    | TradingVenue::BitgetMargin
                                                    | TradingVenue::BybitMargin
                                                    | TradingVenue::HyperliquidMargin
                                            ) && exchange_enum == open_exchange
                                                && scope_matches_venue(account_scope, open_venue)
                                            {
                                                if let Some(bal) = mc.open_balance_mgr() {
                                                    bal.borrow_mut().apply_balance(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        open_venue,
                                                        "query_balance",
                                                    );
                                                }
                                            }
                                            if matches!(
                                                hedge_venue,
                                                TradingVenue::BinanceMargin
                                                    | TradingVenue::OkexMargin
                                                    | TradingVenue::GateMargin
                                                    | TradingVenue::BitgetMargin
                                                    | TradingVenue::BybitMargin
                                                    | TradingVenue::HyperliquidMargin
                                            ) && exchange_enum == hedge_exchange
                                                && scope_matches_venue(account_scope, hedge_venue)
                                            {
                                                if let Some(bal) = mc.hedge_balance_mgr() {
                                                    bal.borrow_mut().apply_balance(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        hedge_venue,
                                                        "query_balance",
                                                    );
                                                }
                                            }
                                            if applied {
                                                MonitorChannel::mark_basic_state_dirty();
                                            }
                                        }
                                    }
                                    BasicAccountEventType::BorrowInterest => {
                                        if let Ok(m) = BasicBorrowInterestMsg::from_bytes(body) {
                                            let mut applied = false;
                                            if m.symbol.eq_ignore_ascii_case("USDT") {
                                                if let Some(usdt) = mc.usdt_mgr(account_scope) {
                                                    usdt.borrow_mut().apply_borrow_interest(&m);
                                                    applied = true;
                                                }
                                            }
                                            if matches!(
                                                open_venue,
                                                TradingVenue::BinanceMargin
                                                    | TradingVenue::OkexMargin
                                                    | TradingVenue::GateMargin
                                                    | TradingVenue::BitgetMargin
                                                    | TradingVenue::BybitMargin
                                            ) && exchange_enum == open_exchange
                                                && scope_matches_venue(account_scope, open_venue)
                                            {
                                                if let Some(bal) = mc.open_balance_mgr() {
                                                    bal.borrow_mut().apply_borrow_interest(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        open_venue,
                                                        "query_borrow_interest",
                                                    );
                                                }
                                            }
                                            if matches!(
                                                hedge_venue,
                                                TradingVenue::BinanceMargin
                                                    | TradingVenue::OkexMargin
                                                    | TradingVenue::GateMargin
                                                    | TradingVenue::BitgetMargin
                                                    | TradingVenue::BybitMargin
                                            ) && exchange_enum == hedge_exchange
                                                && scope_matches_venue(account_scope, hedge_venue)
                                            {
                                                if let Some(bal) = mc.hedge_balance_mgr() {
                                                    bal.borrow_mut().apply_borrow_interest(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        hedge_venue,
                                                        "query_borrow_interest",
                                                    );
                                                }
                                            }
                                            if applied {
                                                MonitorChannel::mark_basic_state_dirty();
                                            }
                                        }
                                    }
                                    BasicAccountEventType::PositionUpdate => {
                                        if let Ok(m) = BasicPositionMsg::from_bytes(body) {
                                            let mut applied = false;
                                            if matches!(
                                                open_venue,
                                                TradingVenue::BinanceFutures
                                                    | TradingVenue::BinanceCoinFutures
                                                    | TradingVenue::OkexFutures
                                                    | TradingVenue::GateFutures
                                                    | TradingVenue::BitgetFutures
                                                    | TradingVenue::BitgetCoinFutures
                                                    | TradingVenue::BybitFutures
                                                    | TradingVenue::HyperliquidFutures
                                            ) && exchange_enum == open_exchange
                                                && scope_matches_venue(account_scope, open_venue)
                                            {
                                                if let Some((um, _)) = mc.open_um_mgr() {
                                                    um.borrow_mut().apply_position(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        open_venue,
                                                        "query_position",
                                                    );
                                                }
                                            }
                                            if matches!(
                                                hedge_venue,
                                                TradingVenue::BinanceFutures
                                                    | TradingVenue::BinanceCoinFutures
                                                    | TradingVenue::OkexFutures
                                                    | TradingVenue::GateFutures
                                                    | TradingVenue::BitgetFutures
                                                    | TradingVenue::BitgetCoinFutures
                                                    | TradingVenue::BybitFutures
                                                    | TradingVenue::HyperliquidFutures
                                            ) && exchange_enum == hedge_exchange
                                                && scope_matches_venue(account_scope, hedge_venue)
                                            {
                                                if let Some((um, _)) = mc.hedge_um_mgr() {
                                                    um.borrow_mut().apply_position(&m);
                                                    applied = true;
                                                    mc.mark_arb_startup_net_seen_for_venue(
                                                        hedge_venue,
                                                        "query_position",
                                                    );
                                                }
                                            }
                                            if applied {
                                                MonitorChannel::mark_basic_state_dirty();
                                            }
                                        }
                                    }
                                    BasicAccountEventType::UnrealizedPnlUpdate => {
                                        if let Ok(m) = BasicUmUnrealizedMsg::from_bytes(body) {
                                            let mut applied = false;
                                            if matches!(
                                                open_venue,
                                                TradingVenue::BinanceFutures
                                                    | TradingVenue::BinanceCoinFutures
                                                    | TradingVenue::OkexFutures
                                                    | TradingVenue::GateFutures
                                                    | TradingVenue::BitgetFutures
                                                    | TradingVenue::BitgetCoinFutures
                                                    | TradingVenue::BybitFutures
                                                    | TradingVenue::HyperliquidFutures
                                            ) && exchange_enum == open_exchange
                                                && scope_matches_venue(account_scope, open_venue)
                                            {
                                                if let Some((um, _)) = mc.open_um_mgr() {
                                                    um.borrow_mut().apply_unrealized_pnl(&m);
                                                    applied = true;
                                                }
                                            }
                                            if matches!(
                                                hedge_venue,
                                                TradingVenue::BinanceFutures
                                                    | TradingVenue::BinanceCoinFutures
                                                    | TradingVenue::OkexFutures
                                                    | TradingVenue::GateFutures
                                                    | TradingVenue::BitgetFutures
                                                    | TradingVenue::BitgetCoinFutures
                                                    | TradingVenue::BybitFutures
                                                    | TradingVenue::HyperliquidFutures
                                            ) && exchange_enum == hedge_exchange
                                                && scope_matches_venue(account_scope, hedge_venue)
                                            {
                                                if let Some((um, _)) = mc.hedge_um_mgr() {
                                                    um.borrow_mut().apply_unrealized_pnl(&m);
                                                    applied = true;
                                                }
                                            }
                                            if applied {
                                                MonitorChannel::mark_basic_state_dirty();
                                            }
                                        }
                                    }
                                    BasicAccountEventType::AccountRisk => {
                                        match BasicAccountRiskMsg::from_bytes(body) {
                                            Ok(msg) => {
                                                crate::pre_trade::account_open_block::apply_bitget_unified_account_risk(&msg);
                                                crate::pre_trade::account_open_block::apply_gate_unified_account_risk(account_scope, &msg);
                                                crate::pre_trade::account_open_block::apply_bybit_unified_account_risk(&msg);
                                                crate::pre_trade::unimmr_open_lock::UnimmrOpenLock::apply_account_risk(
                                                    account_scope,
                                                    &msg,
                                                );
                                                crate::pre_trade::unimmr_force_close::UnimmrForceClose::apply_account_risk(
                                                    account_scope,
                                                    &msg,
                                                );
                                                MonitorChannel::instance()
                                                    .apply_account_risk(account_scope, msg);
                                                MonitorChannel::mark_basic_state_dirty();
                                            }
                                            Err(err) => warn!(
                                                "AccountRisk decode failed via query_eng_channel: scope={} err={err:#}",
                                                account_scope.as_str()
                                            ),
                                        }
                                    }
                                    _ => {}
                                }
                            }

                            if let Some(req_type) = req_type {
                                if matches!(
                                    req_type,
                                    QueryRequestType::BinanceMarginQuery
                                        | QueryRequestType::BinanceUMQuery
                                        | QueryRequestType::BinanceWsUMQuery
                                        | QueryRequestType::BinanceWsMarginQuery
                                        | QueryRequestType::OkexMarginQuery
                                        | QueryRequestType::OkexUMQuery
                                        | QueryRequestType::BybitMarginQuery
                                        | QueryRequestType::BybitUMQuery
                                        | QueryRequestType::BitgetMarginQuery
                                        | QueryRequestType::BitgetUMQuery
                                        | QueryRequestType::BitgetCoinFuturesQuery
                                        | QueryRequestType::GateUnifiedOrderQuery
                                        | QueryRequestType::GateFuturesOrderQuery
                                        | QueryRequestType::HyperliquidMarginQuery
                                        | QueryRequestType::HyperliquidUMQuery
                                        | QueryRequestType::CqgOrderStatus
                                ) {
                                    let client_order_id = resp.client_query_id();
                                    let strategy_id = (client_order_id >> 32) as i32;
                                    let strategy_mgr = MonitorChannel::instance().strategy_mgr();
                                    let orphan_strategy_mgr =
                                        MonitorChannel::instance().orphan_strategy_mgr();
                                    let matched = dispatch_query_response_to_strategy_manager(
                                        &strategy_mgr,
                                        strategy_id,
                                        &resp,
                                    );
                                    let matched = if matched {
                                        true
                                    } else {
                                        dispatch_query_response_to_orphan_manager(
                                            &orphan_strategy_mgr,
                                            strategy_id,
                                            &resp,
                                        )
                                    };
                                    if !matched {
                                        persist_unmatched_query_response(strategy_id, &resp);
                                    }
                                }
                            }
                            debug!(
                                "queryResponse: exchange={} type={} cli_qid={} body_len={}",
                                exchange,
                                resp.req_type(),
                                resp.client_query_id(),
                                resp.body_bytes().len()
                            );
                        }
                        Err(err) => {
                            warn!(
                                "failed to decode query response (exchange={}): {err:#}",
                                exchange
                            )
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    warn!(
                        "Query response receive error exchange={}: {err}",
                        self.exchange
                    );
                    break;
                }
            }
        }
        received
    }
}

fn persist_unmatched_query_response(strategy_id: i32, resp: &QueryEngineResponseMessage) {
    let client_order_id = resp.client_query_id();
    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return;
    };

    let Some(order) = order_mgr.borrow().get(client_order_id) else {
        debug!(
            "queryResponse unmatched and order missing in order_manager: strategy_id={} cli_qid={}",
            strategy_id, client_order_id
        );
        return;
    };

    let Some(parsed) = parse_compact_order_query_resp(resp.body_bytes()) else {
        debug!(
            "queryResponse unmatched but body not compact-order payload: strategy_id={} cli_qid={} req_type={}",
            strategy_id,
            client_order_id,
            resp.req_type()
        );
        return;
    };
    let hyperliquid_nonfactual_fill = is_hyperliquid_order_query(resp.req_type());
    let executed_qty = if hyperliquid_nonfactual_fill {
        order.cumulative_filled_quantity
    } else {
        parsed.executed_qty
    };

    let event_time_us = parsed.update_time_ms.saturating_mul(1_000);
    let order_id = if parsed.order_id > 0 {
        parsed.order_id
    } else {
        order.exchange_order_id.unwrap_or(client_order_id)
    };
    let tif = TimeInForce::from_u8(parsed.time_in_force_u8).unwrap_or(TimeInForce::GTC);

    PersistChannel::with(|ch| {
        if executed_qty > order.cumulative_filled_quantity + 1e-12 {
            let order_status = if parsed.status_u8 == OrderExecutionStatus::Filled.to_u8() {
                Some(OrderStatus::Filled)
            } else {
                Some(OrderStatus::PartiallyFilled)
            };
            let trade = OrderQueryTradeUpdate::new(
                &order,
                order_id,
                event_time_us,
                executed_qty,
                Some(parsed.response_price),
                order_status,
                tif,
            );
            ch.publish_trade_update_unmatched(&trade);
        }

        let status_u8 = parsed.status_u8;
        if status_u8 == OrderExecutionStatus::Create.to_u8() {
            let update = OrderQueryOrderUpdate::new_with_price(
                &order,
                order_id,
                event_time_us,
                OrderStatus::New,
                ExecutionType::New,
                executed_qty,
                tif,
                Some(parsed.order_price),
            );
            ch.publish_order_update_unmatched(&update);
        } else if status_u8 == OrderExecutionStatus::Cancelled.to_u8() {
            let update = OrderQueryOrderUpdate::new_with_price(
                &order,
                order_id,
                event_time_us,
                OrderStatus::Canceled,
                ExecutionType::Canceled,
                executed_qty,
                tif,
                Some(parsed.order_price),
            );
            ch.publish_order_update_unmatched(&update);
        } else if status_u8 == OrderExecutionStatus::Filled.to_u8() && !hyperliquid_nonfactual_fill
        {
            let update = OrderQueryOrderUpdate::new_with_price(
                &order,
                order_id,
                event_time_us,
                OrderStatus::Filled,
                ExecutionType::Trade,
                executed_qty,
                tif,
                Some(parsed.order_price),
            );
            ch.publish_order_update_unmatched(&update);
        } else if status_u8 == OrderExecutionStatus::Rejected.to_u8() {
            let update = OrderQueryOrderUpdate::new_with_price(
                &order,
                order_id,
                event_time_us,
                OrderStatus::Expired,
                ExecutionType::Rejected,
                executed_qty,
                tif,
                Some(parsed.order_price),
            );
            ch.publish_order_update_unmatched(&update);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{
        dispatch_query_response_to_orphan_manager, dispatch_query_response_to_strategy_manager,
        is_hyperliquid_account_state_snapshot, snapshot_initializes_exec_venue,
        unwrap_hyperliquid_query_response, HyperliquidSnapshotReadiness,
    };
    use crate::strategy::{OrphanStrategyManager, Strategy, StrategyManager};
    use bytes::Bytes;
    use mkt_parsers::msg::basic_account_msg::BasicAccountScope;
    use order_common::{OrderUpdate, TradeUpdate};
    use order_common::{QueryEngineResponse, QueryEngineResponseMessage};
    use signal_common::trade_signal::TradeSignal;
    use std::any::Any;
    use std::cell::RefCell;
    use std::rc::Rc;
    use trade_engine::query_request::{HyperliquidQueryParams, QueryRequestType};

    #[test]
    fn zero_recipients_fail_for_fair_cross_queries() {
        for exchange in ["binance", "bitget", "gate"] {
            assert!(super::check_query_delivery(exchange, 0).is_err());
            assert!(super::check_query_delivery(exchange, 1).is_ok());
        }
        assert!(super::check_query_delivery("bybit", 0).is_ok());
    }

    #[test]
    fn hyperliquid_query_responses_require_the_current_account_identity() {
        let expected = [4; 32];
        let body = Bytes::from_static(b"SNAPSHOT_BEGIN");
        let wrapped = HyperliquidQueryParams::create(expected, body.clone()).to_bytes();
        let response = QueryEngineResponseMessage::new(
            QueryRequestType::HyperliquidSpotStateSnapshot as u32,
            77,
            wrapped,
        );
        let response = unwrap_hyperliquid_query_response(response, expected).unwrap();
        assert_eq!(
            response.req_type(),
            QueryRequestType::HyperliquidSpotStateSnapshot as u32
        );
        assert_eq!(response.client_query_id(), 77);
        assert_eq!(response.body_bytes(), &body);

        let wrong = QueryEngineResponseMessage::new(
            QueryRequestType::HyperliquidSpotStateSnapshot as u32,
            78,
            HyperliquidQueryParams::create([5; 32], Bytes::new()).to_bytes(),
        );
        assert!(unwrap_hyperliquid_query_response(wrong, expected).is_err());
        let unbound = QueryEngineResponseMessage::new(
            QueryRequestType::HyperliquidSpotStateSnapshot as u32,
            79,
            Bytes::from_static(b"old response"),
        );
        assert!(unwrap_hyperliquid_query_response(unbound, expected).is_err());
    }

    #[test]
    fn hyperliquid_private_stream_owns_account_state_snapshots() {
        assert!(is_hyperliquid_account_state_snapshot(Some(
            QueryRequestType::HyperliquidSpotStateSnapshot
        )));
        assert!(is_hyperliquid_account_state_snapshot(Some(
            QueryRequestType::HyperliquidClearinghouseSnapshot
        )));
        assert!(!is_hyperliquid_account_state_snapshot(Some(
            QueryRequestType::HyperliquidUserAbstraction
        )));
        assert!(!is_hyperliquid_account_state_snapshot(Some(
            QueryRequestType::HyperliquidUMQuery
        )));
    }

    #[test]
    fn exec_position_snapshot_mapping_matches_venue_and_account_mode() {
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinancePmBalanceSnapshot,
            order_common::TradingVenue::BinanceMargin,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinanceSpotAccountSnapshotStd,
            order_common::TradingVenue::BinanceMargin,
            true,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinanceUmAccountSnapshot,
            order_common::TradingVenue::BinanceFutures,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinanceUmAccountSnapshotStd,
            order_common::TradingVenue::BinanceFutures,
            true,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinancePmCmAccountSnapshot,
            order_common::TradingVenue::BinanceCoinFutures,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::BinanceCmAccountSnapshotStd,
            order_common::TradingVenue::BinanceCoinFutures,
            true,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::OkexPositionsSnapshot,
            order_common::TradingVenue::OkexFutures,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::OkexAccountBalanceSnapshot,
            order_common::TradingVenue::OkexMargin,
            false,
        ));
        assert!(!snapshot_initializes_exec_venue(
            QueryRequestType::OkexPositionsSnapshot,
            order_common::TradingVenue::OkexMargin,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::GateUnifiedPositionsSnapshot,
            order_common::TradingVenue::GateFutures,
            false,
        ));
        assert!(!snapshot_initializes_exec_venue(
            QueryRequestType::OkexAccountBalanceSnapshot,
            order_common::TradingVenue::OkexFutures,
            false,
        ));
        assert!(snapshot_initializes_exec_venue(
            QueryRequestType::HyperliquidSpotStateSnapshot,
            order_common::TradingVenue::HyperliquidMargin,
            false,
        ));
        assert!(!snapshot_initializes_exec_venue(
            QueryRequestType::HyperliquidClearinghouseSnapshot,
            order_common::TradingVenue::HyperliquidFutures,
            false,
        ));
    }

    #[test]
    fn hyperliquid_query_readiness_never_initializes_shared_or_perpetual_state() {
        let mut readiness = HyperliquidSnapshotReadiness::default();
        readiness.record_complete(QueryRequestType::HyperliquidSpotStateSnapshot);
        assert!(readiness.initializes_venue(
            BasicAccountScope::HyperliquidStdSpot,
            order_common::TradingVenue::HyperliquidMargin,
        ));
        assert!(!readiness.initializes_venue(
            BasicAccountScope::HyperliquidUnified,
            order_common::TradingVenue::HyperliquidFutures,
        ));

        readiness.record_complete(QueryRequestType::HyperliquidClearinghouseSnapshot);
        for scope in [
            BasicAccountScope::HyperliquidUnified,
            BasicAccountScope::HyperliquidPortfolioMargin,
        ] {
            assert!(
                !readiness.initializes_venue(scope, order_common::TradingVenue::HyperliquidMargin,)
            );
            assert!(!readiness
                .initializes_venue(scope, order_common::TradingVenue::HyperliquidFutures,));
        }

        let mut standard_perp = HyperliquidSnapshotReadiness::default();
        standard_perp.record_complete(QueryRequestType::HyperliquidClearinghouseSnapshot);
        assert!(!standard_perp.initializes_venue(
            BasicAccountScope::HyperliquidStdPerp,
            order_common::TradingVenue::HyperliquidFutures,
        ));
    }

    struct ReentrantQueryStrategy {
        id: i32,
        active: bool,
        order_id: i64,
    }

    impl Strategy for ReentrantQueryStrategy {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn get_id(&self) -> i32 {
            self.id
        }

        fn is_strategy_order(&self, order_id: i64) -> bool {
            order_id == self.order_id
        }

        fn handle_signal(&mut self, _signal: &TradeSignal) {}

        fn apply_order_update(&mut self, _update: &dyn OrderUpdate) {}

        fn apply_trade_update(&mut self, _trade: &dyn TradeUpdate) {}

        fn handle_period_clock(&mut self, _current_tp: i64) {}

        fn is_active(&self) -> bool {
            self.active
        }

        fn symbol(&self) -> Option<&str> {
            Some("BTCUSDT")
        }
    }

    struct ReentrantOrphanQueryStrategy {
        id: i32,
        active: bool,
        order_id: i64,
    }

    impl Strategy for ReentrantOrphanQueryStrategy {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn get_id(&self) -> i32 {
            self.id
        }

        fn is_strategy_order(&self, order_id: i64) -> bool {
            order_id == self.order_id
        }

        fn handle_signal(&mut self, _signal: &TradeSignal) {}

        fn apply_order_update(&mut self, _update: &dyn OrderUpdate) {}

        fn apply_trade_update(&mut self, _trade: &dyn TradeUpdate) {}

        fn handle_period_clock(&mut self, _current_tp: i64) {}

        fn is_active(&self) -> bool {
            self.active
        }

        fn symbol(&self) -> Option<&str> {
            Some("BTCUSDT")
        }
    }

    #[test]
    fn query_dispatch_releases_strategy_manager_borrow_before_callback() {
        let manager = Rc::new(RefCell::new(StrategyManager::new()));
        manager
            .borrow_mut()
            .insert(Box::new(ReentrantQueryStrategy {
                id: 301,
                active: true,
                order_id: 301_i64 << 32,
            }));
        let response = QueryEngineResponseMessage::new(0, 301_i64 << 32, Bytes::new());

        let matched = dispatch_query_response_to_strategy_manager(&manager, 301, &response);

        assert!(matched);
        assert!(manager.borrow().contains(301));
    }

    #[test]
    fn query_dispatch_releases_orphan_manager_borrow_before_callback() {
        let manager = Rc::new(RefCell::new(OrphanStrategyManager::new()));
        manager
            .borrow_mut()
            .insert(Box::new(ReentrantOrphanQueryStrategy {
                id: 302,
                active: true,
                order_id: 302_i64 << 32,
            }));
        let response = QueryEngineResponseMessage::new(0, 302_i64 << 32, Bytes::new());

        let matched = dispatch_query_response_to_orphan_manager(&manager, 302, &response);

        assert!(matched);
        assert!(manager.borrow().contains(302));
    }

    #[test]
    fn query_dispatch_does_not_steal_unowned_order_from_orphan_manager() {
        let source_manager = Rc::new(RefCell::new(StrategyManager::new()));
        source_manager
            .borrow_mut()
            .insert(Box::new(ReentrantQueryStrategy {
                id: 301,
                active: true,
                order_id: (301_i64 << 32) | 1,
            }));

        let orphan_manager = Rc::new(RefCell::new(OrphanStrategyManager::new()));
        orphan_manager
            .borrow_mut()
            .insert(Box::new(ReentrantOrphanQueryStrategy {
                id: 401,
                active: true,
                order_id: (301_i64 << 32) | 2,
            }));

        let response = QueryEngineResponseMessage::new(0, (301_i64 << 32) | 2, Bytes::new());

        let matched_source =
            dispatch_query_response_to_strategy_manager(&source_manager, 301, &response);
        let matched_orphan =
            dispatch_query_response_to_orphan_manager(&orphan_manager, 301, &response);

        assert!(!matched_source);
        assert!(matched_orphan);
        assert!(source_manager.borrow().contains(301));
        assert!(orphan_manager.borrow().contains(401));
    }
}
