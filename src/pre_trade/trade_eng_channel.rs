use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use log::{debug, info, warn};
use std::cell::{OnceCell, RefCell};
use std::rc::Rc;

use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::order_manager::OrderType;
use crate::pre_trade::rebalance_usdt::RebalanceUsdtService;
use crate::pre_trade::response_reconcile::apply_trade_response_as_update;
use crate::pre_trade::runtime_flags::fast_poll_hot_path_mode;
use crate::pre_trade::signal_latency::record_signal_submit_latency;
use crate::pre_trade::PersistChannel;
use crate::strategy::StrategyManager;
use order_common::TradeRequestType;
use order_common::{
    hyperliquid_time_in_force, ExecutionType, OrderStatus, TimeInForce, TradingVenue,
};
use order_common::{OrderQueryOrderUpdate, OrderQueryTradeUpdate, OrderSubmitSignalMeta};
use order_common::{
    TradeEngineResponse, TradeEngineResponseMessage, TradeRequestKind,
    HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_END, HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_OFFSET,
};
use rolling_common::arb_open_latency::record_arb_open_latency;
use runtime_common::ipc_service_name::build_service_name;
use runtime_common::time_util::get_timestamp_us;
use signal_common::trade_signal::SignalType;
use symbol_utils::Exchange;
use trade_engine::internal_terminate::{InternalOpenTerminateMsg, ORDER_TERMINATE_PAYLOAD_LEN};
use trade_engine::trade_request::{
    PreparedTradeRequest, TradeRequestIpcPayload, TRADE_REQ_PAYLOAD,
};

thread_local! {
    static TRADE_ENG_HUB: OnceCell<TradeEngHub> = const { OnceCell::new() };
}

const TRADE_RESP_PAYLOAD: usize = 64;
const TRADE_RESP_HEADER_LEN: usize = 22;
const TRADE_RESP_TAIL_LEN: usize = 33;
const TRADE_ENG_SUBSCRIBER_MAX_BUFFER_SIZE: usize = 256;
const TRADE_REQ_PUBLISH_SLOW_WARN_US: i64 = 50_000;
const OPEN_ORDER_SLOW_TRACE_US: i64 = 100;

fn hyperliquid_trade_response_matches_account(
    payload: &[u8],
    expected_account_hash: &[u8; 32],
) -> bool {
    let exchange_matches = payload
        .get(12..16)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map(u32::from_le_bytes)
        == Some(Exchange::Hyperliquid as u32);
    exchange_matches
        && payload
            .get(
                HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_OFFSET
                    ..HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_END,
            )
            .is_some_and(|actual| actual == expected_account_hash)
}

fn trade_request_create_time_us(bytes: &Bytes) -> Option<i64> {
    if bytes.len() < 16 {
        return None;
    }
    Some(i64::from_le_bytes(bytes[8..16].try_into().ok()?))
}

fn trade_request_type(bytes: &Bytes) -> Option<TradeRequestType> {
    if bytes.len() < 4 {
        return None;
    }
    let req_type = u32::from_le_bytes(bytes[0..4].try_into().ok()?);
    TradeRequestType::try_from(req_type).ok()
}

fn read_internal_open_terminate_enabled() -> bool {
    let fast_poll = fast_poll_hot_path_mode();
    info!(
        "TradeEngHub internal open terminate configured fast_poll={} enabled={}",
        fast_poll, fast_poll
    );
    fast_poll
}

fn log_open_order_slow_trace(
    client_order_id: i64,
    exchange: &str,
    bytes_len: usize,
    meta: &OrderSubmitSignalMeta,
    signal_type: SignalType,
    order_manager: Option<&RefCell<order_common::OrderManager>>,
    publish_start_us: i64,
    publish_done_us: i64,
    result_status: &str,
) {
    if meta.signal_t <= 0 {
        return;
    }
    if !matches!(signal_type, SignalType::ArbOpen) {
        return;
    }
    let signal_to_submit_us = publish_start_us.saturating_sub(meta.signal_t);
    if signal_to_submit_us < OPEN_ORDER_SLOW_TRACE_US {
        return;
    }
    let Some(order_manager) = order_manager else {
        return;
    };
    let Some(order) = order_manager.borrow().get(client_order_id) else {
        return;
    };
    let signal_to_recv_us =
        (meta.pre_trade_recv_t > 0).then(|| meta.pre_trade_recv_t.saturating_sub(meta.signal_t));
    let recv_to_handle_us = (meta.pre_trade_recv_t > 0 && meta.pre_trade_handle_t > 0).then(|| {
        meta.pre_trade_handle_t
            .saturating_sub(meta.pre_trade_recv_t)
    });
    let handle_to_publish_start_us = (meta.pre_trade_handle_t > 0)
        .then(|| publish_start_us.saturating_sub(meta.pre_trade_handle_t));
    let mkt_to_signal_us = (meta.mkt_t > 0).then(|| meta.signal_t.saturating_sub(meta.mkt_t));
    let mkt_to_submit_us = (meta.mkt_t > 0).then(|| publish_start_us.saturating_sub(meta.mkt_t));
    info!(
        "OpenOrderSlowTrace: signal_type={} client_order_id={} exchange={} venue={:?} symbol={} side={} order_type={:?} bytes_len={} threshold_us={} signal_ts={} pre_trade_recv_us={} pre_trade_handle_us={} publish_start_us={} publish_done_us={} signal_to_submit_us={} signal_to_recv_us={:?} recv_to_handle_us={:?} handle_to_publish_start_us={:?} publish_start_to_done_us={} mkt_ts={} mkt_to_signal_us={:?} mkt_to_submit_us={:?} result={}",
        signal_type.as_str(),
        client_order_id,
        exchange,
        order.venue,
        order.symbol,
        order.side.as_str(),
        order.order_type,
        bytes_len,
        OPEN_ORDER_SLOW_TRACE_US,
        meta.signal_t,
        meta.pre_trade_recv_t,
        meta.pre_trade_handle_t,
        publish_start_us,
        publish_done_us,
        signal_to_submit_us,
        signal_to_recv_us,
        recv_to_handle_us,
        handle_to_publish_start_us,
        publish_done_us.saturating_sub(publish_start_us),
        meta.mkt_t,
        mkt_to_signal_us,
        mkt_to_submit_us,
        result_status
    );
}

/// TradeEngHub 负责与多个 trade engine 进程进行双向通信
///
/// * 采用线程本地单例，通过 [`TradeEngHub::with`] 访问
/// * 每个交易所对应独立的 `TradeEngChannel`（Iceoryx publisher + subscriber）
/// * 启动时显式注册交易所；发送路径只做固定槽位路由
pub struct TradeEngHub {
    channels: RefCell<TradeEngChannels>,
    response_scratch: RefCell<Vec<TradeEngineResponseMessage>>,
    internal_open_terminate_enabled: bool,
}

impl TradeEngHub {
    /// 在当前线程获取 TradeEngHub 单例，并执行闭包
    pub fn with<F, R>(f: F) -> R
    where
        F: FnOnce(&TradeEngHub) -> R,
    {
        TRADE_ENG_HUB.with(|cell| {
            let hub = cell.get_or_init(|| {
                info!("Initializing TradeEngHub singleton with default exchange (binance)");
                let internal_open_terminate_enabled = read_internal_open_terminate_enabled();
                let hub = TradeEngHub::new(internal_open_terminate_enabled);
                hub.ensure_exchange("binance")
                    .expect("Failed to initialize default TradeEngHub");
                hub
            });
            f(hub)
        })
    }

    /// 显式初始化 TradeEngHub（优先在程序启动阶段调用）。响应由 PreTrade reactor drain。
    pub fn initialize<S>(exchanges: S) -> Result<()>
    where
        S: IntoIterator,
        S::Item: AsRef<str>,
    {
        TRADE_ENG_HUB.with(|cell| {
            if cell.get().is_some() {
                return Err(anyhow!("TradeEngHub already initialized"));
            }
            let internal_open_terminate_enabled = read_internal_open_terminate_enabled();
            let hub = TradeEngHub::new(internal_open_terminate_enabled);
            for exchange in exchanges {
                hub.ensure_exchange(exchange.as_ref())?;
            }
            cell.set(hub)
                .map_err(|_| anyhow!("Failed to set TradeEngHub (race condition)"))
        })
    }

    /// 确保指定交易所已注册（可重复调用）
    pub fn ensure_registered(exchange: &str) -> Result<()> {
        Self::with(|hub| hub.ensure_exchange(exchange))
    }

    /// 发布订单请求到指定交易所
    pub fn publish_order_request(exchange: &str, bytes: &Bytes) -> Result<()> {
        Self::with(|hub| hub.publish_to_exchange(exchange, bytes))
    }

    pub fn publish_prepared_order_request(
        exchange: &str,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        Self::with(|hub| hub.publish_prepared_to_exchange(exchange, request))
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
        let mut responses = {
            let mut scratch = self.response_scratch.borrow_mut();
            std::mem::take(&mut *scratch)
        };
        responses.clear();
        {
            let mut channels = self.channels.borrow_mut();
            channels.drain_trade_responses_into_limit(&mut responses, max_responses);
        }
        let any = !responses.is_empty();
        for response in responses.iter() {
            dispatch_trade_engine_response(response);
        }
        responses.clear();
        *self.response_scratch.borrow_mut() = responses;
        any
    }

    /// 发布订单请求并同步刷新该订单的最近一次发送时间戳（submit_t）。
    ///
    /// 调用方在 strategy 层有 `client_order_id` 时统一走该 helper：先把 OrderManager
    /// 中对应订单的 `submit_t` 覆写为当前本地时间（µs），随后通过 iceoryx 发布请求。
    pub fn publish_order_request_for(
        client_order_id: i64,
        exchange: &str,
        bytes: &Bytes,
    ) -> Result<()> {
        if exchange.trim() == "cqg" {
            let request =
                PreparedTradeRequest::from_bytes(bytes).context("invalid CQG trade request")?;
            return Self::publish_prepared_order_request_for_inner(
                client_order_id,
                TradeEngExchangeSlot::Cqg,
                &request,
            );
        }
        let publish_start_us = get_timestamp_us();
        let create_time_us = trade_request_create_time_us(bytes);
        let req_type = trade_request_type(bytes);
        let mut submit_meta = None;
        let mut submit_signal_type = None;
        let order_manager = MonitorChannel::try_order_manager();
        if let Some(om) = order_manager.as_ref() {
            // egress 单点：刷新 submit_t 的同时取出 signal 元数据，测度 signal→submit 延迟。
            let signal_meta = om.borrow_mut().set_submit_time_and_signal_meta(
                client_order_id,
                publish_start_us,
                req_type
                    .map(TradeRequestType::is_new_order)
                    .unwrap_or(false),
            );
            if let Some(meta) = signal_meta {
                if meta.signal_t > 0 {
                    submit_signal_type = SignalType::from_u32(meta.signal_kind as u32);
                    if let Some(signal_type) = submit_signal_type {
                        record_signal_submit_latency(
                            signal_type.as_str(),
                            publish_start_us,
                            meta.signal_t,
                        );
                    }
                    if submit_signal_type == Some(SignalType::ArbOpen) {
                        record_arb_open_latency(
                            "pt_publish_start_minus_generation",
                            publish_start_us.saturating_sub(meta.signal_t),
                        );
                    }
                }
                submit_meta = Some(meta);
            }
        }
        let result = Self::publish_order_request(exchange, bytes);
        let publish_done_us = get_timestamp_us();
        let publish_cost_us = publish_done_us.saturating_sub(publish_start_us);
        let result_status = if result.is_ok() { "ok" } else { "err" };
        if let Some(meta) = submit_meta.as_ref() {
            if let Some(signal_type) = submit_signal_type {
                log_open_order_slow_trace(
                    client_order_id,
                    exchange,
                    bytes.len(),
                    meta,
                    signal_type,
                    order_manager.as_deref(),
                    publish_start_us,
                    publish_done_us,
                    result_status,
                );
            }
        }
        let build_to_publish_done_us = create_time_us
            .filter(|create_time_us| *create_time_us > 0)
            .map(|create_time_us| publish_done_us.saturating_sub(create_time_us));
        let build_to_publish_slow = build_to_publish_done_us
            .map(|latency_us| latency_us >= TRADE_REQ_PUBLISH_SLOW_WARN_US)
            .unwrap_or(false);
        if publish_cost_us >= TRADE_REQ_PUBLISH_SLOW_WARN_US || build_to_publish_slow {
            warn!(
                "TradeReqLatency: publish_slow client_order_id={} exchange={} bytes_len={} create_time_us={:?} publish_start_us={} publish_done_us={} publish_cost_us={} build_to_publish_done_us={:?} result={}",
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

    pub fn publish_prepared_order_request_for(
        client_order_id: i64,
        exchange: &str,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        Self::publish_prepared_order_request_for_inner(
            client_order_id,
            TradeEngExchangeSlot::parse(exchange)?,
            request,
        )
    }

    pub fn publish_prepared_order_request_for_venue(
        client_order_id: i64,
        venue: TradingVenue,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        Self::publish_prepared_order_request_for_inner(
            client_order_id,
            TradeEngExchangeSlot::from_venue(venue)?,
            request,
        )
    }

    fn publish_prepared_order_request_for_inner(
        client_order_id: i64,
        slot: TradeEngExchangeSlot,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        let publish_start_us = get_timestamp_us();
        let create_time_us = Some(request.create_time());
        let req_type = Some(request.req_type());
        let exchange = slot.as_str();
        if matches!(slot, TradeEngExchangeSlot::Cqg) {
            anyhow::ensure!(
                client_order_id == request.client_order_id(),
                "CQG request client ID mismatch"
            );
        }
        let mut submit_meta = None;
        let mut submit_signal_type = None;
        let order_manager = MonitorChannel::try_order_manager();
        if let Some(om) = order_manager.as_ref() {
            let signal_meta = om.borrow_mut().set_submit_time_and_signal_meta(
                client_order_id,
                publish_start_us,
                req_type
                    .map(TradeRequestType::is_new_order)
                    .unwrap_or(false),
            );
            if let Some(meta) = signal_meta {
                if meta.signal_t > 0 {
                    submit_signal_type = SignalType::from_u32(meta.signal_kind as u32);
                    if let Some(signal_type) = submit_signal_type {
                        record_signal_submit_latency(
                            signal_type.as_str(),
                            publish_start_us,
                            meta.signal_t,
                        );
                    }
                    if submit_signal_type == Some(SignalType::ArbOpen) {
                        record_arb_open_latency(
                            "pt_publish_start_minus_generation",
                            publish_start_us.saturating_sub(meta.signal_t),
                        );
                    }
                }
                submit_meta = Some(meta);
            }
        }
        let result = Self::with(|hub| hub.publish_prepared_to_slot(slot, request));
        let publish_done_us = get_timestamp_us();
        let publish_cost_us = publish_done_us.saturating_sub(publish_start_us);
        let result_status = if result.is_ok() { "ok" } else { "err" };
        if let Some(meta) = submit_meta.as_ref() {
            if let Some(signal_type) = submit_signal_type {
                log_open_order_slow_trace(
                    client_order_id,
                    exchange,
                    request.encoded_len(),
                    meta,
                    signal_type,
                    order_manager.as_deref(),
                    publish_start_us,
                    publish_done_us,
                    result_status,
                );
            }
        }
        let build_to_publish_done_us = create_time_us
            .filter(|create_time_us| *create_time_us > 0)
            .map(|create_time_us| publish_done_us.saturating_sub(create_time_us));
        let build_to_publish_slow = build_to_publish_done_us
            .map(|latency_us| latency_us >= TRADE_REQ_PUBLISH_SLOW_WARN_US)
            .unwrap_or(false);
        if publish_cost_us >= TRADE_REQ_PUBLISH_SLOW_WARN_US || build_to_publish_slow {
            warn!(
                "TradeReqLatency: publish_slow client_order_id={} exchange={} bytes_len={} create_time_us={:?} publish_start_us={} publish_done_us={} publish_cost_us={} build_to_publish_done_us={:?} result={}",
                client_order_id,
                exchange,
                request.encoded_len(),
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

    pub fn publish_internal_open_terminate_for(
        client_order_id: i64,
        exchange: &str,
        trigger_ts: i64,
    ) -> Result<bool> {
        Self::with(|hub| {
            if !hub.internal_open_terminate_enabled {
                return Ok(false);
            }
            hub.publish_internal_open_terminate_to_exchange(client_order_id, exchange, trigger_ts)?;
            Ok(true)
        })
    }

    fn new(internal_open_terminate_enabled: bool) -> Self {
        Self {
            channels: RefCell::new(TradeEngChannels::new()),
            response_scratch: RefCell::new(Vec::with_capacity(
                TRADE_ENG_SUBSCRIBER_MAX_BUFFER_SIZE,
            )),
            internal_open_terminate_enabled,
        }
    }

    fn publish_to_exchange(&self, exchange: &str, bytes: &Bytes) -> Result<()> {
        let slot = TradeEngExchangeSlot::parse(exchange)?;
        let channels = self.channels.borrow();
        let Some(channel) = channels.get(slot) else {
            return Err(anyhow!(
                "TradeEngHub: exchange '{}' not registered",
                slot.as_str()
            ));
        };
        channel.publish_order_request(bytes)
    }

    fn publish_prepared_to_exchange(
        &self,
        exchange: &str,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        let slot = TradeEngExchangeSlot::parse(exchange)?;
        self.publish_prepared_to_slot(slot, request)
    }

    fn publish_prepared_to_slot(
        &self,
        slot: TradeEngExchangeSlot,
        request: &PreparedTradeRequest,
    ) -> Result<()> {
        let channels = self.channels.borrow();
        let Some(channel) = channels.get(slot) else {
            return Err(anyhow!(
                "TradeEngHub: exchange '{}' not registered",
                slot.as_str()
            ));
        };
        channel.publish_prepared_order_request(request)
    }

    fn publish_internal_open_terminate_to_exchange(
        &self,
        client_order_id: i64,
        exchange: &str,
        trigger_ts: i64,
    ) -> Result<()> {
        let slot = TradeEngExchangeSlot::parse(exchange)?;
        let channels = self.channels.borrow();
        let Some(channel) = channels.get(slot) else {
            return Err(anyhow!(
                "TradeEngHub: exchange '{}' not registered",
                slot.as_str()
            ));
        };
        channel.publish_internal_open_terminate(client_order_id, trigger_ts)
    }

    fn ensure_exchange(&self, exchange: &str) -> Result<()> {
        let slot = TradeEngExchangeSlot::parse(exchange)?;
        if self.channels.borrow().get(slot).is_some() {
            return Ok(());
        }

        let key = slot.as_str();
        info!(
            "TradeEngHub: registering trade engine channel for exchange '{}'",
            key
        );
        let channel = TradeEngChannel::new(key, self.internal_open_terminate_enabled)?;
        self.channels.borrow_mut().set(slot, channel);
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum TradeEngExchangeSlot {
    Binance,
    Okex,
    Bybit,
    Bitget,
    Gate,
    Hyperliquid,
    Aster,
    Cqg,
}

impl TradeEngExchangeSlot {
    fn from_venue(venue: TradingVenue) -> Result<Self> {
        Ok(match venue {
            TradingVenue::BinanceMargin
            | TradingVenue::BinanceFutures
            | TradingVenue::BinanceCoinFutures => Self::Binance,
            TradingVenue::OkexMargin | TradingVenue::OkexFutures => Self::Okex,
            TradingVenue::BybitMargin | TradingVenue::BybitFutures => Self::Bybit,
            TradingVenue::BitgetMargin
            | TradingVenue::BitgetFutures
            | TradingVenue::BitgetCoinFutures => Self::Bitget,
            TradingVenue::GateMargin | TradingVenue::GateFutures => Self::Gate,
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => Self::Hyperliquid,
            TradingVenue::AsterMargin | TradingVenue::AsterFutures => Self::Aster,
            TradingVenue::CmeFutures
            | TradingVenue::CbotFutures
            | TradingVenue::NymexFutures
            | TradingVenue::ComexFutures => Self::Cqg,
            order_common::domestic_venues!() => {
                unreachable!("domestic futures orders go through the native Exec, not trade_engine")
            }
        })
    }

    fn parse(exchange: &str) -> Result<Self> {
        match exchange.trim() {
            "binance" => Ok(Self::Binance),
            "okex" => Ok(Self::Okex),
            "bybit" => Ok(Self::Bybit),
            "bitget" => Ok(Self::Bitget),
            "gate" => Ok(Self::Gate),
            "hyperliquid" => Ok(Self::Hyperliquid),
            "aster" => Ok(Self::Aster),
            "cqg" => Ok(Self::Cqg),
            other => Err(anyhow!("TradeEngHub: unsupported exchange '{}'", other)),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Okex => "okex",
            Self::Bybit => "bybit",
            Self::Bitget => "bitget",
            Self::Gate => "gate",
            Self::Hyperliquid => "hyperliquid",
            Self::Aster => "aster",
            Self::Cqg => "cqg",
        }
    }
}

struct TradeEngChannels {
    binance: Option<TradeEngChannel>,
    okex: Option<TradeEngChannel>,
    bybit: Option<TradeEngChannel>,
    bitget: Option<TradeEngChannel>,
    gate: Option<TradeEngChannel>,
    hyperliquid: Option<TradeEngChannel>,
    aster: Option<TradeEngChannel>,
    cqg: Option<TradeEngChannel>,
}

impl TradeEngChannels {
    fn new() -> Self {
        Self {
            binance: None,
            okex: None,
            bybit: None,
            bitget: None,
            gate: None,
            hyperliquid: None,
            aster: None,
            cqg: None,
        }
    }

    fn get(&self, slot: TradeEngExchangeSlot) -> Option<&TradeEngChannel> {
        match slot {
            TradeEngExchangeSlot::Binance => self.binance.as_ref(),
            TradeEngExchangeSlot::Okex => self.okex.as_ref(),
            TradeEngExchangeSlot::Bybit => self.bybit.as_ref(),
            TradeEngExchangeSlot::Bitget => self.bitget.as_ref(),
            TradeEngExchangeSlot::Gate => self.gate.as_ref(),
            TradeEngExchangeSlot::Hyperliquid => self.hyperliquid.as_ref(),
            TradeEngExchangeSlot::Aster => self.aster.as_ref(),
            TradeEngExchangeSlot::Cqg => self.cqg.as_ref(),
        }
    }

    fn set(&mut self, slot: TradeEngExchangeSlot, channel: TradeEngChannel) {
        match slot {
            TradeEngExchangeSlot::Binance => self.binance = Some(channel),
            TradeEngExchangeSlot::Okex => self.okex = Some(channel),
            TradeEngExchangeSlot::Bybit => self.bybit = Some(channel),
            TradeEngExchangeSlot::Bitget => self.bitget = Some(channel),
            TradeEngExchangeSlot::Gate => self.gate = Some(channel),
            TradeEngExchangeSlot::Hyperliquid => self.hyperliquid = Some(channel),
            TradeEngExchangeSlot::Aster => self.aster = Some(channel),
            TradeEngExchangeSlot::Cqg => self.cqg = Some(channel),
        }
    }

    fn drain_trade_responses_into_limit(
        &mut self,
        responses: &mut Vec<TradeEngineResponseMessage>,
        max_responses: usize,
    ) {
        Self::drain_one(&mut self.binance, responses, max_responses);
        Self::drain_one(&mut self.okex, responses, max_responses);
        Self::drain_one(&mut self.bybit, responses, max_responses);
        Self::drain_one(&mut self.bitget, responses, max_responses);
        Self::drain_one(&mut self.gate, responses, max_responses);
        Self::drain_one(&mut self.hyperliquid, responses, max_responses);
        Self::drain_one(&mut self.aster, responses, max_responses);
        Self::drain_one(&mut self.cqg, responses, max_responses);
    }

    fn drain_one(
        channel: &mut Option<TradeEngChannel>,
        responses: &mut Vec<TradeEngineResponseMessage>,
        max_responses: usize,
    ) {
        if responses.len() >= max_responses {
            return;
        }
        let Some(channel) = channel.as_mut() else {
            return;
        };
        channel.drain_trade_responses_into_limit(
            responses,
            max_responses.saturating_sub(responses.len()),
        );
    }
}

struct TradeEngChannel {
    exchange: String,
    hyperliquid_account_hash: Option<[u8; 32]>,
    order_req_publisher: Publisher<ipc::Service, TradeRequestIpcPayload, ()>,
    order_control_publisher: Option<Publisher<ipc::Service, [u8; ORDER_TERMINATE_PAYLOAD_LEN], ()>>,
    _resp_node: Node<ipc::Service>,
    resp_subscriber: Subscriber<ipc::Service, [u8; TRADE_RESP_PAYLOAD], ()>,
}

#[derive(Debug)]
pub(crate) struct CqgDispatchUncertain(iceoryx2::port::SendError);

impl std::fmt::Display for CqgDispatchUncertain {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "CQG IPC delivery is unconfirmed: {}", self.0)
    }
}

impl std::error::Error for CqgDispatchUncertain {}

// Ok(0) means that no subscriber accepted the sample. This is proof
// of non-delivery only for a channel with replay disabled. A send error
// can occur after delivery and must retain its concrete type.
fn check_order_delivery(exchange: &str, delivered: usize) -> Result<()> {
    if matches!(exchange, "binance" | "okex") {
        anyhow::ensure!(
            delivered > 0,
            "{exchange} trade engine did not receive order request"
        );
    }
    Ok(())
}

impl TradeEngChannel {
    fn new(exchange: &str, internal_open_terminate_enabled: bool) -> Result<Self> {
        let order_req_service = build_service_name(&format!("order_reqs/{}", exchange));
        let order_control_service = build_service_name(&format!("order_controls/{}", exchange));
        let order_resp_service = build_service_name(&format!("order_resps/{}", exchange));

        let req_node = NodeBuilder::new()
            .name(&NodeName::new(&format!(
                "pre_trade_order_req_{}",
                sanitize_node_suffix(exchange)
            ))?)
            .create::<ipc::Service>()?;

        let req_service = req_node
            .service_builder(&ServiceName::new(&order_req_service)?)
            .publish_subscribe::<TradeRequestIpcPayload>()
            .subscriber_max_buffer_size(TRADE_ENG_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?;
        if matches!(exchange, "cqg" | "binance" | "okex") {
            anyhow::ensure!(
                req_service.static_config().history_size() == 0,
                "{exchange} order requests must not be replayed to new subscribers"
            );
        }

        let order_req_publisher = req_service.publisher_builder().create()?;
        info!(
            "TradeEngHub: order request publisher created on '{}' (exchange={})",
            order_req_service, exchange
        );

        let order_control_publisher = if internal_open_terminate_enabled && exchange != "cqg" {
            let control_service = req_node
                .service_builder(&ServiceName::new(&order_control_service)?)
                .publish_subscribe::<[u8; ORDER_TERMINATE_PAYLOAD_LEN]>()
                .subscriber_max_buffer_size(TRADE_ENG_SUBSCRIBER_MAX_BUFFER_SIZE)
                .open_or_create()?;
            let publisher = control_service.publisher_builder().create()?;
            info!(
                "TradeEngHub: internal order control publisher created on '{}' (exchange={})",
                order_control_service, exchange
            );
            Some(publisher)
        } else {
            None
        };

        let hyperliquid_account_hash = if exchange == "hyperliquid" {
            Some(
                crate::pre_trade::hyperliquid_account_hash_from_env()
                    .map_err(|err| anyhow!("Hyperliquid trade response identity: {err}"))?,
            )
        } else {
            None
        };

        let (resp_node, resp_subscriber) =
            Self::create_trade_resp_subscriber(exchange, &order_resp_service)?;

        Ok(Self {
            exchange: exchange.to_string(),
            hyperliquid_account_hash,
            order_req_publisher,
            order_control_publisher,
            _resp_node: resp_node,
            resp_subscriber,
        })
    }

    fn publish_order_request(&self, bytes: &Bytes) -> Result<()> {
        if self.exchange == "cqg" {
            let request =
                PreparedTradeRequest::from_bytes(bytes).context("invalid CQG trade request")?;
            return self.publish_prepared_order_request(&request);
        }
        if bytes.is_empty() {
            return Ok(());
        }

        if bytes.len() > TRADE_REQ_PAYLOAD {
            warn!(
                "Order request truncated: len={} capacity={}",
                bytes.len(),
                TRADE_REQ_PAYLOAD
            );
        }

        let copy_len = bytes.len().min(TRADE_REQ_PAYLOAD);

        let mut sample = self.order_req_publisher.loan_uninit()?;
        TradeRequestIpcPayload::write_to_uninit_slot(sample.payload_mut(), &bytes[..copy_len])
            .ok_or_else(|| anyhow!("order request exceeds ipc payload: len={}", bytes.len()))?;
        let sample = unsafe { sample.assume_init() };
        check_order_delivery(&self.exchange, sample.send()?)
    }

    fn publish_prepared_order_request(&self, request: &PreparedTradeRequest) -> Result<()> {
        let cqg = self.exchange == "cqg";
        if cqg {
            super::cqg_routing::validate_trade_request(request)?;
        }
        if request.encoded_len() > TRADE_REQ_PAYLOAD {
            warn!(
                "Order request exceeds payload: len={} capacity={}",
                request.encoded_len(),
                TRADE_REQ_PAYLOAD
            );
        }

        let mut sample = self.order_req_publisher.loan_uninit()?;
        request
            .write_to_uninit_slot(sample.payload_mut())
            .ok_or_else(|| {
                anyhow!(
                    "order request exceeds ipc payload: len={}",
                    request.encoded_len()
                )
            })?;
        let sample = unsafe { sample.assume_init() };
        let delivered = match sample.send() {
            Ok(delivered) => delivered,
            Err(error) if cqg => {
                // Delivery can fail after an earlier subscriber received the sample.
                super::cqg_routing::note_trade_published(request);
                return Err(CqgDispatchUncertain(error).into());
            }
            Err(error) => return Err(error.into()),
        };
        check_order_delivery(&self.exchange, delivered)?;
        if cqg {
            anyhow::ensure!(delivered != 0, "CQG trade engine is not subscribed");
            super::cqg_routing::note_trade_published(request);
        }

        Ok(())
    }

    fn publish_internal_open_terminate(&self, client_order_id: i64, trigger_ts: i64) -> Result<()> {
        let Some(publisher) = self.order_control_publisher.as_ref() else {
            return Ok(());
        };
        let msg = InternalOpenTerminateMsg::new(get_timestamp_us(), client_order_id, trigger_ts);
        let sample = publisher.loan_uninit()?;
        let sample = sample.write_payload(msg.to_payload());
        sample.send()?;
        debug!(
            "TradeEngHub: internal open terminate published exchange={} client_order_id={} trigger_ts={}",
            self.exchange, client_order_id, trigger_ts
        );
        Ok(())
    }

    fn create_trade_resp_subscriber(
        exchange: &str,
        service_name: &str,
    ) -> Result<(
        Node<ipc::Service>,
        Subscriber<ipc::Service, [u8; TRADE_RESP_PAYLOAD], ()>,
    )> {
        let node = NodeBuilder::new()
            .name(&NodeName::new(&format!(
                "pre_trade_order_resp_{}",
                sanitize_node_suffix(exchange)
            ))?)
            .create::<ipc::Service>()?;

        let service = node
            .service_builder(&ServiceName::new(service_name)?)
            .publish_subscribe::<[u8; TRADE_RESP_PAYLOAD]>()
            .subscriber_max_buffer_size(TRADE_ENG_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?;

        let subscriber: Subscriber<ipc::Service, [u8; TRADE_RESP_PAYLOAD], ()> =
            service.subscriber_builder().create()?;

        info!(
            "TradeEngHub: trade response subscribed on '{}' (exchange={})",
            service_name, exchange
        );

        Ok((node, subscriber))
    }

    fn drain_trade_responses_into_limit(
        &mut self,
        responses: &mut Vec<TradeEngineResponseMessage>,
        max_responses: usize,
    ) {
        let mut received = 0usize;
        while received < max_responses {
            match self.resp_subscriber.receive() {
                Ok(Some(sample)) => {
                    received += 1;
                    let payload = sample.payload();

                    if payload.len() < TRADE_RESP_HEADER_LEN {
                        warn!(
                            "Trade response too short: {} bytes (exchange={})",
                            payload.len(),
                            self.exchange
                        );
                        continue;
                    }

                    if self
                        .hyperliquid_account_hash
                        .as_ref()
                        .is_some_and(|expected| {
                            !hyperliquid_trade_response_matches_account(payload, expected)
                        })
                    {
                        warn!("drop Hyperliquid trade response for another account or network");
                        continue;
                    }

                    let req_type =
                        u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
                    let client_order_id = i64::from_le_bytes([
                        payload[4],
                        payload[5],
                        payload[6],
                        payload[7],
                        payload[8],
                        payload[9],
                        payload[10],
                        payload[11],
                    ]);
                    let exchange =
                        u32::from_le_bytes([payload[12], payload[13], payload[14], payload[15]]);
                    let status = u16::from_le_bytes([payload[16], payload[17]]);
                    let error_code =
                        i32::from_le_bytes([payload[18], payload[19], payload[20], payload[21]]);
                    let mut order_id = 0i64;
                    let mut order_status_u8 = 0u8;
                    let mut order_update_time = 0i64;
                    let mut executed_qty = 0.0f64;
                    let mut response_price = 0.0f64;
                    if payload.len() >= TRADE_RESP_HEADER_LEN + TRADE_RESP_TAIL_LEN {
                        order_id = i64::from_le_bytes([
                            payload[22],
                            payload[23],
                            payload[24],
                            payload[25],
                            payload[26],
                            payload[27],
                            payload[28],
                            payload[29],
                        ]);
                        order_status_u8 = payload[30];
                        if self.hyperliquid_account_hash.is_none() {
                            order_update_time = i64::from_le_bytes([
                                payload[31],
                                payload[32],
                                payload[33],
                                payload[34],
                                payload[35],
                                payload[36],
                                payload[37],
                                payload[38],
                            ]);
                            executed_qty = f64::from_le_bytes([
                                payload[39],
                                payload[40],
                                payload[41],
                                payload[42],
                                payload[43],
                                payload[44],
                                payload[45],
                                payload[46],
                            ]);
                            response_price = f64::from_le_bytes([
                                payload[47],
                                payload[48],
                                payload[49],
                                payload[50],
                                payload[51],
                                payload[52],
                                payload[53],
                                payload[54],
                            ]);
                        }
                    }
                    if (self.exchange == "cqg" || exchange == Exchange::Cqg as u32)
                        && (self.exchange != "cqg" || exchange != Exchange::Cqg as u32)
                    {
                        warn!("drop mismatched CQG trade response");
                        continue;
                    }
                    let response = TradeEngineResponseMessage::new_with_tail(
                        status,
                        req_type,
                        exchange,
                        client_order_id,
                        error_code,
                        order_id,
                        order_status_u8,
                        order_update_time,
                        executed_qty,
                        response_price,
                    )
                    .with_cqg_action_tail(payload)
                    .with_restriction_hint_tail(payload);

                    responses.push(response);
                }
                Ok(None) => break,
                Err(err) => {
                    warn!(
                        "Trade response receive error exchange={}: {err}",
                        self.exchange
                    );
                    break;
                }
            }
        }
    }
}

fn sanitize_node_suffix(exchange: &str) -> String {
    let normalized = exchange.trim();
    if normalized.is_empty() {
        return "default".to_string();
    }
    normalized
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
        .collect()
}

fn dispatch_trade_engine_response(response: &TradeEngineResponseMessage) {
    if response.exchange_enum() == Some(Exchange::Cqg) {
        super::cqg_routing::apply_trade_response(response);
        return;
    }
    super::reduce_only_lock::observe_trade_engine_response(response);
    if RebalanceUsdtService::handle_trade_engine_response(response) {
        return;
    }

    if TradeRequestType::try_from(response.req_type())
        == Ok(TradeRequestType::BinanceNewMarginOrder)
        && !response.is_action_result_unknown()
    {
        if response.is_request_success() {
            if response.order_id().is_some_and(|id| id > 0) {
                super::binance_pm_buy_capacity::resolve_borrow_submission(
                    response.client_order_id(),
                    None,
                );
            }
        } else {
            super::binance_pm_buy_capacity::resolve_borrow_submission(
                response.client_order_id(),
                Some(response.error_code()),
            );
        }
    }

    let Some(strategy_mgr) = MonitorChannel::try_strategy_mgr() else {
        return;
    };

    let order_id = response.client_order_id();
    let expected_strategy_id = (order_id >> 32) as i32;
    let matched =
        dispatch_trade_engine_response_to_strategy(&strategy_mgr, expected_strategy_id, response)
            || dispatch_trade_engine_response_fallback_scan(&strategy_mgr, response);

    if !matched {
        persist_unmatched_trade_engine_response(response);
        debug!(
            "tradeEngineResponse unmatched: cli_ord_id={} status={} expect_strategy={}",
            order_id,
            response.status(),
            expected_strategy_id
        );
    }
}

fn dispatch_trade_engine_response_to_strategy(
    strategy_mgr: &Rc<RefCell<StrategyManager>>,
    strategy_id: i32,
    response: &TradeEngineResponseMessage,
) -> bool {
    let order_id = response.client_order_id();
    let strategy_opt = {
        let mut mgr = strategy_mgr.borrow_mut();
        if mgr.contains(strategy_id) {
            mgr.take(strategy_id)
        } else {
            None
        }
    };

    let Some(mut strategy) = strategy_opt else {
        return false;
    };

    let matched = strategy.is_strategy_order(order_id);
    if matched && !apply_trade_response_as_update(strategy.as_mut(), response) {
        strategy.apply_trade_engine_response(response);
    }
    if strategy.is_active() {
        strategy_mgr.borrow_mut().insert(strategy);
    }
    matched
}

fn dispatch_trade_engine_response_fallback_scan(
    strategy_mgr: &Rc<RefCell<StrategyManager>>,
    response: &TradeEngineResponseMessage,
) -> bool {
    let strategy_ids: Vec<i32> = strategy_mgr.borrow().iter_ids().cloned().collect();
    let mut matched = false;

    for strategy_id in strategy_ids {
        if dispatch_trade_engine_response_to_strategy(strategy_mgr, strategy_id, response) {
            matched = true;
            break;
        }
    }
    matched
}

fn persist_unmatched_trade_engine_response(response: &TradeEngineResponseMessage) {
    if matches!(response.request_kind(), TradeRequestKind::Other) {
        debug!(
            "skip unmatched persist for non-order tradeEngineResponse: req_type={} cli_ord_id={}",
            response.req_type(),
            response.client_order_id()
        );
        return;
    }

    let Ok(req_type) = TradeRequestType::try_from(response.req_type()) else {
        debug!(
            "skip unmatched persist for unknown req_type: req_type={} cli_ord_id={}",
            response.req_type(),
            response.client_order_id()
        );
        return;
    };

    if !matches!(
        req_type,
        TradeRequestType::BinanceNewUMOrder
            | TradeRequestType::BinanceCancelUMOrder
            | TradeRequestType::BinanceNewMarginOrder
            | TradeRequestType::BinanceCancelMarginOrder
            | TradeRequestType::BinanceLtpNewSpotOrder
            | TradeRequestType::BinanceLtpCancelSpotOrder
            | TradeRequestType::BinanceWsNewUMOrder
            | TradeRequestType::BinanceWsCancelUMOrder
            | TradeRequestType::BinanceWsNewMarginOrder
            | TradeRequestType::BinanceWsCancelMarginOrder
    ) {
        debug!(
            "skip unmatched persist for req_type without stable tail fields: req_type={:?} cli_ord_id={}",
            req_type,
            response.client_order_id()
        );
        return;
    }

    let Some(order_mgr) = MonitorChannel::try_order_manager() else {
        return;
    };

    let client_order_id = response.client_order_id();
    let Some(order) = order_mgr.borrow().get(client_order_id) else {
        debug!(
            "tradeEngineResponse unmatched and order missing in order_manager: cli_ord_id={}",
            client_order_id
        );
        return;
    };

    let Some(status) = response.order_status_u8().and_then(OrderStatus::from_u8) else {
        debug!(
            "skip unmatched persist: response lacks order_status_u8, ex={:?} req_type={} cli_ord_id={}",
            response.exchange_enum(),
            response.req_type(),
            client_order_id
        );
        return;
    };

    let Some(update_time_ms) = response.order_update_time() else {
        debug!(
            "skip unmatched persist: response lacks order_update_time, ex={:?} req_type={} cli_ord_id={}",
            response.exchange_enum(),
            response.req_type(),
            client_order_id
        );
        return;
    };

    let event_time_us = response
        .order_update_time()
        .and_then(|ts_ms| ts_ms.checked_mul(1_000))
        .filter(|ts_us| *ts_us > 0)
        .unwrap_or_else(|| update_time_ms.saturating_mul(1_000).max(get_timestamp_us()));
    let order_id = response
        .order_id()
        .or(order.exchange_order_id)
        .unwrap_or(client_order_id);
    let tif = infer_time_in_force(order.venue, order.order_type);
    let cumulative_exec_qty = response
        .executed_qty()
        .unwrap_or(order.cumulative_filled_quantity);

    let execution_type = execution_type_from_status(status);

    PersistChannel::with(|ch| {
        if execution_type == ExecutionType::Trade {
            if cumulative_exec_qty > order.cumulative_filled_quantity + 1e-12 {
                let order_status = if status == OrderStatus::Filled {
                    Some(OrderStatus::Filled)
                } else {
                    Some(OrderStatus::PartiallyFilled)
                };
                let trade = OrderQueryTradeUpdate::new(
                    &order,
                    order_id,
                    event_time_us,
                    cumulative_exec_qty,
                    response.response_price(),
                    order_status,
                    tif,
                );
                ch.publish_trade_update_unmatched(&trade);
            }
            return;
        }

        let update = OrderQueryOrderUpdate::new(
            &order,
            order_id,
            event_time_us,
            status,
            execution_type,
            cumulative_exec_qty,
            tif,
        );
        ch.publish_order_update_unmatched(&update);
    });
}

fn infer_time_in_force(venue: TradingVenue, order_type: OrderType) -> TimeInForce {
    if let Some(time_in_force) = hyperliquid_time_in_force(venue, order_type) {
        return time_in_force;
    }
    if !order_type.is_limit() {
        return TimeInForce::GTC;
    }
    match venue {
        TradingVenue::BinanceFutures
        | TradingVenue::BinanceCoinFutures
        | TradingVenue::BybitMargin
        | TradingVenue::BybitFutures
        | TradingVenue::OkexMargin
        | TradingVenue::OkexFutures
        | TradingVenue::GateMargin
        | TradingVenue::GateFutures => TimeInForce::GTX,
        _ => TimeInForce::GTC,
    }
}

fn execution_type_from_status(status: OrderStatus) -> ExecutionType {
    match status {
        OrderStatus::New => ExecutionType::New,
        OrderStatus::PartiallyFilled | OrderStatus::Filled => ExecutionType::Trade,
        OrderStatus::Canceled => ExecutionType::Canceled,
        OrderStatus::Expired | OrderStatus::ExpiredInMatch => ExecutionType::Expired,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_recipients_is_not_a_successful_binance_or_okx_dispatch() {
        for exchange in ["binance", "okex"] {
            let err = check_order_delivery(exchange, 0).unwrap_err();
            assert!(!err.is::<iceoryx2::port::SendError>());
            assert!(check_order_delivery(exchange, 1).is_ok());
        }
        assert!(check_order_delivery("gate", 0).is_ok());
    }

    #[test]
    fn cqg_listing_venues_use_the_native_trade_engine_slot() {
        for venue in [
            TradingVenue::CmeFutures,
            TradingVenue::CbotFutures,
            TradingVenue::NymexFutures,
            TradingVenue::ComexFutures,
        ] {
            assert!(venue.supports_pre_trade_stack());
            assert_eq!(
                TradeEngExchangeSlot::from_venue(venue).unwrap().as_str(),
                "cqg"
            );
        }
        assert!(matches!(
            TradeEngExchangeSlot::parse("cqg"),
            Ok(TradeEngExchangeSlot::Cqg)
        ));
    }

    #[test]
    fn hyperliquid_trade_response_accepts_only_exact_account_and_network_hash() {
        let expected = [0x42; 32];
        let mut payload = [0u8; TRADE_RESP_PAYLOAD];
        payload[12..16].copy_from_slice(&(Exchange::Hyperliquid as u32).to_le_bytes());
        payload[HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_OFFSET
            ..HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_END]
            .copy_from_slice(&expected);

        assert!(hyperliquid_trade_response_matches_account(
            &payload, &expected
        ));

        payload[12..16].copy_from_slice(&(Exchange::Binance as u32).to_le_bytes());
        assert!(!hyperliquid_trade_response_matches_account(
            &payload, &expected
        ));
        payload[12..16].copy_from_slice(&(Exchange::Hyperliquid as u32).to_le_bytes());

        let mut other_network_or_account = expected;
        other_network_or_account[0] ^= 1;
        assert!(!hyperliquid_trade_response_matches_account(
            &payload,
            &other_network_or_account
        ));
        assert!(!hyperliquid_trade_response_matches_account(
            &[0u8; TRADE_RESP_PAYLOAD],
            &expected
        ));
        assert!(!hyperliquid_trade_response_matches_account(
            &payload[..HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_END - 1],
            &expected
        ));
    }

    #[test]
    fn hyperliquid_unmatched_tif_matches_original_order_intent() {
        for venue in [
            TradingVenue::HyperliquidMargin,
            TradingVenue::HyperliquidFutures,
        ] {
            assert_eq!(
                infer_time_in_force(venue, OrderType::Limit),
                TimeInForce::GTX
            );
            assert_eq!(
                infer_time_in_force(venue, OrderType::Market),
                TimeInForce::IOC
            );
        }
    }
}
