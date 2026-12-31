use bytes::{BufMut, Bytes, BytesMut};
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use log::warn;
use std::cell::{Cell, OnceCell};

use crate::pre_trade::monitor_channel::MonitorChannel;
use ipc_common::iceoryx_publisher::{
    HyperliquidAccountFactPublisher, OrderUpdatePublisher, TradeUpdatePublisher,
    UniformOrderPublisher,
};
use order_common::cqg_updates::TradeFact;
use order_common::TradingVenue;
use order_common::{OrderUpdate, TradeUpdate};
use persist_common::record_extension::CqgExtension;
use persist_common::{
    HyperliquidAccountFactAck, UnifiedOrderRecord, HYPERLIQUID_ACCOUNT_FACT_ACK_CHANNEL,
    HYPERLIQUID_ACCOUNT_FACT_ACK_MAX_BYTES, HYPERLIQUID_ACCOUNT_FACT_RECORD_CHANNEL,
    ORDER_UPDATE_RECORD_CHANNEL, ORDER_UPDATE_UNMATCHED_RECORD_CHANNEL,
    TRADE_UPDATE_RECORD_CHANNEL, TRADE_UPDATE_UNMATCHED_RECORD_CHANNEL,
    UNIFORM_ORDER_RECORD_CHANNEL,
};
use runtime_common::ipc_service_name::build_service_name;
use runtime_common::symbol_util::normalize_symbol_for_internal;
use runtime_common::time_util::get_timestamp_us;

thread_local! {
    static PERSIST_CHANNEL: OnceCell<PersistChannel> = const { OnceCell::new() };
    static CQG_RECEIVE_US: Cell<i64> = const { Cell::new(0) };
}

fn cqg_receive_us() -> i64 {
    // Multiple rows for one event can otherwise share a RocksDB receive-time key.
    CQG_RECEIVE_US.with(|previous| {
        let now = get_timestamp_us().max(previous.get() + 1);
        previous.set(now);
        now
    })
}

/// 持久化通道：负责将交易更新和订单更新通过 IceOryx 发布到下游持久化服务
///
/// 下游消费者：
/// - Trade Update: `persist_manager::TradeUpdatePersistor` -> RocksDB (`trade_update_record`)
/// - Order Update: `persist_manager::OrderUpdatePersistor` -> RocksDB (`order_update_record`)
/// - Unmatched Trade Update: `persist_manager::TradeUpdateUnmatchedPersistor` -> RocksDB (`trade_updates_unmatched`)
/// - Unmatched Order Update: `persist_manager::OrderUpdateUnmatchedPersistor` -> RocksDB (`order_updates_unmatched`)
/// - Hyperliquid Account Fact: `persist_manager::HyperliquidAccountFactPersistor` -> RocksDB (`hyperliquid_account_facts`)
///
/// 采用直接发布模式（无中间队列），优先保证低延迟
///
/// 支持通过 trait object 发布：
/// - `publish_trade_update(&dyn TradeUpdate)` - 发布成交记录
/// - `publish_order_update(&dyn OrderUpdate)` - 发布订单更新
pub struct PersistChannel {
    trade_update_record_pub: Option<TradeUpdatePublisher>,
    order_update_record_pub: Option<OrderUpdatePublisher>,
    trade_update_unmatched_pub: Option<TradeUpdatePublisher>,
    order_update_unmatched_pub: Option<OrderUpdatePublisher>,
    uniform_order_record_pub: Option<UniformOrderPublisher>,
    hyperliquid_account_fact_record_pub: Option<HyperliquidAccountFactPublisher>,
    hyperliquid_account_fact_ack_sub:
        Option<Subscriber<ipc::Service, [u8; HYPERLIQUID_ACCOUNT_FACT_ACK_MAX_BYTES], ()>>,
}

impl PersistChannel {
    /// 在当前线程的 PersistChannel 单例上执行操作
    ///
    /// 第一次调用时会自动初始化，后续调用直接使用已初始化的实例
    ///
    /// # 使用示例
    /// ```ignore
    /// use crate::pre_trade::PersistChannel;
    ///
    /// // 在任何地方直接使用，无需传递引用
    /// PersistChannel::with(|ch| ch.publish_trade_update(&trade));
    /// PersistChannel::with(|ch| ch.publish_order_update(&order));
    /// ```
    pub fn with<F, R>(f: F) -> R
    where
        F: FnOnce(&PersistChannel) -> R,
    {
        PERSIST_CHANNEL.with(|cell| {
            let channel = cell.get_or_init(|| {
                log::info!("Initializing thread-local PersistChannel singleton");
                PersistChannel::new()
            });
            f(channel)
        })
    }

    /// Use the publisher-less mode, so that tests never open a real service.
    #[cfg(test)]
    pub(crate) fn disable_for_test() {
        PERSIST_CHANNEL.with(|cell| {
            let _ = cell.set(PersistChannel {
                trade_update_record_pub: None,
                order_update_record_pub: None,
                trade_update_unmatched_pub: None,
                order_update_unmatched_pub: None,
                uniform_order_record_pub: None,
                hyperliquid_account_fact_record_pub: None,
                hyperliquid_account_fact_ack_sub: None,
            });
        });
    }

    /// 创建持久化通道，初始化 IceOryx 发布器
    ///
    /// 注意：通常应使用 `PersistChannel::with()` 访问线程本地单例，
    /// 而不是直接调用 `new()` 创建多个实例
    ///
    /// 如果发布器创建失败，会记录警告并继续运行（降级模式）
    fn new() -> Self {
        let trade_update_record_pub =
            TradeUpdatePublisher::new_with_prefix("persist_pubs", TRADE_UPDATE_RECORD_CHANNEL)
                .map_err(|e| warn!("PersistChannel trade_update_record_pub failed: {e:#}"))
                .ok();

        let order_update_record_pub =
            OrderUpdatePublisher::new_with_prefix("persist_pubs", ORDER_UPDATE_RECORD_CHANNEL)
                .map_err(|e| warn!("PersistChannel order_update_record_pub failed: {e:#}"))
                .ok();

        let trade_update_unmatched_pub = TradeUpdatePublisher::new_with_prefix(
            "persist_pubs",
            TRADE_UPDATE_UNMATCHED_RECORD_CHANNEL,
        )
        .map_err(|e| warn!("PersistChannel trade_update_unmatched_pub failed: {e:#}"))
        .ok();

        let order_update_unmatched_pub = OrderUpdatePublisher::new_with_prefix(
            "persist_pubs",
            ORDER_UPDATE_UNMATCHED_RECORD_CHANNEL,
        )
        .map_err(|e| warn!("PersistChannel order_update_unmatched_pub failed: {e:#}"))
        .ok();

        let uniform_order_record_pub =
            UniformOrderPublisher::new_with_prefix("persist_pubs", UNIFORM_ORDER_RECORD_CHANNEL)
                .map_err(|e| warn!("PersistChannel uniform_order_record_pub failed: {e:#}"))
                .ok();

        let hyperliquid_account_fact_record_pub = HyperliquidAccountFactPublisher::new_with_prefix(
            "persist_pubs",
            HYPERLIQUID_ACCOUNT_FACT_RECORD_CHANNEL,
        )
        .map_err(|e| warn!("PersistChannel hyperliquid account fact publisher failed: {e:#}"))
        .ok();
        let hyperliquid_account_fact_ack_sub = create_hyperliquid_account_fact_ack_subscriber()
            .map_err(|e| {
                warn!("PersistChannel hyperliquid account fact ACK subscriber failed: {e:#}")
            })
            .ok();

        Self {
            trade_update_record_pub,
            order_update_record_pub,
            trade_update_unmatched_pub,
            order_update_unmatched_pub,
            uniform_order_record_pub,
            hyperliquid_account_fact_record_pub,
            hyperliquid_account_fact_ack_sub,
        }
    }

    /// 发布交易更新记录到持久化通道（支持所有交易所）
    ///
    /// # 参数
    /// - `trade_update`: 实现了 `TradeUpdate` trait 的成交记录
    ///
    /// # 错误处理
    /// - 如果发布器未初始化，静默跳过
    /// - 如果发布失败，记录警告但不阻塞调用者
    pub fn publish_trade_update(&self, trade_update: &dyn TradeUpdate) {
        let Some(publisher) = &self.trade_update_record_pub else {
            return;
        };

        let payload = serialize_trade_update(trade_update);
        if let Err(err) = publisher.publish(payload.as_ref()) {
            warn!(
                "failed to publish trade update order_id={} client_order_id={} symbol={}: {err:#}",
                trade_update.order_id(),
                trade_update.client_order_id(),
                trade_update.symbol()
            );
        }
    }

    pub(crate) fn try_publish_cqg_trade(
        &self,
        update: &TradeFact,
        extension: &CqgExtension,
    ) -> Result<(), String> {
        let payload = persist_common::native_codec::serialize_cqg_trade_update(
            update,
            cqg_receive_us(),
            extension,
        );
        self.trade_update_record_pub
            .as_ref()
            .ok_or_else(|| "CQG trade update publisher is unavailable".to_string())?
            .publish(payload.as_ref())
            .map_err(|error| format!("{error:#}"))
    }

    /// 发布订单更新记录到持久化通道（支持所有交易所）
    ///
    /// # 参数
    /// - `order_update`: 实现了 `OrderUpdate` trait 的订单更新
    ///
    /// # 错误处理
    /// - 如果发布器未初始化，静默跳过
    /// - 如果发布失败，记录警告但不阻塞调用者
    pub fn publish_order_update(&self, order_update: &dyn OrderUpdate) {
        let Some(publisher) = &self.order_update_record_pub else {
            return;
        };

        let payload = serialize_order_update(order_update);
        if let Err(err) = publisher.publish(payload.as_ref()) {
            warn!(
                "failed to publish order update order_id={} client_order_id={} symbol={}: {err:#}",
                order_update.order_id(),
                order_update.client_order_id(),
                order_update.symbol()
            );
        }
    }

    /// 发布未匹配到策略的交易更新记录
    pub fn publish_trade_update_unmatched(&self, trade_update: &dyn TradeUpdate) {
        let Some(publisher) = &self.trade_update_unmatched_pub else {
            return;
        };

        let payload = serialize_trade_update(trade_update);
        if let Err(err) = publisher.publish(payload.as_ref()) {
            warn!(
                "failed to publish unmatched trade update order_id={} client_order_id={} symbol={}: {err:#}",
                trade_update.order_id(),
                trade_update.client_order_id(),
                trade_update.symbol()
            );
        }
    }

    /// 发布未匹配到策略的订单更新记录
    pub fn publish_order_update_unmatched(&self, order_update: &dyn OrderUpdate) {
        let Some(publisher) = &self.order_update_unmatched_pub else {
            return;
        };

        let payload = serialize_order_update(order_update);
        if let Err(err) = publisher.publish(payload.as_ref()) {
            warn!(
                "failed to publish unmatched order update order_id={} client_order_id={} symbol={}: {err:#}",
                order_update.order_id(),
                order_update.client_order_id(),
                order_update.symbol()
            );
        }
    }

    /// 发布统一订单记录（二进制格式）
    pub fn publish_uniform_order(&self, record: &UnifiedOrderRecord) {
        if let Err(err) = self.try_publish_uniform_order(record) {
            warn!(
                "failed to publish uniform order update client_order_id={} symbol_len={} from_key_len={}: {err}",
                record.client_order_id, record.symbol_len, record.from_key_len
            );
        }
    }

    /// 发布统一订单记录，并将通道或发布错误返回给调用方。
    pub fn try_publish_uniform_order(&self, record: &UnifiedOrderRecord) -> Result<(), String> {
        let Some(publisher) = &self.uniform_order_record_pub else {
            return Err("uniform order publisher is unavailable".to_string());
        };

        let payload = serialize_uniform_order(record);
        publisher
            .publish(payload.as_ref())
            .map_err(|err| format!("{err:#}"))
    }

    /// Send one retained Hyperliquid fact persistence request. The caller must
    /// keep retrying the same bytes until `receive_hyperliquid_account_fact_ack`
    /// returns a matching durable ACK.
    pub fn try_publish_hyperliquid_account_fact(&self, payload: &[u8]) -> Result<(), String> {
        let publisher = self
            .hyperliquid_account_fact_record_pub
            .as_ref()
            .ok_or_else(|| "Hyperliquid account fact publisher is unavailable".to_string())?;
        publisher.publish(payload).map_err(|err| format!("{err:#}"))
    }

    pub fn receive_hyperliquid_account_fact_ack(
        &self,
    ) -> Result<Option<HyperliquidAccountFactAck>, String> {
        let subscriber = self
            .hyperliquid_account_fact_ack_sub
            .as_ref()
            .ok_or_else(|| "Hyperliquid account fact ACK subscriber is unavailable".to_string())?;
        let Some(sample) = subscriber.receive().map_err(|err| err.to_string())? else {
            return Ok(None);
        };
        HyperliquidAccountFactAck::from_ipc_payload(sample.payload())
            .map(Some)
            .map_err(str::to_string)
    }

    /// 检查交易更新记录发布器是否可用
    pub fn is_trade_update_publisher_available(&self) -> bool {
        self.trade_update_record_pub.is_some()
    }

    /// 检查订单更新记录发布器是否可用
    pub fn is_order_update_publisher_available(&self) -> bool {
        self.order_update_record_pub.is_some()
    }

    /// 检查统一订单记录发布器是否可用。
    pub fn is_uniform_order_publisher_available(&self) -> bool {
        self.uniform_order_record_pub.is_some()
    }
}

fn create_hyperliquid_account_fact_ack_subscriber(
) -> anyhow::Result<Subscriber<ipc::Service, [u8; HYPERLIQUID_ACCOUNT_FACT_ACK_MAX_BYTES], ()>> {
    let node = NodeBuilder::new()
        .name(&NodeName::new("pre_trade_hyperliquid_fact_ack")?)
        .create::<ipc::Service>()?;
    let service_name = build_service_name(&format!(
        "persist_acks/{HYPERLIQUID_ACCOUNT_FACT_ACK_CHANNEL}"
    ));
    let service = node
        .service_builder(&ServiceName::new(&service_name)?)
        .publish_subscribe::<[u8; HYPERLIQUID_ACCOUNT_FACT_ACK_MAX_BYTES]>()
        .max_publishers(1)
        .max_subscribers(32)
        .history_size(128)
        .subscriber_max_buffer_size(256)
        .open_or_create()?;
    Ok(service.subscriber_builder().create()?)
}

// 不实现 Default trait，鼓励使用 PersistChannel::global() 单例模式

// ==================== 序列化辅助函数 ====================

pub(crate) fn normalize_symbol_for_venue(venue: TradingVenue, symbol: &str) -> String {
    if venue.is_cqg() {
        return symbol.to_owned();
    }
    let upper = normalize_symbol_for_internal(symbol);
    match venue {
        TradingVenue::OkexMargin
        | TradingVenue::OkexFutures
        | TradingVenue::GateMargin
        | TradingVenue::GateFutures => upper,
        _ => upper,
    }
}

pub(crate) fn resolve_futures_qty_multiplier(
    venue: TradingVenue,
    normalized_symbol: &str,
    price: f64,
) -> f64 {
    if venue.is_cqg() || !venue.is_futures() {
        return 1.0;
    }
    if venue == TradingVenue::BinanceFutures {
        return 1.0;
    }
    if venue.is_inverse_futures() {
        return MonitorChannel::instance()
            .qty_multiplier_for_venue_at_price(venue, normalized_symbol, price)
            .unwrap_or(0.0);
    }

    let Some(table) = MonitorChannel::instance().try_venue_min_qty_table(venue) else {
        return 1.0;
    };

    table
        .contract_multiplier_opt(normalized_symbol)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(1.0)
}

fn normalize_symbol_and_qty(
    venue: TradingVenue,
    symbol: &str,
    qty: f64,
    price: f64,
) -> (String, f64) {
    let normalized_symbol = normalize_symbol_for_venue(venue, symbol);
    let multiplier = resolve_futures_qty_multiplier(venue, normalized_symbol.as_str(), price);
    let normalized_qty = if venue.is_futures() {
        qty * multiplier
    } else {
        qty
    };
    (normalized_symbol, normalized_qty)
}

/// 将 TradeUpdate trait object 序列化为字节流
///
/// 格式：
/// - receive_ts_us: i64 (8 bytes) - 接收时间戳（微秒）
/// - event_time: i64 (8 bytes)
/// - trade_time: i64 (8 bytes)
/// - symbol: String (4 bytes len + data)
/// - order_id: i64 (8 bytes)
/// - client_order_id: i64 (8 bytes)
/// - side: u8 (1 byte) - 0=Buy, 1=Sell
/// - price: f64 (8 bytes)
/// - is_maker: u8 (1 byte)
/// - trading_venue: u8 (1 byte)
/// - cumulative_filled_quantity: f64 (8 bytes)
/// - order_status: u8 (1 byte) + Option flag
fn serialize_trade_update(trade: &dyn TradeUpdate) -> Bytes {
    let venue = trade.trading_venue();
    let (symbol, qty) = normalize_symbol_and_qty(
        venue,
        trade.symbol(),
        trade.cumulative_filled_quantity(),
        trade.price(),
    );
    persist_common::native_codec::serialize_crypto_trade_update(
        trade,
        get_timestamp_us(),
        &symbol,
        qty,
    )
}

/// 将 OrderUpdate trait object 序列化为字节流
///
/// 格式：
/// - receive_ts_us: i64 (8 bytes) - 接收时间戳（微秒）
/// - event_time: i64 (8 bytes)
/// - symbol: String (4 bytes len + data)
/// - order_id: i64 (8 bytes)
/// - client_order_id: i64 (8 bytes)
/// - client_order_id_str: Option<String> (1 byte flag + 4 bytes len + data)
/// - side: u8 (1 byte)
/// - order_type: u8 (1 byte)
/// - time_in_force: u8 (1 byte)
/// - price: f64 (8 bytes)
/// - quantity: f64 (8 bytes)
/// - cumulative_filled_quantity: f64 (8 bytes)
/// - status: u8 (1 byte)
/// - raw_status: String (4 bytes len + data)
/// - execution_type: u8 (1 byte)
/// - raw_execution_type: String (4 bytes len + data)
/// - trading_venue: u8 (1 byte)
fn serialize_order_update(order: &dyn OrderUpdate) -> Bytes {
    let mut buf = BytesMut::with_capacity(512);
    let venue = order.trading_venue();
    let (normalized_symbol, normalized_qty) =
        normalize_symbol_and_qty(venue, order.symbol(), order.quantity(), order.price());
    let (_, normalized_cum_qty) = normalize_symbol_and_qty(
        venue,
        order.symbol(),
        order.cumulative_filled_quantity(),
        order.price(),
    );

    // 接收时间戳（在发布时记录）
    buf.put_i64_le(get_timestamp_us());

    // 基础时间戳
    buf.put_i64_le(order.event_time());

    // 交易对符号
    put_string(&mut buf, normalized_symbol.as_str());

    // ID 字段
    buf.put_i64_le(order.order_id());
    buf.put_i64_le(order.client_order_id());
    put_opt_string(&mut buf, order.client_order_id_str());

    // 基础属性
    buf.put_u8(order.side() as u8);
    buf.put_u8(order.order_type() as u8);
    buf.put_u8(order.time_in_force() as u8);

    // 价格数量
    buf.put_f64_le(order.price());
    buf.put_f64_le(normalized_qty);
    buf.put_f64_le(normalized_cum_qty);

    // 状态
    buf.put_u8(order.status() as u8);
    put_string(&mut buf, order.raw_status());

    // 执行类型
    buf.put_u8(order.execution_type() as u8);
    put_string(&mut buf, order.raw_execution_type());

    // 交易所类型
    buf.put_u8(venue as u8);

    buf.freeze()
}

fn put_string(buf: &mut BytesMut, value: &str) {
    buf.put_u32_le(value.len() as u32);
    buf.put_slice(value.as_bytes());
}

fn put_opt_string(buf: &mut BytesMut, value: Option<&str>) {
    if let Some(v) = value {
        buf.put_u8(1); // has value
        buf.put_u32_le(v.len() as u32);
        buf.put_slice(v.as_bytes());
    } else {
        buf.put_u8(0); // no value
    }
}

/// 将 UnifiedOrderRecord 序列化为字节流
///
/// 格式：
/// - recv_ts_us: i64
/// - symbol_len: u16
/// - symbol: [u8; symbol_len]
/// - create_ts: i64
/// - update_ts: i64
/// - signal_ts: i64
/// - submit_ts: i64
/// - local_ts: i64
/// - mkt_ts: i64
/// - client_order_id: i64
/// - venue: u8
/// - ttype: u8
/// - side: u8
/// - price: f64
/// - price_offset: f64
/// - amount_init: f64
/// - amount_update: f64
/// - status: u8
/// - from_key_len: u32
/// - from_key: [u8; from_key_len]
/// - signal_bbo: [u8; 83]
/// - fill_liquidity: u8 (0=unknown, 1=maker, 2=taker)
fn serialize_uniform_order(record: &UnifiedOrderRecord) -> Bytes {
    let venue = TradingVenue::from_u8(record.venue).unwrap_or(TradingVenue::BinanceMargin);
    let raw_symbol = String::from_utf8_lossy(&record.symbol);
    let (normalized_symbol, normalized_amount_init) =
        normalize_symbol_and_qty(venue, raw_symbol.as_ref(), record.amount_init, record.price);
    let (_, normalized_amount_update) = normalize_symbol_and_qty(
        venue,
        raw_symbol.as_ref(),
        record.amount_update,
        record.price,
    );

    persist_common::native_codec::serialize_uniform_order(
        record,
        if venue.is_cqg() {
            cqg_receive_us()
        } else {
            get_timestamp_us()
        },
        &normalized_symbol,
        normalized_amount_init,
        normalized_amount_update,
    )
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use crate::strategy::uniform_order_helper::build_uniform_order_record;
    use bytes::Buf;
    use order_common::{Order, OrderStatus, OrderType, Side};
    use persist_common::{FillLiquidity, SignalBbo};

    // Exercise only the offline codec; never initialize Iceoryx publishers.
    #[test]
    fn cqg_trade_and_uniform_quantities_preserve_native_contracts_and_symbol() {
        use order_common::cqg_updates::{Identity, TradeFact};
        let venue = TradingVenue::NymexFutures;
        let fact = TradeFact {
            identity: Identity {
                account_id: 9,
                venue,
                symbol: "CL-Z26".into(),
                public_order_id: 10,
                client_order_id: 0,
                chain_order_id: "chain".into(),
                order_id: "active".into(),
                original_cl_id: None,
            },
            received_us: 103,
            event_us: 101,
            trade_us: 99,
            trade_id: "native".into(),
            fact_id: "fact".into(),
            trans_id: 7,
            reversal_trans_id: Some(6),
            side: order_common::Side::Buy,
            price: -0.25,
            native: Default::default(),
            delta: -2,
            filled: 3,
            maker: None,
            commission: None,
        };
        let wire = persist_common::native_codec::serialize_cqg_trade_update(
            &fact,
            103,
            &CqgExtension::from_trade(&fact),
        );
        let decoded = persist_common::native_codec::decode_trade_update(&wire).unwrap();
        assert_eq!(decoded.symbol, "CL-Z26");
        assert_eq!(decoded.price, -0.25);
        assert_eq!(decoded.cumulative_filled_quantity, 3.0);
        let extension = decoded.extension.unwrap().cqg.unwrap();
        assert_eq!(extension.ref_trans_id, Some(6));
        assert_eq!(extension.liquidity, FillLiquidity::Unknown as u8);
        assert_eq!(extension.fee_amount, None);
        assert_eq!(
            normalize_symbol_and_qty(venue, "CL-Z26", -2.0, -0.25),
            ("CL-Z26".into(), -2.0)
        );
    }

    #[test]
    fn uniform_wire_keeps_incremental_qty_and_appends_fill_role_after_signal_bbo() {
        let order = Order::new(
            TradingVenue::BinanceFutures,
            42,
            OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Buy,
            10.0,
            100.0,
            false,
            1.0,
            None,
            true,
        );
        for (quantity, role, expected_role) in [
            (2.0, FillLiquidity::Maker, FillLiquidity::Maker),
            (2.0, FillLiquidity::Taker, FillLiquidity::Taker),
            (2.0, FillLiquidity::Unknown, FillLiquidity::Unknown),
            (0.0, FillLiquidity::Maker, FillLiquidity::Unknown),
        ] {
            let record = build_uniform_order_record(
                &order,
                10,
                20,
                OrderStatus::Canceled,
                15,
                b"batch_exec:alpha".to_vec(),
                None,
                101.0,
                0.0,
                quantity,
                role,
            );
            let mut wire = serialize_uniform_order(&record);
            wire.advance(8);
            let symbol_len = wire.get_u16_le() as usize;
            assert_eq!(&wire[..symbol_len], b"BTCUSDT");
            wire.advance(symbol_len + 7 * 8 + 3);
            assert_eq!(wire.get_f64_le(), 101.0);
            assert_eq!(wire.get_f64_le(), 0.0);
            assert_eq!(wire.get_f64_le(), 10.0);
            assert_eq!(wire.get_f64_le(), quantity);
            assert_eq!(wire.get_u8(), OrderStatus::Canceled.to_u8());
            let from_key_len = wire.get_u32_le() as usize;
            assert_eq!(&wire[..from_key_len], b"batch_exec:alpha");
            wire.advance(from_key_len);
            assert_eq!(&wire[..83], &SignalBbo::encode_optional(None));
            wire.advance(83);
            assert_eq!(wire.get_u8(), expected_role as u8);
            assert!(!wire.has_remaining());
        }
    }
}
