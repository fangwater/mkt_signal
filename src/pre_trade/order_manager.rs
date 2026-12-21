use crate::pre_trade::hyperliquid_account_hash_from_env;
use crate::pre_trade::runtime_flags::suppress_pre_submit_hot_path_logs;
use bytes::Bytes;
use log::{debug, warn};
pub use order_common::{
    gate_text_from_client_order_id, BinanceAccountMode, Order, OrderExecutionStatus, OrderManager,
    OrderQuantizedValue, OrderStatus, OrderType, OrderUpdateSkipReason, ProtectedCumulativeFill,
    Side, TradeUpdateSkipReason, TradingVenue, CUMULATIVE_FILL_ROLLBACK_EPS,
};
use runtime_common::exchange::Exchange;
use runtime_common::execution_backend::{
    rapidx_binance_cash_business_type, ExecBackend, RapidXCashBusinessType,
};
use runtime_common::time_util::get_timestamp_us;
use signal_common::tick_math::QuantizedValue;
use signal_common::trade_signal::SignalType;
use std::sync::OnceLock;
pub use symbol_utils::symbol_util::gate_currency_pair_from_symbol;
use symbol_utils::symbol_util::{
    binance_coin_futures_symbol, bitget_coin_futures_symbol, extract_assets_from_internal_symbol,
    normalize_symbol_for_internal, okex_inst_id_from_symbol,
};
use trade_engine::bybit::{
    BybitCancelOrderParams, BybitCancelOrderRequest, BybitNewOrderParams, BybitNewOrderRequest,
};
use trade_engine::okex::{
    OkexCancelOrderParams, OkexCancelOrderRequest, OkexModifyOrderParams, OkexModifyOrderRequest,
    OkexNewOrderParams, OkexNewOrderRequest, OkexOrderType,
};
use trade_engine::trade_request::{
    BinanceCancelOrderParams, BinanceMarginBorrow, BinanceModifyOrderParams, BinanceNewOrderParams,
    BitgetCancelOrderParams, BitgetNewOrderParams, FuturesReprice, GateCancelOrderParams,
    GateNewOrderParams, HyperliquidCancelOrderParams, HyperliquidNewOrderParams,
    PreparedTradeRequest,
};
use trade_signal::MktChannel;

const HYPERLIQUID_DEFAULT_MARKET_SLIPPAGE_BPS: f64 = 500.0;
const HYPERLIQUID_DEFAULT_BBO_MAX_AGE_MS: i64 = 2_000;
fn quantize_order_decimal(value: f64) -> Option<QuantizedValue> {
    if let Some(qv) = QuantizedValue::from_decimal(value) {
        return Some(qv);
    }
    if !value.is_finite() || value <= 0.0 {
        return None;
    }

    const SCALE_EXP: i32 = -12;
    const SCALE: f64 = 1_000_000_000_000.0;
    let scaled = (value * SCALE).round();
    if !scaled.is_finite() || scaled <= 0.0 || scaled > i64::MAX as f64 {
        return None;
    }

    let mut int_value = scaled as i64;
    let mut int_exp = SCALE_EXP;
    while int_exp < 0 && int_value % 10 == 0 {
        int_value /= 10;
        int_exp += 1;
    }
    (int_value > 0).then(|| QuantizedValue::from_parts(int_value, int_exp, 1))
}

fn qv_from_order_cache(qv: OrderQuantizedValue) -> QuantizedValue {
    QuantizedValue::from_parts(qv.tick_i64, qv.tick_exp, qv.count)
}

fn hyperliquid_env_f64(
    name: &'static str,
    default: f64,
    min: f64,
    max: f64,
) -> Result<f64, String> {
    let Some(raw) = std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return Ok(default);
    };
    let parsed = raw
        .parse::<f64>()
        .map_err(|err| format!("invalid {name}={raw:?}: {err}"))?;
    if !parsed.is_finite() || parsed < min || parsed > max {
        return Err(format!(
            "invalid {name}={parsed}; expected a finite value in [{min}, {max}]"
        ));
    }
    Ok(parsed)
}

fn hyperliquid_market_slippage_bps() -> Result<f64, String> {
    static VALUE: OnceLock<Result<f64, String>> = OnceLock::new();
    VALUE
        .get_or_init(|| {
            hyperliquid_env_f64(
                "HYPERLIQUID_MARKET_SLIPPAGE_BPS",
                HYPERLIQUID_DEFAULT_MARKET_SLIPPAGE_BPS,
                0.0,
                5_000.0,
            )
        })
        .clone()
}

fn hyperliquid_bbo_max_age_us() -> Result<i64, String> {
    static VALUE: OnceLock<Result<i64, String>> = OnceLock::new();
    VALUE
        .get_or_init(|| {
            let millis = hyperliquid_env_f64(
                "HYPERLIQUID_MARKET_BBO_MAX_AGE_MS",
                HYPERLIQUID_DEFAULT_BBO_MAX_AGE_MS as f64,
                1.0,
                60_000.0,
            )?;
            Ok((millis * 1_000.0).round() as i64)
        })
        .clone()
}

fn hyperliquid_market_protection_price(
    reference_price: f64,
    side: Side,
    slippage_bps: f64,
) -> Result<f64, String> {
    if !reference_price.is_finite() || reference_price <= 0.0 {
        return Err(format!(
            "invalid Hyperliquid BBO reference price {reference_price}"
        ));
    }
    let fraction = slippage_bps / 10_000.0;
    let price = match side {
        Side::Buy => reference_price * (1.0 + fraction),
        Side::Sell => reference_price * (1.0 - fraction),
    };
    if !price.is_finite() || price <= 0.0 {
        return Err(format!(
            "invalid Hyperliquid IOC protection price {price} from reference={reference_price} slippage_bps={slippage_bps}"
        ));
    }
    Ok(price)
}

fn hyperliquid_price_qv(
    order: &Order,
    resolved: ResolvedOrderQuantities,
) -> Result<QuantizedValue, String> {
    if order.order_type.is_limit() {
        return resolved.require_price_qv(order, "Hyperliquid");
    }
    if order.order_type != OrderType::Market {
        return Err(format!(
            "unsupported Hyperliquid order type: {:?}",
            order.order_type
        ));
    }
    if !MktChannel::is_initialized() {
        return Err(format!(
            "Hyperliquid market order requires initialized BBO cache: venue={:?} symbol={} client_order_id={}",
            order.venue, order.symbol, order.client_order_id
        ));
    }
    let quote = MktChannel::instance()
        .get_quote(&order.symbol, order.venue)
        .ok_or_else(|| {
            format!(
                "Hyperliquid market order has no valid BBO: venue={:?} symbol={} client_order_id={}",
                order.venue, order.symbol, order.client_order_id
            )
        })?;
    let now_us = get_timestamp_us();
    let max_age_us = hyperliquid_bbo_max_age_us()?;
    if quote.ts <= 0 || now_us.saturating_sub(quote.ts) > max_age_us {
        return Err(format!(
            "Hyperliquid market order BBO is stale: venue={:?} symbol={} quote_ts={} now_us={} max_age_us={}",
            order.venue, order.symbol, quote.ts, now_us, max_age_us
        ));
    }
    let reference_price = match order.side {
        Side::Buy => quote.ask,
        Side::Sell => quote.bid,
    };
    let price = hyperliquid_market_protection_price(
        reference_price,
        order.side,
        hyperliquid_market_slippage_bps()?,
    )?;
    quantize_order_decimal(price).ok_or_else(|| {
        format!(
            "failed to quantize Hyperliquid IOC protection price: price={price:.12} venue={:?} symbol={} client_order_id={}",
            order.venue, order.symbol, order.client_order_id
        )
    })
}

#[derive(Debug, Clone, Copy)]
struct ResolvedOrderQuantities {
    quantity_qv: Option<QuantizedValue>,
    price_qv: Option<QuantizedValue>,
}

impl ResolvedOrderQuantities {
    fn from_order(order: &Order) -> Self {
        Self {
            quantity_qv: order_quantity_qv(order),
            price_qv: order_price_qv(order),
        }
    }

    fn quantity_text(self) -> String {
        qv_text_or_zero(self.quantity_qv)
    }

    fn price_text(self) -> String {
        qv_text_or_zero(self.price_qv)
    }

    fn require_quantity_qv(
        self,
        order: &Order,
        venue_name: &str,
    ) -> Result<QuantizedValue, String> {
        self.quantity_qv.ok_or_else(|| {
            format!(
                "failed to quantize {venue_name} quantity: qty={:.12} symbol={} client_order_id={}",
                order.quantity, order.symbol, order.client_order_id
            )
        })
    }

    fn limit_price_qv_or_zero(
        self,
        order: &Order,
        venue_name: &str,
    ) -> Result<QuantizedValue, String> {
        if order.order_type.is_limit() {
            self.price_qv.ok_or_else(|| {
                format!(
                    "failed to quantize {venue_name} price: price={:.12} symbol={} client_order_id={}",
                    order.price, order.symbol, order.client_order_id
                )
            })
        } else {
            Ok(QuantizedValue::zero())
        }
    }

    fn require_price_qv(self, order: &Order, venue_name: &str) -> Result<QuantizedValue, String> {
        self.price_qv.ok_or_else(|| {
            format!(
                "failed to quantize {venue_name} protection price: price={:.12} order_type={:?} symbol={} client_order_id={}",
                order.price, order.order_type, order.symbol, order.client_order_id
            )
        })
    }
}

fn order_quantity_qv(order: &Order) -> Option<QuantizedValue> {
    order
        .quantity_qv
        .map(qv_from_order_cache)
        .or_else(|| quantize_order_decimal(order.quantity))
}

fn order_price_qv(order: &Order) -> Option<QuantizedValue> {
    order
        .price_qv
        .map(qv_from_order_cache)
        .or_else(|| quantize_order_decimal(order.price))
}

fn reducing_spot_buy_price_qv(
    order: &Order,
    resolved: ResolvedOrderQuantities,
) -> Result<QuantizedValue, String> {
    if order.reduce_only && order.order_type == OrderType::Market && order.side == Side::Buy {
        if let Some(price) = resolved.price_qv.filter(|price| price.get_val() > 0.0) {
            return Ok(price);
        }
        let quote = MktChannel::is_initialized()
            .then(|| MktChannel::instance().get_quote(&order.symbol, order.venue))
            .flatten()
            .filter(|quote| {
                let age = get_timestamp_us().saturating_sub(quote.ts);
                quote.ts > 0
                    && (0..=2_000_000).contains(&age)
                    && quote.ask.is_finite()
                    && quote.ask > 0.0
                    && quote.bid.is_finite()
                    && quote.bid > 0.0
                    && quote.ask >= quote.bid
            })
            .ok_or_else(|| {
                format!(
                    "reducing spot buy needs a fresh ask: venue={:?} symbol={}",
                    order.venue, order.symbol
                )
            })?;
        quantize_order_decimal(quote.ask).ok_or_else(|| {
            format!(
                "invalid reducing spot buy ask: venue={:?} symbol={}",
                order.venue, order.symbol
            )
        })
    } else {
        resolved.limit_price_qv_or_zero(order, order.venue.as_str())
    }
}

fn qv_text_or_zero(qv: Option<QuantizedValue>) -> String {
    qv.map(|qv| qv.decimal_string())
        .unwrap_or_else(|| "0".to_string())
}

#[derive(Debug, Clone, Copy)]
struct BinanceCashRoute {
    new_order: trade_engine::trade_request::TradeRequestType,
    cancel_order: trade_engine::trade_request::TradeRequestType,
    margin_business: bool,
    maker_only: bool,
    market_buy_uses_quote_qty: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BinanceCashTransportFlags {
    ws_response_full: bool,
    ws_um_response_result: bool,
    ws_margin_limit_maker: bool,
}

fn binance_cash_transport_flags(
    route: BinanceCashRoute,
    use_binance_ws_margin: bool,
) -> BinanceCashTransportFlags {
    BinanceCashTransportFlags {
        ws_response_full: use_binance_ws_margin,
        ws_um_response_result: false,
        ws_margin_limit_maker: route.maker_only,
    }
}

fn binance_cash_route(account_mode: BinanceAccountMode) -> Result<BinanceCashRoute, String> {
    if account_mode == BinanceAccountMode::Standard {
        return Ok(binance_cash_route_for(
            account_mode,
            ExecBackend::Native,
            RapidXCashBusinessType::Spot,
        ));
    }

    let backend = ExecBackend::for_exchange(Exchange::Binance).map_err(|err| err.to_string())?;
    let cash_business = if backend == ExecBackend::Ltp {
        rapidx_binance_cash_business_type().map_err(|err| err.to_string())?
    } else {
        RapidXCashBusinessType::Margin
    };
    Ok(binance_cash_route_for(account_mode, backend, cash_business))
}

fn binance_cash_route_for(
    account_mode: BinanceAccountMode,
    backend: ExecBackend,
    cash_business: RapidXCashBusinessType,
) -> BinanceCashRoute {
    use trade_engine::trade_request::TradeRequestType;

    if account_mode == BinanceAccountMode::Standard {
        BinanceCashRoute {
            new_order: TradeRequestType::BinanceWsNewMarginOrder,
            cancel_order: TradeRequestType::BinanceWsCancelMarginOrder,
            margin_business: false,
            maker_only: true,
            market_buy_uses_quote_qty: backend == ExecBackend::Ltp,
        }
    } else if backend == ExecBackend::Ltp && cash_business == RapidXCashBusinessType::Spot {
        BinanceCashRoute {
            new_order: TradeRequestType::BinanceLtpNewSpotOrder,
            cancel_order: TradeRequestType::BinanceLtpCancelSpotOrder,
            margin_business: false,
            maker_only: true,
            market_buy_uses_quote_qty: backend == ExecBackend::Ltp,
        }
    } else {
        BinanceCashRoute {
            new_order: TradeRequestType::BinanceNewMarginOrder,
            cancel_order: TradeRequestType::BinanceCancelMarginOrder,
            margin_business: true,
            maker_only: backend == ExecBackend::Ltp,
            market_buy_uses_quote_qty: backend == ExecBackend::Ltp,
        }
    }
}

fn prepare_binance_cash_order(
    order: &Order,
    resolved: ResolvedOrderQuantities,
    route: BinanceCashRoute,
    now_us: i64,
) -> Result<PreparedTradeRequest, String> {
    let quote = if route.market_buy_uses_quote_qty
        && order.order_type == OrderType::Market
        && order.side == Side::Buy
        && MktChannel::is_initialized()
    {
        let quote = MktChannel::instance().get_quote(&order.symbol, order.venue);
        let price_tick = crate::pre_trade::monitor_channel::MonitorChannel::instance()
            .try_venue_min_qty_table(order.venue)
            .and_then(|table| {
                table.price_tick(&quote_plan::order_align::min_qty_symbol_key(
                    order.venue,
                    &order.symbol,
                ))
            });
        quote
            .zip(price_tick)
            .map(|(quote, price_tick)| (quote.ask, quote.ts, price_tick))
    } else {
        None
    };
    prepare_binance_cash_order_with_quote(order, resolved, route, now_us, quote, false)
}

fn prepare_binance_cash_order_with_quote(
    order: &Order,
    resolved: ResolvedOrderQuantities,
    route: BinanceCashRoute,
    now_us: i64,
    ask_quote: Option<(f64, i64, f64)>,
    cash_only: bool,
) -> Result<PreparedTradeRequest, String> {
    let mut quantity_qv = resolved.require_quantity_qv(order, "binance")?;
    let mut quote_order_qty_qv = QuantizedValue::zero();
    if route.market_buy_uses_quote_qty
        && order.order_type == OrderType::Market
        && order.side == Side::Buy
    {
        let (ask, quote_ts, price_tick) = ask_quote.ok_or_else(|| {
            format!(
                "RapidX cash market buy requires BBO and Manager price tick: symbol={}",
                order.symbol
            )
        })?;
        const MAX_BBO_AGE_US: i64 = 2_000_000;
        if !ask.is_finite()
            || ask <= 0.0
            || quote_ts <= 0
            || now_us.saturating_sub(quote_ts) > MAX_BBO_AGE_US
            || quote_ts.saturating_sub(now_us) > MAX_BBO_AGE_US
        {
            return Err(format!(
                "RapidX cash market buy has invalid or stale BBO: symbol={}",
                order.symbol
            ));
        }
        // Keep the internal order/fill ledger in base quantity. Only the RapidX
        // cash MARKET BUY wire request uses quote currency; never inflate it.
        // RapidX also caps quoteOrderQty decimals at the symbol's price precision
        // (401122). The Manager price tick provides a conservative decimal scale.
        let price_scale = QuantizedValue::from_decimal(price_tick)
            .ok_or_else(|| format!("invalid RapidX cash price tick: symbol={}", order.symbol))?
            .get_tick_parts()
            .1
            .min(0);
        quote_order_qty_qv =
            QuantizedValue::encode_floor(quantity_qv.get_val() * ask, 10f64.powi(price_scale))
                .filter(|value| !value.is_zero())
                .ok_or_else(|| {
                    format!(
                        "invalid RapidX market buy notional: symbol={}",
                        order.symbol
                    )
                })?;
        quantity_qv = QuantizedValue::zero();
    }
    let flags = binance_cash_transport_flags(
        route,
        order.require_binance_account_mode() == BinanceAccountMode::Standard,
    );
    BinanceNewOrderParams::prepared_request_from_parts_with_quote_order_qty(
        route.new_order,
        now_us,
        order.client_order_id,
        &order.symbol,
        order.side,
        order.order_type,
        quantity_qv,
        resolved.limit_price_qv_or_zero(order, "binance")?,
        order.reduce_only,
        binance_cash_borrow(
            order,
            route,
            cash_only,
            super::binance_pm_buy_capacity::native_fr(),
        ),
        flags.ws_response_full,
        flags.ws_um_response_result,
        flags.ws_margin_limit_maker,
        quote_order_qty_qv,
    )
    .ok_or_else(|| "failed to build binance cash order params".to_string())
}

fn binance_cash_borrow(
    order: &Order,
    route: BinanceCashRoute,
    cash_only: bool,
    native_fr: bool,
) -> BinanceMarginBorrow {
    if cash_only || !route.margin_business || order.reduce_only {
        return BinanceMarginBorrow::None;
    }
    if native_fr
        && order.side == Side::Buy
        && order.symbol.ends_with("USDT")
        && order.timestamp.signal_kind == SignalType::ArbOpen as u8
    {
        BinanceMarginBorrow::KeepOnCancel
    } else {
        BinanceMarginBorrow::AutoBorrow
    }
}

fn check_binance_unified_margin_balance(
    order: &Order,
    resolved: ResolvedOrderQuantities,
) -> Result<(), String> {
    let (base_asset, quote_asset) = extract_assets_from_internal_symbol(&order.symbol);
    let (check_asset, required_amount) = match order.side {
        Side::Buy => (quote_asset, order.quantity * order.price),
        Side::Sell => (base_asset, order.quantity),
    };

    use crate::pre_trade::monitor_channel::MonitorChannel;
    let available_balance =
        MonitorChannel::instance().balance_position_for_venue(order.venue, check_asset);

    if available_balance < required_amount {
        let borrow_amount = required_amount - available_balance;
        if order.reduce_only {
            return Err(format!(
                "BinanceMargin order has insufficient balance: mode=UNIFIED asset={} required={:.8} available={:.8} borrow={:.8} symbol={} side={:?} reduce_only={} qty={} price={}",
                check_asset,
                required_amount,
                available_balance,
                borrow_amount,
                order.symbol,
                order.side,
                order.reduce_only,
                resolved.quantity_text(),
                resolved.price_text()
            ));
        }
        if !suppress_pre_submit_hot_path_logs() {
            warn!(
                "💰 余额不足将借币: 资产={} 需要={:.8} 可用={:.8} 需借={:.8} symbol={} side={:?} qty={} price={}",
                check_asset,
                required_amount,
                available_balance,
                borrow_amount,
                order.symbol,
                order.side,
                resolved.quantity_text(),
                resolved.price_text()
            );
        }
    } else if !suppress_pre_submit_hot_path_logs() {
        debug!(
            "✅ 余额充足: 资产={} 需要={:.8} 可用={:.8} symbol={} side={:?}",
            check_asset, required_amount, available_balance, order.symbol, order.side
        );
    }

    Ok(())
}

fn bybit_margin_should_use_leverage(reduce_only: bool) -> bool {
    !reduce_only
}

fn bybit_symbol_from_symbol(symbol: &str) -> String {
    normalize_symbol_for_internal(symbol)
}

fn okex_order_type_from_order_type(order_type: OrderType) -> Result<OkexOrderType, String> {
    match order_type {
        OrderType::Market => Ok(OkexOrderType::Market),
        OrderType::Limit => Ok(OkexOrderType::PostOnly),
        _ => Err(format!("unsupported okex order type: {:?}", order_type)),
    }
}

pub trait PreTradeOrderManagerRequestExt {
    fn build_unmatched_cancel_bytes(
        &self,
        venue: TradingVenue,
        symbol: &str,
        client_order_id: i64,
    ) -> Result<Bytes, String>;
    #[allow(clippy::too_many_arguments)]
    fn create_open_order_request_bytes(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: String,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, Bytes), String>;
    #[allow(clippy::too_many_arguments)]
    fn create_open_order_request_bytes_normalized_symbol(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: &str,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, Bytes), String>;
    #[allow(clippy::too_many_arguments)]
    fn create_open_order_request_prepared_normalized_symbol(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: &str,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        bitget_spot_order: bool,
        binance_cash_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, PreparedTradeRequest), String>;
}

impl PreTradeOrderManagerRequestExt for OrderManager {
    fn build_unmatched_cancel_bytes(
        &self,
        venue: TradingVenue,
        symbol: &str,
        client_order_id: i64,
    ) -> Result<Bytes, String> {
        if client_order_id <= 0 {
            return Err(format!(
                "invalid unmatched client_order_id for cancel: {}",
                client_order_id
            ));
        }

        match venue {
            TradingVenue::BinanceMargin => {
                let req_type = binance_cash_route(if self.binance_is_standard() {
                    BinanceAccountMode::Standard
                } else {
                    BinanceAccountMode::Unified
                })?
                .cancel_order;
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    client_order_id,
                    symbol,
                    client_order_id,
                )
                .ok_or_else(|| "failed to build binance margin cancel params".to_string())
            }
            TradingVenue::BinanceFutures => {
                let req_type = if self.binance_is_standard() {
                    trade_engine::trade_request::TradeRequestType::BinanceWsCancelUMOrder
                } else {
                    trade_engine::trade_request::TradeRequestType::BinanceCancelUMOrder
                };
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    client_order_id,
                    symbol,
                    client_order_id,
                )
                .ok_or_else(|| "failed to build binance um cancel params".to_string())
            }
            TradingVenue::BinanceCoinFutures => {
                let req_type = if self.binance_is_standard() {
                    trade_engine::trade_request::TradeRequestType::BinanceCancelCmOrder
                } else {
                    trade_engine::trade_request::TradeRequestType::BinancePmCancelCmOrder
                };
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    client_order_id,
                    &binance_coin_futures_symbol(symbol),
                    client_order_id,
                )
                .ok_or_else(|| "failed to build binance cm cancel params".to_string())
            }
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => {
                let req_type = match venue {
                    TradingVenue::HyperliquidMargin => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidCancelMarginOrder
                    }
                    TradingVenue::HyperliquidFutures => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidCancelUMOrder
                    }
                    _ => unreachable!(),
                };
                HyperliquidCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    client_order_id,
                    hyperliquid_account_hash_from_env()?,
                    symbol,
                )
                .ok_or_else(|| "failed to build Hyperliquid unmatched cancel params".to_string())
            }
            _ => Err(format!(
                "unmatched cancel fallback not supported for venue {:?}",
                venue
            )),
        }
    }

    fn create_open_order_request_bytes(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: String,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, Bytes), String> {
        let symbol = normalize_symbol_for_internal(&symbol);
        self.create_open_order_request_bytes_normalized_symbol(
            venue,
            client_order_id,
            order_type,
            &symbol,
            side,
            quantity,
            price,
            quantity_qv,
            price_qv,
            reduce_only,
            qty_multiplier,
            signal_t,
            signal_kind,
            mkt_t,
            pre_trade_recv_t,
            pre_trade_handle_t,
        )
    }

    fn create_open_order_request_bytes_normalized_symbol(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: &str,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, Bytes), String> {
        self.try_create_order_with_mut_normalized_symbol(
            venue,
            client_order_id,
            order_type,
            symbol,
            side,
            quantity,
            price,
            reduce_only,
            qty_multiplier,
            true,
            |order| {
                if let Some(quantity_qv) = quantity_qv {
                    order.set_quantity_qv(quantity_qv);
                }
                if let Some(price_qv) = price_qv {
                    order.set_price_qv(price_qv);
                }
                order.set_signal_meta(signal_t, signal_kind);
                if mkt_t > 0 {
                    order.set_mkt_time(mkt_t);
                }
                if pre_trade_recv_t > 0 || pre_trade_handle_t > 0 {
                    order.set_pre_trade_open_trace(pre_trade_recv_t, pre_trade_handle_t);
                }
                let exchange = order.venue.trade_engine_exchange();
                order
                    .get_order_request_bytes()
                    .map(|req_bin| (exchange, req_bin))
            },
        )
    }

    fn create_open_order_request_prepared_normalized_symbol(
        &mut self,
        venue: TradingVenue,
        client_order_id: i64,
        order_type: OrderType,
        symbol: &str,
        side: Side,
        quantity: f64,
        price: f64,
        quantity_qv: Option<OrderQuantizedValue>,
        price_qv: Option<OrderQuantizedValue>,
        reduce_only: bool,
        bitget_spot_order: bool,
        binance_cash_only: bool,
        qty_multiplier: f64,
        signal_t: i64,
        signal_kind: u8,
        mkt_t: i64,
        pre_trade_recv_t: i64,
        pre_trade_handle_t: i64,
    ) -> Result<(&'static str, PreparedTradeRequest), String> {
        self.try_create_order_with_mut_normalized_symbol(
            venue,
            client_order_id,
            order_type,
            symbol,
            side,
            quantity,
            price,
            reduce_only,
            qty_multiplier,
            true,
            |order| {
                order.set_bitget_spot_order(bitget_spot_order);
                if let Some(quantity_qv) = quantity_qv {
                    order.set_quantity_qv(quantity_qv);
                }
                if let Some(price_qv) = price_qv {
                    order.set_price_qv(price_qv);
                }
                order.set_signal_meta(signal_t, signal_kind);
                if mkt_t > 0 {
                    order.set_mkt_time(mkt_t);
                }
                if pre_trade_recv_t > 0 || pre_trade_handle_t > 0 {
                    order.set_pre_trade_open_trace(pre_trade_recv_t, pre_trade_handle_t);
                }
                let exchange = order.venue.trade_engine_exchange();
                let request = if binance_cash_only {
                    if order.venue != TradingVenue::BinanceMargin
                        || order.side != Side::Buy
                        || !order.order_type.is_limit()
                        || order.reduce_only
                    {
                        return Err(
                            "cash-only funding requires a native Binance PM opening limit buy"
                                .to_string(),
                        );
                    }
                    let route = binance_cash_route(order.require_binance_account_mode())?;
                    if !route.margin_business || route.maker_only {
                        return Err(
                            "cash-only funding requires the native Binance PM route".to_string()
                        );
                    }
                    prepare_binance_cash_order_with_quote(
                        order,
                        ResolvedOrderQuantities::from_order(order),
                        route,
                        get_timestamp_us(),
                        None,
                        true,
                    )
                } else {
                    order.get_order_request_prepared()
                }?;
                Ok((exchange, request))
            },
        )
    }
}

pub trait PreTradeOrderRequestExt {
    fn get_order_cancel_bytes(&self) -> Result<Bytes, String>;
    fn get_order_modify_bytes(&self, price_qv: QuantizedValue) -> Result<Bytes, String>;
    fn get_order_modify_to_best_price_bytes(&self) -> Result<Bytes, String>;
    fn get_order_request_bytes(&self) -> Result<Bytes, String>;
    fn get_order_request_prepared(&self) -> Result<PreparedTradeRequest, String>;
    fn get_cqg_new_order_prepared(
        &self,
        valid_until_us: i64,
    ) -> Result<PreparedTradeRequest, String>;
}

impl PreTradeOrderRequestExt for Order {
    fn get_cqg_new_order_prepared(
        &self,
        valid_until_us: i64,
    ) -> Result<PreparedTradeRequest, String> {
        super::cqg_routing::prepare_new_order(self, get_timestamp_us(), valid_until_us)
            .map_err(|error| format!("{error:#}"))
    }

    fn get_order_cancel_bytes(&self) -> Result<Bytes, String> {
        let now = get_timestamp_us();
        match self.venue {
            venue if venue.is_cqg() => super::cqg_routing::prepare_cancel(self, now)
                .map(|request| request.to_bytes())
                .map_err(|error| format!("{error:#}")),
            TradingVenue::BinanceMargin => {
                // 使用 origClientOrderId 以客户端订单ID撤单；当前未保存交易所 orderId
                let req_type =
                    binance_cash_route(self.require_binance_account_mode())?.cancel_order;
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    now,
                    self.client_order_id,
                    &self.symbol,
                    self.client_order_id,
                )
                .ok_or_else(|| "failed to build binance margin cancel params".to_string())
            }
            TradingVenue::BinanceFutures => {
                let req_type =
                    if self.require_binance_account_mode() == BinanceAccountMode::Standard {
                        trade_engine::trade_request::TradeRequestType::BinanceWsCancelUMOrder
                    } else {
                        trade_engine::trade_request::TradeRequestType::BinanceCancelUMOrder
                    };
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    now,
                    self.client_order_id,
                    &self.symbol,
                    self.client_order_id,
                )
                .ok_or_else(|| "failed to build binance um cancel params".to_string())
            }
            TradingVenue::BinanceCoinFutures => {
                let req_type = match self.require_binance_account_mode() {
                    BinanceAccountMode::Standard => {
                        trade_engine::trade_request::TradeRequestType::BinanceCancelCmOrder
                    }
                    BinanceAccountMode::Unified => {
                        trade_engine::trade_request::TradeRequestType::BinancePmCancelCmOrder
                    }
                };
                BinanceCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    now,
                    self.client_order_id,
                    &binance_coin_futures_symbol(&self.symbol),
                    self.client_order_id,
                )
                .ok_or_else(|| "failed to build binance cm cancel params".to_string())
            }
            TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
                let inst_id = okex_inst_id_from_symbol(&self.symbol, self.venue)?;
                // Use a distinct request id to avoid overwriting inflight mapping for the original order.
                let mut cancel_req_id = now;
                if cancel_req_id == self.client_order_id {
                    cancel_req_id = cancel_req_id.saturating_add(1);
                }
                let params = OkexCancelOrderParams {
                    ord_id: self.exchange_order_id.unwrap_or(0),
                    cl_ord_id: self.client_order_id,
                    inst_id,
                };
                let request = match self.venue {
                    TradingVenue::OkexMargin => {
                        OkexCancelOrderRequest::create_margin(now, cancel_req_id, params)
                    }
                    TradingVenue::OkexFutures => {
                        OkexCancelOrderRequest::create_um(now, cancel_req_id, params)
                    }
                    _ => None,
                }
                .ok_or_else(|| "failed to build okex cancel request".to_string())?;
                Ok(request.to_bytes())
            }
            TradingVenue::GateMargin => {
                let currency_pair = gate_currency_pair_from_symbol(&self.symbol);
                let order_id = self
                    .exchange_order_id
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| gate_text_from_client_order_id(self.client_order_id));
                GateCancelOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateUnifiedCancelOrder,
                    now,
                    self.client_order_id,
                    &currency_pair,
                    &order_id,
                )
                .ok_or_else(|| "failed to build gate unified cancel params".to_string())
            }
            TradingVenue::GateFutures => {
                let contract = gate_currency_pair_from_symbol(&self.symbol);
                let order_id = self
                    .exchange_order_id
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| gate_text_from_client_order_id(self.client_order_id));
                GateCancelOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateFuturesCancelOrder,
                    now,
                    self.client_order_id,
                    &contract,
                    &order_id,
                )
                .ok_or_else(|| "failed to build gate futures cancel params".to_string())
            }
            TradingVenue::BybitMargin | TradingVenue::BybitFutures => {
                let symbol = bybit_symbol_from_symbol(&self.symbol);
                let params = BybitCancelOrderParams {
                    symbol,
                    order_link_id: self.client_order_id,
                };
                let request = match self.venue {
                    TradingVenue::BybitMargin => {
                        BybitCancelOrderRequest::create_margin(now, self.client_order_id, params)
                    }
                    TradingVenue::BybitFutures => {
                        BybitCancelOrderRequest::create_um(now, self.client_order_id, params)
                    }
                    _ => None,
                }
                .ok_or_else(|| "failed to build bybit cancel request".to_string())?;
                Ok(request.to_bytes())
            }
            TradingVenue::BitgetMargin
            | TradingVenue::BitgetFutures
            | TradingVenue::BitgetCoinFutures => {
                let order_id = self
                    .exchange_order_id
                    .filter(|&id| id > 0)
                    .map(|id| id.to_string());
                let client_order_id = self.client_order_id.to_string();
                let coin_symbol = (self.venue == TradingVenue::BitgetCoinFutures)
                    .then(|| bitget_coin_futures_symbol(&self.symbol));
                let req_type = match self.venue {
                    TradingVenue::BitgetMargin => {
                        if self.bitget_spot_order {
                            trade_engine::trade_request::TradeRequestType::BitgetCancelSpotOrder
                        } else {
                            trade_engine::trade_request::TradeRequestType::BitgetCancelMarginOrder
                        }
                    }
                    TradingVenue::BitgetFutures => {
                        trade_engine::trade_request::TradeRequestType::BitgetCancelUMOrder
                    }
                    TradingVenue::BitgetCoinFutures => {
                        trade_engine::trade_request::TradeRequestType::BitgetCancelCoinFuturesOrder
                    }
                    _ => unreachable!(),
                };
                BitgetCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    now,
                    self.client_order_id,
                    order_id.as_deref(),
                    &client_order_id,
                    coin_symbol.as_deref(),
                )
                .ok_or_else(|| "failed to build bitget cancel params".to_string())
            }
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => {
                let req_type = match self.venue {
                    TradingVenue::HyperliquidMargin => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidCancelMarginOrder
                    }
                    TradingVenue::HyperliquidFutures => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidCancelUMOrder
                    }
                    _ => unreachable!(),
                };
                HyperliquidCancelOrderParams::request_bytes_from_parts(
                    req_type,
                    now,
                    self.client_order_id,
                    hyperliquid_account_hash_from_env()?,
                    &self.symbol,
                )
                .ok_or_else(|| "failed to build Hyperliquid cancel params".to_string())
            }
            _ => Err(format!("Unsupported trading venue: {:?}", self.venue)),
        }
    }

    fn get_order_modify_bytes(&self, price_qv: QuantizedValue) -> Result<Bytes, String> {
        if !self.order_type.is_limit() {
            return Err(format!(
                "order modify requires a limit order: venue={:?} order_type={:?}",
                self.venue, self.order_type
            ));
        }
        match self.venue {
            TradingVenue::BinanceFutures | TradingVenue::BinanceCoinFutures => {
                let quantity_qv = ResolvedOrderQuantities::from_order(self)
                    .require_quantity_qv(self, "binance modify")?;
                let req_type = match (self.venue, self.require_binance_account_mode()) {
                    (TradingVenue::BinanceCoinFutures, BinanceAccountMode::Standard) => {
                        trade_engine::trade_request::TradeRequestType::BinanceModifyCmOrder
                    }
                    (TradingVenue::BinanceCoinFutures, BinanceAccountMode::Unified) => {
                        trade_engine::trade_request::TradeRequestType::BinancePmModifyCmOrder
                    }
                    (_, BinanceAccountMode::Standard) => {
                        trade_engine::trade_request::TradeRequestType::BinanceWsModifyUMOrder
                    }
                    (_, BinanceAccountMode::Unified) => {
                        trade_engine::trade_request::TradeRequestType::BinanceModifyUMOrder
                    }
                };
                let symbol = if self.venue == TradingVenue::BinanceCoinFutures {
                    binance_coin_futures_symbol(&self.symbol)
                } else {
                    self.symbol.clone()
                };
                BinanceModifyOrderParams::with_price(
                    &symbol,
                    self.side,
                    quantity_qv,
                    price_qv,
                    self.exchange_order_id.unwrap_or(0),
                    self.client_order_id,
                    None,
                )
                .request_bytes(req_type, get_timestamp_us(), self.client_order_id)
                .ok_or_else(|| "failed to build Binance futures modify request".to_string())
            }
            TradingVenue::GateFutures | TradingVenue::BitgetFutures => {
                use trade_engine::trade_request::TradeRequestType;
                let (req, symbol) = if self.venue == TradingVenue::GateFutures {
                    (
                        TradeRequestType::GateFuturesModifyOrder,
                        gate_currency_pair_from_symbol(&self.symbol),
                    )
                } else {
                    (
                        TradeRequestType::BitgetModifyUMOrder,
                        self.symbol.to_ascii_uppercase(),
                    )
                };
                FuturesReprice {
                    symbol: &symbol,
                    order_id: self.exchange_order_id.unwrap_or_default(),
                    price: price_qv,
                }
                .request_bytes(req, get_timestamp_us(), self.client_order_id)
                .ok_or_else(|| {
                    format!(
                        "invalid {:?} futures amend price, symbol or order ID",
                        self.venue
                    )
                })
            }
            TradingVenue::OkexFutures => OkexModifyOrderRequest::create_um(
                get_timestamp_us(),
                self.client_order_id,
                OkexModifyOrderParams {
                    ord_id: self.exchange_order_id.unwrap_or(0),
                    cl_ord_id: self.client_order_id,
                    new_price_qv: price_qv,
                    inst_id: okex_inst_id_from_symbol(&self.symbol, self.venue)?,
                },
            )
            .map(|request| request.to_bytes())
            .ok_or_else(|| "failed to build OKX futures modify request".to_string()),
            _ => Err(format!(
                "order modify unsupported for venue {:?}",
                self.venue
            )),
        }
    }

    fn get_order_modify_to_best_price_bytes(&self) -> Result<Bytes, String> {
        if self.venue != TradingVenue::BinanceFutures || !self.order_type.is_limit() {
            return Err(format!(
                "Binance UM best-price modify requires a BinanceFutures limit order: venue={:?} order_type={:?}",
                self.venue, self.order_type
            ));
        }
        let quantity_qv = ResolvedOrderQuantities::from_order(self)
            .require_quantity_qv(self, "binance best-price modify")?;
        let req_type = match self.require_binance_account_mode() {
            BinanceAccountMode::Standard => {
                trade_engine::trade_request::TradeRequestType::BinanceWsModifyUMOrder
            }
            BinanceAccountMode::Unified => {
                trade_engine::trade_request::TradeRequestType::BinanceModifyUMOrder
            }
        };
        BinanceModifyOrderParams::best_price_request_bytes_from_parts(
            req_type,
            get_timestamp_us(),
            self.client_order_id,
            &self.symbol,
            self.side,
            quantity_qv,
            self.exchange_order_id.unwrap_or(0),
            self.client_order_id,
            None,
        )
        .ok_or_else(|| "failed to build Binance UM best-price modify request".to_string())
    }

    fn get_order_request_bytes(&self) -> Result<Bytes, String> {
        if self.order_type.is_limit() && self.price <= 0.0 {
            return Err(format!(
                "invalid limit price: price={:.8} order_type={:?} symbol={} client_order_id={}",
                self.price, self.order_type, self.symbol, self.client_order_id
            ));
        }
        let resolved = ResolvedOrderQuantities::from_order(self);

        match self.venue {
            //币安的杠杆账户下单
            TradingVenue::BinanceMargin => {
                let account_mode = self.require_binance_account_mode();
                let use_binance_ws_margin = account_mode == BinanceAccountMode::Standard;
                let cash_route = binance_cash_route(account_mode)?;
                let local_create_ts = get_timestamp_us();
                if !use_binance_ws_margin {
                    check_binance_unified_margin_balance(self, resolved)?;
                }
                prepare_binance_cash_order(self, resolved, cash_route, local_create_ts)
                    .map(|request| request.to_bytes())
            }
            TradingVenue::BinanceFutures => {
                let use_binance_ws_um =
                    self.require_binance_account_mode() == BinanceAccountMode::Standard;
                let local_create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "binance")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "binance")?;
                if !suppress_pre_submit_hot_path_logs() {
                    debug!(
                        "OrderManager: venue={:?} client_order_id={} symbol={} side={:?} type={:?} reduce_only={} typed_params=binance_new_order",
                        self.venue,
                        self.client_order_id,
                        self.symbol,
                        self.side,
                        self.order_type,
                        self.reduce_only
                    );
                }
                let req_type = if use_binance_ws_um {
                    trade_engine::trade_request::TradeRequestType::BinanceWsNewUMOrder
                } else {
                    trade_engine::trade_request::TradeRequestType::BinanceNewUMOrder
                };
                BinanceNewOrderParams::request_bytes_from_parts(
                    req_type,
                    local_create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    BinanceMarginBorrow::None,
                    false,
                    use_binance_ws_um,
                    false,
                )
                .ok_or_else(|| "failed to build binance um order params".to_string())
            }
            TradingVenue::BinanceCoinFutures => {
                let req_type = match self.require_binance_account_mode() {
                    BinanceAccountMode::Standard => {
                        trade_engine::trade_request::TradeRequestType::BinanceNewCmOrder
                    }
                    BinanceAccountMode::Unified => {
                        trade_engine::trade_request::TradeRequestType::BinancePmNewCmOrder
                    }
                };
                let quantity_qv = resolved.require_quantity_qv(self, "binance cm")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "binance cm")?;
                BinanceNewOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    self.client_order_id,
                    &binance_coin_futures_symbol(&self.symbol),
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    BinanceMarginBorrow::None,
                    false,
                    false,
                    false,
                )
                .ok_or_else(|| "failed to build binance cm order params".to_string())
            }
            TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
                let create_ts = get_timestamp_us();
                let inst_id = okex_inst_id_from_symbol(&self.symbol, self.venue)?;
                let okex_order_type = okex_order_type_from_order_type(self.order_type)?;
                let quantity_qv = resolved.require_quantity_qv(self, "okex")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "okex")?;

                let params = OkexNewOrderParams {
                    side: self.side,
                    order_type: okex_order_type,
                    quantity_qv,
                    price_qv,
                    symbol: inst_id,
                    reduce_only: self.reduce_only,
                    client_order_id: self.client_order_id,
                };

                let request = match self.venue {
                    TradingVenue::OkexMargin => {
                        OkexNewOrderRequest::create_margin(create_ts, self.client_order_id, params)
                    }
                    TradingVenue::OkexFutures => {
                        OkexNewOrderRequest::create_um(create_ts, self.client_order_id, params)
                    }
                    _ => None,
                }
                .ok_or_else(|| "failed to build okex new order request".to_string())?;
                Ok(request.to_bytes())
            }
            TradingVenue::GateMargin => {
                let create_ts = get_timestamp_us();
                let currency_pair = gate_currency_pair_from_symbol(&self.symbol);
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported gate order type: {:?}",
                        self.order_type
                    ));
                }
                let quantity_qv = resolved.require_quantity_qv(self, "gate")?;
                let price_qv = reducing_spot_buy_price_qv(self, resolved)?;
                GateNewOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateUnifiedNewOrder,
                    create_ts,
                    self.client_order_id,
                    &currency_pair,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    // 仅 unified/cross-margin 买入单可能触发本单借款；成交所得用于偿还本单借入。
                    self.side == Side::Buy,
                )
                .ok_or_else(|| "failed to build gate unified order params".to_string())
            }
            TradingVenue::GateFutures => {
                let create_ts = get_timestamp_us();
                let contract = gate_currency_pair_from_symbol(&self.symbol);
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported gate order type: {:?}",
                        self.order_type
                    ));
                }
                let quantity_qv = resolved.require_quantity_qv(self, "gate")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "gate")?;
                GateNewOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateFuturesNewOrder,
                    create_ts,
                    self.client_order_id,
                    &contract,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    false,
                )
                .ok_or_else(|| "failed to build gate futures order params".to_string())
            }
            TradingVenue::BybitMargin | TradingVenue::BybitFutures => {
                let create_ts = get_timestamp_us();
                let symbol = bybit_symbol_from_symbol(&self.symbol);
                let quantity_qv = resolved.require_quantity_qv(self, "bybit")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bybit")?;
                let params = BybitNewOrderParams {
                    side: self.side,
                    order_type: self.order_type,
                    reduce_only: self.reduce_only,
                    is_leverage: matches!(self.venue, TradingVenue::BybitMargin)
                        && bybit_margin_should_use_leverage(self.reduce_only),
                    quantity_qv,
                    price_qv,
                    symbol,
                };
                match self.venue {
                    TradingVenue::BybitMargin => BybitNewOrderRequest::margin_order_bytes(
                        create_ts,
                        self.client_order_id,
                        &params,
                    ),
                    TradingVenue::BybitFutures => BybitNewOrderRequest::um_order_bytes(
                        create_ts,
                        self.client_order_id,
                        &params,
                    ),
                    _ => None,
                }
                .ok_or_else(|| "failed to build bybit new order request".to_string())
            }
            TradingVenue::BitgetMargin => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bitget")?;
                let price_qv = if self.bitget_spot_order {
                    reducing_spot_buy_price_qv(self, resolved)?
                } else {
                    resolved.limit_price_qv_or_zero(self, "bitget")?
                };
                BitgetNewOrderParams::request_bytes_from_parts(
                    if self.bitget_spot_order {
                        trade_engine::trade_request::TradeRequestType::BitgetNewSpotOrder
                    } else {
                        trade_engine::trade_request::TradeRequestType::BitgetNewMarginOrder
                    },
                    create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget margin order params".to_string())
            }
            TradingVenue::BitgetFutures => {
                let create_ts = get_timestamp_us();
                // trade_engine precheck 强制 Bitget UTA futures 为 one_way_mode。
                // one-way 模式下开/平仓由 side + reduceOnly 表达，不传 hedge-mode 的 posSide。
                let quantity_qv = resolved.require_quantity_qv(self, "bitget")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bitget")?;
                BitgetNewOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::BitgetNewUMOrder,
                    create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget um order params".to_string())
            }
            TradingVenue::BitgetCoinFutures => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bitget coin futures")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bitget coin futures")?;
                let symbol = bitget_coin_futures_symbol(&self.symbol);
                BitgetNewOrderParams::request_bytes_from_parts(
                    trade_engine::trade_request::TradeRequestType::BitgetNewCoinFuturesOrder,
                    create_ts,
                    self.client_order_id,
                    &symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget coin futures order params".to_string())
            }
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => {
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported Hyperliquid order type: {:?}",
                        self.order_type
                    ));
                }
                let req_type = match self.venue {
                    TradingVenue::HyperliquidMargin => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidNewMarginOrder
                    }
                    TradingVenue::HyperliquidFutures => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidNewUMOrder
                    }
                    _ => unreachable!(),
                };
                let quantity_qv = resolved.require_quantity_qv(self, "Hyperliquid")?;
                let price_qv = hyperliquid_price_qv(self, resolved)?;
                HyperliquidNewOrderParams::request_bytes_from_parts(
                    req_type,
                    get_timestamp_us(),
                    self.client_order_id,
                    hyperliquid_account_hash_from_env()?,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build Hyperliquid order params".to_string())
            }
            //之后在这支持别的类型下单，根据资产类型决定下单的request，统一序列化为bytes
            _ => Err(format!("Unsupported trading venue: {:?}", self.venue)),
        }
    }

    fn get_order_request_prepared(&self) -> Result<PreparedTradeRequest, String> {
        if self.order_type.is_limit() && self.price <= 0.0 {
            return Err(format!(
                "invalid limit price: price={:.8} order_type={:?} symbol={} client_order_id={}",
                self.price, self.order_type, self.symbol, self.client_order_id
            ));
        }
        let resolved = ResolvedOrderQuantities::from_order(self);

        match self.venue {
            TradingVenue::BinanceMargin => {
                let account_mode = self.require_binance_account_mode();
                let use_binance_ws_margin = account_mode == BinanceAccountMode::Standard;
                let cash_route = binance_cash_route(account_mode)?;
                let local_create_ts = get_timestamp_us();
                if !use_binance_ws_margin {
                    check_binance_unified_margin_balance(self, resolved)?;
                }
                prepare_binance_cash_order(self, resolved, cash_route, local_create_ts)
            }
            TradingVenue::BinanceFutures => {
                let use_binance_ws_um =
                    self.require_binance_account_mode() == BinanceAccountMode::Standard;
                let local_create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "binance")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "binance")?;
                if !suppress_pre_submit_hot_path_logs() {
                    debug!(
                        "OrderManager: venue={:?} client_order_id={} symbol={} side={:?} type={:?} reduce_only={} typed_params=binance_new_order",
                        self.venue,
                        self.client_order_id,
                        self.symbol,
                        self.side,
                        self.order_type,
                        self.reduce_only
                    );
                }
                let req_type = if use_binance_ws_um {
                    trade_engine::trade_request::TradeRequestType::BinanceWsNewUMOrder
                } else {
                    trade_engine::trade_request::TradeRequestType::BinanceNewUMOrder
                };
                BinanceNewOrderParams::prepared_request_from_parts(
                    req_type,
                    local_create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    BinanceMarginBorrow::None,
                    false,
                    use_binance_ws_um,
                    false,
                )
                .ok_or_else(|| "failed to build binance um order params".to_string())
            }
            TradingVenue::BinanceCoinFutures => {
                let req_type = match self.require_binance_account_mode() {
                    BinanceAccountMode::Standard => {
                        trade_engine::trade_request::TradeRequestType::BinanceNewCmOrder
                    }
                    BinanceAccountMode::Unified => {
                        trade_engine::trade_request::TradeRequestType::BinancePmNewCmOrder
                    }
                };
                let quantity_qv = resolved.require_quantity_qv(self, "binance cm")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "binance cm")?;
                BinanceNewOrderParams::prepared_request_from_parts(
                    req_type,
                    get_timestamp_us(),
                    self.client_order_id,
                    &binance_coin_futures_symbol(&self.symbol),
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    BinanceMarginBorrow::None,
                    false,
                    false,
                    false,
                )
                .ok_or_else(|| "failed to build binance cm order params".to_string())
            }
            TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
                let create_ts = get_timestamp_us();
                let inst_id = okex_inst_id_from_symbol(&self.symbol, self.venue)?;
                let okex_order_type = okex_order_type_from_order_type(self.order_type)?;
                let quantity_qv = resolved.require_quantity_qv(self, "okex")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "okex")?;

                let params = OkexNewOrderParams {
                    side: self.side,
                    order_type: okex_order_type,
                    quantity_qv,
                    price_qv,
                    symbol: inst_id,
                    reduce_only: self.reduce_only,
                    client_order_id: self.client_order_id,
                };

                match self.venue {
                    TradingVenue::OkexMargin => OkexNewOrderRequest::prepared_margin(
                        create_ts,
                        self.client_order_id,
                        params,
                    ),
                    TradingVenue::OkexFutures => {
                        OkexNewOrderRequest::prepared_um(create_ts, self.client_order_id, params)
                    }
                    _ => None,
                }
                .ok_or_else(|| "failed to build okex new order request".to_string())
            }
            TradingVenue::GateMargin => {
                let create_ts = get_timestamp_us();
                let currency_pair = gate_currency_pair_from_symbol(&self.symbol);
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported gate order type: {:?}",
                        self.order_type
                    ));
                }
                let quantity_qv = resolved.require_quantity_qv(self, "gate")?;
                let price_qv = reducing_spot_buy_price_qv(self, resolved)?;
                GateNewOrderParams::prepared_request_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateUnifiedNewOrder,
                    create_ts,
                    self.client_order_id,
                    &currency_pair,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    self.side == Side::Buy,
                )
                .ok_or_else(|| "failed to build gate unified order params".to_string())
            }
            TradingVenue::GateFutures => {
                let create_ts = get_timestamp_us();
                let contract = gate_currency_pair_from_symbol(&self.symbol);
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported gate order type: {:?}",
                        self.order_type
                    ));
                }
                let quantity_qv = resolved.require_quantity_qv(self, "gate")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "gate")?;
                GateNewOrderParams::prepared_request_from_parts(
                    trade_engine::trade_request::TradeRequestType::GateFuturesNewOrder,
                    create_ts,
                    self.client_order_id,
                    &contract,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                    false,
                )
                .ok_or_else(|| "failed to build gate futures order params".to_string())
            }
            TradingVenue::BitgetMargin => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bitget")?;
                let price_qv = if self.bitget_spot_order {
                    reducing_spot_buy_price_qv(self, resolved)?
                } else {
                    resolved.limit_price_qv_or_zero(self, "bitget")?
                };
                BitgetNewOrderParams::prepared_request_from_parts(
                    if self.bitget_spot_order {
                        trade_engine::trade_request::TradeRequestType::BitgetNewSpotOrder
                    } else {
                        trade_engine::trade_request::TradeRequestType::BitgetNewMarginOrder
                    },
                    create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget margin order params".to_string())
            }
            TradingVenue::BitgetFutures => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bitget")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bitget")?;
                BitgetNewOrderParams::prepared_request_from_parts(
                    trade_engine::trade_request::TradeRequestType::BitgetNewUMOrder,
                    create_ts,
                    self.client_order_id,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget um order params".to_string())
            }
            TradingVenue::BitgetCoinFutures => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bitget coin futures")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bitget coin futures")?;
                let symbol = bitget_coin_futures_symbol(&self.symbol);
                BitgetNewOrderParams::prepared_request_from_parts(
                    trade_engine::trade_request::TradeRequestType::BitgetNewCoinFuturesOrder,
                    create_ts,
                    self.client_order_id,
                    &symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build bitget coin futures order params".to_string())
            }
            TradingVenue::BybitMargin | TradingVenue::BybitFutures => {
                let create_ts = get_timestamp_us();
                let quantity_qv = resolved.require_quantity_qv(self, "bybit")?;
                let price_qv = resolved.limit_price_qv_or_zero(self, "bybit")?;
                let symbol = bybit_symbol_from_symbol(&self.symbol);
                let params = BybitNewOrderParams {
                    side: self.side,
                    order_type: self.order_type,
                    reduce_only: self.reduce_only,
                    is_leverage: matches!(self.venue, TradingVenue::BybitMargin)
                        && bybit_margin_should_use_leverage(self.reduce_only),
                    quantity_qv,
                    price_qv,
                    symbol,
                };
                match self.venue {
                    TradingVenue::BybitMargin => BybitNewOrderRequest::prepared_margin_order(
                        create_ts,
                        self.client_order_id,
                        &params,
                    ),
                    TradingVenue::BybitFutures => BybitNewOrderRequest::prepared_um_order(
                        create_ts,
                        self.client_order_id,
                        &params,
                    ),
                    _ => None,
                }
                .ok_or_else(|| "failed to build bybit new order request".to_string())
            }
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => {
                if !matches!(self.order_type, OrderType::Limit | OrderType::Market) {
                    return Err(format!(
                        "unsupported Hyperliquid order type: {:?}",
                        self.order_type
                    ));
                }
                let req_type = match self.venue {
                    TradingVenue::HyperliquidMargin => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidNewMarginOrder
                    }
                    TradingVenue::HyperliquidFutures => {
                        trade_engine::trade_request::TradeRequestType::HyperliquidNewUMOrder
                    }
                    _ => unreachable!(),
                };
                let quantity_qv = resolved.require_quantity_qv(self, "Hyperliquid")?;
                let price_qv = hyperliquid_price_qv(self, resolved)?;
                HyperliquidNewOrderParams::prepared_request_from_parts(
                    req_type,
                    get_timestamp_us(),
                    self.client_order_id,
                    hyperliquid_account_hash_from_env()?,
                    &self.symbol,
                    self.side,
                    self.order_type,
                    quantity_qv,
                    price_qv,
                    self.reduce_only,
                )
                .ok_or_else(|| "failed to build Hyperliquid order params".to_string())
            }
            _ => Err(format!(
                "prepared order request unsupported for venue {:?}",
                self.venue
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        binance_cash_borrow, binance_cash_route_for, binance_cash_transport_flags,
        bybit_margin_should_use_leverage, hyperliquid_market_protection_price,
        prepare_binance_cash_order_with_quote, BybitNewOrderRequest, Order, OrderExecutionStatus,
        OrderManager, OrderQuantizedValue, OrderStatus, OrderType, PreTradeOrderManagerRequestExt,
        PreTradeOrderRequestExt, ResolvedOrderQuantities, Side, TradeUpdateSkipReason,
    };
    use mkt_parsers::msg::hyperliquid_account_msg::hyperliquid_account_identity_hash;
    use order_common::{BinanceAccountMode, TradingVenue};
    use runtime_common::execution_backend::{ExecBackend, RapidXCashBusinessType};
    use serde_json::Value;
    use signal_common::tick_math::QuantizedValue;
    use signal_common::trade_signal::SignalType;
    use symbol_utils::symbol_util::extract_assets_from_internal_symbol;
    use trade_engine::okex::OkexModifyOrderParams;
    use trade_engine::trade_request::{
        BinanceMarginBorrow, BinanceModifyOrderParams, BinancePriceMatch, TradeRequestMsg,
        TradeRequestType,
    };
    use trade_engine::{bitget_ws, gate_ws};

    fn extract_request_json(bytes: &[u8]) -> Value {
        let msg = TradeRequestMsg::parse(bytes).expect("trade request should parse");
        match msg.req_type {
            TradeRequestType::GateUnifiedNewOrder
            | TradeRequestType::GateFuturesNewOrder
            | TradeRequestType::GateUnifiedCancelOrder
            | TradeRequestType::GateFuturesCancelOrder => {
                let payload =
                    gate_ws::build_api_payload(&msg, 999).expect("gate ws payload should build");
                let payload: Value =
                    serde_json::from_str(&payload).expect("gate ws payload should be json");
                payload["payload"]["req_param"].clone()
            }
            TradeRequestType::BitgetNewMarginOrder
            | TradeRequestType::BitgetNewUMOrder
            | TradeRequestType::BitgetNewSpotOrder
            | TradeRequestType::BitgetCancelMarginOrder
            | TradeRequestType::BitgetCancelUMOrder
            | TradeRequestType::BitgetCancelSpotOrder
            | TradeRequestType::BitgetNewCoinFuturesOrder
            | TradeRequestType::BitgetCancelCoinFuturesOrder => {
                let payload = bitget_ws::build_order_payload(&msg, 999)
                    .expect("bitget ws payload should build");
                let payload: Value =
                    serde_json::from_str(&payload).expect("bitget ws payload should be json");
                payload["args"][0].clone()
            }
            _ => serde_json::from_slice(&msg.params).expect("request params should be valid json"),
        }
    }

    fn extract_bitget_ws_payload_json(bytes: &[u8]) -> Value {
        let msg = TradeRequestMsg::parse(bytes).expect("trade request should parse");
        let payload =
            bitget_ws::build_order_payload(&msg, 999).expect("bitget ws payload should build");
        serde_json::from_str(&payload).expect("bitget ws payload should be json")
    }

    #[test]
    fn binance_pm_fr_keeps_borrowed_usdt_on_open_cancel() {
        let route = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Native,
            RapidXCashBusinessType::Margin,
        );
        let mut order = Order::new(
            TradingVenue::BinanceMargin,
            42,
            OrderType::Limit,
            "XRPUSDT".into(),
            Side::Buy,
            100.0,
            1.0,
            false,
            1.0,
            Some(BinanceAccountMode::Unified),
            true,
        );
        order.set_signal_meta(100, SignalType::ArbOpen as u8);
        assert_eq!(
            binance_cash_borrow(&order, route, false, true),
            BinanceMarginBorrow::KeepOnCancel
        );
        assert_eq!(
            binance_cash_borrow(&order, route, false, false),
            BinanceMarginBorrow::AutoBorrow
        );
        assert_eq!(
            binance_cash_borrow(&order, route, true, true),
            BinanceMarginBorrow::None
        );

        let standard_route = binance_cash_route_for(
            BinanceAccountMode::Standard,
            ExecBackend::Native,
            RapidXCashBusinessType::Spot,
        );
        assert_eq!(
            binance_cash_borrow(&order, standard_route, false, true),
            BinanceMarginBorrow::None
        );

        for (side, symbol, signal, expected) in [
            (
                Side::Sell,
                "XRPUSDT",
                SignalType::ArbOpen,
                BinanceMarginBorrow::AutoBorrow,
            ),
            (
                Side::Buy,
                "ETHBTC",
                SignalType::ArbOpen,
                BinanceMarginBorrow::AutoBorrow,
            ),
            (
                Side::Buy,
                "XRPUSDT",
                SignalType::ArbClose,
                BinanceMarginBorrow::AutoBorrow,
            ),
        ] {
            order.side = side;
            order.symbol = symbol.into();
            order.set_signal_meta(100, signal as u8);
            assert_eq!(binance_cash_borrow(&order, route, false, true), expected);
        }

        order.reduce_only = true;
        assert_eq!(
            binance_cash_borrow(&order, route, false, true),
            BinanceMarginBorrow::None
        );
    }

    #[test]
    fn binance_pm_cash_only_limit_buy_keeps_papi_route_and_disables_auto_borrow() {
        let route = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Native,
            RapidXCashBusinessType::Margin,
        );
        let order = Order::new(
            TradingVenue::BinanceMargin,
            42,
            OrderType::Limit,
            "XRPUSDT".into(),
            Side::Buy,
            97.8,
            1.0,
            false,
            1.0,
            Some(BinanceAccountMode::Unified),
            true,
        );
        let request = prepare_binance_cash_order_with_quote(
            &order,
            ResolvedOrderQuantities::from_order(&order),
            route,
            10_000_000,
            None,
            true,
        )
        .unwrap();
        let params =
            trade_engine::trade_request::BinanceNewOrderParams::from_bytes(request.params_slice())
                .unwrap();
        assert_eq!(request.req_type(), TradeRequestType::BinanceNewMarginOrder);
        assert_eq!(params.quantity_qv.decimal_string(), "97.8");
        assert!(!params.margin_borrow.auto_borrows());
        assert!(!params.reduce_only);
    }

    #[test]
    fn hyperliquid_market_protection_is_side_aware() {
        assert_eq!(
            hyperliquid_market_protection_price(100.0, Side::Buy, 500.0).unwrap(),
            105.0
        );
        assert_eq!(
            hyperliquid_market_protection_price(100.0, Side::Sell, 500.0).unwrap(),
            95.0
        );
        assert!(hyperliquid_market_protection_price(0.0, Side::Buy, 500.0).is_err());
    }

    #[test]
    fn hyperliquid_unmatched_cancel_uses_cloid_params() {
        let account = "0x1111111111111111111111111111111111111111";
        std::env::set_var("HYPERLIQUID_ACCOUNT_ADDRESS", account);
        std::env::set_var("HYPERLIQUID_TESTNET", "0");
        let manager = OrderManager::new(None);
        let bytes = manager
            .build_unmatched_cancel_bytes(TradingVenue::HyperliquidFutures, "BTCUSDT", 7_654_321)
            .unwrap();
        let request = TradeRequestMsg::parse(bytes.as_ref()).unwrap();
        assert_eq!(request.req_type, TradeRequestType::HyperliquidCancelUMOrder);
        let params =
            trade_engine::trade_request::HyperliquidCancelOrderParams::from_bytes(&request.params)
                .unwrap();
        assert_eq!(
            params.account_hash,
            hyperliquid_account_identity_hash(account, false).unwrap()
        );
        assert_eq!(params.symbol, "BTCUSDT");
        assert_eq!(request.client_order_id, 7_654_321);
    }

    #[test]
    fn binance_best_price_modify_uses_queue_and_account_mode_transport() {
        for (account_mode, expected_type) in [
            (
                BinanceAccountMode::Standard,
                TradeRequestType::BinanceWsModifyUMOrder,
            ),
            (
                BinanceAccountMode::Unified,
                TradeRequestType::BinanceModifyUMOrder,
            ),
        ] {
            let mut order = Order::new(
                TradingVenue::BinanceFutures,
                42,
                OrderType::Limit,
                "BTCUSDT".to_string(),
                Side::Buy,
                0.25,
                65000.0,
                false,
                1.0,
                Some(account_mode),
                true,
            );
            order.set_exchange_order_id(9988);
            let bytes = order.get_order_modify_to_best_price_bytes().unwrap();
            let request = TradeRequestMsg::parse(&bytes).unwrap();
            let params = BinanceModifyOrderParams::from_bytes(&request.params).unwrap();

            assert_eq!(request.req_type, expected_type);
            assert_eq!(params.price_match, BinancePriceMatch::Queue);
            assert!(params.price_qv.is_zero());
            assert_eq!(params.order_id, 9988);
            assert_eq!(params.orig_client_order_id, 42);
        }
    }

    #[test]
    fn coin_modify_preserves_contract_quantity_and_wire_symbol() {
        for (mode, kind) in [
            (
                BinanceAccountMode::Standard,
                TradeRequestType::BinanceModifyCmOrder,
            ),
            (
                BinanceAccountMode::Unified,
                TradeRequestType::BinancePmModifyCmOrder,
            ),
        ] {
            let mut order = Order::new(
                TradingVenue::BinanceCoinFutures,
                42,
                OrderType::Limit,
                "BTCUSD".to_string(),
                Side::Sell,
                5.0,
                50000.0,
                false,
                100.0 / 50000.0,
                Some(mode),
                true,
            );
            order.set_exchange_order_id(9988);
            let price = QuantizedValue::from_decimal(50001.5).unwrap();
            let bytes = order.get_order_modify_bytes(price).unwrap();
            let request = TradeRequestMsg::parse(&bytes).unwrap();
            let params = BinanceModifyOrderParams::from_bytes(&request.params).unwrap();
            assert_eq!(request.req_type, kind);
            assert_eq!(params.symbol, "BTCUSD_PERP");
            assert_eq!(
                params.quantity_qv,
                QuantizedValue::from_decimal(5.0).unwrap()
            );
            assert_eq!(params.price_qv, price);
            assert_eq!(params.order_id, 9988);
            assert_eq!(params.orig_client_order_id, 42);
        }
    }

    #[test]
    fn binance_explicit_modify_uses_supplied_quantized_price() {
        let order = Order::new(
            TradingVenue::BinanceFutures,
            42,
            OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Sell,
            0.25,
            65000.0,
            false,
            1.0,
            Some(BinanceAccountMode::Standard),
            true,
        );
        let price_qv = QuantizedValue::from_decimal(65001.5).unwrap();
        let bytes = order.get_order_modify_bytes(price_qv).unwrap();
        let request = TradeRequestMsg::parse(&bytes).unwrap();
        let params = BinanceModifyOrderParams::from_bytes(&request.params).unwrap();

        assert_eq!(params.price_match, BinancePriceMatch::None);
        assert_eq!(params.price_qv, price_qv);
    }

    #[test]
    fn fair_cross_small_venue_amend_is_price_only() {
        for venue in [TradingVenue::GateFutures, TradingVenue::BitgetFutures] {
            let mut order = Order::new(
                venue,
                42,
                OrderType::Limit,
                "BTCUSDT".into(),
                Side::Buy,
                2.,
                65000.,
                false,
                1.,
                None,
                true,
            );
            let price = QuantizedValue::from_decimal(65001.5).unwrap();
            let initial = order.get_order_modify_bytes(price);
            if venue == TradingVenue::GateFutures {
                assert!(initial.is_err());
            } else {
                let msg = TradeRequestMsg::parse(&initial.unwrap()).unwrap();
                let raw = trade_engine::bitget_ws::build_order_payload(&msg, 71).unwrap();
                let body: serde_json::Value = serde_json::from_str(&raw).unwrap();
                assert_eq!(body["args"][0]["clientOid"], "42");
                assert_eq!(body["args"][0]["symbol"], "BTCUSDT");
            }
            order.set_exchange_order_id(9988);
            let bytes = order.get_order_modify_bytes(price).unwrap();
            let msg = TradeRequestMsg::parse(&bytes).unwrap();
            assert_eq!(msg.client_order_id, 42);
            let (raw, expected) = if venue == TradingVenue::GateFutures {
                (
                    trade_engine::gate_ws::build_api_payload(&msg, 72).unwrap(),
                    TradeRequestType::GateFuturesModifyOrder,
                )
            } else {
                (
                    trade_engine::bitget_ws::build_order_payload(&msg, 72).unwrap(),
                    TradeRequestType::BitgetModifyUMOrder,
                )
            };
            assert_eq!(msg.req_type, expected);
            let body: serde_json::Value = serde_json::from_str(&raw).unwrap();
            if venue == TradingVenue::GateFutures {
                assert_eq!(body["channel"], "futures.order_amend");
                assert_eq!(body["payload"]["req_id"], "72");
                assert_eq!(
                    body["payload"]["req_param"],
                    serde_json::json!({"order_id":"9988","price":"65001.5","settle":"USDT"})
                );
            } else {
                assert_eq!(body["id"], "72");
                assert_eq!(body["category"], "usdt-futures");
                assert_eq!(body["topic"], "modify-order");
                assert_eq!(
                    body["args"][0],
                    serde_json::json!({"symbol":"BTCUSDT","orderId":"9988","price":"65001.5","autoCancel":"no","pxAmendType":"no"})
                );
            }
            assert!(order
                .get_order_modify_bytes(QuantizedValue::zero())
                .is_err());
            order.order_type = OrderType::Market;
            assert!(order.get_order_modify_bytes(price).is_err());
        }
    }

    #[test]
    fn okx_futures_explicit_modify_uses_supplied_price_and_order_ids() {
        let mut order = Order::new(
            TradingVenue::OkexFutures,
            42,
            OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Buy,
            2.0,
            65_000.0,
            false,
            1.0,
            None,
            true,
        );
        order.set_exchange_order_id(9988);
        let price_qv = QuantizedValue::from_decimal(65_001.5).unwrap();
        let bytes = order.get_order_modify_bytes(price_qv).unwrap();
        let request = TradeRequestMsg::parse(&bytes).unwrap();
        let params = OkexModifyOrderParams::from_bytes(&request.params).unwrap();

        assert_eq!(request.req_type, TradeRequestType::OkexModifyUMOrder);
        assert_eq!(params.new_price_qv, price_qv);
        assert_eq!(params.ord_id, 9988);
        assert_eq!(params.cl_ord_id, 42);
        assert_eq!(params.inst_id, "BTC-USDT-SWAP");
    }

    #[test]
    fn rapidx_binance_cash_route_distinguishes_spot_and_margin() {
        let spot = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Ltp,
            RapidXCashBusinessType::Spot,
        );
        assert_eq!(spot.new_order, TradeRequestType::BinanceLtpNewSpotOrder);
        assert_eq!(
            spot.cancel_order,
            TradeRequestType::BinanceLtpCancelSpotOrder
        );
        assert!(!spot.margin_business);
        assert!(spot.maker_only);

        let margin = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Ltp,
            RapidXCashBusinessType::Margin,
        );
        assert_eq!(margin.new_order, TradeRequestType::BinanceNewMarginOrder);
        assert_eq!(
            margin.cancel_order,
            TradeRequestType::BinanceCancelMarginOrder
        );
        assert!(margin.margin_business);
        assert!(margin.maker_only);

        let flags = binance_cash_transport_flags(margin, false);
        assert!(!flags.ws_response_full);
        assert!(!flags.ws_um_response_result);
        assert!(flags.ws_margin_limit_maker);

        let standard = binance_cash_route_for(
            BinanceAccountMode::Standard,
            ExecBackend::Native,
            RapidXCashBusinessType::Spot,
        );
        let flags = binance_cash_transport_flags(standard, true);
        assert!(flags.ws_response_full);
        assert!(!flags.ws_um_response_result);
        assert!(flags.ws_margin_limit_maker);
    }

    #[test]
    fn rapidx_cash_market_buy_reaches_wire_as_quote_notional() {
        for business in [RapidXCashBusinessType::Spot, RapidXCashBusinessType::Margin] {
            let route =
                binance_cash_route_for(BinanceAccountMode::Unified, ExecBackend::Ltp, business);
            let mut order = Order::new(
                TradingVenue::BinanceMargin,
                42,
                OrderType::Market,
                "XRPUSDT".into(),
                Side::Buy,
                3.17,
                0.0,
                false,
                1.0,
                Some(BinanceAccountMode::Unified),
                false,
            );
            order.set_quantity_qv(OrderQuantizedValue::new(1, -2, 317));
            let prepared = prepare_binance_cash_order_with_quote(
                &order,
                ResolvedOrderQuantities::from_order(&order),
                route,
                10_000_000,
                Some((1.23456789, 9_999_999, 0.00001)),
                false,
            )
            .unwrap();
            let bytes = prepared.to_bytes();
            let msg = TradeRequestMsg::parse(&bytes).unwrap();
            let params =
                trade_engine::trade_request::BinanceNewOrderParams::from_bytes(&msg.params)
                    .unwrap();
            assert!(params.quantity_qv.is_zero());
            assert_eq!(params.quote_order_qty_qv.decimal_string(), "3.91358");
            assert!(params.price_qv.is_zero());
            let payload: Value = serde_json::from_str(
                &trade_engine::ltp_ws::build_order_payload(
                    runtime_common::exchange::Exchange::Binance,
                    &msg,
                    1,
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(payload["args"]["quoteOrderQty"], "3.91358");
            assert!(payload["args"].get("orderQty").is_none());
            assert_eq!(order.quantity, 3.17);
            assert_eq!(order.quantity_qv.unwrap().count, 317);
        }
    }

    #[test]
    fn rapidx_cash_quote_amount_floors_to_manager_price_decimals() {
        let route = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Ltp,
            RapidXCashBusinessType::Margin,
        );
        let order = Order::new(
            TradingVenue::BinanceMargin,
            42,
            OrderType::Market,
            "XRPUSDT".into(),
            Side::Buy,
            100.0,
            0.0,
            false,
            1.0,
            Some(BinanceAccountMode::Unified),
            false,
        );
        for (tick, expected) in [(0.00001, "123.45678"), (0.05, "123.45"), (5.0, "123")] {
            let request = prepare_binance_cash_order_with_quote(
                &order,
                ResolvedOrderQuantities::from_order(&order),
                route,
                10_000_000,
                Some((1.23456789, 10_000_000, tick)),
                false,
            )
            .unwrap();
            let params = trade_engine::trade_request::BinanceNewOrderParams::from_bytes(
                request.params_slice(),
            )
            .unwrap();
            assert_eq!(params.quote_order_qty_qv.decimal_string(), expected);
            assert!(params.quote_order_qty_qv.get_val() <= order.quantity * 1.23456789);
        }
    }

    #[test]
    fn rapidx_cash_market_buy_requires_fresh_positive_ask() {
        let route = binance_cash_route_for(
            BinanceAccountMode::Unified,
            ExecBackend::Ltp,
            RapidXCashBusinessType::Margin,
        );
        let order = Order::new(
            TradingVenue::BinanceMargin,
            42,
            OrderType::Market,
            "XRPUSDT".into(),
            Side::Buy,
            100.0,
            0.0,
            false,
            1.0,
            Some(BinanceAccountMode::Unified),
            false,
        );
        for quote in [
            None,
            Some((1.0, 0, 0.00001)),
            Some((1.0, 7_999_999, 0.00001)),
            Some((0.0, 10_000_000, 0.00001)),
            Some((f64::NAN, 10_000_000, 0.00001)),
            Some((1.0, 10_000_000, 0.0)),
        ] {
            assert!(prepare_binance_cash_order_with_quote(
                &order,
                ResolvedOrderQuantities::from_order(&order),
                route,
                10_000_000,
                quote,
                false,
            )
            .is_err());
        }
    }

    #[test]
    fn cash_limit_sell_and_native_market_orders_keep_base_quantity() {
        for backend in [ExecBackend::Native, ExecBackend::Ltp] {
            for (kind, side) in [
                (OrderType::Limit, Side::Buy),
                (OrderType::Limit, Side::Sell),
                (OrderType::Market, Side::Sell),
                (OrderType::Market, Side::Buy),
            ] {
                if backend == ExecBackend::Ltp && kind == OrderType::Market && side == Side::Buy {
                    continue;
                }
                let route = binance_cash_route_for(
                    BinanceAccountMode::Unified,
                    backend,
                    RapidXCashBusinessType::Margin,
                );
                let order = Order::new(
                    TradingVenue::BinanceMargin,
                    42,
                    kind,
                    "XRPUSDT".into(),
                    side,
                    3.17,
                    if kind.is_limit() { 1.23 } else { 0.0 },
                    false,
                    1.0,
                    Some(BinanceAccountMode::Unified),
                    kind.is_limit(),
                );
                let request = prepare_binance_cash_order_with_quote(
                    &order,
                    ResolvedOrderQuantities::from_order(&order),
                    route,
                    10_000_000,
                    None,
                    false,
                )
                .unwrap();
                let params = trade_engine::trade_request::BinanceNewOrderParams::from_bytes(
                    request.params_slice(),
                )
                .unwrap();
                assert_eq!(params.quantity_qv.decimal_string(), "3.17");
                assert!(params.quote_order_qty_qv.is_zero());
                if backend == ExecBackend::Ltp {
                    let bytes = request.to_bytes();
                    let msg = TradeRequestMsg::parse(&bytes).unwrap();
                    let payload: Value = serde_json::from_str(
                        &trade_engine::ltp_ws::build_order_payload(
                            runtime_common::exchange::Exchange::Binance,
                            &msg,
                            1,
                        )
                        .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(payload["args"]["orderQty"], "3.17");
                    assert!(payload["args"].get("quoteOrderQty").is_none());
                }
            }
        }
    }

    #[test]
    fn binance_standard_margin_request_builders_defer_balance_check_to_exchange() {
        let order = Order::new(
            TradingVenue::BinanceMargin,
            40,
            OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Buy,
            1.0,
            100.0,
            false,
            1.0,
            Some(BinanceAccountMode::Standard),
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("STANDARD spot request should not require a local balance");
        let request = TradeRequestMsg::parse(bytes.as_ref()).expect("request should parse");
        assert_eq!(request.req_type, TradeRequestType::BinanceWsNewMarginOrder);
        let params_bytes = request.params_bytes();
        let params =
            trade_engine::trade_request::BinanceNewOrderParams::from_bytes(params_bytes.as_ref())
                .expect("Binance params should parse");
        assert!(!params.margin_borrow.auto_borrows());
        assert!(params.ws_response_full);
        assert!(params.ws_margin_limit_maker);

        let prepared = order
            .get_order_request_prepared()
            .expect("prepared STANDARD spot request should not require a local balance");
        assert_eq!(
            prepared.req_type(),
            TradeRequestType::BinanceWsNewMarginOrder
        );
        let params =
            trade_engine::trade_request::BinanceNewOrderParams::from_bytes(prepared.params_slice())
                .expect("prepared Binance params should parse");
        assert!(!params.margin_borrow.auto_borrows());
        assert!(params.ws_response_full);
        assert!(params.ws_margin_limit_maker);
    }

    #[test]
    fn standard_usdm_grid_orders_and_cancels_use_native_ws() {
        use trade_engine::trade_request::{BinanceCancelOrderParams, BinanceNewOrderParams};

        crate::strategy::grid_exec::validate_grid_account(
            TradingVenue::BinanceFutures,
            ExecBackend::Native,
            Some(BinanceAccountMode::Standard),
        )
        .unwrap();
        for kind in [OrderType::Limit, OrderType::Market] {
            for reduce_only in [false, true] {
                let order = Order::new(
                    TradingVenue::BinanceFutures,
                    408,
                    kind,
                    "BTCUSDT".into(),
                    Side::Sell,
                    0.001,
                    if kind.is_limit() { 64_000.0 } else { 0.0 },
                    reduce_only,
                    1.0,
                    Some(BinanceAccountMode::Standard),
                    kind.is_limit(),
                );
                let bytes = order.get_order_request_bytes().unwrap();
                let request = TradeRequestMsg::parse(&bytes).unwrap();
                assert_eq!(request.req_type, TradeRequestType::BinanceWsNewUMOrder);
                let params = BinanceNewOrderParams::from_bytes(&request.params).unwrap();
                assert_eq!(params.symbol, "BTCUSDT");
                assert_eq!(params.quantity_qv.decimal_string(), "0.001");
                assert_eq!(params.order_type, kind);
                assert_eq!(params.reduce_only, reduce_only);
                let prepared = order.get_order_request_prepared().unwrap();
                assert_eq!(prepared.req_type(), TradeRequestType::BinanceWsNewUMOrder);
                let prepared_params =
                    BinanceNewOrderParams::from_bytes(prepared.params_slice()).unwrap();
                assert_eq!(prepared_params.quantity_qv, params.quantity_qv);
                assert_eq!(prepared_params.price_qv, params.price_qv);
                assert_eq!(prepared_params.reduce_only, reduce_only);
                let cancel_bytes = order.get_order_cancel_bytes().unwrap();
                let cancel = TradeRequestMsg::parse(&cancel_bytes).unwrap();
                assert_eq!(cancel.req_type, TradeRequestType::BinanceWsCancelUMOrder);
                let params = BinanceCancelOrderParams::from_bytes(&cancel.params).unwrap();
                assert_eq!(params.symbol, "BTCUSDT");
                assert_eq!(params.orig_client_order_id, 408);
            }
        }
    }

    #[test]
    fn binance_coin_order_selects_dapi_or_papi_cm_by_account_mode() {
        for (mode, expected_type) in [
            (
                BinanceAccountMode::Standard,
                TradeRequestType::BinanceNewCmOrder,
            ),
            (
                BinanceAccountMode::Unified,
                TradeRequestType::BinancePmNewCmOrder,
            ),
        ] {
            let order = Order::new(
                TradingVenue::BinanceCoinFutures,
                401,
                OrderType::Limit,
                "BTCUSD".to_string(),
                Side::Buy,
                2.0,
                64_000.0,
                false,
                100.0 / 64_000.0,
                Some(mode),
                true,
            );
            let bytes = order.get_order_request_bytes().expect("CM order request");
            let request = TradeRequestMsg::parse(bytes.as_ref()).expect("request parse");
            assert_eq!(request.req_type, expected_type);
            let params = trade_engine::trade_request::BinanceNewOrderParams::from_bytes(
                request.params_bytes().as_ref(),
            )
            .expect("CM params parse");
            assert_eq!(params.symbol, "BTCUSD_PERP");
            assert_eq!(params.quantity_qv.get_val(), 2.0);
        }
    }

    #[test]
    fn binance_coin_cancel_selects_dapi_or_papi_cm_by_account_mode() {
        for (mode, expected_type) in [
            (
                BinanceAccountMode::Standard,
                TradeRequestType::BinanceCancelCmOrder,
            ),
            (
                BinanceAccountMode::Unified,
                TradeRequestType::BinancePmCancelCmOrder,
            ),
        ] {
            let order = Order::new(
                TradingVenue::BinanceCoinFutures,
                402,
                OrderType::Limit,
                "ETHUSD260925".to_string(),
                Side::Sell,
                1.0,
                3_000.0,
                false,
                10.0 / 3_000.0,
                Some(mode),
                true,
            );
            let bytes = order.get_order_cancel_bytes().expect("CM cancel request");
            let request = TradeRequestMsg::parse(bytes.as_ref()).expect("request parse");
            assert_eq!(request.req_type, expected_type);
            let params = trade_engine::trade_request::BinanceCancelOrderParams::from_bytes(
                request.params_bytes().as_ref(),
            )
            .expect("CM cancel params parse");
            assert_eq!(params.symbol, "ETHUSD_260925");
        }
    }

    #[test]
    fn bybit_margin_reduce_only_omits_leverage() {
        assert!(bybit_margin_should_use_leverage(false));
        assert!(!bybit_margin_should_use_leverage(true));
    }

    #[test]
    fn bybit_margin_order_sets_leverage_only_for_non_reduce_only() {
        let open_order = Order::new(
            TradingVenue::BybitMargin,
            41,
            OrderType::Market,
            "CCUSDT".to_string(),
            Side::Buy,
            10.0,
            0.0,
            false,
            1.0,
            None,
            true,
        );
        let close_order = Order::new(
            TradingVenue::BybitMargin,
            42,
            OrderType::Market,
            "CCUSDT".to_string(),
            Side::Sell,
            10.0,
            0.0,
            true,
            1.0,
            None,
            true,
        );

        let open_request = BybitNewOrderRequest::from_bytes(
            open_order
                .get_order_request_bytes()
                .expect("bybit margin open request should build")
                .as_ref(),
        )
        .expect("bybit margin open request should parse");
        let close_request = BybitNewOrderRequest::from_bytes(
            close_order
                .get_order_request_bytes()
                .expect("bybit margin close request should build")
                .as_ref(),
        )
        .expect("bybit margin close request should parse");

        assert!(open_request.params_struct().unwrap().is_leverage);
        assert!(!close_request.params_struct().unwrap().is_leverage);
    }

    #[test]
    fn create_open_order_request_bytes_sets_meta_and_builds_request() {
        let mut mgr = OrderManager::new(None);
        let (exchange, req_bin) = mgr
            .create_open_order_request_bytes(
                TradingVenue::BybitMargin,
                43,
                OrderType::Market,
                "CCUSDT".to_string(),
                Side::Buy,
                10.0,
                0.0,
                Some(OrderQuantizedValue::new(1, 0, 10)),
                None,
                false,
                1.0,
                123456,
                7,
                654321,
                0,
                0,
            )
            .expect("bybit margin open request should build");

        assert_eq!(exchange, "bybit");
        let order = mgr.get(43).expect("order should be inserted");
        assert_eq!(order.timestamp.signal_t, 123456);
        assert_eq!(order.timestamp.signal_kind, 7);
        assert_eq!(order.timestamp.mkt_t, 654321);

        let request = BybitNewOrderRequest::from_bytes(req_bin.as_ref())
            .expect("bybit margin open request should parse");
        let params = request.params_struct().unwrap();
        assert_eq!(params.symbol, "CCUSDT");
        assert_eq!(params.side, Side::Buy);
        assert!(params.is_leverage);
    }

    #[test]
    fn binance_margin_open_uses_normalized_symbol_for_asset_split() {
        let mut mgr = OrderManager::new(Some(BinanceAccountMode::Unified));
        mgr.create_order(
            TradingVenue::BinanceMargin,
            45,
            OrderType::Limit,
            "BTC-USDT".to_string(),
            Side::Buy,
            0.01,
            50000.0,
            false,
            1.0,
        );

        let order = mgr.get(45).expect("order should be inserted");
        assert_eq!(order.symbol, "BTCUSDT");
        let (base_asset, quote_asset) = extract_assets_from_internal_symbol(&order.symbol);
        assert_eq!(base_asset, "BTC");
        assert_eq!(quote_asset, "USDT");
    }

    #[test]
    fn bybit_request_prefers_cached_quantized_values() {
        let mut order = Order::new(
            TradingVenue::BybitFutures,
            44,
            OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Sell,
            0.30000000000000004,
            123.45000000000002,
            false,
            1.0,
            None,
            false,
        );
        order.set_quantity_qv(OrderQuantizedValue::new(1, -3, 300));
        order.set_price_qv(OrderQuantizedValue::new(1, -2, 12345));

        let request = BybitNewOrderRequest::from_bytes(
            order
                .get_order_request_bytes()
                .expect("bybit futures request should build")
                .as_ref(),
        )
        .expect("bybit futures request should parse");
        let params = request.params_struct().unwrap();

        assert_eq!(params.quantity_qv.decimal_string(), "0.300");
        assert_eq!(params.price_qv.decimal_string(), "123.45");
    }

    #[test]
    fn pending_limit_counts_are_cached_by_symbol_and_side() {
        let mut mgr = OrderManager::new(None);
        mgr.create_order(
            TradingVenue::OkexMargin,
            1,
            OrderType::Limit,
            "FIL-USDT".to_string(),
            Side::Buy,
            1.0,
            100.0,
            false,
            1.0,
        );
        mgr.create_order(
            TradingVenue::OkexMargin,
            2,
            OrderType::Limit,
            "FILUSDT".to_string(),
            Side::Sell,
            1.0,
            101.0,
            false,
            1.0,
        );
        mgr.create_order(
            TradingVenue::OkexMargin,
            3,
            OrderType::Market,
            "FILUSDT".to_string(),
            Side::Buy,
            1.0,
            0.0,
            false,
            1.0,
        );
        mgr.create_order_with_pending_limit_flag(
            TradingVenue::OkexMargin,
            4,
            OrderType::Limit,
            "FILUSDT".to_string(),
            Side::Buy,
            1.0,
            99.0,
            false,
            1.0,
            false,
        );

        assert_eq!(mgr.get_symbol_pending_limit_order_count("FILUSDT"), 2);
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Buy),
            1
        );
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Sell),
            1
        );

        mgr.remove(1);
        assert_eq!(mgr.get_symbol_pending_limit_order_count("FILUSDT"), 1);
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Buy),
            0
        );
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Sell),
            1
        );

        let replacement = Order::new(
            TradingVenue::OkexMargin,
            2,
            OrderType::Limit,
            "FILUSDT".to_string(),
            Side::Buy,
            1.0,
            102.0,
            false,
            1.0,
            None,
            true,
        );
        mgr.insert(replacement);
        assert_eq!(mgr.get_symbol_pending_limit_order_count("FILUSDT"), 1);
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Buy),
            1
        );
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Sell),
            0
        );

        mgr.update(2, |order| order.status = OrderExecutionStatus::Cancelled);
        assert_eq!(mgr.get_symbol_pending_limit_order_count("FILUSDT"), 0);
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Buy),
            0
        );

        mgr.clear();
        assert_eq!(mgr.get_symbol_pending_limit_order_count("FILUSDT"), 0);
        assert_eq!(
            mgr.get_symbol_pending_limit_order_count_by_side("FILUSDT", Side::Buy),
            0
        );
    }

    #[test]
    fn duplicate_partial_trade_is_skipped_by_cumulative_qty_even_with_newer_ts() {
        let mut order = Order::new(
            TradingVenue::BybitFutures,
            42,
            OrderType::Limit,
            "ETHUSDT".to_string(),
            Side::Buy,
            0.04,
            2300.0,
            false,
            1.0,
            None,
            true,
        );
        order.status = OrderExecutionStatus::Create;
        order.cumulative_filled_quantity = 0.04;

        let skip = OrderManager::should_skip_idempotent_trade_update(
            &order,
            OrderStatus::PartiallyFilled,
            0.04,
            9_999,
            "test",
            1,
        );

        assert_eq!(skip, Some(TradeUpdateSkipReason::StaleOrDuplicatePartial));
    }

    #[test]
    fn terminal_filled_with_same_cumulative_qty_is_not_skipped() {
        let mut order = Order::new(
            TradingVenue::GateFutures,
            42,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            1.0,
            86.05,
            false,
            1.0,
            None,
            true,
        );
        order.status = OrderExecutionStatus::Create;
        order.cumulative_filled_quantity = 1.0;

        let skip = OrderManager::should_skip_idempotent_trade_update(
            &order,
            OrderStatus::Filled,
            1.0,
            9_999,
            "test",
            1,
        );

        assert_eq!(skip, None);
    }

    #[test]
    fn order_protected_cumulative_fill_keeps_local_value_on_rollback() {
        let mut order = Order::new(
            TradingVenue::GateFutures,
            42,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            1.0,
            86.05,
            false,
            1.0,
            None,
            true,
        );
        order.cumulative_filled_quantity = 4.2;

        let protected = order.protected_cumulative_fill(0.0);

        assert!(protected.rollback_detected);
        assert!((protected.effective_cum - 4.2).abs() < 1e-12);
    }

    #[test]
    fn order_protected_cumulative_fill_accepts_forward_progress() {
        let mut order = Order::new(
            TradingVenue::GateFutures,
            42,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            1.0,
            86.05,
            false,
            1.0,
            None,
            true,
        );
        order.cumulative_filled_quantity = 4.2;

        let protected = order.protected_cumulative_fill(5.6);

        assert!(!protected.rollback_detected);
        assert!((protected.effective_cum - 5.6).abs() < 1e-12);
    }

    #[test]
    fn gate_futures_sell_order_serializes_negative_size() {
        let order = Order::new(
            TradingVenue::GateFutures,
            42,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            3.0,
            88.56,
            true,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("gate futures request should build");
        let payload = extract_request_json(bytes.as_ref());

        assert_eq!(
            payload.get("contract").and_then(Value::as_str),
            Some("SOL_USDT")
        );
        assert_eq!(payload.get("size").and_then(Value::as_str), Some("-3"));
        assert_eq!(payload.get("price").and_then(Value::as_str), Some("88.56"));
        assert_eq!(payload.get("tif").and_then(Value::as_str), Some("poc"));
        assert_eq!(
            payload.get("reduce_only").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn gate_futures_request_prefers_cached_quantized_values() {
        let mut order = Order::new(
            TradingVenue::GateFutures,
            45,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            3.0000000000000004,
            88.56000000000002,
            false,
            1.0,
            None,
            true,
        );
        order.set_quantity_qv(OrderQuantizedValue::new(1, -2, 300));
        order.set_price_qv(OrderQuantizedValue::new(1, -3, 88560));

        let bytes = order
            .get_order_request_bytes()
            .expect("gate futures request should build");
        let payload = extract_request_json(bytes.as_ref());

        assert_eq!(payload.get("size").and_then(Value::as_str), Some("-3.00"));
        assert_eq!(payload.get("price").and_then(Value::as_str), Some("88.560"));
    }

    #[test]
    fn gate_margin_buy_order_serializes_auto_borrow_and_repay() {
        let order = Order::new(
            TradingVenue::GateMargin,
            43,
            OrderType::Limit,
            "CCUSDT".to_string(),
            Side::Buy,
            7.0,
            0.15309,
            false,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("gate margin buy request should build");
        let payload = extract_request_json(bytes.as_ref());

        assert_eq!(
            payload.get("currency_pair").and_then(Value::as_str),
            Some("CC_USDT")
        );
        assert_eq!(payload.get("side").and_then(Value::as_str), Some("buy"));
        assert_eq!(
            payload.get("auto_borrow").and_then(Value::as_bool),
            Some(true)
        );
        assert_eq!(
            payload.get("auto_repay").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn gate_margin_sell_order_omits_auto_borrow_and_repay() {
        let order = Order::new(
            TradingVenue::GateMargin,
            44,
            OrderType::Limit,
            "CCUSDT".to_string(),
            Side::Sell,
            7.0,
            0.15309,
            false,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("gate margin sell request should build");
        let payload = extract_request_json(bytes.as_ref());

        assert_eq!(
            payload.get("currency_pair").and_then(Value::as_str),
            Some("CC_USDT")
        );
        assert_eq!(payload.get("side").and_then(Value::as_str), Some("sell"));
        assert!(payload.get("auto_borrow").is_none());
        assert!(payload.get("auto_repay").is_none());
    }

    #[test]
    fn gate_reducing_market_buy_keeps_base_quantity_and_protection_price() {
        let order = Order::new(
            TradingVenue::GateMargin,
            123,
            OrderType::Market,
            "ALPINEUSDT".to_string(),
            Side::Buy,
            12.5,
            0.4269,
            true,
            1.0,
            None,
            false,
        );
        for request in [
            order.get_order_request_bytes().unwrap(),
            order.get_order_request_prepared().unwrap().to_bytes(),
        ] {
            let payload = extract_request_json(&request);
            assert_eq!(payload["type"], "limit");
            assert_eq!(payload["time_in_force"], "ioc");
            assert_eq!(payload["amount"], "12.5");
            assert_eq!(payload["price"], "0.4269");
            assert!(payload.get("auto_borrow").is_none());
        }
    }

    #[test]
    fn bitget_futures_sell_order_serializes_one_way_fields() {
        let order = Order::new(
            TradingVenue::BitgetFutures,
            77,
            OrderType::Limit,
            "ETHUSDT".to_string(),
            Side::Sell,
            0.21,
            2363.73,
            false,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("bitget futures request should build");
        let ws_payload = extract_bitget_ws_payload_json(bytes.as_ref());
        let payload = &ws_payload["args"][0];

        assert_eq!(
            ws_payload.get("category").and_then(Value::as_str),
            Some("usdt-futures")
        );
        assert_eq!(
            payload.get("symbol").and_then(Value::as_str),
            Some("ETHUSDT")
        );
        assert_eq!(payload.get("side").and_then(Value::as_str), Some("sell"));
        assert_eq!(
            payload.get("orderType").and_then(Value::as_str),
            Some("limit")
        );
        assert_eq!(
            payload.get("timeInForce").and_then(Value::as_str),
            Some("post_only")
        );
        assert_eq!(
            payload.get("price").and_then(Value::as_str),
            Some("2363.73")
        );
        assert_eq!(payload.get("qty").and_then(Value::as_str), Some("0.21"));
        assert_eq!(payload.get("clientOid").and_then(Value::as_str), Some("77"));
        assert!(payload.get("reduceOnly").is_none());
        assert!(payload.get("posSide").is_none());
    }

    #[test]
    fn bitget_adl_spot_repair_requests_preserve_base_qty_and_spot_category() {
        for side in [Side::Buy, Side::Sell] {
            let mut order = Order::new(
                TradingVenue::BitgetMargin,
                42,
                OrderType::Market,
                "BTCUSDT".to_string(),
                side,
                0.2,
                if side == Side::Buy { 50000.0 } else { 0.0 },
                true,
                1.0,
                None,
                false,
            );
            order.set_bitget_spot_order(true);
            for bytes in [
                order.get_order_request_bytes().unwrap(),
                order.get_order_request_prepared().unwrap().to_bytes(),
            ] {
                let request = TradeRequestMsg::parse(&bytes).unwrap();
                assert_eq!(request.req_type, TradeRequestType::BitgetNewSpotOrder);
                let payload: Value = serde_json::from_str(
                    &trade_engine::bitget_ws::build_order_payload(&request, 999).unwrap(),
                )
                .unwrap();
                assert_eq!(payload["category"], "spot");
                let arg = &payload["args"][0];
                assert_eq!(arg["qty"], "0.2");
                assert_eq!(arg["reduceOnly"], "YES");
                if side == Side::Buy {
                    assert_eq!(arg["orderType"], "limit");
                    assert_eq!(arg["timeInForce"], "ioc");
                    assert_eq!(arg["price"], "50000");
                } else {
                    assert_eq!(arg["orderType"], "market");
                }
            }
            let cancel = order.get_order_cancel_bytes().unwrap();
            let request = TradeRequestMsg::parse(&cancel).unwrap();
            assert_eq!(request.req_type, TradeRequestType::BitgetCancelSpotOrder);
        }
    }

    #[test]
    fn bitget_futures_reduce_only_order_serializes_reduce_only_flag() {
        let order = Order::new(
            TradingVenue::BitgetFutures,
            78,
            OrderType::Market,
            "ETHUSDT".to_string(),
            Side::Buy,
            0.21,
            0.0,
            true,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("bitget futures request should build");
        let ws_payload = extract_bitget_ws_payload_json(bytes.as_ref());
        let payload = &ws_payload["args"][0];

        assert_eq!(
            ws_payload.get("category").and_then(Value::as_str),
            Some("usdt-futures")
        );
        assert_eq!(
            payload.get("reduceOnly").and_then(Value::as_str),
            Some("YES")
        );
        assert!(payload.get("posSide").is_none());
    }

    #[test]
    fn bitget_coin_futures_order_restores_exchange_symbol_and_category() {
        let order = Order::new(
            TradingVenue::BitgetCoinFutures,
            81,
            OrderType::Limit,
            "BTCUSDCM".to_string(),
            Side::Sell,
            125.0,
            64_000.0,
            false,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_request_bytes()
            .expect("bitget coin futures request should build");
        let ws_payload = extract_bitget_ws_payload_json(bytes.as_ref());
        assert_eq!(
            ws_payload.get("category").and_then(Value::as_str),
            Some("coin-futures")
        );
        assert_eq!(
            ws_payload["args"][0].get("symbol").and_then(Value::as_str),
            Some("BTCUSD_CM")
        );
        assert_eq!(
            ws_payload["args"][0].get("qty").and_then(Value::as_str),
            Some("125")
        );
    }

    #[test]
    fn bitget_coin_futures_cancel_includes_exchange_symbol() {
        let order = Order::new(
            TradingVenue::BitgetCoinFutures,
            82,
            OrderType::Limit,
            "BTCUSDCM".to_string(),
            Side::Buy,
            125.0,
            64_000.0,
            true,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_cancel_bytes()
            .expect("bitget coin futures cancel should build");
        let ws_payload = extract_bitget_ws_payload_json(bytes.as_ref());
        assert_eq!(
            ws_payload.get("category").and_then(Value::as_str),
            Some("coin-futures")
        );
        assert_eq!(
            ws_payload["args"][0].get("symbol").and_then(Value::as_str),
            Some("BTCUSD_CM")
        );
    }

    #[test]
    fn gate_futures_cancel_uses_typed_params_and_renders_contract() {
        let order = Order::new(
            TradingVenue::GateFutures,
            79,
            OrderType::Limit,
            "SOLUSDT".to_string(),
            Side::Sell,
            1.0,
            88.0,
            true,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_cancel_bytes()
            .expect("gate futures cancel should build");
        let payload = extract_request_json(bytes.as_ref());

        assert_eq!(
            payload.get("contract").and_then(Value::as_str),
            Some("SOL_USDT")
        );
        assert_eq!(
            payload.get("order_id").and_then(Value::as_str),
            Some("t-79")
        );
    }

    #[test]
    fn bitget_futures_cancel_uses_typed_params() {
        let order = Order::new(
            TradingVenue::BitgetFutures,
            80,
            OrderType::Limit,
            "ETHUSDT".to_string(),
            Side::Buy,
            1.0,
            100.0,
            true,
            1.0,
            None,
            true,
        );

        let bytes = order
            .get_order_cancel_bytes()
            .expect("bitget futures cancel should build");
        let ws_payload = extract_bitget_ws_payload_json(bytes.as_ref());
        let payload = &ws_payload["args"][0];

        assert_eq!(
            ws_payload.get("category").and_then(Value::as_str),
            Some("usdt-futures")
        );
        assert_eq!(payload.get("clientOid").and_then(Value::as_str), Some("80"));
        assert!(payload.get("orderId").is_none());
    }
}
