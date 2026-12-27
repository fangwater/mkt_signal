use crate::okex::{
    OkexCancelOrderRequest, OkexModifyOrderParams, OkexNewOrderParams, OkexNewOrderRequest,
};
use crate::trade_request::{
    BinanceCancelOrderParams, BinanceModifyOrderParams, BinanceNewOrderParamsRef,
    TradeRequestHeader, TradeRequestMsg, TradeRequestType,
};
use anyhow::{anyhow, Context, Result};
use hmac::{Hmac, Mac};
use log::warn;
use order_common::{OrderStatus, OrderType};
use runtime_common::exchange::Exchange;
use serde_json::{json, Value};
use sha2::Sha256;
use signal_common::tick_math::QuantizedValue;
use std::fmt::Write;
use symbol_utils::symbol_util::{
    extract_assets_from_internal_symbol, normalize_symbol_for_internal,
};

type HmacSha256 = Hmac<Sha256>;

pub const DEFAULT_WS_URL: &str = "wss://wss.liquiditytech.com/v1/private";

#[derive(Debug, Clone)]
pub struct LtpCredentials {
    pub api_key: String,
    pub secret_key: String,
}

impl LtpCredentials {
    pub fn from_env() -> Result<Self> {
        let api_key = std::env::var("LTP_API_KEY")
            .map_err(|_| anyhow!("LTP_API_KEY not set"))?
            .trim()
            .to_string();
        let secret_key = std::env::var("LTP_API_SECRET")
            .map_err(|_| anyhow!("LTP_API_SECRET not set"))?
            .trim()
            .to_string();
        if api_key.is_empty() {
            return Err(anyhow!("LTP_API_KEY is empty"));
        }
        if secret_key.is_empty() {
            return Err(anyhow!("LTP_API_SECRET is empty"));
        }
        Ok(Self {
            api_key,
            secret_key,
        })
    }

    pub fn build_login_payload(&self, only_trade: bool) -> Result<String> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let message = format!("{timestamp}GET/users/self/verify");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .map_err(|_| anyhow!("invalid LTP secret"))?;
        mac.update(message.as_bytes());
        let sign = hex::encode(mac.finalize().into_bytes());

        let mut args = json!({
            "apiKey": self.api_key,
            "timestamp": timestamp,
            "sign": sign,
        });
        if only_trade {
            if let Some(obj) = args.as_object_mut() {
                obj.insert("onlyTrade".to_string(), json!(true));
            }
        }

        serde_json::to_string(&json!({
            "action": "login",
            "args": args,
        }))
        .with_context(|| "serialize LTP login payload")
    }
}

#[derive(Debug, Clone)]
pub struct LtpWsResponse {
    pub id: Option<i64>,
    pub event: Option<String>,
    pub code: i32,
    pub has_code: bool,
    pub msg: String,
    pub data: Value,
    pub channel: Option<String>,
    pub inst_id: Option<String>,
}

impl LtpWsResponse {
    pub fn from_json_str(payload: &str) -> Option<Self> {
        serde_json::from_str(payload).ok().map(Self::from_value)
    }

    pub fn from_value(mut val: Value) -> Self {
        let channel = val
            .get("channel")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let inst_id = val
            .get("instId")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let id = val.get("id").and_then(parse_i64_value);
        let event = val
            .get("event")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let has_code = val.get("code").and_then(parse_i32_value).is_some();
        let code = val
            .get("code")
            .and_then(parse_i32_value)
            .unwrap_or_default();
        let msg = val
            .get("msg")
            .or_else(|| val.get("message"))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let data = val.get_mut("data").map(Value::take).unwrap_or_default();
        Self {
            id,
            event,
            code,
            has_code,
            msg,
            data,
            channel,
            inst_id,
        }
    }

    pub fn is_login(&self) -> bool {
        self.event.as_deref() == Some("login")
    }

    pub fn is_trade_ack(&self) -> bool {
        matches!(
            self.event.as_deref(),
            Some("place_order") | Some("cancel_order") | Some("replace_order")
        ) || (self.event.as_deref() == Some("error") && self.id.is_some())
    }

    pub fn action_matches_request(&self, req_type: TradeRequestType) -> bool {
        match self.event.as_deref() {
            Some("place_order") => req_type.is_new_order(),
            Some("cancel_order") => matches!(
                req_type,
                TradeRequestType::BinanceCancelUMOrder
                    | TradeRequestType::BinanceCancelMarginOrder
                    | TradeRequestType::BinanceLtpCancelSpotOrder
                    | TradeRequestType::BinanceWsCancelUMOrder
                    | TradeRequestType::BinanceWsCancelMarginOrder
                    | TradeRequestType::OkexCancelMarginOrder
                    | TradeRequestType::OkexCancelUMOrder
            ),
            Some("replace_order") => matches!(
                req_type,
                TradeRequestType::BinanceModifyUMOrder
                    | TradeRequestType::BinanceWsModifyUMOrder
                    | TradeRequestType::OkexModifyUMOrder
            ),
            // RapidX reports rejected trade actions as `event: "error"`; the
            // echoed request id is the only action correlation in that shape.
            Some("error") => self.id.is_some(),
            _ => false,
        }
    }

    pub fn requires_order_query(&self) -> bool {
        // These responses describe an existing order, not its current lifecycle.
        self.has_code && matches!(self.code, 401009 | 401117)
    }

    pub fn is_success(&self) -> bool {
        self.has_code
            && match self.event.as_deref() {
                Some("login") => self.code == 0,
                Some("place_order") | Some("cancel_order") | Some("replace_order") => {
                    self.code == 200000
                }
                _ => false,
            }
    }

    pub fn is_order_push(&self) -> bool {
        self.channel.as_deref() == Some("Orders") && self.data.is_object()
    }

    pub fn order_action(&self) -> Option<&str> {
        self.data.get("action").and_then(Value::as_str)
    }

    pub fn is_amend_failed(&self) -> bool {
        self.is_order_push() && self.order_action() == Some("AMEND_FAILED")
    }

    pub fn order_id_i64(&self) -> i64 {
        self.data
            .get("orderId")
            .and_then(parse_i64_value)
            .unwrap_or(0)
    }

    pub fn client_order_id_i64(&self) -> Option<i64> {
        self.data.get("clientOrderId").and_then(parse_i64_value)
    }

    pub fn order_update_time_ms(&self) -> i64 {
        self.data
            .get("updateAt")
            .or_else(|| self.data.get("createAt"))
            .and_then(parse_i64_value)
            .unwrap_or(0)
    }

    pub fn executed_qty(&self) -> f64 {
        self.data
            .get("executedQty")
            .and_then(parse_f64_value)
            .unwrap_or(0.0)
    }

    pub fn response_price(&self) -> f64 {
        ["executedAvgPrice", "lastExecutedPrice", "limitPrice"]
            .iter()
            .filter_map(|field| self.data.get(*field).and_then(parse_f64_value))
            .find(|price| price.is_finite() && *price > 0.0)
            .unwrap_or(0.0)
    }

    pub fn order_status_u8(&self) -> u8 {
        let Some(raw) = self.data.get("orderState").and_then(|v| v.as_str()) else {
            return 0;
        };
        match raw.to_ascii_uppercase().as_str() {
            "OPEN" => OrderStatus::New.to_u8(),
            "FAIL" | "REJECT" => 0,
            other => OrderStatus::from_str(other)
                .map(OrderStatus::to_u8)
                .unwrap_or(0),
        }
    }

    pub fn error_code_for_trade_response(&self) -> i32 {
        if self.is_success() {
            0
        } else if self.is_amend_failed() && self.code == 0 {
            -1
        } else {
            self.code
        }
    }
}

/// A fully validated LTP private user-data push. Numeric protocol values remain
/// strings so downstream persistence does not lose precision or fee identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LtpUserData {
    Order(LtpOrderPush),
    Trade(LtpTradePush),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtpOrderPush {
    pub action: String,
    pub portfolio_id: String,
    pub order_id: String,
    pub client_order_id: String,
    pub exchange_type: String,
    pub business_type: String,
    pub sym: String,
    pub limit_price: String,
    pub order_qty: String,
    pub quote_order_qty: String,
    pub side: String,
    pub exchange_order_type: String,
    pub time_in_force: String,
    pub executed_qty: String,
    pub executed_amount: String,
    pub executed_avg_price: String,
    pub last_executed_qty: String,
    pub last_executed_price: String,
    pub last_executed_amount: String,
    pub fee: String,
    pub fee_coin: String,
    pub rebate: String,
    pub rebate_coin: String,
    pub order_state: String,
    pub update_at_ms: i64,
    pub create_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtpTradePush {
    pub transaction_id: String,
    pub portfolio_id: String,
    pub order_id: String,
    pub client_order_id: String,
    pub exchange_type: String,
    pub business_type: String,
    pub sym: String,
    pub side: String,
    pub quantity: String,
    pub price: String,
    pub trading_fee: String,
    pub trading_fee_coin: String,
    pub rpnl: String,
    pub create_at_ms: i64,
    pub exec_type: String,
}

pub fn parse_ltp_user_data(payload: &str) -> Result<Option<LtpUserData>> {
    let value: Value =
        serde_json::from_str(payload).with_context(|| "decode LTP user-data push")?;
    ltp_user_data(&value)
}

pub fn ltp_user_data(value: &Value) -> Result<Option<LtpUserData>> {
    let Some(channel) = value.get("channel").and_then(Value::as_str) else {
        return Ok(None);
    };
    if !matches!(channel, "Orders" | "Trades") {
        return Ok(None);
    }
    let data = value.get("data").unwrap_or(&Value::Null);
    match channel {
        "Orders" => Ok(Some(LtpUserData::Order(LtpOrderPush::from_data(data)?))),
        _ => Ok(Some(LtpUserData::Trade(LtpTradePush::from_data(data)?))),
    }
}

impl LtpOrderPush {
    pub fn from_data(data: &Value) -> Result<Self> {
        let data = data
            .as_object()
            .ok_or_else(|| anyhow!("LTP Orders push missing object data"))?;
        Ok(Self {
            action: data
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            portfolio_id: required_protocol_string(data, "portfolioId")?,
            order_id: required_protocol_string(data, "orderId")?,
            client_order_id: required_protocol_string(data, "clientOrderId")?,
            exchange_type: required_protocol_string(data, "exchangeType")?,
            business_type: required_protocol_string(data, "businessType")?,
            sym: required_protocol_string(data, "sym")?,
            limit_price: required_optional_decimal_string(data, "limitPrice")?,
            order_qty: required_optional_decimal_string(data, "orderQty")?,
            quote_order_qty: required_decimal_string(data, "quoteOrderQty")?,
            side: required_protocol_string(data, "side")?,
            exchange_order_type: required_protocol_string(data, "exchangeOrderType")?,
            time_in_force: required_protocol_string(data, "timeInForce")?,
            executed_qty: required_decimal_string(data, "executedQty")?,
            executed_amount: required_decimal_string(data, "executedAmount")?,
            executed_avg_price: required_decimal_string(data, "executedAvgPrice")?,
            last_executed_qty: required_decimal_string(data, "lastExecutedQty")?,
            last_executed_price: required_decimal_string(data, "lastExecutedPrice")?,
            last_executed_amount: required_decimal_string(data, "lastExecutedAmount")?,
            fee: required_decimal_string(data, "fee")?,
            fee_coin: required_protocol_string(data, "feeCoin")?,
            rebate: required_decimal_string(data, "rebate")?,
            rebate_coin: required_protocol_string(data, "rebateCoin")?,
            order_state: required_protocol_string(data, "orderState")?,
            update_at_ms: required_millis_timestamp(data, "updateAt")?,
            create_at_ms: required_millis_timestamp(data, "createAt")?,
        })
    }
}

impl LtpTradePush {
    pub fn from_data(data: &Value) -> Result<Self> {
        let data = data
            .as_object()
            .ok_or_else(|| anyhow!("LTP Trades push missing object data"))?;
        Ok(Self {
            transaction_id: required_protocol_string(data, "transactionId")?,
            portfolio_id: required_protocol_string(data, "portfolioId")?,
            order_id: required_protocol_string(data, "orderId")?,
            client_order_id: required_protocol_string(data, "clientOrderId")?,
            exchange_type: required_protocol_string(data, "exchangeType")?,
            business_type: required_protocol_string(data, "businessType")?,
            sym: required_protocol_string(data, "sym")?,
            side: required_protocol_string(data, "side")?,
            quantity: required_decimal_string(data, "quantity")?,
            price: required_decimal_string(data, "price")?,
            trading_fee: required_decimal_string(data, "tradingFee")?,
            trading_fee_coin: required_protocol_string(data, "tradingFeeCoin")?,
            rpnl: required_decimal_string(data, "rpnl")?,
            create_at_ms: required_millis_timestamp(data, "createAt")?,
            exec_type: required_protocol_string(data, "execType")?,
        })
    }
}

fn required_protocol_string(data: &serde_json::Map<String, Value>, field: &str) -> Result<String> {
    let value = data
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("LTP user-data field {field} must be a string"))?;
    Ok(value.to_string())
}

fn required_decimal_string(data: &serde_json::Map<String, Value>, field: &str) -> Result<String> {
    let value = required_protocol_string(data, field)?;
    let number = value
        .parse::<f64>()
        .with_context(|| format!("LTP user-data field {field} is not decimal"))?;
    if !number.is_finite() {
        return Err(anyhow!("LTP user-data field {field} is not finite"));
    }
    Ok(value)
}

fn required_optional_decimal_string(
    data: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<String> {
    let value = required_protocol_string(data, field)?;
    if value.is_empty() {
        return Ok(value);
    }
    required_decimal_string(data, field)
}

fn required_millis_timestamp(data: &serde_json::Map<String, Value>, field: &str) -> Result<i64> {
    let value = required_protocol_string(data, field)?;
    let timestamp = value
        .parse::<i64>()
        .with_context(|| format!("LTP user-data field {field} is not an integer timestamp"))?;
    if timestamp <= 0 {
        return Err(anyhow!("LTP user-data field {field} must be positive"));
    }
    Ok(timestamp)
}

pub fn is_text_pong(payload: &str) -> bool {
    payload.trim().eq_ignore_ascii_case("pong")
}

pub fn build_order_payload(
    logical_exchange: Exchange,
    msg: &TradeRequestMsg,
    transport_id: i64,
) -> Result<String> {
    let expected_exchange = match msg.req_type {
        TradeRequestType::BinanceNewUMOrder
        | TradeRequestType::BinanceNewMarginOrder
        | TradeRequestType::BinanceLtpNewSpotOrder
        | TradeRequestType::BinanceWsNewUMOrder
        | TradeRequestType::BinanceWsNewMarginOrder
        | TradeRequestType::BinanceCancelUMOrder
        | TradeRequestType::BinanceCancelMarginOrder
        | TradeRequestType::BinanceLtpCancelSpotOrder
        | TradeRequestType::BinanceWsCancelUMOrder
        | TradeRequestType::BinanceWsCancelMarginOrder
        | TradeRequestType::BinanceModifyUMOrder
        | TradeRequestType::BinanceWsModifyUMOrder => Exchange::Binance,
        TradeRequestType::OkexNewUMOrder
        | TradeRequestType::OkexNewMarginOrder
        | TradeRequestType::OkexCancelUMOrder
        | TradeRequestType::OkexCancelMarginOrder
        | TradeRequestType::OkexModifyUMOrder => Exchange::Okex,
        _ => return Err(anyhow!("unsupported RapidX request type")),
    };
    if logical_exchange != expected_exchange {
        return Err(anyhow!("RapidX request does not match logical exchange"));
    }
    if msg.client_order_id <= 0 {
        return Err(anyhow!(
            "RapidX request requires a positive client order ID"
        ));
    }
    let mut out = String::with_capacity(384);
    match msg.req_type {
        TradeRequestType::BinanceNewUMOrder
        | TradeRequestType::BinanceNewMarginOrder
        | TradeRequestType::BinanceLtpNewSpotOrder
        | TradeRequestType::BinanceWsNewUMOrder
        | TradeRequestType::BinanceWsNewMarginOrder => {
            let (raw, ioc) = msg
                .limit_params()
                .ok_or_else(|| anyhow!("invalid RapidX TIF"))?;
            let params = BinanceNewOrderParamsRef::from_bytes(raw)
                .ok_or_else(|| anyhow!("decode binance new order params failed"))?;
            open_action(&mut out, transport_id, "place_order");
            write_binance_order(&mut out, msg, &params, ioc)?;
        }
        TradeRequestType::BinanceCancelUMOrder
        | TradeRequestType::BinanceCancelMarginOrder
        | TradeRequestType::BinanceLtpCancelSpotOrder
        | TradeRequestType::BinanceWsCancelUMOrder
        | TradeRequestType::BinanceWsCancelMarginOrder => {
            let params = BinanceCancelOrderParams::from_bytes(&msg.params)
                .ok_or_else(|| anyhow!("decode binance cancel order params failed"))?;
            open_action(&mut out, transport_id, "cancel_order");
            let id = if params.orig_client_order_id > 0 {
                params.orig_client_order_id
            } else {
                msg.client_order_id
            };
            field(&mut out, "clientOrderId", id);
        }
        TradeRequestType::BinanceModifyUMOrder | TradeRequestType::BinanceWsModifyUMOrder => {
            let params = BinanceModifyOrderParams::from_bytes(&msg.params)
                .ok_or_else(|| anyhow!("decode binance modify order params failed"))?;
            open_action(&mut out, transport_id, "replace_order");
            write_replace(&mut out, params.order_id, &params.price_qv)?;
        }
        TradeRequestType::OkexNewMarginOrder | TradeRequestType::OkexNewUMOrder => {
            let params = OkexNewOrderRequest {
                header: header_for_msg(msg),
                params: msg.params_bytes(),
            }
            .params_struct()
            .ok_or_else(|| anyhow!("decode okex new order params failed"))?;
            open_action(&mut out, transport_id, "place_order");
            write_okex_order(&mut out, msg.req_type, &params)?;
        }
        TradeRequestType::OkexCancelMarginOrder | TradeRequestType::OkexCancelUMOrder => {
            let params = OkexCancelOrderRequest {
                header: header_for_msg(msg),
                params: msg.params_bytes(),
            }
            .params_struct()
            .ok_or_else(|| anyhow!("decode okex cancel order params failed"))?;
            open_action(&mut out, transport_id, "cancel_order");
            if params.cl_ord_id > 0 {
                field(&mut out, "clientOrderId", params.cl_ord_id);
            } else if params.ord_id > 0 {
                field(&mut out, "orderId", params.ord_id);
            } else {
                field(&mut out, "clientOrderId", msg.client_order_id);
            }
        }
        TradeRequestType::OkexModifyUMOrder => {
            let params = OkexModifyOrderParams::from_bytes(&msg.params)
                .ok_or_else(|| anyhow!("decode okex modify order params failed"))?;
            open_action(&mut out, transport_id, "replace_order");
            write_replace(&mut out, params.ord_id, &params.new_price_qv)?;
        }
        _ => {
            return Err(anyhow!(
                "unsupported LTP ws request type: {:?}",
                msg.req_type
            ))
        }
    }
    out.push_str("}}");
    Ok(out)
}

// Every RapidX value is a JSON string, so the message is written directly.
fn open_action(out: &mut String, transport_id: i64, action: &str) {
    let ts = chrono::Utc::now().timestamp_micros();
    let _ = write!(
        out,
        r#"{{"id":"{transport_id}","action":"{action}","ts":"{ts}","args":{{"#
    );
}

fn field(out: &mut String, name: &str, value: impl std::fmt::Display) {
    if !out.ends_with('{') {
        out.push(',');
    }
    let _ = write!(out, r#""{name}":"{value}""#);
}

fn decimal_field(out: &mut String, name: &str, value: &QuantizedValue) {
    field(out, name, "");
    out.pop();
    let _ = value.write_decimal_to(out);
    out.push('"');
}

fn sym_field(out: &mut String, exchange: &str, business: &str, symbol: &str) -> Result<()> {
    let symbol = normalize_symbol_for_internal(symbol);
    if symbol
        .chars()
        .any(|c| matches!(c, '"' | '\\') || c.is_control())
    {
        return Err(anyhow!("invalid RapidX symbol"));
    }
    let (base, quote) = extract_assets_from_internal_symbol(&symbol);
    field(
        out,
        "sym",
        format_args!("{exchange}_{business}_{base}_{quote}"),
    );
    Ok(())
}

fn write_replace(out: &mut String, order_id: i64, price: &QuantizedValue) -> Result<()> {
    if order_id <= 0 {
        return Err(anyhow!(
            "RapidX replace_order requires an exchange order ID"
        ));
    }
    field(out, "orderId", order_id);
    decimal_field(out, "replacePrice", price);
    Ok(())
}

fn header_for_msg(msg: &TradeRequestMsg) -> TradeRequestHeader {
    TradeRequestHeader {
        msg_type: msg.req_type as u32,
        params_length: msg.params.len() as u32,
        create_time: msg.create_time,
        client_order_id: msg.client_order_id,
    }
}

fn write_binance_order(
    out: &mut String,
    msg: &TradeRequestMsg,
    params: &BinanceNewOrderParamsRef<'_>,
    ioc: bool,
) -> Result<()> {
    if ioc
        && ![params.price_qv, params.quantity_qv].iter().all(|q| {
            let v = q.get_val();
            v.is_finite() && v > 0.
        })
    {
        return Err(anyhow!("RapidX IOC requires limit price and quantity"));
    }
    let business = match msg.req_type {
        TradeRequestType::BinanceLtpNewSpotOrder | TradeRequestType::BinanceWsNewMarginOrder => {
            "SPOT"
        }
        TradeRequestType::BinanceNewMarginOrder => "MARGIN",
        _ => "PERP",
    };
    let cash_market_buy = business != "PERP"
        && params.order_type == OrderType::Market
        && params.side == order_common::Side::Buy;
    if cash_market_buy {
        if params.quote_order_qty_qv.is_zero() || !params.quantity_qv.is_zero() {
            return Err(anyhow!(
                "RapidX cash market buy requires quoteOrderQty and forbids orderQty"
            ));
        }
    } else if !params.quote_order_qty_qv.is_zero() || params.quantity_qv.is_zero() {
        return Err(anyhow!(
            "RapidX order requires orderQty and forbids quoteOrderQty"
        ));
    }
    field(out, "clientOrderId", msg.client_order_id);
    sym_field(out, "BINANCE", business, params.symbol)?;
    field(out, "side", params.side.as_str());
    field(out, "orderType", ltp_order_type(params.order_type)?);
    if cash_market_buy {
        decimal_field(out, "quoteOrderQty", &params.quote_order_qty_qv);
    } else {
        decimal_field(out, "orderQty", &params.quantity_qv);
    }
    if params.order_type.is_limit() {
        decimal_field(out, "limitPrice", &params.price_qv);
        let post_only = business == "PERP" || params.ws_margin_limit_maker;
        field(
            out,
            "timeInForce",
            if ioc {
                "IOC"
            } else if post_only {
                "GTX"
            } else {
                "GTC"
            },
        );
    }
    if params.reduce_only {
        field(out, "reduceOnly", "true");
    }
    Ok(())
}

fn write_okex_order(
    out: &mut String,
    req_type: TradeRequestType,
    params: &OkexNewOrderParams,
) -> Result<()> {
    use crate::okex::OkexOrderType;
    let business = if req_type == TradeRequestType::OkexNewUMOrder {
        "PERP"
    } else {
        "SPOT"
    };
    let time_in_force = match params.order_type {
        OkexOrderType::Market => None,
        OkexOrderType::Ioc => Some("IOC"),
        OkexOrderType::PostOnly | OkexOrderType::MmpAndPostOnly => Some("GTX"),
        OkexOrderType::Fok => Some("FOK"),
        _ => Some("GTC"),
    };
    field(out, "clientOrderId", params.client_order_id);
    sym_field(out, "OKX", business, &params.symbol)?;
    field(out, "side", params.side.as_str());
    field(
        out,
        "orderType",
        if time_in_force.is_some() {
            "LIMIT"
        } else {
            "MARKET"
        },
    );
    decimal_field(out, "orderQty", &params.quantity_qv);
    if let Some(time_in_force) = time_in_force {
        decimal_field(out, "limitPrice", &params.price_qv);
        field(out, "timeInForce", time_in_force);
    }
    if params.reduce_only {
        field(out, "reduceOnly", "true");
    }
    Ok(())
}

fn ltp_order_type(order_type: OrderType) -> Result<&'static str> {
    if order_type.is_limit() {
        Ok("LIMIT")
    } else if order_type.is_market() {
        Ok("MARKET")
    } else {
        Err(anyhow!("LTP backend only supports limit/market orders"))
    }
}

fn parse_i64_value(v: &Value) -> Option<i64> {
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    if let Some(n) = v.as_u64() {
        return i64::try_from(n).ok();
    }
    v.as_str()?.trim().parse::<i64>().ok()
}

fn parse_i32_value(v: &Value) -> Option<i32> {
    if let Some(n) = v.as_i64() {
        return i32::try_from(n).ok();
    }
    if let Some(n) = v.as_u64() {
        return i32::try_from(n).ok();
    }
    v.as_str()?.trim().parse::<i32>().ok()
}

fn parse_f64_value(v: &Value) -> Option<f64> {
    if let Some(n) = v.as_f64() {
        return Some(n);
    }
    if let Some(n) = v.as_i64() {
        return Some(n as f64);
    }
    if let Some(n) = v.as_u64() {
        return Some(n as f64);
    }
    v.as_str()?.trim().parse::<f64>().ok()
}

pub fn ltp_status_for_response(resp: &LtpWsResponse) -> u16 {
    let order_state_failed = resp
        .data
        .get("orderState")
        .and_then(|v| v.as_str())
        .map(|s| matches!(s.to_ascii_uppercase().as_str(), "FAIL" | "REJECT"))
        .unwrap_or(false);
    if order_state_failed || resp.is_amend_failed() || (!resp.is_order_push() && !resp.is_success())
    {
        400
    } else {
        206
    }
}

pub fn warn_if_unsupported_ltp_exchange(exchange: Exchange) -> Result<()> {
    if matches!(exchange, Exchange::Binance | Exchange::Okex) {
        Ok(())
    } else {
        warn!(
            "LTP backend requested for {}, but only binance/okex are supported by current mapping",
            exchange
        );
        Err(anyhow!(
            "LTP backend currently supports logical binance/okex only, got {}",
            exchange
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::trade_request::{BinanceMarginBorrow, BinanceNewOrderParams};
    #[test]
    fn existing_order_acknowledgements_require_a_query() {
        for code in [401009, 401117] {
            let payload = serde_json::json!({"event":"place_order", "code":code});
            assert!(super::LtpWsResponse::from_json_str(&payload.to_string())
                .unwrap()
                .requires_order_query());
        }
        let response =
            super::LtpWsResponse::from_json_str(r#"{"event":"place_order","code":200000}"#)
                .unwrap();
        assert!(!response.requires_order_query());
    }
    use super::*;
    use signal_common::tick_math::QuantizedValue;

    #[test]
    fn builds_login_signature_shape() {
        let creds = LtpCredentials {
            api_key: "key".to_string(),
            secret_key: "secret".to_string(),
        };
        let payload = creds.build_login_payload(true).unwrap();
        let value: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["action"], "login");
        assert_eq!(value["args"]["apiKey"], "key");
        assert_eq!(value["args"]["onlyTrade"], true);
        assert!(value["args"]["sign"].as_str().unwrap().len() == 64);
    }

    #[test]
    fn builds_binance_perp_ltp_order() {
        let params = BinanceNewOrderParams {
            symbol: "BTCUSDT".to_string(),
            side: order_common::Side::Buy,
            order_type: OrderType::Limit,
            quantity_qv: QuantizedValue::from_decimal(0.01).unwrap(),
            quote_order_qty_qv: QuantizedValue::zero(),
            price_qv: QuantizedValue::from_decimal(60000.0).unwrap(),
            reduce_only: true,
            margin_borrow: BinanceMarginBorrow::None,
            ws_response_full: false,
            ws_um_response_result: true,
            ws_margin_limit_maker: false,
        };
        let params = params.to_bytes().unwrap();
        let msg = TradeRequestMsg::create(TradeRequestType::BinanceWsNewUMOrder, 1, 123, &params)
            .expect("trade request msg");
        let payload = build_order_payload(Exchange::Binance, &msg, 9).unwrap();
        let value: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["id"], "9");
        assert_eq!(value["action"], "place_order");
        let ts = value["ts"].as_str().expect("microsecond action timestamp");
        assert!(ts.parse::<i64>().unwrap() > 1_000_000_000_000_000);
        assert_eq!(value["args"]["clientOrderId"], "123");
        assert_eq!(value["args"]["sym"], "BINANCE_PERP_BTC_USDT");
        assert_eq!(value["args"]["timeInForce"], "GTX");
        assert_eq!(value["args"]["reduceOnly"], "true");
    }

    #[test]
    fn okx_orders_keep_every_field() {
        use crate::okex::{OkexNewOrderParams, OkexOrderType};
        let q = |value| QuantizedValue::from_decimal(value).unwrap();
        let params = OkexNewOrderParams {
            side: order_common::Side::Sell,
            order_type: OkexOrderType::PostOnly,
            reduce_only: true,
            quantity_qv: q(3.0),
            price_qv: q(0.00012),
            symbol: "BTC-USDT-SWAP".into(),
            client_order_id: 7,
        }
        .to_bytes()
        .unwrap();
        let msg = TradeRequestMsg::create(TradeRequestType::OkexNewUMOrder, 1, 7, &params).unwrap();
        let payload = build_order_payload(Exchange::Okex, &msg, 9).unwrap();
        let value: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["id"], "9");
        assert_eq!(value["action"], "place_order");
        assert_eq!(
            value["args"],
            serde_json::json!({
                "clientOrderId": "7", "sym": "OKX_PERP_BTC_USDT", "side": "SELL",
                "orderType": "LIMIT", "orderQty": "3", "limitPrice": "0.00012",
                "timeInForce": "GTX", "reduceOnly": "true"
            })
        );
    }

    #[test]
    fn distinguishes_binance_spot_and_margin_and_honors_post_only() {
        let params = BinanceNewOrderParams {
            symbol: "XRPUSDT".to_string(),
            side: order_common::Side::Buy,
            order_type: OrderType::Limit,
            quantity_qv: QuantizedValue::from_decimal(10.0).unwrap(),
            quote_order_qty_qv: QuantizedValue::zero(),
            price_qv: QuantizedValue::from_decimal(0.5).unwrap(),
            reduce_only: false,
            margin_borrow: BinanceMarginBorrow::None,
            ws_response_full: false,
            ws_um_response_result: false,
            ws_margin_limit_maker: true,
        };
        let params = params.to_bytes().unwrap();
        for (req_type, expected_sym) in [
            (
                TradeRequestType::BinanceLtpNewSpotOrder,
                "BINANCE_SPOT_XRP_USDT",
            ),
            (
                TradeRequestType::BinanceNewMarginOrder,
                "BINANCE_MARGIN_XRP_USDT",
            ),
        ] {
            let msg = TradeRequestMsg::create(req_type, 1, 123, &params).unwrap();
            let payload = build_order_payload(Exchange::Binance, &msg, 9).unwrap();
            let value: Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(value["args"]["sym"], expected_sym);
            assert_eq!(value["args"]["timeInForce"], "GTX");
        }
    }

    #[test]
    fn binance_cash_market_buy_uses_quote_quantity_only() {
        let params = BinanceNewOrderParams {
            symbol: "XRPUSDT".to_string(),
            side: order_common::Side::Buy,
            order_type: OrderType::Market,
            quantity_qv: QuantizedValue::zero(),
            quote_order_qty_qv: QuantizedValue::from_decimal(5.5).unwrap(),
            price_qv: QuantizedValue::zero(),
            reduce_only: false,
            margin_borrow: BinanceMarginBorrow::None,
            ws_response_full: false,
            ws_um_response_result: false,
            ws_margin_limit_maker: false,
        };
        for req_type in [
            TradeRequestType::BinanceLtpNewSpotOrder,
            TradeRequestType::BinanceNewMarginOrder,
        ] {
            let msg = TradeRequestMsg::create(req_type, 1, 123, &params.to_bytes().unwrap())
                .expect("trade request");
            let payload = build_order_payload(Exchange::Binance, &msg, 9).unwrap();
            let value: Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(value["args"]["quoteOrderQty"], "5.5");
            assert!(value["args"].get("orderQty").is_none());
            assert!(value["args"].get("timeInForce").is_none());
        }

        let mut invalid = params;
        invalid.side = order_common::Side::Sell;
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceLtpNewSpotOrder,
            1,
            124,
            &invalid.to_bytes().unwrap(),
        )
        .expect("trade request");
        assert!(build_order_payload(Exchange::Binance, &msg, 10).is_err());
    }

    #[test]
    fn parses_order_push_status() {
        let payload = r#"{"channel":"Orders","instId":"BINANCE_PERP_ETH_USDT","data":{"orderId":"1703213979730000","clientOrderId":"123","orderState":"FILLED","executedQty":"0.01","lastExecutedPrice":"2346","updateAt":"1703213979731"}}"#;
        let resp = LtpWsResponse::from_json_str(payload).unwrap();
        assert!(resp.is_order_push());
        assert_eq!(resp.client_order_id_i64(), Some(123));
        assert_eq!(resp.order_status_u8(), OrderStatus::Filled.to_u8());
        assert_eq!(resp.order_update_time_ms(), 1703213979731);
    }

    #[test]
    fn requires_action_specific_success_codes() {
        let login = LtpWsResponse::from_json_str(r#"{"event":"login","code":0}"#).unwrap();
        assert!(login.is_success());
        let login_action_code =
            LtpWsResponse::from_json_str(r#"{"event":"login","code":200000}"#).unwrap();
        assert!(!login_action_code.is_success());
        let action =
            LtpWsResponse::from_json_str(r#"{"event":"place_order","code":200000,"data":{}}"#)
                .unwrap();
        assert!(action.is_success());
        let missing_code =
            LtpWsResponse::from_json_str(r#"{"event":"place_order","data":{}}"#).unwrap();
        assert!(!missing_code.is_success());
    }

    #[test]
    fn builds_binance_and_okx_replace_order_payloads() {
        let binance = BinanceModifyOrderParams::with_price(
            "BTCUSDT",
            order_common::Side::Buy,
            QuantizedValue::from_decimal(0.01).unwrap(),
            QuantizedValue::from_decimal(60_001.0).unwrap(),
            77,
            123,
            None,
        );
        let msg = TradeRequestMsg::create(
            TradeRequestType::BinanceWsModifyUMOrder,
            1,
            123,
            &binance.to_bytes().unwrap(),
        )
        .unwrap();
        let value: Value =
            serde_json::from_str(&build_order_payload(Exchange::Binance, &msg, 9).unwrap())
                .unwrap();
        assert_eq!(value["action"], "replace_order");
        assert_eq!(value["args"]["orderId"], "77");
        assert_eq!(value["args"]["replacePrice"], "60001");

        let okx = OkexModifyOrderParams {
            ord_id: 88,
            cl_ord_id: 124,
            new_price_qv: QuantizedValue::from_decimal(2_345.5).unwrap(),
            inst_id: "BTC-USDT-SWAP".to_string(),
        };
        let msg = TradeRequestMsg::create(
            TradeRequestType::OkexModifyUMOrder,
            1,
            124,
            &okx.to_bytes().unwrap(),
        )
        .unwrap();
        let value: Value =
            serde_json::from_str(&build_order_payload(Exchange::Okex, &msg, 10).unwrap()).unwrap();
        assert_eq!(value["action"], "replace_order");
        assert_eq!(value["args"]["orderId"], "88");
        assert_eq!(value["args"]["replacePrice"], "2345.5");
    }

    #[test]
    fn recognizes_replace_ack_and_async_failure() {
        let ack = LtpWsResponse::from_json_str(
            r#"{"id":"9","event":"replace_order","code":200000,"data":{"orderId":"77","orderState":"OPEN"}}"#,
        )
        .unwrap();
        assert!(ack.is_trade_ack());
        assert!(ack.is_success());
        assert!(ack.action_matches_request(TradeRequestType::BinanceWsModifyUMOrder));

        let rejected = LtpWsResponse::from_json_str(
            r#"{"id":"9","event":"error","code":"60009","msg":"ReplaceOrder failed."}"#,
        )
        .unwrap();
        assert!(rejected.is_trade_ack());
        assert!(!rejected.is_success());
        assert!(rejected.action_matches_request(TradeRequestType::OkexModifyUMOrder));
        assert_eq!(ltp_status_for_response(&rejected), 400);

        let failed = LtpWsResponse::from_json_str(
            r#"{"channel":"Orders","data":{"action":"AMEND_FAILED","orderState":"OPEN"}}"#,
        )
        .unwrap();
        assert!(failed.is_amend_failed());
        assert_eq!(ltp_status_for_response(&failed), 400);
        assert_ne!(failed.error_code_for_trade_response(), 0);
    }

    #[test]
    fn parses_documented_order_and_trade_pushes_without_lossy_coercion() {
        let order = parse_ltp_user_data(
            r#"{"channel":"Orders","data":{"portfolioId":"1702884522340000","orderId":"1703213979730000","clientOrderId":"abc123","exchangeType":"BINANCE","businessType":"PERP","sym":"BINANCE_PERP_ETH_USDT","limitPrice":"2346.00000001","orderQty":"0.01","quoteOrderQty":"0","side":"BUY","exchangeOrderType":"LIMIT","timeInForce":"GTC","executedQty":"0","executedAmount":"0","executedAvgPrice":"0","lastExecutedQty":"0","lastExecutedPrice":"0","lastExecutedAmount":"0","fee":"10","feeCoin":"USDT","rebate":"0.1","rebateCoin":"USDT","orderState":"NEW","updateAt":"1703213979731","createAt":"1703213979731"}}"#,
        )
        .unwrap();
        let Some(LtpUserData::Order(order)) = order else {
            panic!("expected order push");
        };
        assert_eq!(order.order_id, "1703213979730000");
        assert_eq!(order.client_order_id, "abc123");
        assert_eq!(order.limit_price, "2346.00000001");
        assert_eq!(order.fee_coin, "USDT");
        assert_eq!(order.update_at_ms, 1_703_213_979_731);

        let trade = parse_ltp_user_data(
            r#"{"channel":"Trades","data":{"transactionId":"38132969466022978","portfolioId":"2066376093138754","orderId":"2104172237333826","exchangeType":"BINANCE","businessType":"PERP","sym":"BINANCE_PERP_APT_USDT","side":"BUY","quantity":"4","price":"2.24509925","tradingFee":"-0.00089804","tradingFeeCoin":"USDT","rpnl":"0","clientOrderId":"abc123","createAt":"1763977805203","execType":"MAKER"}}"#,
        )
        .unwrap();
        let Some(LtpUserData::Trade(trade)) = trade else {
            panic!("expected trade push");
        };
        assert_eq!(trade.transaction_id, "38132969466022978");
        assert_eq!(trade.trading_fee, "-0.00089804");
        assert_eq!(trade.trading_fee_coin, "USDT");
        assert_eq!(trade.create_at_ms, 1_763_977_805_203);
    }

    #[test]
    fn rejects_lossy_or_incomplete_user_data() {
        let err = parse_ltp_user_data(r#"{"channel":"Trades","data":{"transactionId":1}}"#)
            .expect_err("numeric protocol identity must not be coerced");
        assert!(err.to_string().contains("transactionId"));
    }
}
