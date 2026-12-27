use crate::order_expiry::{self, OrderExpiry};
use crate::query_request::{QueryRequestMsg, QueryRequestType};
use crate::trade_request::{
    GateCancelOrderParamsRef, GateNewOrderParamsRef, TradeRequestMsg, TradeRequestType,
};
use account_common::gate_auth::GateCredentials;
use anyhow::{anyhow, Context, Result};
use hmac::{Hmac, Mac};
use order_common::{OrderType, Side};
use serde_json::{json, Value};
use sha2::Sha512;
use signal_common::tick_math::QuantizedValue;
use std::fmt::Write as _;

type HmacSha512 = Hmac<Sha512>;

const CHANNEL_SPOT_LOGIN: &str = "spot.login";
const CHANNEL_FUTURES_LOGIN: &str = "futures.login";
const CHANNEL_SPOT_ORDER_PLACE: &str = "spot.order_place";
const CHANNEL_SPOT_ORDER_CANCEL: &str = "spot.order_cancel";
const CHANNEL_SPOT_ORDER_STATUS: &str = "spot.order_status";
const CHANNEL_FUTURES_ORDER_PLACE: &str = "futures.order_place";
const CHANNEL_FUTURES_ORDER_CANCEL: &str = "futures.order_cancel";
pub(crate) const CHANNEL_FUTURES_ORDER_AMEND: &str = "futures.order_amend";
const CHANNEL_FUTURES_ORDER_STATUS: &str = "futures.order_status";
const EVENT_API: &str = "api";

fn sign_ws_api(
    secret: &str,
    event: &str,
    channel: &str,
    req_param: &str,
    timestamp: i64,
) -> String {
    let sign_str = format!("{event}\n{channel}\n{req_param}\n{timestamp}");
    let mut mac = HmacSha512::new_from_slice(secret.as_bytes()).expect("invalid secret");
    mac.update(sign_str.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateWsKind {
    SpotUnified,
    FuturesUsdt,
}

impl GateWsKind {
    pub fn login_channel(self) -> &'static str {
        match self {
            GateWsKind::SpotUnified => CHANNEL_SPOT_LOGIN,
            GateWsKind::FuturesUsdt => CHANNEL_FUTURES_LOGIN,
        }
    }

    pub fn default_request_type(self) -> TradeRequestType {
        match self {
            GateWsKind::SpotUnified => TradeRequestType::GateUnifiedNewOrder,
            GateWsKind::FuturesUsdt => TradeRequestType::GateFuturesNewOrder,
        }
    }
}

pub fn build_login_message(creds: &GateCredentials) -> (String, String) {
    build_login_message_with_kind(creds, GateWsKind::SpotUnified)
}

pub fn build_login_message_with_kind(
    creds: &GateCredentials,
    kind: GateWsKind,
) -> (String, String) {
    let ts_s = chrono::Utc::now().timestamp();
    let req_id = format!("login-{}", chrono::Utc::now().timestamp_millis());
    let login_channel = kind.login_channel();
    let signature = sign_ws_api(&creds.secret_key, EVENT_API, login_channel, "", ts_s);
    let payload = json!({
        "time": ts_s,
        "channel": login_channel,
        "event": EVENT_API,
        "payload": {
            "req_id": req_id,
            "api_key": creds.api_key,
            "signature": signature,
            "timestamp": ts_s.to_string(),
        }
    });
    let msg = serde_json::to_string(&payload).expect("gate login json");
    (msg, req_id)
}

pub fn build_api_payload(msg: &TradeRequestMsg, transport_id: i64) -> Result<String> {
    build_api_payload_with_window(msg, transport_id, order_expiry::gate_window_ms())
}

fn build_api_payload_with_window(
    msg: &TradeRequestMsg,
    transport_id: i64,
    expiry_window_ms: Option<u64>,
) -> Result<String> {
    let channel = match msg.req_type {
        TradeRequestType::GateUnifiedNewOrder => CHANNEL_SPOT_ORDER_PLACE,
        TradeRequestType::GateUnifiedCancelOrder => CHANNEL_SPOT_ORDER_CANCEL,
        TradeRequestType::GateFuturesNewOrder => CHANNEL_FUTURES_ORDER_PLACE,
        TradeRequestType::GateFuturesCancelOrder => CHANNEL_FUTURES_ORDER_CANCEL,
        TradeRequestType::GateFuturesModifyOrder => CHANNEL_FUTURES_ORDER_AMEND,
        _ => return Err(anyhow!("unsupported gate request type: {:?}", msg.req_type)),
    };

    let ts_s = chrono::Utc::now().timestamp();
    let mut out = String::with_capacity(256 + msg.params.len());
    write!(out, "{{\"time\":{},\"channel\":", ts_s).expect("write gate ws time");
    push_json_string(&mut out, channel);
    out.push_str(",\"event\":");
    push_json_string(&mut out, EVENT_API);
    out.push_str(",\"payload\":{\"req_id\":\"");
    write!(out, "{}", transport_id).expect("write gate transport id");
    out.push_str("\",\"req_param\":{");
    let mut expiry: Option<OrderExpiry> = None;

    match msg.req_type {
        TradeRequestType::GateUnifiedNewOrder => {
            let params = GateNewOrderParamsRef::from_bytes(&msg.params).ok_or_else(|| {
                anyhow!(
                    "Gate unified WS new order requires typed params, req_type={:?}",
                    msg.req_type
                )
            })?;
            if params.reduce_only
                && params.order_type == OrderType::Market
                && params.side == Side::Buy
                && params.price_qv.get_val() <= 0.0
            {
                return Err(anyhow!(
                    "Gate reducing spot market buy requires an IOC protection price"
                ));
            }
            push_gate_unified_new_req_param(&mut out, &params, msg.client_order_id);
            expiry = order_expiry::for_order(
                expiry_window_ms,
                msg.create_time,
                params.order_type,
                params.reduce_only,
            );
        }
        TradeRequestType::GateFuturesNewOrder => {
            let (raw, ioc) = msg
                .limit_params()
                .ok_or_else(|| anyhow!("invalid Gate TIF"))?;
            let params = GateNewOrderParamsRef::from_bytes(raw).ok_or_else(|| {
                anyhow!(
                    "Gate futures WS new order requires typed params, req_type={:?}",
                    msg.req_type
                )
            })?;
            if ioc
                && ![params.price_qv, params.quantity_qv].iter().all(|q| {
                    let v = q.get_val();
                    v.is_finite() && v > 0.
                })
            {
                return Err(anyhow!("Gate IOC requires limit price and quantity"));
            }
            push_gate_futures_new_req_param(&mut out, &params, msg.client_order_id, ioc);
            expiry = order_expiry::for_order(
                expiry_window_ms,
                msg.create_time,
                params.order_type,
                params.reduce_only,
            );
        }
        TradeRequestType::GateUnifiedCancelOrder => {
            let params = GateCancelOrderParamsRef::from_bytes(&msg.params).ok_or_else(|| {
                anyhow!(
                    "Gate unified WS cancel order requires typed params, req_type={:?}",
                    msg.req_type
                )
            })?;
            push_gate_unified_cancel_req_param(&mut out, &params);
        }
        TradeRequestType::GateFuturesModifyOrder => {
            let params = crate::trade_request::FuturesReprice::parse(msg)
                .context("invalid Gate futures amendment")?;
            let mut first = true;
            push_i64_prefixed_text_field(&mut out, "order_id", "", params.order_id, &mut first);
            push_json_field(&mut out, "settle", "USDT", &mut first);
            push_qv_json_field(&mut out, "price", params.price, &mut first);
        }
        TradeRequestType::GateFuturesCancelOrder => {
            let params = GateCancelOrderParamsRef::from_bytes(&msg.params).ok_or_else(|| {
                anyhow!(
                    "Gate futures WS cancel order requires typed params, req_type={:?}",
                    msg.req_type
                )
            })?;
            push_gate_futures_cancel_req_param(&mut out, &params);
        }
        _ => unreachable!("unsupported gate request type checked above"),
    }

    out.push('}');
    if let Some(expiry) = expiry {
        // Only OMS 3.0 accounts honour these; both values are microsecond strings.
        write!(
            out,
            ",\"req_header\":{{\"X-Gate-Client-Send-Us\":\"{}\",\"X-Gate-Timeout-Window-Us\":\"{}\"}}",
            expiry.created_us,
            expiry.window_ms * 1_000
        )
        .expect("write gate request timeout");
    }
    out.push_str("}}");
    Ok(out)
}

fn push_gate_unified_new_req_param(
    out: &mut String,
    params: &GateNewOrderParamsRef<'_>,
    client_order_id: i64,
) {
    let mut first = true;
    let base_ioc_buy =
        params.reduce_only && params.order_type == OrderType::Market && params.side == Side::Buy;
    push_i64_prefixed_text_field(out, "text", "t-", client_order_id, &mut first);
    push_json_field(out, "currency_pair", params.symbol, &mut first);
    push_json_field(
        out,
        "type",
        if params.order_type.is_limit() || base_ioc_buy {
            "limit"
        } else {
            "market"
        },
        &mut first,
    );
    push_json_field(out, "account", "unified", &mut first);
    push_json_field(out, "side", params.side.as_str_lower(), &mut first);
    push_qv_json_field(out, "amount", params.quantity_qv, &mut first);
    if base_ioc_buy {
        push_bool_field(out, "auto_repay", true, &mut first);
    } else if params.auto_borrow_repay {
        push_bool_field(out, "auto_borrow", true, &mut first);
        push_bool_field(out, "auto_repay", true, &mut first);
    }
    if params.order_type.is_limit() || base_ioc_buy {
        push_qv_json_field(out, "price", params.price_qv, &mut first);
        push_json_field(
            out,
            "time_in_force",
            if base_ioc_buy { "ioc" } else { "poc" },
            &mut first,
        );
    } else {
        push_json_field(out, "time_in_force", "ioc", &mut first);
    }
}

fn push_gate_futures_new_req_param(
    out: &mut String,
    params: &GateNewOrderParamsRef<'_>,
    client_order_id: i64,
    ioc: bool,
) {
    let mut first = true;
    push_i64_prefixed_text_field(out, "text", "t-", client_order_id, &mut first);
    push_json_field(out, "contract", params.symbol, &mut first);
    push_json_field(out, "account", "unified", &mut first);
    push_qv_json_field_with_sign(
        out,
        "size",
        params.quantity_qv,
        params.side.is_sell(),
        &mut first,
    );
    if params.order_type.is_limit() {
        push_qv_json_field(out, "price", params.price_qv, &mut first);
        push_json_field(out, "tif", if ioc { "ioc" } else { "poc" }, &mut first);
    } else {
        push_json_field(out, "price", "0", &mut first);
        push_json_field(out, "tif", "ioc", &mut first);
    }
    if params.reduce_only {
        push_bool_field(out, "reduce_only", true, &mut first);
    }
}

fn push_gate_unified_cancel_req_param(out: &mut String, params: &GateCancelOrderParamsRef<'_>) {
    let mut first = true;
    push_json_field(out, "order_id", params.order_id, &mut first);
    push_json_field(out, "currency_pair", params.symbol, &mut first);
    push_json_field(out, "account", "unified", &mut first);
}

fn push_gate_futures_cancel_req_param(out: &mut String, params: &GateCancelOrderParamsRef<'_>) {
    let mut first = true;
    push_json_field(out, "order_id", params.order_id, &mut first);
    push_json_field(out, "contract", params.symbol, &mut first);
}

fn push_json_field(out: &mut String, key: &str, value: &str, first: &mut bool) {
    if !*first {
        out.push(',');
    }
    *first = false;
    push_json_string(out, key);
    out.push(':');
    push_json_string(out, value);
}

fn push_qv_json_field(out: &mut String, key: &str, value: QuantizedValue, first: &mut bool) {
    push_qv_json_field_with_sign(out, key, value, false, first);
}

fn push_qv_json_field_with_sign(
    out: &mut String,
    key: &str,
    value: QuantizedValue,
    negative: bool,
    first: &mut bool,
) {
    if !*first {
        out.push(',');
    }
    *first = false;
    push_json_string(out, key);
    out.push_str(":\"");
    if negative && !value.is_zero() {
        out.push('-');
    }
    value
        .write_decimal_to(out)
        .expect("write quantized decimal to String cannot fail");
    out.push('"');
}

fn push_i64_prefixed_text_field(
    out: &mut String,
    key: &str,
    prefix: &str,
    value: i64,
    first: &mut bool,
) {
    if !*first {
        out.push(',');
    }
    *first = false;
    push_json_string(out, key);
    out.push_str(":\"");
    out.push_str(prefix);
    write!(out, "{}", value).expect("write gate integer field");
    out.push('"');
}

fn push_bool_field(out: &mut String, key: &str, value: bool, first: &mut bool) {
    if !*first {
        out.push(',');
    }
    *first = false;
    push_json_string(out, key);
    out.push(':');
    out.push_str(if value { "true" } else { "false" });
}

fn push_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if c <= '\u{1f}' => {
                write!(out, "\\u{:04x}", c as u32).expect("write json escape");
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn build_query_payload(msg: &QueryRequestMsg, transport_id: i64) -> Result<String> {
    let channel = match msg.req_type {
        QueryRequestType::GateUnifiedOrderQuery => CHANNEL_SPOT_ORDER_STATUS,
        QueryRequestType::GateFuturesOrderQuery => CHANNEL_FUTURES_ORDER_STATUS,
        _ => return Err(anyhow!("unsupported gate query type: {:?}", msg.req_type)),
    };

    let req_param: Value =
        serde_json::from_slice(&msg.params).with_context(|| "invalid gate query req_param json")?;

    let ts_s = chrono::Utc::now().timestamp();
    let payload = json!({
        "time": ts_s,
        "channel": channel,
        "event": EVENT_API,
        "payload": {
            "req_id": transport_id.to_string(),
            "req_param": req_param,
        }
    });
    serde_json::to_string(&payload).with_context(|| "serialize gate ws query payload")
}

#[cfg(test)]
mod tests {
    use super::{build_api_payload, build_api_payload_with_window};
    use crate::trade_request::{
        GateCancelOrderParams, GateNewOrderParams, TradeRequestMsg, TradeRequestType,
    };
    use order_common::{OrderType, Side};
    use serde_json::{json, Value};
    use signal_common::tick_math::QuantizedValue;

    #[test]
    fn reducing_spot_buy_is_base_quantity_ioc_without_new_borrow() {
        let params = GateNewOrderParams {
            symbol: "ALPINE_USDT".to_string(),
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity_qv: QuantizedValue::from_parts(1, -1, 125),
            price_qv: QuantizedValue::from_parts(1, -4, 4269),
            reduce_only: true,
            auto_borrow_repay: true,
        };
        let raw = params.to_bytes().unwrap();
        let msg = trade_msg(TradeRequestType::GateUnifiedNewOrder, 123, &raw);
        let value: Value = serde_json::from_str(&build_api_payload(&msg, 999).unwrap()).unwrap();
        let body = &value["payload"]["req_param"];
        assert_eq!(body["type"], "limit");
        assert_eq!(body["time_in_force"], "ioc");
        assert_eq!(body["amount"], "12.5");
        assert_eq!(body["price"], "0.4269");
        assert!(body.get("auto_borrow").is_none());
        assert_eq!(body["auto_repay"], true);
        let invalid = GateNewOrderParams {
            price_qv: QuantizedValue::zero(),
            ..params
        };
        let raw = invalid.to_bytes().unwrap();
        let msg = trade_msg(TradeRequestType::GateUnifiedNewOrder, 123, &raw);
        assert!(build_api_payload(&msg, 999).is_err());
    }

    fn trade_msg(
        req_type: TradeRequestType,
        client_order_id: i64,
        params: &[u8],
    ) -> TradeRequestMsg {
        TradeRequestMsg::create(req_type, 0, client_order_id, params).expect("trade request msg")
    }

    #[test]
    fn builds_gate_unified_order_payload_from_typed_params() {
        let params = GateNewOrderParams {
            symbol: "BTC_USDT".to_string(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity_qv: QuantizedValue::from_parts(1, -3, 10),
            price_qv: QuantizedValue::from_parts(1, 0, 100000),
            reduce_only: false,
            auto_borrow_repay: true,
        };
        let params = params.to_bytes().expect("typed params");
        let msg = trade_msg(TradeRequestType::GateUnifiedNewOrder, 123, &params);

        let payload = build_api_payload(&msg, 999).expect("payload");
        let val: Value = serde_json::from_str(&payload).expect("json");
        let req_param = &val["payload"]["req_param"];
        assert_eq!(val["channel"], json!("spot.order_place"));
        assert_eq!(val["payload"]["req_id"], json!("999"));
        assert_eq!(req_param["text"], json!("t-123"));
        assert_eq!(req_param["currency_pair"], json!("BTC_USDT"));
        assert_eq!(req_param["account"], json!("unified"));
        assert_eq!(req_param["amount"], json!("0.010"));
        assert_eq!(req_param["auto_borrow"], json!(true));
        assert_eq!(req_param["time_in_force"], json!("poc"));
    }

    #[test]
    fn request_timeout_is_added_only_to_opening_limit_orders() {
        let payload = |req_type, order_type, reduce_only, window| -> Value {
            let params = GateNewOrderParams {
                symbol: "BTC_USDT".to_string(),
                side: Side::Sell,
                order_type,
                quantity_qv: QuantizedValue::from_parts(1, -3, 10),
                price_qv: QuantizedValue::from_parts(1, 0, 100000),
                reduce_only,
                auto_borrow_repay: false,
            }
            .to_bytes()
            .unwrap();
            let msg =
                TradeRequestMsg::create(req_type, 1_700_000_000_123_456, 123, &params).unwrap();
            serde_json::from_str(&build_api_payload_with_window(&msg, 999, window).unwrap())
                .unwrap()
        };

        for req_type in [
            TradeRequestType::GateUnifiedNewOrder,
            TradeRequestType::GateFuturesNewOrder,
        ] {
            let val = payload(req_type, OrderType::Limit, false, Some(500));
            assert_eq!(
                val["payload"]["req_header"],
                json!({
                    "X-Gate-Client-Send-Us": "1700000000123456",
                    "X-Gate-Timeout-Window-Us": "500000",
                })
            );
            assert_eq!(val["payload"]["req_param"]["text"], json!("t-123"));
            for val in [
                payload(req_type, OrderType::Limit, false, None),
                payload(req_type, OrderType::Limit, true, Some(500)),
                payload(req_type, OrderType::Market, false, Some(500)),
            ] {
                assert!(val["payload"].get("req_header").is_none());
            }
        }
    }

    #[test]
    fn builds_gate_unified_market_order_with_ioc() {
        let params = GateNewOrderParams {
            symbol: "BTC_USDT".to_string(),
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity_qv: QuantizedValue::from_parts(1, -3, 10),
            price_qv: QuantizedValue::zero(),
            reduce_only: true,
            auto_borrow_repay: false,
        };
        let params = params.to_bytes().expect("typed params");
        let msg = trade_msg(TradeRequestType::GateUnifiedNewOrder, 123, &params);

        let payload = build_api_payload(&msg, 999).expect("payload");
        let val: Value = serde_json::from_str(&payload).expect("json");
        let req_param = &val["payload"]["req_param"];
        assert_eq!(val["channel"], json!("spot.order_place"));
        assert_eq!(req_param["type"], json!("market"));
        assert_eq!(req_param["side"], json!("sell"));
        assert_eq!(req_param["amount"], json!("0.010"));
        assert_eq!(req_param["time_in_force"], json!("ioc"));
        assert!(req_param.get("reduce_only").is_none());
    }

    #[test]
    fn builds_gate_futures_order_payload_from_typed_params() {
        let params = GateNewOrderParams {
            symbol: "BTC_USDT".to_string(),
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity_qv: QuantizedValue::from_parts(1, -3, 10),
            price_qv: QuantizedValue::from_parts(1, 0, 100000),
            reduce_only: true,
            auto_borrow_repay: false,
        };
        let params = params.to_bytes().expect("typed params");
        let msg = trade_msg(TradeRequestType::GateFuturesNewOrder, 123, &params);

        let payload = build_api_payload(&msg, 999).expect("payload");
        let val: Value = serde_json::from_str(&payload).expect("json");
        let req_param = &val["payload"]["req_param"];
        assert_eq!(val["channel"], json!("futures.order_place"));
        assert_eq!(req_param["text"], json!("t-123"));
        assert_eq!(req_param["contract"], json!("BTC_USDT"));
        assert_eq!(req_param["size"], json!("-0.010"));
        assert_eq!(req_param["price"], json!("0"));
        assert_eq!(req_param["tif"], json!("ioc"));
        assert_eq!(req_param["reduce_only"], json!(true));
    }

    #[test]
    fn builds_gate_unified_cancel_payload_from_typed_params() {
        let params = GateCancelOrderParams {
            symbol: "BTC_USDT".to_string(),
            order_id: "abc".to_string(),
        };
        let params = params.to_bytes().expect("typed params");
        let msg = trade_msg(TradeRequestType::GateUnifiedCancelOrder, 123, &params);

        let payload = build_api_payload(&msg, 999).expect("payload");
        let val: Value = serde_json::from_str(&payload).expect("json");
        let req_param = &val["payload"]["req_param"];
        assert_eq!(val["channel"], json!("spot.order_cancel"));
        assert_eq!(req_param["order_id"], json!("abc"));
        assert_eq!(req_param["currency_pair"], json!("BTC_USDT"));
        assert_eq!(req_param["account"], json!("unified"));
    }

    #[test]
    fn rejects_gate_raw_json_params() {
        let msg = trade_msg(
            TradeRequestType::GateUnifiedNewOrder,
            123,
            br#"{"currency_pair":"BTC_USDT","side":"buy","amount":"0.01"}"#,
        );

        let err = build_api_payload(&msg, 999).expect_err("raw json must be rejected");
        assert!(err.to_string().contains("requires typed params"));
    }
}
