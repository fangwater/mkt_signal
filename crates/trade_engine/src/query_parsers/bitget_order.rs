use order_common::OrderExecutionStatus;
use order_common::TimeInForce;
use serde::Deserialize;

use super::binance_um_order::BinanceUmOrderQueryResp;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BitgetOrderQueryParseErrorKind {
    OrderNotFound,
    Other,
}

#[derive(Debug, Clone)]
pub enum BitgetOrderQueryParseResult {
    Success(BinanceUmOrderQueryResp),
    Error {
        kind: BitgetOrderQueryParseErrorKind,
        code: i32,
        msg: String,
    },
}

#[derive(Debug, Deserialize)]
struct BitgetOrderQueryOuter {
    #[serde(default)]
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Option<BitgetOrderQueryItem>,
}

#[derive(Debug, Deserialize)]
struct BitgetOrderQueryItem {
    #[serde(default, rename = "cumExecQty")]
    cum_exec_qty: String,
    #[serde(default, rename = "avgPrice")]
    avg_price: String,
    #[serde(default)]
    price: String,
    #[serde(default, rename = "orderId")]
    order_id: String,
    #[serde(default, rename = "orderStatus")]
    order_status: String,
    #[serde(default, rename = "timeInForce")]
    time_in_force: String,
    #[serde(default, rename = "updatedTime")]
    updated_time: String,
}

fn parse_f64_str(v: &str) -> f64 {
    v.trim().parse::<f64>().unwrap_or(0.0)
}

fn parse_i64_str(v: &str) -> i64 {
    v.trim().parse::<i64>().unwrap_or(0)
}

fn status_to_u8(state: &str, filled: f64) -> Option<u8> {
    let status = match state.to_ascii_lowercase().as_str() {
        "new" | "init" | "live" => OrderExecutionStatus::Create,
        "partially_filled" | "partially-filled" | "partial-fill" | "partiallyfilled"
            if filled > 0.0 =>
        {
            OrderExecutionStatus::Create
        }
        "filled" | "full-fill" if filled > 0.0 => OrderExecutionStatus::Filled,
        "cancelled" | "canceled" => OrderExecutionStatus::Cancelled,
        "expired" if filled > 0.0 => OrderExecutionStatus::Cancelled,
        "rejected" | "expired" if filled == 0.0 => OrderExecutionStatus::Rejected,
        _ => return None,
    };
    Some(status.to_u8())
}

fn tif_to_u8(raw: &str) -> u8 {
    match raw.to_ascii_lowercase().as_str() {
        "fok" => TimeInForce::FOK.to_u8(),
        "ioc" => TimeInForce::IOC.to_u8(),
        "post_only" | "post-only" => TimeInForce::GTX.to_u8(),
        _ => TimeInForce::GTC.to_u8(),
    }
}

fn response_price(item: &BitgetOrderQueryItem) -> f64 {
    let avg = parse_f64_str(&item.avg_price);
    if avg > 0.0 {
        return avg;
    }
    parse_f64_str(&item.price)
}

pub fn parse_bitget_order_query_json(json: &str) -> BitgetOrderQueryParseResult {
    let outer: BitgetOrderQueryOuter = match serde_json::from_str(json) {
        Ok(v) => v,
        Err(_) => {
            return BitgetOrderQueryParseResult::Error {
                kind: BitgetOrderQueryParseErrorKind::Other,
                code: 0,
                msg: String::new(),
            };
        }
    };

    let malformed = || BitgetOrderQueryParseResult::Error {
        kind: BitgetOrderQueryParseErrorKind::Other,
        code: 0,
        msg: "invalid Bitget order response".to_string(),
    };
    let Ok(code) = outer.code.trim().parse::<i32>() else {
        return malformed();
    };
    if code != 0 {
        let kind = match code {
            43001 | 45057 => BitgetOrderQueryParseErrorKind::OrderNotFound,
            _ => BitgetOrderQueryParseErrorKind::Other,
        };
        return BitgetOrderQueryParseResult::Error {
            kind,
            code,
            msg: outer.msg,
        };
    }

    let Some(item) = outer.data else {
        return BitgetOrderQueryParseResult::Error {
            kind: BitgetOrderQueryParseErrorKind::OrderNotFound,
            code: 0,
            msg: "empty result".to_string(),
        };
    };

    // A missing cumulative quantity must never be interpreted as an unfilled cancellation.
    let Ok(executed_qty) = item.cum_exec_qty.trim().parse::<f64>() else {
        return malformed();
    };
    let order_id = parse_i64_str(&item.order_id);
    if !executed_qty.is_finite() || executed_qty < 0.0 || order_id <= 0 {
        return malformed();
    }
    let Some(status_u8) = status_to_u8(&item.order_status, executed_qty) else {
        return malformed();
    };
    BitgetOrderQueryParseResult::Success(BinanceUmOrderQueryResp {
        executed_qty,
        order_id,
        status_u8,
        update_time_ms: parse_i64_str(&item.updated_time),
        time_in_force_u8: tif_to_u8(&item.time_in_force),
        response_price: response_price(&item),
        order_price: parse_f64_str(&item.price),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitget_query_requires_valid_identity_cumulative_and_status() {
        let good = r#"{"code":"00000","data":{"orderId":"13","orderStatus":"expired","cumExecQty":"0.75","timeInForce":"ioc"}}"#;
        let BitgetOrderQueryParseResult::Success(resp) = parse_bitget_order_query_json(good) else {
            panic!()
        };
        assert_eq!(resp.executed_qty, 0.75);
        assert_eq!(resp.status_u8, OrderExecutionStatus::Cancelled.to_u8());
        for bad in [
            good.replace("0.75", "NaN"),
            good.replace("0.75", "-0.1"),
            good.replace("13", "0"),
            good.replace("cumExecQty", "missing"),
            good.replace("expired", "unknown"),
            good.replace("00000", ""),
        ] {
            assert!(
                matches!(
                    parse_bitget_order_query_json(&bad),
                    BitgetOrderQueryParseResult::Error {
                        kind: BitgetOrderQueryParseErrorKind::Other,
                        ..
                    }
                ),
                "{bad}"
            );
        }
    }
}
