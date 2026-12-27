use crate::ltp_ws::{ltp_user_data, LtpOrderPush, LtpUserData};
use anyhow::{anyhow, Result};
use bytes::Bytes;
use mkt_parsers::msg::basic_account_msg::{
    BasicAccountEventMsg, BasicAccountEventType, BasicAccountRiskMsg, BasicAccountScope,
    BasicBalanceMsg, BasicBorrowInterestMsg, BasicPositionMsg, BasicUmUnrealizedMsg,
};
use mkt_parsers::msg::basic_account_msg::{BinanceBasicOrderMsg, OkexOrderMsg};
use order_common::{ExecutionType, OrderStatus, OrderType, Side, TimeInForce};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

const NO_MAINTENANCE_MARGIN_RATIO: f64 = 999_999.0;

#[derive(Default)]
pub struct PositionSnapshotState {
    known: HashMap<(String, char), (BasicAccountScope, i64)>,
}

impl PositionSnapshotState {
    pub fn reconcile(
        &mut self,
        events: &mut Vec<Bytes>,
        complete: bool,
        observed_ms: i64,
    ) -> Result<()> {
        let mut present = HashSet::new();
        let mut accepted = Vec::new();
        for event in events.iter() {
            let Some((kind, scope, data)) =
                mkt_parsers::msg::basic_account_msg::split_basic_account_event(event)
            else {
                continue;
            };
            match kind {
                BasicAccountEventType::PositionUpdate => {
                    let position = BasicPositionMsg::from_bytes(data)?;
                    let key = (position.inst_id, position.position_side);
                    present.insert(key.clone());
                    if self
                        .known
                        .get(&key)
                        .is_some_and(|(_, ts)| *ts > position.timestamp)
                    {
                        continue;
                    }
                    self.known.insert(key, (scope, position.timestamp));
                }
                BasicAccountEventType::UnrealizedPnlUpdate => {
                    let pnl = BasicUmUnrealizedMsg::from_bytes(data)?;
                    if self
                        .known
                        .get(&(pnl.inst_id, pnl.position_side))
                        .is_some_and(|(_, ts)| *ts > pnl.timestamp)
                    {
                        continue;
                    }
                }
                _ => {}
            }
            accepted.push(event.clone());
        }
        if complete {
            for ((symbol, side), (scope, timestamp)) in &mut self.known {
                if !present.contains(&(symbol.clone(), *side)) && *timestamp <= observed_ms {
                    *timestamp = observed_ms;
                    accepted.push(wrap(
                        BasicAccountEventType::PositionUpdate,
                        *scope,
                        BasicPositionMsg::create(observed_ms, symbol.clone(), *side, 0.0)
                            .to_bytes(),
                    ));
                    accepted.push(wrap(
                        BasicAccountEventType::UnrealizedPnlUpdate,
                        *scope,
                        BasicUmUnrealizedMsg::create(observed_ms, symbol.clone(), *side, 0.0)
                            .to_bytes(),
                    ));
                }
            }
        }
        *events = accepted;
        Ok(())
    }
}

pub fn parse_order_push(
    payload: &str,
    portfolio_id: &str,
    exchange: &str,
) -> Result<Option<Bytes>> {
    order_event(&serde_json::from_str(payload)?, portfolio_id, exchange)
}

pub fn order_event(value: &Value, portfolio_id: &str, exchange: &str) -> Result<Option<Bytes>> {
    let Some(LtpUserData::Order(order)) = ltp_user_data(value)? else {
        return Ok(None);
    };
    if order.portfolio_id != portfolio_id || !order.exchange_type.eq_ignore_ascii_case(exchange) {
        return Err(anyhow!("LTP order scope mismatch"));
    }
    if order
        .client_order_id
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .is_none()
        || order
            .order_id
            .parse::<i64>()
            .ok()
            .filter(|id| *id > 0)
            .is_none()
    {
        // The journal and execution history retain external string identities.
        // They cannot be assigned to a numeric strategy order by guessing an ID.
        return Ok(None);
    }
    order_bytes(&order, portfolio_id, exchange, None, None)
}

/// One fill, as other venues attach it to their order event.
pub struct OrderFill {
    pub trade_id: i64,
    pub quantity: f64,
    pub price: f64,
    pub is_maker: Option<bool>,
    pub fee: f64,
    pub fee_currency: String,
    pub realized_pnl: f64,
    pub time_ms: i64,
}

/// The native order event for `order`. `filled` replaces the reported cumulative
/// quantity, and only `fill` may then describe a last execution.
pub fn order_bytes(
    order: &LtpOrderPush,
    portfolio_id: &str,
    exchange: &str,
    filled: Option<f64>,
    fill: Option<&OrderFill>,
) -> Result<Option<Bytes>> {
    if order.portfolio_id != portfolio_id || !order.exchange_type.eq_ignore_ascii_case(exchange) {
        return Err(anyhow!("LTP order scope mismatch"));
    }
    if matches!(order.order_state.as_str(), "NEW" | "REJECT" | "FAIL") {
        return Ok(None);
    }
    let cumulative = match filled {
        Some(filled) => filled,
        None => decimal_text(&order.executed_qty)?,
    };
    let (last_quantity, last_price) = match (fill, filled) {
        (Some(fill), _) => (fill.quantity, fill.price),
        (None, Some(_)) => (0.0, 0.0),
        (None, None) => (
            decimal_text(&order.last_executed_qty)?,
            decimal_text(&order.last_executed_price)?,
        ),
    };
    let event_ms = fill.map_or(order.update_at_ms, |fill| fill.time_ms);
    if !matches!(
        order.order_state.as_str(),
        "OPEN" | "PARTIALLY_FILLED" | "FILLED" | "CANCELLED" | "REJECT" | "FAIL"
    ) {
        return Err(anyhow!("unsupported LTP order state {}", order.order_state));
    }
    if exchange == "BINANCE" {
        let order_id = order
            .order_id
            .parse()
            .map_err(|_| anyhow!("non-numeric LTP orderId cannot enter Binance lifecycle"))?;
        let client_id = order
            .client_order_id
            .parse()
            .map_err(|_| anyhow!("non-numeric LTP clientOrderId cannot enter Binance lifecycle"))?;
        let state = match order.order_state.as_str() {
            "FILLED" => OrderStatus::Filled,
            "CANCELLED" => OrderStatus::Canceled,
            "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            _ => OrderStatus::New,
        };
        let exec = match (state, order.action.as_str()) {
            (OrderStatus::New, "AMEND_COMPLETED") => ExecutionType::Replaced,
            (OrderStatus::Canceled, _) => ExecutionType::Canceled,
            (OrderStatus::Filled | OrderStatus::PartiallyFilled, _) => ExecutionType::Trade,
            _ => ExecutionType::New,
        }
        .to_u8();
        let side = if order.side == "BUY" {
            Side::Buy
        } else if order.side == "SELL" {
            Side::Sell
        } else {
            return Err(anyhow!("invalid LTP side"));
        };
        let typ = if order.exchange_order_type == "LIMIT" {
            OrderType::Limit
        } else if order.exchange_order_type == "MARKET" {
            OrderType::Market
        } else {
            return Err(anyhow!("invalid LTP order type"));
        };
        let mut msg = BinanceBasicOrderMsg::create(
            if order.business_type == "PERP" {
                BinanceBasicOrderMsg::VENUE_UM
            } else {
                BinanceBasicOrderMsg::VENUE_MARGIN
            },
            event_ms,
            event_ms,
            internal_symbol(&order.sym)?,
            order_id,
            client_id,
            fill.map_or(0, |fill| fill.trade_id),
            side.to_u8(),
            typ.to_u8(),
            TimeInForce::from_str(&order.time_in_force)
                .unwrap_or(TimeInForce::GTC)
                .to_u8(),
            exec,
            state.to_u8(),
            false,
            decimal_text(&order.limit_price)?,
            decimal_text(&order.order_qty)?,
            last_quantity,
            cumulative,
            last_price,
            decimal_text(&order.executed_avg_price)?,
            fill.map_or(f64::NAN, |fill| fill.fee),
            fill.map_or(f64::NAN, |fill| fill.realized_pnl),
            fill.map_or(String::new(), |fill| fill.fee_currency.clone()),
        );
        msg.amend_result = match order.action.as_str() {
            "AMEND_COMPLETED" => 0,
            "AMEND_FAILED" => -1,
            _ => BinanceBasicOrderMsg::AMEND_RESULT_NONE,
        };
        msg.set_reported_fill_role(fill.and_then(|fill| fill.is_maker));
        return Ok(Some(wrap(
            BasicAccountEventType::OrderUpdate,
            BasicAccountScope::BinanceUnified,
            msg.to_bytes(),
        )));
    }
    if exchange == "OKX" {
        let msg = OkexOrderMsg {
            msg_type: BasicAccountEventType::OrderUpdate,
            inst_id: internal_symbol(&order.sym)?,
            inst_type: if order.business_type == "PERP" { 2 } else { 1 },
            ord_id: order
                .order_id
                .parse()
                .map_err(|_| anyhow!("non-numeric RapidX orderId"))?,
            cl_ord_id: order
                .client_order_id
                .parse()
                .map_err(|_| anyhow!("non-numeric RapidX clientOrderId"))?,
            trade_id: fill.map_or(0, |fill| fill.trade_id),
            reported_is_maker: fill.and_then(|fill| fill.is_maker),
            state: match order.order_state.as_str() {
                "OPEN" => 2,
                "PARTIALLY_FILLED" => 3,
                "FILLED" => 4,
                "CANCELLED" => 1,
                _ => return Err(anyhow!("unsupported RapidX order state")),
            },
            side: match order.side.as_str() {
                "BUY" => 1,
                "SELL" => 2,
                _ => return Err(anyhow!("invalid RapidX order side")),
            },
            ord_type: match (
                order.exchange_order_type.as_str(),
                order.time_in_force.as_str(),
            ) {
                ("MARKET", _) => 0,
                ("LIMIT", "GTC") => 1,
                ("LIMIT", "GTX") => 2,
                ("LIMIT", "FOK") => 3,
                ("LIMIT", "IOC") => 4,
                _ => return Err(anyhow!("unsupported RapidX order type")),
            },
            cancel_source: 0,
            amend_source: u8::from(order.action == "AMEND_COMPLETED"),
            amend_result: match order.action.as_str() {
                "AMEND_COMPLETED" => 0,
                "AMEND_FAILED" => -1,
                _ => OkexOrderMsg::AMEND_RESULT_NONE,
            },
            price: decimal_text(&order.limit_price)?,
            fill_price: last_price,
            fill_size: fill.map_or(0.0, |fill| fill.quantity),
            quantity: decimal_text(&order.order_qty)?,
            cumulative_filled_quantity: cumulative,
            create_time: order.create_at_ms,
            update_time: event_ms,
            fill_time: event_ms,
        };
        return Ok(Some(wrap(
            BasicAccountEventType::OrderUpdate,
            BasicAccountScope::OkexUnified,
            msg.to_bytes(),
        )));
    }
    Err(anyhow!("unsupported RapidX exchange"))
}

fn decimal_text(value: &str) -> Result<f64> {
    if value.is_empty() {
        Ok(0.0)
    } else {
        let parsed = value
            .parse::<f64>()
            .map_err(|_| anyhow!("invalid LTP decimal"))?;
        if !parsed.is_finite() {
            return Err(anyhow!("non-finite RapidX decimal"));
        }
        Ok(parsed)
    }
}

pub fn parse_account_push(payload: &str, portfolio_id: &str, exchange: &str) -> Result<Vec<Bytes>> {
    account_events(&serde_json::from_str(payload)?, portfolio_id, exchange)
}

pub fn account_events(value: &Value, portfolio_id: &str, exchange: &str) -> Result<Vec<Bytes>> {
    if portfolio_id.trim().is_empty() || exchange.trim().is_empty() {
        return Err(anyhow!(
            "LTP account parser requires portfolio and exchange identity"
        ));
    }
    let Some(channel) = value.get("channel").and_then(Value::as_str) else {
        return Ok(vec![]);
    };
    if !matches!(channel, "Assets" | "Positions" | "Accounts" | "MarginCall") {
        return Ok(vec![]);
    }
    let scope = match exchange {
        "BINANCE" => BasicAccountScope::BinanceUnified,
        "OKX" => BasicAccountScope::OkexUnified,
        _ => return Err(anyhow!("unsupported LTP exchange {exchange}")),
    };
    let rows: Vec<&Map<String, Value>> = match value.get("data") {
        Some(Value::Array(rows)) => rows
            .iter()
            .map(|v| {
                v.as_object()
                    .ok_or_else(|| anyhow!("LTP {channel} row must be object"))
            })
            .collect::<Result<_>>()?,
        Some(Value::Object(row)) => vec![row],
        _ => return Err(anyhow!("LTP {channel} push missing data")),
    };
    let mut out = Vec::new();
    for row in rows {
        let source = row.get("exchangeType").and_then(Value::as_str).or_else(|| {
            row.get("sym")
                .and_then(Value::as_str)
                .and_then(|s| s.split('_').next())
        });
        if source.is_some_and(|source| source != exchange) {
            continue;
        }
        scope_row(row, portfolio_id, exchange, channel)?;
        let ts = millis(row, "updateAt").or_else(|_| millis(row, "createAt"))?;
        match channel {
            "Assets" => {
                let coin = text(row, "coin")?.to_ascii_uppercase();
                let balance = decimal(row, "balance")?;
                out.push(wrap(
                    BasicAccountEventType::BalanceUpdate,
                    scope,
                    BasicBalanceMsg::create(ts, coin.clone(), balance).to_bytes(),
                ));
                // Assets rows carry borrow (principal) and debt (total liability);
                // without them the margin leg nets a short to zero.
                let borrowed = optional_decimal(row, "borrow")
                    .or_else(|| optional_decimal(row, "debt"))
                    .unwrap_or(0.0);
                let interest = optional_decimal(row, "debt").unwrap_or(borrowed) - borrowed;
                out.push(wrap(
                    BasicAccountEventType::BorrowInterest,
                    scope,
                    BasicBorrowInterestMsg::create(ts, coin, borrowed, interest).to_bytes(),
                ));
            }
            "Positions" => {
                let symbol = internal_symbol(text(row, "sym")?)?;
                let qty_f64 = decimal(row, "positionQty")?;
                if qty_f64.abs() > f32::MAX as f64 {
                    return Err(anyhow!("LTP positionQty exceeds f32 range"));
                }
                let qty = qty_f64 as f32;
                let side = match text(row, "positionSide")?.to_ascii_uppercase().as_str() {
                    "LONG" => 'L',
                    "SHORT" => 'S',
                    "NONE" => 'N',
                    other => return Err(anyhow!("unknown LTP position side {other}")),
                };
                out.push(wrap(
                    BasicAccountEventType::PositionUpdate,
                    scope,
                    BasicPositionMsg::create(
                        ts,
                        symbol.clone(),
                        side,
                        if side == 'N' { qty } else { qty.abs() },
                    )
                    .to_bytes(),
                ));
                if let Ok(pnl) = decimal(row, "unrealizedPNL") {
                    out.push(wrap(
                        BasicAccountEventType::UnrealizedPnlUpdate,
                        scope,
                        BasicUmUnrealizedMsg::create(ts, symbol, side, pnl).to_bytes(),
                    ));
                }
            }
            "Accounts" | "MarginCall" => {
                let actual = optional_decimal(row, "equity");
                let adj = optional_decimal(row, "validMargin")
                    .or_else(|| optional_decimal(row, "netMarginValue"));
                let maintenance = optional_decimal(row, "maintainMargin");
                let reported_ratio = decimal(row, "uniMMR")?;
                let account_status = row.get("accountStatus").and_then(Value::as_str);
                let ratio = if account_status == Some("NORMAL")
                    && reported_ratio == 0.0
                    && maintenance == Some(0.0)
                {
                    NO_MAINTENANCE_MARGIN_RATIO
                } else {
                    reported_ratio
                };
                let mut risk = BasicAccountRiskMsg::create(
                    ts,
                    adj.unwrap_or(f64::NAN),
                    actual.unwrap_or(f64::NAN),
                    maintenance.unwrap_or(f64::NAN),
                    f64::NAN,
                    if account_status == Some("LIQUIDATED") {
                        0.0
                    } else {
                        ratio
                    },
                    optional_decimal(row, "loanValue")
                        .or_else(|| optional_decimal(row, "totalLoanValue"))
                        .unwrap_or(f64::NAN),
                    optional_decimal(row, "positionValue").unwrap_or(f64::NAN),
                );
                // RX Accounts reports opening headroom in USD. Never infer it
                // from wallet balances, collateral or a MarginCall delta.
                if exchange == "BINANCE"
                    && channel == "Accounts"
                    && account_status == Some("NORMAL")
                {
                    risk.available_margin_usd =
                        optional_decimal(row, "availableMargin").unwrap_or(f64::NAN);
                }
                out.push(wrap(
                    BasicAccountEventType::AccountRisk,
                    scope,
                    risk.to_bytes(),
                ));
            }
            _ => unreachable!("channel filtered above"),
        }
    }
    Ok(out)
}

fn wrap(kind: BasicAccountEventType, scope: BasicAccountScope, payload: Bytes) -> Bytes {
    BasicAccountEventMsg::create(kind, scope, payload).to_bytes()
}
fn text<'a>(row: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    row.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("LTP field {key} must be string"))
}
fn decimal(row: &Map<String, Value>, key: &str) -> Result<f64> {
    let v = text(row, key)?
        .parse::<f64>()
        .map_err(|_| anyhow!("LTP field {key} invalid decimal"))?;
    if v.is_finite() {
        Ok(v)
    } else {
        Err(anyhow!("LTP field {key} non-finite"))
    }
}
fn optional_decimal(row: &Map<String, Value>, key: &str) -> Option<f64> {
    decimal(row, key).ok()
}
fn millis(row: &Map<String, Value>, key: &str) -> Result<i64> {
    let v = text(row, key)?
        .parse::<i64>()
        .map_err(|_| anyhow!("LTP field {key} invalid timestamp"))?;
    if v > 0 {
        Ok(v)
    } else {
        Err(anyhow!("LTP field {key} nonpositive timestamp"))
    }
}
fn scope_row(
    row: &Map<String, Value>,
    portfolio: &str,
    exchange: &str,
    channel: &str,
) -> Result<()> {
    if text(row, "portfolioId")? != portfolio {
        return Err(anyhow!("LTP {channel} portfolio mismatch"));
    }
    let actual = row
        .get("exchangeType")
        .and_then(Value::as_str)
        .or_else(|| {
            row.get("sym")
                .and_then(Value::as_str)
                .and_then(|s| s.split('_').next())
        })
        .unwrap_or("");
    if !actual.eq_ignore_ascii_case(exchange) {
        return Err(anyhow!("LTP {channel} exchange mismatch"));
    }
    Ok(())
}
fn internal_symbol(sym: &str) -> Result<String> {
    let parts: Vec<_> = sym.split('_').collect();
    if parts.len() == 4 && !parts[2].is_empty() && !parts[3].is_empty() {
        if parts[0].eq_ignore_ascii_case("OKX") && parts[1].eq_ignore_ascii_case("PERP") {
            Ok(format!("{}-{}-SWAP", parts[2], parts[3]))
        } else {
            Ok(if parts[0] == "OKX" {
                format!("{}-{}", parts[2], parts[3])
            } else {
                format!("{}{}", parts[2], parts[3])
            })
        }
    } else {
        Err(anyhow!("invalid LTP symbol {sym}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::msg::basic_account_msg::{split_basic_account_event, BasicPositionMsg};
    use order_common::OrderUpdate;

    fn order_fixture(exchange: &str, state: &str) -> String {
        serde_json::json!({"channel":"Orders", "data":{
            "portfolioId":"123", "exchangeType":exchange, "businessType":"PERP",
            "sym":format!("{exchange}_PERP_BTC_USDT"), "orderId":"10", "clientOrderId":"20",
            "limitPrice":"100", "orderQty":"2", "quoteOrderQty":"0", "side":"SELL",
            "exchangeOrderType":"LIMIT", "timeInForce":"IOC", "executedQty":"1",
            "executedAmount":"100", "executedAvgPrice":"100", "lastExecutedQty":"1",
            "lastExecutedPrice":"100", "lastExecutedAmount":"100", "fee":"0", "feeCoin":"",
            "rebate":"0.1", "rebateCoin":"USDT", "orderState":state,
            "updateAt":"1700000000001", "createAt":"1700000000000"
        }})
        .to_string()
    }

    #[test]
    fn ltp_order_conversion_uses_native_units_types_and_cumulative_fills() {
        let bytes = parse_order_push(
            &order_fixture("BINANCE", "PARTIALLY_FILLED"),
            "123",
            "BINANCE",
        )
        .unwrap()
        .unwrap();
        let (_, _, payload) = split_basic_account_event(&bytes).unwrap();
        let order = BinanceBasicOrderMsg::from_bytes(payload).unwrap();
        assert_eq!(order.venue, BinanceBasicOrderMsg::VENUE_UM);
        assert_eq!(order.cumulative_filled_quantity, 1.0);
        assert_eq!(order.execution_type, ExecutionType::Trade.to_u8());
        assert_eq!(order.is_maker, BinanceBasicOrderMsg::IS_MAKER_UNKNOWN);
        assert_eq!(order_common::TradeUpdate::factual_is_maker(&order), None);
        for (state, code) in [
            ("OPEN", 2),
            ("PARTIALLY_FILLED", 3),
            ("FILLED", 4),
            ("CANCELLED", 1),
        ] {
            let bytes = parse_order_push(&order_fixture("OKX", state), "123", "OKX")
                .unwrap()
                .unwrap();
            let (_, _, payload) = split_basic_account_event(&bytes).unwrap();
            let order = OkexOrderMsg::from_bytes(payload).unwrap();
            assert_eq!(order.inst_id, "BTC-USDT-SWAP");
            assert_eq!(order.quantity, 2.0);
            assert_eq!(order.state, code);
            assert_eq!(order.ord_type, 4);
            assert_eq!(order.side, 2);
        }
        assert!(
            parse_order_push(&order_fixture("BINANCE", "NEW"), "123", "BINANCE")
                .unwrap()
                .is_none()
        );
        assert!(parse_order_push(&order_fixture("BINANCE", "FILLED"), "999", "BINANCE").is_err());
    }

    #[test]
    fn amend_completed_push_becomes_replaced_order_update() {
        for exchange in ["BINANCE", "OKX"] {
            let mut row: Value = serde_json::from_str(&order_fixture(exchange, "OPEN")).unwrap();
            row["data"]["action"] = Value::String("AMEND_COMPLETED".into());
            row["data"]["limitPrice"] = Value::String("101".into());
            let bytes = parse_order_push(&row.to_string(), "123", exchange)
                .unwrap()
                .unwrap();
            let (_, _, payload) = split_basic_account_event(&bytes).unwrap();
            if exchange == "BINANCE" {
                let order = BinanceBasicOrderMsg::from_bytes(payload).unwrap();
                assert_eq!(order.execution_type, ExecutionType::Replaced.to_u8());
                assert_eq!(order.amendment_succeeded(), Some(true));
            } else {
                let order = OkexOrderMsg::from_bytes(payload).unwrap();
                assert_eq!(order.execution_type(), ExecutionType::Replaced);
            }
        }
    }

    #[test]
    fn binance_partial_fill_amend_keeps_trade_routing_and_amend_result() {
        let mut row: Value =
            serde_json::from_str(&order_fixture("BINANCE", "PARTIALLY_FILLED")).unwrap();
        row["data"]["action"] = Value::String("AMEND_COMPLETED".into());
        row["data"]["limitPrice"] = Value::String("101".into());
        let bytes = parse_order_push(&row.to_string(), "123", "BINANCE")
            .unwrap()
            .unwrap();
        let (_, _, payload) = split_basic_account_event(&bytes).unwrap();
        let order = BinanceBasicOrderMsg::from_bytes(payload).unwrap();
        assert_eq!(order.execution_type, ExecutionType::Trade.to_u8());
        assert_eq!(order.amendment_succeeded(), Some(true));
        assert_eq!(order.price, 101.0);
        assert_eq!(order.last_executed_price, 100.0);
    }

    #[test]
    fn external_string_order_identity_is_not_assigned_to_a_numeric_strategy() {
        for exchange in ["BINANCE", "OKX"] {
            let mut row: Value = serde_json::from_str(&order_fixture(exchange, "FILLED")).unwrap();
            row["data"]["clientOrderId"] = Value::String("manual_order".into());
            assert!(parse_order_push(&row.to_string(), "123", exchange)
                .unwrap()
                .is_none());
            row["data"]["clientOrderId"] = Value::String("20".into());
            row["data"]["orderId"] = Value::String("external_order".into());
            assert!(parse_order_push(&row.to_string(), "123", exchange)
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn position_snapshot_cannot_rewind_or_clear_a_newer_delta() {
        let mut state = PositionSnapshotState::default();
        let scope = BasicAccountScope::OkexUnified;
        let mut newer = vec![wrap(
            BasicAccountEventType::PositionUpdate,
            scope,
            BasicPositionMsg::create(30, "BTC-USDT-SWAP".into(), 'N', 2.0).to_bytes(),
        )];
        state.reconcile(&mut newer, false, 30).unwrap();
        let mut missing = vec![];
        state.reconcile(&mut missing, true, 20).unwrap();
        assert!(missing.is_empty());
        let mut stale = vec![
            wrap(
                BasicAccountEventType::PositionUpdate,
                scope,
                BasicPositionMsg::create(10, "BTC-USDT-SWAP".into(), 'N', 1.0).to_bytes(),
            ),
            wrap(
                BasicAccountEventType::UnrealizedPnlUpdate,
                scope,
                BasicUmUnrealizedMsg::create(10, "BTC-USDT-SWAP".into(), 'N', 1.0).to_bytes(),
            ),
        ];
        state.reconcile(&mut stale, true, 20).unwrap();
        assert!(stale.is_empty());
        state.reconcile(&mut missing, true, 40).unwrap();
        assert_eq!(missing.len(), 2);
    }

    #[test]
    fn ltp_complete_position_snapshot_clears_absent_position_but_delta_does_not() {
        let mut state = PositionSnapshotState::default();
        let mut events = vec![wrap(
            BasicAccountEventType::PositionUpdate,
            BasicAccountScope::BinanceUnified,
            BasicPositionMsg::create(1000, "BTCUSDT".into(), 'N', -2.0).to_bytes(),
        )];
        state.reconcile(&mut events, false, 1000).unwrap();
        let mut empty = vec![];
        state.reconcile(&mut empty, false, 2000).unwrap();
        assert!(empty.is_empty());
        state.reconcile(&mut empty, true, 3000).unwrap();
        assert_eq!(empty.len(), 2);
        let (_, _, payload) = split_basic_account_event(&empty[0]).unwrap();
        let position = BasicPositionMsg::from_bytes(payload).unwrap();
        assert_eq!(position.position_amount, 0.0);
        assert_eq!(position.timestamp, 3000);
    }

    #[test]
    fn binance_headroom_requires_a_normal_accounts_record_and_reported_amount() {
        let mut msg = serde_json::json!({"channel":"Accounts","data":{"portfolioId":"123",
            "exchangeType":"BINANCE","updateAt":"1700000000000","uniMMR":"3.0",
            "equity":"100","validMargin":"90","maintainMargin":"30",
            "accountStatus":"NORMAL","availableMargin":"72.5"}});
        let read = |value: &serde_json::Value| {
            let events = account_events(value, "123", "BINANCE").unwrap();
            let (_, _, body) = split_basic_account_event(&events[0]).unwrap();
            BasicAccountRiskMsg::from_bytes(body).unwrap()
        };
        let r = read(&msg);
        assert_eq!(
            (
                r.available_margin_usd,
                r.maintenance_margin_usd,
                r.margin_ratio
            ),
            (72.5, 30., 3.)
        );
        for (s, n) in [("0", 0.), ("-2.75", -2.75)] {
            msg["data"]["availableMargin"] = s.into();
            assert_eq!(read(&msg).available_margin_usd, n);
        }
        for s in ["NaN", "garbage", "inf", ""] {
            msg["data"]["availableMargin"] = s.into();
            assert!(read(&msg).available_margin_usd.is_nan());
        }
        msg["data"]["availableMargin"] = "11".into();
        msg["data"]["accountStatus"] = "MARGIN_CALL".into();
        assert!(read(&msg).available_margin_usd.is_nan());
        msg["data"]["accountStatus"] = "NORMAL".into();
        msg["channel"] = "MarginCall".into();
        assert!(read(&msg).available_margin_usd.is_nan());
    }

    #[test]
    fn ltp_risk_uses_reported_ratio_and_does_not_invent_initial_margin() {
        let payload = r#"{"channel":"Accounts","data":{"portfolioId":"123","exchangeType":"BINANCE","updateAt":"1700000000000","uniMMR":"999999","equity":"100","validMargin":"90","maintainMargin":"0","accountStatus":"NORMAL"}}"#;
        let events = parse_account_push(payload, "123", "BINANCE").unwrap();
        let (_, _, data) = split_basic_account_event(&events[0]).unwrap();
        let risk = BasicAccountRiskMsg::from_bytes(data).unwrap();
        assert_eq!(risk.margin_ratio, 999999.0);
        assert!(risk.initial_margin_usd.is_nan());
        assert!(risk.available_margin_usd.is_nan());
        assert!(risk.borrowed_usd.is_nan());
        assert!(parse_account_push(payload, "999", "BINANCE").is_err());
    }

    #[test]
    fn ltp_risk_normalizes_zero_ratio_only_when_normal_without_maintenance_margin() {
        let no_requirement = r#"{"channel":"Accounts","data":{"portfolioId":"123","exchangeType":"BINANCE","updateAt":"1700000000000","uniMMR":"0","equity":"100","validMargin":"90","maintainMargin":"0","accountStatus":"NORMAL"}}"#;
        let events = parse_account_push(no_requirement, "123", "BINANCE").unwrap();
        let (_, _, data) = split_basic_account_event(&events[0]).unwrap();
        let risk = BasicAccountRiskMsg::from_bytes(data).unwrap();
        assert_eq!(risk.margin_ratio, NO_MAINTENANCE_MARGIN_RATIO);

        let at_risk = r#"{"channel":"Accounts","data":{"portfolioId":"123","exchangeType":"BINANCE","updateAt":"1700000000001","uniMMR":"0","equity":"100","validMargin":"90","maintainMargin":"1","accountStatus":"NORMAL"}}"#;
        let events = parse_account_push(at_risk, "123", "BINANCE").unwrap();
        let (_, _, data) = split_basic_account_event(&events[0]).unwrap();
        let risk = BasicAccountRiskMsg::from_bytes(data).unwrap();
        assert_eq!(risk.margin_ratio, 0.0);

        let liquidated = r#"{"channel":"Accounts","data":{"portfolioId":"123","exchangeType":"BINANCE","updateAt":"1700000000002","uniMMR":"999999","equity":"100","validMargin":"90","maintainMargin":"0","accountStatus":"LIQUIDATED"}}"#;
        let events = parse_account_push(liquidated, "123", "BINANCE").unwrap();
        let (_, _, data) = split_basic_account_event(&events[0]).unwrap();
        let risk = BasicAccountRiskMsg::from_bytes(data).unwrap();
        assert_eq!(risk.margin_ratio, 0.0);
    }

    #[test]
    fn assets_row_forwards_borrow_and_implied_interest() {
        let body = r#"{"channel":"Assets","data":{"portfolioId":"p1","exchangeType":"BINANCE","coin":"BNB","balance":"0","available":"0","frozen":"0","borrow":"0.5","debt":"0.52","equity":"-0.52","updateAt":"1763977805203"}}"#;
        let out = parse_account_push(body, "p1", "BINANCE").unwrap();
        assert_eq!(out.len(), 2);
        let (kind, _, payload) = split_basic_account_event(&out[0]).unwrap();
        assert_eq!(kind, BasicAccountEventType::BalanceUpdate);
        let balance = BasicBalanceMsg::from_bytes(payload).unwrap();
        assert_eq!(balance.symbol, "BNB");
        assert_eq!(balance.wallet, 0.0);
        let (kind, _, payload) = split_basic_account_event(&out[1]).unwrap();
        assert_eq!(kind, BasicAccountEventType::BorrowInterest);
        let borrow = BasicBorrowInterestMsg::from_bytes(payload).unwrap();
        assert_eq!(borrow.symbol, "BNB");
        assert_eq!(borrow.borrowed, 0.5);
        assert!((borrow.interest - 0.02).abs() < 1e-12);
    }

    #[test]
    fn assets_row_without_borrow_fields_clears_liability() {
        let body = r#"{"channel":"Assets","data":{"portfolioId":"p1","exchangeType":"BINANCE","coin":"BTC","balance":"0.01","available":"0.01","updateAt":"1763977805203"}}"#;
        let out = parse_account_push(body, "p1", "BINANCE").unwrap();
        assert_eq!(out.len(), 2);
        let (kind, _, payload) = split_basic_account_event(&out[1]).unwrap();
        assert_eq!(kind, BasicAccountEventType::BorrowInterest);
        let borrow = BasicBorrowInterestMsg::from_bytes(payload).unwrap();
        assert_eq!(borrow.borrowed, 0.0);
        assert_eq!(borrow.interest, 0.0);
    }

    #[test]
    fn parses_scoped_negative_net_position_and_keeps_zero() {
        let body = r#"{"channel":"Positions","data":{"portfolioId":"p1","sym":"BINANCE_PERP_BTC_USDT","positionSide":"NONE","positionQty":"-2","unrealizedPNL":"0","updateAt":"1763977805203"}}"#;
        let out = parse_account_push(body, "p1", "BINANCE").unwrap();
        let (_, _, payload) = split_basic_account_event(&out[0]).unwrap();
        let pos = BasicPositionMsg::from_bytes(payload).unwrap();
        assert_eq!(pos.position_side, 'N');
        assert_eq!(pos.position_amount, -2.0);
    }

    #[test]
    fn unknown_channel_does_not_require_data_or_scope() {
        assert!(
            parse_account_push(r#"{"channel":"Orders"}"#, "p1", "BINANCE")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn okx_position_uses_swap_symbol() {
        let body = r#"{"channel":"Positions","data":{"portfolioId":"p1","sym":"OKX_PERP_BTC_USDT","positionSide":"LONG","positionQty":"1","updateAt":"1763977805203"}}"#;
        let out = parse_account_push(body, "p1", "OKX").unwrap();
        let (_, _, payload) = split_basic_account_event(&out[0]).unwrap();
        assert_eq!(
            BasicPositionMsg::from_bytes(payload).unwrap().inst_id,
            "BTC-USDT-SWAP"
        );
    }
}
