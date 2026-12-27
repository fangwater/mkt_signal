//! Bitget UTA 账户事件解析器（余额 / 持仓 / 订单）

use super::{
    account_risk_dedup_key, balance_dedup_key, bitget_order_dedup_key, borrow_interest_dedup_key,
    lazy_json, position_dedup_key, trade_lite_dedup_key, unrealized_pnl_dedup_key,
    AccountEventSink, Parser,
};
use crate::msg::basic_account_msg::{
    BasicAccountEventMsg, BasicAccountEventType, BasicAccountRiskMsg, BasicAccountScope,
    BasicBalanceMsg, BasicBorrowInterestMsg, BasicPositionMsg, BasicTradeLiteMsg,
    BasicUmUnrealizedMsg,
};
use crate::msg::bitget_account_msg::{
    bitget_margin_headroom, bitget_margin_ratio_from_mmr, BitgetBasicOrderMsg,
};
use bytes::Bytes;
use log::{debug, warn};
use serde_json::{Map, Value};
use sonic_rs::{JsonValueTrait, LazyValue};

#[derive(Clone)]
pub struct BitgetAccountEventParser {
    external_fills: std::cell::RefCell<
        std::collections::BTreeMap<
            (String, String),
            Vec<crate::msg::external_futures_fill::ExternalFuturesFill>,
        >,
    >,
    forced_orders: std::cell::RefCell<std::collections::BTreeMap<(String, String), String>>,
}

impl Default for BitgetAccountEventParser {
    fn default() -> Self {
        Self::new()
    }
}

impl BitgetAccountEventParser {
    pub fn new() -> Self {
        Self {
            external_fills: Default::default(),
            forced_orders: Default::default(),
        }
    }

    fn parse_account_channel<S: AccountEventSink>(&self, root: &LazyValue<'_>, tx: &S) -> usize {
        let mut count = 0;

        let top_timestamp = lazy_json::get_i64(root, &["ts", "timestamp"]).unwrap_or(0);

        for account in lazy_json::collect_data_values(root) {
            let timestamp = lazy_json::get_i64(&account, &["uTime", "updatedTime", "ts"])
                .unwrap_or(top_timestamp);

            if let Some(coins) = account
                .get("coin")
                .and_then(|value| value.into_array_iter())
            {
                for coin_item in coins
                    .filter_map(Result::ok)
                    .filter(|value| value.is_object())
                {
                    count += self.emit_account_coin(&coin_item, timestamp, tx);
                }
            } else if lazy_json::field_present_non_empty(&account, "marginCoin") {
                count += self.emit_account_coin(&account, timestamp, tx);
            }

            let has_risk_fields = [
                "effEquity",
                "totalEquity",
                "accountEquity",
                "mmr",
                "imr",
                "mgnRatio",
            ]
            .iter()
            .any(|key| lazy_json::field_present_non_empty(&account, key));
            if has_risk_fields {
                let actual_equity_usd =
                    lazy_json::get_f64(&account, &["totalEquity", "accountEquity"]).unwrap_or(0.0);
                let effective = lazy_json::get_f64(&account, &["effEquity"]);
                let initial = lazy_json::get_f64(&account, &["imr"]);
                let adj_equity_usd = effective.unwrap_or(actual_equity_usd);
                let maintenance_margin_usd = lazy_json::get_f64(&account, &["mmr"]).unwrap_or(0.0);
                let margin_ratio =
                    bitget_margin_ratio_from_mmr(adj_equity_usd, maintenance_margin_usd);
                let mut msg = BasicAccountRiskMsg::create(
                    timestamp,
                    adj_equity_usd,
                    actual_equity_usd,
                    maintenance_margin_usd,
                    initial.unwrap_or(0.0),
                    margin_ratio,
                    lazy_json::get_f64(&account, &["totalLiabilities"])
                        .unwrap_or(0.0)
                        .abs(),
                    lazy_json::get_f64(&account, &["notionalUsd"]).unwrap_or(0.0),
                );
                msg.available_margin_usd = bitget_margin_headroom(effective, initial);
                let event = BasicAccountEventMsg::create(
                    BasicAccountEventType::AccountRisk,
                    BasicAccountScope::BitgetUnified,
                    msg.to_bytes(),
                );
                if tx.emit_with_dedup_key(
                    event.to_bytes(),
                    account_risk_dedup_key(BasicAccountScope::BitgetUnified, &msg),
                ) {
                    count += 1;
                }
            }
        }

        count
    }

    fn emit_account_coin<S: AccountEventSink>(
        &self,
        coin_obj: &LazyValue<'_>,
        timestamp: i64,
        tx: &S,
    ) -> usize {
        let coin = lazy_json::get_string(coin_obj, &["coin", "marginCoin"]).unwrap_or_default();
        if coin.is_empty() {
            return 0;
        }

        let mut sent = 0;

        let net_balance = lazy_json::get_f64(coin_obj, &["balance"])
            .map(|balance| balance + lazy_json::get_f64(coin_obj, &["locked"]).unwrap_or(0.0))
            .or_else(|| lazy_json::get_f64(coin_obj, &["equity"]))
            .unwrap_or(0.0);
        let (has_liability_fields, borrowed, interest) = bitget_coin_debt(coin_obj);
        let wallet = net_balance + borrowed + interest;
        let balance_msg = BasicBalanceMsg::create(timestamp, coin.clone(), wallet);
        let payload = balance_msg.to_bytes();
        let event = BasicAccountEventMsg::create(
            BasicAccountEventType::BalanceUpdate,
            BasicAccountScope::BitgetUnified,
            payload,
        );
        if tx.emit_with_dedup_key(
            event.to_bytes(),
            balance_dedup_key(BasicAccountScope::BitgetUnified, &balance_msg),
        ) {
            sent += 1;
        }

        if borrowed > 0.0 || interest > 0.0 || has_liability_fields {
            let interest_msg = BasicBorrowInterestMsg::create(timestamp, coin, borrowed, interest);
            let payload = interest_msg.to_bytes();
            let event = BasicAccountEventMsg::create(
                BasicAccountEventType::BorrowInterest,
                BasicAccountScope::BitgetUnified,
                payload,
            );
            if tx.emit_with_dedup_key(
                event.to_bytes(),
                borrow_interest_dedup_key(BasicAccountScope::BitgetUnified, &interest_msg),
            ) {
                sent += 1;
            }
        }

        sent
    }

    fn parse_positions_channel<S: AccountEventSink>(&self, json_value: &Value, tx: &S) -> usize {
        let mut count = 0;

        let top_timestamp = parse_i64_str_or_num(json_value.get("ts")).unwrap_or(0);
        let default_venue = detect_message_venue(json_value);

        for obj in collect_data_objects(json_value) {
            let account_scope = bitget_scope_for_venue(detect_order_venue(obj, default_venue));
            let inst_id = obj
                .get("symbol")
                .or_else(|| obj.get("instId"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if inst_id.is_empty() {
                continue;
            }

            let side = obj
                .get("posSide")
                .or_else(|| obj.get("holdSide"))
                .and_then(|v| v.as_str())
                .unwrap_or("net");
            let position_side = match side.to_ascii_lowercase().as_str() {
                "long" => 'L',
                "short" => 'S',
                _ => 'N',
            };

            let position_amount = parse_f64_str_or_num(obj.get("size"))
                .or_else(|| parse_f64_str_or_num(obj.get("total")))
                .or_else(|| parse_f64_str_or_num(obj.get("pos")))
                .unwrap_or(0.0) as f32;

            let timestamp = parse_i64_str_or_num(obj.get("updatedTime"))
                .or_else(|| parse_i64_str_or_num(obj.get("uTime")))
                .or_else(|| parse_i64_str_or_num(obj.get("ts")))
                .unwrap_or(top_timestamp);

            let position_msg = BasicPositionMsg::create(
                timestamp,
                inst_id.clone(),
                position_side,
                position_amount,
            );
            let pos_payload = position_msg.to_bytes();
            let pos_event = BasicAccountEventMsg::create(
                BasicAccountEventType::PositionUpdate,
                account_scope,
                pos_payload,
            );
            if tx.emit_with_dedup_key(
                pos_event.to_bytes(),
                position_dedup_key(account_scope, &position_msg),
            ) {
                count += 1;
            }

            if let Some(pnl) = parse_f64_str_or_num(obj.get("unrealisedPnl"))
                .or_else(|| parse_f64_str_or_num(obj.get("unrealizedPnl")))
                .or_else(|| parse_f64_str_or_num(obj.get("upl")))
            {
                let pnl_msg = BasicUmUnrealizedMsg::create(timestamp, inst_id, position_side, pnl);
                let pnl_payload = pnl_msg.to_bytes();
                let pnl_event = BasicAccountEventMsg::create(
                    BasicAccountEventType::UnrealizedPnlUpdate,
                    account_scope,
                    pnl_payload,
                );
                if tx.emit_with_dedup_key(
                    pnl_event.to_bytes(),
                    unrealized_pnl_dedup_key(account_scope, &pnl_msg),
                ) {
                    count += 1;
                }
            }
        }

        count
    }

    fn parse_orders_channel<S: AccountEventSink>(&self, json_value: &Value, tx: &S) -> usize {
        let mut count = 0;

        let top_timestamp = parse_i64_str_or_num(json_value.get("ts")).unwrap_or(0);
        let default_venue = detect_message_venue(json_value);

        for order_obj in collect_data_objects(json_value) {
            let forced_reason = bitget_forced_close_reason(order_obj);
            if let Some(reason) = forced_reason {
                if let Some(key) = bitget_linear_order_key(order_obj) {
                    let mut reasons = self.forced_orders.borrow_mut();
                    if reasons.len() >= 8192 {
                        reasons.pop_first();
                    }
                    reasons.insert(key.clone(), reason.to_owned());
                    if let Some(fills) = self.external_fills.borrow_mut().remove(&key) {
                        for mut fill in fills {
                            fill.reason = Some(reason.to_owned());
                            count += usize::from(fill.emit(tx));
                        }
                    }
                }
            }

            let symbol = order_obj
                .get("symbol")
                .or_else(|| order_obj.get("instId"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if symbol.is_empty() {
                continue;
            }

            let order_id = parse_i64_str_or_num(order_obj.get("orderId"))
                .or_else(|| parse_i64_str_or_num(order_obj.get("ordId")))
                .unwrap_or(0);
            // A documented exchange-owned close must never be adopted by a
            // strategy merely because its clientOid happens to be numeric.
            let client_order_id = if forced_reason.is_some() {
                0
            } else {
                parse_i64_str_or_num(order_obj.get("clientOid"))
                    .or_else(|| parse_i64_str_or_num(order_obj.get("clOrdId")))
                    .unwrap_or(0)
            };
            let event_time = parse_i64_str_or_num(order_obj.get("updatedTime"))
                .or_else(|| parse_i64_str_or_num(order_obj.get("uTime")))
                .or_else(|| parse_i64_str_or_num(order_obj.get("fillTime")))
                .or_else(|| parse_i64_str_or_num(order_obj.get("createTime")))
                .or_else(|| parse_i64_str_or_num(order_obj.get("cTime")))
                .or_else(|| parse_i64_str_or_num(order_obj.get("ts")))
                .unwrap_or(top_timestamp);

            let side = BitgetBasicOrderMsg::side_to_u8(
                order_obj.get("side").and_then(|v| v.as_str()).unwrap_or(""),
            );
            let order_type = BitgetBasicOrderMsg::order_type_to_u8(
                order_obj
                    .get("orderType")
                    .or_else(|| order_obj.get("ordType"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(""),
            );
            let time_in_force = BitgetBasicOrderMsg::time_in_force_to_u8(
                order_obj
                    .get("timeInForce")
                    .or_else(|| order_obj.get("force"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("gtc"),
            );

            let status = order_obj
                .get("orderStatus")
                .or_else(|| order_obj.get("status"))
                .and_then(|v| v.as_str())
                .unwrap_or("live");
            let execution_type = BitgetBasicOrderMsg::status_to_execution_type(status);
            let order_status = BitgetBasicOrderMsg::status_to_order_status(status);

            let is_maker = order_obj
                .get("tradeScope")
                .or_else(|| order_obj.get("liquidity"))
                .and_then(|v| v.as_str())
                .map(|s| {
                    let lower = s.to_ascii_lowercase();
                    if lower == "maker" || lower == "m" {
                        1
                    } else {
                        0
                    }
                })
                .unwrap_or(0);

            let order_price = parse_f64_str_or_num(order_obj.get("price"))
                .or_else(|| parse_f64_str_or_num(order_obj.get("px")))
                .unwrap_or(0.0);
            let avg_price = parse_f64_str_or_num(order_obj.get("avgPrice"))
                .or_else(|| parse_f64_str_or_num(order_obj.get("fillPx")))
                .or_else(|| parse_f64_str_or_num(order_obj.get("fillPrice")));
            // 部分成交仍可能有活单。保留实际委托限价，成交均价单列为 last_executed_price。
            let price = if execution_type == 5 && (order_type != 1 || order_price <= 0.0) {
                avg_price.unwrap_or(order_price)
            } else {
                order_price
            };

            let quantity = parse_f64_str_or_num(order_obj.get("qty"))
                .or_else(|| parse_f64_str_or_num(order_obj.get("sz")))
                .or_else(|| parse_f64_str_or_num(order_obj.get("baseVolume")))
                .unwrap_or(0.0);
            let cumulative_filled_quantity = parse_f64_str_or_num(order_obj.get("cumExecQty"))
                .or_else(|| parse_f64_str_or_num(order_obj.get("accFillSz")))
                .or_else(|| parse_f64_str_or_num(order_obj.get("filledBaseVolume")));
            // 不能把缺失累计量的撤成当成零成交，保护保留订单并触发查单。
            if order_type == 1
                && order_status != 1
                && cumulative_filled_quantity
                    .is_none_or(|n| !n.is_finite() || n < 0. || n > quantity)
            {
                warn!("Bitget: invalid cumulative quantity, order_id={order_id}");
                continue;
            }
            let cumulative_filled_quantity = cumulative_filled_quantity.unwrap_or(0.0);
            let last_executed_price = if execution_type == 5 {
                avg_price.unwrap_or(order_price)
            } else {
                0.0
            };

            let commission_asset = order_obj
                .get("feeDetail")
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(|v| v.get("feeCoin"))
                .and_then(|v| v.as_str())
                .or_else(|| order_obj.get("feeCcy").and_then(|v| v.as_str()))
                .unwrap_or("")
                .to_string();

            let venue = detect_order_venue(order_obj, default_venue);
            let account_scope = bitget_scope_for_venue(venue);

            let msg = BitgetBasicOrderMsg::create(
                venue,
                event_time,
                symbol,
                order_id,
                client_order_id,
                side,
                order_type,
                time_in_force,
                execution_type,
                order_status,
                is_maker,
                price,
                quantity,
                cumulative_filled_quantity,
                last_executed_price,
                commission_asset,
            );

            let payload = msg.to_bytes();
            let event = BasicAccountEventMsg::create(
                BasicAccountEventType::OrderUpdate,
                account_scope,
                payload,
            );
            if tx.emit_with_dedup_key(
                event.to_bytes(),
                bitget_order_dedup_key(account_scope, &msg),
            ) {
                count += 1;
            }
        }

        count
    }

    /// 解析 UTA `fill` 频道（详细成交，带 feeDetail / orderType）。字段：`tradeId`。
    fn parse_fill_channel<S: AccountEventSink>(&self, json_value: &Value, tx: &S) -> usize {
        let mut count = 0;
        let top_timestamp = parse_i64_str_or_num(json_value.get("ts")).unwrap_or(0);
        let default_venue = detect_message_venue(json_value);

        for fill_obj in collect_data_objects(json_value) {
            let key = bitget_linear_order_key(fill_obj);
            let reason = bitget_forced_close_reason(fill_obj)
                .map(str::to_owned)
                .or_else(|| {
                    key.as_ref()
                        .and_then(|key| self.forced_orders.borrow().get(key).cloned())
                });
            let internal = parse_i64_str_or_num(fill_obj.get("clientOid")).is_some_and(|v| v > 0);
            if !internal || reason.is_some() {
                if let Some(fill) =
                    crate::msg::external_futures_fill::ExternalFuturesFill::from_exchange(
                        7,
                        &Value::Object(fill_obj.clone()),
                        reason.as_deref(),
                    )
                {
                    count += usize::from(fill.emit(tx));
                    if let Some(key) = key.filter(|_| fill.reason.is_none()) {
                        let mut pending = self.external_fills.borrow_mut();
                        if pending.len() >= 8192 {
                            pending.pop_first();
                        }
                        let fills = pending.entry(key).or_default();
                        if !fills.iter().any(|v| v.trade_id == fill.trade_id) && fills.len() < 1024
                        {
                            fills.push(fill);
                        }
                    }
                }
                continue;
            }

            let symbol = fill_obj
                .get("symbol")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if symbol.is_empty() {
                continue;
            }

            let client_order_id = parse_i64_str_or_num(fill_obj.get("clientOid")).unwrap_or(0);
            if client_order_id <= 0 {
                continue;
            }

            let event_time = parse_i64_str_or_num(fill_obj.get("execTime"))
                .or_else(|| parse_i64_str_or_num(fill_obj.get("updatedTime")))
                .unwrap_or(top_timestamp);
            let trade_id = fill_obj
                .get("execId")
                .or_else(|| fill_obj.get("tradeId"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            let side = BitgetBasicOrderMsg::side_to_u8(
                fill_obj.get("side").and_then(|v| v.as_str()).unwrap_or(""),
            );
            let last_executed_quantity =
                parse_f64_str_or_num(fill_obj.get("execQty")).unwrap_or(0.0);
            if last_executed_quantity <= 0.0 {
                continue;
            }

            let last_executed_price =
                parse_f64_str_or_num(fill_obj.get("execPrice")).unwrap_or(0.0);

            let is_maker = fill_obj
                .get("tradeScope")
                .and_then(|v| v.as_str())
                .map(|s| {
                    let lower = s.to_ascii_lowercase();
                    if lower == "maker" || lower == "m" {
                        1
                    } else {
                        0
                    }
                })
                .unwrap_or(0);

            let venue = detect_order_venue(fill_obj, default_venue);
            let account_scope = bitget_scope_for_venue(venue);
            let msg = BasicTradeLiteMsg::create(
                venue,
                event_time,
                event_time,
                symbol,
                client_order_id,
                &trade_id,
                side,
                is_maker != 0,
                last_executed_price,
                last_executed_quantity,
            );

            let payload = msg.to_bytes();
            let event = BasicAccountEventMsg::create(
                BasicAccountEventType::TradeUpdateLite,
                account_scope,
                payload,
            );
            if tx.emit_with_dedup_key(event.to_bytes(), trade_lite_dedup_key(account_scope, &msg)) {
                count += 1;
            }
        }

        count
    }

    /// 解析 UTA `fast-fill` 频道（精简成交，仅 UTA 模式推送）。字段：`execId`。
    /// 参考: https://www.bitget.com/api-doc/uta/websocket/private/Fast-Fill-Channel
    fn parse_fast_fill_channel<S: AccountEventSink>(&self, json_value: &Value, tx: &S) -> usize {
        let mut count = 0;
        let top_timestamp = parse_i64_str_or_num(json_value.get("ts")).unwrap_or(0);
        let default_venue = detect_message_venue(json_value);

        for fill_obj in collect_data_objects(json_value) {
            let symbol = fill_obj
                .get("symbol")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if symbol.is_empty() {
                continue;
            }

            let client_order_id = parse_i64_str_or_num(fill_obj.get("clientOid")).unwrap_or(0);
            if client_order_id <= 0 {
                continue;
            }

            let exec_id = fill_obj
                .get("execId")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if exec_id.is_empty() {
                continue;
            }

            let event_time = parse_i64_str_or_num(fill_obj.get("execTime"))
                .or_else(|| parse_i64_str_or_num(fill_obj.get("updatedTime")))
                .unwrap_or(top_timestamp);

            let side = BitgetBasicOrderMsg::side_to_u8(
                fill_obj.get("side").and_then(|v| v.as_str()).unwrap_or(""),
            );
            let last_executed_quantity =
                parse_f64_str_or_num(fill_obj.get("execQty")).unwrap_or(0.0);
            if last_executed_quantity <= 0.0 {
                continue;
            }

            let last_executed_price =
                parse_f64_str_or_num(fill_obj.get("execPrice")).unwrap_or(0.0);

            let is_maker = fill_obj
                .get("tradeScope")
                .and_then(|v| v.as_str())
                .map(|s| {
                    let lower = s.to_ascii_lowercase();
                    matches!(lower.as_str(), "maker" | "m")
                })
                .unwrap_or(false);

            let venue = detect_order_venue(fill_obj, default_venue);
            let account_scope = bitget_scope_for_venue(venue);
            let msg = BasicTradeLiteMsg::create(
                venue,
                event_time,
                event_time,
                symbol,
                client_order_id,
                &exec_id,
                side,
                is_maker,
                last_executed_price,
                last_executed_quantity,
            );

            let payload = msg.to_bytes();
            let event = BasicAccountEventMsg::create(
                BasicAccountEventType::TradeUpdateLite,
                account_scope,
                payload,
            );
            if tx.emit_with_dedup_key(event.to_bytes(), trade_lite_dedup_key(account_scope, &msg)) {
                count += 1;
            }
        }

        count
    }
}

fn bitget_forced_close_reason(row: &Map<String, Value>) -> Option<&'static str> {
    use crate::msg::external_futures_fill::{bitget_reason, bitget_trade_side_reason};
    bitget_trade_side_reason(row.get("tradeSide").and_then(Value::as_str).unwrap_or(""))
        .or_else(|| bitget_reason(row.get("execType").and_then(Value::as_str).unwrap_or("")))
}

fn bitget_linear_order_key(row: &Map<String, Value>) -> Option<(String, String)> {
    if !row
        .get("category")?
        .as_str()?
        .eq_ignore_ascii_case("usdt-futures")
    {
        return None;
    }
    let symbol = row.get("symbol")?.as_str()?;
    let order_id = row.get("orderId")?.as_str()?;
    (symbol.len() > 4 && symbol.ends_with("USDT") && !order_id.is_empty())
        .then(|| (symbol.to_owned(), order_id.to_owned()))
}

impl Parser for BitgetAccountEventParser {
    fn parse<S: AccountEventSink>(&self, msg: Bytes, tx: &S) -> usize {
        let Some(root) = lazy_json::root_from_bytes(&msg) else {
            return 0;
        };

        if let Some(event) = lazy_json::get_string(&root, &["event"]) {
            if matches!(event.as_str(), "login" | "subscribe") {
                return 0;
            }
            if event == "error" {
                let json_str = std::str::from_utf8(msg.as_ref()).unwrap_or("<non-utf8>");
                warn!("Bitget: private ws error payload={}", json_str);
                return 0;
            }
        }

        let route = root
            .get("arg")
            .and_then(|arg| lazy_json::get_string(&arg, &["topic", "channel"]))
            .or_else(|| lazy_json::get_string(&root, &["topic"]))
            .unwrap_or_default();

        match route.as_str() {
            "account" => self.parse_account_channel(&root, tx),
            "position" | "positions" | "order" | "orders" | "fill" | "fills" | "fast-fill" => {
                let json_value: Value = match serde_json::from_slice(msg.as_ref()) {
                    Ok(v) => v,
                    Err(_) => return 0,
                };
                match route.as_str() {
                    "position" | "positions" => self.parse_positions_channel(&json_value, tx),
                    "order" | "orders" => self.parse_orders_channel(&json_value, tx),
                    "fill" | "fills" => self.parse_fill_channel(&json_value, tx),
                    "fast-fill" => self.parse_fast_fill_channel(&json_value, tx),
                    _ => 0,
                }
            }
            _ => {
                let json_str = std::str::from_utf8(msg.as_ref()).unwrap_or("<non-utf8>");
                if !route.is_empty() {
                    debug!("Bitget: ignored route={} payload={}", route, json_str);
                } else {
                    warn!("Bitget: unknown private payload={}", json_str);
                }
                0
            }
        }
    }
}

fn collect_data_objects(json_value: &Value) -> Vec<&Map<String, Value>> {
    match json_value.get("data") {
        Some(Value::Array(arr)) => arr.iter().filter_map(|v| v.as_object()).collect(),
        Some(Value::Object(obj)) => vec![obj],
        _ => Vec::new(),
    }
}

fn venue_from_category(category: &str) -> Option<u8> {
    let category = category.to_ascii_lowercase();
    if category.contains("coin-future") {
        return Some(BitgetBasicOrderMsg::VENUE_COIN_FUTURES);
    }
    if category.contains("future") || category.contains("swap") || category.contains("perp") {
        return Some(BitgetBasicOrderMsg::VENUE_FUTURES);
    }
    if category.contains("spot") || category.contains("margin") {
        return Some(BitgetBasicOrderMsg::VENUE_SPOT);
    }
    None
}

fn detect_message_venue(json_value: &Value) -> u8 {
    json_value
        .get("arg")
        .and_then(Value::as_object)
        .and_then(|arg| {
            arg.get("category")
                .or_else(|| arg.get("instType"))
                .and_then(Value::as_str)
        })
        .or_else(|| json_value.get("category").and_then(Value::as_str))
        .and_then(venue_from_category)
        .unwrap_or(BitgetBasicOrderMsg::VENUE_SPOT)
}

fn detect_order_venue(order_obj: &Map<String, Value>, default_venue: u8) -> u8 {
    if let Some(category) = order_obj.get("category").and_then(|v| v.as_str()) {
        if let Some(venue) = venue_from_category(category) {
            return venue;
        }
    }

    if let Some(inst_type) = order_obj.get("instType").and_then(|v| v.as_str()) {
        if let Some(venue) = venue_from_category(inst_type) {
            return venue;
        }
    }

    default_venue
}

fn bitget_scope_for_venue(venue: u8) -> BasicAccountScope {
    if venue == BitgetBasicOrderMsg::VENUE_COIN_FUTURES {
        BasicAccountScope::BitgetUnifiedCoinFutures
    } else {
        BasicAccountScope::BitgetUnified
    }
}

fn parse_f64_str_or_num(v: Option<&Value>) -> Option<f64> {
    v.and_then(|val| {
        if let Some(f) = val.as_f64() {
            Some(f)
        } else if let Some(i) = val.as_i64() {
            Some(i as f64)
        } else if let Some(u) = val.as_u64() {
            Some(u as f64)
        } else if let Some(s) = val.as_str() {
            s.parse::<f64>().ok()
        } else {
            None
        }
    })
}

fn parse_i64_str_or_num(v: Option<&Value>) -> Option<i64> {
    v.and_then(|val| {
        if let Some(i) = val.as_i64() {
            Some(i)
        } else if let Some(u) = val.as_u64() {
            Some(u as i64)
        } else if let Some(s) = val.as_str() {
            s.parse::<i64>().ok()
        } else {
            None
        }
    })
}

fn bitget_coin_debt(coin_obj: &LazyValue<'_>) -> (bool, f64, f64) {
    let has_liability_fields = ["borrow", "debt", "debts"]
        .iter()
        .any(|key| lazy_json::field_present_non_empty(coin_obj, key));
    let debt_total = lazy_json::get_f64(coin_obj, &["debts", "debt"]).unwrap_or(0.0);
    if let Some(borrowed) = lazy_json::get_f64(coin_obj, &["borrow"]) {
        let interest = (debt_total - borrowed).max(0.0);
        (has_liability_fields, borrowed, interest)
    } else {
        (has_liability_fields, debt_total, 0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_event::test_sink::TestAccountEventSink;
    use crate::msg::basic_account_msg::{
        split_basic_account_event, BasicAccountRiskMsg, BasicBalanceMsg, BasicBorrowInterestMsg,
    };
    use crate::msg::bitget_account_msg::BitgetBasicOrderMsg;

    #[test]
    fn external_fill_and_forced_order_join_in_either_arrival_order() {
        use crate::msg::external_futures_fill::ExternalFuturesFill;
        for fill_first in [true, false] {
            let parser = BitgetAccountEventParser::new();
            let sink = TestAccountEventSink::new();
            let fill = serde_json::json!({"arg":{"instType":"UTA","topic":"fill"},"data":[{"category":"usdt-futures","symbol":"BTCUSDT","orderId":"9001","clientOid":"exchange-owned","execId":"9002","execTime":"1700000000000","side":"sell","execPrice":"50000","execQty":"0.2"}]});
            let order = serde_json::json!({"arg":{"instType":"UTA","topic":"order"},"data":[{"category":"USDT-FUTURES","symbol":"BTCUSDT","orderId":"9001","clientOid":"exchange-owned","execType":"liquidation","side":"sell","orderType":"market","orderStatus":"filled","qty":"0.2","cumExecQty":"0.2","avgPrice":"50000"}]});
            let events = if fill_first {
                vec![fill, order]
            } else {
                vec![order, fill]
            };
            for event in events {
                parser.parse(Bytes::from(event.to_string()), &sink);
            }
            let mut factual = Vec::new();
            while let Some(raw) = sink.recv() {
                let (kind, _, body) = split_basic_account_event(&raw).unwrap();
                if kind == BasicAccountEventType::ExternalFuturesFill {
                    let fill = ExternalFuturesFill::from_bytes(body).unwrap();
                    if fill.reason.is_some() {
                        factual.push(fill);
                    }
                }
            }
            assert_eq!(factual.len(), 1);
            assert_eq!(factual[0].reason.as_deref(), Some("liquidation"));
            assert_eq!(factual[0].trade_id, "9002");
        }
    }

    #[test]
    fn adl_fill_uses_documented_trade_side_even_with_numeric_client_oid() {
        use crate::msg::external_futures_fill::ExternalFuturesFill;
        for (trade_side, side) in [
            ("dte_sys_adl_close_long", "sell"),
            ("dte_sys_adl_close_short", "buy"),
            ("dte_sys_adl_buy_in_single_side_mode", "buy"),
            ("dte_sys_adl_sell_in_single_side_mode", "sell"),
        ] {
            let parser = BitgetAccountEventParser::new();
            let sink = TestAccountEventSink::new();
            let row = serde_json::json!({"arg":{"instType":"UTA","topic":"fill"},"data":[{
                "category":"usdt-futures","symbol":"BTCUSDT","orderId":"9001","clientOid":"12345",
                "execId":"9002","execTime":"1793355400797","side":side,"tradeSide":trade_side,
                "execPrice":"50000","execQty":"0.2","tradeScope":"taker"
            }]});
            assert_eq!(parser.parse(Bytes::from(row.to_string()), &sink), 1);
            let raw = sink.recv().unwrap();
            let (kind, scope, body) = split_basic_account_event(&raw).unwrap();
            assert_eq!(kind, BasicAccountEventType::ExternalFuturesFill);
            assert_eq!(scope, BasicAccountScope::BitgetUnified);
            let fill = ExternalFuturesFill::from_bytes(body).unwrap();
            assert_eq!(fill.reason.as_deref(), Some("adl"));
            assert_eq!(fill.order_id, "9001");
            assert_eq!(fill.trade_id, "9002");
            assert_eq!(fill.quantity, 0.2);
            assert_eq!(fill.side, if side == "buy" { 1 } else { 2 });
            assert_eq!(fill.timestamp_us, 1_793_355_400_797_000);
            assert!(sink.recv().is_none());
        }
    }

    #[test]
    fn adl_order_joins_factual_fills_without_inventing_an_aggregate_fill() {
        use crate::msg::external_futures_fill::ExternalFuturesFill;
        for fill_first in [true, false] {
            let parser = BitgetAccountEventParser::new();
            let sink = TestAccountEventSink::new();
            let fill = serde_json::json!({"arg":{"instType":"UTA","topic":"fill"},"data":[{
                "category":"usdt-futures","symbol":"BTCUSDT","orderId":"9001","clientOid":"exchange-owned",
                "tradeId":"9002","execTime":"1793355400797","side":"buy","execPrice":"50000","execQty":"0.2"
            }]});
            let order = serde_json::json!({"arg":{"instType":"UTA","topic":"order"},"data":[{
                "category":"usdt-futures","symbol":"BTCUSDT","orderId":"9001","clientOid":"12345",
                "side":"buy","tradeSide":"dte_sys_adl_buy_in_single_side_mode","execType":"reduce",
                "orderType":"market","orderStatus":"filled","cumExecQty":"0.2","avgPrice":"50000"
            }]});
            for event in if fill_first {
                [fill, order]
            } else {
                [order, fill]
            } {
                parser.parse(Bytes::from(event.to_string()), &sink);
            }
            let mut adl_fills = Vec::new();
            let mut aggregate_orders = 0;
            while let Some(raw) = sink.recv() {
                let (kind, _, body) = split_basic_account_event(&raw).unwrap();
                match kind {
                    BasicAccountEventType::ExternalFuturesFill => {
                        let fill = ExternalFuturesFill::from_bytes(body).unwrap();
                        if fill.reason.as_deref() == Some("adl") {
                            adl_fills.push(fill);
                        }
                    }
                    BasicAccountEventType::OrderUpdate => {
                        aggregate_orders += 1;
                        assert_eq!(
                            BitgetBasicOrderMsg::from_bytes(body)
                                .unwrap()
                                .client_order_id,
                            0
                        );
                    }
                    _ => panic!("forced close must not emit a strategy fill"),
                }
            }
            assert_eq!(aggregate_orders, 1);
            assert_eq!(adl_fills.len(), 1);
            assert_eq!(adl_fills[0].trade_id, "9002");
            assert_eq!(adl_fills[0].quantity, 0.2);
        }
    }

    #[test]
    fn adl_requires_a_valid_usdt_native_fill_and_never_uses_notifications_as_fills() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let mut event = serde_json::json!({"arg":{"instType":"UTA","topic":"fill"},"data":[{
            "category":"usdt-futures","symbol":"BTCUSDT","orderId":"9001","clientOid":"exchange-owned",
            "execId":"9002","execTime":"1793355400797","side":"buy",
            "tradeSide":"dte_sys_adl_buy_in_single_side_mode","execPrice":"50000","execQty":"0"
        }]});
        assert_eq!(parser.parse(Bytes::from(event.to_string()), &sink), 0);
        event["data"][0]["execQty"] = serde_json::json!("0.2");
        for category in ["spot", "margin", "coin-futures", "usdc-futures"] {
            event["data"][0]["category"] = serde_json::json!(category);
            assert_eq!(parser.parse(Bytes::from(event.to_string()), &sink), 0);
        }
        let notice = serde_json::json!({"arg":{"instType":"UTA","topic":"adl-notification"},"data":[{
            "symbol":"BTCUSDT","side":"buy","status":"triggered","price":"50000","amount":"0.2","ts":"1793355400797"
        }]});
        assert_eq!(parser.parse(Bytes::from(notice.to_string()), &sink), 0);
        assert!(sink.recv().is_none());
    }

    #[test]
    fn adl_order_join_requires_the_same_usdt_market_and_symbol() {
        use crate::msg::external_futures_fill::ExternalFuturesFill;
        for (category, symbol) in [
            ("spot", "ETHUSDT"),
            ("coin-futures", "ETHUSDT"),
            ("usdc-futures", "ETHUSDT"),
            ("usdt-futures", "BTCUSDT"),
        ] {
            let parser = BitgetAccountEventParser::new();
            let sink = TestAccountEventSink::new();
            let fill = serde_json::json!({"arg":{"instType":"UTA","topic":"fill"},"data":[{
                "category":"usdt-futures","symbol":"ETHUSDT","orderId":"9001","clientOid":"exchange-owned",
                "execId":"9002","execTime":"1793355400797","side":"buy","execPrice":"3000","execQty":"0.2"
            }]});
            let order = serde_json::json!({"arg":{"instType":"UTA","topic":"order"},"data":[{
                "category":category,"symbol":symbol,"orderId":"9001","clientOid":"exchange-owned",
                "tradeSide":"dte_sys_adl_buy_in_single_side_mode"
            }]});
            for event in [fill, order] {
                parser.parse(Bytes::from(event.to_string()), &sink);
            }
            while let Some(raw) = sink.recv() {
                let (kind, _, body) = split_basic_account_event(&raw).unwrap();
                if kind == BasicAccountEventType::ExternalFuturesFill {
                    assert_eq!(ExternalFuturesFill::from_bytes(body).unwrap().reason, None);
                }
            }
        }
    }

    #[test]
    fn account_channel_emits_zero_borrow_when_liability_fields_are_present() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let account = Bytes::from_static(
            br#"{
                "arg":{"channel":"account","instType":"UTA"},
                "ts":"1710000000999",
                "data":[
                    {
                        "uTime":"1710000000123",
                        "coin":[
                            {"coin":"USDT","balance":"1000","borrow":"0","debts":"0"}
                        ]
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(account, &sink);
        assert_eq!(emitted, 2);

        let wrapped_balance = sink.recv().expect("balance event");
        let (event_type, scope, _) =
            split_basic_account_event(&wrapped_balance).expect("wrapped balance");
        assert_eq!(event_type, BasicAccountEventType::BalanceUpdate);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);

        let wrapped_borrow = sink.recv().expect("zero borrow event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped_borrow).expect("wrapped borrow");
        assert_eq!(event_type, BasicAccountEventType::BorrowInterest);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);
        let msg = BasicBorrowInterestMsg::from_bytes(payload).expect("borrow payload");
        assert_eq!(msg.symbol, "USDT");
        assert_eq!(msg.borrowed, 0.0);
        assert_eq!(msg.interest, 0.0);
    }

    #[test]
    fn account_channel_converts_bitget_net_balance_to_gross_wallet() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let account = Bytes::from_static(
            br#"{
                "arg":{"channel":"account","instType":"UTA"},
                "ts":"1710000000999",
                "data":[
                    {
                        "uTime":"1710000000123",
                        "coin":[
                            {"coin":"SOL","equity":"-70.8","balance":"-70.8","debt":"70.8"}
                        ]
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(account, &sink);
        assert_eq!(emitted, 2);

        let wrapped_balance = sink.recv().expect("balance event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped_balance).expect("wrapped balance");
        assert_eq!(event_type, BasicAccountEventType::BalanceUpdate);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);
        let balance = BasicBalanceMsg::from_bytes(payload).expect("balance payload");
        assert_eq!(balance.symbol, "SOL");
        assert!(balance.wallet.abs() < 1e-12);

        let wrapped_borrow = sink.recv().expect("borrow event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped_borrow).expect("wrapped borrow");
        assert_eq!(event_type, BasicAccountEventType::BorrowInterest);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);
        let borrow = BasicBorrowInterestMsg::from_bytes(payload).expect("borrow payload");
        assert_eq!(borrow.symbol, "SOL");
        assert!((borrow.borrowed - 70.8).abs() < 1e-12);
        assert_eq!(borrow.interest, 0.0);
        assert!((balance.wallet - borrow.borrowed - borrow.interest + 70.8).abs() < 1e-12);
    }

    #[test]
    fn account_channel_adds_locked_to_balance_wallet() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let account = Bytes::from_static(
            br#"{
                "arg":{"channel":"account","instType":"UTA"},
                "ts":"1710000000999",
                "data":[
                    {
                        "uTime":"1710000000123",
                        "coin":[
                            {"coin":"USDT","equity":"120","balance":"100","locked":"15.5","borrow":"0","debts":"0"}
                        ]
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(account, &sink);
        assert_eq!(emitted, 2);

        let wrapped_balance = sink.recv().expect("balance event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped_balance).expect("wrapped balance");
        assert_eq!(event_type, BasicAccountEventType::BalanceUpdate);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);
        let msg = BasicBalanceMsg::from_bytes(payload).expect("balance payload");
        assert_eq!(msg.symbol, "USDT");
        assert!((msg.wallet - 115.5).abs() < 1e-12);
    }

    #[test]
    fn account_risk_parses_account_channel_top_level_metrics() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let account = Bytes::from_static(
            br#"{
                "arg":{"channel":"account","instType":"UTA"},
                "ts":"1710000000999",
                "data":[
                    {
                        "uTime":"1710000000123",
                        "totalEquity":"100123.45",
                        "effEquity":"99876.50",
                        "mmr":"1500.00",
                        "imr":"8000.00",
                        "mgnRatio":"5.23",
                        "totalLiabilities":"100.0",
                        "notionalUsd":"300000.00",
                        "coin":[
                            {"coin":"USDT","balance":"1000","borrow":"0","debts":"0"}
                        ]
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(account, &sink);
        assert_eq!(emitted, 3);

        let _balance = sink.recv().expect("balance event");
        let _borrow = sink.recv().expect("borrow event");
        let wrapped_risk = sink.recv().expect("risk event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped_risk).expect("wrapped risk");
        assert_eq!(event_type, BasicAccountEventType::AccountRisk);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);
        let risk = BasicAccountRiskMsg::from_bytes(payload).expect("risk payload");
        assert_eq!(risk.timestamp, 1_710_000_000_123);
        assert!((risk.adj_equity_usd - 99_876.50).abs() < 1e-9);
        assert!((risk.actual_equity_usd - 100_123.45).abs() < 1e-9);
        assert!((risk.maintenance_margin_usd - 1_500.0).abs() < 1e-9);
        assert!((risk.initial_margin_usd - 8_000.0).abs() < 1e-9);
        assert_eq!(risk.available_margin_usd, 91_876.50);
        assert!((risk.margin_ratio - (99_876.50 / 1_500.0)).abs() < 1e-12);
        assert!((risk.borrowed_usd - 100.0).abs() < 1e-12);
        assert!((risk.notional_usd - 300_000.0).abs() < 1e-9);
    }

    #[test]
    fn missing_risk_amounts_do_not_combine_across_account_updates() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let msg = Bytes::from_static(
            br#"{"arg":{"channel":"account","instType":"UTA"},"data":[
          {"ts":"1","totalEquity":"100","effEquity":"98"},
          {"ts":"2","totalEquity":"100","imr":"4"},
          {"ts":"3","effEquity":"90","imr":"0"},
          {"ts":"4","effEquity":"90","imr":"100"}
        ]}"#,
        );
        assert_eq!(parser.parse(msg, &sink), 4);
        for expected in [None, None, Some(90.), Some(-10.)] {
            let raw = sink.recv().unwrap();
            let (_, _, p) = split_basic_account_event(&raw).unwrap();
            let free = BasicAccountRiskMsg::from_bytes(p)
                .unwrap()
                .available_margin_usd;
            assert_eq!(free.is_finite().then_some(free), expected);
        }
    }

    #[test]
    fn account_risk_treats_mmr_at_or_below_floor_as_safe() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let account = Bytes::from_static(
            br#"{
                "arg":{"channel":"account","instType":"UTA"},
                "data":[{
                    "uTime":"1710000000123",
                    "totalEquity":"100",
                    "effEquity":"99",
                    "mmr":"0.5"
                }]
            }"#,
        );

        assert_eq!(parser.parse(account, &sink), 1);
        let wrapped_risk = sink.recv().expect("risk event");
        let (_, _, payload) = split_basic_account_event(&wrapped_risk).expect("wrapped risk");
        let risk = BasicAccountRiskMsg::from_bytes(payload).expect("risk payload");
        assert_eq!(
            risk.margin_ratio,
            crate::msg::bitget_account_msg::BITGET_SAFE_MARGIN_RATIO
        );
    }

    #[test]
    fn fill_channel_emits_trade_update_lite_event() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let fill = Bytes::from_static(
            br#"{
                "arg":{"channel":"fill","instType":"USDT-FUTURES"},
                "ts":"1710000000999",
                "data":[
                    {
                        "category":"USDT-FUTURES",
                        "symbol":"BTCUSDT",
                        "orderId":"998877",
                        "clientOid":"123456",
                        "tradeId":"556677",
                        "side":"buy",
                        "orderType":"limit",
                        "tradeScope":"maker",
                        "execQty":"0.002",
                        "execPrice":"64000.5",
                        "execTime":"1710000000123",
                        "feeDetail":[{"feeCoin":"USDT"}]
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(fill, &sink);
        assert_eq!(emitted, 1);

        let wrapped = sink.recv().expect("trade lite event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped).expect("wrapped trade lite");
        assert_eq!(event_type, BasicAccountEventType::TradeUpdateLite);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);

        let msg = BasicTradeLiteMsg::from_bytes(payload).expect("trade lite payload");
        assert_eq!(msg.venue, BitgetBasicOrderMsg::VENUE_FUTURES);
        assert_eq!(msg.symbol, "BTCUSDT");
        assert_eq!(msg.client_order_id, 123456);
        assert_eq!(msg.trade_id_str(), "556677");
        assert_eq!(msg.side, 1);
        assert_eq!(msg.is_maker, 1);
        assert!((msg.last_executed_price - 64000.5).abs() < 1e-9);
        assert!((msg.last_executed_quantity - 0.002).abs() < 1e-9);
    }

    #[test]
    fn order_channel_emits_trade_like_update_for_taker_market_fill_using_avg_price() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();

        let order = Bytes::from_static(
            br#"{
                "action":"snapshot",
                "arg":{"instType":"UTA","topic":"order"},
                "ts":1742367838124,
                "data":[
                    {
                        "category":"usdt-futures",
                        "symbol":"BTCUSDT",
                        "orderId":"998877",
                        "clientOid":"123456",
                        "price":"",
                        "qty":"0.001",
                        "orderType":"market",
                        "timeInForce":"gtc",
                        "side":"buy",
                        "cumExecQty":"0.001",
                        "cumExecValue":"83.1315",
                        "avgPrice":"83131.5",
                        "orderStatus":"filled",
                        "feeDetail":[{"feeCoin":"USDT","fee":"0.0332526"}],
                        "createdTime":"1742367838101",
                        "updatedTime":"1742367838115"
                    }
                ]
            }"#,
        );

        let emitted = parser.parse(order, &sink);
        assert_eq!(emitted, 1);

        let wrapped = sink.recv().expect("order event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped).expect("wrapped order event");
        assert_eq!(event_type, BasicAccountEventType::OrderUpdate);
        assert_eq!(scope, BasicAccountScope::BitgetUnified);

        let msg = BitgetBasicOrderMsg::from_bytes(payload).expect("bitget order payload");
        assert_eq!(msg.venue, BitgetBasicOrderMsg::VENUE_FUTURES);
        assert_eq!(msg.symbol, "BTCUSDT");
        assert_eq!(msg.order_id, 998877);
        assert_eq!(msg.client_order_id, 123456);
        assert_eq!(msg.order_type, 3);
        assert_eq!(msg.execution_type, 5);
        assert_eq!(msg.order_status, 3);
        assert_eq!(msg.is_maker, 0);
        assert!((msg.cumulative_filled_quantity - 0.001).abs() < 1e-12);
        assert!((msg.price - 83131.5).abs() < 1e-9);
        assert!((msg.last_executed_price - 83131.5).abs() < 1e-9);
        assert!((msg.last_executed_price - 83131.5).abs() < 1e-9);
    }

    #[test]
    fn bitget_limit_uses_resting_price_and_requires_cumulative_on_cancel() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let mut msg = serde_json::json!({"arg":{"instType":"UTA","topic":"order"},"data":[{
            "category":"USDT-FUTURES","symbol":"BTCUSDT","orderId":"998877","clientOid":"123456",
            "price":"64000","qty":"2","orderType":"limit","side":"sell","avgPrice":"64100",
            "orderStatus":"partially_filled","cumExecQty":"1","updatedTime":"1710000000123"
        }]});
        assert_eq!(parser.parse(Bytes::from(msg.to_string()), &sink), 1);
        let order = sink.recv().unwrap();
        let (_, scope, body) = split_basic_account_event(&order).unwrap();
        let mut u = BitgetBasicOrderMsg::from_bytes(body).unwrap();
        assert_eq!((u.price, u.last_executed_price), (64000., 64100.));
        let key = super::bitget_order_dedup_key(scope, &u);
        u.price += 1.;
        assert_ne!(super::bitget_order_dedup_key(scope, &u), key);
        msg["data"][0]["orderStatus"] = serde_json::json!("cancelled");
        msg["data"][0].as_object_mut().unwrap().remove("cumExecQty");
        assert_eq!(parser.parse(Bytes::from(msg.to_string()), &sink), 0);
    }

    #[test]
    fn coin_futures_order_uses_top_level_category_fallback() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let order = Bytes::from_static(
            br#"{
                "arg":{"topic":"order","category":"COIN-FUTURES"},
                "ts":"1710000000999",
                "data":[{
                    "symbol":"BTCUSD_CM","orderId":"998877","clientOid":"123456",
                    "price":"64000","qty":"125","orderType":"limit","side":"sell",
                    "orderStatus":"live","updatedTime":"1710000000123"
                }]
            }"#,
        );

        assert_eq!(parser.parse(order, &sink), 1);
        let wrapped = sink.recv().expect("order event");
        let (_, scope, payload) = split_basic_account_event(&wrapped).expect("wrapped order event");
        assert_eq!(scope, BasicAccountScope::BitgetUnifiedCoinFutures);
        let msg = BitgetBasicOrderMsg::from_bytes(payload).expect("order payload");
        assert_eq!(msg.venue, BitgetBasicOrderMsg::VENUE_COIN_FUTURES);
        assert_eq!(msg.symbol, "BTCUSD_CM");
    }

    #[test]
    fn coin_futures_position_uses_object_category_and_scope() {
        let parser = BitgetAccountEventParser::new();
        let sink = TestAccountEventSink::new();
        let position = Bytes::from_static(
            br#"{
                "arg":{"topic":"position","instType":"UTA"},
                "ts":"1710000000999",
                "data":[{
                    "category":"COIN-FUTURES","symbol":"BTCUSD_CM","posSide":"net",
                    "size":"125","unrealizedPnl":"0.001","updatedTime":"1710000000123"
                }]
            }"#,
        );

        assert_eq!(parser.parse(position, &sink), 2);
        let wrapped = sink.recv().expect("position event");
        let (event_type, scope, payload) =
            split_basic_account_event(&wrapped).expect("wrapped position event");
        assert_eq!(event_type, BasicAccountEventType::PositionUpdate);
        assert_eq!(scope, BasicAccountScope::BitgetUnifiedCoinFutures);
        let msg = BasicPositionMsg::from_bytes(payload).expect("position payload");
        assert_eq!(msg.inst_id, "BTCUSD_CM");
        assert_eq!(msg.position_amount, 125.0);
    }
}
