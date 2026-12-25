use super::*;
use mkt_parsers::msg::basic_account_msg::{
    split_basic_account_event, BinanceBasicOrderMsg, OkexOrderMsg,
};
use order_common::{ExecutionType, OrderStatus, TradeUpdate};
use serde_json::json;

const START: i64 = 1_000;

fn order(state: &str, executed: &str, amount: &str) -> Value {
    json!({"channel":"Orders","data":{
        "portfolioId":"123","exchangeType":"BINANCE","businessType":"PERP",
        "sym":"BINANCE_PERP_BTC_USDT","orderId":"10","clientOrderId":"20",
        "limitPrice":"100","orderQty":"0.3","quoteOrderQty":"0","side":"SELL",
        "exchangeOrderType":"LIMIT","timeInForce":"GTX","executedQty":executed,
        "executedAmount":amount,"executedAvgPrice":"100","lastExecutedQty":"0",
        "lastExecutedPrice":"0","lastExecutedAmount":"0","fee":"0","feeCoin":"",
        "rebate":"0","rebateCoin":"","orderState":state,"action":"",
        "updateAt":"3000","createAt":"2000"}})
}

fn trade(id: &str, quantity: &str, price: &str, role: &str) -> Value {
    json!({"portfolioId":"123","exchangeType":"BINANCE","businessType":"PERP",
        "sym":"BINANCE_PERP_BTC_USDT","transactionId":id,"orderId":"10","clientOrderId":"20",
        "side":"SELL","quantity":quantity,"price":price,"createAt":"2500","rpnl":"1.5",
        "execType":role,"tradingFee":"-0.01","tradingFeeCoin":"USDT",
        "fee":"0","feeCoin":"","rebate":"0.01","rebateCoin":"USDT"})
}

fn stream() -> OrderStream {
    OrderStream::new("123".into(), "BINANCE", START)
}

fn decode(events: Vec<Bytes>) -> Vec<BinanceBasicOrderMsg> {
    events
        .iter()
        .map(|event| {
            let (_, _, body) = split_basic_account_event(event).unwrap();
            BinanceBasicOrderMsg::from_bytes(body).unwrap()
        })
        .collect()
}

fn state(msg: &BinanceBasicOrderMsg) -> OrderStatus {
    OrderStatus::from_u8(msg.order_status).unwrap()
}

#[test]
fn a_trade_becomes_the_native_fill_event() {
    let (mut s, now) = (stream(), Instant::now());
    assert!(s.order(&order("NEW", "0", "0"), now).unwrap().is_empty());
    let open = decode(s.order(&order("OPEN", "0", "0"), now).unwrap());
    assert_eq!((open.len(), state(&open[0])), (1, OrderStatus::New));

    let fill = decode(
        s.trade(&trade("77", "0.1", "101", "MAKER"), false, now)
            .unwrap(),
    );
    assert_eq!(fill.len(), 1);
    let fill = &fill[0];
    assert_eq!(fill.execution_type, ExecutionType::Trade.to_u8());
    assert_eq!(state(fill), OrderStatus::PartiallyFilled);
    assert_eq!(
        (fill.order_id, fill.client_order_id, fill.trade_id),
        (10, 20, 77)
    );
    assert_eq!(
        (fill.last_executed_quantity, fill.last_executed_price),
        (0.1, 101.0)
    );
    assert_eq!(fill.cumulative_filled_quantity, 0.1);
    assert_eq!(fill.factual_is_maker(), Some(true));
    assert_eq!(
        (fill.commission, fill.commission_asset.as_str()),
        (-0.01, "USDT")
    );
    assert_eq!((fill.realized_pnl, fill.trade_time), (1.5, 2500));
}

#[test]
fn a_state_ahead_of_its_trades_waits_and_the_last_trade_finishes_the_order() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    assert!(s
        .order(&order("FILLED", "0.3", "30"), now)
        .unwrap()
        .is_empty());
    let first = decode(
        s.trade(&trade("1", "0.1", "100", "TAKER"), false, now)
            .unwrap(),
    );
    assert_eq!(state(&first[0]), OrderStatus::PartiallyFilled);
    let last = decode(
        s.trade(&trade("2", "0.2", "100", "MAKER"), false, now)
            .unwrap(),
    );
    assert_eq!((last.len(), state(&last[0])), (1, OrderStatus::Filled));
    // 0.1 + 0.2 must be the reported total, not 0.30000000000000004.
    assert_eq!(last[0].cumulative_filled_quantity, 0.3);
    assert!(s.expire(now + FILL_WAIT * 2).unwrap().is_empty());
}

#[test]
fn trades_ahead_of_the_state_are_finished_by_it_once() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    s.trade(&trade("1", "0.3", "100", "TAKER"), false, now)
        .unwrap();
    let done = decode(s.order(&order("FILLED", "0.3", "30"), now).unwrap());
    assert_eq!((done.len(), state(&done[0])), (1, OrderStatus::Filled));
    assert_eq!(done[0].last_executed_quantity, 0.0);
    assert!(s
        .order(&order("FILLED", "0.3", "30"), now)
        .unwrap()
        .is_empty());
}

#[test]
fn a_cancel_is_reported_after_the_fills_it_counts() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    assert!(s
        .order(&order("CANCELLED", "0.1", "10"), now)
        .unwrap()
        .is_empty());
    let out = decode(
        s.trade(&trade("1", "0.1", "100", "MAKER"), false, now)
            .unwrap(),
    );
    assert_eq!(
        out.iter().map(state).collect::<Vec<_>>(),
        [OrderStatus::PartiallyFilled, OrderStatus::Canceled]
    );
    assert_eq!(out[1].cumulative_filled_quantity, 0.1);
}

#[test]
fn a_missing_trade_is_completed_from_the_order_totals_without_counting_it_twice() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    s.trade(&trade("1", "0.1", "100", "MAKER"), false, now)
        .unwrap();
    // 0.1 at 100 is known, so the missing 0.2 traded at 110.
    s.order(&order("FILLED", "0.3", "32"), now).unwrap();
    assert!(s.expire(now + FILL_WAIT / 2).unwrap().is_empty());
    let out = decode(s.expire(now + FILL_WAIT).unwrap());
    assert_eq!((out.len(), state(&out[0])), (1, OrderStatus::Filled));
    assert!((out[0].last_executed_price - 110.0).abs() < 1e-9);
    assert!((out[0].last_executed_quantity - 0.2).abs() < 1e-12);
    assert_eq!(out[0].factual_is_maker(), None);
    assert!(s
        .trade(&trade("2", "0.2", "110", "TAKER"), false, now)
        .unwrap()
        .is_empty());
}

#[test]
fn push_and_history_copies_of_a_trade_count_once() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    assert_eq!(
        s.trade(&trade("1", "0.1", "100", "MAKER"), false, now)
            .unwrap()
            .len(),
        1
    );
    assert!(s
        .trade(&trade("1", "0.1", "100", "MAKER"), true, now)
        .unwrap()
        .is_empty());
    let gap = decode(
        s.trade(&trade("2", "0.1", "100", "MAKER"), true, now)
            .unwrap(),
    );
    assert_eq!(
        (gap[0].cumulative_filled_quantity, gap[0].commission),
        (0.2, -0.01)
    );
}

#[test]
fn trades_received_before_the_order_are_kept_for_it() {
    let (mut s, now) = (stream(), Instant::now());
    assert!(s
        .trade(&trade("1", "0.1", "100", "MAKER"), false, now)
        .unwrap()
        .is_empty());
    let out = decode(
        s.order(&order("PARTIALLY_FILLED", "0.1", "10"), now)
            .unwrap(),
    );
    assert_eq!((out.len(), out[0].last_executed_quantity), (1, 0.1));
}

#[test]
fn an_order_from_before_this_start_continues_from_its_total() {
    let now = Instant::now();
    let mut s = OrderStream::new("123".into(), "BINANCE", 2_900);
    let first = decode(
        s.order(&order("PARTIALLY_FILLED", "0.1", "10"), now)
            .unwrap(),
    );
    assert_eq!((first.len(), first[0].cumulative_filled_quantity), (1, 0.1));
    // Older than the snapshot, so already counted.
    assert!(s
        .trade(&trade("1", "0.1", "100", "MAKER"), false, now)
        .unwrap()
        .is_empty());
    let mut later = trade("2", "0.1", "100", "MAKER");
    later["createAt"] = json!("3500");
    let next = decode(s.trade(&later, false, now).unwrap());
    assert_eq!(next[0].cumulative_filled_quantity, 0.2);
}

#[test]
fn a_smaller_size_after_an_amendment_does_not_finish_the_order_early() {
    let (mut s, now) = (stream(), Instant::now());
    s.order(&order("OPEN", "0", "0"), now).unwrap();
    let out = decode(
        s.trade(&trade("1", "0.3", "100", "MAKER"), false, now)
            .unwrap(),
    );
    assert_eq!(state(&out[0]), OrderStatus::PartiallyFilled);
    let mut amended = order("OPEN", "0.3", "30");
    amended["data"]["orderQty"] = json!("0.5");
    amended["data"]["action"] = json!("AMEND_COMPLETED");
    let out = decode(s.order(&amended, now).unwrap());
    assert_eq!(out[0].execution_type, ExecutionType::Replaced.to_u8());
    assert_eq!(
        (out[0].quantity, out[0].cumulative_filled_quantity),
        (0.5, 0.3)
    );
}

#[test]
fn manual_orders_and_foreign_portfolios_reach_no_strategy() {
    let (mut s, now) = (stream(), Instant::now());
    let mut manual = trade("1", "0.1", "100", "TAKER");
    manual["clientOrderId"] = json!("web_order");
    assert!(s.trade(&manual, false, now).unwrap().is_empty());
    let mut foreign = trade("2", "0.1", "100", "TAKER");
    foreign["portfolioId"] = json!("999");
    assert!(s.trade(&foreign, false, now).is_err());
}

#[test]
fn okx_fills_carry_the_native_role_and_size() {
    let now = Instant::now();
    let mut s = OrderStream::new("123".into(), "OKX", START);
    let mut open = order("OPEN", "0", "0");
    let mut fill = trade("9", "0.1", "100", "TAKER");
    for row in [&mut open["data"], &mut fill] {
        row["exchangeType"] = json!("OKX");
        row["sym"] = json!("OKX_PERP_BTC_USDT");
    }
    s.order(&open, now).unwrap();
    let out = s.trade(&fill, false, now).unwrap();
    let (_, _, body) = split_basic_account_event(&out[0]).unwrap();
    let msg = OkexOrderMsg::from_bytes(body).unwrap();
    assert_eq!(
        (msg.trade_id, msg.fill_size, msg.fill_price),
        (9, 0.1, 100.0)
    );
    assert_eq!(msg.factual_is_maker(), Some(false));
}
