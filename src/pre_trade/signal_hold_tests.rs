//! `arb_spread_1min` and `arb_spread` on one symbol, from the open signal to
//! the hedge order, through the real handler, order manager and exchange report
//! path. Only the send itself is captured.
use super::handle_trade_signal_view;
use crate::pre_trade::monitor_channel::tests::{dispatch_order_update, install_okex_binance_pair};
use crate::pre_trade::monitor_channel::MonitorChannel;
use crate::pre_trade::trade_eng_channel::{test_sink, TradeEngHub};
use crate::pre_trade::PersistChannel;
use crate::strategy::arb_hedge_strategy::ArbHedgeStrategy;
use crate::strategy::arb_open_strategy::ArbOpenStrategy;
use crate::strategy::open_strategy_common::OpenStrategyCommon;
use crate::strategy::Strategy;
use mkt_parsers::msg::basic_account_msg::{
    BasicAccountEventType, BinanceBasicOrderMsg, OkexOrderMsg,
};
use order_common::{ExecutionType, OrderStatus, OrderType, Side, TimeInForce, TradingVenue};
use runtime_common::time_util::get_timestamp_us;
use signal_common::cancel_signal::{ArbCancelCtx, ArbCancelReason};
use signal_common::common::{SignalBytes, TradingLeg};
use signal_common::open_signal::ArbOpenCtx;
use signal_common::signal_hold::SignalHoldMsg;
use signal_common::tick_math::QuantizedValue;
use signal_common::trade_signal::{SignalType, TradeSignal, TradeSignalView};

const OKX: TradingVenue = TradingVenue::OkexFutures;
const BN: TradingVenue = TradingVenue::BinanceFutures;
const SYMBOL: &str = "FILUSDT";
/// One OKX contract is 0.1 FIL; 100 contracts are 10 FIL, or 50U.
const CONTRACT: f64 = 0.1;
const PRICE: f64 = 5.0;
const HOLD: &[u8] = b"arb_spread_1min|1:qty=10:bar_ts=60:rule=a";
const HOLD_B: &[u8] = b"arb_spread_1min|1:qty=10:bar_ts=60:rule=b";
const SPREAD: &[u8] = b"1:ret_qtl=0.5";
const SPREAD_TAKER: &[u8] = b"2:ret_qtl=0.5";

struct Desk {
    now: i64,
}

impl Desk {
    fn new() -> Self {
        test_sink::install();
        PersistChannel::disable_for_test();
        let _ = TradeEngHub::initialize(std::iter::empty::<&str>());
        install_okex_binance_pair(SYMBOL, CONTRACT, PRICE);
        Self {
            now: get_timestamp_us(),
        }
    }

    fn send(&self, kind: SignalType, context: bytes::Bytes) {
        let bytes = TradeSignal::create(kind, 1, 0.0, context).to_bytes();
        handle_trade_signal_view(TradeSignalView::from_bytes(&bytes).unwrap(), self.now);
    }

    fn open(&self, side: Side, contracts: f64, from_key: &[u8]) -> i64 {
        let mut ctx = ArbOpenCtx::new();
        ctx.opening_leg = TradingLeg::new(OKX, PRICE, PRICE, self.now);
        ctx.hedging_leg = TradingLeg::new(BN, PRICE, PRICE, self.now);
        ctx.set_opening_symbol("FIL-USDT-SWAP");
        ctx.set_hedging_symbol(SYMBOL);
        ctx.set_side(side);
        let order_type = if from_key.starts_with(b"arb_spread_1min|") || from_key == SPREAD_TAKER {
            OrderType::Market
        } else {
            OrderType::Limit
        };
        ctx.set_order_type(order_type);
        ctx.price_qv = QuantizedValue::from_decimal(PRICE).unwrap();
        ctx.amount_qv = QuantizedValue::from_decimal(contracts).unwrap();
        ctx.create_ts = self.now;
        ctx.exp_time = self.now + 60_000_000;
        ctx.set_from_key(from_key.to_vec());
        self.send(SignalType::ArbOpen, ctx.to_bytes());
        let sent = test_sink::take();
        assert_eq!(sent.len(), 1, "one opening order");
        assert_eq!(sent[0].1, "okex");
        let orders = MonitorChannel::instance().order_manager();
        assert_eq!(
            orders.borrow().get(sent[0].0).unwrap().order_type,
            order_type
        );
        sent[0].0
    }

    fn open_and_fill(&self, side: Side, contracts: f64, from_key: &[u8]) {
        let id = self.open(side, contracts, from_key);
        okx_report(id, side, contracts, contracts, "filled");
    }

    fn hedge<R>(&self, f: impl FnOnce(&mut ArbHedgeStrategy) -> R) -> R {
        let mgr = MonitorChannel::instance().strategy_mgr();
        let id = mgr.borrow().find_arb_hedge_id(SYMBOL).expect("hedge");
        let mut strategy = mgr.borrow_mut().take(id).unwrap();
        let result = f(strategy.as_any_mut().downcast_mut().unwrap());
        mgr.borrow_mut().insert(strategy);
        result
    }

    /// The position of rule "a", or of another rule.
    fn rule(&self, qty: f64) {
        self.named_rule("a", qty);
    }

    fn named_rule(&self, rule: &str, qty: f64) {
        let until = self.now + 180_000_000;
        let msg = SignalHoldMsg::new(SYMBOL, rule, qty, until, self.now, 60).unwrap();
        let mgr = MonitorChannel::instance().strategy_mgr();
        assert!(mgr.borrow_mut().update_signal_model(&msg));
    }

    fn held(&self) -> f64 {
        self.hedge(|h| h.signal_held_qty())
    }

    fn pending(&self) -> f64 {
        self.hedge(|h| h.pending_hedge_qty())
    }

    /// One strategy clock; returns the Binance orders it sent.
    fn clock(&self) -> Vec<Hedge> {
        self.hedge(|h| h.handle_period_clock(self.now));
        self.sent_hedges()
    }

    fn sent_hedges(&self) -> Vec<Hedge> {
        test_sink::take()
            .into_iter()
            .map(|(id, exchange)| {
                assert_eq!(exchange, "binance");
                let orders = MonitorChannel::instance().order_manager();
                let order = orders.borrow().get(id).unwrap();
                assert_eq!(order.order_type, OrderType::Market);
                Hedge {
                    id,
                    side: order.side,
                    qty: order.quantity,
                }
            })
            .collect()
    }

    fn clock_until_sent(&mut self) -> Vec<Hedge> {
        let deadline = self.now + 5_000_000;
        while self.now < deadline {
            self.now += 20_000;
            let hedges = self.clock();
            if !hedges.is_empty() {
                return hedges;
            }
        }
        panic!("nothing sent");
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Hedge {
    id: i64,
    side: Side,
    qty: f64,
}

fn only(hedges: &[Hedge], side: Side, qty: f64) -> i64 {
    assert_eq!(hedges.len(), 1, "{hedges:?}");
    assert_eq!(hedges[0].side, side);
    close(hedges[0].qty, qty);
    hedges[0].id
}

fn close(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-9, "{a} != {b}");
}

fn okx_report(id: i64, side: Side, qty: f64, cumulative: f64, state: &str) {
    dispatch_order_update(&OkexOrderMsg {
        msg_type: BasicAccountEventType::OrderUpdate,
        inst_id: "FIL-USDT-SWAP".into(),
        inst_type: OkexOrderMsg::inst_type_to_u8("SWAP"),
        ord_id: 77,
        cl_ord_id: id,
        trade_id: 1 + cumulative as i64,
        reported_is_maker: Some(false),
        state: OkexOrderMsg::state_to_u8(state),
        side: if side == Side::Buy { 1 } else { 2 },
        ord_type: 1,
        cancel_source: 0,
        amend_source: 0,
        amend_result: OkexOrderMsg::AMEND_RESULT_NONE,
        price: PRICE,
        fill_price: PRICE,
        fill_size: cumulative,
        quantity: qty,
        cumulative_filled_quantity: cumulative,
        create_time: get_timestamp_us() / 1000,
        update_time: get_timestamp_us() / 1000,
        fill_time: get_timestamp_us() / 1000,
    });
}

fn binance_filled(id: i64, side: Side, qty: f64) {
    dispatch_order_update(&BinanceBasicOrderMsg::create(
        BinanceBasicOrderMsg::VENUE_UM,
        get_timestamp_us() / 1000,
        get_timestamp_us() / 1000,
        SYMBOL.into(),
        88,
        id,
        9,
        side.to_u8(),
        OrderType::Market.to_u8(),
        TimeInForce::GTC.to_u8(),
        ExecutionType::Trade.to_u8(),
        OrderStatus::Filled.to_u8(),
        false,
        PRICE,
        qty,
        qty,
        qty,
        PRICE,
        PRICE,
        0.0,
        0.0,
        "USDT".into(),
    ));
}

#[test]
fn every_entry_is_hedged_when_its_own_rule_leaves() {
    let mut desk = Desk::new();
    desk.open_and_fill(Side::Buy, 200.0, HOLD);
    desk.open_and_fill(Side::Sell, 100.0, HOLD_B);
    desk.rule(20.0);
    desk.named_rule("b", -10.0);
    assert!(desk.clock().is_empty(), "both rules still hold");
    close(desk.held(), 10.0);
    close(desk.pending(), 0.0);

    // The short rule leaves first: its own quantity is bought on Binance.
    desk.named_rule("b", 0.0);
    let id = only(&desk.clock(), Side::Buy, 10.0);
    close(desk.held(), 20.0);
    binance_filled(id, Side::Buy, 10.0);
    desk.now += 1_000_000;
    assert!(desk.clock().is_empty(), "sent once");

    desk.rule(0.0);
    let id = only(&desk.clock_until_sent(), Side::Sell, 20.0);
    binance_filled(id, Side::Sell, 20.0);
    close(desk.held(), 0.0);
    close(desk.pending(), 0.0);
    close(desk.hedge(|h| h.net_qty()), 0.0);
}

#[test]
fn rules_that_leave_together_net_before_anything_is_sent() {
    let desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.open_and_fill(Side::Sell, 100.0, HOLD_B);
    desk.rule(0.0);
    desk.named_rule("b", 0.0);
    assert!(desk.clock().is_empty());
    close(desk.held(), 0.0);
    close(desk.pending(), 0.0);
}

#[test]
fn an_exit_nets_against_opposite_spread_work_before_anything_is_sent() {
    let desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(10.0);
    desk.open_and_fill(Side::Sell, 100.0, SPREAD);
    // The signal holds its side, so the spread side is hedged on its own.
    close(desk.pending(), -10.0);
    close(desk.held(), 10.0);
    desk.rule(0.0);
    assert!(desk.clock().is_empty(), "both sides cancel");
    close(desk.pending(), 0.0);
    close(desk.held(), 0.0);
}

#[test]
fn only_the_remainder_is_sent_when_netting_is_partial() {
    let mut desk = Desk::new();
    desk.open_and_fill(Side::Sell, 300.0, HOLD);
    desk.open_and_fill(Side::Buy, 100.0, SPREAD);
    desk.rule(0.0);
    // The spread fill has asked trade_signal for a hedge price. The exit waits
    // for that query to end instead of hedging the same quantity twice.
    assert!(desk.clock().is_empty());
    close(desk.pending(), -20.0);
    only(&desk.clock_until_sent(), Side::Buy, 20.0);
}

#[test]
fn spread_fills_are_never_held() {
    let desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, SPREAD);
    close(desk.held(), 0.0);
    close(desk.pending(), 10.0);
    // Not even while the bar signal wants the same direction.
    desk.rule(10.0);
    let _ = desk.clock();
    close(desk.held(), 0.0);
}

#[test]
fn a_taker_spread_is_hedged_at_market_at_once_and_leaves_the_hold_alone() {
    let mut desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(10.0);
    test_sink::take();
    let id = desk.open(Side::Buy, 200.0, SPREAD_TAKER);
    okx_report(id, Side::Buy, 200.0, 200.0, "filled");
    // Sent by the fill itself, without a clock or a price query.
    let sent = desk.sent_hedges();
    let hedge = only(&sent, Side::Sell, 20.0);
    close(desk.held(), 10.0);
    close(desk.pending(), 0.0);
    binance_filled(hedge, Side::Sell, 20.0);
    assert!(desk.clock().is_empty());
    // The exit of the bar signal afterwards hedges only its own quantity.
    desk.rule(0.0);
    only(&desk.clock_until_sent(), Side::Sell, 10.0);
}

#[test]
fn each_source_is_hedged_by_its_own_model() {
    use crate::pre_trade::taker_decision_model::{LazyHedgeDecision, LazyHedgeDecisionSnapshot};
    use crate::strategy::arb_hedge_strategy::test_lazy_model::MODEL;
    let spread_model = |decision| {
        let snapshot = LazyHedgeDecisionSnapshot {
            decision,
            ready: true,
            symbol: SYMBOL.into(),
            score: None,
            percentile: None,
            update_count: 1,
            note: String::new(),
        };
        MODEL.with(|m| *m.borrow_mut() = Some(snapshot));
    };
    let mut desk = Desk::new();
    spread_model(LazyHedgeDecision::KeepLong);
    desk.open_and_fill(Side::Buy, 200.0, SPREAD_TAKER);
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(10.0);
    assert!(desk.clock().is_empty(), "both models hold");

    // The rule leaves: only its quantity, although the spread model holds.
    desk.rule(0.0);
    let id = only(&desk.clock_until_sent(), Side::Sell, 10.0);
    binance_filled(id, Side::Sell, 10.0);
    close(desk.pending(), 20.0);
    desk.now += 2_000_000;
    assert!(desk.clock().is_empty());

    // The spread model gives up while a new entry of the rule is held.
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(10.0);
    spread_model(LazyHedgeDecision::Hedge);
    only(&desk.clock_until_sent(), Side::Sell, 20.0);
    close(desk.held(), 10.0);
}

#[test]
fn an_orphaned_taker_spread_is_still_hedged_at_market() {
    let desk = Desk::new();
    let id = desk.open(Side::Buy, 200.0, SPREAD_TAKER);
    let mgr = MonitorChannel::instance().strategy_mgr();
    let mut strategy = mgr.borrow_mut().take((id >> 32) as i32).unwrap();
    strategy
        .as_any_mut()
        .downcast_mut::<ArbOpenStrategy>()
        .unwrap()
        .handoff_open_order_after_query_failure(id, "test");
    drop(strategy);
    okx_report(id, Side::Buy, 200.0, 200.0, "filled");
    let mut hedges = desk.sent_hedges();
    hedges.extend(desk.clock());
    only(&hedges, Side::Sell, 20.0);
}

#[test]
fn each_spread_signal_chooses_how_its_fill_is_hedged() {
    let desk = Desk::new();
    desk.open_and_fill(Side::Buy, 200.0, SPREAD);
    // A maker signal asks trade_signal for a price instead of taking.
    assert!(desk.sent_hedges().is_empty());
    close(desk.pending(), 20.0);

    let desk = Desk::new();
    let id = desk.open(Side::Sell, 200.0, SPREAD_TAKER);
    okx_report(id, Side::Sell, 200.0, 200.0, "filled");
    only(&desk.sent_hedges(), Side::Buy, 20.0);
}

#[test]
fn a_reversed_rule_hedges_the_old_side_and_keeps_the_new_one() {
    let desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(-10.0);
    only(&desk.clock(), Side::Sell, 10.0);
    desk.open_and_fill(Side::Sell, 100.0, HOLD);
    assert!(desk.clock().is_empty());
    close(desk.held(), -10.0);
}

#[test]
fn a_silent_signal_ends_in_a_full_hedge() {
    let mut desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(10.0);
    desk.now += 180_000_000 - 1;
    assert!(desk.clock().is_empty());
    desk.now += 1;
    only(&desk.clock(), Side::Sell, 10.0);
    close(desk.held(), 0.0);
}

#[test]
fn fills_after_the_exit_are_hedged_on_the_next_clock() {
    let desk = Desk::new();
    let id = desk.open(Side::Buy, 100.0, HOLD);
    desk.rule(0.0);
    assert!(desk.clock().is_empty());
    okx_report(id, Side::Buy, 100.0, 60.0, "canceled");
    close(desk.held(), 6.0);
    only(&desk.clock(), Side::Sell, 6.0);
}

#[test]
fn startup_exposure_is_hedged_at_market_at_once() {
    let desk = Desk::new();
    let mgr = MonitorChannel::instance().strategy_mgr();
    assert!(mgr
        .borrow_mut()
        .hedge_startup_exposure(SYMBOL, 10.0, PRICE, desk.now, OKX, BN));
    only(&desk.clock(), Side::Sell, 10.0);
}

#[test]
fn a_failed_exit_order_is_retried_and_keeps_its_quantity() {
    let mut desk = Desk::new();
    desk.open_and_fill(Side::Buy, 100.0, HOLD);
    desk.rule(0.0);
    test_sink::fail_sends(true);
    assert!(desk.clock().is_empty());
    test_sink::fail_sends(false);
    close(desk.held(), 0.0);
    close(desk.pending(), 10.0);
    only(&desk.clock_until_sent(), Side::Sell, 10.0);
}

#[test]
fn a_spread_cancel_leaves_the_bar_entry_in_the_book() {
    let desk = Desk::new();
    let held = desk.open(Side::Buy, 100.0, HOLD);
    let spread = desk.open(Side::Buy, 100.0, SPREAD);
    let mut ctx = ArbCancelCtx::new();
    ctx.opening_leg = TradingLeg::new(OKX, PRICE, PRICE, desk.now);
    ctx.hedging_leg = TradingLeg::new(BN, PRICE, PRICE, desk.now);
    ctx.set_opening_symbol("FIL-USDT-SWAP");
    ctx.set_hedging_symbol(SYMBOL);
    ctx.set_side(Side::Buy);
    ctx.set_reason(ArbCancelReason::Spread);
    ctx.trigger_ts = desk.now;
    desk.send(SignalType::ArbCancel, ctx.to_bytes());
    let cancelled: Vec<i64> = test_sink::take().into_iter().map(|(id, _)| id).collect();
    assert_eq!(cancelled, [spread]);
    assert_ne!(held, spread);

    // A risk cancel still reaches both.
    ctx.set_reason(ArbCancelReason::PositionRisk);
    desk.send(SignalType::ArbCancel, ctx.to_bytes());
    let cancelled: Vec<i64> = test_sink::take().into_iter().map(|(id, _)| id).collect();
    assert!(cancelled.contains(&held), "{cancelled:?}");
}

#[test]
fn an_orphaned_entry_is_still_held() {
    let desk = Desk::new();
    let id = desk.open(Side::Buy, 100.0, HOLD);
    let mgr = MonitorChannel::instance().strategy_mgr();
    let mut strategy = mgr.borrow_mut().take((id >> 32) as i32).unwrap();
    strategy
        .as_any_mut()
        .downcast_mut::<ArbOpenStrategy>()
        .unwrap()
        .handoff_open_order_after_query_failure(id, "test");
    drop(strategy);
    okx_report(id, Side::Buy, 100.0, 40.0, "canceled");
    close(desk.held(), 4.0);
    close(desk.pending(), 0.0);
}
