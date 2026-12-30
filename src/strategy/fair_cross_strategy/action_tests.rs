use super::*;

fn action_fixture(apply: bool, joint: u64, mark: f64) -> (FairPortfolio, FairCrossStrategy) {
    action_config(apply, joint, mark, false)
}
fn action_config(
    apply: bool,
    joint: u64,
    mark: f64,
    discovery: bool,
) -> (FairPortfolio, FairCrossStrategy) {
    action_tables(apply, joint, mark, discovery, |_| {})
}
fn action_tables(
    apply: bool,
    joint: u64,
    mark: f64,
    discovery: bool,
    configure: impl FnOnce(&mut serde_json::Value),
) -> (FairPortfolio, FairCrossStrategy) {
    action_plan(apply, joint, mark, discovery, configure, |_| {})
}
fn action_plan(
    apply: bool,
    joint: u64,
    mark: f64,
    discovery: bool,
    configure: impl FnOnce(&mut serde_json::Value),
    instrument: impl FnOnce(&mut fair_cross::sizing::Instrument),
) -> (FairPortfolio, FairCrossStrategy) {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    instrument(&mut plan.assets[0]);
    for (i, c) in plan.assets[0].contracts.iter_mut().enumerate() {
        c.funding = Some(fair_cross::sizing::Funding {
            next_us: T + 5_000_000,
            rate_bp: 0.,
        });
        c.taker_fee_bp = 0.88;
        c.maker_fee_bp = if i == 2 { -0.2 } else { -0.5 };
    }
    let x = fixture_plan(plan);
    x.configure_execution(model_fixture(), apply).unwrap();
    let mut cells = vec![[500., 0.1, mark, 0.1, 0.5, 10.]; 576];
    for r in &mut cells[144..288] {
        r[1] = 0.9;
    }
    let mut table = serde_json::json!({"day":"2026-05-28","days":["2026-05-20","2026-05-21","2026-05-22","2026-05-25","2026-05-26"],
      "apply_discovery":discovery,"fifo_depth_fraction":0.5,"fifo_depth_rule":"headroom_v1","opens":[],"ivp":[],"joint":[1000,joint],"cells":cells,"fifo":vec![[500.,0.5,0.25,0.01,3.];96]});
    configure(&mut table);
    x.configure_decisions(serde_json::from_value(table).unwrap())
        .unwrap();
    let s = FairCrossStrategy::new(8, 0, "XAUUSDT".to_string(), x.clone());
    (x, s)
}
fn live_parent() -> (FairPortfolio, FairCrossStrategy, i64) {
    acknowledge_parent(action_fixture(true, 0, 0.))
}

fn xau_sell_parent(
    scope: fair_cross::sizing::RxSmallIoc,
    fair: f64,
) -> (FairPortfolio, FairCrossStrategy, i64, Top) {
    let (x, mut s) = action_plan(
        true,
        0,
        0.,
        false,
        |_| {},
        |a| {
            a.rx_small_ioc = scope;
            a.base_atoms_per_lot = 100_000;
            a.base_quantity = 0.010;
            a.mark_floor = 3610.;
            a.contracts[1].enabled = false;
            for v in [0, BINANCE] {
                let c = &mut a.contracts[v];
                c.native_atoms_per_lot = 100_000;
                c.native_step_atoms = 100_000;
                c.min_notional = 5.;
            }
        },
    );
    let quote = |t, bid, ask| {
        Some(Quote {
            top: Top {
                bid,
                ask,
                bid_size: 0.03,
                ask_size: 0.03,
                source_us: t,
            },
            buy: fair,
            sell: fair,
        })
    };
    let quotes = |t| [quote(t, 3606.65, 3607.39), None, quote(t, 3605.22, 3605.24)];
    s.handle_quotes(T, quotes(T));
    let p = x.pop().unwrap();
    assert_eq!((p.key.venue, p.key.side, p.remaining), (0, -1, 10));
    let parent = p.key.order as i64;
    s.apply_order_update(&update(&x, parent, 0., OrderStatus::New));
    s.handle_quotes(T + 12_000, quotes(T + 12_000));
    assert!(x.pop().is_none());
    (x, s, parent, quotes(T + 12_100)[0].unwrap().top)
}

#[test]
fn fifo_and_bbo_share_the_same_rx_exit_gate() {
    use fair_cross::sizing::{PreHedgeBlock, RxSmallIoc};
    for scope in [RxSmallIoc::Disabled, RxSmallIoc::Short, RxSmallIoc::Long] {
        let ok = scope == RxSmallIoc::Long;
        for fifo in [true, false] {
            let (x, mut s, _, mut top) = xau_sell_parent(scope, 3605.58);
            if fifo {
                s.observe_trade(T + 13_000, 0, top.source_us, 1, top.ask, 0.029);
                let event = x.action_stats().unwrap().last_queue.unwrap();
                assert_eq!(event.rx_block, (!ok).then_some(PreHedgeBlock::OrphanGrid));
            } else {
                top.ask += 0.01;
                let e = s.observe_bbo(T + 13_000, 0, top).unwrap();
                assert_eq!(e.outcome, if ok { "maker" } else { "orphan_grid" });
            }
            assert_eq!(x.pop().is_some(), ok);
            assert_eq!(x.fill_seq(), 0);
        }
    }
    // 只解除名义拦截，不能覆盖 RX 本地费后余量不足。
    let (x, mut s, _, mut top) = xau_sell_parent(RxSmallIoc::Long, 3605.23);
    top.ask += 0.01;
    assert_eq!(
        s.observe_bbo(T + 13_000, 0, top).unwrap().outcome,
        "rx_edge"
    );
    assert!(x.pop().is_none());
}

#[test]
fn rx_partial_then_parent_terminal_sends_only_a_real_xau_full_close() {
    use fair_cross::sizing::RxSmallIoc;
    use runtime_common::exchange::Exchange;
    use trade_engine::{ltp_ws, trade_request::TradeRequestMsg};
    for paired in [false, true] {
        let (x, mut s, parent, top) = xau_sell_parent(RxSmallIoc::Long, 3605.58);
        s.observe_trade(T + 13_000, 0, top.source_us, 1, top.ask, 0.029);
        let child = x.pop().unwrap();
        assert_eq!(
            (child.key.primary, child.key.side, child.remaining),
            (Reason::EarlyMaker, 1, 2)
        );
        assert!(!child.is_ioc() && !child.sizing.reduce_only && !child.sizing.rx_small_ioc);
        s.prepare_intent(&child).unwrap();
        let h = child.key.order as i64;
        let part = update(&x, h, 0.001, OrderStatus::PartiallyFilled);
        s.apply_order_update(&part);
        s.apply_order_update(&part);
        assert_eq!(x.fill_seq(), 1);
        for id in [parent, h] {
            let cancel = x.pop().unwrap();
            assert_eq!(
                (cancel.key.action, cancel.key.order),
                (Action::Cancel, id as u64)
            );
        }
        assert!(x.pop().is_none());
        s.apply_order_update(&update(&x, h, 0.001, OrderStatus::Canceled));
        assert!(x.pop().is_none());
        s.apply_order_update(&update(
            &x,
            parent,
            if paired { 0.001 } else { 0. },
            OrderStatus::Canceled,
        ));
        if paired {
            assert_eq!(x.positions(0), Some([-1, 0, 1]));
            assert!(x.pop().is_none());
            assert_eq!(x.action_stats().unwrap().rx_small_ioc_sent, 0);
            continue;
        }
        let exit = x.pop().unwrap();
        assert!(exit.sizing.rx_small_ioc && exit.sizing.reduce_only && exit.is_ioc());
        assert_eq!((exit.key.venue, exit.key.side, exit.remaining), (2, -1, 1));
        let msg = TradeRequestMsg::parse(&s.prepare_intent(&exit).unwrap().to_bytes()).unwrap();
        let payload = ltp_ws::build_order_payload(Exchange::Binance, &msg, 1).unwrap();
        let body: serde_json::Value = serde_json::from_str(&payload).unwrap();
        let p = &body["args"];
        for (key, value) in [
            ("sym", "BINANCE_PERP_XAU_USDT"),
            ("side", "SELL"),
            ("orderType", "LIMIT"),
            ("timeInForce", "IOC"),
            ("reduceOnly", "true"),
        ] {
            assert_eq!(p[key], value);
        }
        for (key, value) in [("orderQty", 0.001), ("limitPrice", 3605.22)] {
            assert_eq!(p[key].as_str().unwrap().parse::<f64>().unwrap(), value);
        }
        s.apply_order_update(&update(
            &x,
            exit.key.order as i64,
            0.001,
            OrderStatus::Filled,
        ));
        assert_eq!(x.positions(0), Some([0; 3]));
        assert_eq!(
            (x.fill_seq(), x.action_stats().unwrap().rx_small_ioc_sent),
            (2, 1)
        );
        assert!(x.pop().is_none() && x.gross() == 0.);
    }
}

#[test]
fn isolated_rx_tail_retries_only_on_fresh_depth_and_never_for_a_partial_close() {
    let (x, mut s) = action_plan(
        true,
        0,
        0.,
        false,
        |_| {},
        |a| {
            a.rx_small_ioc = fair_cross::sizing::RxSmallIoc::Long;
            a.initial_positions = [0, 0, 2];
            a.contracts[BINANCE].min_notional = 25.;
        },
    );
    let quotes = |t, size| {
        let mut q = book(t);
        q[BINANCE].as_mut().unwrap().top.bid_size = size;
        q
    };
    // 深度折半后只能平一格，整仓请求须拒绝。
    s.handle_quotes(T, quotes(T, 0.25));
    assert!(x.pop().is_none());
    s.handle_quotes(T + 1, quotes(T + 1, 3.));
    let exit = x.pop().unwrap();
    assert!(exit.is_ioc() && exit.sizing.rx_small_ioc);
    assert_eq!(
        exit.hedge_review.unwrap().trigger,
        HedgeTrigger::ImmediateRx
    );
    // 实际仅成交一格。该盘口已经用过，余量必须等下一条有效盘口再核量。
    s.apply_order_update(&update(
        &x,
        exit.key.order as i64,
        0.1,
        OrderStatus::Canceled,
    ));
    s.handle_period_clock(T + 2);
    assert!(x.pop().is_none());
    s.handle_quotes(T + 3, quotes(T + 3, 3.));
    let tail = x.pop().unwrap();
    assert!(tail.is_ioc() && tail.sizing.rx_small_ioc && tail.sizing.reduce_only);
    assert_eq!(tail.sizing.native_atoms, 10_000_000);
    s.apply_order_update(&update(&x, tail.key.order as i64, 0.1, OrderStatus::Filled));
    assert!(x.pop().is_none() && x.positions(0) == Some([0; 3]));
}

fn acknowledge_parent(
    (x, mut s): (FairPortfolio, FairCrossStrategy),
) -> (FairPortfolio, FairCrossStrategy, i64) {
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let a = x.pop().unwrap();
    assert!(!a.is_ioc());
    let id = a.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let mut b = book(T + 12_000);
    b[1] = None;
    s.handle_quotes(T + 12_000, b);
    assert!(x.pop().is_none());
    (x, s, id)
}
#[test]
fn fill_weight_selects_and_conditional_loss_vetoes_only_builds() {
    for (enabled, mark, expected) in [
        (false, -15., Some(0)),
        (true, 0., Some(1)),
        (true, -15., None),
    ] {
        let (x, mut s) = action_fixture(enabled, 0, mark);
        x.bound_trial(T + 1_000_000, 45.).unwrap();
        s.handle_quotes(T, book(T));
        assert_eq!(x.pop().map(|a| a.key.venue), expected);
        assert!(x.pop().is_none());
        if expected.is_none() {
            assert_eq!(x.gross(), 0.)
        }
    }
}
#[test]
fn same_side_pressure_prevents_joint_posting_without_releasing_the_lead() {
    let (x, mut s) = action_fixture(true, 900, 0.);
    s.handle_quotes(T, book(T));
    assert_eq!(x.pop().unwrap().key.venue, 1);
    assert!(x.pop().is_none() && x.action_stats().unwrap().joint.iter().sum::<u64>() > 0);
}
#[test]
fn public_tape_never_books_a_fill_and_rx_first_only_reduces_confirmed_inventory() {
    let (x, mut s, id) = live_parent();
    s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
    let early = x.pop().unwrap();
    assert_eq!(early.key.primary, Reason::EarlyMaker);
    assert!(early.remaining * 4 <= s.slots[0].as_ref().unwrap().lots);
    assert!(!early.is_ioc() && early.signals.unwrap().fifo.unwrap().allow);
    assert_eq!(x.fill_seq(), 0);
    assert_eq!(x.position_atoms(0), Some([0; 3]));
    s.prepare_intent(&early).unwrap();
    let h = early.key.order as i64;
    let amount = x.order(h).unwrap().quantity;
    s.apply_order_update(&update(&x, h, amount, OrderStatus::Filled));
    let cancel = x.pop().unwrap();
    assert_eq!(
        (cancel.key.action, cancel.key.order),
        (Action::Cancel, id as u64)
    );
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    let exit = x.pop().unwrap();
    assert!(exit.is_ioc() && exit.sizing.reduce_only);
    assert_eq!(
        (exit.key.venue, exit.key.side, exit.remaining),
        (2, 1, early.remaining)
    );
    let k = exit.key.order as i64;
    s.apply_order_update(&update(&x, k, amount, OrderStatus::Filled));
    assert_eq!(x.position_atoms(0), Some([0; 3]));
    assert_eq!(x.fill_seq(), 2);
    assert_eq!(x.gross(), 0.);
}
#[test]
fn early_maker_expires_while_parent_stays_valid_and_cannot_repeat() {
    let (x, mut s, _) = live_parent();
    s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
    let early = x.pop().unwrap();
    let h = early.key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    assert!(x.pop().is_none());
    s.handle_period_clock(T + 113_000);
    let a = x.pop().unwrap();
    assert_eq!((a.key.action, a.key.venue), (Action::Cancel, 2));
    assert_ne!(a.key.reasons & Reason::ParentChanged.bit(), 0);
    s.apply_order_update(&update(&x, h, 0., OrderStatus::Canceled));
    s.observe_trade(T + 114_000, 0, T + 113_000, -1, 99.97, 1.);
    assert!(x.pop().is_none() && x.fill_seq() == 0);
}
#[test]
fn lost_level_or_pure_cancellation_cannot_activate_fifo() {
    let (x, mut s, _) = live_parent();
    let mut t = book(T + 12_100)[0].unwrap().top;
    t.bid_size = 0.01;
    s.observe_level(t.source_us, 0, t);
    s.observe_trade(T + 13_000, 0, T + 12_000, -1, 99.97, 4.);
    assert!(x.pop().is_none());
    t.bid -= 0.01;
    s.observe_level(t.source_us, 0, t);
    s.observe_trade(T + 14_000, 0, T + 13_000, -1, 99.97, 4.);
    assert!(x.pop().is_none());
}
#[test]
fn taker_first_requires_two_effective_edges_and_sends_rx_only_on_fill() {
    for v in 0..2 {
        let (x, mut s) = action_fixture(true, 0, 0.);
        x.bound_trial(T + 1_000_000, 45.).unwrap();
        let mut b = book(T);
        b[1 - v] = None;
        let q = b[v].as_mut().unwrap();
        q.top.bid = 99.8;
        q.top.ask = 99.82;
        s.handle_quotes(T, b);
        let a = x.pop().unwrap();
        assert_eq!((a.key.primary, a.price), (Reason::TakerFirst, 99.82));
        assert!(a.is_ioc() && a.price * a.sizing.base_atoms as f64 / ATOMS as f64 <= 45.);
        s.prepare_intent(&a).unwrap();
        let k = a.key.order as i64;
        s.apply_order_update(&update(&x, k, 0., OrderStatus::New));
        assert!(x.pop().is_none() && x.fill_seq() == 0);
        s.apply_order_update(&update(
            &x,
            k,
            x.order(k).unwrap().quantity,
            OrderStatus::Filled,
        ));
        let rx = x.pop().unwrap();
        assert_eq!(
            (rx.key.venue, rx.key.side, rx.remaining),
            (2, -1, a.remaining)
        );
        assert!(rx.is_ioc());
        assert_eq!(rx.hedge_review.unwrap().trigger, HedgeTrigger::ImmediateRx);
        let h = rx.key.order as i64;
        s.apply_order_update(&update(
            &x,
            h,
            x.order(h).unwrap().quantity,
            OrderStatus::Filled,
        ));
        assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
        assert!(x.gross() > 0.);
    }
}
#[test]
fn peer_only_rechecks_a_live_version_and_never_the_reduction_leg() {
    let (x, mut s, _) = live_parent();
    for i in 1..=257 {
        let mut terms = [0.; 14];
        terms[12] = if i % 2 == 0 { 0.02 } else { -0.02 };
        let mut b = book(T + 12_000 + i * 1_000);
        b[1] = None;
        s.set_action_terms(Some(terms));
        s.handle_quotes(T + 12_000 + i * 1_000, b);
        assert!(x.pop().is_none());
    }
    let mut terms = [0.; 14];
    terms[12] = -0.15;
    s.set_action_terms(Some(terms));
    let mut b = book(T + 300_000);
    b[1] = None;
    s.handle_quotes(T + 300_000, b);
    let a = x.pop().unwrap();
    assert_eq!(
        (a.key.action, a.key.primary),
        (Action::Cancel, Reason::PeerCancel)
    );
    assert!(a.signals.unwrap().maker.unwrap().peer_cancel);
    s.handle_quotes(T + 310_000, b);
    assert!(x.pop().is_none());
}
#[test]
fn parent_first_and_early_hedge_cancel_race_do_not_double_cover() {
    let (x, mut s, id) = live_parent();
    s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
    let early = x.pop().unwrap();
    let h = early.key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    let full = x.order(id).unwrap().quantity;
    let part = x.order(h).unwrap().quantity;
    s.apply_order_update(&update(&x, id, full, OrderStatus::Filled));
    let a = x.pop().unwrap();
    assert_eq!((a.key.action, a.key.venue), (Action::Cancel, 2));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, h, part, OrderStatus::Filled));
    let next = x.pop().unwrap();
    assert_eq!(next.key.venue, 2);
    assert!((next.sizing.base_atoms as f64 / ATOMS as f64 - (full - part)).abs() < 1e-8);
    assert_eq!(x.fill_seq(), 2);
}
#[test]
fn new_uses_exchange_event_time_and_exposes_the_whole_window_without_replaying_actions() {
    let (x, mut s) = action_fixture(true, 0, 0.);
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let intent = x.pop().unwrap();
    let id = intent.key.order as i64;
    let order = x.order(id).unwrap();
    let mut before = b[0].unwrap().top;
    before.source_us = T + 3_000;
    before.bid_size = 6.;
    assert!(s.observe_bbo(T + 4_000, 0, before).is_none());
    s.observe_print(T + 5_000, 0, T + 4_000, -1, intent.price, 2.);
    let after = Top {
        source_us: T + 6_000,
        bid_size: 15.,
        ..before
    };
    s.observe_bbo(T + 7_000, 0, after);
    s.observe_print(T + 8_000, 0, T + 7_000, -1, intent.price, 6.);
    assert!(s.take_queue_window(0).is_none() && x.fill_check_since(0).is_none());
    assert!(x.advance(T + 10_000));
    let new = WsOrderUpdate::new(
        T + 5_000,
        order.symbol,
        101,
        id,
        order.side,
        order.order_type,
        TimeInForce::GTX,
        intent.price,
        order.quantity,
        0.,
        OrderStatus::New,
        order.venue,
    );
    s.apply_order_update(&new);
    let sample = s.take_queue_window(0).unwrap();
    let w = sample.window;
    assert_eq!(
        (w.entry_us, w.ack_us, w.before, w.after, w.count),
        (T + 5_000, T + 10_000, Some(1), Some(3), 5)
    );
    assert_eq!(sample.key.encode(), intent.key.encode());
    assert_eq!(sample.version, 1);
    assert!(matches!(
        s.queue_event(&sample, 2),
        Some(fair_cross::queue::EntryEvent::Trade { quantity: 2., .. })
    ));
    let evidence = x.fill_check_since(0).unwrap();
    assert_eq!(
        (evidence.initial_ahead, evidence.traded, evidence.ahead),
        (6., 6., 0.)
    );
    assert_eq!(evidence.visible_us, T + 10_000);
    assert_eq!(x.action_stats().unwrap().near, [0, 0]);
    s.apply_order_update(&new);
    assert!(s.take_queue_window(0).is_none());
    assert!(x.fill_check_since(evidence.seq).is_none() && x.pop().is_none());
    assert_eq!(x.fill_seq(), 0);
    assert_eq!(x.position_atoms(0), Some([0; 3]));
}

#[test]
fn late_market_data_can_refine_the_queue_without_rewriting_the_new_prefix() {
    let (x, mut s) = action_fixture(true, 0, 0.);
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let id = x.pop().unwrap().key.order as i64;
    assert!(x.advance(T + 6_000));
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let first = s.take_queue_window(0).unwrap();
    assert_eq!((first.window.count, first.window.after), (1, None));
    let mut late = b[0].unwrap().top;
    late.source_us = T + 4_000;
    late.bid_size = 7.;
    s.observe_bbo(T + 7_000, 0, late);
    assert!(s.take_queue_window(0).is_none());
    let post = Top {
        source_us: T + 8_000,
        bid_size: 13.,
        ..late
    };
    s.observe_bbo(T + 10_000, 0, post);
    let next = s.take_queue_window(0).unwrap();
    assert_eq!(
        (next.window.at_ack, next.window.before, next.window.after),
        (1, Some(1), Some(2))
    );
    assert!(s.queue_event(&first, 1).is_none());
    assert_eq!(s.slots[0].as_ref().unwrap().fifo.unwrap().ahead, 7.);
    assert_eq!(s.slots[0].as_ref().unwrap().queue.unwrap().back_first, 7.);
    x.stop();
    s.observe_trade(T + 15_000, 0, T + 11_000, -1, 99.97, 7.);
    assert!(x.fill_check_since(0).is_some());
    assert!(x.pop().is_none() && x.fill_seq() == 0);
}

#[test]
fn query_time_is_not_an_exchange_new_timestamp() {
    let (x, mut s) = action_fixture(true, 0, 0.);
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let id = x.pop().unwrap().key.order as i64;
    assert!(x.advance(T + 10_000));
    assert!(s.apply_live_order_query(&update(&x, id, 0., OrderStatus::New), false));
    assert!(s.take_queue_window(0).is_none());
    assert!(s.slots[0].as_ref().unwrap().fifo.is_none());
    assert!(x.fill_check_since(0).is_none() && x.pop().is_none());
}

#[test]
fn no_fifo_order_when_ack_is_pending_or_risk_is_locked() {
    let (x, mut s) = action_fixture(true, 0, 0.);
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let id = x.pop().unwrap().key.order as i64;
    s.observe_trade(T + 7_000, 0, T + 6_000, -1, 99.97, 3.);
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    x.stop();
    s.observe_trade(T + 15_000, 0, T + 14_000, -1, 99.97, 3.);
    assert!(x.pop().is_none() && x.fill_seq() == 0);
}

fn discovery_market(s: &mut FairCrossStrategy, now: i64, age: i64, validated: bool) {
    risk_market(s, now, age, validated, None);
}
fn risk_market(
    s: &mut FairCrossStrategy,
    now: i64,
    age: i64,
    validated: bool,
    spectral: Option<fair_cross::discovery::SpectralForecast>,
) {
    use fair_cross::discovery::{Forecast, Snapshot, View};
    let mut quotes = book(now);
    quotes[1] = None;
    let at = now - age;
    let snap = Snapshot {
        shared_bp: 0.,
        at_us: at,
        binance: None,
        bitget: None,
        bitget_16ms_bp: None,
        spectrum: None,
        localized: None,
        us_move_bp: None,
        bitget_100ms_bp: None,
        pairs: [
            Some(View {
                until_us: at + 100_000,
                minute: Default::default(),
                deviation_bp: Some(-5.),
                venue_move_bp: None,
                regime: None,
                confirmation: None,
                rx_16ms: None,
                rx_100ms: Some(Forecast {
                    labels: 900,
                    prior_checks: 640,
                    reference_bp: [0.; 2],
                    common_bp: [0.; 2],
                    flow_bp: if spectral.is_some() {
                        [0.; 2]
                    } else {
                        [5., -5.]
                    },
                    venue_bp: if spectral.is_some() {
                        [0.; 2]
                    } else {
                        [3., -3.]
                    },
                    worse_bp: if spectral.is_some() {
                        [0.; 2]
                    } else {
                        [8., -8.]
                    },
                    spectral,
                    localized: None,
                    validated: [validated; 2],
                }),
            }),
            None,
        ],
    };
    s.handle_market(
        now,
        quotes,
        [Observation::default(); 2],
        [Center::default(); 2],
        Some(&snap),
    );
}
#[test]
fn discovery_is_opt_in_and_cannot_initiate_a_taker() {
    for (enabled, age, valid) in [
        (false, 0, true),
        (true, 100_000, true),
        (true, 0, false),
        (true, 0, true),
    ] {
        let (x, mut s) = action_config(true, 0, 0., enabled);
        discovery_market(&mut s, T, age, valid);
        if enabled && age == 0 && valid {
            assert!(x.pop().is_none());
            assert!(x.action_stats().unwrap().discovery_zero_crossings[0] > 0);
            assert_eq!(x.gross(), 0.);
        } else {
            let a = x.pop().unwrap();
            assert!(!a.is_ioc());
            assert_eq!((a.key.venue, a.key.side), (0, 1));
            let m = a.signals.unwrap().maker.unwrap();
            assert!(!m.discovery_applied);
            assert_eq!(m.waiting.is_some(), age == 0);
            if !enabled {
                assert!(m.alternative_value_bp < 0. && m.value_bp > 0.);
            }
        }
        assert!(x.pop().is_none());
    }
}
#[test]
fn spectrum_only_reprices_maker_after_the_existing_review_delay() {
    for enabled in [false, true] {
        let (x, mut s) = action_tables(true, 0, 0., true, |profile| {
            profile["apply_spectrum"] = serde_json::json!(enabled);
        });
        let forecast = |ready| {
            Some(fair_cross::discovery::SpectralForecast {
                labels: 500,
                prior_checks: 300,
                energy_worse_bp: [0.; 2],
                full_worse_bp: [8., -8.],
                validated: [ready; 2],
            })
        };
        risk_market(&mut s, T, 0, true, forecast(false));
        let place = x.pop().unwrap();
        assert!(!place.is_ioc());
        let id = place.key.order;
        s.apply_order_update(&update(&x, id as i64, 0., OrderStatus::New));
        risk_market(&mut s, T + 12_000, 0, true, forecast(true));
        assert!(x.pop().is_none());
        risk_market(&mut s, T + 51_000, 0, true, forecast(true));
        let stats = x.action_stats().unwrap();
        assert_eq!(stats.discovery_zero_crossings[0], 0);
        assert!(stats.spectrum_penalized[0] > 0);
        assert_eq!(stats.spectrum_zero_crossings[0] > 0, enabled);
        if enabled {
            let z = x.pop().unwrap();
            assert_eq!(
                (z.key.order, z.key.action, z.key.primary),
                (id, Action::Cancel, Reason::MakerValue)
            );
            let value = z.signals.unwrap().maker.unwrap();
            assert!(!value.discovery_applied && value.spectrum_applied);
            assert!(value.edge_bp <= 0. && value.alternative_value_bp > 0.);
        }
        assert!(x.pop().is_none() && x.fill_seq() == 0);
    }
}
#[test]
fn discovery_rechecks_live_maker_and_preserves_cancel_reason() {
    let (x, mut s) = action_config(true, 0, 0., true);
    discovery_market(&mut s, T, 0, false);
    let id = x.pop().unwrap().key.order;
    s.apply_order_update(&update(&x, id as i64, 0., OrderStatus::New));
    discovery_market(&mut s, T + 12_000, 0, true);
    assert!(x.pop().is_none());
    s.clear_discovery(false);
    assert!(x.0.borrow().models.as_ref().unwrap().discovery[0][0].is_none());
    discovery_market(&mut s, T + 51_000, 0, true);
    let z = x.pop().unwrap();
    assert_eq!(
        (z.key.order, z.key.action, z.key.primary),
        (id, Action::Cancel, Reason::MakerValue)
    );
    let value = z.signals.unwrap().maker.unwrap();
    assert!(value.discovery_applied && value.edge_bp <= 0.);
    assert_eq!(value.waiting.unwrap().worse_bp, 8.);
    assert!(x.pop().is_none() && x.fill_seq() == 0);
}

fn worse(t: i64) -> Top {
    let mut b = book(t)[0].unwrap().top;
    b.bid -= 0.01;
    b
}
#[test]
fn price_through_uses_bbo_before_trade_and_private_but_never_books_it() {
    let (x, mut s, id) = live_parent();
    let now = T + 14_000;
    let through = s.observe_bbo(now, 0, worse(now - 1000)).unwrap();
    assert_eq!(through.outcome, "maker");
    assert!(through.print_us.is_none() && through.cancel_us.is_none());
    let child = x.pop().unwrap();
    assert_eq!(child.key.primary, Reason::PriceThrough);
    assert_eq!(Key::decode(&child.key.encode()), Some(child.key));
    assert_eq!(child.key.side, -1);
    assert!(child.remaining * 4 <= through.remaining && !child.is_ioc());
    s.prepare_intent(&child).unwrap();
    assert!(s.observe_bbo(now + 1, 0, worse(now)).is_none());
    assert!(s.observe_print(now + 1, 0, now, -1, 99.96, 1.).is_none());
    assert_eq!(x.fill_seq(), 0);
    assert_eq!(x.position_atoms(0), Some([0; 3]));
    s.handle_period_clock(now + 2);
    let withdraw = x.pop().unwrap();
    assert_eq!(
        (withdraw.key.action, withdraw.key.order),
        (Action::Cancel, id as u64)
    );
    assert_ne!(withdraw.key.reasons & Reason::PriceThrough.bit(), 0);
    let h = child.key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    assert!(x.pop().is_none());
    let full = x.order(id).unwrap().quantity;
    let part = x.order(h).unwrap().quantity;
    s.apply_order_update(&update(&x, id, full, OrderStatus::Filled));
    let c = x.pop().unwrap();
    assert_eq!((c.key.action, c.key.order), (Action::Cancel, h as u64));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, h, part, OrderStatus::Filled));
    let actual = x.pop().unwrap();
    assert!((actual.sizing.base_atoms as f64 / ATOMS as f64 - (full - part)).abs() < 1e-8);
    assert_eq!(x.fill_seq(), 2);
    assert_eq!(x.action_stats().unwrap().through_sent, [1, 0]);
}

#[test]
fn price_through_excludes_better_equal_gap_unacknowledged_stale_or_wrong_side() {
    let (x, mut s, id) = live_parent();
    let now = T + 20_000;
    assert!(s.observe_bbo(now, 0, worse(T)).is_none());
    assert!(s.observe_bbo(now, 0, worse(now + 1)).is_none());
    assert!(s
        .observe_bbo(now + fair_cross::MAX_AGE, 0, worse(now - 1))
        .is_none());
    assert!(s.observe_bbo(now, 1, worse(now - 1)).is_none());
    let mut top = book(now - 2000)[0].unwrap().top;
    assert!(s.observe_bbo(now, 0, top).is_none());
    top.bid += 0.01;
    top.source_us += 1;
    assert!(s.observe_bbo(now, 0, top).is_none());
    s.reset_fifo();
    assert!(s.observe_bbo(now, 0, worse(now - 1)).is_none());
    assert!(s.observe_print(now, 0, now - 1, 1, 99.96, 1.).is_none());
    assert!(x.pop().is_none() && x.order(id).is_some());
    let (x, mut s) = action_fixture(true, 0, 0.);
    let mut b = book(T);
    b[1] = None;
    s.handle_quotes(T, b);
    let _ = x.pop().unwrap();
    assert!(s.observe_bbo(now, 0, worse(now - 1)).is_none());
    assert!(x.pop().is_none());
}
#[test]
fn price_through_sell_and_risk_locks() {
    for stop in [false, true] {
        let (x, mut s) = action_fixture(true, 0, 0.);
        let mut b = book(T);
        b[1] = None;
        let local = b[0].as_mut().unwrap();
        local.top.bid = 100.04;
        local.top.ask = 100.06;
        let mut top = local.top;
        s.handle_quotes(T, b);
        let a = x.pop().unwrap();
        assert_eq!(a.key.side, -1);
        s.apply_order_update(&update(&x, a.key.order as i64, 0., OrderStatus::New));
        if stop {
            x.stop();
        }
        top.source_us = T + 200;
        top.ask += 0.01;
        let e = s.observe_bbo(T + 400, 0, top).unwrap();
        if stop {
            assert_eq!(e.outcome, "risk_lock");
        } else {
            assert_eq!(e.outcome, "maker");
            assert_eq!(x.pop().unwrap().key.side, 1);
        }
        assert!(x.pop().is_none() && x.fill_seq() == 0);
    }
}
#[test]
fn cancelling_price_through_requires_strictly_pre_cancel_print_in_either_delivery_order() {
    for first in [true, false] {
        for eligible in [true, false] {
            let (x, mut s, _) = live_parent();
            let mut b = book(T + 21_732);
            b[0].as_mut().unwrap().buy = 99.;
            s.handle_quotes(T + 21_732, b);
            assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
            let now = T + 40_000;
            let t = if eligible { T + 20_000 } else { T + 22_000 };
            if first {
                assert!(s.observe_print(now, 0, t, -1, 99.96, 1.).is_none());
            }
            let e = s.observe_bbo(now, 0, worse(T + 35_000)).unwrap();
            if !first {
                assert_eq!(e.outcome, "cancel_uncertain");
                assert!(x.pop().is_none());
                let next = s.observe_print(now + 1, 0, t, -1, 99.96, 1.);
                assert_eq!(next.is_some(), eligible);
            }
            if eligible {
                assert_eq!(x.pop().unwrap().key.primary, Reason::PriceThrough);
            } else {
                assert_eq!(e.outcome, "cancel_uncertain");
            }
            assert!(x.pop().is_none() && x.fill_seq() == 0);
        }
    }
}

#[test]
fn fifo_progress_needs_its_own_calibration_and_only_one_rx_slot() {
    for calibrated in [false, true] {
        let (x, mut s, _) = acknowledge_parent(action_tables(true, 0, 0., false, |table| {
            table["fifo"] = serde_json::json!(vec![[500., 0.5, -0.1, 0.01, 3.]; 96]);
            if calibrated {
                table["fifo_progress"] = serde_json::json!(vec![[500., 0.5, 0.25, 0.01, 3.]; 96]);
            }
        }));
        s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
        assert!(x.pop().is_none());
        let first = x.action_stats().unwrap();
        assert_eq!(first.near, [1, 0]);
        assert_eq!(first.queue_priced, [1, 0]);
        assert!(first.last_queue.unwrap().queue.ahead > 0.);
        // 同毫秒还在队前，有新成交量但分格不变。
        s.observe_trade(T + 13_100, 0, T + 12_100, -1, 99.97, 0.01);
        assert_eq!(x.action_stats().unwrap().queue_progress, [0; 2]);
        s.observe_trade(T + 14_000, 0, T + 13_100, -1, 99.97, 0.1);
        let st = x.action_stats().unwrap();
        assert_eq!(st.near, [1, 0]);
        assert_eq!(st.queue_progress, [1, 0]);
        let q = st.last_queue.unwrap().queue;
        assert_eq!(q.ahead, 0.);
        assert!(q.progress && q.later && q.traded > 3.);
        let child = x.pop();
        assert_eq!(child.is_some(), calibrated);
        if let Some(a) = child {
            assert_eq!(a.key.primary, Reason::EarlyMaker);
            assert!(a.signals.unwrap().fifo.unwrap().queue.progress);
            assert!(s.observe_bbo(T + 15_000, 0, worse(T + 14_000)).is_some());
        }
        assert!(x.pop().is_none());
        assert_eq!(x.fill_seq(), 0);
        assert_eq!(x.position_atoms(0), Some([0; 3]));
    }
}
#[test]
fn queue_pressure_first_reviews_parent_without_reopening() {
    let (x, mut s, id) = live_parent();
    s.quotes[0].as_mut().unwrap().buy = 99.8;
    s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
    let a = x.pop().unwrap();
    assert_eq!((a.key.action, a.key.order), (Action::Cancel, id as u64));
    assert_eq!(x.action_stats().unwrap().queue_withdrawn, [1, 0]);
    s.observe_trade(T + 14_000, 0, T + 13_100, -1, 99.97, 1.);
    assert!(x.pop().is_none());
    assert_eq!(x.fill_seq(), 0);
}

#[test]
fn fifo_prices_and_submits_the_same_depth_capped_order() {
    // RX 步长 0.10 等于两记账格。买父单的卖预挂只受 ask 缩量影响。
    for (depth, approved) in [(0.30, true), (0.30, false), (0.19, true)] {
        let (x, mut s, _) = acknowledge_parent(action_tables(true, 0, 0., false, |table| {
            // 0.30 的一半只容得下一个 0.10 步长，核后深度比为 3，预算已用尽。
            for (cell, row) in table["fifo"].as_array_mut().unwrap().iter_mut().enumerate() {
                if !approved || cell / 4 % 3 != 0 {
                    row[2] = serde_json::json!(-1.);
                }
            }
        }));
        let mut quotes = book(T + 12_050);
        quotes[1] = None;
        quotes[BINANCE].as_mut().unwrap().top.ask_size = depth;
        s.handle_quotes(T + 12_050, quotes);
        assert!(x.pop().is_none());
        s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
        let stats = x.action_stats().unwrap();
        let event = stats.last_queue.unwrap();
        assert_eq!(x.fill_seq(), 0);
        let child = x.pop();
        if depth < 0.2 {
            assert_eq!(
                event.rx_block,
                Some(fair_cross::sizing::PreHedgeBlock::Depth)
            );
            assert_eq!(stats.queue_priced, [0; 2]);
            assert!(child.is_none());
            continue;
        }
        assert_eq!(stats.queue_clipped, [1, 0]);
        assert_eq!(event.fifo_cell.unwrap() / 4 % 3, 0);
        let step = x.lots_per_unit(0).unwrap();
        assert_eq!(step, 2);
        assert_eq!(event.rx_size.unwrap().lots(), step);
        assert_eq!(child.is_some(), approved);
        if let Some(r) = child {
            let ahead = r.signals.unwrap().fifo.unwrap();
            assert_eq!(r.key.primary, Reason::EarlyMaker);
            assert_eq!(r.sizing.lots, step);
            assert_eq!(r.sizing.base_atoms, 10_000_000);
            assert_eq!(r.remaining, ahead.size.lots());
            assert_eq!(r.key.side, -1);
            assert!(s.observe_bbo(T + 14_000, 0, worse(T + 13_100)).is_some());
            assert!(x.pop().is_none());
        }
    }
}

#[test]
fn uncalibrated_fifo_does_not_disable_parent_review_or_price_through() {
    let (x, mut s, _) = acknowledge_parent(action_tables(true, 0, 0., false, |table| {
        table.as_object_mut().unwrap().remove("fifo_depth_fraction");
        table.as_object_mut().unwrap().remove("fifo_depth_rule");
    }));
    s.observe_trade(T + 13_000, 0, T + 12_100, -1, 99.97, 2.9);
    let stats = x.action_stats().unwrap();
    assert_eq!(stats.near, [1, 0]);
    assert_eq!(stats.queue_unpriced, [1, 0]);
    assert_eq!(stats.queue_priced, [0, 0]);
    assert!(x.pop().is_none());
    assert_eq!(
        s.observe_bbo(T + 14_000, 0, worse(T + 13_100))
            .unwrap()
            .outcome,
        "maker"
    );
    assert_eq!(x.pop().unwrap().key.primary, Reason::PriceThrough);
    assert_eq!(x.fill_seq(), 0);
}
