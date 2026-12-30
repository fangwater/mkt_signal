use super::*;
use crate::strategy::ws_order_update::WsOrderUpdate;
use mkt_parsers::msg::basic_account_msg::BasicAccountRiskMsg;
use order_common::TimeInForce;

const T: i64 = 1_780_000_000_000_000;
fn book(t: i64) -> [Option<Quote>; 3] {
    let q = |bid, fair| {
        Some(Quote {
            top: Top {
                source_us: t,
                bid,
                ask: bid + 0.02,
                bid_size: 3.,
                ask_size: 3.,
            },
            buy: fair,
            sell: fair,
        })
    };
    [q(99.97, 100.), q(99.98, 100.01), q(100., 100.01)]
}
fn fixture() -> FairPortfolio {
    fixture_plan(
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap(),
    )
}
fn fixture_frame() -> Frame {
    let row: serde_json::Value = serde_json::from_str(
        include_str!("../../../scripts/fair_cross/sizing_tape.jsonl")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    serde_json::from_value(row["input"]["frame"].clone()).unwrap()
}
fn fixture_plan(p: Plan) -> FairPortfolio {
    let x = FairPortfolio::new(p, 9001, 1, 100_000).unwrap();
    assert!(x.reconcile(T, fixture_frame()));
    x
}
fn update(x: &FairPortfolio, id: i64, filled: f64, status: OrderStatus) -> WsOrderUpdate {
    let o = x.order(id).unwrap();
    WsOrderUpdate::new(
        x.0.borrow().now,
        o.symbol,
        101,
        id,
        o.side,
        o.order_type,
        TimeInForce::GTX,
        o.price,
        o.quantity,
        filled,
        status,
        o.venue,
    )
}
fn start() -> (FairPortfolio, FairCrossStrategy, i64, i64) {
    let x = fixture();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    let b = x.pop().unwrap();
    assert_eq!(x.lots_per_unit(0), Some(2));
    assert_eq!(
        (a.key.venue, b.key.venue, a.remaining, b.remaining),
        (0, 1, 10, 10)
    );
    assert_eq!(
        (a.sizing.base_atoms, b.sizing.base_atoms),
        (50_000_000, 50_000_000)
    );
    let ids = [a.key.order as i64, b.key.order as i64];
    for i in ids {
        s.apply_order_update(&update(&x, i, 0., OrderStatus::New));
    }
    assert!(x.pop().is_none());
    (x, s, ids[0], ids[1])
}

#[test]
fn existing_registry_routes_by_high_bits_and_retains_ownership() {
    let x = fixture();
    let mut mgr = StrategyManager::new();
    let sid = x.register_with(&mut mgr, 0, || 8).unwrap();
    assert!(x.register_with(&mut mgr, 0, || 8).is_err());
    assert!(x
        .register_with(&mut StrategyManager::new(), 0, || 9)
        .is_err());
    let mut q = book(T);
    q[0] = None;
    mgr.fair_cross_mut(sid).unwrap().handle_quotes(T, q);
    let first = x.pop().unwrap();
    assert_eq!(first.remaining, 20);
    let id = first.key.order as i64;
    assert_eq!(x.order(id).unwrap().get_strategy_id(), sid);
    let mut s = mgr.take((id >> 32) as i32).unwrap();
    assert!(s.is_strategy_order(id));
    s.apply_order_update(&update(&x, id, 20., OrderStatus::Filled));
    mgr.insert(s);
    let h = x.pop().unwrap();
    assert_eq!((h.key.venue, h.key.role, h.remaining), (2, Role::Hedge, 20));
    assert_eq!(x.positions(0), Some([0, 20, 0]));
    assert!(x.order(id).is_none());
    assert_eq!(
        Key::decode(&h.key.encode()).unwrap().decision,
        h.key.decision
    );
    assert!(mgr.has_symbol("XAUUSDT"));
}

#[test]
fn partial_during_cancel_then_second_fill_never_doubles_the_hedge() {
    let (x, mut s, a, b) = start();
    let partial = update(&x, a, 0.2, OrderStatus::PartiallyFilled);
    s.apply_order_update(&partial);
    let c1 = x.pop().unwrap();
    let c2 = x.pop().unwrap();
    let h = x.pop().unwrap();
    assert_eq!(
        (c1.key.action, c2.key.action, h.key.role, h.remaining),
        (Action::Cancel, Action::Cancel, Role::Hedge, 4)
    );
    s.apply_order_update(&partial);
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, b, 6., OrderStatus::Canceled));
    s.apply_order_update(&update(&x, a, 0.2, OrderStatus::Canceled));
    assert_eq!(x.positions(0), Some([4, 6, 0]));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, h.key.order as i64, 0.2, OrderStatus::Filled));
    let residual = x.pop().unwrap();
    assert_eq!((residual.key.side, residual.remaining), (-1, 6));
    s.apply_order_update(&update(
        &x,
        residual.key.order as i64,
        0.3,
        OrderStatus::Filled,
    ));
    assert_eq!(x.positions(0), Some([4, 6, -10]));
    assert_eq!(x.fill_seq(), 4);
    assert_eq!(s.active_orders().count(), 0);
    assert!(!x.needs_reconciliation());
    assert!(x.pop().is_none());
}

#[test]
fn lost_cancel_requires_authoritative_query_and_keeps_the_reservation() {
    let (x, mut s, a, b) = start();
    x.stop();
    s.handle_period_clock(T + 1);
    for _ in 0..2 {
        assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    }
    s.handle_period_clock(T + 100001);
    assert!(x.needs_reconciliation());
    assert_eq!(x.gross(), 202.);
    for id in [a, b] {
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        assert!(x.needs_reconciliation());
        assert!(s.apply_live_order_query(&update(&x, id, 0., OrderStatus::Canceled), false));
    }
    assert_eq!(x.gross(), 0.);
    assert!(!x.needs_reconciliation());
    assert!(x.locked());
}

#[test]
fn amend_then_fill_does_not_guess_version_or_credit() {
    let (x, mut s, a, _) = start();
    let mut q = book(T + 1);
    q[0].as_mut().unwrap().top.bid = 99.98;
    q[0].as_mut().unwrap().buy = 100.02;
    s.handle_quotes(T + 1, q);
    let amend = x.pop().unwrap();
    assert_eq!(amend.key.action, Action::Amend);
    let packet = s.prepare_intent(&amend).unwrap();
    let msg = trade_engine::trade_request::TradeRequestMsg::parse(&packet.to_bytes()).unwrap();
    let body = trade_engine::bitget_ws::build_order_payload(&msg, 1).unwrap();
    assert!(body.contains("99.98"));
    let mut stale = amend;
    stale.key.version += 1;
    assert!(s.prepare_intent(&stale).is_err());
    s.apply_order_update(&update(&x, a, 0., OrderStatus::New));
    assert_eq!(s.active_orders().next().unwrap().stage, Stage::Amending);
    s.apply_order_update(&update(&x, a, 0.5, OrderStatus::Filled));
    assert!(s.last_fill_key().is_none());
    assert_eq!(x.positions(0), Some([10, 0, 0]));
}

#[test]
fn adverse_fair_waits_for_cancel_terminal_before_protection() {
    let (x, mut s, a, b) = start();
    s.apply_order_update(&update(&x, a, 0.5, OrderStatus::Filled));
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    let h = x.pop().unwrap().key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    let mut q = book(T + 1);
    q[BINANCE].as_mut().unwrap().sell = 99.90;
    s.handle_quotes(T + 1, q);
    let c = x.pop().unwrap();
    assert_eq!(
        (c.key.action, c.key.primary),
        (Action::Cancel, Reason::FairReversed)
    );
    assert_eq!(c.hedge_review.unwrap().trigger, HedgeTrigger::AdverseFair);
    s.handle_period_clock(T + 2);
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, b, 0., OrderStatus::Canceled));
    s.apply_order_update(&update(&x, h, 0.2, OrderStatus::Canceled));
    // 撤成后已有可用 BBO，立即按尚未覆盖的 0.3 出 IOC。
    let ioc = x.pop().unwrap();
    assert_eq!(ioc.key.primary, Reason::FairReversed);
    assert_ne!(ioc.key.reasons & Reason::ProtectiveIoc.bit(), 0);
    assert_eq!(Key::decode(&ioc.key.encode()), Some(ioc.key));
    s.handle_quotes(T + 3, book(T + 3));
    assert!(x.pop().is_none());
    assert_eq!(
        (ioc.key.role, ioc.remaining, ioc.key.side),
        (Role::Protect, 6, -1)
    );
    assert!(ioc.queue.is_none());
    let id = ioc.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    s.handle_period_clock(T + 100_002);
    assert!(x.needs_reconciliation());
    s.handle_quotes(T + 100_003, book(T + 100_003));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0.3, OrderStatus::Filled));
    assert!(!x.needs_reconciliation());
    assert_eq!(x.positions(0), Some([10, 0, -10]));
}

fn with_position(lots: i64, cap: Option<f64>) -> (FairPortfolio, FairCrossStrategy) {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    plan.assets[0].initial_positions[1] = lots;
    plan.assets[0].max_giveback_bp = cap;
    let x = fixture_plan(plan);
    let s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    (x, s)
}

#[test]
fn live_maker_keeps_queue_as_long_as_the_quote_and_risk_hold() {
    let (x, mut s) = with_position(2, None);
    s.handle_quotes(T, book(T));
    let h = x.pop().unwrap();
    assert_eq!(h.key.role, Role::Hedge);
    let id = h.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    for n in 1..=200 {
        let t = T + 250_000 * n;
        let mut q = book(t);
        // 小幅向下，但不足以覆盖主动成交费用及缓冲。
        q[BINANCE].as_mut().unwrap().sell = 99.99;
        s.handle_quotes(t, q);
        s.handle_period_clock(t + 1);
        assert!(x.pop().is_none() && !x.needs_reconciliation());
        let o = s.active_orders().next().unwrap();
        assert_eq!((o.id, o.version, o.stage), (id, 1, Stage::Live));
    }
    s.apply_order_update(&update(&x, id, 0.2, OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([0, 4, -4]));
    assert!(x.pop().is_none());
}

#[test]
fn an_untradeable_ioc_does_not_destroy_a_healthy_queue() {
    let (x, mut s) = with_position(2, None);
    s.handle_quotes(T, book(T));
    let h = x.pop().unwrap();
    let id = h.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let reserved = x.gross();
    let mut q = book(T + 1);
    let b = q[BINANCE].as_mut().unwrap();
    b.sell = 99.90;
    b.top.bid_size = 0.05;
    s.handle_quotes(T + 1, q);
    assert!(x.pop().is_none());
    assert_eq!(s.active_orders().next().unwrap().id, id);
    assert_eq!(x.gross(), reserved);
    let b = q[BINANCE].as_mut().unwrap();
    b.top.bid_size = 3.;
    b.top.source_us += 1;
    s.handle_quotes(T + 2, q);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    assert_eq!(x.gross(), reserved);
    // 到撤成时一档深度又消失，撤前试算不能沿用作真实报单额度。
    let b = q[BINANCE].as_mut().unwrap();
    b.top.bid_size = 0.05;
    b.top.source_us += 1;
    s.handle_quotes(T + 3, q);
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    let new = x.pop().unwrap();
    assert_eq!(new.key.role, Role::Hedge);
    assert_eq!(
        new.hedge_review.unwrap().trigger,
        HedgeTrigger::NoExecutableIoc
    );
    assert_eq!(x.gross(), reserved);
    assert!(x.pop().is_none());
}

#[test]
fn reversed_during_cancel_rechecks_latest_price_and_resumes_passive() {
    let (x, mut s) = with_position(2, None);
    s.handle_quotes(T, book(T));
    let h = x.pop().unwrap().key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    let mut q = book(T + 1);
    q[BINANCE].as_mut().unwrap().sell = 99.9;
    s.handle_quotes(T + 1, q);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    s.handle_quotes(T + 2, book(T + 2));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, h, 0.1, OrderStatus::Canceled));
    let new = x.pop().unwrap();
    assert_eq!((new.key.role, new.remaining), (Role::Hedge, 2));
    assert_eq!(new.hedge_review.unwrap().trigger, HedgeTrigger::Passive);
    assert!(x.pop().is_none());
}

#[test]
fn short_uses_ask_including_cost_and_does_not_cross_a_dislocated_satellite() {
    let (x, mut s) = with_position(-2, None);
    let mut q = book(T);
    // 卫星的卖一更低，但当地 FairPrice 更低，不能据此误选。
    for v in 0..2 {
        q[v].as_mut().unwrap().buy = 99.90;
    }
    q[BINANCE].as_mut().unwrap().buy = 100.04;
    s.handle_quotes(T, q);
    let h = x.pop().unwrap();
    assert_eq!((h.key.role, h.key.side, h.key.venue), (Role::Hedge, 1, 2));
    let id = h.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    q[BINANCE].as_mut().unwrap().buy = 100.05;
    q[BINANCE].as_mut().unwrap().top.source_us += 1;
    s.handle_quotes(T + 1, q);
    let c = x.pop().unwrap();
    let signal = c.hedge_review.unwrap();
    assert_eq!(signal.trigger, HedgeTrigger::AdverseFair);
    assert_eq!(signal.binance_cross, Some(100.02));
    assert!(signal.exit_edge_bp.unwrap() > 1.);
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    let ioc = x.pop().unwrap();
    assert_eq!(
        (ioc.key.role, ioc.key.venue, ioc.key.side, ioc.price),
        (Role::Protect, 2, 1, 100.02)
    );
}

#[test]
fn giveback_is_directional_and_works_even_when_fair_tracks_mid() {
    for sign in [1, -1] {
        let (x, mut s) = with_position(sign * 2, Some(2.));
        let mut q = book(T);
        q[0] = None;
        q[1] = None;
        s.handle_quotes(T, q);
        let id = x.pop().unwrap().key.order as i64;
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        let b = q[BINANCE].as_mut().unwrap();
        let delta = -(sign as f64) * 0.03;
        b.top.source_us += 1;
        b.top.bid += delta;
        b.top.ask += delta;
        b.sell += delta;
        b.buy += delta;
        s.handle_quotes(T + 1, q);
        let cancel = x.pop().unwrap();
        assert_eq!(cancel.key.action, Action::Cancel);
        let review = cancel.hedge_review.unwrap();
        assert_eq!(review.trigger, HedgeTrigger::Giveback);
        assert!(review.giveback_bp.unwrap() > 2.99 && review.exit_edge_bp.unwrap() < 0.);
        s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
        let exit = x.pop().unwrap();
        assert_eq!(exit.key.role, Role::Protect);
        assert_eq!(exit.key.side, -sign as i8);
    }
}

#[test]
fn stale_binance_cancels_hedge_without_inventing_an_exit_price() {
    let (x, mut s) = with_position(2, None);
    s.handle_quotes(T, book(T));
    let id = x.pop().unwrap().key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    s.handle_period_clock(T + 500_001);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.hedge_review.unwrap().trigger, HedgeTrigger::NoBook);
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    assert!(x.pop().is_none());
    assert_eq!(x.positions(0), Some([0, 4, 0]));
}

#[test]
fn net_budget_overrun_takes_priority_over_passive_fair() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    plan.assets[0].initial_positions[1] = 2;
    plan.limits.max_net_fraction = 0.01;
    let x = fixture_plan(plan);
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let i = x.pop().unwrap();
    assert_eq!((i.key.role, i.key.side), (Role::Protect, -1));
    assert_eq!(i.hedge_review.unwrap().trigger, HedgeTrigger::PortfolioRisk);
}

#[test]
fn actual_price_adapter_uses_directional_overlay_and_retracts_when_cold() {
    use fair_cross::{LegPrice, Prediction, Reference};
    let x = fixture();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let q = book(T);
    let leg = LegPrice {
        status: "ok",
        quote: Some(q[1].unwrap().top),
        slow_bp: None,
        intraday: None,
        basis_bp: Some(0.),
        fair_price: Some(99.99),
        baseline_fair: None,
        us_buy: None,
        us_sell: None,
        decision_fair: Some([100.01, 99.99].map(|fair| Reference {
            sources: 3,
            labels: 256,
            weights: Some([0.1, 0.2]),
            spot_bp: 0.,
            us_bp: 0.,
            fair,
        })),
        transmission: None,
    };
    let mut p = Price {
        shared: None,
        discovery: None,
        decision_us: T,
        bn: q[2].unwrap().top,
        status: "ok",
        inputs: None,
        fair_price_100ms: Some(Prediction {
            horizon_ms: 100,
            fixed_bp: 0.,
            online_bp: 0.,
            fair: 100.01,
            labels_used: 0,
        }),
        fair_price_16ms: None,
        baseline: None,
        spot: None,
        us: None,
        bitget: None,
        gate: Some(leg),
    };
    s.handle_price(&p);
    let first = x.pop().unwrap();
    assert_eq!(
        (first.key.venue, first.key.side, first.remaining),
        (1, 1, 20)
    );
    assert_eq!(first.test.unwrap().fair, 100.01);
    s.apply_order_update(&update(&x, first.key.order as i64, 0., OrderStatus::New));
    p.status = "warming";
    p.decision_us += 1;
    s.handle_price(&p);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.key.action, Action::Cancel);
    assert_ne!(cancel.key.reasons & Reason::FeedGap.bit(), 0);
    assert_eq!(x.gross(), 202.);
    assert!(s.prepare_intent(&cancel).is_ok());
    // 撤单在途发生真实成交，模型仍未预热。有效 BBO 应继续用于限价 IOC。
    s.apply_order_update(&update(
        &x,
        first.key.order as i64,
        4.,
        OrderStatus::Canceled,
    ));
    let exit = x.pop().unwrap();
    assert_eq!(exit.hedge_review.unwrap().trigger, HedgeTrigger::NoFair);
    assert_eq!(
        (exit.key.venue, exit.key.role, exit.price),
        (1, Role::Protect, 99.98)
    );
    assert!(exit.sizing.reduce_only);
    assert!(s.prepare_intent(&cancel).is_err());
}

#[test]
fn short_entry_uses_binance_ask_depth_and_buy_permission() {
    let x = fixture();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let mut q = book(T);
    q[0] = None;
    let gate = q[1].as_mut().unwrap();
    gate.top.bid = 100.03;
    gate.top.ask = 100.05;
    gate.sell = 100.01;
    let binance = q[2].as_mut().unwrap();
    binance.top.ask_size = 0.8;
    s.handle_quotes(T, q);
    let first = x.pop().unwrap();
    assert_eq!((first.key.side, first.remaining), (-1, 8));
    s.apply_order_update(&update(&x, first.key.order as i64, 8., OrderStatus::Filled));
    let hedge = x.pop().unwrap();
    assert_eq!(
        (hedge.key.venue, hedge.key.side, hedge.remaining),
        (2, 1, 8)
    );
}

#[test]
fn fractional_native_fill_tracks_dust_and_never_rounds_up() {
    let (x, mut s, bitget, gate) = start();
    // Gate 每张为 0.05，Binance 和 Bitget 只能交易 0.1 的整数倍。
    let one = update(&x, gate, 1., OrderStatus::PartiallyFilled);
    s.apply_order_update(&one);
    s.apply_order_update(&one);
    assert_eq!(x.positions(0), Some([0, 1, 0]));
    assert_eq!(x.fill_seq(), 1);
    for _ in 0..2 {
        assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    }
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, gate, 3., OrderStatus::Canceled));
    let hedge = x.pop().unwrap();
    assert_eq!(
        (hedge.key.venue, hedge.remaining, hedge.sizing.native_atoms),
        (2, 2, 10_000_000)
    );
    s.apply_order_update(&update(&x, bitget, 0., OrderStatus::Canceled));
    s.apply_order_update(&update(
        &x,
        hedge.key.order as i64,
        0.1,
        OrderStatus::Filled,
    ));
    x.stop();
    s.handle_period_clock(T + 10);
    assert_eq!(x.positions(0), Some([0, 3, -2]));
    assert!(!x.needs_reconciliation());
    assert!(
        x.pop().is_none(),
        "insufficient for the configured minimum, never flip"
    );
    assert!(x.gross() > 0.);
}

#[test]
fn ws_down_allows_only_confirmed_local_reduce_and_no_ioc_repeat() {
    let (x, mut s, bitget, gate) = start();
    assert!(x.set_ws_health(BINANCE, false));
    s.handle_period_clock(T + 1);
    for _ in 0..2 {
        assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    }
    s.apply_order_update(&update(&x, gate, 4., OrderStatus::Canceled));
    s.apply_order_update(&update(&x, bitget, 0., OrderStatus::Canceled));
    let exit = x.pop().unwrap();
    assert_eq!(
        (exit.key.venue, exit.key.role, exit.key.side),
        (1, Role::Protect, -1)
    );
    assert!(exit.sizing.reduce_only && exit.sizing.native_atoms == 400_000_000);
    let id = exit.key.order as i64;
    s.apply_order_update(&update(&x, id, 2., OrderStatus::Canceled));
    s.handle_period_clock(T + 2);
    assert!(x.pop().is_none(), "cannot reuse the same visible depth");
    s.handle_quotes(T + 3, book(T + 3));
    let rest = x.pop().unwrap();
    assert!(rest.sizing.reduce_only && rest.sizing.native_atoms == 200_000_000);
    s.apply_order_update(&update(&x, rest.key.order as i64, 2., OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([0, 0, 0]));
    assert!(x.locked() && x.pop().is_none());
}

#[test]
fn no_reduction_on_the_disconnected_venue_or_stale_book() {
    for (down, at) in [(1, T + 1), (BINANCE, T + 500_001)] {
        let (x, mut s, a, b) = start();
        assert!(x.set_ws_health(down, false));
        s.handle_period_clock(at);
        for _ in 0..2 {
            assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
        }
        s.apply_order_update(&update(&x, a, 0., OrderStatus::Canceled));
        s.apply_order_update(&update(&x, b, 2., OrderStatus::Canceled));
        assert_eq!(x.positions(0), Some([0, 2, 0]));
        assert!(x.pop().is_none());
    }
}

#[test]
fn real_query_codec_partial_create_then_cancel_and_filled_ioc() {
    use crate::pre_trade::response_reconcile::apply_query_response_as_updates;
    use order_common::QueryEngineResponseMessage;
    use trade_engine::{
        query_parsers::compact_order::CompactOrderQueryResp,
        query_request::{QueryRequestMsg, QueryRequestType},
    };
    let (x, mut s, a, b) = start();
    let mut shifted = book(T + 1);
    for v in 0..2 {
        shifted[v].as_mut().unwrap().buy = 99.90;
    }
    shifted[2].as_mut().unwrap().sell = 99.90;
    s.handle_quotes(T + 1, shifted);
    for _ in 0..2 {
        assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    }
    s.handle_period_clock(T + 100_001);
    let mut due = || {
        let (_, bytes) = s.take_due_query().unwrap().unwrap();
        QueryRequestMsg::parse(&bytes).unwrap()
    };
    let q1 = due();
    let q2 = due();
    assert_eq!(
        (q1.req_type, q1.client_query_id),
        (QueryRequestType::BitgetUMQuery, a)
    );
    assert_eq!(
        (q2.req_type, q2.client_query_id),
        (QueryRequestType::GateFuturesOrderQuery, b)
    );
    assert!(s.take_due_query().unwrap().is_none());
    let missing =
        QueryEngineResponseMessage::new(q1.req_type as u32, a, bytes::Bytes::from_static(b"N"));
    assert!(!apply_query_response_as_updates(&mut s, &missing));
    assert!(x.needs_reconciliation() && x.gross() > 0.);
    let respond = |s: &mut FairCrossStrategy,
                   q: &QueryRequestMsg,
                   status: OrderExecutionStatus,
                   qty: f64| {
        let order = x.order(q.client_query_id).unwrap();
        let fact = CompactOrderQueryResp {
            executed_qty: qty,
            order_id: 101,
            status_u8: status.to_u8(),
            update_time_ms: 0,
            time_in_force_u8: TimeInForce::GTX.to_u8(),
            response_price: order.price,
            order_price: order.price,
        };
        apply_query_response_as_updates(
            s,
            &QueryEngineResponseMessage::new(q.req_type as u32, q.client_query_id, fact.to_bytes()),
        )
    };
    assert!(respond(&mut s, &q1, OrderExecutionStatus::Cancelled, 0.));
    assert!(respond(&mut s, &q2, OrderExecutionStatus::Create, 4.));
    assert_eq!(x.fill_seq(), 1);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    assert!(!respond(&mut s, &q2, OrderExecutionStatus::Create, 4.));
    s.apply_order_update(&update(&x, b, 4., OrderStatus::Canceled));
    let ioc = x.pop().unwrap();
    assert_eq!(
        (ioc.key.role, ioc.key.venue, ioc.sizing.native_atoms),
        (Role::Protect, 2, 20_000_000)
    );
    s.handle_period_clock(T + 200_002);
    let (_, bytes) = s.take_due_query().unwrap().unwrap();
    let q3 = QueryRequestMsg::parse(&bytes).unwrap();
    assert_eq!(q3.req_type, QueryRequestType::BinanceUMQuery);
    assert!(respond(&mut s, &q3, OrderExecutionStatus::Filled, 0.2));
    assert_eq!(x.positions(0), Some([0, 4, -4]));
    assert_eq!(x.fill_seq(), 2);
    assert!(!x.needs_reconciliation() && x.pop().is_none());
}

#[test]
fn approved_orders_encode_correct_maker_ioc_and_reduce_only_on_each_venue() {
    use runtime_common::exchange::Exchange;
    use trade_engine::trade_request::{
        BinanceNewOrderParamsRef, BitgetNewOrderParamsRef, GateNewOrderParamsRef,
        PreparedTradeRequest, TradeRequestMsg, TradeRequestType as K,
    };
    use trade_engine::{bitget_ws, gate_ws, ltp_ws};
    let verify = |s: &FairCrossStrategy, a: Intent, reducing: bool| {
        let packet = s.prepare_intent(&a).unwrap();
        let msg = TradeRequestMsg::parse(&packet.to_bytes()).unwrap();
        let v = usize::from(a.key.venue);
        let protect = a.key.role == Role::Protect;
        assert_eq!(msg.limit_params().unwrap().1, protect);
        let old_decoder_accepts = match v {
            0 => BitgetNewOrderParamsRef::from_bytes(&msg.params).is_some(),
            1 => GateNewOrderParamsRef::from_bytes(&msg.params).is_some(),
            _ => BinanceNewOrderParamsRef::from_bytes(&msg.params).is_some(),
        };
        assert_eq!(old_decoder_accepts, !protect);
        let raw = match v {
            0 => bitget_ws::build_order_payload(&msg, 1),
            1 => gate_ws::build_api_payload(&msg, 1),
            _ => ltp_ws::build_order_payload(Exchange::Binance, &msg, 1),
        }
        .unwrap();
        let body: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let p = [
            &body["args"][0],
            &body["payload"]["req_param"],
            &body["args"],
        ][v];
        let tif = if protect {
            ["ioc", "ioc", "IOC"]
        } else {
            ["post_only", "poc", "GTX"]
        };
        assert_eq!(p[["timeInForce", "tif", "timeInForce"][v]], tif[v]);
        assert_eq!(
            [
                p["reduceOnly"] == "YES",
                p["reduce_only"] == true,
                p["reduceOnly"] == "true"
            ][v],
            reducing
        );
        let decimal = |key: &str| p[key].as_str().unwrap().parse::<f64>().unwrap();
        assert_eq!(decimal(["price", "price", "limitPrice"][v]), a.price);
        assert_eq!(
            decimal(["qty", "size", "orderQty"][v]).abs(),
            a.sizing.native_atoms as f64 / ATOMS as f64
        );
        let mut wrong = a;
        wrong.sizing.native_atoms += 1;
        assert!(s.prepare_intent(&wrong).is_err());
        if !protect {
            let spot = PreparedTradeRequest::new(K::BitgetNewSpotOrder, 1, 7, msg.params);
            assert!(spot.into_limit_ioc().is_none());
        } else {
            assert!(packet.into_limit_ioc().is_none());
        }
    };
    // 普通 Maker、停开后的本所减仓、正常敞口的 Binance Maker 和限价保护。
    for v in 0..2 {
        let x = fixture();
        let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
        let mut q = book(T);
        q[1 - v] = None;
        s.handle_quotes(T, q);
        let entry = x.pop().unwrap();
        verify(&s, entry, false);
        let id = entry.key.order as i64;
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        assert!(s.prepare_intent(&entry).is_err());
        x.set_ws_health(2, false);
        s.handle_period_clock(T + 1);
        let cancel = x.pop().unwrap();
        assert!(s.prepare_intent(&cancel).is_ok());
        s.apply_order_update(&update(&x, id, [0.2, 4.][v], OrderStatus::Canceled));
        let exit = x.pop().unwrap();
        assert_eq!((exit.key.venue as usize, exit.key.role), (v, Role::Protect));
        verify(&s, exit, true);
    }
    let (x, mut s, a, b) = start();
    s.apply_order_update(&update(&x, a, 0.5, OrderStatus::Filled));
    let _cancel = x.pop().unwrap();
    let hedge = x.pop().unwrap();
    assert_eq!((hedge.key.venue, hedge.key.role), (2, Role::Hedge));
    verify(&s, hedge, false);
    let h = hedge.key.order as i64;
    s.apply_order_update(&update(&x, h, 0., OrderStatus::New));
    s.apply_order_update(&update(&x, b, 0., OrderStatus::Canceled));
    let mut shifted = book(T + 2);
    shifted[2].as_mut().unwrap().sell = 99.90;
    s.handle_quotes(T + 2, shifted);
    let cancel = x.pop().unwrap();
    let msg = TradeRequestMsg::parse(&s.prepare_intent(&cancel).unwrap().to_bytes()).unwrap();
    assert!(ltp_ws::build_order_payload(Exchange::Binance, &msg, 1).is_ok());
    s.apply_order_update(&update(&x, h, 0., OrderStatus::Canceled));
    let exit = x.pop().unwrap();
    assert_eq!((exit.key.venue, exit.key.role), (2, Role::Protect));
    verify(&s, exit, false);
    // RX 未成交后不能切回卫星所，只有停机才可紧急减仓。
    s.apply_order_update(&update(
        &x,
        exit.key.order as i64,
        0.,
        OrderStatus::Canceled,
    ));
    assert!(x
        .pop()
        .is_none_or(|a| a.key.venue == 2 && a.key.role == Role::Hedge));
    x.stop();
    s.handle_period_clock(T + 3);
    let owner = s.active_orders().find(|o| o.venue == BINANCE).map(|o| o.id);
    if let Some(h) = owner {
        s.apply_order_update(&update(&x, h, 0., OrderStatus::Canceled));
    }
    let other = x.pop().unwrap();
    assert_ne!(other.key.venue, 2);
    assert_eq!(other.key.role, Role::Protect);
}

#[test]
fn same_venue_can_flatten_half_unit_when_its_contract_minimum_permits() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    let spec = &mut plan.assets[0];
    spec.base_atoms_per_lot /= 2;
    for c in &mut spec.contracts {
        c.native_atoms_per_lot /= 2;
    }
    let x = fixture_plan(plan);
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let mut quotes = book(T);
    quotes[0] = None;
    s.handle_quotes(T, quotes);
    let open = x.pop().unwrap();
    let id = open.key.order as i64;
    assert_eq!(open.remaining % 2, 0);
    s.apply_order_update(&update(&x, id, 1., OrderStatus::Canceled));
    assert!(x.pop().is_none());
    x.stop();
    s.handle_period_clock(T + 2);
    let exit = x.pop().unwrap();
    assert_eq!(
        (exit.key.venue, exit.remaining, exit.sizing.native_atoms),
        (1, 1, ATOMS)
    );
    assert!(exit.sizing.reduce_only);
    s.apply_order_update(&update(&x, exit.key.order as i64, 1., OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([0; 3]));
    assert!(x.pop().is_none());
}

#[test]
fn same_thread_pricing_to_registry_to_order_with_only_one_satellite() {
    use fair_cross::{Bar, Inputs, Pricing, Prior, Setup, Venue, COLUMNS, FAIR_PRICE_MS};
    // 两个窗口给相反的斜率，确保下单只取 100ms。数据、矩阵、价格全为合成。
    let day = "2026-05-28";
    let mut prior = Prior {
        version: "direct14-decision-v1".into(),
        status: "shadow".into(),
        clock: "decision_to_source".into(),
        day: day.into(),
        symbol: "XAU".into(),
        instrument: "XAUUSDT".into(),
        peers: Default::default(),
        history: (21..=25).map(|i| format!("2026-05-{i}")).collect(),
        columns: COLUMNS.map(str::to_owned).into(),
        primary_ms: 100,
        horizons_ms: FAIR_PRICE_MS,
        half_life_ms: 1_800_000,
        start_ms: T / 1000,
        stop_ms: T / 1000 + 60_000,
        available_ms: T / 1000,
        historical_fixture: true,
        gram: std::array::from_fn(|i| std::array::from_fn(|j| if i == j { 1. } else { 0. })),
        cross: [[0.; 2]; 14],
    };
    prior.cross[0] = [4.1, -4.1];
    let x = fixture();
    let mut mgr = StrategyManager::new();
    let sid = x.register_with(&mut mgr, 0, || 8).unwrap();
    let strategy = mgr.fair_cross_mut(sid).unwrap();
    let mut pricing = Pricing::new(
        Setup {
            day,
            asset: "XAU",
            instrument: strategy.symbol().unwrap(),
            peers: &prior.peers,
            asset_id: 0,
            gate: true,
            bitget: false,
            spot_scale: None,
            replay: true,
        },
        Some(&prior),
        None,
    )
    .unwrap();
    for i in (0..12).rev() {
        assert!(pricing.bar(
            Venue::Gate,
            T,
            Bar {
                end_us: (T / 60_000_000 - i) * 60_000_000,
                close: 100.,
                anchor: 100.,
                turnover: 1.
            }
        ));
    }
    for i in 0..=200 {
        let t = T + i * 50_000;
        let top = book(t)[2].unwrap().top;
        assert!(pricing.quote(Venue::Gate, t, top));
        let mut x0 = [0.; 14];
        if i == 200 {
            x0[0] = 1.;
        }
        let p = pricing
            .binance(t, top, Ok(Inputs::checked(&x0).unwrap()), None)
            .unwrap();
        strategy.handle_price(&p);
        if i < 200 {
            assert!(x.pop().is_none());
        } else {
            assert!(p.fair_price_16ms.unwrap().fair < top.bid);
            assert!(p.fair_price_100ms.unwrap().fair > top.ask);
            let order = x.pop().unwrap();
            assert_eq!(
                (order.key.venue, order.key.side, order.key.role),
                (1, 1, Role::Entry)
            );
            assert_eq!(
                order.test.unwrap().fair,
                p.gate.unwrap().fair_price.unwrap()
            );
            assert!(strategy.prepare_intent(&order).is_ok());
            assert!(x.pop().is_none());
            strategy.apply_order_update(&update(&x, order.key.order as i64, 0., OrderStatus::New));
            let at = t + 71;
            let changed = Top {
                bid: 100.05,
                ask: 100.07,
                source_us: at,
                ..top
            };
            assert!(pricing.quote(Venue::Gate, at, changed));
            let review = pricing.reprice(at, None).unwrap();
            assert_eq!(review.bn.source_us, t);
            strategy.handle_price(&review);
            let cancel = x.pop().unwrap();
            assert_eq!(
                (cancel.key.venue, cancel.key.action, cancel.key.time_us),
                (1, Action::Cancel, at)
            );
            let expired = pricing.reprice(t + 100_000, None).unwrap();
            assert_eq!(expired.status, "expired_prediction");
            strategy.handle_price(&expired);
            assert!(strategy.quotes[1].is_none() && strategy.quotes[BINANCE].is_some());
            assert!(x.pop().is_none());
        }
    }
}

#[test]
fn per_venue_rate_limits_share_across_assets_and_never_reserve_a_blocked_entry() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    let mut other = plan.assets[0].clone();
    other.symbol = "XAGUSDT".into();
    plan.assets.push(other);
    let x = fixture_plan(plan);
    let mut limits = RateLimits::reference().unwrap();
    limits.bitget.place = [1, 10, 60];
    limits.bitget.hedge_reserve = [0; 3];
    limits.bitget.ioc_reserve = [0; 3];
    x.0.borrow_mut().rates = limits.build().unwrap();
    let mut a = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let mut b = FairCrossStrategy::new(9, 1, "XAGUSDT".into(), x.clone());
    let mut q = book(T);
    q[1] = None;
    a.handle_quotes(T, q);
    let first = x.pop().unwrap();
    assert_eq!(first.key.venue, 0);
    a.apply_order_update(&update(&x, first.key.order as i64, 0., OrderStatus::New));
    let before = x.gross();
    b.handle_quotes(T + 1, q);
    let (throttles, counts) = x.take_throttles();
    assert_eq!(counts, [1, 0, 0]);
    let event = throttles[0].unwrap();
    assert_eq!(
        (event.asset, event.bucket, event.hit.retry_us),
        (1, Bucket::Place, T + 1_000_000)
    );
    assert_eq!(x.gross(), before);
    assert_eq!(b.active_orders().count(), 0);
    assert!(x.pop().is_none());
    b.handle_quotes(T + 2, book(T + 2));
    let gate = x.pop().unwrap();
    assert_eq!(
        (gate.key.venue, gate.key.decision, gate.key.order as u32),
        (1, 2, 1)
    );
    assert!(x.pop().is_none());
}

#[test]
fn deferred_cancel_stays_live_keeps_its_ticket_and_is_not_an_ack_timeout() {
    let (x, mut s, a, b) = start();
    let mut limits = RateLimits::reference().unwrap();
    limits.bitget.cancel = [1, 10, 60];
    limits.bitget.risk_cancel_reserve = [0; 3];
    let mut rates = limits.build().unwrap();
    rates[0].record(T - 750_000, Action::Cancel);
    x.0.borrow_mut().rates = rates;
    let before = x.gross();
    x.stop();
    s.handle_period_clock(T + 1);
    let only = x.pop().unwrap();
    assert_eq!(only.key.order, b as u64);
    assert!(x.pop().is_none());
    let t = x.take_throttles().0[0].unwrap();
    assert_eq!(
        (t.bucket, t.order, t.hit.retry_us),
        (Bucket::Cancel, Some(a), T + 250_000)
    );
    assert_eq!(s.slots[0].as_ref().unwrap().stage, Stage::Live);
    assert_eq!(x.gross(), before);
    s.apply_order_update(&update(&x, b, 0., OrderStatus::Canceled));
    s.handle_period_clock(T + 249_999);
    assert!(!x.needs_reconciliation() && x.pop().is_none());
    assert!(s.take_due_query().unwrap().is_none());
    let held = x.gross();
    s.handle_period_clock(T + 250_000);
    let c = x.pop().unwrap();
    assert_eq!((c.key.action, c.key.order), (Action::Cancel, a as u64));
    assert_eq!(held, x.gross());
    assert!(held > 0.);
    s.handle_period_clock(T + 250_001);
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, a, 0., OrderStatus::Canceled));
    assert_eq!(x.gross(), 0.);
}

#[test]
fn stale_deferred_cancel_is_not_replayed_after_recovery() {
    let (x, mut s, _, _) = start();
    let mut rates = RateLimits::reference().unwrap().build().unwrap();
    for _ in 0..8 {
        rates[0].record(T - 750_000, Action::Cancel);
    }
    x.0.borrow_mut().rates = rates;
    let mut q = book(T + 1);
    q[0].as_mut().unwrap().buy = 99.95;
    s.handle_quotes(T + 1, q);
    assert!(x.pop().is_none());
    assert!(s.slots[0].as_ref().unwrap().rate_deferred);
    s.handle_quotes(T + 2, book(T + 2));
    assert!(!s.slots[0].as_ref().unwrap().rate_deferred);
    s.handle_period_clock(T + 250_000);
    assert!(!s.slots[0].as_ref().unwrap().rate_deferred && x.pop().is_none());
}

#[test]
fn saturated_amend_uses_independent_cancel_when_market_moves() {
    let (x, mut s, a, _) = start();
    let mut limits = RateLimits::reference().unwrap();
    limits.bitget.amend = [1, 2, 3];
    let mut rates = limits.build().unwrap();
    rates[0].record(T, Action::Amend);
    x.0.borrow_mut().rates = rates;
    let mut q = book(T + 1);
    q[0].as_mut().unwrap().top.bid = 99.98;
    q[0].as_mut().unwrap().buy = 100.02;
    s.handle_quotes(T + 1, q);
    let c = x.pop().unwrap();
    assert_eq!(
        (c.key.action, c.key.order, c.key.version),
        (Action::Cancel, a as u64, 1)
    );
    assert_eq!(x.take_throttles().0[0].unwrap().bucket, Bucket::Amend);
    assert!(s.prepare_intent(&c).is_ok() && x.pop().is_none());
}

#[test]
fn ioc_route_checks_before_cancel_and_rechecks_after_cancel() {
    let (x, mut s) = with_position(2, None);
    s.handle_quotes(T, book(T));
    let id = x.pop().unwrap().key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let mut rates = RateLimits::reference().unwrap().build().unwrap();
    for _ in 0..30 {
        rates[2].record(T - 750_000, Action::Place);
    }
    x.0.borrow_mut().rates = rates;
    let mut q = book(T + 1);
    q[BINANCE].as_mut().unwrap().sell = 99.90;
    s.handle_quotes(T + 1, q);
    assert_eq!(x.take_throttles().0[BINANCE].unwrap().role, Role::Protect);
    assert!(x.pop().is_none());
    s.handle_period_clock(T + 250_000);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    for _ in 0..30 {
        x.0.borrow_mut().rates[2].record(T + 250_000, Action::Place);
    }
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    assert!(x.pop().is_none());
    x.stop();
    s.handle_period_clock(T + 250_001);
    let ioc = x.pop().unwrap();
    assert_eq!((ioc.key.role, ioc.key.venue), (Role::Protect, 1));
    assert!(ioc.sizing.reduce_only);
}

#[test]
fn role_reserves_do_not_bypass_the_hard_cap_or_cross_venues() {
    let mut rates = RateLimits::reference().unwrap().build().unwrap();
    for _ in 0..7 {
        assert!(rates[0]
            .blocked(T, Action::Place, Role::Entry, false)
            .is_none());
        rates[0].record(T, Action::Place);
    }
    assert!(rates[0]
        .blocked(T, Action::Place, Role::Entry, false)
        .is_some());
    assert_eq!(
        rates[0]
            .blocked(T, Action::Amend, Role::Entry, false)
            .unwrap()
            .0,
        Bucket::PlaceAndAmend
    );
    assert!(rates[1]
        .blocked(T, Action::Place, Role::Entry, false)
        .is_none());
    for _ in 0..2 {
        assert!(rates[0]
            .blocked(T, Action::Place, Role::Hedge, true)
            .is_none());
        rates[0].record(T, Action::Place);
    }
    assert!(rates[0]
        .blocked(T, Action::Place, Role::Hedge, true)
        .is_some());
    assert!(rates[0]
        .blocked(T, Action::Place, Role::Protect, true)
        .is_none());
    rates[0].record(T, Action::Place);
    assert!(rates[0]
        .blocked(T, Action::Place, Role::Protect, true)
        .is_some());
    for _ in 0..8 {
        rates[0].record(T, Action::Cancel);
    }
    assert!(rates[0]
        .blocked(T, Action::Cancel, Role::Entry, false)
        .is_some());
    assert!(rates[0]
        .blocked(T, Action::Cancel, Role::Entry, true)
        .is_none());
    for _ in 0..2 {
        rates[0].record(T, Action::Cancel);
    }
    assert!(rates[0]
        .blocked(T, Action::Cancel, Role::Hedge, true)
        .is_some());
}

#[test]
fn rolling_boundaries_retry_after_the_last_binding_window() {
    use crate::pre_trade::open_order_rate_limiter::RequestWindow;
    let mut w = RequestWindow::new([3, 4, 5]);
    for t in [0, 100, 200] {
        w.record(T + t);
    }
    assert_eq!(
        w.blocked(T + 400, [2, 4, 5]).unwrap().retry_us,
        T + 1_000_100
    );
    assert!(w.blocked(T + 999_999, [3, 4, 5]).is_some());
    assert!(w.blocked(T + 1_000_000, [3, 4, 5]).is_none());
    w.record(T + 1_000_000);
    assert_eq!(w.blocked(T + 2_000_000, [3, 4, 5]).unwrap().window_s, 10);
    assert!(w.blocked(T + 9_999_999, [3, 4, 5]).is_some());
    assert!(w.blocked(T + 10_000_000, [3, 4, 5]).is_none());
    w.record(T + 10_000_000);
    assert_eq!(
        w.blocked(T + 10_000_001, [3, 4, 5]).unwrap().retry_us,
        T + 60_000_000
    );
    assert!(w.blocked(T + 59_999_999, [3, 4, 5]).is_some());
    assert!(w.blocked(T + 60_000_000, [3, 4, 5]).is_none());
}

#[test]
fn invalid_limits_cannot_disable_or_invert_protection() {
    let mut c = RateLimits::reference().unwrap();
    c.binance_rx.amend[2] = 301;
    assert!(c.build().is_err());
    c.binance_rx.amend[2] = 300;
    c.gate.cancel[0] = 0;
    assert!(c.build().is_err());
    c.gate.cancel[0] = 200;
    c.gate.hedge_reserve[0] = 100;
    assert!(c.build().is_err());
}

#[test]
fn gate_alias_keeps_one_order_identity_through_reprice_cancel_late_query() {
    use crate::pre_trade::response_reconcile::apply_query_response_as_updates;
    use order_common::QueryEngineResponseMessage;
    use trade_engine::{
        gate_ws,
        query_parsers::gate_order_status::parse_gate_futures_order_status_json,
        query_request::{QueryRequestMsg, QueryRequestType},
        trade_request::{FuturesReprice, TradeRequestMsg},
    };
    for (canonical, native) in [
        ("COPPERUSDT", "XCU_USDT"),
        ("NATGASUSDT", "NG_USDT"),
        ("XAUUSDT", "XAU_USDT"),
    ] {
        let mut p: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        p.assets[0].symbol = canonical.into();
        let x = fixture_plan(p);
        let mut s = FairCrossStrategy::new(8, 0, canonical.into(), x.clone());
        let mut q = book(T);
        q[0] = None;
        s.handle_quotes(T, q);
        let wire = |strategy: &FairCrossStrategy, intent: &Intent| {
            let cmd = strategy.prepare_intent(intent).unwrap().to_bytes();
            let msg = TradeRequestMsg::parse(&cmd).unwrap();
            let b: serde_json::Value =
                serde_json::from_str(&gate_ws::build_api_payload(&msg, 5001).unwrap()).unwrap();
            assert_eq!(b["payload"]["req_id"], "5001");
            if intent.key.action == Action::Amend {
                assert_eq!(FuturesReprice::parse(&msg).unwrap().symbol, native);
            }
            b["payload"]["req_param"].clone()
        };
        let new = x.pop().unwrap();
        let id = new.key.order as i64;
        let p = wire(&s, &new);
        assert_eq!(p["contract"], native);
        assert_eq!(p["text"], format!("t-{id}"));
        assert_eq!(s.symbol(), Some(canonical));
        let report = |price| {
            WsOrderUpdate::new(
                T + 1,
                native.into(),
                101,
                id,
                Side::Buy,
                OrderType::Limit,
                TimeInForce::GTX,
                price,
                x.order(id).unwrap().quantity,
                0.,
                OrderStatus::New,
                VENUES[1],
            )
        };
        s.apply_order_update(&report(new.price));
        let mut q = book(T + 2);
        q[0] = None;
        q[1].as_mut().unwrap().top.bid = 99.99;
        q[1].as_mut().unwrap().buy = 100.03;
        s.handle_quotes(T + 2, q);
        let amend = x.pop().unwrap();
        assert_eq!(amend.key.action, Action::Amend);
        let a = wire(&s, &amend);
        assert_eq!(
            (a["order_id"].as_str(), a["price"].as_str()),
            (Some("101"), Some("99.99"))
        );
        s.apply_order_update(&report(amend.price));
        assert_eq!(s.active_orders().next().unwrap().version, 2);
        q[1].as_mut().unwrap().buy = 99.95;
        q[2].as_mut().unwrap().sell = 99.91;
        s.handle_quotes(T + 3, q);
        let cancel = x.pop().unwrap();
        let c = wire(&s, &cancel);
        assert_eq!(c["contract"], native);
        assert_eq!(c["order_id"], "101");
        s.handle_period_clock(T + 100_003);
        let (venue, bytes) = s.take_due_query().unwrap().unwrap();
        let query = QueryRequestMsg::parse(&bytes).unwrap();
        assert_eq!(
            (venue.as_str(), query.req_type, query.client_query_id),
            ("gate", QueryRequestType::GateFuturesOrderQuery, id)
        );
        let raw = gate_ws::build_query_payload(&query, 431).unwrap();
        let body: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(body["payload"]["req_id"], "431");
        assert_eq!(body["payload"]["req_param"]["order_id"], "101");
        let fact=parse_gate_futures_order_status_json(r#"{"result":{"id":101,"size":20,"left":"16","price":99.99,"finish_as":"cancelled","status":"finished","tif":"poc"}}"#).unwrap().to_bytes();
        let response = QueryEngineResponseMessage::new(query.req_type as u32, id, fact);
        let delayed = |n| {
            WsOrderUpdate::new(
                T + 100_004,
                native.into(),
                101,
                id,
                Side::Buy,
                OrderType::Limit,
                TimeInForce::GTX,
                amend.price,
                20.,
                n,
                OrderStatus::Canceled,
                VENUES[1],
            )
        };
        assert!(!x.closed_query_matches(&response));
        assert!(apply_query_response_as_updates(&mut s, &response));
        assert!(x.closed_query_matches(&response));
        assert!(x.closed_private_matches(&delayed(4.)));
        assert!(!x.closed_private_matches(&delayed(5.)));
        assert!(!apply_query_response_as_updates(&mut s, &response));
        assert_eq!(x.positions(0), Some([0, 4, 0]));
        assert_eq!(x.fill_seq(), 1);
        let ioc = x.pop().unwrap();
        assert_eq!(
            (ioc.key.role, ioc.key.venue, ioc.remaining),
            (Role::Protect, 2, 4)
        );
        let msg = TradeRequestMsg::parse(&s.prepare_intent(&ioc).unwrap().to_bytes()).unwrap();
        let body: serde_json::Value = serde_json::from_str(
            &trade_engine::ltp_ws::build_order_payload(symbol_utils::Exchange::Binance, &msg, 3)
                .unwrap(),
        )
        .unwrap();
        let base = canonical.strip_suffix("USDT").unwrap();
        assert_eq!(body["args"]["sym"], format!("BINANCE_PERP_{base}_USDT"));
        assert_eq!(body["args"]["timeInForce"], "IOC");
        assert!(x.pop().is_none());
    }
}

#[test]
fn wrong_gate_alias_or_ambiguous_roster_never_changes_positions() {
    use fair_cross::sizing::{gate_canonical, gate_symbol_matches};
    for (canonical, raw) in [("COPPERUSDT", "XCU_USDT"), ("NATGASUSDT", "NG_USDT")] {
        assert_eq!(gate_canonical(raw), canonical);
        assert_eq!(gate_canonical(&raw.replace('_', "")), canonical);
        assert!(gate_symbol_matches(canonical, raw));
        assert!(!gate_symbol_matches(canonical, canonical));
        assert!(!gate_symbol_matches(canonical, &raw.replace('_', "__")));
        let mut p: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        p.assets[0].symbol = canonical.into();
        let mut alias = p.assets[0].clone();
        alias.symbol = raw.replace('_', "");
        p.assets.push(alias);
        assert!(FairPortfolio::new(p, 908, 1, 100_000).is_err());
    }
}

#[test]
fn trade_ipc_ack_preserves_reservation_and_filters_requests_by_owner_venue_and_action() {
    use crate::pre_trade::{
        response_reconcile::apply_trade_response_as_update,
        trade_eng_channel::decode_trade_response,
    };
    use order_common::TradeRequestType as K;
    use symbol_utils::Exchange;
    let x = fixture();
    let mut s = FairCrossStrategy::new(9, 0, "XAUUSDT".into(), x.clone());
    let mut q = book(T);
    q[0] = None;
    s.handle_quotes(T, q);
    let id = x.pop().unwrap().key.order as i64;
    let gross = x.gross();
    let packet = |venue: Exchange, k: K, code: u16| {
        let mut data = [0; 64];
        data[..4].copy_from_slice(&(k as u32).to_le_bytes());
        data[4..12].copy_from_slice(&id.to_le_bytes());
        data[12..16].copy_from_slice(&(venue as u32).to_le_bytes());
        data[16..18].copy_from_slice(&code.to_le_bytes());
        data[22..30].copy_from_slice(&101_i64.to_le_bytes());
        data[30] = OrderStatus::Filled.to_u8();
        data[31..39].copy_from_slice(&(T / 1000).to_le_bytes());
        data[39..47].copy_from_slice(&20_f64.to_le_bytes());
        data[47..55].copy_from_slice(&99.98_f64.to_le_bytes());
        let r = decode_trade_response(&data, false);
        assert_eq!(r.executed_qty(), Some(20.));
        assert_eq!(r.response_price(), Some(99.98));
        r
    };
    for r in [
        packet(Exchange::Gate, K::GateFuturesNewOrder, 200),
        packet(Exchange::Bitget, K::GateFuturesNewOrder, 400),
        packet(Exchange::Gate, K::GateFuturesCancelOrder, 400),
    ] {
        apply_trade_response_as_update(&mut s, &r);
        assert!(!x.needs_reconciliation());
        assert_eq!(x.fill_seq(), 0);
        assert_eq!(x.gross(), gross);
    }
    let failed = packet(Exchange::Gate, K::GateFuturesNewOrder, 500);
    for _ in 0..2 {
        apply_trade_response_as_update(&mut s, &failed);
    }
    assert!(x.needs_reconciliation());
    assert_eq!(x.gross(), gross);
    assert!(s.take_due_query().unwrap().is_some());
    assert!(s.take_due_query().unwrap().is_none());
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    assert!(x.closed_transport_matches(&failed));
    assert!(!x.closed_transport_matches(&packet(Exchange::Bitget, K::GateFuturesNewOrder, 200)));
    assert!(!x.needs_reconciliation());
    assert_eq!(x.gross(), 0.);
}

#[test]
fn trial_limits_live_orders_allows_reentry_and_cancels_at_deadline() {
    let x = fixture();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    for bad in [0., -1., 45.01, f64::NAN] {
        assert!(x.bound_trial(T + 15, bad).is_err());
    }
    assert!(x.bound_trial(T, 15.).is_err());
    x.bound_trial(T + 15, 15.).unwrap();
    assert!(x.bound_trial(T + 20, 15.).is_err());
    for i in 0..3 {
        let t = T + 3 * i;
        s.handle_quotes(t, book(t));
        let a = x.pop().unwrap();
        assert_eq!(a.key.role, Role::Entry);
        assert!(a.price * a.sizing.base_atoms as f64 / ATOMS as f64 <= 15.);
        assert!(x.pop().is_none());
        let id = a.key.order as i64;
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        s.handle_quotes(t + 1, book(t + 1));
        assert!(x.pop().is_none());
        if i < 2 {
            s.handle_quotes(t + 2, [None; 3]);
        } else {
            s.handle_period_clock(T + 15);
            assert!(x.locked());
        }
        let c = x.pop().unwrap();
        assert_eq!((c.key.action, c.key.order), (Action::Cancel, a.key.order));
        assert!(x.pop().is_none());
        s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
        assert_eq!(x.gross(), 0.);
    }
    s.handle_quotes(T + 17, book(T + 17));
    assert!(x.pop().is_none() && !x.needs_reconciliation());
}

#[test]
fn trial_blocks_adding_inventory_after_a_completed_hedge() {
    let x = fixture();
    x.bound_trial(T + 50_000, 15.).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    let id = a.key.order as i64;
    let qty = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    let h = x.pop().unwrap();
    assert_eq!((h.key.role, h.key.venue), (Role::Hedge, 2));
    let id = h.key.order as i64;
    let qty = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    assert_eq!(x.positions(0).unwrap().iter().sum::<i64>(), 0);
    assert!(x.gross() > 0.);
    s.handle_quotes(T + 1, book(T + 1));
    assert!(x.pop().is_none());
    let mut q = book(T + 2);
    q[0].as_mut().unwrap().top = Top {
        bid: 100.02,
        ask: 100.04,
        ..q[0].unwrap().top
    };
    q[0].as_mut().unwrap().sell = 100.;
    q[0].as_mut().unwrap().buy = 100.;
    s.handle_quotes(T + 2, q);
    let close = x.pop().unwrap();
    assert_eq!(close.key.side, -a.key.side);
    assert!(close.sizing.reduce_only && close.sizing.anchor_reduce_only);
}

#[test]
fn trial_exit_waits_for_each_reduce_only_ioc_before_the_next() {
    let x = fixture();
    x.bound_trial(T + 20, 15.).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    for role in [Role::Entry, Role::Hedge] {
        let a = x.pop().unwrap();
        assert_eq!(a.key.role, role);
        let id = a.key.order as i64;
        let q = x.order(id).unwrap().quantity;
        s.apply_order_update(&update(&x, id, q, OrderStatus::Filled));
    }
    assert!(x.gross() > 0. && x.pop().is_none());
    s.handle_period_clock(T + 20);
    for v in [0, 2] {
        let a = x.pop().unwrap();
        assert_eq!(
            (a.key.role, a.key.venue, a.key.primary),
            (Role::Protect, v, Reason::RiskStop)
        );
        assert!(a.sizing.reduce_only);
        let id = a.key.order as i64;
        let q = x.order(id).unwrap().quantity;
        s.handle_period_clock(T + 21 + i64::from(v));
        assert!(x.pop().is_none());
        s.apply_order_update(&update(&x, id, q, OrderStatus::Filled));
    }
    assert!(x.locked() && x.gross() == 0. && x.pop().is_none());
    assert_eq!(x.positions(0), Some([0; 3]));
}

#[test]
fn trial_uses_native_fill_steps_and_records_the_right_source() {
    let x = fixture();
    assert!(x.budget_residuals(true).is_err());
    x.bound_trial(T + 1000, 15.).unwrap();
    x.budget_residuals(true).unwrap();
    assert!(x.require_exit_grid().is_err());
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    assert_eq!((a.key.source, a.key.venue), (3, 0));
    assert_eq!(Key::decode(&a.key.encode()), Some(a.key));
    let k = x.0.borrow();
    let mut spec = k.book.spec(0).unwrap().clone();
    assert!(spec.can_exit_each_fill(0, 99., 100.));
    assert!(!spec.can_exit_each_fill(1, 99., 100.));
    spec.contracts[BINANCE].min_notional = 10.;
    assert!(!spec.can_exit_each_fill(0, 99., 99.99));
    assert!(!spec.can_exit_each_fill(0, 99., f64::NAN));
    assert!(spec.can_exit_each_fill(0, 99., 100.));
}

#[test]
fn trial_normal_signal_sizes_on_the_grid_and_cancels_over_cap_reprice() {
    let x = fixture();
    x.bound_trial(T + 1000, 45.).unwrap();
    x.budget_residuals(true).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    let qty = a.sizing.base_atoms as f64 / ATOMS as f64;
    assert_eq!((a.key.venue, qty), (0, 0.4));
    assert!(qty * a.price < 45. && (qty + 0.1) * a.price > 45.);
    assert!(x.pop().is_none());
    let id = a.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let mut books = book(T + 1);
    for q in books.iter_mut().flatten() {
        q.top.bid += 13.;
        q.top.ask += 13.;
        q.buy += 13.;
        q.sell += 13.;
    }
    assert!(books[0].unwrap().top.bid * qty > 45.);
    s.handle_quotes(T + 1, books);
    let cancel = x.pop().unwrap();
    assert_eq!(
        (cancel.key.action, cancel.key.order),
        (Action::Cancel, a.key.order)
    );
    assert_ne!(cancel.key.reasons & Reason::RiskStop.bit(), 0);
    assert!(x.pop().is_none());
}

#[test]
fn flat_audit_cannot_clear_the_ws_open_lock_or_an_explicit_stop() {
    let x = fixture();
    let mut f = fixture_frame();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    x.bound_trial(T + 200, 15.).unwrap();
    x.budget_residuals(true).unwrap();
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    let id = a.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    x.account_risk(1, &BasicAccountRiskMsg::ratio_only(1, 1.9))
        .unwrap();
    assert!(!x.locked() && x.open_lock().blocked());
    assert!(!x.refresh_flat_trial(T + 1, f));
    s.handle_period_clock(T + 1);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.key.action, Action::Cancel);
    assert!(x.has_working());
    s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
    assert!(!x.has_working());
    s.handle_quotes(T + 2, book(T + 2));
    assert!(x.pop().is_none());
    f.ts_us = T + 3;
    for a in &mut f.accounts {
        a.ts_us = f.ts_us;
        a.reconciled_us = f.ts_us;
    }
    // 合成风险快照含在用 MM，不能直接充当已核验空仓。
    assert!(!x.refresh_flat_trial(T + 3, f));
    for a in &mut f.accounts {
        a.maintenance = 0.;
        a.zero_mm_verified = true;
    }
    f.transfer_pending = true;
    assert!(!x.refresh_flat_trial(T + 3, f));
    f.transfer_pending = false;
    assert!(x.refresh_flat_trial(T + 3, f));
    assert!(!x.locked() && x.open_lock().blocked());
    s.handle_quotes(T + 3, book(T + 3));
    assert!(x.pop().is_none());
    x.stop();
    assert!(!x.refresh_flat_trial(T + 4, f));
    s.handle_quotes(T + 4, book(T + 4));
    assert!(x.locked() && x.pop().is_none());
}

#[test]
fn trial_cancel_fill_waits_for_hedge_terminal_and_protects_only_real_quantity() {
    let x = fixture();
    x.bound_trial(T + 40, 15.).unwrap();
    x.budget_residuals(true).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    let id = a.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let mut q = book(T + 1);
    q[0].as_mut().unwrap().buy = 99.98;
    s.handle_quotes(T + 1, q);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    let filled = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, filled, OrderStatus::Filled));
    let h = x.pop().unwrap();
    let hid = h.key.order as i64;
    assert_eq!(
        (h.key.role, h.key.venue, h.remaining),
        (Role::Hedge, 2, a.remaining)
    );
    s.apply_order_update(&update(&x, hid, 0., OrderStatus::New));
    s.handle_period_clock(T + 40);
    let c = x.pop().unwrap();
    assert_eq!((c.key.action, c.key.order), (Action::Cancel, h.key.order));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, hid, 0., OrderStatus::Canceled));
    let ioc = x.pop().unwrap();
    assert_eq!(
        (ioc.key.role, ioc.key.venue, ioc.remaining),
        (Role::Protect, 0, a.remaining)
    );
    assert!(ioc.sizing.reduce_only);
    let rid = ioc.key.order as i64;
    s.apply_order_update(&update(&x, rid, filled, OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([0; 3]));
    assert!(x.gross() == 0. && x.pop().is_none() && !x.has_working() && !x.needs_reconciliation());
}

fn small_lots(rx_step: i64, rx_min: f64, local_min: f64) -> (FairPortfolio, FairCrossStrategy) {
    let mut p: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    let a = &mut p.assets[0];
    a.base_atoms_per_lot = 1_000_000;
    for (v, c) in a.contracts.iter_mut().enumerate() {
        c.native_atoms_per_lot = 1_000_000;
        c.native_step_atoms = c.native_atoms_per_lot * if v == BINANCE { rx_step } else { 1 };
        c.min_notional = if v == BINANCE { rx_min } else { local_min };
    }
    let x = fixture_plan(p);
    x.bound_trial(T + 50_000, TRIAL_MAX_ENTRY).unwrap();
    x.budget_residuals(true).unwrap();
    assert!(x.budget_residuals(false).is_err());
    let s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    (x, s)
}

fn first_small(x: &FairPortfolio, s: &mut FairCrossStrategy) -> i64 {
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    assert_eq!(
        (a.key.venue, a.key.role, a.key.source, a.key.side),
        (0, Role::Entry, 3, 1)
    );
    assert!(s.prepare_intent(&a).is_ok());
    assert!(x.pop().is_none());
    a.key.order as i64
}

#[test]
fn residual_keeps_valid_maker_counts_only_cumulative_and_hedges_at_minimum() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    let id = first_small(&x, &mut s);
    let p = update(&x, id, 0.02, OrderStatus::PartiallyFilled);
    for _ in 0..2 {
        s.apply_order_update(&p);
    }
    s.handle_period_clock(T + 2);
    s.handle_quotes(T + 3, book(T + 3));
    assert_eq!((x.positions(0), x.fill_seq()), (Some([2, 0, 0]), 1));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0.04, OrderStatus::PartiallyFilled));
    assert!(x.pop().is_none());
    assert!((4.0..4.01).contains(&x.residual_stats().peak_waiting));
    s.apply_order_update(&update(&x, id, 0.05, OrderStatus::PartiallyFilled));
    let cancel = x.pop().unwrap();
    let h = x.pop().unwrap();
    assert_eq!(
        (cancel.key.action, cancel.key.order),
        (Action::Cancel, id as u64)
    );
    assert_eq!(
        (h.key.venue, h.key.side, h.key.role, h.remaining),
        (2, -1, Role::Hedge, 5)
    );
    assert!(s.prepare_intent(&h).is_ok() && x.pop().is_none());
    // 在途继续成交只改变真实净仓，不重复发出已预留的对冲。
    s.apply_order_update(&update(&x, id, 0.08, OrderStatus::Canceled));
    let hid = h.key.order as i64;
    s.apply_order_update(&update(&x, hid, 0.03, OrderStatus::PartiallyFilled));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, hid, 0.05, OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([8, 0, -5]));
    assert!(x.pop().is_none());
}

#[test]
fn residual_cancels_bad_signal_then_reuses_only_remaining_budget_with_fresh_signal() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    let id = first_small(&x, &mut s);
    s.apply_order_update(&update(&x, id, 0.01, OrderStatus::PartiallyFilled));
    let mut bad = book(T + 1);
    bad[0].as_mut().unwrap().buy = 99.;
    s.handle_quotes(T + 1, bad);
    let a = x.pop().unwrap();
    assert_eq!(a.key.action, Action::Cancel);
    assert_ne!(a.key.reasons & Reason::FairReversed.bit(), 0);
    s.handle_quotes(T + 2, book(T + 2));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0.03, OrderStatus::Canceled));
    s.handle_period_clock(T + 3);
    assert!(x.pop().is_none());
    let mut wrong = book(T + 4);
    wrong[0] = None;
    s.handle_quotes(T + 4, wrong);
    assert!(x.pop().is_none());
    let mut opposite = book(T + 5);
    opposite[0].as_mut().unwrap().top.bid = 100.03;
    opposite[0].as_mut().unwrap().top.ask = 100.05;
    s.handle_quotes(T + 5, opposite);
    assert!(x.pop().is_none());
    s.handle_quotes(T + 6, book(T + 6));
    let a = x.pop().unwrap();
    assert_eq!((a.key.venue, a.key.side, a.key.role), (0, 1, Role::Entry));
    assert_eq!(
        (a.sizing.committed_lots, a.sizing.portfolio_net_lots),
        (3, 3)
    );
    assert!(3. * 1.01 + a.price * f64::from(a.remaining) * 0.01 <= 45.);
    assert_eq!(x.residual_stats().carry_orders, [1, 0]);
    s.apply_order_update(&update(&x, a.key.order as i64, 0.02, OrderStatus::Canceled));
    let h = x.pop().unwrap();
    assert_eq!((h.key.venue, h.key.role, h.remaining), (2, Role::Hedge, 5));
    assert!(x.pop().is_none());
}

#[test]
fn residual_budget_blocks_large_unhedgeable_steps_before_entry() {
    let (x, mut s) = small_lots(10, 5., 0.);
    s.handle_quotes(T, book(T));
    assert!(x.pop().is_none());
    assert_eq!(x.residual_stats().rejected_checks, [1, 1]);
    assert_eq!(x.gross(), 0.);
}

#[test]
fn residual_mixed_steps_floor_then_unwind_unequal_legs_without_flipping() {
    let (x, mut s) = small_lots(2, 4., 0.);
    let id = first_small(&x, &mut s);
    s.apply_order_update(&update(&x, id, 0.07, OrderStatus::Canceled));
    let h = x.pop().unwrap();
    assert_eq!((h.key.venue, h.remaining), (2, 6));
    s.apply_order_update(&update(&x, h.key.order as i64, 0.06, OrderStatus::Filled));
    assert_eq!(x.positions(0), Some([7, 0, -6]));
    assert!(x.pop().is_none());
    s.handle_period_clock(T + 50_000);
    for (v, qty, side) in [(0, 7, -1), (2, 6, 1)] {
        let reduce = x.pop().unwrap();
        assert_eq!(
            (
                reduce.key.venue,
                reduce.key.role,
                reduce.remaining,
                reduce.key.side
            ),
            (v, Role::Protect, qty, side)
        );
        assert!(
            reduce.sizing.reduce_only && s.prepare_intent(&reduce).is_ok() && x.pop().is_none()
        );
        s.apply_order_update(&update(
            &x,
            reduce.key.order as i64,
            f64::from(qty) / 100.,
            OrderStatus::Filled,
        ));
    }
    assert!(x.gross() == 0. && x.pop().is_none() && !x.needs_reconciliation());
}

#[test]
fn residual_drain_allows_only_legal_local_reduce_and_does_not_invent_exit() {
    for min in [0., 4.9] {
        let (x, mut s) = small_lots(1, 5., min);
        let id = first_small(&x, &mut s);
        s.apply_order_update(&update(&x, id, 0.01, OrderStatus::Canceled));
        assert!(x.pop().is_none());
        s.handle_period_clock(T + 50_000);
        if min == 0. {
            let ioc = x.pop().unwrap();
            assert_eq!(
                (ioc.key.venue, ioc.key.side, ioc.remaining, ioc.key.role),
                (0, -1, 1, Role::Protect)
            );
            assert!(ioc.sizing.reduce_only);
            s.apply_order_update(&update(&x, ioc.key.order as i64, 0.01, OrderStatus::Filled));
            assert_eq!(x.gross(), 0.);
        } else {
            assert!(x.locked() && x.gross() > 0.);
            assert_eq!(x.positions(0), Some([1, 0, 0]));
        }
        assert!(x.pop().is_none());
    }
}

#[test]
fn residual_partial_hedge_can_resume_after_terminal_only() {
    let (x, mut s) = small_lots(1, 5., 0.);
    let id = first_small(&x, &mut s);
    s.apply_order_update(&update(&x, id, 0.15, OrderStatus::Canceled));
    let h = x.pop().unwrap();
    let hid = h.key.order as i64;
    s.apply_order_update(&update(&x, hid, 0.05, OrderStatus::PartiallyFilled));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, hid, 0.05, OrderStatus::Canceled));
    let rest = x.pop().unwrap();
    assert_eq!(
        (rest.key.venue, rest.key.side, rest.key.role, rest.remaining),
        (2, -1, Role::Hedge, 10)
    );
    assert!(x.pop().is_none());
}

#[test]
fn residual_jump_cancels_before_local_protection_and_does_not_count_unconfirmed() {
    let (x, mut s) = small_lots(1, 5., 0.);
    let id = first_small(&x, &mut s);
    s.apply_order_update(&update(&x, id, 0.04, OrderStatus::PartiallyFilled));
    assert!(x.pop().is_none());
    let mut moved = book(T + 1);
    moved[0].as_mut().unwrap().top.ask = 130.;
    s.handle_quotes(T + 1, moved);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.key.action, Action::Cancel);
    assert_eq!(
        cancel.hedge_review.unwrap().trigger,
        HedgeTrigger::ResidualBudget
    );
    assert!(x.pop().is_none() && x.residual_stats().over_budget_checks > 0);
    s.apply_order_update(&update(&x, id, 0.04, OrderStatus::Canceled));
    let ioc = x.pop().unwrap();
    assert_eq!(
        (ioc.key.venue, ioc.remaining, ioc.key.role),
        (0, 4, Role::Protect)
    );
    assert!(ioc.sizing.reduce_only && x.pop().is_none());
}

#[test]
fn residual_partial_sell_on_gate_uses_rx_bid_and_buy_hedge() {
    let (x, mut s) = small_lots(1, 5., 0.);
    let mut quotes = book(T);
    quotes[0] = None;
    let gate = quotes[1].as_mut().unwrap();
    gate.top.bid = 100.03;
    gate.top.ask = 100.05;
    gate.sell = 100.;
    gate.buy = 100.;
    s.handle_quotes(T, quotes);
    let entry = x.pop().unwrap();
    assert_eq!((entry.key.venue, entry.key.side), (1, -1));
    let id = entry.key.order as i64;
    s.apply_order_update(&update(&x, id, 0.04, OrderStatus::PartiallyFilled));
    assert!(x.pop().is_none());
    s.apply_order_update(&update(&x, id, 0.05, OrderStatus::Canceled));
    let h = x.pop().unwrap();
    assert_eq!(
        (h.key.venue, h.key.side, h.key.role, h.remaining),
        (2, 1, Role::Hedge, 5)
    );
    assert_eq!(h.price, 100.);
}

#[test]
fn late_bitget_cancel_missing_requires_prior_cancel_and_matching_fill_or_cancel_terminal() {
    use crate::pre_trade::trade_eng_channel::decode_trade_response;
    use order_common::TradeRequestType as K;
    use symbol_utils::Exchange;
    let (x, mut s) = small_lots(1, 5., 4.9);
    let id = first_small(&x, &mut s);
    let packet = |kind: K, code: i32, ex_id: i64| {
        let mut data = [0; 64];
        data[..4].copy_from_slice(&(kind as u32).to_le_bytes());
        data[4..12].copy_from_slice(&id.to_le_bytes());
        data[12..16].copy_from_slice(&(Exchange::Bitget as u32).to_le_bytes());
        data[16..18].copy_from_slice(&200_u16.to_le_bytes());
        data[18..22].copy_from_slice(&code.to_le_bytes());
        data[22..30].copy_from_slice(&ex_id.to_le_bytes());
        decode_trade_response(&data, false)
    };
    let late = packet(K::BitgetCancelUMOrder, 25204, 101);
    assert!(!x.confirmed_cancel_race(0, &late));
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let mut bad = book(T + 1);
    bad[0].as_mut().unwrap().buy = 99.;
    s.handle_quotes(T + 1, bad);
    assert_eq!(x.pop().unwrap().key.action, Action::Cancel);
    assert!(!x.confirmed_cancel_race(0, &late));
    let qty = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    assert!(x.confirmed_cancel_race(0, &late));
    assert!(!x.confirmed_cancel_race(1, &late));
    assert!(!x.confirmed_cancel_race(0, &packet(K::BitgetNewUMOrder, 25204, 101)));
    assert!(!x.confirmed_cancel_race(0, &packet(K::BitgetCancelUMOrder, 25204, 102)));
    assert!(!x.confirmed_cancel_race(0, &packet(K::BitgetCancelUMOrder, 25205, 101)));
    assert_eq!(x.fill_seq(), 1);
    assert_eq!(x.pop().unwrap().key.role, Role::Hedge);
    assert!(x.pop().is_none());
    let (y, mut other) = small_lots(1, 5., 4.9);
    let oid = first_small(&y, &mut other);
    assert_eq!(id, oid);
    other.apply_order_update(&update(&y, oid, qty, OrderStatus::Filled));
    assert!(!y.confirmed_cancel_race(0, &late));
    for terminal in [OrderStatus::Canceled, OrderStatus::Expired] {
        let (z, mut s) = small_lots(1, 5., 4.9);
        assert_eq!(first_small(&z, &mut s), id);
        s.apply_order_update(&update(&z, id, 0., OrderStatus::New));
        s.handle_quotes(T + 1, bad);
        assert_eq!(z.pop().unwrap().key.action, Action::Cancel);
        s.apply_order_update(&update(&z, id, 0., terminal));
        assert_eq!(
            z.confirmed_cancel_race(0, &late),
            terminal == OrderStatus::Canceled
        );
        assert_eq!(z.fill_seq(), 0);
        assert!(z.pop().is_none() && !z.has_working() && z.gross() == 0.);
    }
}

fn finish_fill(x: &FairPortfolio, s: &mut FairCrossStrategy, order: Intent) {
    let id = order.key.order as i64;
    assert!(s.prepare_intent(&order).is_ok());
    let qty = x.order(id).unwrap().quantity;
    let r = update(x, id, qty, OrderStatus::Filled);
    s.apply_order_update(&r);
    let n = x.fill_seq();
    s.apply_order_update(&r);
    assert_eq!(x.fill_seq(), n);
}

#[test]
fn rx_late_unknown_cancel_needs_same_order_and_explicit_terminal() {
    use crate::pre_trade::trade_eng_channel::decode_trade_response;
    use order_common::{trade_error_code::ACTION_RESULT_UNKNOWN as UNKNOWN, TradeRequestType as K};
    use symbol_utils::Exchange;

    // RX 顺序为 NEW、发撤、成交累计满额、FILLED、撤回结果未知。中间的累计满额不算终态。
    for status in [
        OrderStatus::Filled,
        OrderStatus::Canceled,
        OrderStatus::Expired,
    ] {
        let (x, mut s) = small_lots(1, 5., 4.9);
        s.handle_quotes(T, book(T));
        finish_fill(&x, &mut s, x.pop().unwrap());
        let hedge = x.pop().unwrap();
        let id = hedge.key.order as i64;
        assert_eq!(
            (hedge.key.venue as usize, hedge.key.role),
            (BINANCE, Role::Hedge)
        );
        s.prepare_intent(&hedge).unwrap();
        let packet = |kind: K, code: i32, client: i64, ex_id: i64| {
            let mut data = [0; 64];
            data[..4].copy_from_slice(&(kind as u32).to_le_bytes());
            data[4..12].copy_from_slice(&client.to_le_bytes());
            data[12..16].copy_from_slice(&(Exchange::Binance as u32).to_le_bytes());
            data[16..18].copy_from_slice(&503_u16.to_le_bytes());
            data[18..22].copy_from_slice(&code.to_le_bytes());
            data[22..30].copy_from_slice(&ex_id.to_le_bytes());
            decode_trade_response(&data, false)
        };
        let late = packet(K::BinanceCancelUMOrder, UNKNOWN, id, 0);
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        let mut q = book(T + 1);
        q[BINANCE].as_mut().unwrap().sell = 99.90;
        s.handle_quotes(T + 1, q);
        let cancel = x.pop().expect("cancel RX maker");
        assert_eq!(
            (cancel.key.action, cancel.key.order),
            (Action::Cancel, hedge.key.order)
        );
        s.prepare_intent(&cancel).unwrap();
        assert!(!x.confirmed_cancel_race(BINANCE, &late));
        let qty = if status == OrderStatus::Filled {
            let qty = x.order(id).unwrap().quantity;
            s.apply_order_update(&update(&x, id, qty, OrderStatus::PartiallyFilled));
            assert!(!x.confirmed_cancel_race(BINANCE, &late));
            assert!(x.has_working() && x.needs_reconciliation());
            qty
        } else {
            0.
        };
        s.apply_order_update(&update(&x, id, qty, status));
        assert_eq!(
            x.confirmed_cancel_race(BINANCE, &late),
            status != OrderStatus::Expired
        );
        for code in [401018, 401019, 401116, 401117] {
            assert_eq!(
                x.confirmed_cancel_race(BINANCE, &packet(K::BinanceCancelUMOrder, code, id, 101)),
                status != OrderStatus::Expired
            );
        }
        assert!(!x.confirmed_cancel_race(0, &late));
        for r in [
            packet(K::BinanceCancelUMOrder, 401009, id, 101),
            packet(K::BinanceCancelUMOrder, 401052, id, 101),
            packet(K::BinanceCancelUMOrder, 2004, id, 101),
            packet(K::BinanceCancelUMOrder, UNKNOWN, id + 1, 101),
            packet(K::BinanceCancelUMOrder, UNKNOWN, id, 102),
            packet(K::BinanceCancelUMOrder, -2011, id, 101),
            packet(K::BinanceNewUMOrder, UNKNOWN, id, 101),
            packet(K::BinanceModifyUMOrder, UNKNOWN, id, 101),
        ] {
            assert!(!x.confirmed_cancel_race(BINANCE, &r));
        }
        if status == OrderStatus::Filled {
            assert_eq!(x.fill_seq(), 2);
            assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
            assert!(!x.needs_reconciliation() && !x.locked());
            assert!(x.pop().is_none());
        }
    }
}

#[test]
fn rx_execution_before_order_terminal_credits_once_and_waits_for_final_state() {
    for delay in [32, 10_001] {
        let (x, mut s) = small_lots(1, 5., 4.9);
        x.0.borrow_mut().ack_us = 10_000;
        s.handle_quotes(T, book(T));
        let a = x.pop().unwrap();
        finish_fill(&x, &mut s, a);
        let hedge = x.pop().unwrap();
        let id = hedge.key.order as i64;
        assert_eq!(hedge.key.venue as usize, BINANCE);
        s.prepare_intent(&hedge).unwrap();
        let q = x.order(id).unwrap().quantity;
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        let fill = update(&x, id, q, OrderStatus::PartiallyFilled);
        s.apply_order_update(&fill);
        assert_eq!(x.fill_seq(), 2);
        assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
        assert!(x.has_working() && x.needs_reconciliation());
        assert!(s.take_due_query().unwrap().is_none());
        s.apply_order_update(&fill);
        assert!(x.advance(T + delay));
        s.handle_period_clock(T + delay);
        assert!(x.pop().is_none());
        assert_eq!(s.take_due_query().unwrap().is_some(), delay > 10_000);
        let done = update(&x, id, q, OrderStatus::Filled);
        s.apply_order_update(&done);
        s.apply_order_update(&done);
        assert_eq!(x.fill_seq(), 2);
        assert!(!x.has_working() && !x.needs_reconciliation() && !x.locked());
        assert!(x.pop().is_none());
        x.stop();
        s.handle_quotes(T + delay + 1, book(T + delay + 1));
        let exit = x.pop().unwrap();
        assert_eq!(exit.pair.action, PairAction::EmergencyReduce);
        assert!(exit.sizing.reduce_only);
    }
}

#[test]
fn satellite_partial_with_full_quantity_is_still_an_error() {
    let (x, mut s, id, _) = start();
    let q = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, q, OrderStatus::PartiallyFilled));
    assert!(x.needs_reconciliation() && x.locked());
    assert_eq!(x.fill_seq(), 0);
}

#[test]
fn maker_pair_cycle_for_both_satellites_and_both_directions() {
    for v in 0..2 {
        for side in [-1, 1] {
            let (x, mut s) = small_lots(1, 5., 4.9);
            let quotes = |at, dir| {
                let mut q = book(at);
                q[1 - v] = None;
                let local = q[v].as_mut().unwrap();
                local.top.bid = if dir == 1 { 99.94 } else { 100.06 };
                local.top.ask = local.top.bid + 0.02;
                local.sell = 100.;
                local.buy = 100.;
                q
            };
            s.handle_quotes(T, quotes(T, side));
            let buy = x.pop().unwrap();
            assert_eq!(
                (buy.pair.action, buy.key.side, buy.key.venue as usize),
                (PairAction::Build, side, v)
            );
            // 本所反向 Maker 报价更好，开仓成交后仍须在 RX 建立对腿。
            let mut q = quotes(T + 1, side);
            q[v].as_mut().unwrap().sell = 98.;
            q[v].as_mut().unwrap().buy = 102.;
            s.handle_quotes(T + 1, q);
            finish_fill(&x, &mut s, buy);
            let hedge = x.pop().unwrap();
            assert_eq!(
                (hedge.key.venue, hedge.key.side, hedge.pair.action),
                (2, -side, PairAction::HedgeOpen)
            );
            assert!(!hedge.sizing.reduce_only);
            finish_fill(&x, &mut s, hedge);
            let a = x.position_atoms(0).unwrap();
            assert!(a[v] != 0 && a[v] == -a[2] && a[1 - v] == 0);
            assert!(x.pop().is_none());
            s.handle_quotes(T + 2, quotes(T + 2, -side));
            let sale = x.pop().unwrap();
            assert_eq!(
                (sale.key.venue as usize, sale.key.side, sale.pair.action),
                (v, -side, PairAction::Unwind)
            );
            assert!(sale.sizing.reduce_only && sale.sizing.anchor_reduce_only);
            finish_fill(&x, &mut s, sale);
            let last = x.pop().unwrap();
            assert_eq!(
                (last.key.venue, last.key.side, last.pair.action),
                (2, side, PairAction::HedgeClose)
            );
            assert!(last.sizing.reduce_only);
            finish_fill(&x, &mut s, last);
            assert_eq!(x.position_atoms(0), Some([0; 3]));
            assert!(
                x.gross() == 0.
                    && !x.has_working()
                    && !x.needs_reconciliation()
                    && x.pop().is_none()
            );
        }
    }
}

#[test]
fn both_funding_clocks_determine_the_net_cost_without_forcing_exit() {
    use fair_cross::sizing::Funding;
    for (settlement, expected) in [(T + 1, 1.), (T + 100_000, 10.)] {
        let mut p: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        p.assets[0].contracts[0].funding = Some(Funding {
            next_us: T + 1,
            rate_bp: 10.,
        });
        p.assets[0].contracts[BINANCE].funding = Some(Funding {
            next_us: settlement,
            rate_bp: 9.,
        });
        let x = fixture_plan(p);
        x.bound_trial(T + 50_000, TRIAL_MAX_ENTRY).unwrap();
        let q = book(T);
        for side in [-1, 1] {
            let (_, pair) =
                x.0.borrow()
                    .pair_test(0, 0, side, q[0].unwrap(), q[BINANCE].unwrap(), 0);
            assert_eq!(pair.funding_cost_bp, f64::from(side) * expected);
        }
        assert!(!x.locked() && !x.open_lock().blocked() && x.pop().is_none());
    }
}

#[test]
fn live_build_withdraws_when_the_revised_inventory_budget_cannot_hold_its_remainder() {
    // 同一笔已配库存占 10 格。压力扣减令总容量由 20 降到 14 或 10，盘口不动。
    for (stress, capacity) in [([100.; 3], 14), ([165., 165., 170.], 10)] {
        let mut p: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        p.assets[0].initial_positions = [5, 0, -5];
        let x = fixture_plan(p);
        let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
        let mut q = book(T);
        q[1] = None;
        s.handle_quotes(T, q);
        let a = x.pop().unwrap();
        assert_eq!(
            (a.pair.action, a.pair.utilization),
            (PairAction::Build, 0.5)
        );
        assert!((a.pair.required_bp - 1.15).abs() < 1e-9);
        assert_eq!((a.remaining, a.pair.signal_cap), (10, 10));
        s.apply_order_update(&update(&x, a.key.order as i64, 0., OrderStatus::New));
        assert!(x.pop().is_none());

        let mut f = fixture_frame();
        f.ts_us = T + 2;
        for (account, debit) in f.accounts.iter_mut().zip(stress) {
            account.ts_us = f.ts_us;
            account.reconciled_us = f.ts_us;
            account.stress = debit;
        }
        assert!(x.reconcile(f.ts_us, f));
        s.handle_period_clock(T + 2);
        let cancel = x
            .pop()
            .expect("inventory budget no longer covers the live build");
        assert_eq!(
            (cancel.key.action, cancel.key.order),
            (Action::Cancel, a.key.order)
        );
        assert_eq!((cancel.pair.capacity, cancel.pair.occupied), (capacity, 10));
        assert_eq!(cancel.pair.signal_cap, capacity - 10);
        assert_eq!(cancel.sizing.lots, a.remaining);
        assert_eq!(cancel.key.reasons, Reason::RiskStop.bit());
        assert!(x.pop().is_none());
    }
}

#[test]
fn signal_cap_uses_occupied_inventory_and_only_upcoming_funding() {
    use fair_cross::sizing::Funding;
    let decision = |pos, side, at, rate| {
        let mut p: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        p.assets[0].initial_positions = [pos, 0, -pos];
        p.assets[0].contracts[0].funding = Some(Funding {
            next_us: at,
            rate_bp: rate,
        });
        let x = fixture_plan(p);
        let mut q = book(T)[0].unwrap();
        q.top.bid = 99.99;
        q.top.ask = 99.995;
        let pair =
            x.0.borrow()
                .pair_test(0, 0, side, q, book(T)[2].unwrap(), 0)
                .1;
        pair
    };
    let empty = decision(0, 1, T + 1, 0.);
    assert!(empty.signal_cap > 0 && empty.signal_cap < empty.capacity);
    let half = decision(5, 1, T + 1, 0.);
    assert_eq!(half.utilization, 0.5);
    assert!(half.signal_cap < empty.signal_cap && half.required_bp > empty.required_bp);
    assert_eq!(decision(10, 1, T + 1, 0.).signal_cap, 0);
    assert!(decision(5, -1, T + 1, 0.).required_bp < empty.required_bp);
    assert_eq!(decision(0, 1, T + 1, 3.).signal_cap, 0);
    assert_eq!(
        decision(0, 1, T + 1_000_000_000, 3.).signal_cap,
        empty.signal_cap
    );
    assert_eq!(decision(0, 1, T, 0.).signal_cap, 0);
    assert_eq!(decision(0, 1, T + 1, -4.).signal_cap, empty.signal_cap);
}

#[test]
fn paired_audit_requires_exact_units_and_no_working_orders() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    s.handle_quotes(T, book(T));
    let a = x.pop().unwrap();
    finish_fill(&x, &mut s, a);
    let b = x.pop().unwrap();
    finish_fill(&x, &mut s, b);
    let atoms = x.position_atoms(0).unwrap();
    let mut f = fixture_frame();
    f.ts_us = T + 1;
    f.fill_seq = x.fill_seq();
    for (j, a) in f.accounts.iter_mut().enumerate() {
        a.ts_us = T + 1;
        a.reconciled_us = T + 1;
        a.maintenance = if j == 1 { 0. } else { 1. };
        a.zero_mm_verified = j == 1;
        if j == 2 {
            a.native = fair_cross::sizing::Native::BinanceRXPM { uni_mmr: 300. };
        }
    }
    assert!(!x.refresh_pair_trial(T + 1, 0, [0; 3], f));
    assert!(!x.refresh_pair_trial(T + 1, 0, [atoms[0] - 1, 0, atoms[2] + 1], f));
    assert!(x.refresh_pair_trial(T + 1, 0, atoms, f));
    assert_eq!(x.position_atoms(0), Some(atoms));
}

#[test]
fn no_rest_clock_on_entry_rx_hedge_or_paired_inventory() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    plan.assets[0].valid_until_us = T + 901_000_000;
    plan.limits.reconcile_ttl_us = 0;
    let x = FairPortfolio::new(plan, 9001, 1, 100_000).unwrap();
    x.bound_trial(T + 900_000_000, TRIAL_MAX_ENTRY).unwrap();
    x.budget_residuals(true).unwrap();
    let mut f = fixture_frame();
    f.valid_until_us = None;
    for a in &mut f.accounts {
        a.maintenance = 0.;
        a.zero_mm_verified = true;
    }
    assert!(x.refresh_flat_trial(T, f));
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    for dt in [30_000_001, 45_000_001, 60_000_001, 300_000_000] {
        s.handle_quotes(T + dt, book(T + dt));
        if dt == 30_000_001 {
            let entry = x.pop().unwrap();
            assert_eq!(entry.pair.action, PairAction::Build);
            assert!(!entry.pair.open_lock.blocked());
            finish_fill(&x, &mut s, entry);
            let rx = x.pop().unwrap();
            assert_eq!(rx.key.role, Role::Hedge);
            assert_eq!(rx.hedge_review.unwrap().trigger, HedgeTrigger::Passive);
            finish_fill(&x, &mut s, rx);
        }
        assert!(x.pop().is_none() && !x.locked());
        let a = x.position_atoms(0).unwrap();
        assert_ne!(a[BINANCE], 0);
        assert_eq!(a.iter().sum::<i64>(), 0);
    }
}

#[test]
fn account_risk_is_scoped_hysteretic_and_never_recovers_on_an_old_event() {
    let x = fixture();
    let ratio = |v, t, r| x.account_risk(v, &BasicAccountRiskMsg::ratio_only(t, r));
    assert!(ratio(0, 1, 2.).is_none());
    assert_eq!(ratio(0, 2, 1.99).unwrap().locks.unimmr, 1);
    assert!(ratio(0, 1, 3.).is_none());
    assert!(ratio(0, 2, 3.).is_none());
    assert!(ratio(0, 3, 2.2).is_none());
    assert_eq!(ratio(1, 4, 1.8).unwrap().locks.unimmr, 3);
    assert_eq!(ratio(0, 4, 2.201).unwrap().locks.unimmr, 2);
    assert_eq!(ratio(2, 1, 0.).unwrap().locks.unknown, 4);
    assert!(!ratio(2, 2, 2.3).unwrap().liquidation_risk);
    assert!(x.open_lock().blocked() && !x.locked());
    assert!(!ratio(1, 5, 3.).unwrap().locks.blocked());
    assert!(ratio(1, 5, 1.9).unwrap().locks.blocked());
    assert!(ratio(3, 6, 1.0).is_none());
    assert!(ratio(1, 7, f64::NAN).is_some());
    assert!(ratio(1, 8, 2.1).unwrap().locks.blocked());
}

#[test]
fn zero_mm_unknown_data_and_hard_margin_have_separate_meanings() {
    let x = fixture();
    let mut m = BasicAccountRiskMsg::create(1, 100., 100., 0., 0., 0., 0., 0.);
    m.available_margin_usd = 100.;
    assert!(x.account_risk(1, &m).is_none());
    assert!(!x.account_risk(BINANCE, &m).unwrap().liquidation_risk);
    m.timestamp += 1;
    m.margin_ratio = 3.;
    m.available_margin_usd = 0.;
    let c = x.account_risk(BINANCE, &m).unwrap();
    assert!(!c.liquidation_risk && c.locks.no_margin == 4 && c.locks.unknown == 0);
    assert!(x
        .account_risk(BINANCE, &BasicAccountRiskMsg::ratio_only(3, 4.))
        .is_none());
    assert!(x.open_lock().blocked());
    m.timestamp = 4;
    m.available_margin_usd = 10.;
    assert!(!x.account_risk(BINANCE, &m).unwrap().locks.blocked());
    m.timestamp += 1;
    m.maintenance_margin_usd = 90.;
    m.margin_ratio = 1.06;
    assert!(!x.account_risk(BINANCE, &m).unwrap().liquidation_risk);
    m.timestamp += 1;
    m.margin_ratio = TRIAL_LIQUIDATION_LINE;
    assert!(x.account_risk(BINANCE, &m).unwrap().liquidation_risk);
}

#[test]
fn open_lock_cancels_build_and_permits_reserved_hedge_on_cancel_race() {
    for filled in [false, true] {
        let (x, mut s) = small_lots(1, 5., 4.9);
        let id = first_small(&x, &mut s);
        let qty = x.order(id).unwrap().quantity;
        s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
        x.account_risk(1, &BasicAccountRiskMsg::ratio_only(1, 1.9))
            .unwrap();
        s.handle_period_clock(T + 2);
        let cancel = x.pop().unwrap();
        assert_eq!(
            (cancel.key.action, cancel.key.order),
            (Action::Cancel, id as u64)
        );
        assert_eq!(cancel.pair.open_lock.unimmr, 2);
        assert_eq!(cancel.pair.signal_cap, 0);
        assert_ne!(cancel.key.reasons & Reason::RiskStop.bit(), 0);
        if filled {
            s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
            let rx = x.pop().unwrap();
            assert_eq!(
                (rx.key.venue, rx.key.role, rx.pair.action),
                (2, Role::Hedge, PairAction::HedgeOpen)
            );
            assert_eq!(rx.hedge_review.unwrap().trigger, HedgeTrigger::Passive);
            finish_fill(&x, &mut s, rx);
            assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
        } else {
            s.apply_order_update(&update(&x, id, 0., OrderStatus::Canceled));
            s.handle_quotes(T + 3, book(T + 3));
            assert!(x.pop().is_none() && !x.locked());
            x.account_risk(1, &BasicAccountRiskMsg::ratio_only(2, 2.3))
                .unwrap();
            s.handle_quotes(T + 4, book(T + 4));
            assert_eq!(x.pop().unwrap().pair.action, PairAction::Build);
        }
    }
}

#[test]
fn rx_without_margin_cannot_submit_a_new_open_hedge_until_recovery() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    let id = first_small(&x, &mut s);
    let qty = x.order(id).unwrap().quantity;
    let mut m = BasicAccountRiskMsg::ratio_only(1, 1.9);
    m.available_margin_usd = 0.;
    x.account_risk(BINANCE, &m).unwrap();
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    s.handle_quotes(T + 2, book(T + 2));
    assert!(x.pop().is_none() && x.position_atoms(0).unwrap()[0] > 0);
    m.timestamp += 1;
    m.available_margin_usd = 100.;
    x.account_risk(BINANCE, &m).unwrap();
    assert!(x.open_lock().blocked());
    s.handle_period_clock(T + 3);
    let rx = x.pop().unwrap();
    assert_eq!((rx.key.role, rx.key.venue), (Role::Hedge, 2));
    assert!(!rx.sizing.reduce_only);
    finish_fill(&x, &mut s, rx);
    assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
}

#[test]
fn open_lock_keeps_the_original_satellite_reduce_only_path() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    s.handle_quotes(T, book(T));
    finish_fill(&x, &mut s, x.pop().unwrap());
    finish_fill(&x, &mut s, x.pop().unwrap());
    let mut m = BasicAccountRiskMsg::ratio_only(1, 1.9);
    m.available_margin_usd = 0.;
    x.account_risk(BINANCE, &m).unwrap();
    s.handle_period_clock(T + 1);
    assert!(x.pop().is_none());
    let mut reverse = book(T + 1);
    let l = reverse[0].as_mut().unwrap();
    l.top.bid = 100.06;
    l.top.ask = 100.08;
    s.handle_quotes(T + 1, reverse);
    let close = x.pop().unwrap();
    assert_eq!(
        (close.key.venue, close.pair.action),
        (0, PairAction::Unwind)
    );
    assert!(
        close.sizing.reduce_only
            && close.sizing.anchor_reduce_only
            && close.pair.open_lock.blocked()
    );
    finish_fill(&x, &mut s, close);
    let rx = x.pop().unwrap();
    assert_eq!((rx.key.venue, rx.pair.action), (2, PairAction::HedgeClose));
    assert!(rx.sizing.reduce_only);
    finish_fill(&x, &mut s, rx);
    assert_eq!(x.position_atoms(0), Some([0; 3]));
}

#[test]
fn a_lost_rx_book_does_not_send_an_ioc_to_the_satellite() {
    let (x, mut s) = small_lots(1, 5., 4.9);
    let id = first_small(&x, &mut s);
    let qty = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    let h = x.pop().unwrap();
    assert_eq!(h.key.role, Role::Hedge);
    s.apply_order_update(&update(&x, h.key.order as i64, 0., OrderStatus::New));
    let mut q = book(T + 2);
    q[BINANCE] = None;
    s.handle_quotes(T + 2, q);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.key.action, Action::Cancel);
    s.apply_order_update(&update(&x, h.key.order as i64, 0., OrderStatus::Canceled));
    assert!(x.pop().is_none());
    x.account_risk(0, &BasicAccountRiskMsg::ratio_only(1, 1.9))
        .unwrap();
    s.handle_quotes(T + 3, book(T + 3));
    let rx = x.pop().unwrap();
    assert_eq!((rx.key.venue, rx.pair.action), (2, PairAction::HedgeOpen));
    assert!(rx.pair.open_lock.blocked());
    finish_fill(&x, &mut s, rx);
    assert_eq!(x.position_atoms(0).unwrap().iter().sum::<i64>(), 0);
}

#[test]
fn queue_loss_needs_a_positive_basis_adjusted_edge_for_economic_ioc() {
    for enough in [true, false] {
        let (x, mut s) = small_lots(1, 5., 4.9);
        let id = first_small(&x, &mut s);
        let qty = x.order(id).unwrap().quantity;
        s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
        let h = x.pop().unwrap();
        assert_eq!(h.key.role, Role::Hedge);
        s.apply_order_update(&update(&x, h.key.order as i64, 0., OrderStatus::New));
        let mut q = book(T + 2);
        q[BINANCE] = None;
        s.handle_quotes(T + 2, q);
        let c = x.pop().unwrap();
        assert_eq!(c.key.action, Action::Cancel);
        s.apply_order_update(&update(&x, h.key.order as i64, 0., OrderStatus::Canceled));
        assert!(x.pop().is_none());
        let mut next = book(T + 4);
        if !enough {
            next[0].as_mut().unwrap().buy = 99.9;
        }
        s.handle_quotes(T + 4, next);
        let result = x.pop().unwrap();
        assert_eq!(result.key.venue, 2);
        let review = result.hedge_review.unwrap();
        assert_eq!(review.pair_edge_bp.unwrap() > review.buffer_bp, enough);
        assert_eq!(
            review.trigger,
            if enough {
                HedgeTrigger::PairEdge
            } else {
                HedgeTrigger::Passive
            }
        );
        assert_eq!(
            result.key.role,
            if enough { Role::Protect } else { Role::Hedge }
        );
    }
}

fn model_fixture() -> fair_cross::execution_models::Profile {
    let mut p: fair_cross::execution_models::Profile = serde_json::from_str(include_str!(
        "../../../scripts/fair_cross/execution-models.json"
    ))
    .unwrap();
    // 合成报价早于研究窗口。只用受控分布测试行为，不评价这些日期的收益。
    p.train_end = "2025-01-01".into();
    for m in [&mut p.bitget, &mut p.gate] {
        m.gmm.rates = [[[0.8, 0.1, 0.05]; 3]; 4];
        m.gmm.count = [500; 4];
        m.gmm.complete = [400; 4];
        m.gmm.days = [10; 4];
        m.gmm.net_bp = [[1.; 3]; 4];
        m.gmm.optimistic_bp = [[1.5; 3]; 4];
        m.holding.mean = [0.; 10];
        m.holding.tail = [0.; 10];
    }
    p
}

#[test]
fn execution_veto_is_local_and_shadow_preserves_order_keys() {
    let run = |enabled, apply| {
        let x = fixture();
        let mut p = model_fixture();
        p.bitget.gmm.rates = [[[0.1, 0.6, 0.1]; 3]; 4];
        p.bitget.gmm.net_bp = [[-2.; 3]; 4];
        p.bitget.gmm.optimistic_bp = [[-1.; 3]; 4];
        if enabled {
            x.configure_execution(p, apply).unwrap();
        }
        let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
        s.handle_quotes(T, book(T));
        let actions: Vec<_> = std::iter::from_fn(|| x.pop()).collect();
        if enabled {
            let stats = x.execution_stats().unwrap();
            assert!(stats[0].poor_coverage > 0);
            assert_eq!(stats[0].vetoed > 0, apply);
            assert_eq!(stats[1].vetoed, 0);
            for a in &actions {
                let score = a.execution.unwrap();
                assert_eq!(score.qty, a.sizing.base_atoms as f64 / ATOMS as f64);
                assert_eq!(score.horizon_ms, if a.key.venue == 0 { 10 } else { 5 });
                assert!(score.transmission.is_none() && score.gap_bp.is_none());
            }
        }
        actions
            .into_iter()
            .map(|a| (a.key.venue, a.key.encode(), a.remaining))
            .collect::<Vec<_>>()
    };
    let original = run(false, false);
    assert_eq!(original.len(), 2);
    assert_eq!(original, run(true, false));
    let gate = run(true, true);
    assert_eq!(gate.len(), 1);
    assert_eq!(gate[0].0, 1);
}

#[test]
fn transmission_cancels_build_but_never_the_rx_hedge() {
    use fair_cross::{Coefficients, Forecast, Touch};
    let x = fixture();
    x.configure_execution(model_fixture(), true).unwrap();
    x.bound_trial(T + 60_000_000, 15.).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    s.handle_quotes(T, book(T));
    let first = x.pop().unwrap();
    let id = first.key.order as i64;
    assert_eq!(first.key.venue, 0);
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let touch = Touch {
        price: 99.9,
        online_bp: -8.,
        reversion_only_bp: 0.,
        coefficients: Coefficients {
            alpha: -8.,
            phi: 0.,
            gamma: 0.,
        },
    };
    let samples = [Some(Forecast {
        horizon_ms: 10,
        gap_bp: 0.,
        mid: None,
        bid: Some(touch),
        ask: Some(Touch {
            price: 99.92,
            ..touch
        }),
        coherent: Some(true),
        effective_n: 500.,
    })];
    let input = Observation {
        basis_bp: Some(0.),
        transmission: Some(&samples),
    };
    s.handle_quotes_with_models(T + 1, book(T + 1), [input, Observation::default()]);
    let c = x.pop().unwrap();
    assert_eq!(
        (c.key.action, c.key.order),
        (Action::Cancel, first.key.order)
    );
    assert_eq!(
        c.execution.unwrap().advice,
        fair_cross::execution_models::Advice::AdverseTouch
    );
    let qty = x.order(id).unwrap().quantity;
    s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
    let h = x.pop().unwrap();
    assert_eq!((h.key.role, h.key.venue), (Role::Hedge, 2));
    assert!(h.execution.is_none());
}

#[test]
fn waiting_only_defers_fresh_unwind_and_cannot_block_exit() {
    for (apply, known) in [(false, true), (true, true), (true, false)] {
        let mut plan: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        if known {
            for c in &mut plan.assets[0].contracts {
                c.funding = Some(fair_cross::sizing::Funding {
                    next_us: T + 30_000_000,
                    rate_bp: 0.,
                });
            }
        }
        let x = fixture_plan(plan);
        let mut p = model_fixture();
        p.bitget.holding.mean[0] = 20.;
        x.configure_execution(p, apply).unwrap();
        x.bound_trial(T + 60_000_000, 45.).unwrap();
        let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
        s.handle_quotes(T, book(T));
        for role in [Role::Entry, Role::Hedge] {
            let a = x.pop().unwrap();
            assert_eq!(a.key.role, role);
            let id = a.key.order as i64;
            let qty = x.order(id).unwrap().quantity;
            // 本例只成交一手，保留部分未使用库存额度。
            let amount = if role == Role::Entry {
                qty.min(0.1)
            } else {
                qty
            };
            let status = if amount == qty {
                OrderStatus::Filled
            } else {
                OrderStatus::Canceled
            };
            s.apply_order_update(&update(&x, id, amount, status));
        }
        assert_eq!(x.positions(0).unwrap().iter().sum::<i64>(), 0);
        let mut q = book(T + 2);
        q[0].as_mut().unwrap().top = Top {
            bid: 100.02,
            ask: 100.04,
            ..q[0].unwrap().top
        };
        let inputs = [Observation {
            basis_bp: Some(0.),
            transmission: None,
        }; 2];
        s.handle_quotes_with_models(T + 2, q, inputs);
        let stats = x.execution_stats().unwrap()[0];
        assert_eq!(stats.defer_unwind, u64::from(known), "{:?}", stats);
        if !apply || !known {
            let a = x.pop().unwrap();
            assert_eq!(a.pair.action, PairAction::Unwind);
            let value = a.execution.unwrap().waiting.unwrap().value_bp;
            if known {
                assert!(value.unwrap() > 0.);
            } else {
                assert!(value.is_none());
            }
        } else {
            assert!(x.pop().is_none());
            // 在有效盘口下要求立即退出。模型即使持续推荐等待，也不能阻止减仓。
            x.stop();
            s.handle_period_clock(T + 3);
            let a = x.pop().unwrap();
            assert_eq!(a.pair.action, PairAction::EmergencyReduce);
            assert!(a.execution.is_none() && a.sizing.reduce_only);
        }
    }
}

fn round_portfolio(
    apply: bool,
    funding: Option<(i64, f64)>,
    v: usize,
    side: i8,
) -> (FairPortfolio, FairCrossStrategy) {
    let mut p: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    for (i, c) in p.assets[0].contracts.iter_mut().enumerate() {
        c.funding = funding.map(|(next_us, rate_bp)| fair_cross::sizing::Funding {
            next_us,
            rate_bp: if i == v { rate_bp } else { 0. },
        });
    }
    let x = fixture_plan(p);
    x.configure_execution(model_fixture(), apply).unwrap();
    x.bound_trial(T + 50_000_000, 45.).unwrap();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let mut q = book(T);
    q[1 - v] = None;
    let a = q[v].as_mut().unwrap();
    a.top.bid = if side == 1 { 99.90 } else { 100.10 };
    a.top.ask = a.top.bid + 0.02;
    a.sell = 100.;
    a.buy = 100.;
    s.handle_quotes(T, q);
    for (action, venue) in [(PairAction::Build, v), (PairAction::HedgeOpen, BINANCE)] {
        let intent = x.pop().unwrap();
        assert_eq!(
            (intent.pair.action, usize::from(intent.key.venue)),
            (action, venue)
        );
        finish_fill(&x, &mut s, intent);
    }
    assert!(x.pop().is_none());
    (x, s)
}
fn reverse_book(v: usize, side: i8, now: i64) -> [Option<Quote>; 3] {
    let mut q = book(now);
    q[1 - v] = None;
    let a = q[v].as_mut().unwrap();
    a.top.bid = if side == 1 { 99.96 } else { 100.04 };
    a.top.ask = a.top.bid + 0.02;
    a.sell = if side == 1 { 99.95 } else { 100.07 };
    a.buy = a.sell;
    q
}
#[test]
fn fair_profitable_pair_can_release_before_raw_spread_crosses_zero() {
    for v in 0..2 {
        for side in [-1, 1] {
            for apply in [true, false] {
                let (x, mut s) = round_portfolio(apply, Some((T + 30_000_000, 0.)), v, side);
                s.handle_quotes(T + 10, reverse_book(v, side, T + 10));
                let stats = x.execution_stats().unwrap()[v];
                assert_eq!(
                    (
                        stats.round_trip_checked,
                        stats.round_trip_extra,
                        stats.round_trip_passed
                    ),
                    (1, 1, u64::from(apply))
                );
                if !apply {
                    assert!(x.pop().is_none());
                    continue;
                }
                let a = x.pop().unwrap();
                assert_eq!(
                    (a.key.side, a.key.venue as usize, a.pair.action),
                    (-side, v, PairAction::Unwind)
                );
                let rt = a.pair.round_trip.unwrap();
                let check = a.test.unwrap();
                assert!(rt.clears && rt.applied && rt.depth_ok && rt.taker_bp > 0.4);
                assert!(rt.maker_bp > rt.taker_bp && check.hedge_bp < 0. && check.allowed());
                assert!((check.hedge_bp - rt.close_maker_bp).abs() < 1e-10);
                assert!(a.sizing.reduce_only && a.sizing.anchor_reduce_only);
                let id = a.key.order as i64;
                s.prepare_intent(&a).unwrap();
                s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
                s.handle_quotes(T + 11, reverse_book(v, side, T + 11));
                assert!(x.pop().is_none());
                let qty = x.order(id).unwrap().quantity;
                s.apply_order_update(&update(&x, id, qty, OrderStatus::Filled));
                let h = x.pop().unwrap();
                assert_eq!(
                    (h.key.side, h.key.venue, h.pair.action),
                    (side, 2, PairAction::HedgeClose)
                );
                assert!(h.sizing.reduce_only);
                finish_fill(&x, &mut s, h);
                assert!(x.gross() == 0. && x.pop().is_none() && !x.locked());
            }
        }
    }
}
#[test]
fn fair_round_trip_respects_funding_depth_and_local_direction() {
    for funding in [
        None,
        Some((T + 9, 0.)),
        Some((T + 100, 9.)),
        Some((T + 100, 0.)),
    ] {
        let (x, mut s) = round_portfolio(true, funding, 0, 1);
        let mut q = reverse_book(0, 1, T + 10);
        if funding == Some((T + 100, 0.)) {
            q[2].as_mut().unwrap().top.ask_size = 0.01;
        }
        s.handle_quotes(T + 10, q);
        assert!(x.pop().is_none());
        assert_eq!(x.execution_stats().unwrap()[0].round_trip_passed, 0);
        let mut q = reverse_book(0, 1, T + 11);
        q[0].as_mut().unwrap().sell = 100.;
        s.handle_quotes(T + 11, q);
        assert!(x.pop().is_none());
        x.stop();
        s.handle_period_clock(T + 12);
        let a = x.pop().unwrap();
        assert_eq!(a.pair.action, PairAction::EmergencyReduce);
        assert!(a.sizing.reduce_only && a.pair.round_trip.is_none());
    }
}
#[test]
fn fair_unwind_reprices_then_cancels_if_stress_value_disappears() {
    let (x, mut s) = round_portfolio(true, Some((T + 1000, 0.)), 0, 1);
    s.handle_quotes(T + 10, reverse_book(0, 1, T + 10));
    let a = x.pop().unwrap();
    let id = a.key.order as i64;
    s.apply_order_update(&update(&x, id, 0., OrderStatus::New));
    let first = s.take_queue_window(0).unwrap();
    assert_eq!(first.version, 1);
    let mut q = reverse_book(0, 1, T + 11);
    q[0].as_mut().unwrap().top.ask = 99.97;
    s.handle_quotes(T + 11, q);
    let amend = x.pop().unwrap();
    assert_eq!(amend.key.action, Action::Amend);
    assert!(amend.pair.round_trip.unwrap().applied);
    assert!(x.advance(T + 12));
    let o = x.order(id).unwrap();
    s.apply_order_amendment_result(&WsOrderUpdate::new(
        T + 12,
        o.symbol,
        101,
        id,
        o.side,
        o.order_type,
        TimeInForce::GTX,
        amend.price,
        o.quantity,
        0.,
        OrderStatus::New,
        o.venue,
    ));
    let moved = s.take_queue_window(0).unwrap();
    assert_eq!(
        (moved.version, moved.key.decision, moved.window.price),
        (2, amend.key.decision, amend.price)
    );
    assert_eq!(moved.window.sent_us, amend.key.time_us);
    let mut q = reverse_book(0, 1, T + 13);
    q[2].as_mut().unwrap().top.ask = 100.16;
    s.handle_quotes(T + 13, q);
    let cancel = x.pop().unwrap();
    assert_eq!(cancel.key.action, Action::Cancel);
    assert!(!cancel.pair.round_trip.unwrap().clears);
    assert_ne!(cancel.key.reasons & Reason::HedgeEdge.bit(), 0);
}
#[test]
fn fair_lagged_spread_ranking_is_a_local_soft_preference() {
    use fair_cross::spread::{History, Schedule, Window};
    for (apply, have_prior, close, expected) in [
        (false, true, true, 0),
        (true, true, true, 1),
        (true, false, true, 0),
        (true, true, false, 0),
    ] {
        let x = fixture();
        x.configure_execution(model_fixture(), apply).unwrap();
        let windows = (0..2)
            .filter(|v| have_prior || *v == 1)
            .map(|v| Window {
                symbol: "XAUUSDT".into(),
                venue: v,
                start_us: T,
                end_us: T + 1000,
                history: History {
                    days: 5,
                    starts: 120,
                    low: 12,
                    high: 12,
                    low_flip: 1,
                    high_flip: 2,
                    width_bp: Some(9.),
                    selected: v == 1,
                },
            })
            .collect();
        x.configure_spread(Schedule {
            day: "2026-05-28".into(),
            history_days: [
                "2026-05-20",
                "2026-05-21",
                "2026-05-22",
                "2026-05-26",
                "2026-05-27",
            ]
            .map(String::from),
            windows,
        })
        .unwrap();
        x.bound_trial(T + 50_000_000, 45.).unwrap();
        let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
        let mut q = book(T);
        q[1] = q[0];
        if !close {
            q[0].as_mut().unwrap().top.bid = 99.90;
        }
        s.handle_quotes_with_centers(T, q, [Observation::default(); 2], [Some(0.); 2]);
        let a = x.pop().unwrap();
        assert_eq!(a.key.venue, expected);
        assert_eq!(a.pair.spread.unwrap().selected, expected == 1);
        assert!(a.remaining <= a.pair.signal_cap);
        assert_eq!(
            x.execution_stats().unwrap()[1].priority_changes,
            u64::from(close && have_prior)
        );
        assert!(x.pop().is_none());
    }
}

#[path = "action_tests.rs"]
mod action_tests;

#[test]
fn live_funding_rechecks_only_affected_builds_without_new_market_data() {
    use fair_cross::sizing::Funding;
    let (x, mut s, first, second) = start();
    let rate = Funding {
        rate_bp: 12.,
        next_us: T + 10_000,
    };
    assert_eq!(x.update_funding(0, 0, T + 3, T + 2, rate), Some(true));
    assert_eq!(
        x.update_funding(
            0,
            0,
            T + 4,
            T + 1,
            Funding {
                rate_bp: -12.,
                ..rate
            }
        ),
        None
    );
    s.handle_period_clock(T + 5);
    let a = x.pop().unwrap();
    assert_eq!(a.key.action, Action::Cancel);
    assert_eq!(a.key.order, first as u64);
    assert!(x.pop().is_none() && x.order(second).is_some());
    assert_eq!(x.fill_seq(), 0);
    assert!(!x.locked());
}

#[test]
fn funding_rollover_does_not_open_or_force_an_exit_by_itself() {
    use fair_cross::sizing::Funding;
    let x = fixture();
    let mut s = FairCrossStrategy::new(8, 0, "XAUUSDT".into(), x.clone());
    let due = Funding {
        rate_bp: 6.,
        next_us: T + 100,
    };
    let after = Funding {
        rate_bp: -2.,
        next_us: T + 3_600_000_000,
    };
    assert_eq!(x.update_funding(0, 0, T, T, due), Some(true));
    assert_eq!(x.update_funding(0, 0, T + 1, T + 1, due), Some(false));
    assert_eq!(x.update_funding(0, 0, T + 100, T + 99, after), None);
    let check = |t| {
        assert!(x.advance(t));
        x.0.borrow()
            .pair_test(0, 0, 1, book(t)[0].unwrap(), book(t)[2].unwrap(), 0)
            .1
    };
    assert_eq!(check(T + 100).signal_cap, 0);
    assert_eq!(x.update_funding(0, 0, T + 101, T + 101, after), Some(true));
    assert!(check(T + 102).signal_cap > 0);
    assert_eq!(x.update_funding(0, 0, T + 103, T + 104, due), None);
    s.handle_period_clock(T + 104);
    assert!(x.pop().is_none() && !x.locked());
    assert_eq!(x.fill_seq(), 0);
}
