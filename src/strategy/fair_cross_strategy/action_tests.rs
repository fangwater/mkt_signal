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
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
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
    let table = serde_json::json!({"day":"2026-05-28","days":["2026-05-20","2026-05-21","2026-05-22","2026-05-25","2026-05-26"],
      "apply_discovery":discovery,"opens":[],"ivp":[],"joint":[1000,joint],"cells":cells,"fifo":vec![[500.,0.5,0.25,0.01,3.];96]});
    x.configure_decisions(serde_json::from_value(table).unwrap())
        .unwrap();
    let s = FairCrossStrategy::new(8, 0, "XAUUSDT".to_string(), x.clone());
    (x, s)
}
fn live_parent() -> (FairPortfolio, FairCrossStrategy, i64) {
    let (x, mut s) = action_fixture(true, 0, 0.);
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
    s.observe_level(0, t);
    s.observe_trade(T + 13_000, 0, T + 12_000, -1, 99.97, 4.);
    assert!(x.pop().is_none());
    t.bid -= 0.01;
    s.observe_level(0, t);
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
        bitget_100ms_bp: None,
        pairs: [
            Some(View {
                until_us: at + 100_000,
                minute: Default::default(),
                deviation_bp: Some(-5.),
                rx_16ms: None,
                rx_100ms: Some(Forecast {
                    labels: 900,
                    prior_checks: 640,
                    reference_bp: [0.; 2],
                    common_bp: [0.; 2],
                    flow_bp: [5., -5.],
                    venue_bp: [3., -3.],
                    worse_bp: [8., -8.],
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
