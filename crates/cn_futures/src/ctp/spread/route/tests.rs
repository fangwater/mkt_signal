use super::*;
use crate::config::Config;
use crate::ctp::{
    self,
    algo::ExecutionAlgorithm,
    exec::{Exec, Target},
    session::Session,
    strategy::{Actions, StrategyContext},
};
use crate::persist::tests::{channel, displayed, stored, uniform_orders};
use crate::persistence::now_us;
use persist_common::cn_futures::store_cf;
use std::time::Instant;

const SP: &str = "SP j2701&j2705";
const DAY: &str = "20261215";

fn set(out: &mut [u8], s: &str) {
    out.fill(0);
    out[..s.len()].copy_from_slice(s.as_bytes());
}

fn config() -> Config {
    let mut c: Config = toml::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../config/ctp_trade.example.toml"
    )))
    .unwrap();
    c.risk.enable_fak_fok = true;
    c.exec = Some(
        toml::from_str("source_id='test'\nquote_max_age_ms=1000\nretry_interval_ms=500").unwrap(),
    );
    c
}

fn catalogue(venue: Venue, name: &str) -> Catalogue {
    let mut cat = Catalogue::default();
    let mut e = RawEvent {
        price_tick: 0.5,
        minimum: 1,
        maximum: 3,
        active: 1,
        ..Default::default()
    };
    set(&mut e.symbol, name);
    cat.instrument(venue, &e).unwrap();
    for (i, leg) in legs(venue, name).unwrap().into_iter().enumerate() {
        set(&mut e.product, &leg);
        e.status = i as i32;
        e.direction = 48 + i as i32;
        e.volume = 1;
        cat.verify((venue, leg), &e).unwrap();
    }
    cat
}

fn snapshot() -> Snapshot {
    Snapshot {
        trading_day: DAY.into(),
        session: ctp::session_key(1, 2),
        max_order_ref: 1,
        available_cash: 1_000_000.0,
        instruments: ["j2701", "j2705", "a2701", "m2701"]
            .map(|symbol| Instrument {
                venue: Venue::Dce,
                symbol: symbol.into(),
                price_tick: 0.5,
                contract_multiple: 100,
                expiry_date: 20270115,
                commission: None,
                margin: None,
                min_lots: 1,
                max_lots: 100,
                market_lots: None,
                active: true,
                cash_budget_per_open_lot: 1000.0,
                option: None,
            })
            .to_vec(),
        positions: vec![PositionSnapshot {
            venue: Venue::Dce,
            symbol: "j2701".into(),
            side: Side::Buy,
            today: 0,
            yesterday: 5,
        }],
        orders: vec![],
        trades: vec![],
    }
}

fn context(core: &TradingCore) -> StrategyContext<'_> {
    StrategyContext {
        core,
        can_trade: true,
    }
}

fn target(qty: i32) -> Target {
    Target {
        source_id: "test".into(),
        batch_id: "roll".into(),
        target_revision: 1,
        strategies: [("cta".into(), [("DCE:j2705".into(), qty)].into())].into(),
    }
}

struct Mock;
impl Trader for Mock {
    fn insert(&mut self, _: &PreparedOrder) -> Result<i32> {
        panic!("unexpected outright order")
    }
    fn cancel(&mut self, _: &PreparedCancel) -> Result<i32> {
        panic!("cannot cancel a spread child")
    }
}

fn setup(qty: i32) -> (SingleLoop<Mock>, Exec, Session) {
    setup_roll(Venue::Dce, SP, ExecutionAlgorithm::Ctaker, qty, 0)
}

fn setup_roll(
    venue: Venue,
    name: &str,
    algorithm: ExecutionAlgorithm,
    qty: i32,
    today: i32,
) -> (SingleLoop<Mock>, Exec, Session) {
    let mut c = config();
    c.exec.as_mut().unwrap().algorithm = algorithm;
    let mut core = TradingCore::new(c.risk.clone(), ctp::scope()).unwrap();
    let [a, b] = legs(venue, name).unwrap();
    let mut state = snapshot();
    if venue != Venue::Dce {
        state.instruments.truncate(2);
    }
    for (rule, symbol) in state.instruments.iter_mut().zip([a, b]) {
        rule.venue = venue;
        rule.symbol = symbol;
    }
    for rule in &state.instruments {
        core.set_trading_status(venue, &rule.symbol, true);
    }
    state.positions[0] = PositionSnapshot {
        venue,
        symbol: a,
        side: Side::Buy,
        today,
        yesterday: 5 - today,
    };
    core.restore(state).unwrap();
    let mut strategy = Exec::new(&c).unwrap();
    strategy.on_market_state(true, 7).unwrap();
    let mut batch = target(qty);
    batch.strategies = [(
        "cta".into(),
        [(format!("{}:{b}", venue.as_str()), qty)].into(),
    )]
    .into();
    strategy.accept(batch, context(&core)).unwrap();
    let mut session = Session::new(c, "TEST".into(), Instant::now());
    session.spreads = catalogue(venue, name);
    (
        SingleLoop {
            core,
            trader: Mock,
            execute: true,
        },
        strategy,
        session,
    )
}

fn tick(symbol: &str, bid: f64, now: u64) -> TickRecord {
    let mut e = ctp::market_data::RawEvent::default();
    set(&mut e.symbol, symbol);
    set(&mut e.exchange, "DCE");
    set(&mut e.trading_day, DAY);
    e.bid[0] = bid;
    e.ask[0] = bid + 0.5;
    e.bid_volume[0] = 5;
    e.ask_volume[0] = 5;
    e.lower_limit = 10.0;
    e.upper_limit = 200.0;
    TickRecord::capture(&e, now, 7, Venue::Dce)
}

fn decision(core: &TradingCore, strategy: &mut Exec, session: &mut Session) -> (Rule, [Action; 2]) {
    let now = now_us();
    let mut router = Router::default();
    let rule = session.spreads.rules.values().next().unwrap();
    let first = TickRecord {
        venue: rule.venue,
        ..tick(&rule.legs[0], 100., now)
    };
    let second = TickRecord {
        venue: rule.venue,
        ..tick(&rule.legs[1], 101., now)
    };
    assert!(
        !router
            .select(&first, 1, session, core, strategy, now)
            .unwrap()
            .0
    );
    let (proceed, pair) = router
        .select(&second, 2, session, core, strategy, now)
        .unwrap();
    let pair = pair.unwrap();
    assert!(proceed);
    assert_eq!(pair.sequence, 1);
    let mut actions = Actions::default();
    for quote in [second, pair.other] {
        strategy
            .on_tick(&quote, true, context(core), &mut actions)
            .unwrap();
    }
    (pair.rule, actions.take_pair().unwrap())
}

#[test]
fn requires_two_fresh_quotes_in_same_batch_and_generation_and_both_retry_timers() {
    let (runtime, mut strategy, mut session) = setup(2);
    let core = &runtime.core;
    let mut router = Router::default();
    let now = now_us();
    let a = tick("j2701", 100., now);
    let b = tick("j2705", 101., now + 1_000_001);
    assert!(
        !router
            .select(&a, 1, &mut session, core, &strategy, now)
            .unwrap()
            .0
    );
    assert!(
        !router
            .select(&b, 2, &mut session, core, &strategy, b.received_us)
            .unwrap()
            .0
    );
    let mut next = target(2);
    next.batch_id = "next".into();
    next.target_revision = 2;
    strategy.accept(next, context(core)).unwrap();
    let a = tick("j2701", 100., b.received_us);
    assert!(
        !router
            .select(&a, 3, &mut session, core, &strategy, b.received_us)
            .unwrap()
            .0
    );
    let b = TickRecord {
        connection_generation: 8,
        ..b
    };
    assert!(
        !router
            .select(&b, 4, &mut session, core, &strategy, b.received_us)
            .unwrap()
            .0
    );
    let a = TickRecord {
        connection_generation: 8,
        ..a
    };
    strategy.on_rejected(Venue::Dce, "j2705", b.received_us);
    assert!(
        !router
            .select(&a, 5, &mut session, core, &strategy, b.received_us)
            .unwrap()
            .0
    );
    assert!(router
        .select(
            &a,
            6,
            &mut session,
            core,
            &strategy,
            b.received_us + 500_000
        )
        .unwrap()
        .1
        .is_some());
}

#[test]
fn no_spread_for_same_side_margin_only_or_unverified_ratios() {
    let (runtime, strategy, mut session) = setup(-2);
    let now = now_us();
    let a = tick("j2701", 100., now);
    let mut router = Router::default();
    let single = router
        .select(&a, 1, &mut session, &runtime.core, &strategy, now)
        .unwrap();
    assert!(single.0 && single.1.is_none());
    let (_, strategy, _) = setup(2);
    let mut e = RawEvent::default();
    set(&mut e.symbol, "SPC j2701&jm2701");
    session
        .spreads
        .verify((Venue::Dce, "j2701".into()), &e)
        .unwrap();
    assert!(!session.spreads.has_leg(&(Venue::Dce, "jm2701".into())));
    set(&mut e.symbol, SP);
    set(&mut e.product, "j2701");
    e.direction = 48;
    e.volume = 2;
    session
        .spreads
        .verify((Venue::Dce, "j2701".into()), &e)
        .unwrap();
    let single = router
        .select(&a, 2, &mut session, &runtime.core, &strategy, now)
        .unwrap();
    assert!(single.0 && single.1.is_none());
    session
        .request_rates(Venue::Dce, "j2705", Instant::now())
        .unwrap();
    assert!(
        !router
            .select(&a, 3, &mut session, &runtime.core, &strategy, now)
            .unwrap()
            .0
    );
}

#[test]
fn cross_product_buy_spread_zero_price_and_conservative_rounding() {
    let name = "SPC a2701&m2701";
    for (price, expected) in [(200, 0.), (199, -1.), (201, 0.)] {
        let (mut runtime, _, _) = setup(2);
        let mut rule = catalogue(Venue::Dce, name).rules[&(Venue::Dce, name.into())];
        rule.tick = 1.;
        let a = Intent {
            venue: Venue::Dce,
            symbol: "a2701".into(),
            side: Side::Buy,
            offset: Offset::Open,
            lots: 2,
            price_type: PriceType::Limit,
            price_ticks: price,
            time_in_force: TimeInForce::Fak,
            execution_route: None,
        };
        let b = Intent {
            side: Side::Sell,
            symbol: "m2701".into(),
            price_ticks: 200,
            ..a
        };
        let mut orders = Orders::default();
        assert!(orders
            .prepare(
                &mut runtime.core,
                rule,
                [
                    a,
                    Intent {
                        time_in_force: TimeInForce::Day,
                        ..b
                    }
                ]
            )
            .is_err());
        let submission = orders.prepare(&mut runtime.core, rule, [a, b]).unwrap();
        assert_eq!(submission.order.limit_price, expected);
        assert_eq!(submission.order.intent.side, Side::Buy);
        assert_eq!(submission.order.intent.symbol.as_str(), name);
    }
}

#[test]
fn second_leg_risk_failure_rolls_back_first_without_sending() {
    let (mut runtime, mut strategy, mut session) = setup(2);
    let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
    runtime.core.constrain_cash(0.).unwrap();
    let (journal, records) = channel(vec![]);
    dispatch(
        &mut runtime,
        &mut session.spread_orders,
        &journal,
        rule,
        actions,
        |_, _, _| panic!("risk rejection must not send"),
    )
    .unwrap();
    assert!(displayed(&records)
        .iter()
        .any(|v| v["type"] == "spread_risk_rejected"));
    assert_eq!(
        runtime
            .core
            .position(Venue::Dce, "j2701", Side::Buy)
            .frozen(),
        0
    );
    assert!(runtime.core.orders_settled());
}

#[test]
fn local_reject_counter_reject_and_uncertain_insert_resolve_both_children() {
    for code in [Some(-2), Some(0), None] {
        let (mut runtime, mut strategy, mut session) = setup(2);
        let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
        let (journal, _) = channel(vec![]);
        let orders = &mut session.spread_orders;
        dispatch(
            &mut runtime,
            orders,
            &journal,
            rule,
            actions,
            |_, order, _| {
                assert_eq!(order.intent.lots, 2);
                code.context("unknown outcome")
            },
        )
        .unwrap();
        let key = orders.locked[&(Venue::Dce, "j2701".into())];
        match code {
            Some(0) => orders.reject(key, &mut runtime.core).unwrap(),
            None => {
                assert!(orders
                    .busy(Venue::Dce, "j2705".into(), &runtime.core)
                    .unwrap());
                assert_eq!(
                    runtime
                        .core
                        .resolve_unconfirmed(&[], Instant::now())
                        .unwrap()
                        .len(),
                    2
                );
            }
            _ => {}
        }
        for k in orders.keys(key).unwrap() {
            assert_eq!(
                runtime.core.order(&k).unwrap().status,
                OrderStatus::Rejected
            );
        }
        assert!(!orders
            .busy(Venue::Dce, "j2701".into(), &runtime.core)
            .unwrap());
        assert!(runtime.core.orders_settled());
    }
}

fn report() -> HotEvent {
    let mut e = RawEvent::default().hot;
    e.present = 1;
    e.front = 1;
    e.session = 2;
    e.volume = 3;
    e.traded = 1;
    e.price = -1.5;
    e.direction = 49;
    e.offset = 49;
    e.is_swap_order = 1;
    e.hedge = 49;
    e.time_condition = 49;
    e.volume_condition = 49;
    e.status = 53;
    set(&mut e.exchange, "DCE");
    set(&mut e.symbol, SP);
    set(&mut e.trading_day, DAY);
    set(&mut e.system_id, "123");
    set(&mut e.order_ref, "2");
    e
}

fn fill(second: bool) -> Fill {
    let mut e = report();
    e.volume = 1;
    set(&mut e.trade_id, "77");
    if second {
        e.direction = 48;
        e.offset = 48;
        e.price = 101.;
        set(&mut e.symbol, "j2705");
    } else {
        e.price = 100.;
        set(&mut e.symbol, "j2701");
    }
    e.to_fill().unwrap()
}

#[test]
fn one_native_roll_partial_cancel_out_of_order_trades_and_recovery() {
    let (mut runtime, mut strategy, mut session) = setup(7);
    let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
    let (journal, records) = channel(vec![]);
    let orders = &mut session.spread_orders;
    let mut sent = 0;
    dispatch(
        &mut runtime,
        orders,
        &journal,
        rule,
        actions,
        |_, order, second| {
            sent += 1;
            assert_eq!(order.intent.symbol.as_str(), SP);
            assert_eq!(order.intent.lots, 3);
            assert_eq!(order.limit_price, -1.5);
            assert_eq!(order.intent.side, Side::Sell);
            assert_eq!((order.intent.offset, second), (Offset::Close, Offset::Open));
            assert_eq!(order.intent.time_in_force, TimeInForce::Fak);
            Ok(0)
        },
    )
    .unwrap();
    assert_eq!(sent, 1);
    let core = &mut runtime.core;
    let event = report();
    let parent = event.to_order().unwrap();
    let keys = orders.keys(parent.key).unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(core.position(Venue::Dce, "j2701", Side::Buy).frozen(), 3);
    let mut trades = vec![];
    for i in [1, 0] {
        if i == 0 {
            orders.apply(core, &parent, &event).unwrap();
            orders.apply(core, &parent, &event).unwrap();
            journal.orders(core, &keys).unwrap();
            assert_eq!(core.position(Venue::Dce, "j2701", Side::Buy).total(), 5);
            assert!(orders.busy(Venue::Dce, "j2705".into(), core).unwrap());
        }
        let mut f = fill(i == 1);
        orders.link(&mut f, true).unwrap();
        assert_eq!(f.order_key, Some(keys[i]));
        assert!(core.on_fill(&f).unwrap());
        assert!(!core.on_fill(&f).unwrap());
        strategy.on_fill(&f, true);
        journal
            .ledger(
                core,
                &strategy.take_ledger_events(),
                Some((&f, None, now_us())),
            )
            .unwrap();
        trades.push(f);
    }
    assert_eq!(stored(&records, store_cf::TRADES).len(), 2);
    assert!(uniform_orders(&records)
        .iter()
        .any(|r| r.amount_update == 1.0));
    assert!(strategy.attributes("DCE:j2705"));
    assert!(!orders.busy(Venue::Dce, "j2701".into(), core).unwrap());
    assert!(core.orders_settled());
    assert_eq!(core.position(Venue::Dce, "j2701", Side::Buy).total(), 4);
    assert_eq!(core.position(Venue::Dce, "j2705", Side::Buy).total(), 1);
    let mut restored = Orders::default();
    let mut s = snapshot();
    s.orders = restored.project(parent, &event).unwrap().unwrap().to_vec();
    for trade in trades {
        let mut f = Fill {
            order_key: None,
            ..trade
        };
        restored.link(&mut f, false).unwrap();
        assert_eq!(trade, f);
        s.trades.push(f);
    }
    s.positions[0].yesterday = 4;
    s.positions.push(PositionSnapshot {
        venue: Venue::Dce,
        symbol: "j2705".into(),
        side: Side::Buy,
        yesterday: 0,
        today: 1,
    });
    let missing = s.trades.pop().unwrap();
    assert!(validate_snapshot(&s, &ctp::scope()).is_err());
    s.trades.push(missing);
    core.restore(s).unwrap();
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(core.order(key).unwrap().filled, 1);
        let mut f = fill(i == 1);
        restored.link(&mut f, false).unwrap();
        assert_eq!(core.fill_order_key(&f), Some(key));
        assert!(!core.on_fill(&f).unwrap());
    }
}

#[test]
fn reject_conflicting_parent_identity_and_unrelated_trade_with_same_reference() {
    let (mut runtime, mut strategy, mut session) = setup(3);
    let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
    let (journal, _) = channel(vec![]);
    let orders = &mut session.spread_orders;
    dispatch(&mut runtime, orders, &journal, rule, actions, |_, _, _| {
        Ok(0)
    })
    .unwrap();
    let mut early = fill(true);
    orders.link(&mut early, false).unwrap();
    assert!(early.order_key.is_none());
    orders.link(&mut early, true).unwrap();
    assert!(early.order_key.is_some());
    let mut e = report();
    e.second_offset = b'1';
    assert!(orders.project(e.to_order().unwrap(), &e).is_err());
    e.second_offset = b'0';
    set(&mut e.system_id, "456");
    assert!(orders.project(e.to_order().unwrap(), &e).is_err());
    let mut other = fill(false);
    other.system_id = "456".into();
    assert!(orders.link(&mut other, true).is_err());
    let mut wrong = fill(true);
    wrong.offset = Offset::Close;
    assert!(orders.link(&mut wrong, true).is_err());
}

#[test]
fn terminal_order_cannot_release_legs_after_a_conflicting_early_trade() {
    let (mut runtime, mut strategy, mut session) = setup(3);
    let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
    let (journal, _) = channel(vec![]);
    let orders = &mut session.spread_orders;
    dispatch(&mut runtime, orders, &journal, rule, actions, |_, _, _| {
        Ok(0)
    })
    .unwrap();
    let mut f = fill(true);
    f.lots = 2;
    orders.link(&mut f, true).unwrap();
    runtime.core.on_fill(&f).unwrap();
    let e = report();
    assert!(orders
        .apply(&mut runtime.core, &e.to_order().unwrap(), &e)
        .is_err());
    assert!(orders
        .busy(Venue::Dce, "j2701".into(), &runtime.core)
        .unwrap());
    assert_eq!(
        runtime
            .core
            .position(Venue::Dce, "j2701", Side::Buy)
            .frozen(),
        3
    );
}

#[test]
fn dce_counter_offsets_recover_from_swap_flag_and_reject_contradictions() {
    for (first, swap, second) in [
        (48, 0, Offset::Open),
        (49, 0, Offset::Close),
        (48, 1, Offset::Close),
        (49, 1, Offset::Open),
    ] {
        let mut e = report();
        e.offset = first;
        e.is_swap_order = swap;
        let mut orders = Orders::default();
        let parent = e.to_order().unwrap();
        let rows = orders.project(parent, &e).unwrap().unwrap();
        assert_eq!(rows[1].offset, second);
        e.second_hedge = b'1';
        e.second_offset = if second == Offset::Open { b'0' } else { b'1' };
        assert_eq!(orders.project(parent, &e).unwrap().unwrap(), rows);
        e.second_offset ^= 1;
        assert!(Orders::default().project(parent, &e).is_err());
        e.second_offset = 0;
        e.is_swap_order = 2;
        assert!(Orders::default().project(parent, &e).is_err());
    }
}

#[test]
fn listed_ctaker_rolls_send_one_parent_and_reconcile_on_each_venue() {
    for (venue, name) in [
        (Venue::Dce, SP),
        (Venue::Shfe, "SP cu2702&cu2703"),
        (Venue::Shfe, "SPC hc2701&rb2701"),
        (Venue::Ine, "SP sc2702&sc2703"),
        (Venue::Czce, "SPD TA701&TA705"),
        (Venue::Czce, "IPS TA705&PF705"),
        (Venue::Gfex, "SP si2701&si2703"),
    ] {
        for algorithm in [
            ExecutionAlgorithm::Ctaker,
            ExecutionAlgorithm::CtakerSpreadFok,
        ] {
            let tif = if algorithm == ExecutionAlgorithm::CtakerSpreadFok
                && matches!(venue, Venue::Shfe | Venue::Ine)
            {
                TimeInForce::Fok
            } else {
                TimeInForce::Fak
            };
            let (mut runtime, mut strategy, mut session) = setup_roll(venue, name, algorithm, 3, 0);
            let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
            assert!(actions.iter().all(
                |a| matches!(a, Action::SubmitExec {intent, ..} if intent.time_in_force == tif)
            ));
            let (journal, _) = channel(vec![]);
            let orders = &mut session.spread_orders;
            let mut sent = 0;
            dispatch(
                &mut runtime,
                orders,
                &journal,
                rule,
                actions,
                |_, order, second| {
                    sent += 1;
                    assert_eq!(order.intent.venue, venue);
                    assert_eq!(order.intent.symbol.as_str(), name);
                    assert_eq!(order.intent.time_in_force, tif);
                    assert_eq!(order.intent.lots, 3);
                    assert_eq!(
                        order.intent.offset,
                        if venue.separate_close_dates() {
                            Offset::CloseYesterday
                        } else {
                            Offset::Close
                        }
                    );
                    assert_eq!(second, Offset::Open);
                    Ok(0)
                },
            )
            .unwrap();
            assert_eq!(sent, 1, "{name}");
            let core = &mut runtime.core;
            let mut e = report();
            set(&mut e.exchange, venue.as_str());
            set(&mut e.symbol, name);
            if venue.separate_close_dates() {
                e.offset = 52;
                e.second_offset = b'0';
                e.second_hedge = b'1';
                e.is_swap_order = 0;
            }
            if tif == TimeInForce::Fok {
                e.volume_condition = b'3';
                assert!(orders.project(e.to_order().unwrap(), &e).is_err());
                e.traded = 3;
                e.status = 48;
            }
            orders.apply(core, &e.to_order().unwrap(), &e).unwrap();
            let [a, b] = rule.legs;
            for i in [1, 0] {
                assert!(orders.busy(venue, a, core).unwrap());
                for part in 0..e.traded {
                    let mut f = fill(i == 1);
                    f.identity.venue = venue;
                    f.identity.symbol = rule.legs[i];
                    f.identity.trade_id = NativeId::new(&part.to_string()).unwrap();
                    orders.link(&mut f, true).unwrap();
                    assert!(core.on_fill(&f).unwrap());
                }
            }
            assert!(!orders.busy(venue, b, core).unwrap());
            assert_eq!(core.position(venue, &a, Side::Buy).yesterday, 5 - e.traded);
            assert_eq!(core.position(venue, &b, Side::Buy).today, e.traded);
            assert!(core.orders_settled());
        }
    }
}

#[test]
fn dated_fak_uses_one_close_slice_but_fok_never_splits() {
    for (venue, name) in [
        (Venue::Shfe, "SP cu2702&cu2703"),
        (Venue::Ine, "SP sc2702&sc2703"),
    ] {
        for (algorithm, tif) in [
            (ExecutionAlgorithm::Ctaker, TimeInForce::Fak),
            (ExecutionAlgorithm::CtakerSpreadFok, TimeInForce::Fok),
        ] {
            let (mut runtime, mut strategy, mut session) = setup_roll(venue, name, algorithm, 3, 1);
            let (rule, actions) = decision(&runtime.core, &mut strategy, &mut session);
            let (journal, records) = channel(vec![]);
            let mut sent = 0;
            dispatch(
                &mut runtime,
                &mut session.spread_orders,
                &journal,
                rule,
                actions,
                |_, o, second| {
                    sent += 1;
                    assert_eq!(o.intent.offset, Offset::CloseToday);
                    assert_eq!(o.intent.lots, 1);
                    assert_eq!(second, Offset::Open);
                    Ok(-1)
                },
            )
            .unwrap();
            assert_eq!(sent, i32::from(tif == TimeInForce::Fak));
            if tif == TimeInForce::Fok {
                assert!(displayed(&records)
                    .iter()
                    .any(|v| v["type"] == "spread_risk_rejected"
                        && v["error"].as_str().unwrap().contains("cannot split FOK")));
            }
            assert!(runtime.core.orders_settled());
            assert_eq!(
                runtime
                    .core
                    .position(venue, &rule.legs[0], Side::Buy)
                    .frozen(),
                0
            );
        }
    }
}

#[test]
fn dated_fok_query_restores_both_legs_with_identical_system_ids_across_venues() {
    let mut state = snapshot();
    state.positions.clear();
    let mut orders = Orders::default();
    for (slot, venue, name) in [
        (0, Venue::Shfe, "SP cu2702&cu2703"),
        (2, Venue::Ine, "SP sc2702&sc2703"),
    ] {
        let mut e = report();
        set(&mut e.exchange, venue.as_str());
        set(&mut e.symbol, name);
        e.session += slot as i32;
        e.offset = 51;
        e.is_swap_order = 0;
        e.second_offset = b'4';
        e.second_hedge = b'1';
        e.volume_condition = b'3';
        e.traded = 0;
        let rows = orders.project(e.to_order().unwrap(), &e).unwrap().unwrap();
        assert_eq!(rows[0].offset, Offset::CloseToday);
        assert_eq!(rows[1].offset, Offset::CloseYesterday);
        for (i, row) in rows.iter().enumerate() {
            state.instruments[slot + i].venue = venue;
            state.instruments[slot + i].symbol = row.symbol;
        }
        state.orders.extend(rows);
        for (offset, hedge, swap) in [(0, b'1', 0), (b'4', b'2', 0), (b'4', b'1', 1)] {
            e.second_offset = offset;
            e.second_hedge = hedge;
            e.is_swap_order = swap;
            assert!(Orders::default()
                .project(e.to_order().unwrap(), &e)
                .is_err());
        }
    }
    let mut core = TradingCore::new(config().risk, ctp::scope()).unwrap();
    core.restore(state).unwrap();
    assert!(core.orders_settled());
}

#[test]
fn venue_specific_names_and_calendar_priority_exclude_cffex() {
    for (venue, name) in [
        (Venue::Cffex, "SP IF2701&IF2703"),
        (Venue::Czce, "SP TA701&TA705"),
        (Venue::Gfex, "SPD si2701&si2703"),
        (Venue::Shfe, "SPC hc2701&rb2702"),
        (Venue::Ine, "SP sc2702&sc2702"),
        (Venue::Czce, "IPS TA701&TA705"),
    ] {
        assert!(legs(venue, name).is_none());
    }
    let mut cat = catalogue(Venue::Czce, "IPS TA705&PF705");
    let mut row = RawEvent {
        active: 1,
        minimum: 1,
        maximum: 50,
        price_tick: 2.,
        ..Default::default()
    };
    set(&mut row.symbol, "SPD TA701&TA705");
    cat.instrument(Venue::Czce, &row).unwrap();
    assert_eq!(
        cat.by_leg[&(Venue::Czce, "TA705".into())][0].as_str(),
        "SPD TA701&TA705"
    );
    assert!(!cat.has_leg(&(Venue::Dce, "TA705".into())));
}

#[test]
fn mixed_tif_and_unsupported_fok_never_send_or_reserve() {
    for (venue, name, both) in [
        (Venue::Shfe, "SP cu2702&cu2703", false),
        (Venue::Ine, "SP sc2702&sc2703", false),
        (Venue::Dce, SP, true),
        (Venue::Czce, "SPD TA701&TA705", true),
        (Venue::Gfex, "SP si2701&si2703", true),
    ] {
        let (mut runtime, mut strategy, mut session) =
            setup_roll(venue, name, ExecutionAlgorithm::Ctaker, 3, 0);
        let (rule, mut actions) = decision(&runtime.core, &mut strategy, &mut session);
        for action in actions.iter_mut().take(if both { 2 } else { 1 }) {
            let Action::SubmitExec { intent, .. } = action else {
                panic!("expected ctaker action")
            };
            intent.time_in_force = TimeInForce::Fok;
        }
        let (journal, records) = channel(vec![]);
        dispatch(
            &mut runtime,
            &mut session.spread_orders,
            &journal,
            rule,
            actions,
            |_, _, _| panic!("invalid pair sent"),
        )
        .unwrap();
        assert!(displayed(&records)
            .iter()
            .any(|r| r["type"] == "spread_risk_rejected"));
        assert!(runtime.core.orders_settled());
        assert!(session.spread_orders.locked.is_empty());
        assert_eq!(
            runtime
                .core
                .position(venue, &rule.legs[0], Side::Buy)
                .frozen(),
            0
        );
    }
}

#[test]
fn spread_fok_strategy_retains_fak_when_no_pair_is_selected() {
    let (runtime, mut strategy, _) = setup_roll(
        Venue::Shfe,
        "SP cu2702&cu2703",
        ExecutionAlgorithm::CtakerSpreadFok,
        3,
        0,
    );
    let quote = TickRecord {
        venue: Venue::Shfe,
        ..tick("cu2703", 101., now_us())
    };
    let mut actions = Actions::default();
    strategy
        .on_tick(&quote, false, context(&runtime.core), &mut actions)
        .unwrap();
    assert!(
        matches!(actions.drain().next(), Some(Action::SubmitExec {intent,..}) if intent.time_in_force==TimeInForce::Fak)
    );
}
