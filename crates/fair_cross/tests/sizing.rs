//! 用同一批合成参数验证首腿、承接、在途、组合和账户限额。
use fair_cross::{sizing::*, Top};

const T: i64 = 1_780_000_000_000_000;
fn plan() -> Plan {
    serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap()
}
fn frame(dt: i64) -> Frame {
    let row: serde_json::Value = serde_json::from_str(
        include_str!("../../../scripts/fair_cross/sizing_tape.jsonl")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let mut f: Frame = serde_json::from_value(row["input"]["frame"].clone()).unwrap();
    f.ts_us += dt;
    f.valid_until_us = f.valid_until_us.map(|end| end + dt);
    for a in &mut f.accounts {
        a.ts_us += dt;
        a.reconciled_us += dt;
    }
    f
}
fn book(t: i64) -> [Option<Top>; 3] {
    [Some(Top {
        bid: 100.,
        ask: 100.01,
        bid_size: 10.,
        ask_size: 10.,
        source_us: t,
    }); 3]
}
fn setup(p: Plan, f: Frame) -> Portfolio {
    let count = p.assets.len();
    let mut b = Portfolio::new(p).unwrap();
    assert!(b.advance(T));
    assert!(b.reconcile(f));
    for i in 0..count {
        assert!(b.update_book(i, book(T)));
    }
    b
}
fn req(v: usize, s: i8) -> Request {
    Request {
        asset: 0,
        venue: v,
        side: s,
        lots: 100,
        price: 100.,
        purpose: Purpose::Entry,
    }
}
fn hedge(v: usize) -> Request {
    Request {
        purpose: Purpose::Hedge,
        ..req(v, -1)
    }
}

fn tail_plan(pos: [i64; 3]) -> Plan {
    let mut p = plan();
    let a = &mut p.assets[0];
    a.rx_small_ioc = RxSmallIoc::Long;
    a.initial_positions = pos;
    a.contracts[BINANCE].min_notional = 15.;
    p
}

#[test]
fn rx_native_grid_never_rounds_up_or_waives_an_open() {
    use PreHedgeBlock::*;
    let mut p = plan();
    let a = &mut p.assets[0];
    let t = Top {
        bid: 3605.22,
        ask: 3605.47,
        ..book(T)[2].unwrap()
    };
    a.base_atoms_per_lot = 10_000;
    let c = &mut a.contracts[BINANCE];
    c.native_atoms_per_lot = 10_000;
    c.native_step_atoms = 100_000;
    c.min_lots = 10;
    c.min_notional = 5.;
    assert_eq!(a.rx_small_ioc, RxSmallIoc::Disabled);
    assert_eq!(
        a.rx_prehedge(80, 1, t, 0.5).map(PreHedgeSize::lots),
        Err(OrphanGrid)
    );
    a.rx_small_ioc = RxSmallIoc::Long;
    assert_eq!(
        a.rx_prehedge(39, 1, t, 0.5).map(PreHedgeSize::lots),
        Err(BelowStep)
    );
    assert_eq!(
        a.rx_prehedge(79, 1, t, 0.5).map(PreHedgeSize::lots),
        Err(BelowMinimum)
    );
    assert_eq!(a.rx_prehedge(99, 1, t, 0.5).map(PreHedgeSize::lots), Ok(20));
    assert_eq!(
        a.rx_prehedge(99, -1, t, 0.5).map(PreHedgeSize::lots),
        Err(OrphanGrid)
    );
    assert_eq!(a.minimum_order(BINANCE, t.bid), Some(20));
    a.contracts[BINANCE].min_lots = 11;
    assert_eq!(
        a.rx_prehedge(99, 1, t, 0.5).map(PreHedgeSize::lots),
        Err(OrphanGrid)
    );
}

#[test]
fn prehedge_reserve_rechecks_both_open_and_exit_and_waits_for_terminal_reports() {
    let r = Request {
        lots: 2,
        purpose: Purpose::PreHedge,
        ..req(BINANCE, 1)
    };
    for scope in [RxSmallIoc::Disabled, RxSmallIoc::Short, RxSmallIoc::Long] {
        let mut p = tail_plan([0; 3]);
        p.assets[0].rx_small_ioc = scope;
        let mut b = setup(p, frame(0));
        let mut parent = b.reserve(req(BITGET, -1)).1.unwrap();
        assert!(b.reserve(Request { lots: 1, ..r }).1.is_none());
        let (d, ticket) = b.reserve(r);
        assert!(!d.rx_small_ioc);
        if scope != RxSmallIoc::Long {
            assert_eq!(d.limit, Limit::MinOrder);
            assert!(ticket.is_none());
            continue;
        }
        let mut child = ticket.unwrap();
        assert_eq!(d.lots, 2);
        assert!(b.report(&mut child, 1, false));
        let exit = Request {
            lots: 1,
            purpose: Purpose::Protect,
            ..hedge(BINANCE)
        };
        assert!(b.reserve(exit).1.is_none());
        assert!(b.report(&mut child, 1, true));
        assert!(!b.can_protect_after_cancels(exit));
        assert!(b.reserve(exit).1.is_none());
        assert!(b.report(&mut parent, 0, true));
        let (d, ticket) = b.reserve(exit);
        assert!(d.reduce_only && d.rx_small_ioc && d.lots == 1);
        assert!(b.reserve(exit).1.is_none());
        assert!(b.report(&mut ticket.unwrap(), 1, true));
        assert_eq!(b.positions(0), Some([0; 3]));
    }
}

#[test]
fn small_rx_ioc_only_for_exact_isolated_close_at_touch() {
    let r = Request {
        lots: 1,
        purpose: Purpose::Protect,
        ..hedge(BINANCE)
    };
    let b = setup(tail_plan([0, 0, 1]), frame(0));
    assert!(b.preview(r).rx_small_ioc);
    for other in [
        Request { lots: 2, ..r },
        Request { price: 99.99, ..r },
        Request {
            purpose: Purpose::Hedge,
            ..r
        },
        Request {
            purpose: Purpose::PairExit,
            ..r
        },
        Request {
            side: 1,
            price: 100.01,
            ..r
        },
    ] {
        let d = b.preview(other);
        assert!(d.lots == 0 && !d.rx_small_ioc, "{d:?}");
    }
    for pos in [[0, 0, 2], [0, -1, 2], [1, -1, 1]] {
        assert_eq!(setup(tail_plan(pos), frame(0)).preview(r).lots, 0);
    }
    let mut p = tail_plan([0, 0, -1]);
    let cover = Request {
        side: 1,
        price: 100.01,
        ..r
    };
    assert_eq!(
        setup(tail_plan([0, 0, -1]), frame(0)).preview(cover).lots,
        0
    );
    p.assets[0].rx_small_ioc = RxSmallIoc::Short;
    assert!(setup(p, frame(0)).preview(cover).rx_small_ioc);
    let mut p = tail_plan([1, 0, 0]);
    p.assets[0].contracts[BITGET].min_notional = 15.;
    assert_eq!(
        setup(p, frame(0))
            .preview(Request { venue: BITGET, ..r })
            .lots,
        0
    );
    let mut f = frame(0);
    f.accounts[BINANCE].reduce = false;
    assert_eq!(
        setup(tail_plan([0, 0, 1]), f).preview(r).limit,
        Limit::Direction
    );
}

#[test]
fn rx_small_close_never_relaxes_min_quantity_or_becomes_partial_after_clamping() {
    let r = Request {
        lots: 2,
        purpose: Purpose::Protect,
        ..hedge(BINANCE)
    };
    let mut p = tail_plan([0, 0, 2]);
    p.assets[0].contracts[BINANCE].min_notional = 25.;
    let mut b = setup(p, frame(0));
    assert!(b.preview(r).rx_small_ioc);
    for size in [0.25, 0.1] {
        let mut q = book(T);
        q[BINANCE].as_mut().unwrap().bid_size = size;
        assert!(b.update_book(0, q));
        let (d, order) = b.reserve(r);
        assert!(d.lots == 0 && !d.rx_small_ioc && order.is_none());
    }
    let mut p = tail_plan([0, 0, 1]);
    p.assets[0].contracts[BINANCE].min_lots = 2;
    assert_eq!(setup(p, frame(0)).preview(Request { lots: 1, ..r }).lots, 0);
    let d = setup(tail_plan([0, 0, 2]), frame(0)).preview(r);
    assert!(d.lots == 2 && d.reduce_only && !d.rx_small_ioc);
}

fn check(b: &Portfolio, r: Request, n: u32, l: Limit, at: Option<usize>) {
    let d = b.preview(r);
    assert_eq!((d.lots, d.limit, d.limited_at), (n, l, at), "{d:?}");
    if n == 0 {
        assert_eq!((d.native_atoms, d.base_atoms), (0, 0));
    }
}
#[test]
fn unit_follows_allocated_and_available_capital_and_leverage() {
    for (cap, lev, n) in [
        (1000., 3., 10),
        (2000., 3., 10),
        (500., 3., 5),
        (9., 3., 0),
        (1000., 1.5, 5),
    ] {
        let mut p = plan();
        p.limits.capital = cap;
        p.limits.leverage = lev;
        let b = setup(p, frame(0));
        assert_eq!(b.unit_lots(0), n);
        check(&b, req(GATE, 1), n, Limit::RiskUnit, None);
    }
    let mut f = frame(0);
    f.accounts[BITGET].equity = 200.;
    f.accounts[GATE].collateral = 150.;
    f.accounts[BINANCE].stress = 50.;
    assert_eq!(setup(plan(), f).unit_lots(0), 7);
}
#[test]
fn plan_requires_compatible_quantities_and_margin_bounds() {
    for i in 0..8 {
        let mut p = plan();
        let a = &mut p.assets[0];
        match i {
            0 => a.contracts[1].native_step_atoms = 3,
            1 => a.contracts[2].enabled = false,
            2 => a.contracts[0].mm_rate = 0.21,
            3 => a.base_atoms_per_lot = i64::MAX,
            4 => a.reference_gross = 0.,
            5 => p.limits.leverage = 3.01,
            6 => p.limits.depth_fraction = 1.01,
            _ => p.assets.push(p.assets[0].clone()),
        }
        assert!(Portfolio::new(p).is_err());
    }
}
#[test]
fn dual_entry_shares_unit_and_anchor_with_no_ack_credit() {
    let mut b = setup(plan(), frame(0));
    let (d, t) = b.reserve(Request {
        lots: 6,
        ..req(BITGET, 1)
    });
    let mut t = t.unwrap();
    assert_eq!(
        (d.lots, d.native_atoms, d.base_atoms),
        (6, 60_000_000, 60_000_000)
    );
    let (g, u) = b.reserve(req(GATE, 1));
    let mut u = u.unwrap();
    assert_eq!(
        (g.lots, g.native_atoms, g.base_atoms),
        (4, 800_000_000, 40_000_000)
    );
    assert_eq!(b.gross(), 202.);
    assert_eq!(b.review(&u, 100.).lots, 4);
    assert!(b.report(&mut t, 0, false));
    check(&b, req(GATE, 1), 0, Limit::RiskUnit, None);
    assert!(b.report(&mut u, 2, false));
    assert!(b.report(&mut u, 2, false));
    assert_eq!((b.fill_seq(), b.gross()), (1, 202.));
    check(&b, req(GATE, 1), 0, Limit::HedgeFirst, None);
    let (d, h) = b.reserve(hedge(BINANCE));
    let mut h = h.unwrap();
    assert_eq!(
        (d.lots, d.limit, d.gross_after),
        (2, Limit::ConfirmedNet, 202.)
    );
    check(&b, hedge(BINANCE), 0, Limit::ConfirmedNet, None);
    assert!(b.report(&mut t, 0, true));
    assert!(b.report(&mut u, 2, true));
    assert!((b.gross() - 40.4).abs() < 1e-8);
    assert!(b.report(&mut h, 2, true));
    assert!(b.report(&mut h, 2, true));
    assert_eq!(b.positions(0), Some([0, 2, -2]));
    assert!((b.gross() - 40.4).abs() < 1e-8);
    assert_eq!(b.fill_seq(), 2);
    assert!(!b.report(&mut u, 3, true));
    check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
}
#[test]
fn ledger_post_fill_im_held_until_matching_sequence() {
    let mut b = setup(plan(), frame(0));
    let (_, t) = b.reserve(req(GATE, 1));
    let free = b.balances().unwrap()[GATE].free;
    assert!(b.report(&mut t.unwrap(), 10, true));
    assert!(b.set_ws_health(GATE, true));
    assert_eq!(b.balances().unwrap()[GATE].free, free);
    assert!(b.advance(T + 10));
    assert!(!b.reconcile(frame(10)));
    let mut f = frame(10);
    f.fill_seq = 1;
    f.accounts[GATE].available = 179.;
    f.accounts[GATE].maintenance = 15.05;
    assert!(b.reconcile(f));
    let g = b.balances().unwrap()[GATE];
    assert_eq!((g.free, g.maintenance), (179., 15.05));
}
#[test]
fn protected_anchor_can_replace_reservation_and_reduce_without_flipping() {
    let mut p = plan();
    p.assets[0].initial_positions = [0, 0, 4];
    let mut f = frame(0);
    f.accounts[BINANCE].sell_open = false;
    let mut b = setup(p, f);
    let mut q = book(T);
    q[BINANCE].as_mut().unwrap().bid_size = 0.8;
    b.update_book(0, q);
    let r = Request {
        purpose: Purpose::Protect,
        ..hedge(BINANCE)
    };
    let (d, t) = b.reserve(Request { lots: 2, ..r });
    assert!(d.reduce_only);
    assert_eq!(d.lots, 2);
    assert_eq!(b.preview(r).lots, 2);
    assert_eq!(b.review(t.as_ref().unwrap(), 100.).lots, 2);
    assert!(b.report(&mut t.unwrap(), 2, true));
    assert_eq!(b.preview(r).lots, 2);
    assert_eq!(b.preview(hedge(GATE)).lots, 2);
}
#[test]
fn direction_is_checked_on_both_legs_but_reduction_can_close_only() {
    let mut f = frame(0);
    f.accounts[BINANCE].sell_open = false;
    check(
        &setup(plan(), f),
        req(GATE, 1),
        0,
        Limit::Direction,
        Some(BINANCE),
    );
    let mut p = plan();
    p.assets[0].initial_positions = [0, -4, 4];
    f.accounts[BITGET].warning = true;
    let mut b = setup(p, f);
    let r = req(GATE, 1);
    let (d, t) = b.reserve(r);
    assert!(d.reduce_only && d.anchor_reduce_only);
    assert_eq!((d.lots, d.limit), (4, Limit::NoFlip));
    assert_eq!(b.preview(r).lots, 0);
    assert_eq!(b.gross(), d.gross_before);
    assert!(b.report(&mut t.unwrap(), 4, true));
    let h = b.preview(hedge(BINANCE));
    assert!(h.reduce_only);
    assert_eq!(h.lots, 4);
    check(&b, req(BINANCE, 1), 0, Limit::Invalid, None);
}
#[test]
fn constraints_apply_to_both_real_and_reserved_legs() {
    for v in [GATE, BINANCE] {
        for (expected, n) in [
            (Limit::OrderCap, 4),
            (Limit::Inventory, 4),
            (Limit::MinOrder, 0),
            (Limit::InitialMargin, 4),
            (Limit::Maintenance, 4),
            (Limit::VenueGross, 4),
            (Limit::Leverage, 4),
        ] {
            let mut p = plan();
            let mut f = frame(0);
            let c = &mut p.assets[0].contracts[v];
            let a = &mut f.accounts[v];
            match expected {
                Limit::OrderCap => c.max_order_lots = 4,
                Limit::Inventory => c.max_inventory_lots = 4,
                Limit::MinOrder => c.min_notional = 110.,
                Limit::InitialMargin => a.available = 9.,
                Limit::Maintenance => {
                    a.maintenance = 10.;
                    a.collateral = 25.;
                }
                Limit::VenueGross => a.max_gross = 45.,
                Limit::Leverage => a.max_leverage = 45. / a.equity,
                _ => unreachable!(),
            }
            check(&setup(p, f), req(GATE, 1), n, expected, Some(v));
        }
    }
}
#[test]
fn portfolio_budgets_bind_independently() {
    for l in [
        Limit::SymbolGross,
        Limit::NetExposure,
        Limit::Basis,
        Limit::ExitCost,
        Limit::PortfolioGross,
    ] {
        let mut p = plan();
        let mut f = frame(0);
        match l {
            Limit::SymbolGross => p.assets[0].max_gross_fraction = 0.09,
            Limit::NetExposure => p.limits.max_net_fraction = 0.045,
            Limit::Basis => p.limits.basis_loss_fraction = 0.000225,
            Limit::ExitCost => p.limits.exit_loss_fraction = 0.00009,
            Limit::PortfolioGross => {
                p.limits.leverage = 0.092;
                p.assets[0].reference_gross = 92.;
            }
            _ => unreachable!(),
        }
        f.accounts[BITGET].other_gross = 1.;
        check(&setup(p, f), req(GATE, 1), 4, l, None);
    }
}
#[test]
fn reconciled_equity_cannot_be_spent_again_on_another_symbol() {
    let mut p = plan();
    p.limits.max_net_fraction = 0.15;
    let mut second = p.assets[0].clone();
    second.symbol = "AAPLUSDT".into();
    p.assets.push(second);
    let mut b = setup(p, frame(0));
    let (_, t) = b.reserve(req(GATE, 1));
    let r = Request {
        asset: 1,
        ..req(BITGET, -1)
    };
    check(&b, r, 4, Limit::NetExposure, None);
    assert!(b.report(&mut t.unwrap(), 0, true));
    check(&b, r, 10, Limit::RiskUnit, None);
}
#[test]
fn depth_is_oriented_incremental_and_invalid_quotes_cannot_resurrect() {
    let mut b = setup(plan(), frame(0));
    let mut q = book(T + 1);
    q[BINANCE].as_mut().unwrap().bid_size = 1.;
    q[BINANCE].as_mut().unwrap().ask_size = 0.6;
    assert!(b.advance(T + 1));
    assert!(b.update_book(0, q));
    check(&b, req(GATE, 1), 5, Limit::Depth, Some(BINANCE));
    check(&b, req(GATE, -1), 3, Limit::Depth, Some(BINANCE));
    let (_, t) = b.reserve(Request {
        lots: 2,
        ..req(GATE, 1)
    });
    check(&b, req(BITGET, 1), 3, Limit::Depth, Some(BINANCE));
    q[BINANCE].as_mut().unwrap().bid_size = 0.2;
    b.update_book(0, q);
    let d = b.review(t.as_ref().unwrap(), 100.);
    assert_eq!((d.lots, d.limit), (1, Limit::Depth));
    assert!(!b.update_book(0, book(T)));
    assert!(!b.update_book(0, book(T)));
    check(&b, req(GATE, 1), 0, Limit::StaleBook, Some(GATE));
    assert!(!b.update_book(0, book(T + 100)));
    assert!(b.update_book(0, q));
    b.advance(T + 500002);
    check(&b, req(GATE, 1), 0, Limit::StaleBook, Some(GATE));
}
#[test]
fn a_single_satellite_only_needs_its_own_quote_and_anchor() {
    let mut p = plan();
    p.assets[0].contracts[BITGET].enabled = false;
    let mut b = setup(p, frame(0));
    let mut q = book(T);
    q[BITGET] = None;
    assert!(b.update_book(0, q));
    check(&b, req(GATE, 1), 10, Limit::RiskUnit, None);
    check(&b, req(BITGET, 1), 0, Limit::Halt, Some(BITGET));
}
#[test]
fn three_margin_conventions_lock_the_whole_portfolio_and_need_two_new_updates() {
    for v in [GATE, BITGET, BINANCE] {
        let mut f = frame(0);
        f.accounts[v].native = match v {
            GATE => Native::GateUA { r_percent: 190. },
            BITGET => Native::BitgetUTA {
                effective_equity: 19.,
            },
            _ => Native::BinanceRXPM { uni_mmr: 1.9 },
        };
        let mut b = setup(plan(), f);
        let r = req(GATE, 1);
        check(&b, r, 0, Limit::JointLock, Some(v));
        b.advance(T + 1);
        assert!(b.reconcile(frame(1)));
        assert!(b.reconcile(frame(1)));
        assert!(b.set_ws_health(v, true));
        check(&b, r, 0, Limit::JointLock, Some(v));
        b.advance(T + 2);
        assert!(b.reconcile(frame(2)));
        assert_eq!(b.preview(r).lots, 10);
    }
}
#[test]
fn transfer_never_extends_credit_and_takeover_blocks_even_reduction() {
    let mut f = frame(0);
    f.transfer_pending = true;
    f.accounts[GATE].extra_debit = 150.;
    let b = setup(plan(), f);
    assert_eq!(b.unit_lots(0), 8);
    assert_eq!(b.preview(req(GATE, 1)).limit, Limit::JointLock);
    let mut p = plan();
    p.assets[0].initial_positions = [0, 5, 0];
    f.accounts[GATE].takeover = true;
    check(&setup(p, f), hedge(GATE), 0, Limit::Halt, Some(GATE));
}
#[test]
fn invalid_or_stale_frames_have_no_fallback() {
    for i in 0..10 {
        let mut f = frame(0);
        match i {
            0 => f.accounts[0].native = f.accounts[1].native,
            1 => f.accounts[1].verified_one_way = false,
            2 => f.accounts[2].ts_us += 1,
            3 => f.reconciled = false,
            4 => f.accounts[2].maintenance = 0.,
            5 => f.accounts[2].reconciled_us = 0,
            6 => f.accounts[1].reconciled_us += 1,
            7 => f.accounts[2].ws_healthy = false,
            8 => f.accounts[2].recovery_ready = false,
            _ => f.fill_seq = 1,
        }
        let mut b = Portfolio::new(plan()).unwrap();
        b.advance(T);
        assert!(!b.reconcile(f));
        assert_eq!(b.unit_lots(0), 0);
        check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
    }
    let mut b = setup(plan(), frame(0));
    b.advance(frame(0).valid_until_us.unwrap() + 1);
    check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
    assert!(!b.advance(T));
    let mut p = plan();
    p.assets[0].valid_until_us = T + 1;
    let mut b = setup(p, frame(0));
    b.advance(T + 2);
    check(&b, req(GATE, 1), 0, Limit::ExpiredPlan, None);
}

#[test]
fn live_stream_has_no_account_countdown_but_disconnect_still_blocks_entry() {
    let mut p = plan();
    p.limits.reconcile_ttl_us = 0;
    p.assets[0].valid_until_us = T + 901_000_000;
    let mut f = frame(0);
    f.valid_until_us = None;
    let mut b = setup(p, f);
    for dt in [30_000_000, 45_000_000, 60_000_001, 880_000_000] {
        assert!(b.advance(T + dt));
        assert!(b.update_book(0, book(T + dt)));
        assert_eq!(b.preview(req(GATE, 1)).lots, 10);
        assert!(b.account_trusted(BINANCE));
    }
    assert!(b.set_ws_health(BINANCE, false));
    assert!(!b.account_trusted(BINANCE));
    assert_eq!(b.preview(req(GATE, 1)).lots, 0);
}

#[test]
fn replay_cannot_claim_live_stream_coverage() {
    let row: serde_json::Value = serde_json::from_str(
        include_str!("../../../scripts/fair_cross/sizing_tape.jsonl")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let mut f = row["input"]["frame"].clone();
    f["valid_until_us"] = serde_json::Value::Null;
    assert!(serde_json::from_value::<Frame>(f.clone()).is_err());
    f.as_object_mut().unwrap().remove("valid_until_us");
    assert!(serde_json::from_value::<Frame>(f).is_err());
    let mut p = plan();
    p.limits.reconcile_ttl_us = 0;
    let mut b = Portfolio::new(p).unwrap();
    assert!(b.advance(T));
    assert!(!b.reconcile(frame(0)));
}

#[test]
fn replay_requires_account_coverage_even_with_a_healthy_stream() {
    let mut p = plan();
    let deadline = 30_000_000;
    p.limits.reconcile_ttl_us = deadline;
    let mut b = setup(p, frame(0));
    for dt in [3_000_001, 15_000_001, deadline] {
        assert!(b.advance(T + dt));
        assert!(b.set_ws_health(BINANCE, true));
        assert!(b.update_book(0, book(T + dt)));
        let d = b.preview(req(GATE, 1));
        assert_eq!((d.lots, d.frame_us), (10, T));
    }
    assert!(b.advance(T + deadline + 1));
    assert!(b.set_ws_health(BINANCE, true));
    check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
    // 其他两所核账成功。RX 只收到了新的风险推送，不能借此延期。
    let mut f = frame(deadline + 1);
    f.accounts[BINANCE].reconciled_us = T;
    assert!(!b.reconcile(f));
    assert!(!b.account_trusted(BINANCE));
    assert!(b.account_trusted(GATE));
    assert!(b.balances().is_none());
    assert!(b.advance(T + deadline + 2));
    assert!(b.reconcile(frame(deadline + 2)));
    assert_eq!(b.preview(req(GATE, 1)).lots, 10);
}

#[test]
fn websocket_reconnect_needs_a_new_full_check_on_that_venue() {
    let mut b = setup(plan(), frame(0));
    assert!(!b.set_ws_health(3, true));
    assert!(!b.account_trusted(3));
    assert!(b.advance(T + 1));
    assert!(b.set_ws_health(BINANCE, false));
    assert!(b.account_trusted(GATE));
    assert!(!b.account_trusted(BINANCE));
    check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
    // 断开期间即使收到完整核验，也不能解除 WS 禁开。
    assert!(!b.reconcile(frame(1)));
    assert!(b.advance(T + 3));
    assert!(b.set_ws_health(BINANCE, true));
    let mut partial = frame(3);
    partial.accounts[BINANCE].reconciled_us = T + 2;
    assert!(!b.reconcile(partial));
    assert!(!b.account_trusted(BINANCE));
    assert!(b.account_trusted(GATE));
    assert!(b.advance(T + 4));
    let mut recovered = frame(4);
    // 其他所没有业务变化，不要求它们重复推送两次。
    recovered.accounts[..2].copy_from_slice(&partial.accounts[..2]);
    recovered.accounts[BINANCE].recovery_ready = false;
    assert!(!b.reconcile(recovered));
    assert!(!b.account_trusted(BINANCE));
    assert!(b.advance(T + 5));
    assert!(b.set_ws_health(BINANCE, true));
    recovered.ts_us += 1;
    recovered.accounts[BINANCE].recovery_ready = true;
    assert!(b.reconcile(recovered));
    assert!(b.account_trusted(BINANCE));
    assert_eq!(b.preview(req(GATE, 1)).lots, 10);
}

#[test]
fn frame_deadline_and_fill_watermark_cannot_be_bypassed_by_healthy_streams() {
    let mut f = frame(0);
    f.valid_until_us = Some(T + 100);
    let mut b = setup(plan(), f);
    assert!(b.advance(T + 101));
    assert!(b.set_ws_health(BINANCE, true));
    assert!(!b.account_trusted(GATE));
    check(&b, req(GATE, 1), 0, Limit::StaleAccount, None);
    let mut bad = frame(101);
    bad.fill_seq = 1;
    assert!(!b.reconcile(bad));
    assert!(!b.account_trusted(GATE));
    assert!(b.reconcile(frame(101)));
    assert!(b.account_trusted(GATE));
}

#[test]
fn disconnected_frame_is_not_itself_proof_of_post_reconnect_reconciliation() {
    let mut b = setup(plan(), frame(0));
    let mut f = frame(1);
    f.accounts[GATE].ws_healthy = false;
    assert!(b.advance(T + 1));
    assert!(!b.reconcile(f));
    assert!(b.account_trusted(BINANCE));
    f.ts_us += 1;
    f.accounts[GATE].ws_healthy = true;
    assert!(b.advance(T + 2));
    assert!(!b.reconcile(f));
    assert!(!b.account_trusted(GATE));
    assert!(b.advance(T + 3));
    assert!(b.reconcile(frame(3)));
}

#[test]
fn rx_depth_uses_exit_side_before_checking_the_resized_minimum() {
    let mut p = plan();
    let a = &mut p.assets[0];
    a.rx_small_ioc = RxSmallIoc::Both;
    a.base_atoms_per_lot = 1_000_000;
    let c = &mut a.contracts[BINANCE];
    c.native_atoms_per_lot = 1_000_000;
    c.native_step_atoms = 1_000_000;
    c.min_notional = 5.;
    let x = Top {
        bid: 139.95,
        ask: 139.96,
        bid_size: 4.,
        ask_size: 0.04,
        source_us: T,
    };
    // SPCX: 0.04 would pass the minimum without depth. At 0.02 it cannot open.
    assert_eq!(
        a.rx_prehedge(18, -1, x, 0.5),
        Err(PreHedgeBlock::BelowMinimum)
    );
    let y = Top {
        bid: 35.25,
        ask: 35.26,
        ask_size: 0.43,
        ..x
    };
    let size = a.rx_prehedge(127, -1, y, 0.5).unwrap();
    assert!(size.clipped());
    assert_eq!(size.lots(), 21);
    assert_eq!(a.rx_prehedge(127, 1, y, 0.5).unwrap().lots(), 31);
    assert_eq!(a.rx_prehedge(127, -1, y, 0.75).unwrap().lots(), 31);
    assert_eq!(
        a.rx_prehedge(
            127,
            -1,
            Top {
                ask_size: 0.019,
                ..y
            },
            0.5
        ),
        Err(PreHedgeBlock::Depth)
    );
    for bad in [0., -0.1, f64::NAN, 1.1] {
        assert_eq!(a.rx_prehedge(127, -1, y, bad), Err(PreHedgeBlock::Depth));
    }
    a.contracts[BINANCE].max_order_lots = 21;
    assert_eq!(a.rx_prehedge(127, -1, y, 0.5).unwrap().lots(), 21);
    assert_eq!(
        a.rx_prehedge(127, -1, y, 0.75),
        Err(PreHedgeBlock::OrderCap)
    );
    a.rx_small_ioc = RxSmallIoc::Disabled;
    assert_eq!(
        a.rx_prehedge(127, -1, y, 0.5),
        Err(PreHedgeBlock::OrphanGrid)
    );
}

#[test]
fn prehedge_reservation_never_changes_the_scored_lots() {
    let mut b = setup(plan(), frame(0));
    let mut parent = b.reserve(req(BITGET, -1)).1.unwrap();
    let scored = b.rx_prehedge(0, 10, 1).unwrap().unwrap();
    assert_eq!(scored.lots(), 2);
    let r = Request {
        lots: scored.lots(),
        purpose: Purpose::PreHedge,
        ..req(BINANCE, 1)
    };
    assert!(scored.matches(r));
    assert!(!scored.matches(Request { lots: 1, ..r }));
    assert!(!scored.matches(Request { price: 100.01, ..r }));
    let mut q = book(T + 1);
    q[BINANCE].as_mut().unwrap().bid_size = 0.3;
    assert!(b.advance(T + 1) && b.update_book(0, q));
    assert_eq!(b.preview(r).lots, 1);
    let (decision, ticket) = b.reserve(r);
    assert_eq!((decision.limit, decision.lots), (Limit::Depth, 0));
    assert!(ticket.is_none());
    let revised = b.rx_prehedge(0, 10, 1).unwrap().unwrap();
    assert_eq!(revised.lots(), 1);
    let mut child = b
        .reserve(Request {
            lots: revised.lots(),
            ..r
        })
        .1
        .unwrap();
    assert!(b.report(&mut child, 0, true) && b.report(&mut parent, 0, true));
}
