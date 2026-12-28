use fair_cross::{midnight, spread::*, Top};
fn history() -> History {
    History {
        days: 3,
        starts: 30,
        low: 3,
        high: 3,
        low_flip: 1,
        high_flip: 2,
        width_bp: Some(12.),
        selected: true,
    }
}
fn schedule() -> Schedule {
    let t = midnight("2026-09-30").unwrap();
    Schedule {
        day: "2026-09-30".into(),
        history_days: [
            "2026-09-23",
            "2026-09-24",
            "2026-09-25",
            "2026-09-28",
            "2026-09-29",
        ]
        .map(String::from),
        windows: vec![Window {
            symbol: "A".into(),
            venue: 1,
            start_us: t,
            end_us: t + 9,
            history: history(),
        }],
    }
}
#[test]
fn two_sided_history_and_aligned_slow_center() {
    let t = midnight("2026-09-30").unwrap();
    let table = schedule().prepare(&["B", "A"], t).unwrap();
    assert!(table.get(1, 1, t - 1).is_none());
    assert!(table.get(1, 1, t + 9).is_none());
    assert!(table.get(0, 1, t).is_none());
    assert!(table.get(1, 0, t).is_none());
    let h = table.get(1, 1, t);
    let p = Spread::observe(h, Some(-6.), -10.).unwrap();
    assert_eq!(p.regime, Regime::TwoSided);
    assert_eq!(p.deviation_bp, Some(-4.));
    assert_eq!(p.preference(1), Some(true));
    assert_eq!(p.preference(-1), Some(false));
    assert_eq!(Spread::observe(h, None, 3.).unwrap().preference(1), None);
    assert_eq!(
        Spread::observe(None, Some(0.), -4.).unwrap().preference(1),
        None
    );
    assert_eq!(
        History {
            days: 2,
            ..history()
        }
        .regime(),
        Regime::Insufficient
    );
    assert_eq!(
        History {
            low: 2,
            ..history()
        }
        .regime(),
        Regime::Asymmetric
    );
    assert_eq!(
        History {
            high_flip: 0,
            ..history()
        }
        .regime(),
        Regime::Unconfirmed
    );
}
#[test]
fn malformed_future_or_overlapping_spread_plan_rejected() {
    let t = midnight("2026-09-30").unwrap();
    let bad = |s: Schedule| assert!(s.prepare(&["A"], t).is_err());
    let mut s = schedule();
    s.history_days[4] = s.day.clone();
    bad(s);
    let mut s = schedule();
    s.windows[0].history.low_flip = 0;
    bad(s);
    let mut s = schedule();
    s.windows[0].venue = 2;
    bad(s);
    let mut s = schedule();
    s.windows.extend(schedule().windows);
    bad(s);
    assert!(schedule().prepare(&["A"], t - 1).is_err());
}
#[test]
fn entry_cash_is_size_weighted_only_on_increases() {
    let mut c = PositionCost::default();
    c.update(3, 3, Some((100., -0.5)));
    c.update(1, 4, Some((104., -0.5)));
    c.update(-2, 2, Some((300., 1.)));
    assert!((c.cash(2).unwrap() + 101. * 0.99995).abs() < 1e-10);
    assert_eq!(c.cash(4), None);
    c.update(1, 3, None);
    c.update(1, 4, Some((100., 0.)));
    assert!(c.cash(4).is_none());
    c.update(-4, 0, None);
    c.update(-1, -1, Some((50., 2.)));
    assert!((c.cash(-1).unwrap() - 49.99).abs() < 1e-10);
    c.update(2, 1, Some((50., 0.)));
    assert!(c.cash(1).is_none());
}
#[test]
fn mixed_inventory_remains_uncertain_through_partial_release() {
    let mut c = PairCosts::default();
    let fill = Some((100., 0.));
    c.update(1, 2, [0, 2, 0], fill);
    assert!(c.entry(1, [0, 2, 0]).is_none());
    c.update(2, -2, [0, 2, -2], fill);
    assert_eq!(c.entry(1, [0, 2, -2]), Some(0.));
    c.update(0, 1, [1, 2, -2], fill);
    c.update(0, -1, [0, 2, -2], fill);
    assert!(c.entry(1, [0, 2, -2]).is_none());
    c.update(1, -2, [0, 0, -2], fill);
    c.update(2, 2, [0; 3], fill);
    c.update(0, -1, [-1, 0, 0], fill);
    c.update(2, 1, [-1, 0, 1], fill);
    assert_eq!(c.entry(0, [-1, 0, 1]), Some(0.));
}
#[test]
fn round_trip_requires_both_scenarios_depth_and_strict_buffer() {
    let exit = || Exit {
        side: -1,
        quantity: 0.5,
        sat_price: 100.,
        rx: Top {
            bid: 100.02,
            ask: 100.04,
            bid_size: 1.,
            ask_size: 0.5,
            source_us: 1,
        },
        sat_maker_bp: -0.5,
        rx_maker_bp: -0.2,
        rx_taker_bp: 0.88,
        funding_reserve_bp: 0.2,
        buffer_bp: 0.4,
    };
    let rt = exit().estimate(0.10).unwrap();
    assert!(rt.clears && rt.depth_ok && !rt.applied);
    assert!((rt.taker_bp - (10. - 4. + 0.5 - 0.88 * 1.0004 - 0.2)).abs() < 1e-9);
    assert!(
        !Exit {
            quantity: 0.6,
            ..exit()
        }
        .estimate(0.1)
        .unwrap()
        .clears
    );
    assert!(
        !Exit {
            buffer_bp: rt.taker_bp,
            ..exit()
        }
        .estimate(0.1)
        .unwrap()
        .clears
    );
    let rt = exit().estimate(0.04).unwrap();
    assert!(rt.maker_bp > 0.4 && !rt.clears);
    assert!(exit().estimate(f64::NAN).is_none());
}
