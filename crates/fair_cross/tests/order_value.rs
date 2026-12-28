#[allow(dead_code)]
mod common;
use common::*;
use fair_cross::{midnight, order_value::*, DAY_US};
use serde_json::{json, Value};
fn input() -> Value {
    let d = midnight("2026-12-28").unwrap();
    json!({"day":"2026-12-28","days":["2026-09-23","2026-09-24","2026-09-25","2026-09-28","2026-09-29"],
    "opens":[d+9*3_600_000_000i64],"ivp":[{"symbol":"AAPLUSDT","trained_us":d,"through_us":d-8*DAY_US,
      "beta":[0.,0.,0.,0.],"gamma":[0.,1.,0.,0.],"proxy":true,"center":0.,"values":vec![1.;192]}],
    "joint":[750,20],"cells":vec![[500.,0.25,-1.4,0.02,0.75,5.];576],"fifo":vec![[500.,0.03,0.25,0.1,3.];96]})
}
fn prepare(x: Value) -> anyhow::Result<Tables> {
    let p: Profile = serde_json::from_value(x)?;
    p.prepare(&["AAPLUSDT", "XAUUSDT"], midnight("2026-12-28").unwrap())
}
#[test]
fn future_or_malformed_calibrations_fail_before_binding() {
    for i in 0..5 {
        let mut x = input();
        match i {
            0 => x["ivp"][0]["through_us"] = json!(midnight("2026-12-21").unwrap()),
            1 => x["days"][4] = json!("2026-12-28"),
            2 => x["fifo"][0][1] = json!(1.01),
            3 => x["joint"][1] = json!(900),
            _ => x["cells"][0][4] = json!(-0.1),
        }
        assert!(prepare(x).is_err())
    }
}
#[test]
fn proxy_only_in_extended_session_and_no_clock_lookahead() {
    let t = prepare(input()).unwrap();
    let mut h = History::default();
    let d = midnight("2026-12-28").unwrap() + 9 * 3_600_000_000i64;
    let observe = |h: &mut History, i, at| h.observe(&t, i, at, book(at, 100.), Some([0.75, 0.]));
    assert!(observe(&mut h, 0, d - 10).ivp_bp.is_none());
    assert!(observe(&mut h, 0, d).ivp_bp.is_none());
    let f = observe(&mut h, 0, d + 50_000);
    assert!(f.proxy);
    assert_eq!(f.ivp_bp, Some(0.75));
    assert!(observe(&mut h, 1, d + 55_000).ivp_bp.is_none());
    let start = d + 66 * 300_000_000i64;
    observe(&mut h, 0, start);
    let r = observe(&mut h, 0, start + 50_000);
    assert!(!r.proxy && r.ivp_bp.is_some());
    assert!(observe(&mut h, 0, d + 192 * 300_000_000i64)
        .ivp_bp
        .is_none());
}
#[test]
fn fifo_external_decreases_are_not_counted_twice() {
    let mut q = Fifo::join(book(1_000, 100.), 1, 2_000);
    assert!(!q.print(1_500, 0.1));
    assert_eq!(q.ahead, 3.);
    assert!(q.print(2_500, 1.));
    assert!(q.level(2_600, 2.));
    assert_eq!(q.ahead, 2.);
    assert!(!q.print(2_550, 1.));
    assert_eq!(q.ahead, 2.);
    assert!(q.level(4_000, 5.) && q.level(4_200, 3.));
    assert_eq!(q.ahead, 2.);
    assert!(q.print(4_500, 2.));
    assert!(q.later);
    let r = prepare(input())
        .unwrap()
        .ahead(1, q, 2., 3., false)
        .unwrap();
    assert_eq!(r.cell, 78);
    assert!(r.allow);
}
#[test]
fn order_value_hysteresis_and_hit_loss_are_disjoint() {
    let tab = prepare(input()).unwrap();
    let f = Factors {
        move10_bp: Some(-2.),
        peer_z: Some(-2.),
        peer_bp: Some(-0.3),
        ..Default::default()
    };
    let v = tab
        .score(
            f,
            Candidate {
                venue: 0,
                side: 1,
                width_bp: 1.,
                cover_bp: 1.,
                queue_ratio: 2.,
                margin_bp: 1.5,
                buffer_bp: 0.4,
                weight: 0.5,
                other_weight: 0.5,
                review: true,
            },
        )
        .unwrap();
    assert_eq!(v.cell, 289);
    assert!((v.joint_bp - 0.1).abs() < 1e-9 && (v.value_bp - 0.1125).abs() < 1e-9);
    assert!(v.peer_cancel && (v.risk_bp - 0.06).abs() < 1e-8);
}

#[test]
fn peer_uses_previous_groups_only_and_never_counts_satellite_ticks() {
    let t = prepare(input()).unwrap();
    let mut h = History::default();
    let day = midnight("2026-12-28").unwrap();
    for i in 0..256 {
        let at = day + i * 1000;
        for n in 0..4 {
            let z = h.observe(
                &t,
                1,
                at + n * 20,
                book(at, 100.),
                Some([0., if n == 0 { 9. } else { (i % 2) as f64 }]),
            );
            assert!(z.peer_z.is_none());
        }
    }
    let now = day + 256_000;
    for n in 0..4 {
        let z = h.observe(&t, 1, now + n * 20, book(now, 100.), Some([0., -1.]));
        assert!((z.peer_z.unwrap() + 3.).abs() < 1e-8);
    }
}

#[test]
fn discovery_prices_only_the_uncovered_part_of_hedge_cost() {
    use fair_cross::discovery::{Forecast, Signal};
    let signal = Signal {
        shared_bp: 0.,
        at_us: time(),
        until_us: time() + 100_000,
        bn_rotation: -1,
        venue_rotation: 1,
        forecast: Forecast {
            labels: 600,
            prior_checks: 340,
            reference_bp: [1., -1.],
            common_bp: [0., 0.],
            flow_bp: [2., -2.],
            venue_bp: [1., -1.],
            worse_bp: [4., -4.],
            validated: [true, true],
        },
    };
    assert!(signal.cost(time() - 1, 1).is_none());
    assert!(signal.cost(time() + 100_000, 1).is_none());
    assert_eq!(signal.cost(time(), -1).unwrap().worse_bp, -4.);
    assert!(signal.cost(time(), 0).is_none());
    let waiting = signal.cost(time(), 1).unwrap();
    let f = Factors {
        ivp_bp: Some(-0.5),
        ..Default::default()
    };
    let c = || Candidate {
        venue: 0,
        side: 1,
        width_bp: 1.,
        cover_bp: 1.,
        queue_ratio: 1.,
        margin_bp: 2.,
        buffer_bp: 0.4,
        weight: 1.,
        other_weight: 0.,
        review: false,
    };
    let base = prepare(input()).unwrap();
    let plain = base.score(f, c()).unwrap();
    let record = base.revalue(f, c(), Some(waiting)).unwrap();
    let covered = Signal {
        shared_bp: -2.,
        ..signal
    }
    .cost(time(), 1);
    assert_eq!(
        base.revalue(f, c(), covered).unwrap().discovery_penalty_bp,
        0.
    );
    // 4 - (1 + 0.5 IVP) - (0.4 buffer + 1 conditional loss) = 1.1
    assert!((record.discovery_penalty_bp - 1.1).abs() < 1e-12);
    assert_eq!(record.value_bp, plain.value_bp);
    assert!(record.alternative_value_bp < 0. && !record.discovery_applied);
    let mut x = input();
    x["apply_discovery"] = json!(true);
    let tab = prepare(x.clone()).unwrap();
    let applied = tab.revalue(f, c(), Some(waiting)).unwrap();
    assert_eq!(applied.value_bp, record.alternative_value_bp);
    assert!(applied.discovery_applied);
    let mut w = waiting;
    w.validated = false;
    assert_eq!(
        tab.revalue(f, c(), Some(w)).unwrap().value_bp,
        plain.value_bp
    );
    x["cells"][plain.cell][0] = json!(199);
    assert_eq!(
        prepare(x)
            .unwrap()
            .revalue(f, c(), Some(waiting))
            .unwrap()
            .discovery_penalty_bp,
        0.
    );
}
