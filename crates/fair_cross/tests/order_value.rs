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
    "fifo_depth_rule":"headroom_v1","fifo_depth_fraction":0.5,"joint":[750,20],"cells":vec![[500.,0.25,-1.4,0.02,0.75,5.];576],"fifo":vec![[500.,0.03,0.25,0.1,3.];96]})
}
fn sized() -> fair_cross::sizing::PreHedgeSize {
    let plan: fair_cross::sizing::Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    plan.assets[0]
        .rx_prehedge(
            20,
            1,
            fair_cross::Top {
                bid_size: 1.5,
                ..book(1_000, 100.)
            },
            0.5,
        )
        .unwrap()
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
        .ahead(1, q, 2., sized(), false)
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
            spectral: None,
            localized: None,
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
    x["apply_spectrum"] = json!(true);
    assert!(prepare(x.clone()).is_err());
    x["apply_spectrum"] = json!(false);
    x["apply_discovery"] = json!(true);
    let tab = prepare(x.clone()).unwrap();
    let applied = tab.revalue(f, c(), Some(waiting)).unwrap();
    assert_eq!(applied.value_bp, record.alternative_value_bp);
    assert!(applied.discovery_applied);
    let mut candidate = signal;
    let spectral = fair_cross::discovery::SpectralForecast {
        labels: 400,
        prior_checks: 256,
        energy_worse_bp: [4.5, -4.5],
        full_worse_bp: [5., -5.],
        validated: [true, false],
    };
    candidate.forecast.spectral = Some(spectral);
    let score = |t: &Tables, s: Signal| t.revalue(f, c(), s.cost(time(), 1)).unwrap();
    let shadow = score(&tab, candidate);
    assert_eq!(shadow.value_bp, applied.value_bp);
    assert!(!shadow.spectrum_applied);
    assert!((shadow.spectrum_penalty_bp - 1.).abs() < 1e-12);
    x["apply_spectrum"] = json!(true);
    let enabled = prepare(x.clone()).unwrap();
    let live = score(&enabled, candidate);
    assert_eq!(live.value_bp, shadow.spectrum_value_bp);
    assert!(live.spectrum_applied && live.discovery_applied);
    assert!((applied.edge_bp - live.edge_bp - 1.).abs() < 1e-12);
    // 同一成本位置只用通过验证的局部预测，不能把 1 秒和 160 ms 的残差累加。
    for (prior_checks, full, selected, expected) in [
        (255, 6., false, 1.),
        (256, 6., true, 2.),
        (256, 4.25, true, 0.25),
        (256, 2., true, 0.),
        (256, f64::NAN, false, 1.),
    ] {
        let mut local = candidate;
        local.forecast.localized = Some(fair_cross::discovery::SpectralForecast {
            prior_checks,
            full_worse_bp: [full, 0.],
            ..spectral
        });
        let v = score(&enabled, local);
        assert_eq!(v.waiting.unwrap().local_selected, selected);
        assert!((v.spectrum_penalty_bp - expected).abs() < 1e-12);
        assert!((applied.edge_bp - v.edge_bp - expected).abs() < 1e-12);
        assert_eq!(score(&tab, local).value_bp, applied.value_bp);
    }
    // 原预测在覆盖内，只有 5 - (2.9 + 1.5) 未被覆盖。
    let partial = score(
        &enabled,
        Signal {
            shared_bp: -1.5,
            ..candidate
        },
    );
    assert!(!partial.discovery_applied && partial.spectrum_applied);
    assert!((partial.spectrum_penalty_bp - 0.6).abs() < 1e-12);
    let covered = score(
        &enabled,
        Signal {
            shared_bp: -3.,
            ..candidate
        },
    );
    assert_eq!(covered.value_bp, plain.value_bp);
    for (labels, checks, full) in [
        (255, 300, 5.),
        (300, 255, 5.),
        (300, 300, 3.),
        (300, 300, f64::NAN),
    ] {
        let mut s = candidate;
        s.forecast.spectral = Some(fair_cross::discovery::SpectralForecast {
            labels,
            prior_checks: checks,
            full_worse_bp: [full; 2],
            ..spectral
        });
        assert_eq!(score(&enabled, s).value_bp, applied.value_bp);
    }
    let mut unqualified = candidate;
    unqualified.forecast.validated[0] = false;
    assert_eq!(score(&enabled, unqualified).value_bp, plain.value_bp);
    assert!(
        !candidate
            .cost(time(), -1)
            .unwrap()
            .spectral
            .unwrap()
            .validated
    );
    assert!(candidate.cost(time() + 100_000, 1).is_none());
    let archived = serde_json::to_value(signal).unwrap();
    assert!(archived["forecast"].get("spectral").is_none());
    assert!(serde_json::from_value::<Signal>(archived)
        .unwrap()
        .forecast
        .spectral
        .is_none());
    let mut w = waiting;
    w.validated = false;
    assert_eq!(
        tab.revalue(f, c(), Some(w)).unwrap().value_bp,
        plain.value_bp
    );
    x["cells"][plain.cell][0] = json!(199);
    assert_eq!(
        score(&prepare(x.clone()).unwrap(), candidate).value_bp,
        plain.value_bp + plain.loss_bp * plain.fraction
    );
    assert_eq!(
        prepare(x)
            .unwrap()
            .revalue(f, c(), Some(waiting))
            .unwrap()
            .discovery_penalty_bp,
        0.
    );
}

#[test]
fn fifo_checks_only_monotone_changes_and_rejects_stale_or_bad_progress_profiles() {
    let mut q = Fifo::join(book(1_000, 100.), 1, 2_000);
    assert!(!q.checkpoint(2.));
    assert!(q.print(3_000, 0.5));
    assert!(!q.checkpoint(2.));
    assert!(q.print(3_000, 0.5));
    assert!(q.checkpoint(2.) && !q.progress);
    assert!(q.print(3_000, 0.5));
    assert!(!q.checkpoint(2.));
    assert!(q.print(3_000, 0.5));
    assert!(q.checkpoint(2.) && q.progress);
    // 原始查表不能把后续状态当成首次样本。
    assert!(prepare(input())
        .unwrap()
        .ahead(1, q, 2., sized(), false)
        .is_none());
    assert!(q.print(4_000, 0.3));
    assert!(q.checkpoint(2.));
    assert!(q.level(4_100, 0.1));
    assert!(!q.print(4_100, 0.1));
    assert!(q.print(4_200, 0.2));
    assert!(q.checkpoint(2.));
    assert!(q.print(5_000, 1.));
    assert!(!q.checkpoint(2.));
    for invalid in [json!([]), json!(vec![[500., 1.1, 0.5, 0.1, 2.]; 96])] {
        let mut x = input();
        x["fifo_progress"] = invalid;
        assert!(prepare(x).is_err());
    }
}

#[test]
fn fifo_needs_the_same_sizing_calibration_and_uses_resized_depth() {
    use fair_cross::sizing::{Plan, RxSmallIoc, BINANCE};
    let mut p: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    let a = &mut p.assets[0];
    a.rx_small_ioc = RxSmallIoc::Both;
    a.base_atoms_per_lot = 1_000_000;
    a.contracts[BINANCE].native_atoms_per_lot = 1_000_000;
    a.contracts[BINANCE].native_step_atoms = 1_000_000;
    a.contracts[BINANCE].min_notional = 5.;
    let top = fair_cross::Top {
        bid: 35.25,
        ask: 35.26,
        ask_size: 0.43,
        ..book(1_000, 35.25)
    };
    let size = a.rx_prehedge(127, -1, top, 0.5).unwrap();
    let mut q = Fifo::join(top, 1, 2_000);
    assert!(q.print(3_000, 4.25) && q.checkpoint(1.27));
    let mut profile = input();
    profile["fifo"][50][2] = json!(-0.5);
    let pred = prepare(profile.clone())
        .unwrap()
        .ahead(1, q, 1.27, size, false)
        .unwrap();
    assert_eq!((pred.cell, pred.size.lots(), pred.allow), (50, 21, false));
    assert!(pred.size.clipped() && !pred.size.has_depth_headroom());
    // 同样报 0.21，深度可再容纳完整一步时进入下一档。
    let room = a
        .rx_prehedge(
            87,
            -1,
            fair_cross::Top {
                ask_size: 0.44,
                ..top
            },
            0.5,
        )
        .unwrap();
    assert!(room.has_depth_headroom() && !room.clipped());
    let other = prepare(profile.clone())
        .unwrap()
        .ahead(1, q, 0.87, room, false)
        .unwrap();
    assert_eq!((other.cell, other.size.lots(), other.allow), (54, 21, true));
    for rule in [Value::Null, json!("unknown")] {
        let mut stale = profile.clone();
        stale["fifo_depth_rule"] = rule;
        assert!(prepare(stale)
            .unwrap()
            .ahead(1, q, 1.27, size, false)
            .is_none());
    }
    for f in [Value::Null, json!(0.3)] {
        profile["fifo_depth_fraction"] = f;
        assert!(prepare(profile.clone())
            .unwrap()
            .ahead(1, q, 1.27, size, false)
            .is_none());
    }
    profile["fifo_depth_fraction"] = json!(1.01);
    assert!(prepare(profile).is_err());
}
