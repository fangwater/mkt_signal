use fair_cross::{
    decision::Test, execution_models::*, midnight, Coefficients, Forecast, Top, Touch,
};
fn profile() -> Profile {
    serde_json::from_str(include_str!(
        "../../../scripts/fair_cross/execution-models.json"
    ))
    .unwrap()
}
fn start() -> i64 {
    midnight("2026-12-27").unwrap()
}
fn context(side: i8, unwind: bool) -> Context {
    let now_us = start();
    let sat = Top {
        source_us: now_us - 2250,
        bid: 100.03,
        ask: 100.05,
        bid_size: 5.,
        ask_size: 3.,
    };
    let bn = Top {
        source_us: now_us - 1500,
        bid: 99.99,
        ask: 100.01,
        bid_size: 9.,
        ask_size: 1.,
    };
    let (at, other, h) = if side > 0 {
        (sat.bid, sat.ask, bn.ask)
    } else {
        (sat.ask, sat.bid, bn.bid)
    };
    Context {
        now_us,
        side,
        sat,
        bn,
        qty: 2.,
        binance_bp: 2.,
        test: Test::with_fees(side, 100., at, other, h, [-0.5, -0.2], 0.4),
        taker_bp: 1.75,
        funding_bp: Some(0.2),
        unwind,
        may_defer: true,
    }
}
#[test]
fn invalid_distribution_or_future_fit_rejected() {
    assert!(profile().prepare(midnight("2026-08-31").unwrap()).is_err());
    for i in 0..6 {
        let mut p = profile();
        match i {
            0 => p.gate.gmm.rates[1][1] = [0.8, 0.4, 0.],
            1 => p.bitget.gmm.prior[2] = 0.,
            2 => p.gate.holding.beta = 0.,
            3 => p.bitget.gmm.scale[0] = f64::NAN,
            4 => p.bitget.gmm.var[1][2] = 0.,
            _ => p.gate.horizon_ms = 17,
        }
        assert!(p.prepare(start()).is_err());
    }
}
#[test]
fn both_sides_match_independent_python_scores() {
    let models = profile().prepare(start()).unwrap();
    let mut m = State::default();
    m.update(
        start(),
        5,
        Observation {
            basis_bp: Some(0.5),
            transmission: None,
        },
    );
    for (v, s, p, residual, tail) in [
        (0, 1, 0.0011794936649983, 0.919967707735685, 0.),
        (0, -1, 0.06700151900938, 3.304179062761986, 1.30069059443834),
        (1, 1, 0.352927061924226, 2.53972800207874, 0.),
        (1, -1, 0.804807785257678, 3.34359236399824, 2.26816086483522),
    ] {
        let model: &Model = &models[v];
        let g = model
            .score(m, context(s, false))
            .unwrap()
            .protection
            .unwrap();
        assert!((g.posterior[1] - p).abs() < 1e-10);
        assert!((g.posterior.iter().sum::<f64>() - 1.).abs() < 1e-12);
        let w = model.score(m, context(s, true)).unwrap().waiting.unwrap();
        assert!((w.residual_bp - residual).abs() < 1e-9 && (w.tail_bp - tail).abs() < 1e-9);
        assert!((w.recovery_bp - f64::from(s) * 3.5 * w.response_5s).abs() < 1e-10);
        assert!(
            (w.value_bp.unwrap() - (w.recovery_bp - w.opportunity_bp + residual - tail + 0.2))
                .abs()
                < 1e-9
        );
        assert!(w.opportunity_bp > 4.2 && w.opportunity_bp < 4.3);
    }
}
#[test]
fn unknowns_do_not_block_orders() {
    let mut p = profile();
    p.bitget.gmm.days = [1; 4];
    p.bitget.gmm.rates = [[[0., 1., 0.]; 3]; 4];
    let [model, _] = p.prepare(start()).unwrap();
    let mut state = State::default();
    let a = model.score(state, context(1, false)).unwrap();
    assert!(a.protection.unwrap().optimistic_bp.is_none() && a.advice == Advice::Pass);
    assert!(model
        .score(state, context(1, true))
        .unwrap()
        .waiting
        .is_none());
    state.update(
        start(),
        10,
        Observation {
            basis_bp: Some(0.),
            transmission: None,
        },
    );
    let a = model
        .score(
            state,
            Context {
                funding_bp: None,
                ..context(1, true)
            },
        )
        .unwrap();
    assert!(a.waiting.unwrap().value_bp.is_none() && a.advice == Advice::Pass);
    assert!(model
        .score(
            state,
            Context {
                now_us: start() + 500_000,
                ..context(1, true)
            }
        )
        .is_none());
}
#[test]
fn transmission_reprices_and_invalidates_on_reset_expiry_or_crossed_forecast() {
    let [model, _] = profile().prepare(start()).unwrap();
    let mut m = State::default();
    let t = Touch {
        price: 100.,
        online_bp: 0.,
        reversion_only_bp: 0.,
        coefficients: Coefficients {
            alpha: 0.,
            phi: 1.,
            gamma: 0.5,
        },
    };
    let mut f = Forecast {
        horizon_ms: 10,
        gap_bp: 0.,
        mid: None,
        bid: Some(t),
        ask: Some(t),
        coherent: Some(true),
        effective_n: 300.,
    };
    let update = |m: &mut State, f: Forecast| {
        m.update(
            start(),
            10,
            Observation {
                basis_bp: Some(0.5),
                transmission: Some(&[Some(f)]),
            },
        )
    };
    let predict = |m: State, dt: i64| {
        model
            .score(
                m,
                Context {
                    now_us: start() + dt,
                    ..context(1, false)
                },
            )
            .unwrap()
            .transmission
    };
    update(&mut m, f);
    assert!((predict(m, 0).unwrap().touch_bp + 2.5).abs() < 1e-9);
    m.update(
        start() + 1,
        10,
        Observation {
            basis_bp: Some(1.),
            transmission: None,
        },
    );
    assert!((predict(m, 1).unwrap().touch_bp + 2.).abs() < 1e-9);
    assert!(predict(m, 50_000).is_none());
    m.update(start() + 2, 10, Observation::default());
    assert!(predict(m, 2).is_none());
    f.bid.as_mut().unwrap().coefficients.alpha = 4.;
    update(&mut m, f);
    assert!(predict(m, 0).is_none());
    f.bid = Some(t);
    f.horizon_ms = 5;
    update(&mut m, f);
    assert!(predict(m, 0).is_none());
}

#[test]
#[ignore = "release scoring cost, batch means only"]
fn execution_score_cost() {
    use std::{hint::black_box, time::Instant};
    const N: usize = 10_000;
    let [model, _] = profile().prepare(start()).unwrap();
    let t = Touch {
        price: 100.,
        online_bp: 0.,
        reversion_only_bp: 0.,
        coefficients: Coefficients {
            alpha: -0.1,
            phi: 0.12,
            gamma: 0.4,
        },
    };
    let f = Forecast {
        horizon_ms: 10,
        gap_bp: 0.,
        mid: None,
        bid: Some(t),
        ask: Some(Touch { price: 100.02, ..t }),
        coherent: Some(true),
        effective_n: 300.,
    };
    let mut state = State::default();
    state.update(
        start(),
        10,
        Observation {
            basis_bp: Some(0.5),
            transmission: Some(&[Some(f)]),
        },
    );
    for unwind in [false, true] {
        let input = context(-1, unwind);
        let mut samples = [0.; 101];
        for entry in &mut samples {
            let begin = Instant::now();
            for i in 0..N {
                black_box(model.score(
                    black_box(state),
                    Context {
                        now_us: input.now_us + i as i64,
                        ..input
                    },
                ))
                .unwrap();
            }
            *entry = begin.elapsed().as_nanos() as f64 / N as f64;
        }
        samples.sort_by(f64::total_cmp);
        println!(
            "unwind={unwind}, batch {N}, p50 {:.2} ns, p99 {:.2} ns",
            samples[50], samples[99]
        );
    }
}
#[test]
fn kww_path_and_holding_use_the_same_five_second_fit() {
    for model in profile().prepare(start()).unwrap() {
        let mut s = State::default();
        s.update(
            start(),
            model.horizon_ms(),
            Observation {
                basis_bp: Some(0.),
                transmission: None,
            },
        );
        let q = model.score(s, context(-1, true)).unwrap();
        let w = q.waiting.unwrap();
        let path = [
            0.,
            w.response_50ms,
            w.response_250ms,
            w.response_1s,
            w.response_5s,
            1.,
        ];
        assert!(path.windows(2).all(|p| p[0] < p[1]));
        assert!((w.recovery_bp + q.gap_bp.unwrap() * w.response_5s).abs() < 1e-10);
    }
}
