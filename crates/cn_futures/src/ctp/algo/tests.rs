use super::*;

fn key(reference: u64) -> OrderKey {
    OrderKey {
        session: "ctp:1:2".into(),
        order_ref: crate::model::Reference::decimal(reference).unwrap(),
    }
}
fn resting(reference: u64, side: Side, price_ticks: i64, remaining: i32) -> LiveOrder {
    LiveOrder {
        key: key(reference),
        side,
        price_ticks,
        remaining,
        time_in_force: TimeInForce::Day,
        terminal: false,
        cancel_pending: false,
        owned: true,
    }
}
fn step(delta: i64, live: &[LiveOrder], now_us: u64) -> Step<'_> {
    Step {
        spread_venue: None,
        delta,
        tradable: delta.abs(),
        bid_ticks: 100,
        ask_ticks: 101,
        cross_buy_ticks: 101,
        cross_sell_ticks: 100,
        live,
        now_us,
    }
}
fn chase() -> Algo {
    Algo::new(
        &AlgoConfig {
            algorithm: ExecutionAlgorithm::Chase,
            chase: ChaseParameters {
                maker_amend_cooldown_ms: 500,
                maker_timeout_ms: 3_000,
            },
        },
        100_000,
    )
}

#[test]
fn ctaker_crosses_once_and_waits_for_the_order_and_retry_interval() {
    let mut algo = Algo::new(&AlgoConfig::default(), 1_000_000);
    let mut out = Commands::new();
    assert_eq!(
        algo.step(&step(3, &[], 10), &mut out),
        "order_action_emitted"
    );
    assert_eq!(
        out[0],
        Command::Place {
            side: Side::Buy,
            lots: 3,
            price_ticks: 101,
            time_in_force: TimeInForce::Fak
        }
    );
    out.clear();
    let mut fak = resting(1, Side::Buy, 101, 3);
    fak.time_in_force = TimeInForce::Fak;
    assert_eq!(
        algo.step(&step(3, &[fak], 20), &mut out),
        "working_order_unresolved"
    );
    assert_eq!(algo.step(&step(3, &[], 30), &mut out), "retry_interval");
    algo.on_target();
    assert_eq!(
        algo.step(&step(-2, &[], 40), &mut out),
        "order_action_emitted"
    );
    assert!(matches!(
        out[0],
        Command::Place {
            side: Side::Sell,
            price_ticks: 100,
            ..
        }
    ));
}

#[test]
fn chase_joins_amends_after_the_cooldown_and_crosses_after_the_maker_timeout() {
    let mut algo = chase();
    let mut out = Commands::new();
    assert_eq!(algo.step(&step(2, &[], 0), &mut out), "maker_placed");
    assert_eq!(
        out[0],
        Command::Place {
            side: Side::Buy,
            lots: 2,
            price_ticks: 100,
            time_in_force: TimeInForce::Day
        }
    );
    out.clear();
    // The touch moved away, but not for long enough.
    let order = resting(1, Side::Buy, 99, 2);
    assert_eq!(
        algo.step(&step(2, &[order], 200_000), &mut out),
        "maker_working"
    );
    assert_eq!(
        algo.step(&step(2, &[order], 600_000), &mut out),
        "chase_amend"
    );
    assert_eq!(out[0], Command::Cancel(key(1)));
    out.clear();
    let mut pending = order;
    pending.cancel_pending = true;
    assert_eq!(
        algo.step(&step(2, &[pending], 700_000), &mut out),
        "cancel_pending"
    );
    assert_eq!(algo.step(&step(2, &[], 800_000), &mut out), "maker_placed");
    out.clear();
    let order = resting(2, Side::Buy, 100, 2);
    assert_eq!(
        algo.step(&step(2, &[order], 3_000_000), &mut out),
        "chase_maker_timeout"
    );
    assert_eq!(out[0], Command::Cancel(key(2)));
    out.clear();
    assert_eq!(algo.step(&step(2, &[], 3_100_000), &mut out), "chase_taker");
    assert!(matches!(
        out[0],
        Command::Place {
            price_ticks: 101,
            time_in_force: TimeInForce::Fak,
            ..
        }
    ));
}

#[test]
fn chase_cancels_wrong_side_oversized_and_reached_orders_but_never_foreign_ones() {
    let mut algo = chase();
    let mut out = Commands::new();
    let sell = resting(1, Side::Sell, 101, 1);
    assert_eq!(
        algo.step(&step(2, &[sell], 0), &mut out),
        "chase_cancel_stale"
    );
    assert_eq!(out.as_slice(), &[Command::Cancel(key(1))]);
    out.clear();
    let oversized = resting(2, Side::Buy, 100, 3);
    assert_eq!(
        algo.step(&step(2, &[oversized], 0), &mut out),
        "chase_cancel_stale"
    );
    out.clear();
    let fine = resting(3, Side::Buy, 100, 1);
    assert_eq!(
        algo.step(&step(0, &[fine], 0), &mut out),
        "chase_cancel_reached"
    );
    assert_eq!(out.as_slice(), &[Command::Cancel(key(3))]);
    out.clear();
    let mut foreign = fine;
    foreign.owned = false;
    assert_eq!(
        algo.step(&step(2, &[foreign], 0), &mut out),
        "working_order_unresolved"
    );
    assert!(out.is_empty());
    assert_eq!(algo.step(&step(0, &[], 0), &mut out), "target_reached");
}

#[test]
fn configuration_uses_crypto_algorithm_names_and_bounds_chase() {
    let config = AlgoConfig {
        algorithm: serde_json::from_str("\"chase\"").unwrap(),
        chase: toml::from_str("maker_amend_cooldown_ms = 200").unwrap(),
    };
    assert_eq!(config.algorithm.as_str(), "chase");
    assert_eq!(config.chase.maker_timeout_ms, 5_000);
    assert!(config.validate().is_ok());
    let mut bad = config;
    bad.chase.maker_amend_cooldown_ms = 50;
    assert!(bad.validate().is_err());
    bad.chase = ChaseParameters {
        maker_amend_cooldown_ms: 1_000,
        maker_timeout_ms: 500,
    };
    assert!(bad.validate().is_err());
    assert_eq!(AlgoConfig::default().algorithm, ExecutionAlgorithm::Ctaker);
    assert!(serde_json::from_str::<ExecutionAlgorithm>("\"taker\"").is_err());
}
#[test]
fn venue_rejections_back_off_exponentially_until_a_fill_or_new_target() {
    let second = 1_000_000;
    let mut algo = Algo::new(&AlgoConfig::default(), second);
    let mut out = Commands::new();
    let mut now = 0;
    let mut waits = Vec::new();
    for _ in 0..12 {
        out.clear();
        assert_eq!(
            algo.step(&step(1, &[], now), &mut out),
            "order_action_emitted"
        );
        algo.on_rejected(now);
        let wait = algo.blocked_until_us - now;
        assert_eq!(
            algo.step(&step(1, &[], now + wait - 1), &mut out),
            "rejection_backoff"
        );
        waits.push(wait / second);
        now += wait;
    }
    // 1, 2, 4 ... seconds, capped at five minutes.
    assert_eq!(&waits[..4], [1, 2, 4, 8]);
    assert_eq!(*waits.last().unwrap(), 300);
    // A reached target still reports as such while backing off.
    algo.on_rejected(now);
    assert_eq!(algo.step(&step(0, &[], now), &mut out), "target_reached");
    algo.on_fill();
    out.clear();
    assert_eq!(
        algo.step(&step(1, &[], now), &mut out),
        "order_action_emitted"
    );
    algo.on_rejected(now);
    algo.on_target();
    out.clear();
    assert_eq!(
        algo.step(&step(1, &[], now), &mut out),
        "order_action_emitted"
    );
}

#[test]
fn crossing_orders_use_the_step_crossing_prices_and_makers_stay_at_the_near_touch() {
    let mut crossing = step(2, &[], 10);
    crossing.cross_buy_ticks = 104;
    crossing.cross_sell_ticks = 97;
    let mut out = Commands::new();
    let mut taker = Algo::new(&AlgoConfig::default(), 1_000_000);
    taker.step(&crossing, &mut out);
    assert_eq!(
        out[0],
        Command::Place {
            side: Side::Buy,
            lots: 2,
            price_ticks: 104,
            time_in_force: TimeInForce::Fak
        }
    );
    out.clear();
    let mut selling = step(-2, &[], 10);
    selling.cross_buy_ticks = 104;
    selling.cross_sell_ticks = 97;
    Algo::new(&AlgoConfig::default(), 1_000_000).step(&selling, &mut out);
    assert_eq!(
        out[0],
        Command::Place {
            side: Side::Sell,
            lots: 2,
            price_ticks: 97,
            time_in_force: TimeInForce::Fak
        }
    );
    out.clear();
    // The chase maker joins the near touch; only its timeout crossing moves.
    let mut maker = chase();
    maker.step(&crossing, &mut out);
    assert_eq!(
        out[0],
        Command::Place {
            side: Side::Buy,
            lots: 2,
            price_ticks: 100,
            time_in_force: TimeInForce::Day
        }
    );
}
