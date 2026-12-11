use super::*;
use crate::cta_us_stocks::feed::{Marker, ReceiveTime};

const SYMBOL: &str = "AAPL.STK.SMART.USD";
const SECOND: i64 = 1_000 * NS_PER_MS;
const START: i64 = 1_800_000_000 * SECOND;

fn config() -> Config {
    serde_json::from_str(include_str!("../../../config/us_stocks_01.json")).unwrap()
}

fn tick(at: i64, offset: i64, bid_size: f64, ask: f64, ask_size: f64) -> Snapshot {
    Snapshot {
        contract_id: SYMBOL.to_string(),
        sequence: offset as u64 + 1,
        capture_id: "test-capture".into(),
        timestamp_received: Some(ReceiveTime {
            seconds: at / SECOND,
            nanos: (at % SECOND) as i32,
        }),
        payload: Some(Payload::Book(Book {
            bids: vec![Level {
                price: 100.0,
                size: bid_size,
            }],
            asks: vec![Level {
                price: ask,
                size: ask_size,
            }],
        })),
    }
}

#[test]
fn closes_the_previous_bar_even_if_the_next_bar_has_a_new_book() {
    let cfg = config();
    let mut engine = Engine::new(&cfg, START, Targets::empty(&cfg));
    for n in 0..6 {
        let at = START + n * 10 * SECOND;
        engine.observe(tick(at, n, 4.0, 100.01, 1.0), n, at, &cfg);
    }

    // A later arrival at the exact boundary belongs to the next bar.
    let end = START + 60 * SECOND;
    engine.observe(tick(end, 6, 1.0, 100.01, 4.0), 6, end, &cfg);
    assert_eq!(engine.close_due(end + SECOND - 1, &cfg), None);
    assert_eq!(engine.close_due(end + SECOND, &cfg), Some(true));
    let status = engine.status(end + SECOND);
    let bar = status[SYMBOL].latest_factors.as_ref().unwrap();
    assert_eq!(bar.valid_fraction, 1.0);
    assert!((bar.depth_imbalance.unwrap() - 0.60).abs() < 1e-12);
    assert_eq!(engine.targets.positions[SYMBOL].target_shares, 1);
    assert_eq!(engine.targets.positions[SYMBOL].decision_us, end / 1_000);

    for n in 7..12 {
        let at = START + n * 10 * SECOND;
        engine.observe(tick(at, n, 1.0, 100.01, 4.0), n, at, &cfg);
    }
    assert_eq!(engine.close_due(end + 61 * SECOND, &cfg), Some(true));
    assert_eq!(engine.targets.positions[SYMBOL].target_shares, -1);
}

#[test]
fn stale_books_preserve_the_last_target_time_and_quantity() {
    let cfg = config();
    let mut saved = Targets::empty(&cfg);
    saved.positions.insert(
        SYMBOL.into(),
        Position {
            target_shares: 1,
            decision_us: START / 1_000,
        },
    );
    let mut engine = Engine::new(&cfg, START, saved);
    let at = START + 10 * SECOND;
    engine.observe(tick(at, 10, 1.0, 100.01, 4.0), 10, at, &cfg);

    let when = START + 61 * SECOND;
    assert_eq!(engine.close_due(when, &cfg), Some(false));
    let status = engine.status(when);
    assert!(!status[SYMBOL].fresh);
    let bar = status[SYMBOL].latest_factors.as_ref().unwrap();
    assert!(!bar.ready);
    assert_eq!(bar.valid_fraction, 0.25);
    assert_eq!(engine.targets.positions[SYMBOL].target_shares, 1);
    assert_eq!(engine.targets.positions[SYMBOL].decision_us, START / 1_000);
}

#[test]
fn out_of_order_updates_do_not_restore_an_invalidated_book() {
    let cfg = config();
    let mut engine = Engine::new(&cfg, START, Targets::empty(&cfg));
    engine.observe(tick(START, 50, 4.0, 100.01, 1.0), 50, START, &cfg);
    let locked = START + 2 * SECOND;
    engine.observe(tick(locked, 51, 10.0, 100.0, 1.0), 51, locked, &cfg);
    engine.observe(tick(START + SECOND, 52, 1.0, 100.01, 4.0), 52, locked, &cfg);
    let status = engine.status(locked);
    assert_eq!(status[SYMBOL].kafka_offset, Some(52));
    assert!(!status[SYMBOL].fresh);
    assert_eq!(engine.close_due(START + 61 * SECOND, &cfg), Some(false));
    assert!(engine.targets.positions.is_empty());
}

#[test]
fn heartbeat_preserves_only_a_book_from_an_uninterrupted_capture() {
    let cfg = config();
    let mut engine = Engine::new(&cfg, START, Targets::empty(&cfg));
    engine.observe(tick(START, 0, 4.0, 100.01, 1.0), 0, START, &cfg);
    for (offset, payload, fresh) in [
        (1, Payload::Heartbeat(Marker {}), true),
        (2, Payload::Gap(Marker {}), false),
        (3, Payload::Heartbeat(Marker {}), false),
    ] {
        let when = START + offset * SECOND;
        let mut event = tick(when, offset, 4.0, 100.01, 1.0);
        event.payload = Some(payload);
        engine.observe(event, offset, when, &cfg);
        assert_eq!(engine.status(when)[SYMBOL].fresh, fresh);
    }
    let when = START + 4 * SECOND;
    engine.observe(tick(when, 4, 4.0, 100.01, 1.0), 4, when, &cfg);
    assert!(engine.status(when)[SYMBOL].fresh);
    let mut missed = tick(when + SECOND, 6, 4.0, 100.01, 1.0);
    missed.payload = Some(Payload::Heartbeat(Marker {}));
    engine.observe(missed, 6, when + SECOND, &cfg);
    assert!(!engine.status(when + SECOND)[SYMBOL].fresh);
}

#[test]
fn sizes_are_aggregated_by_price_across_venues() {
    let mut bids = vec![
        Level {
            price: 99.0,
            size: 10.0,
        },
        Level {
            price: 100.0,
            size: 2.0,
        },
        Level {
            price: 100.0,
            size: 3.0,
        },
    ];
    assert_eq!(depth(&mut bids, true, 1), Some((100.0, 5.0, 5.0)));
    assert_eq!(depth(&mut bids, true, 2), Some((100.0, 5.0, 15.0)));
}
