use fair_cross::{decision::*, queue::QueueL1};
use std::{hint::black_box, time::Instant};

fn review(seq: u64, fair: f64, bid: f64) -> Review {
    Review {
        run: 123,
        revision: 17,
        asset: 2,
        venue: 0,
        side: 1,
        now: seq as i64 + 100,
        quote_seq: seq,
        test: Some(Test::evaluate(1, fair, bid, bid + 0.01, 100.1)),
        level: (1., seq as i64 + 90),
    }
}

#[test]
fn l1_ahead_is_bounded_even_with_decimal_cancellation() {
    let q = QueueL1::join(5., 10., 1)
        .unwrap()
        .update(5., 15., 2)
        .unwrap();
    assert_eq!(q.back_first, 10.);
    let q = q.update(5., 9., 2).unwrap();
    assert_eq!((q.front_first, q.proportional, q.back_first), (4., 6., 9.));
    assert!(q.update(5., 1., 1).is_none());
    assert!(q.update(6., 1., 3).is_none());
    assert!(q.update(5., 0., 3).is_none());
    let mut q = QueueL1::join(5., 2., 1).unwrap();
    for i in 1..=10000 {
        let size = if i == 1 {
            0.34
        } else {
            ((i * 79) % 61 + 1) as f64 / 100.
        };
        q = q.update(5., size, i).unwrap();
        assert!(
            0. <= q.front_first
                && q.front_first <= q.proportional
                && q.proportional <= q.back_first
                && q.back_first <= size
        );
    }
}
#[test]
fn opening_reprice_keep_and_cancel_keep_the_original_lineage() {
    let (mut p, mut n) = (Probe::default(), 0);
    let first = p.observe(review(1, 100.05, 100.), &mut n).unwrap();
    assert_eq!(first.key.primary, Reason::EntryEdge);
    p.level(100., 0.4, 92);
    let change = p.observe(review(2, 100.05, 100.01), &mut n).unwrap();
    assert_eq!(change.key.action, Action::Amend);
    assert_eq!(change.queue_before.unwrap().back_first, 0.4);
    assert!(p.observe(review(3, 100.04, 100.01), &mut n).is_none());
    let mut input = review(4, 99.99, 100.01);
    input.test = Some(Test::evaluate(1, 99.99, 100.01, 100.02, 99.97));
    let c = p.observe(input, &mut n).unwrap();
    assert_eq!(
        (c.key.opened_by, c.key.order, c.version_by, c.key.version),
        (1, 1, 2, 2)
    );
    assert_eq!(c.key.primary, Reason::FairReversed);
    assert_eq!(c.key.reasons, Role::Entry.price_checks());
    assert_eq!(c.previous_pass_seq, Some(3));
    assert_eq!(c.previous_pass.unwrap().fair, 100.04);
    assert!(p.observe(input, &mut n).is_none());
    assert_eq!(n, 3);
    p.observe(review(5, 100.05, 100.), &mut n).unwrap();
    p.invalidate();
    let gap = p.observe(review(6, 100.05, 100.), &mut n).unwrap();
    assert_eq!(
        (gap.key.action, gap.key.primary),
        (Action::Invalidate, Reason::FeedGap)
    );
    assert!(gap.queue_before.is_none());
}
#[test]
fn binary_key_round_trip_and_reject_mismatches() {
    let e = Probe::default()
        .observe(review(19, 100.05, 100.), &mut 0)
        .unwrap();
    let k = Key { side: -1, ..e.key };
    let b = k.encode();
    assert_eq!(b.len(), 64);
    assert_eq!(Key::decode(&b), Some(k));
    assert_eq!(Key::decode(&b[..63]), None);
    for (i, v) in [
        (0, 0),
        (4, 4),
        (5, 3),
        (6, 0),
        (7, 0),
        (8, 0),
        (48, 0),
        (54, 9),
        (55, 0),
        (56, 1),
        (59, 1),
        (60, 0),
    ] {
        let mut bad = b;
        bad[i] = v;
        assert_eq!(Key::decode(&bad), None, "bad byte {i}");
    }
}
#[test]
fn strict_threshold_and_side_symmetry() {
    assert!(!Test::evaluate(1, 100., 99.9, 100., 100.1).allowed());
    assert!(Test::evaluate(-1, 99.95, 100., 99.99, 99.9).allowed());
    assert!(!Test::evaluate(1, f64::NAN, 100., 100.01, 100.1).allowed());
    assert!(!Test::evaluate(0, 100.2, 100., 100.01, 100.1).allowed());
    assert_eq!(Role::Hedge.price_checks(), Reason::LocalEdge.bit());
    assert_eq!(Role::Protect.price_checks(), 0);
}
#[test]
#[ignore = "release microbenchmark, batch means only"]
fn l1_and_decision_cost() {
    const N: u64 = 10_000;
    fn measure(name: &str, mut f: impl FnMut(u64)) {
        let mut times = [0.; 201];
        for i in 0..N {
            f(i)
        }
        for x in &mut times {
            let t = Instant::now();
            for i in 0..N {
                f(i)
            }
            *x = t.elapsed().as_nanos() as f64 / N as f64;
        }
        times.sort_by(f64::total_cmp);
        println!(
            "{name}, batch {N}, p50 {:.2} ns p99 {:.2} ns",
            times[100], times[198]
        );
    }
    use fair_cross::lifecycle::{Ack, OrderLink};
    let first = Probe::default()
        .observe(review(1, 100.2, 100.), &mut 0)
        .unwrap()
        .key;
    let cancel = Key {
        action: Action::Cancel,
        decision: 2,
        primary: Reason::RiskStop,
        reasons: Reason::RiskStop.bit(),
        ..first
    };
    let mut h = OrderLink::open(first, 100.).unwrap();
    h.report(Ack::Live(100.), false).unwrap();
    measure("cancel+receipt+price_key", |_| {
        let mut slot = black_box(h);
        slot.command(black_box(cancel), None).unwrap();
        let receipt = slot.report(Ack::Done, true).unwrap();
        black_box((
            receipt.price_key.unwrap().encode(),
            receipt.cancel.unwrap().encode(),
        ));
    });
    let mut q = QueueL1::join(5., 1., 1).unwrap();
    measure("L1", |i| {
        q = black_box(q)
            .update(black_box(5.), 1. + (i % 7) as f64, 2)
            .unwrap();
    });
    let (mut p, mut n) = (Probe::default(), 0);
    measure("test+keep", |i| {
        black_box(p.observe(review(i, black_box(100.05), 100.), &mut n));
    });
    measure("test+place/cancel+encode", |i| {
        let r = review(i, black_box(if i % 2 == 0 { 99.98 } else { 100.05 }), 100.);
        black_box(p.observe(r, &mut n).unwrap().key.encode());
    });
}

#[test]
fn retaining_a_passing_price_never_bypasses_state_or_risk() {
    let policy = Policy {
        retain_original: true,
    };
    for side in [1, -1] {
        let s = f64::from(side);
        let candidate = Test::evaluate(
            side,
            100. + s * 0.06,
            100. + s * 0.03,
            100. + s * 0.04,
            100.,
        );
        let r = LiveReview {
            side,
            role: Role::Entry,
            price: 100.,
            candidate,
            constraints: 0,
            may_amend: true,
        };
        assert!(matches!(Policy::default().review(r), Outcome::Cancel(_)));
        let Outcome::Retain(t) = policy.review(r) else {
            panic!("old price should pass")
        };
        assert!(t.allowed() && t.touch == 100.);
        for reason in [
            Reason::RiskStop,
            Reason::PartialFill,
            Reason::FeedGap,
            Reason::OtherFilledOffTouch,
            Reason::SelfCross,
        ] {
            assert!(
                matches!(policy.review(LiveReview{constraints:reason.bit(),..r}),
                Outcome::Cancel(bits) if bits==reason.bit()|Reason::HedgeEdge.bit())
            );
        }
        assert!(matches!(
            policy.review(LiveReview {
                price: 100. + s * 0.02,
                ..r
            }),
            Outcome::Cancel(_)
        ));
        assert!(matches!(
            policy.review(LiveReview {
                price: f64::NAN,
                ..r
            }),
            Outcome::Cancel(_)
        ));
        assert!(matches!(
            policy.review(LiveReview {
                role: Role::Hedge,
                ..r
            }),
            Outcome::Amend
        ));
        assert!(matches!(
            policy.review(LiveReview {
                candidate: Test::evaluate(side, 100., candidate.touch, candidate.opposite, 100.),
                ..r
            }),
            Outcome::Cancel(_)
        ));
    }
}
#[test]
fn repeated_retention_does_not_requeue_or_change_price_owner() {
    let mut p = Probe::default();
    let mut n = 0;
    let policy = Policy {
        retain_original: true,
    };
    let first = p.review(review(1, 100.2, 100.), &mut n, policy).unwrap();
    p.level(100.12, 5., 92);
    let keep = p.review(review(2, 100.2, 100.12), &mut n, policy).unwrap();
    assert_eq!(keep.key.action, Action::Retain);
    assert_eq!(Key::decode(&keep.key.encode()), Some(keep.key));
    assert!(keep.proposed_price.is_none() && keep.queue_before.is_none());
    assert!(p.review(review(3, 100.2, 100.12), &mut n, policy).is_none());
    assert!(p.review(review(4, 100.2, 100.), &mut n, policy).is_none());
    let failed = p.review(review(5, 99.99, 100.), &mut n, policy).unwrap();
    assert_eq!(failed.key.action, Action::Cancel);
    assert_eq!(failed.version_by, first.key.decision);
    assert!(failed.queue_before.is_none());
    assert_eq!(n, 3);
}
#[test]
fn receipt_follows_confirmed_price_and_distinguishes_inflight_cancel() {
    use fair_cross::lifecycle::{Ack, LinkError, OrderLink};
    let place = Probe::default()
        .observe(review(1, 100.2, 100.), &mut 0)
        .unwrap()
        .key;
    let next = |action, decision, version, reason: Reason| Key {
        action,
        decision,
        version,
        primary: reason,
        reasons: reason.bit(),
        ..place
    };
    let amend = next(Action::Amend, 3, 1, Reason::TouchChanged);
    let mut h = OrderLink::open(place, 100.).unwrap();
    assert_eq!(h.command(amend, Some(100.01)), Err(LinkError::Pending));
    h.report(Ack::Live(100.), false).unwrap();
    h.command(next(Action::Retain, 2, 1, Reason::HedgeEdge), None)
        .unwrap();
    assert_eq!(h.effective(), place);
    assert_eq!(
        h.command(Key { run: 55, ..amend }, Some(100.01)),
        Err(LinkError::WrongOrder)
    );
    assert_eq!(
        h.command(
            Key {
                primary: Reason::EntryEdge,
                ..amend
            },
            Some(100.01)
        ),
        Err(LinkError::BadKey)
    );
    h.command(amend, Some(100.01)).unwrap();
    assert_eq!(
        h.report(Ack::Pending, false).unwrap().price_key,
        Some(place)
    );
    assert!(h.report(Ack::Pending, true).unwrap().price_key.is_none());
    assert!(h.report(Ack::Live(100.02), false).is_err());
    let mut rejected = h;
    assert_eq!(
        rejected.report(Ack::Live(100.), false).unwrap().price_key,
        Some(place)
    );
    let ack = h.report(Ack::Live(100.01), true).unwrap();
    assert_eq!((ack.before.number, ack.effective.number), (1, 2));
    assert!(ack.price_key.is_none());
    let cancel = next(Action::Cancel, 4, 2, Reason::RiskStop);
    assert_eq!(
        h.command(
            Key {
                version: 1,
                ..cancel
            },
            None
        ),
        Err(LinkError::StaleVersion)
    );
    h.command(cancel, None).unwrap();
    let receipt = h.report(Ack::Done, true).unwrap();
    assert_eq!(receipt.cancel, Some(cancel));
    assert_eq!(receipt.price_key, Some(amend));
    assert_eq!(h.price(), 100.01);
    assert!(matches!(
        h.report(Ack::Pending, true),
        Err(LinkError::Terminal)
    ));
}
