//! Only this test runs in this process, so unrelated tests cannot affect the count.
mod common;
use common::*;
use fair_cross::{
    decision::{Action, Key, Probe, Reason, Review, Test},
    lifecycle::{Ack, OrderLink},
    Venue,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
struct Counting;
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
#[global_allocator]
static ALLOCATOR: Counting = Counting;
// SAFETY: All operations forward the original layout and pointer directly to System.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}
#[test]
fn no_heap_in_pricing_and_sizing_after_setup() {
    let mut p = pricing();
    p.enable_discovery(Some(time()), None).unwrap();
    p.enable_shared(true).unwrap();
    let mut us = market();
    let start = time();
    let mut active = 0;
    let (mut probe, mut seq) = (Probe::default(), 0);
    use fair_cross::sizing::{Portfolio, Purpose, Request, GATE};
    let mut risk = Portfolio::new(
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap(),
    )
    .unwrap();
    let row: serde_json::Value = serde_json::from_str(
        include_str!("../../../scripts/fair_cross/sizing_tape.jsonl")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let frame: fair_cross::sizing::Frame =
        serde_json::from_value(row["input"]["frame"].clone()).unwrap();
    assert!(risk.advance(frame.ts_us) && risk.reconcile(frame));
    let request = Request {
        asset: 0,
        venue: GATE,
        side: 1,
        price: 100.,
        lots: 10,
        purpose: Purpose::Entry,
    };
    use fair_cross::execution_models::{Context, Observation, Profile, State};
    let profile: Profile = serde_json::from_str(include_str!(
        "../../../scripts/fair_cross/execution-models.json"
    ))
    .unwrap();
    let models = profile.prepare(start).unwrap();
    let mut state = State::default();
    use fair_cross::spread::{Exit, History, PairCosts, Schedule, Spread, Window};
    let cal = Schedule {
        day: DAY.into(),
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
            start_us: start,
            end_us: start + 60_000_000,
            history: History {
                days: 5,
                starts: 100,
                low: 4,
                high: 5,
                low_flip: 1,
                high_flip: 1,
                width_bp: Some(9.),
                selected: true,
            },
        }],
    }
    .prepare(&["A"], start)
    .unwrap();
    let mut costs = PairCosts::default();
    let mut raw: serde_json::Value = serde_json::from_str(include_str!(
        "../../../scripts/fair_cross/decision-prior.json"
    ))
    .unwrap();
    raw["day"] = serde_json::json!("2026-12-28");
    raw["opens"] = serde_json::json!([]);
    raw["ivp"] = serde_json::json!([]);
    let action_profile: fair_cross::order_value::Profile = serde_json::from_value(raw).unwrap();
    let tables = action_profile
        .prepare(&["XAUUSDT"], fair_cross::midnight("2026-12-28").unwrap())
        .unwrap();
    let mut hist = fair_cross::order_value::History::default();
    let before = ALLOCATIONS.load(Relaxed);
    for i in 0..10_000 {
        let ts = frame.ts_us + i;
        let b = book(ts, 100.);
        let f = hist.observe(&tables, 0, ts, b, Some([0.05, -0.1]));
        let mut q = fair_cross::order_value::Fifo::join(b, 1, ts);
        q.print(ts + 1, 3.);
        std::hint::black_box(tables.ahead(1, q, 2., 1., false));
        std::hint::black_box(tables.score(
            f,
            fair_cross::order_value::Candidate {
                venue: 1,
                side: 1,
                width_bp: 1.,
                cover_bp: 2.,
                queue_ratio: 2.,
                margin_bp: 2.,
                buffer_bp: 0.4,
                weight: 1.,
                other_weight: 0.5,
                review: true,
            },
        ));
        assert!(risk.advance(ts));
        assert!(risk.update_book(0, [Some(book(ts, 100.)); 3]));
        let (size, ticket) = risk.reserve(request);
        let mut ticket = ticket.unwrap();
        assert_eq!(size.lots, risk.review(&ticket, request.price).lots);
        assert!(risk.report(&mut ticket, 0, true));
        let t = start + i * 5000;
        assert!(p.public_trade(None, t, t, 1, 100., 1.));
        us.quote("B", t - 1, Some(book(t - 1, 100.1)));
        us.quote("QQQ", t - 1, Some(book(t - 1, 300.)));
        us.quote("A", t - 1, Some(book(t - 1, 100.)));
        for (v, m) in [
            (Venue::Gate, 100.02),
            (Venue::Bitget, 99.99),
            (Venue::Spot, 50.),
        ] {
            p.quote_local(
                v,
                t,
                book(t, m + (i % 7) as f64 * 0.001),
                (v == Venue::Bitget).then_some([0.1; 12]),
            );
            p.trade(v, t, t, m, 10.);
        }
        let r = p
            .binance(
                t,
                book(t, 100. + (i % 11) as f64 * 0.02),
                Ok(inputs((i % 11) as f32 / 10.)),
                Some(&us),
            )
            .unwrap();
        let local = p.reprice(t + 10, Some(&us)).unwrap();
        assert_eq!(local.decision_us, t + 10);
        if i % 5 == 0 {
            let same = p
                .binance(t + 100, book(t, r.bn.mid()), Ok(inputs(0.)), Some(&us))
                .unwrap();
            assert_eq!(same.decision_us, t + 100);
        }
        active += usize::from(
            r.gate
                .unwrap()
                .us_sell
                .is_some_and(|v| v.status == "active"),
        );
        probe.level(100., (1 + i % 4) as f64, t);
        let test = Test::evaluate(
            1,
            if i % 5 == 0 { 99.99 } else { 100.02 },
            100.,
            100.01,
            100.03,
        );
        let leg = r.gate.unwrap();
        state.update(
            t,
            models[GATE].horizon_ms(),
            Observation {
                basis_bp: Some(0.),
                transmission: leg.transmission.as_ref().map(|h| h.as_slice()),
            },
        );
        let score = models[GATE]
            .score(
                state,
                Context {
                    now_us: t,
                    side: 1,
                    sat: book(t, 100.01),
                    bn: r.bn,
                    qty: 1.,
                    binance_bp: 0.5,
                    test,
                    taker_bp: 1.,
                    funding_bp: Some(0.),
                    unwind: i % 2 == 1,
                    may_defer: true,
                },
            )
            .unwrap();
        std::hint::black_box(score);
        costs.update(1, 1, [0, 1, 0], Some((99.9, -0.5)));
        costs.update(2, -1, [0, 1, -1], Some((100., -0.2)));
        let cash = costs.entry(1, [0, 1, -1]).unwrap();
        std::hint::black_box(
            Exit {
                side: -1,
                quantity: 1.,
                sat_price: 99.99,
                rx: r.bn,
                sat_maker_bp: -0.5,
                rx_maker_bp: -0.2,
                rx_taker_bp: 0.88,
                funding_reserve_bp: 0.,
                buffer_bp: 0.4,
            }
            .estimate(cash)
            .unwrap(),
        );
        std::hint::black_box(
            Spread::observe(cal.get(0, 1, t), leg.slow_bp, 1.)
                .unwrap()
                .preference(-1),
        );
        costs.update(1, -1, [0, 0, -1], None);
        costs.update(2, 1, [0; 3], None);
        let input = Review {
            run: 13,
            revision: 2,
            asset: 1,
            venue: 1,
            side: 1,
            now: t,
            quote_seq: i as u64,
            test: Some(test),
            level: (3., t),
        };
        if let Some(ev) = probe.observe(input, &mut seq) {
            if ev.key.action == Action::Place {
                let mut link = OrderLink::open(ev.key, 100.).unwrap();
                link.report(Ack::Live(100.), false).unwrap();
                let cancel = Key {
                    action: Action::Cancel,
                    decision: ev.key.decision + 1,
                    primary: Reason::RiskStop,
                    reasons: Reason::RiskStop.bit(),
                    ..ev.key
                };
                link.command(cancel, None).unwrap();
                std::hint::black_box(link.report(Ack::Done, true).unwrap());
            }
            std::hint::black_box((ev.key.encode(), p.contributions(r.inputs.unwrap()), ev));
        }
        std::hint::black_box(r);
    }
    let calls = ALLOCATIONS.load(Relaxed) - before;
    assert!(active > 7000 && seq > 3000);
    assert_eq!(calls, 0);
    assert!(p.shared_stats().unwrap().comparison.n > 100);
    let stats = p.discovery_stats().unwrap();
    assert!(stats.bitget_micro.unwrap()[0].1.n > 100);
    for pair in stats.pairs.into_iter().flatten() {
        assert!(pair
            .rx
            .iter()
            .all(|h| h.score[0].n > 100 && h.counts.overflow == 0));
    }
}
