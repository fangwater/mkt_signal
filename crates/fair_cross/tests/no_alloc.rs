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
    use fair_cross::sizing::{Plan, Portfolio, Purpose, Request, RxSmallIoc, BINANCE, GATE};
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
    let mut plan: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    plan.assets[0].initial_positions = [0, 0, 1];
    plan.assets[0].rx_small_ioc = RxSmallIoc::Long;
    plan.assets[0].contracts[BINANCE].min_notional = 15.;
    let mut tail = Portfolio::new(plan).unwrap();
    assert!(tail.advance(frame.ts_us) && tail.reconcile(frame));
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
    raw["fifo_depth_fraction"] = serde_json::json!(0.5);
    raw["fifo_depth_rule"] = serde_json::json!("headroom_v1");
    raw["fifo"] = serde_json::json!(vec![[500., 0.5, 0.25, 0.01, 3.]; 96]);
    raw["day"] = serde_json::json!("2026-12-28");
    raw["opens"] = serde_json::json!([]);
    raw["ivp"] = serde_json::json!([]);
    let action_profile: fair_cross::order_value::Profile = serde_json::from_value(raw).unwrap();
    let tables = action_profile
        .prepare(&["XAUUSDT"], fair_cross::midnight("2026-12-28").unwrap())
        .unwrap();
    let mut hist = fair_cross::order_value::History::default();
    let mut paired = fair_cross::reversion::PairedBasis::default();
    let mut entry = fair_cross::queue::EntryBuffer::default();
    let before = ALLOCATIONS.load(Relaxed);
    for i in 0..10_000 {
        let at = (100 + i) * 1_000_000 + 500_000;
        std::hint::black_box(paired.sample(at, Some(book(at, 100.)), Some(book(at, 101.))));
        std::hint::black_box(paired.update_fast(at, Some(book(at, 100.)), Some(book(at, 101.))));
        let ts = frame.ts_us + i;
        let b = book(ts, 100.);
        entry.start(ts, b.bid, 1, Some(b));
        entry.level(ts + 2_000, book(ts + 1_000, 100.));
        entry.trade(ts + 4_000, ts + 3_000, -1, b.bid, 3.);
        let (mut joined, _) = entry.confirm(ts + 2_000, ts + 5_000).unwrap();
        std::hint::black_box(joined.fill_checkpoint(1.));
        let window = entry.follow(ts + 6_000, book(ts + 5_000, 100.)).unwrap();
        std::hint::black_box(entry.event(window, 1));
        assert!(tail.advance(ts) && tail.update_book(0, [Some(b); 3]));
        let size = tail.rx_prehedge(0, 10, 1).unwrap().unwrap();
        assert_eq!(size.lots(), 2);
        let exit = Request {
            venue: BINANCE,
            side: -1,
            price: b.bid,
            lots: 1,
            purpose: Purpose::Protect,
            asset: 0,
        };
        let (d, t) = tail.reserve(exit);
        assert!(d.rx_small_ioc && d.reduce_only && tail.report(&mut t.unwrap(), 0, true));
        let f = hist.observe(&tables, 0, ts, b, Some([0.05, -0.1]));
        let mut q = fair_cross::order_value::Fifo::join(b, 1, ts);
        q.print(ts + 1, 3.);
        std::hint::black_box(q.checkpoint(2.));
        std::hint::black_box(tables.ahead(1, q, 2., size, false));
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
                fair_cross::Top {
                    bid_size: 1. + (i % 7) as f64,
                    ..book(t, 100. + ((i / 4) % 11) as f64 * 0.02)
                },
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
        assert!(pair.rx.iter().all(|h| h.spectral.matched[0].n > 100
            && h.localized.matched[0].n > 100
            && h.counts.overflow == 0));
    }
}
