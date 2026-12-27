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
    let before = ALLOCATIONS.load(Relaxed);
    for i in 0..10_000 {
        let ts = frame.ts_us + i;
        assert!(risk.advance(ts));
        assert!(risk.update_book(0, [Some(book(ts, 100.)); 3]));
        let (size, ticket) = risk.reserve(request);
        let mut ticket = ticket.unwrap();
        assert_eq!(size.lots, risk.review(&ticket, request.price).lots);
        assert!(risk.report(&mut ticket, 0, true));
        let t = start + i * 5000;
        us.quote("B", t - 1, Some(book(t - 1, 100.1)));
        us.quote("QQQ", t - 1, Some(book(t - 1, 300.)));
        us.quote("A", t - 1, Some(book(t - 1, 100.)));
        for (v, m) in [
            (Venue::Gate, 100.02),
            (Venue::Bitget, 99.99),
            (Venue::Spot, 50.),
        ] {
            p.quote(v, t, book(t, m + (i % 7) as f64 * 0.001));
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
        if i % 5 == 0 {
            assert!(p.revise_binance(t + 1_500, book(t, r.bn.mid())));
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
}
