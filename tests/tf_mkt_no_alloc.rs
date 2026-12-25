//! The receive path must not touch the heap: every venue, quotes and trades,
//! from the raw frame to the published message, including the factors.

use mkt_signal::tf_mkt::app::{Replay, Role, Venue};
use mkt_signal::tf_mkt::sbe::{frames, Layout};
use mkt_signal::tf_mkt::symbols::SymbolTable;
use std::alloc::{GlobalAlloc, Layout as Mem, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Counting;
static CALLS: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards to `System` unchanged; the counter does not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Mem) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Mem) {
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Mem, n: usize) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        System.realloc(p, l, n)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const T0: i64 = 1_796_000_000_000;

/// Quote and trade number `i` of a venue, in the venue's own wire format.
fn frame(venue: Venue, i: i64) -> [Vec<u8>; 2] {
    let (ms, us) = (T0 + i * 3, (T0 + i * 3) * 1000);
    let bid = 10_000 + i % 7;
    let px = |m: i64| format!("{}.{:02}", m / 100, m % 100);
    let row = [(us, i + 1, bid, 100 * (i % 5 + 1))];
    match venue {
        Venue::BinanceFutures => [
            format!(
                r#"{{"stream":"gdxusdt@bookTicker","data":{{"e":"bookTicker","u":{},"s":"GDXUSDT","b":"{}","B":"{}","a":"{}","A":"7","T":{ms},"E":{ms}}}}}"#,
                i + 1, px(bid), i % 9 + 1, px(bid + 2)
            )
            .into_bytes(),
            format!(
                r#"{{"stream":"gdxusdt@trade","data":{{"e":"trade","E":{ms},"T":{ms},"s":"GDXUSDT","t":{},"p":"{}","q":"0.5","X":"MARKET","m":true}}}}"#,
                i + 1, px(bid)
            )
            .into_bytes(),
        ],
        Venue::BinanceSpot => [
            frames::spot_quote("GDXBUSDT", us, i + 1, [bid, 10_000, bid + 2, 20_000]),
            frames::trades(Layout::BinanceSpot, "GDXBUSDT", us, &row),
        ],
        Venue::Bybit => [
            format!(
                r#"{{"topic":"orderbook.1.GDXUSDT","ts":{ms},"type":"snapshot","data":{{"s":"GDXUSDT","b":[["{}","3"]],"a":[["{}","4"]],"u":{},"seq":{}}},"cts":{ms}}}"#,
                px(bid), px(bid + 2), i + 2, i + 2
            )
            .into_bytes(),
            format!(
                r#"{{"topic":"publicTrade.GDXUSDT","type":"snapshot","ts":{ms},"data":[{{"T":{ms},"s":"GDXUSDT","S":"Buy","v":"0.1","p":"{}","L":"PlusTick","i":"20f43950-d8dd-5b31-9112-a178eb6023af","BT":false,"seq":{}}}]}}"#,
                px(bid), i + 1
            )
            .into_bytes(),
        ],
        Venue::Bitget => [
            {
                let mut f: Vec<u8> = [64u16, 1002, 1, 0].iter().flat_map(|v| v.to_le_bytes()).collect();
                for v in [us, bid, 10_000, bid + 2, 20_000] {
                    f.extend(v.to_le_bytes());
                }
                f.extend([-2i8 as u8, -4i8 as u8]);
                f.extend((i + 1).to_le_bytes());
                f.extend(us.to_le_bytes());
                f.resize(8 + 64, 0);
                f.push(7);
                f.extend(b"GDXUSDT");
                f
            },
            frames::trades(Layout::Bitget, "GDXUSDT", us, &row),
        ],
        Venue::Gate => [
            {
                let mut f: Vec<u8> = [59u16, 1, 1, 0].iter().flat_map(|v| v.to_le_bytes()).collect();
                f.extend(us.to_le_bytes());
                f.push(1);
                f.extend(us.to_le_bytes());
                f.extend((i + 1).to_le_bytes());
                f.extend([-2i8 as u8, 0]);
                for v in [bid + 2, 50, bid, 60] {
                    f.extend(v.to_le_bytes());
                }
                f.push(19);
                f.extend(b"futures.book_ticker");
                f.push(8);
                f.extend(b"GDX_USDT");
                f
            },
            frames::trades(Layout::Gate, "GDX_USDT", us, &row),
        ],
    }
}

#[test]
fn receive_path_never_allocates() {
    let table: SymbolTable = serde_json::from_str(
        r#"{"generated_ms":0,"assets":[{"asset":"GDX","bn":"GDXUSDT","spot":["GDXBUSDT"],
            "bitget":"GDXUSDT","gate":"GDX_USDT","gate_size":0.01,"bybit":"GDXUSDT",
            "peers":[["XAU",1]]},{"asset":"XAU","bn":"XAUUSDT"}]}"#,
    )
    .unwrap();
    const N: i64 = 20_000;
    for (role, venues) in [
        (Role::Bn, &[Venue::BinanceFutures, Venue::BinanceSpot][..]),
        (Role::Cross, &[Venue::Bitget, Venue::Gate, Venue::Bybit][..]),
    ] {
        let service = format!("tf_mkt_unit/{}/{role:?}", std::process::id());
        let replay = Replay::new(role, &table, &service).unwrap();
        for &venue in venues {
            // Keepalive replies and acks reach the handler and must not end the session.
            for control in [&b"pong"[..], br#"{"event":"subscribe","code":0}"#] {
                replay.frame(venue, 0, T0 * 1000, control).unwrap();
            }
            let input: Vec<[Vec<u8>; 2]> = (0..N).map(|i| frame(venue, i)).collect();
            #[allow(clippy::needless_range_loop)]
            for kind in 0..2 {
                let first = replay.counts().0;
                let send = |i: usize| {
                    let recv = (T0 + i as i64 * 3) * 1000 + 900;
                    // The second leg repeats every frame and must be dropped.
                    for leg in 0..2 {
                        replay.frame(venue, leg, recv, &input[i][kind]).unwrap();
                    }
                };
                (0..100).for_each(send);
                let before = CALLS.load(Relaxed);
                let started = Instant::now();
                (100..N as usize).for_each(send);
                let ns = started.elapsed().as_nanos() as f64 / (2.0 * (N - 100) as f64);
                let calls = CALLS.load(Relaxed) - before;
                eprintln!("{venue:?} kind={kind} {ns:.0} ns/frame, {calls} allocations");
                assert_eq!(calls, 0, "{venue:?} kind {kind} allocated");
                assert_eq!(
                    replay.counts(),
                    (first + N as u64, 0),
                    "{venue:?} kind {kind} published"
                );
            }
        }
    }
}
