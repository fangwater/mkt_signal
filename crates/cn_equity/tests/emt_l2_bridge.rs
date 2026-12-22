//! Drives the bridge with a fake SDK library built from the official headers.
//! The vendor library is never loaded.
#![cfg(feature = "emt-sdk")]

mod common;

use chrono::NaiveDate;
use cn_equity::emt::config::Config;
use cn_equity::emt::feed::run;
use cn_equity::emt::local::{service, LocalBooks, SNAP_BUFFER};
use cn_equity::emt::native::Native;
use cn_equity::emt::normalize::{Kind, Market, Side, Snap, Tick};
use cn_equity::emt::raw::RawSnap;
use crossbeam_channel::Receiver;
use iceoryx2::prelude::*;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::OnceLock;
use std::time::Duration;

fn fake_sdk() -> PathBuf {
    static LIBRARY: OnceLock<PathBuf> = OnceLock::new();
    LIBRARY
        .get_or_init(|| common::build_fake("fake_emt_l2"))
        .clone()
}
fn config() -> Config {
    let mut config: Config =
        toml::from_str(include_str!("../../../config/emt_l2.example.toml")).unwrap();
    config.sdk_library = fake_sdk();
    config.tick_capacity = 64;
    config.snap_capacity = 64;
    config
}
fn next<T>(events: &Receiver<T>) -> T {
    events.recv_timeout(Duration::from_secs(5)).unwrap()
}

#[test]
fn delivers_normalized_events_in_order() {
    let config = config();
    let day = NaiveDate::from_ymd_opt(2026, 12, 22).unwrap();
    let native = Native::new(&config).unwrap();
    assert_eq!(native.version().unwrap(), "fake-1");
    native.connect(&config, c"user", c"password").unwrap();

    let ticks: Vec<_> = (0..4)
        .map(|_| Tick::from_raw(&next(&native.szse_ticks), day).unwrap())
        .collect();
    assert_eq!(
        ticks.iter().map(|t| t.seq).collect::<Vec<_>>(),
        [1, 2, 3, 5]
    );
    assert!(ticks
        .iter()
        .all(|t| &t.symbol == b"000001" && t.channel == 2011 && t.nic_ns == Some(123_456_789)));
    assert_eq!(
        (ticks[0].price_e4, ticks[0].quantity_e3),
        (100_100, 200_000)
    );
    assert_eq!(ticks[2].kind, Kind::Trade { aggressor: None });
    assert_eq!((ticks[2].buy_id, ticks[2].sell_id), (1, 2));
    assert_eq!(ticks[3].kind, Kind::Cancel { side: Side::Buy });

    let trade = Tick::from_raw(&next(&native.sse_ticks), day).unwrap();
    assert_eq!(trade.amount_matches(), Some(true));
    let snap = Snap::from_raw(&next(&native.snaps)).unwrap();
    assert_eq!(snap.bids[9].price_e4, 100_000);
    assert_eq!(snap.bids[9].quantity_e3, 5_000);

    let server = "127.0.0.1:2".parse().unwrap();
    native.rebuild(server, Market::Szse, 0, 2011, 4, 4).unwrap();
    let rebuilt = Tick::from_raw(&next(&native.szse_ticks), day).unwrap();
    assert!(rebuilt.rebuilt && rebuilt.seq == 4 && rebuilt.nic_ns.is_none());
    native.rebuild(server, Market::Sse, 6, 3, 2, 3).unwrap();
    assert_eq!(next(&native.sse_ticks).seq, 2);
    assert_eq!(next(&native.sse_ticks).seq, 3);
    assert!(native.rebuild(server, Market::Szse, 0, 1, 4, 4).is_err());

    let drops = native.drops();
    assert_eq!(drops.unknown_ticks, 1);
    assert_eq!((drops.sse_ticks, drops.szse_ticks, drops.snaps), (0, 0, 0));
}
#[test]
fn local_books_follow_the_published_ticks() {
    std::env::set_var("EMT_L2_USER", "user");
    std::env::set_var("EMT_L2_PASSWORD", "password");
    let mut config = config();
    config.business_cpu = None;
    let services = format!("emt_l2_test_{}", std::process::id());
    let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
    let snaps = service::<RawSnap>(&node, &format!("{services}/snap"), SNAP_BUFFER)
        .unwrap()
        .subscriber_builder()
        .create()
        .unwrap();
    let stock = (Market::Szse, *b"000001");
    let quiet = (Market::Sse, *b"600000");
    let mut books = LocalBooks::open(&services, [stock, quiet]).unwrap();
    let (mut taken, mut tops, mut snap_count) = (0, Vec::new(), 0);
    let last = std::thread::scope(|scope| {
        let feed = scope.spawn(|| {
            let mut last = serde_json::Value::Null;
            let limit = Some(Duration::from_millis(300));
            run(&config, &services, limit, &AtomicBool::new(false), |line| {
                last = line
            })
            .unwrap();
            last
        });
        while !feed.is_finished() {
            taken += books
                .poll(64, |tick, book| {
                    if tick.symbol[..6] == quiet.1 {
                        return;
                    }
                    let quantity = |side| book.best(side).map_or(0, |level| level.quantity_e3);
                    let (bid, ask) = (quantity(Side::Buy), quantity(Side::Sell));
                    tops.push((tick.seq, bid, ask, book.crossed(), book.gap()));
                })
                .unwrap();
            snap_count += usize::from(snaps.receive().unwrap().is_some());
            std::thread::sleep(Duration::from_millis(1));
        }
        feed.join().unwrap()
    });
    // One more is the trade of the quiet stock.
    assert_eq!(taken, 5);
    // Crossed by the ask, half traded on both sides, then the bid is canceled
    // after a lost tick.
    let expected = [
        (1, 200_000, 0, false, false),
        (2, 200_000, 200_000, true, false),
        (3, 100_000, 100_000, true, false),
        (5, 0, 100_000, false, true),
    ];
    assert_eq!(tops, expected);
    let book = books.book(stock.0, &stock.1).unwrap();
    assert_eq!(book.quantity_at(Side::Sell, 100_100), 100_000);
    // No trust in a book that lost a tick. The other one is empty, so its quote
    // is the snapshot's.
    assert_eq!(books.quote(stock.0, &stock.1), None);
    let quote = books.quote(quiet.0, &quiet.1).unwrap();
    assert_eq!((quote.bid_e4, quote.ask_e4), (100_100, 100_200));
    assert_eq!((quote.bid_quantity, quote.ask_quantity), (300, 200));
    assert!(quote.recv_ns > 0);
    assert_eq!(snap_count, 1);
    assert_eq!(last["channels"][1]["missing"], 1);
}
#[test]
fn full_queue_drops_and_counts_without_blocking() {
    let mut config = config();
    config.tick_capacity = 2;
    let native = Native::new(&config).unwrap();
    native.connect(&config, c"user", c"password").unwrap();
    // The snapshot is the last scripted event, so every tick was offered.
    next(&native.snaps);
    assert_eq!(native.drops().szse_ticks, 2);
    assert_eq!(native.szse_ticks.len(), 2);
}
#[test]
fn failures_are_errors() {
    let mut config = config();
    let native = Native::new(&config).unwrap();
    let error = native.connect(&config, c"user", c"wrong").unwrap_err();
    assert!(error.to_string().contains("code 7"));
    config.sdk_library = "/nonexistent/libemt.so".into();
    assert!(Native::new(&config).is_err());
}
