//! What IPC and ZMQ subscribers of `mkt_us_sip` receive for a given SIP frame.

use iceoryx2::prelude::*;
use mkt_signal::mkt_us_sip::msg::*;
use mkt_signal::mkt_us_sip::Relay;
use std::time::Duration;

#[test]
fn frames_become_messages() {
    let unit = format!("mkt_us_sip_unit_{}", std::process::id());
    let endpoint = format!("ipc:///tmp/{unit}");
    let relay = Relay::new(&unit, Some(&endpoint), &["AAPL".into(), "BRK.B".into()]).unwrap();
    let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
    let subscriber = node
        .service_builder(&ServiceName::new(&unit).unwrap())
        .publish_subscribe::<UsStockSipMsg>()
        .open()
        .unwrap()
        .subscriber_builder()
        .create()
        .unwrap();
    let context = zmq::Context::new();
    // Everything, and one ticker's quotes only.
    let [all, aapl] = ["", "quote/AAPL/"].map(|topic| {
        let socket = context.socket(zmq::SUB).unwrap();
        socket.set_rcvtimeo(500).unwrap();
        socket.set_subscribe(topic.as_bytes()).unwrap();
        socket.connect(&endpoint).unwrap();
        socket
    });
    std::thread::sleep(Duration::from_millis(300));

    let t = "2026-12-28T02:00:00.123456789Z";
    let quote = |s: &str, bid: f64, bs: u32, ask: f64, c: &str| {
        format!(
            r#"{{"T":"q","S":"{s}","bx":"U","bp":{bid},"bs":{bs},"ax":"Q","ap":{ask},"as":400,"c":["{c}"],"z":"C","t":"{t}"}}"#
        )
    };
    let frame = format!(
        r#"[{},{},{},{},{{"T":"t","S":"BRK.B","i":52983525029461,"x":"D","p":500.25,"s":7,"c":[" ","I"],"z":"A","t":"{t}"}},{{"T":"x","S":"AAPL","i":1,"x":"D","p":1,"s":1,"a":"C","t":"{t}","z":"C"}}]"#,
        quote("BRK.B", 500.0, 100, 500.5, "R"),
        quote("AAPL", 250.1, 200, 250.1, "R"),
        // Same time and prices again: a real SIP update, not a duplicate.
        quote("AAPL", 250.1, 200, 250.1, "Y"),
        // An empty side is not published.
        quote("AAPL", 0.0, 0, 250.1, "R"),
    );
    relay
        .on_frame(1_798_423_200_200_000, frame.as_bytes())
        .unwrap();
    // A broken frame is dropped, an error message ends the session.
    relay.on_frame(1, b"[{\"T\":\"q\"").unwrap();
    let refused = br#"[{"T":"error","code":407,"msg":"slow client"}]"#;
    assert!(relay.on_frame(1, refused).is_err());

    let got: Vec<UsStockSipMsg> =
        std::iter::from_fn(|| subscriber.receive().unwrap().map(|m| *m)).collect();
    let common = UsStockSipMsg {
        kind: KIND_QUOTE,
        tape: b'C',
        sip_ns: 1_798_423_200_123_456_789,
        recv_us: 1_798_423_200_200_000,
        ask_size: 400.0,
        bid_exchange: b'U',
        ask_exchange: b'Q',
        conditions: *b"R\0\0\0",
        ..Default::default()
    };
    let aapl_quote = UsStockSipMsg {
        seq: 1,
        flags: FLAG_LOCKED,
        symbol: symbol_bytes(b"AAPL").unwrap(),
        bid: 250.1,
        bid_size: 200.0,
        ask: 250.1,
        ..common
    };
    let want = [
        UsStockSipMsg {
            symbol: symbol_bytes(b"BRK.B").unwrap(),
            bid: 500.0,
            bid_size: 100.0,
            ask: 500.5,
            ..common
        },
        aapl_quote,
        UsStockSipMsg {
            seq: 2,
            flags: FLAG_LOCKED | FLAG_IRREGULAR,
            conditions: *b"Y\0\0\0",
            ..aapl_quote
        },
        UsStockSipMsg {
            kind: KIND_TRADE,
            tape: b'A',
            flags: FLAG_ODD_LOT | FLAG_OFF_EXCHANGE,
            seq: 3,
            symbol: symbol_bytes(b"BRK.B").unwrap(),
            trade_id: 52_983_525_029_461,
            bid: 500.25,
            bid_size: 7.0,
            ask_size: 0.0,
            bid_exchange: b'D',
            ask_exchange: 0,
            conditions: *b" I\0\0",
            inferred_side: b'N',
            ..common
        },
    ];
    assert_eq!(got, want);
    assert_eq!(got[0].msg_type, 1020);

    let relayed = |socket: &zmq::Socket| -> Vec<(String, Vec<u8>)> {
        std::iter::from_fn(|| socket.recv_multipart(0).ok())
            .map(|m| (String::from_utf8(m[0].clone()).unwrap(), m[1].clone()))
            .collect()
    };
    let topics = ["quote/BRK.B/", "quote/AAPL/", "quote/AAPL/", "trade/BRK.B/"];
    let wire: Vec<_> = want
        .iter()
        .zip(topics)
        .map(|(m, topic)| (topic.to_string(), m.as_bytes().to_vec()))
        .collect();
    assert_eq!(relayed(&all), wire);
    assert_eq!(relayed(&aapl), wire[1..3]);

    // Trades are judged against the quote in force until it is withdrawn or the line drops.
    let trade = |price: f64| {
        let raw = format!(
            r#"[{{"T":"t","S":"BRK.B","i":1,"x":"N","p":{price},"s":7,"c":[" "],"z":"A","t":"{t}"}}]"#
        );
        relay.on_frame(1, raw.as_bytes()).unwrap();
        let m = subscriber.receive().unwrap().unwrap();
        (m.inferred_side, m.side_basis)
    };
    assert_eq!(trade(500.5), (b'B', b'Q'));
    assert_eq!(trade(500.0), (b'S', b'Q'));
    assert_eq!(trade(500.25), (b'B', b'T'));
    let empty = format!("[{}]", quote("BRK.B", 0.0, 0, 500.5, "R"));
    relay.on_frame(1, empty.as_bytes()).unwrap();
    assert_eq!(trade(500.5), (b'B', b'T'));
    relay.on_disconnect();
    assert_eq!(trade(400.0), (b'N', 0));

    // The list changes on the fly: a kept ticker keeps its state, a removed one is silent.
    assert_eq!(trade(401.0), (b'B', b'T'));
    relay.set_tickers(&["BRK.B".into(), "XLF".into()]).unwrap();
    assert_eq!(trade(401.0), (b'B', b'T'));
    let two = format!(
        "[{},{}]",
        quote("AAPL", 1.0, 1, 2.0, "R"),
        quote("XLF", 1.0, 1, 2.0, "R")
    );
    relay.on_frame(1, two.as_bytes()).unwrap();
    let m = subscriber.receive().unwrap().unwrap();
    assert_eq!(m.symbol, symbol_bytes(b"XLF").unwrap());
    assert!(subscriber.receive().unwrap().is_none());
}
