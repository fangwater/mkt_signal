//! Runs emt_engine and the desk of pre_trade together, on real shared memory and with the fake SDK library.
#![cfg(feature = "emt-sdk")]

mod common;

use cn_equity::emt::account::{Limits, News};
use cn_equity::emt::desk::{Desk, DeskConfig, Link};
use cn_equity::emt::engine;
use cn_equity::emt::engine_config::EngineConfig;
use cn_equity::emt::ipc::{Services, QUERY_REQS, QUERY_RESPS};
use cn_equity::emt::msg::{Kind, Reply, Request, MAX_CLIENT_QUERY, NOT_SENT};
use cn_equity::emt::normalize::Market;
use cn_equity::emt::trade::{Order, OrderSide};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Stops the processes even when an assertion fails.
struct Stop<'a>(&'a AtomicBool);
impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn orders_go_out_and_their_states_come_back() {
    // The only test in this binary, so nothing reads the environment meanwhile.
    std::env::set_var("EMT_ENGINE_TEST_USER", "user");
    std::env::set_var("EMT_ENGINE_TEST_PASSWORD", "");
    let namespace = format!("emt_processes_test_{}", std::process::id());
    let engine_config = EngineConfig {
        sdk_library: common::build_fake("fake_emt_trader"),
        log_dir: "/tmp/shared".into(),
        gateway: "127.0.0.1:1".parse().unwrap(),
        local_ip: "127.0.0.2".parse().unwrap(),
        user_env: "EMT_ENGINE_TEST_USER".into(),
        password_env: "EMT_ENGINE_TEST_PASSWORD".into(),
        client: 1,
        udp: false,
        event_capacity: 256,
        cpu: None,
        query_seconds: 1,
    };
    let config = DeskConfig {
        stocks: vec!["SSE:600000".into()],
        etfs: vec!["SSE:510050".into()],
        max_etf_units: 1,
        limits: Limits {
            max_order_value_e4: 100_000 * 10_000,
            max_open_orders: 10,
            max_orders_per_second: 10,
            fee_e4: 0,
        },
    };
    let link = Link::open("test", &namespace).unwrap();
    let services = Services::new("test_client", &namespace).unwrap();
    let queries = services.requests(QUERY_REQS).unwrap();
    let queries = queries.publisher_builder().create().unwrap();
    let answers = services.replies(QUERY_RESPS).unwrap();
    let answers = answers.subscriber_builder().create().unwrap();
    let mut desk = Desk::new(&config, Instant::now()).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        let (stop, namespace) = (&stop, namespace.as_str());
        // Without an engine, queries fail and are repeated.
        link.poll(&mut desk, Instant::now()).unwrap();
        assert!(desk.take_log()[0].contains("not running"));
        let print = |line: &str| println!("{line}");
        scope.spawn(move || engine::run(&engine_config, namespace, true, stop, print).unwrap());

        let wait = |desk: &mut Desk, done: &mut dyn FnMut(&mut Desk) -> bool| {
            let deadline = Instant::now() + Duration::from_secs(20);
            while !done(desk) {
                assert!(Instant::now() < deadline, "{:?}", desk.take_log());
                link.poll(desk, Instant::now()).unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        wait(&mut desk, &mut |desk| desk.ready());
        desk.take_news();
        let order = |client_ref, side, market, symbol: &[u8; 6], price_e4, quantity| Order {
            client_ref,
            market,
            symbol: *symbol,
            side,
            price_e4,
            quantity,
        };
        let place = |desk: &mut Desk, order: Order| -> anyhow::Result<()> {
            let payload = desk.place(&order, Instant::now())?;
            link.send(desk, &payload)
        };
        let error = |result: anyhow::Result<()>| result.unwrap_err().to_string();
        // Status and counter ID of the next order state.
        let state = |desk: &mut Desk, client_ref: u32| {
            let mut found = None;
            wait(desk, &mut |desk| {
                for news in desk.take_news() {
                    if let News::Order(raw) = news {
                        assert_eq!({ raw.order_client_id }, client_ref);
                        found = Some(({ raw.order_status }, { raw.order_emt_id }));
                    }
                }
                found.is_some()
            });
            found.unwrap()
        };
        let etf = (Market::Sse, *b"510050");
        // One unit needs 300 of 600000 (there are 500) and 200 of 000001.
        let short = desk.convert(1, etf, 1, Instant::now()).unwrap_err();
        assert!(short.to_string().contains("200 shares of SZSE:000001"));
        // A resting sale of 300 leaves only 200 to sell.
        let sell = |client_ref, quantity| {
            order(
                client_ref,
                OrderSide::Sell,
                Market::Sse,
                b"600000",
                100_200,
                quantity,
            )
        };
        place(&mut desk, sell(2, 300)).unwrap();
        let (status, id) = state(&mut desk, 2);
        assert_eq!(status, 4);
        assert!(error(place(&mut desk, sell(3, 300))).contains("only 200 sellable"));
        link.send(&mut desk, &Desk::cancel(2, id).unwrap()).unwrap();
        assert_eq!(state(&mut desk, 2).0, 5);
        // Not configured on its own, but in the basket. Costs more than there is.
        let buy = order(4, OrderSide::Buy, Market::Szse, b"000001", 100_100, 200);
        assert!(error(place(&mut desk, buy)).contains("not enough cash"));
        // The engine keeps the numbers of its own queries for itself.
        let query = Request {
            kind: Kind::QueryFund,
            create_time_us: 0,
            request_id: MAX_CLIENT_QUERY + 1,
            body: &[],
        };
        queries.send_copy(query.to_payload().unwrap()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let code = loop {
            assert!(Instant::now() < deadline, "the query was not refused");
            let Some(sample) = answers.receive().unwrap() else {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            };
            let reply = Reply::parse(sample.payload()).unwrap();
            if reply.request_id == query.request_id {
                break reply.error.error_id;
            }
            assert!(reply.request_id <= MAX_CLIENT_QUERY);
        };
        assert_eq!(code, NOT_SENT);
        // The canceled 300 are free again.
        place(&mut desk, sell(5, 500)).unwrap();
        assert_eq!(state(&mut desk, 5).0, 4);
    });
}
