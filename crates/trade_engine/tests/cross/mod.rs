//! Five engines on one pinned thread against a local WebSocket server: orders
//! go IPC → socket, replies come back socket → IPC, one engine restarts alone.
use futures_util::{SinkExt, StreamExt};
use iceoryx2::prelude::*;
use order_common::{OrderType, Side, TradingVenue};
use runtime_common::{hot_core, ipc_service_name::build_service_name, mkt_cfg::WsRouteConfig};
use serde_json::{json, Value};
use signal_common::tick_math::QuantizedValue;
use std::{
    collections::HashMap,
    sync::mpsc::{channel, Receiver, Sender},
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use trade_engine::{
    bybit::BybitNewOrderParams,
    okex::{OkexNewOrderParams, OkexOrderType},
    order_latency,
    trade_request::{
        BinanceMarginBorrow, BinanceNewOrderParams, BitgetNewOrderParams, GateNewOrderParams,
        PreparedTradeRequest, TradeRequestIpcPayload, TradeRequestParams, TradeRequestType,
    },
    TradeEngine,
};

const VENUES: [TradingVenue; 5] = [
    TradingVenue::BinanceFutures,
    TradingVenue::BitgetFutures,
    TradingVenue::GateFutures,
    TradingVenue::BybitFutures,
    TradingVenue::OkexFutures,
];
const ROUNDS: usize = 200;

/// The refusal each exchange sends for an order, or `None` for other messages.
fn refusal(name: &str, order: &Value) -> Option<Value> {
    let id = |key: &str| order[key].clone();
    Some(match name {
        "binance" if order["method"] == "order.place" => {
            json!({"id": id("id"), "status": 400, "error": {"code": -2019, "msg": "refused"}})
        }
        "bitget" if order["op"] == "trade" => {
            json!({"event": "error", "id": id("id"), "topic": "place-order", "code": "25202", "msg": "refused"})
        }
        "bybit" if order["op"] == "order.create" => {
            json!({"reqId": id("reqId"), "op": "order.create", "retCode": 110007, "retMsg": "refused", "data": {}})
        }
        "gate" if order["channel"] == "futures.order_place" => {
            json!({"request_id": order["payload"]["req_id"], "header": {"channel": "futures.order_place", "status": "400"},
                "data": {"errs": {"label": "REFUSED", "message": "refused"}}})
        }
        "okex" if order["op"] == "order" => {
            // The instrument is addressed by the code served in `serve_okx_instruments`.
            assert_eq!(order["args"][0]["instIdCode"], 7);
            json!({"id": id("id"), "op": "order", "code": "1", "msg": "",
                "data": [{"clOrdId": order["args"][0]["clOrdId"], "ordId": "", "sCode": "51008", "sMsg": "refused"}]})
        }
        "binance" if order["action"] == "place_order" => {
            json!({"id": id("id"), "event": "place_order", "code": 400001, "msg": "refused"})
        }
        _ => return None,
    })
}

/// One listener per exchange, on a thread of its own.
fn serve(seen: Sender<(&'static str, Instant, String)>) -> HashMap<&'static str, String> {
    let (ports, urls) = channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            for venue in VENUES {
                let name = venue.trade_engine_exchange();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                ports
                    .send((name, format!("ws://{}", listener.local_addr().unwrap())))
                    .unwrap();
                let seen = seen.clone();
                tokio::spawn(async move {
                    while let Ok((stream, _)) = listener.accept().await {
                        let seen = seen.clone();
                        tokio::spawn(async move {
                            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                            while let Some(Ok(message)) = ws.next().await {
                                let Message::Text(text) = message else {
                                    continue;
                                };
                                let at = Instant::now();
                                let value: Value =
                                    serde_json::from_str(&text).unwrap_or(Value::Null);
                                if text == "ping" {
                                    let _ = ws.send(Message::Text("pong".into())).await;
                                    continue;
                                }
                                let reply = match refusal(name, &value) {
                                    Some(reply) => {
                                        let _ = seen.send((name, at, text));
                                        reply
                                    }
                                    None if name == "binance" && value["action"] == "login" => {
                                        json!({"event": "login", "code": 0})
                                    }
                                    None if name == "bybit" && value["op"] == "auth" => {
                                        json!({"op": "auth", "retCode": 0})
                                    }
                                    None if name == "okex" && value["op"] == "login" => {
                                        json!({"event": "login", "code": "0", "msg": ""})
                                    }
                                    None => continue,
                                };
                                let _ = ws.send(Message::Text(reply.to_string())).await;
                            }
                        });
                    }
                });
            }
            drop(ports);
            std::future::pending::<()>().await
        })
    });
    urls.into_iter().collect()
}

/// Answers every request with the instrument list the OKX engine looks codes up in.
fn serve_okx_instruments() -> String {
    let (url, address) = channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            url.send(format!("http://{}", listener.local_addr().unwrap()))
                .unwrap();
            let body = json!({"code": "0", "msg": "",
                "data": [{"instId": "BTC-USDT-SWAP", "instIdCode": 7}]})
            .to_string();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(reply.as_bytes()).await;
            }
        })
    });
    address.recv().unwrap()
}

fn order(venue: TradingVenue, id: i64) -> PreparedTradeRequest {
    let q = |value| QuantizedValue::from_decimal(value).unwrap();
    let (side, order_type) = (Side::Buy, OrderType::Limit);
    let (quantity_qv, price_qv, reduce_only) = (q(0.01), q(60000.5), false);
    let symbol = "BTCUSDT".to_string();
    let (kind, params) = match venue {
        TradingVenue::BinanceFutures => (
            TradeRequestType::BinanceWsNewUMOrder,
            BinanceNewOrderParams {
                symbol,
                side,
                order_type,
                quantity_qv,
                quote_order_qty_qv: QuantizedValue::zero(),
                price_qv,
                reduce_only,
                margin_borrow: BinanceMarginBorrow::None,
                ws_response_full: false,
                ws_um_response_result: false,
                ws_margin_limit_maker: false,
            }
            .to_bytes(),
        ),
        TradingVenue::BitgetFutures => (
            TradeRequestType::BitgetNewUMOrder,
            BitgetNewOrderParams {
                symbol,
                side,
                order_type,
                quantity_qv,
                price_qv,
                reduce_only,
            }
            .to_bytes(),
        ),
        TradingVenue::GateFutures => (
            TradeRequestType::GateFuturesNewOrder,
            GateNewOrderParams {
                symbol: "BTC_USDT".into(),
                side,
                order_type,
                quantity_qv: q(1.0),
                price_qv,
                reduce_only,
                auto_borrow_repay: false,
            }
            .to_bytes(),
        ),
        TradingVenue::OkexFutures => (
            TradeRequestType::OkexNewUMOrder,
            OkexNewOrderParams {
                side,
                order_type: OkexOrderType::Limit,
                reduce_only,
                quantity_qv,
                price_qv,
                symbol: "BTC-USDT-SWAP".into(),
                client_order_id: id,
            }
            .to_bytes(),
        ),
        _ => (
            TradeRequestType::BybitNewUMOrder,
            BybitNewOrderParams {
                symbol,
                side,
                order_type,
                quantity_qv,
                price_qv,
                reduce_only,
                is_leverage: false,
            }
            .to_bytes(),
        ),
    };
    let now = runtime_common::time_util::get_timestamp_us();
    let params = TradeRequestParams::try_from_slice(&params.unwrap()).unwrap();
    PreparedTradeRequest::new(kind, now, id, params)
}

type Requests = iceoryx2::port::publisher::Publisher<ipc::Service, TradeRequestIpcPayload, ()>;
type Replies = iceoryx2::port::subscriber::Subscriber<ipc::Service, [u8; 64], ()>;

/// The pre-trade side: one publisher and one subscriber per exchange.
struct Client {
    ports: Vec<(TradingVenue, Requests, Replies)>,
    seen: Receiver<(&'static str, Instant, String)>,
}

impl Client {
    fn new(seen: Receiver<(&'static str, Instant, String)>) -> Self {
        let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
        let ports = VENUES.map(|venue| {
            let name = venue.trade_engine_exchange();
            let service = |base: &str| {
                ServiceName::new(&build_service_name(&format!("{base}/{name}"))).unwrap()
            };
            let requests = node
                .service_builder(&service("order_reqs"))
                .publish_subscribe::<TradeRequestIpcPayload>()
                .subscriber_max_buffer_size(256)
                .open_or_create()
                .unwrap()
                .publisher_builder()
                .create()
                .unwrap();
            let replies = node
                .service_builder(&service("order_resps"))
                .publish_subscribe::<[u8; 64]>()
                .subscriber_max_buffer_size(256)
                .open_or_create()
                .unwrap()
                .subscriber_builder()
                .create()
                .unwrap();
            (venue, requests, replies)
        });
        Self {
            ports: ports.into(),
            seen,
        }
    }

    /// Sends one order; returns IPC send → server receive and server receive → reply on IPC.
    fn round_trip(&self, venue: TradingVenue, id: i64) -> Option<(Duration, Duration)> {
        let (_, requests, replies) = self.ports.iter().find(|p| p.0 == venue).unwrap();
        while replies.receive().unwrap().is_some() {}
        while self.seen.try_recv().is_ok() {}
        let order = order(venue, id);
        let mut slot = requests.loan_uninit().unwrap();
        order.write_to_uninit_slot(slot.payload_mut()).unwrap();
        let sent = Instant::now();
        unsafe { slot.assume_init() }.send().unwrap();
        while sent.elapsed() < Duration::from_millis(300) {
            let Some(reply) = replies.receive().unwrap() else {
                std::hint::spin_loop();
                continue;
            };
            let done = Instant::now();
            assert_eq!(i64::from_le_bytes(reply[4..12].try_into().unwrap()), id);
            assert_ne!(u16::from_le_bytes(reply[16..18].try_into().unwrap()), 200);
            // Refused here because the connection is not up yet.
            let Ok((name, at, text)) = self.seen.try_recv() else {
                return None;
            };
            assert_eq!(name, venue.trade_engine_exchange());
            assert!(text.contains(&id.to_string()), "{text}");
            return Some((at - sent, done - at));
        }
        None
    }

    fn wait_until_ready(&self, venue: TradingVenue) {
        let begin = Instant::now();
        while self.round_trip(venue, 1_000_001).is_none() {
            assert!(
                begin.elapsed() < Duration::from_secs(15),
                "{venue:?} is not trading"
            );
        }
    }
}

/// (thread name, allowed CPUs) of every thread in this process.
fn threads() -> Vec<(String, String)> {
    let field = |status: &str, key: &str| {
        let line = status.lines().find(|line| line.starts_with(key)).unwrap();
        line[key.len()..].trim().to_string()
    };
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.unwrap().path().join("status")).ok())
        .map(|status| {
            (
                field(&status, "Name:"),
                field(&status, "Cpus_allowed_list:"),
            )
        })
        .collect()
}

/// Settings are process-wide, so each backend has a test binary of its own.
pub fn trade_from_one_core(backends: &str) {
    let core = std::thread::available_parallelism().unwrap().get() - 1;
    for (key, value) in [
        (
            "IPC_NAMESPACE",
            format!("cross_test_{}", std::process::id()),
        ),
        ("BINANCE_ACCOUNT_MODE", "STANDARD".into()),
        ("TRADE_ENGINE_EXEC_BACKEND_MAP", backends.into()),
        ("LTP_PORTFOLIO_ID", "1".into()),
        ("LTP_API_KEY", "test".into()),
        ("LTP_API_SECRET", "test".into()),
        ("LTP_REST_URL", "http://127.0.0.1:9".into()),
        ("BITGET_API_KEY", "test".into()),
        ("BITGET_API_SECRET", "test".into()),
        ("BITGET_API_PASSPHRASE", "test".into()),
        ("GATE_API_KEY", "test".into()),
        ("GATE_API_SECRET", "test".into()),
        ("BYBIT_API_KEY", "test".into()),
        ("BYBIT_API_SECRET", "test".into()),
        ("OKX_API_KEY", "test".into()),
        ("OKX_API_SECRET", "test".into()),
        ("OKX_PASSPHRASE", "test".into()),
        ("OKX_BASE_URL", serve_okx_instruments()),
    ] {
        std::env::set_var(key, value);
    }
    // The UTA account client reads its source IP from here; nothing connects with it.
    let dir = std::env::temp_dir().join(format!("cross_engine_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("trade_engine.toml"),
        "local_ips = [\"192.0.2.1\", \"192.0.2.2\"]\n",
    )
    .unwrap();
    std::env::set_current_dir(&dir).unwrap();
    let _log = async_log::init_default("error").unwrap();
    account_common::init_binance_account_mode("test");
    let (seen_tx, seen_rx) = channel();
    let urls = serve(seen_tx);
    std::env::set_var("LTP_WS_URL", &urls["binance"]);

    let stop = CancellationToken::new();
    let bitget = stop.child_token();
    let (stopped_tx, stopped) = channel();
    let engine = {
        let (stop, bitget) = (stop.clone(), bitget.clone());
        std::thread::Builder::new()
            .name("hot".into())
            .spawn(move || {
                let runtime = hot_core::enter(core).unwrap();
                let run = |venue: TradingVenue, token| {
                    let url = urls[venue.trade_engine_exchange()].clone();
                    let key = account_common::ApiKey {
                        name: "test".into(),
                        key: "test".into(),
                        secret: "test".into(),
                    };
                    let ips = vec!["127.0.0.1".parse().unwrap(), "127.0.0.2".parse().unwrap()];
                    TradeEngine::new(ips, vec![key], None, WsRouteConfig::default())
                        .with_mock_ws(url)
                        .run_cross(venue, token)
                };
                tokio::task::LocalSet::new().block_on(&runtime, async {
                    let mut others = tokio::task::JoinSet::new();
                    for venue in VENUES {
                        if venue != TradingVenue::BitgetFutures {
                            others.spawn_local(run(venue, stop.clone()));
                        }
                    }
                    tokio::task::spawn_local(hot_core::spin(
                        |passes| {
                            println!(
                                "pass p50={}ns p99={}ns max={}ns",
                                passes.quantile(0.5),
                                passes.quantile(0.99),
                                passes.max()
                            )
                        },
                        Duration::from_secs(1),
                    ));
                    run(TradingVenue::BitgetFutures, bitget).await.unwrap();
                    stopped_tx.send(()).unwrap();
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let again =
                        tokio::task::spawn_local(run(TradingVenue::BitgetFutures, stop.clone()));
                    stop.cancelled().await;
                    again.await.unwrap().unwrap();
                    for sent in order_latency::take() {
                        println!(
                            "{} orders={} engine p50={}ns p99={}ns",
                            sent.exchange,
                            sent.engine_ns.count(),
                            sent.engine_ns.quantile(0.5),
                            sent.engine_ns.quantile(0.99)
                        );
                    }
                });
            })
            .unwrap()
    };

    let client = Client::new(seen_rx);
    for venue in VENUES {
        client.wait_until_ready(venue);
    }
    for venue in VENUES {
        let mut out = hot_core::Histogram::default();
        let mut back = hot_core::Histogram::default();
        for round in 0..ROUNDS {
            let times = client.round_trip(venue, 2_000_000 + round as i64);
            let (there, reply) = times.unwrap_or_else(|| panic!("{venue:?} lost an order"));
            out.record(there.as_nanos() as u64);
            back.record(reply.as_nanos() as u64);
        }
        println!(
            "{}: ipc→server p50={}us p99={}us; server→ipc p50={}us p99={}us",
            venue.trade_engine_exchange(),
            out.quantile(0.5) / 1000,
            out.quantile(0.99) / 1000,
            back.quantile(0.5) / 1000,
            back.quantile(0.99) / 1000
        );
    }

    // Only the trading thread may run on the hot core.
    let on_core = core.to_string();
    let all = threads();
    let hot: Vec<_> = all.iter().filter(|(_, cpus)| *cpus == on_core).collect();
    assert_eq!(hot.len(), 1, "{all:?}");
    assert_eq!(hot[0].0, "hot");

    // One exchange stops: the others keep trading, then it comes back.
    bitget.cancel();
    stopped.recv_timeout(Duration::from_secs(8)).unwrap();
    assert!(client
        .round_trip(TradingVenue::BitgetFutures, 3_000_001)
        .is_none());
    assert!(client
        .round_trip(TradingVenue::GateFutures, 3_000_002)
        .is_some());
    let begin = Instant::now();
    let mut slowest = Duration::ZERO;
    let mut id = 3_100_000;
    while begin.elapsed() < Duration::from_secs(3) {
        id += 1;
        let (there, _) = client.round_trip(TradingVenue::GateFutures, id).unwrap();
        slowest = slowest.max(there);
    }
    println!("slowest Gate order while Bitget restarts: {slowest:?}");
    assert!(slowest < Duration::from_millis(50), "{slowest:?}");
    client.wait_until_ready(TradingVenue::BitgetFutures);
    assert!(client
        .round_trip(TradingVenue::BinanceFutures, 3_000_003)
        .is_some());

    stop.cancel();
    engine.join().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
