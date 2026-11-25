use super::*;
use crate::{
    common::trade_msg_parser::{parse_trade, TradeSide},
    depth_pub::{app::decode_incremental, depth_msg::DEPTH25_MAX_BYTES},
    factor_pub::trade_flow_feature_pub::app::decode_depth25_for_test,
    spread_pbs::publisher::{SPREAD_PAYLOAD_BYTES, TRADE_PAYLOAD_BYTES},
};
use cqg::{
    codec::decode_client,
    contract::{ExchangeListing, ExchangeMap},
    market_data::{run_connected, FeedConfig},
    price::PriceScale,
    proto::{
        api_limit_2::{ApiLimit, ApiLimitEntry, ApiLimitEntryStatusCode, ApiLimitReport},
        cqg::Decimal,
        market_data_2::{
            market_data_subscription::{DomType, Level as SubLevel},
            market_data_subscription_status::StatusCode,
            quote::{Indicator, SalesCondition, Type},
            MarketDataSubscription, MarketDataSubscriptionStatus, MarketState, Quote,
            RealTimeMarketData, TradeAttributes, TradingState,
        },
        metadata_2::{ContractMetadata, ContractMetadataReport, SymbolResolutionReport},
        user_session_2::{LogonResult, Ping, Pong, RealTimeCollapsingLevel},
        web_api_2::{ClientMsg, InformationReport, ServerMsg},
    },
    session::{self, BaseTime, LIMITS_ID},
    transport::{RestartRequired, Transport},
};
use futures::{SinkExt, StreamExt};
use iceoryx2::port::subscriber::Subscriber;
use mkt_parsers::msg::mkt_msg::{AskBidSpreadMsg, IncMsg, Level as IncLevel};
use prost_cqg::Message as _;
use std::{future, sync::Arc, time::Duration};
use symbol_utils::time_util::get_timestamp_us;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_rustls::{
    rustls::{
        self,
        pki_types::{CertificateDer, PrivatePkcs8KeyDer},
        ClientConfig, RootCertStore, ServerConfig,
    },
    server::TlsStream,
    TlsAcceptor,
};
use tokio_tungstenite_v030::{accept_async, tungstenite::Message, Connector, WebSocketStream};

const WAIT: Duration = Duration::from_secs(5);
const BASE: &str = "2026-01-01T00:00:00Z";
const CME: TradingVenue = TradingVenue::CmeFutures;
const NYMEX: TradingVenue = TradingVenue::NymexFutures;
const ES: u32 = 71;
const CL: u32 = 72;

struct Peer {
    socket: WebSocketStream<TlsStream<TcpStream>>,
    symbols: HashMap<u32, (String, i32)>,
}

impl Peer {
    async fn start() -> (Self, Transport) {
        const CA: &[u8] = include_bytes!("../../crates/trade_engine/src/cqg_ws/fixtures/ca.der");
        const CERT: &[u8] =
            include_bytes!("../../crates/trade_engine/src/cqg_ws/fixtures/server.der");
        const KEY: &[u8] =
            include_bytes!("../../crates/trade_engine/src/cqg_ws/fixtures/server-key.der");
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(CA)).unwrap();
        let client = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(CERT)],
                PrivatePkcs8KeyDer::from(KEY).into(),
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("wss://{}/", listener.local_addr().unwrap());
        let tls = TlsAcceptor::from(Arc::new(server));
        let (client, peer) = tokio::join!(
            Transport::connect_with_tls(&endpoint, Some(Connector::Rustls(Arc::new(client)))),
            async {
                let (tcp, _) = listener.accept().await.unwrap();
                accept_async(tls.accept(tcp).await.unwrap()).await.unwrap()
            }
        );
        (
            Self {
                socket: peer,
                symbols: HashMap::new(),
            },
            client.unwrap(),
        )
    }

    async fn send(&mut self, frame: ServerMsg) {
        self.socket
            .send(Message::Binary(frame.encode_to_vec().into()))
            .await
            .unwrap();
    }

    async fn receive(&mut self) -> ClientMsg {
        loop {
            let msg = self.receive_message().await;
            if let Some(ping) = msg.ping {
                self.answer_ping(ping).await;
            } else {
                return msg;
            }
        }
    }

    async fn answer_ping(&mut self, ping: Ping) {
        self.send(ServerMsg {
            pong: Some(Pong {
                token: ping.token,
                ping_utc_time: ping.ping_utc_time,
                pong_utc_time: ping.ping_utc_time,
            }),
            ..Default::default()
        })
        .await;
    }

    async fn receive_message(&mut self) -> ClientMsg {
        let Message::Binary(raw) = timeout(WAIT, self.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            panic!("expected binary CQG message");
        };
        let msg = decode_client(&raw).unwrap();
        assert!(msg.order_requests.is_empty());
        assert!(msg.trade_subscriptions.is_empty());
        msg
    }

    async fn login(&mut self, limit: Option<u32>) {
        let request = self.receive().await;
        assert_eq!(
            request.encode_to_vec(),
            make_logon_with_collapsing().encode_to_vec()
        );
        let logon = request.logon.unwrap();
        assert_eq!(logon.max_collapsing_level, Some(0));
        assert_eq!(logon.protocol_version_minor, Some(303));
        assert_eq!(logon.drop_concurrent_session, Some(false));
        assert_eq!(logon.access_token.as_deref(), Some("loopback"));
        self.send(ServerMsg {
            logon_result: Some(LogonResult {
                protocol_version_major: 2,
                protocol_version_minor: 303,
                base_time: BASE.into(),
                ..Default::default()
            }),
            ping: Some(Ping {
                token: Some("fake-ping".into()),
                ping_utc_time: 42,
            }),
            ..Default::default()
        })
        .await;
        let pong = self.receive().await.pong.unwrap();
        assert_eq!(pong.token.as_deref(), Some("fake-ping"));
        assert_eq!(pong.ping_utc_time, 42);
        let request = self.receive().await;
        assert_eq!(request.information_requests.len(), 1);
        assert_eq!(request.information_requests[0].id, LIMITS_ID);
        assert_eq!(request.information_requests[0].subscribe, Some(true));
        assert!(request.information_requests[0].api_limit_request.is_some());
        let limit_entries = limit
            .into_iter()
            .map(|value| ApiLimitEntry {
                limit: Some(ApiLimit::MarketDataSubscriptions as u32),
                status_code: Some(ApiLimitEntryStatusCode::Success as u32),
                value: Some(value),
                ..Default::default()
            })
            .collect();
        self.send(info(InformationReport {
            id: LIMITS_ID,
            status_code: 1,
            api_limit_report: Some(ApiLimitReport { limit_entries }),
            ..Default::default()
        }))
        .await;
    }

    async fn subscribe(
        &mut self,
        count: usize,
        catalog: impl Fn(&str) -> (u32, i32),
    ) -> Vec<MarketDataSubscription> {
        let mut subscriptions = Vec::new();
        while subscriptions.len() < count {
            let request = self.receive().await;
            if let Some(request) = request.information_requests.first() {
                if let Some(resolve) = &request.symbol_resolution_request {
                    let symbol = resolve.symbol.as_deref().unwrap();
                    let (id, exchange_id) = catalog(symbol);
                    assert_eq!(resolve.preferred_types.as_deref(), Some("F"));
                    assert!(self
                        .symbols
                        .insert(id, (symbol.to_owned(), exchange_id))
                        .is_none());
                    self.send(info(InformationReport {
                        id: request.id,
                        symbol_resolution_report: Some(SymbolResolutionReport {
                            contract_metadata: metadata(id, exchange_id, symbol),
                            deleted: None,
                        }),
                        ..Default::default()
                    }))
                    .await;
                } else {
                    let id = request
                        .contract_metadata_request
                        .as_ref()
                        .unwrap()
                        .contract_id;
                    let (symbol, exchange_id) = &self.symbols[&id];
                    assert_eq!(request.subscribe, Some(true));
                    self.send(info(InformationReport {
                        id: request.id,
                        status_code: 1,
                        contract_metadata_report: Some(ContractMetadataReport {
                            contract_metadata: Some(metadata(id, *exchange_id, symbol)),
                        }),
                        ..Default::default()
                    }))
                    .await;
                }
            } else {
                assert_eq!(request.market_data_subscriptions.len(), 1);
                let subscription = request
                    .market_data_subscriptions
                    .into_iter()
                    .next()
                    .unwrap();
                assert_eq!(subscription.include_market_state, Some(true));
                assert_eq!(subscription.include_trade_attributes, Some(true));
                subscriptions.push(subscription);
            }
        }
        subscriptions
    }

    async fn close(&mut self) {
        self.socket.send(Message::Close(None)).await.unwrap();
    }
}

fn make_logon() -> ClientMsg {
    session::logon(session::Credentials::AccessToken("loopback"), "test").unwrap()
}

fn make_logon_with_collapsing() -> ClientMsg {
    let mut logon = make_logon();
    logon.logon.as_mut().unwrap().max_collapsing_level = Some(0);
    logon
}

fn info(report: InformationReport) -> ServerMsg {
    ServerMsg {
        information_reports: vec![report],
        ..Default::default()
    }
}

fn feed(keys: impl IntoIterator<Item = ContractKey>, level: SubLevel) -> FeedConfig {
    FeedConfig {
        exchanges: ExchangeMap::new([
            ExchangeListing {
                venue: CME,
                exchange_id: 15,
                abbreviation: "CME".into(),
            },
            ExchangeListing {
                venue: NYMEX,
                exchange_id: 17,
                abbreviation: "NYMEX".into(),
            },
        ])
        .unwrap(),
        subscriptions: keys
            .into_iter()
            .map(|key| SubscriptionSpec {
                key,
                level,
                dom: (level == SubLevel::TradesBbaDom).then_some(DomType::ImpliedAndCombined),
            })
            .collect(),
        control_publish_interval: Duration::from_millis(250),
        heartbeat_interval: Duration::from_secs(20),
        heartbeat_timeout: Duration::from_secs(30),
    }
}

fn decimal(significand: i64, exponent: i32) -> Decimal {
    Decimal {
        significand: Some(significand),
        exponent: Some(exponent),
    }
}

#[allow(deprecated)]
fn metadata(contract_id: u32, exchange_id: i32, symbol: &str) -> ContractMetadata {
    ContractMetadata {
        contract_id,
        exchange_id: Some(exchange_id),
        contract_symbol: Some(symbol.into()),
        cfi_code: "FXXXXX".into(),
        maturity_month_year: Some("Z26".into()),
        correct_price_scale: 0.25,
        tick_size: 0.25,
        tick_value: 1.0,
        volume_scale: Some(decimal(5, -1)),
        ..Default::default()
    }
}

fn status(
    subscription: &MarketDataSubscription,
    code: StatusCode,
    level: SubLevel,
    dom: Option<DomType>,
) -> MarketDataSubscriptionStatus {
    MarketDataSubscriptionStatus {
        contract_id: subscription.contract_id,
        request_id: subscription.request_id,
        status_code: code as u32,
        level: level as u32,
        actual_dom_subscription_type: dom.map(|dom| dom as u32),
        market_state_included: Some(true),
        ..Default::default()
    }
}

fn quote(kind: Type, tick: i64, size: i64) -> Quote {
    Quote {
        r#type: kind as u32,
        scaled_price: tick,
        volume: Some(decimal(size, 0)),
        ..Default::default()
    }
}

fn live(trade: Quote, sales_condition: SalesCondition) -> Quote {
    Quote {
        sales_condition: Some(sales_condition as u32),
        ..trade
    }
}

fn rt(contract_id: u32, quotes: Vec<Quote>) -> RealTimeMarketData {
    RealTimeMarketData {
        contract_id,
        quotes,
        ..Default::default()
    }
}

fn data(data: RealTimeMarketData) -> ServerMsg {
    ServerMsg {
        real_time_market_data: vec![data],
        ..Default::default()
    }
}

fn snapshot(contract_id: u32, quotes: Vec<Quote>) -> RealTimeMarketData {
    RealTimeMarketData {
        is_snapshot: Some(true),
        correct_price_scale: Some(0.25),
        ..rt(contract_id, quotes)
    }
}

fn subscriber<const N: usize>(
    node: &Node<ipc::Service>,
    name: &str,
) -> Subscriber<ipc::Service, [u8; N], ()> {
    let factory = node
        .service_builder(&ServiceName::new(name).unwrap())
        .publish_subscribe::<[u8; N]>()
        .open()
        .unwrap();
    factory
        .subscriber_builder()
        .buffer_size(factory.static_config().subscriber_max_buffer_size().min(32))
        .create()
        .unwrap()
}

async fn sample<const N: usize>(subscriber: &Subscriber<ipc::Service, [u8; N], ()>) -> [u8; N] {
    timeout(WAIT, async {
        loop {
            if let Some(sample) = subscriber.receive().unwrap() {
                return *sample.payload();
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap()
}

async fn state_where(
    sub: &Subscriber<ipc::Service, [u8; CQG_MD_CONTROL_BYTES], ()>,
    predicate: impl Fn(&CqgMarketDataMsg<'_>) -> bool,
) -> [u8; CQG_MD_CONTROL_BYTES] {
    timeout(WAIT, async {
        loop {
            let bytes = sample(sub).await;
            if predicate(&CqgMarketDataMsg::from_bytes(&bytes).unwrap()) {
                return bytes;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn fake_wss_feed_publishes_legacy_bytes_and_recovers_per_contract() {
    let (mut peer, transport) = Peer::start().await;
    let feed = feed(
        ["CME:ESZ26".parse().unwrap(), "NYMEX:CLZ26".parse().unwrap()],
        SubLevel::TradesBbaDom,
    );
    // The services and all iceoryx metadata are isolated even when this test runs concurrently.
    let dir = tempfile::Builder::new()
        .prefix("cqg-md-ipc-")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .unwrap();
    let test = dir.path().file_name().unwrap().to_str().unwrap();
    let roots = Roots {
        spread: test,
        data: test,
        depth: test,
    };
    let mut ipc_config = iceoryx2::config::Config::default();
    ipc_config.global.set_root_path(
        &iceoryx2::prelude::Path::new(dir.path().as_os_str().as_encoded_bytes()).unwrap(),
    );
    let pool = SpreadPbsPublisherPool::with_test_config(ipc_config.clone());
    let mut publisher =
        CqgPublisher::with_roots(&feed.subscriptions, roots, pool, Some(&ipc_config)).unwrap();
    let node = NodeBuilder::new()
        .config(&ipc_config)
        .create::<ipc::Service>()
        .unwrap();
    let sub = |venue: TradingVenue, channel: &str| {
        format!("{test}/{}/{channel}", venue.market_data_pub_slug())
    };
    let bbo = subscriber::<SPREAD_PAYLOAD_BYTES>(&node, &sub(CME, "ask_bid_spread"));
    let trade = subscriber::<TRADE_PAYLOAD_BYTES>(&node, &sub(CME, "trade"));
    let depth = subscriber::<DEPTH25_MAX_BYTES>(&node, &sub(CME, "depth25"));
    let inc = subscriber::<INCREMENTAL_PAYLOAD_BYTES>(&node, &sub(CME, "incremental"));
    let cme = subscriber::<CQG_MD_CONTROL_BYTES>(&node, &sub(CME, "cqg_market_state"));
    let nymex = subscriber::<CQG_MD_CONTROL_BYTES>(&node, &sub(NYMEX, "cqg_market_state"));
    let nymex_bbo = subscriber::<SPREAD_PAYLOAD_BYTES>(&node, &sub(NYMEX, "ask_bid_spread"));

    let logon = make_logon();
    let session = run_connected(
        &feed,
        transport,
        &logon,
        |update| publisher.publish(update),
        future::pending(),
    );
    let scenario = async {
        peer.login(None).await;
        let subscriptions = peer
            .subscribe(2, |symbol| match symbol {
                "ESZ26" => (ES, 15),
                "CLZ26" => (CL, 17),
                _ => panic!("unexpected symbol"),
            })
            .await;
        let es = subscriptions
            .iter()
            .find(|request| request.contract_id == ES)
            .unwrap();
        let cl = subscriptions
            .iter()
            .find(|request| request.contract_id == CL)
            .unwrap();
        for request in &subscriptions {
            assert_eq!(request.level, SubLevel::TradesBbaDom as u32);
            assert_eq!(
                request.dom_subscription_type,
                Some(DomType::ImpliedAndCombined as u32)
            );
        }
        let granted_l2 = |code| {
            status(
                es,
                code,
                SubLevel::TradesBbaDom,
                Some(DomType::ImpliedAndCombined),
            )
        };
        let granted_l1 = status(cl, StatusCode::Success, SubLevel::TradesBbaVolumes, None);
        let base = BaseTime::parse(BASE).unwrap();
        let time = base.offset_ms(get_timestamp_us());
        let at = |ms| base.timestamp_us(ms).unwrap();
        let mut bid = quote(Type::Bestbid, 401, 4);
        bid.quote_utc_time = Some(time);
        let mut quotes = vec![
            bid,
            quote(Type::Bestask, 404, 6),
            quote(Type::Trade, 400, 20),
        ];
        quotes.push(quote(Type::ImpliedBid, 410, 99));
        quotes.extend((261..=400).rev().map(|tick| quote(Type::Bid, tick, 2)));
        quotes.push(quote(Type::Ask, 405, 4));
        let mut es_snapshot = snapshot(ES, quotes);
        es_snapshot.market_state = Some(MarketState {
            trading_state: Some(TradingState {
                exchange_state: Some(2),
                allow_place_order: Some(true),
                allow_cancel_order: Some(false),
                matching_enabled: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        });
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![granted_l2(StatusCode::Success), granted_l1],
            real_time_market_data: vec![
                rt(CL, vec![quote(Type::Bestbid, 411, 4)]),
                es_snapshot,
                snapshot(
                    CL,
                    vec![quote(Type::Bestbid, -4, 2), quote(Type::Bestask, 0, 2)],
                ),
            ],
            ..Default::default()
        })
        .await;
        let no_base = state_where(&nymex, |m| m.reason == Reason::NoBaseline as u8).await;
        assert_eq!(
            CqgMarketDataMsg::from_bytes(&no_base).unwrap().flags & control::DATA_FLAGS,
            0
        );
        let initial = state_where(&cme, |m| m.flags & control::DOM_VALID != 0).await;
        let initial = CqgMarketDataMsg::from_bytes(&initial).unwrap();
        assert_ne!(initial.flags & control::IMPLIED_VALID, 0);
        assert_eq!(initial.actions_allowed, control::PLACE | control::MATCHING);
        assert_eq!(
            initial.actions_known,
            initial.actions_allowed | control::CANCEL
        );
        assert_eq!(initial.last_source_us, Some(at(time)));
        assert_eq!(initial.seq.trade, 0);
        assert_eq!(initial.seq.incremental, 1);
        assert_eq!(initial.seq.depth25, 1);
        let negative = state_where(&nymex, |m| m.flags & control::BBO_VALID != 0).await;
        let negative = CqgMarketDataMsg::from_bytes(&negative).unwrap();
        assert_eq!(negative.subscription_level, Some(3));
        assert_eq!(negative.dom_type, None);
        assert_ne!(negative.flags & control::DOWNGRADED, 0);
        assert_eq!(
            negative.flags & (control::BBO_VALID | control::DOM_VALID),
            control::BBO_VALID
        );
        let negative_bbo = sample(&nymex_bbo).await;
        assert!(AskBidSpreadMsg::get_bid_price(&negative_bbo) < 0.0);
        assert_eq!(AskBidSpreadMsg::get_ask_price(&negative_bbo), 0.0);

        let bbo_bytes = sample(&bbo).await;
        assert_eq!(AskBidSpreadMsg::get_symbol(&bbo_bytes), "ESZ26");
        assert_eq!(AskBidSpreadMsg::get_timestamp(&bbo_bytes), at(time));
        assert_eq!(AskBidSpreadMsg::get_bid_price(&bbo_bytes), 100.25);
        let expected =
            AskBidSpreadMsg::create("ESZ26".into(), at(time), 100.25, 4.0, 101.0, 6.0).to_bytes();
        assert_padded(&bbo_bytes, &expected);

        let first = sample(&inc).await;
        let second = sample(&inc).await;
        let first = assert_inc(&first);
        let second = assert_inc(&second);
        assert!(first.is_snapshot && second.is_snapshot);
        assert!(!first.is_last && second.is_last);
        assert_eq!((first.chunk_index, second.chunk_index), (0, 1));
        assert_eq!((first.final_update_id, second.final_update_id), (1, 1));
        let all_bids: Vec<_> = first.bids.into_iter().chain(second.bids).collect();
        assert_eq!(all_bids.len(), 140);
        assert_eq!(all_bids[0], (100.0, 2.0));
        assert!(all_bids.windows(2).all(|pair| pair[0].0 > pair[1].0));
        assert_eq!(second.asks, [(101.25, 4.0)]);
        let depth_bytes = sample(&depth).await;
        assert_eq!(
            decode_depth25_for_test(&depth_bytes, CME),
            Some(("ESZ26".into(), 100.0, 101.25))
        );
        let expected =
            DepthMsg::depth25("ESZ26".into(), at(time), all_bids, vec![(101.25, 4.0)]).to_bytes();
        assert_padded(&depth_bytes, &expected);
        assert!(trade.receive().unwrap().is_none());

        let mut delete_ask = quote(Type::Ask, 405, 0);
        delete_ask.quote_utc_time = Some(time + 1);
        #[allow(deprecated)]
        let integer = Quote {
            r#type: Type::Trade as u32,
            scaled_price: 402,
            scaled_volume: Some(7),
            quote_utc_time: Some(time + 2),
            trade_attributes: Some(TradeAttributes {
                match_id: Some("not-an-integer".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let decimal_trade = Quote {
            volume: Some(decimal(125, -2)),
            ..quote(Type::Trade, 403, 1)
        };
        peer.send(data(rt(
            ES,
            vec![
                delete_ask,
                live(integer, SalesCondition::BuySideAggressor),
                live(decimal_trade, SalesCondition::Hit),
                quote(Type::Trade, 404, 3),
            ],
        )))
        .await;
        let changed = state_where(&cme, |m| m.seq.trade == 2).await;
        let changed = CqgMarketDataMsg::from_bytes(&changed).unwrap();
        assert_eq!(changed.trade_gap_from_us, Some(at(time + 2)));
        assert_ne!(changed.flags & control::TRADE_GAP, 0);
        let delta = assert_inc(&sample(&inc).await);
        assert!(!delta.is_snapshot && delta.is_last);
        assert_eq!(delta.asks, [(101.25, 0.0)]);
        let wire1 = sample(&trade).await;
        let wire2 = sample(&trade).await;
        let t1 = parse_trade(&wire1, CME).unwrap();
        let t2 = parse_trade(&wire2, CME).unwrap();
        assert_eq!((t1.trade_id, t2.trade_id), (1, 2));
        assert_eq!(
            (t1.timestamp_us, t2.timestamp_us),
            (at(time + 2), at(time + 2))
        );
        assert_eq!((t1.side, t2.side), (TradeSide::Buy, TradeSide::Sell));
        assert_eq!((t1.price, t2.price), (100.5, 100.75));
        assert_eq!((t1.amount, t2.amount), (3.5, 1.25));
        let mut expected = TradeMsg::create("ESZ26".into(), 1, at(time + 2), 'B', 100.5, 3.5);
        expected.padding[0] = 1;
        assert_padded(&wire1, &expected.to_bytes());
        assert!(trade.receive().unwrap().is_none());
        for tick in [-4, 0, 401] {
            let scale = PriceScale::new(0.25).unwrap();
            let exact = scale.scaled_to_correct(tick).unwrap();
            assert_eq!(scale.correct_to_scaled(exact).unwrap(), tick);
            assert_eq!(scale.project(tick).unwrap(), tick as f64 / 4.0);
        }

        let mut correction = quote(Type::Trade, 402, 0);
        correction.volume = Some(decimal(35, -1));
        correction.quote_utc_time = Some(time + 2);
        correction.indicators = vec![Indicator::Deletion as u32];
        let mut insertion = quote(Type::Trade, 406, 5);
        insertion.indicators = vec![Indicator::Insertion as u32];
        peer.send(data(RealTimeMarketData {
            corrections: vec![correction, insertion],
            ..rt(ES, vec![])
        }))
        .await;
        let corrected = state_where(&cme, |m| {
            m.seq.control > changed.seq.control && m.liveness_us > changed.liveness_us
        })
        .await;
        assert_eq!(
            CqgMarketDataMsg::from_bytes(&corrected).unwrap().seq.trade,
            2
        );
        assert!(trade.receive().unwrap().is_none());

        peer.send(data(RealTimeMarketData {
            collapsing_level: Some(RealTimeCollapsingLevel::DomBbaTrades as u32),
            ..rt(
                ES,
                vec![
                    quote(Type::Bestbid, 402, 5),
                    quote(Type::Bid, 401, 9),
                    live(quote(Type::Trade, 403, 7), SalesCondition::Take),
                ],
            )
        }))
        .await;
        let collapsed = state_where(&cme, |m| m.reason == Reason::Collapsed as u8).await;
        assert_eq!(
            CqgMarketDataMsg::from_bytes(&collapsed).unwrap().flags & control::DATA_FLAGS,
            0
        );
        assert!(inc.receive().unwrap().is_none());
        assert!(trade.receive().unwrap().is_none());

        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![granted_l2(StatusCode::Disconnected)],
            real_time_market_data: vec![snapshot(
                ES,
                vec![quote(Type::Bestbid, 407, 2), quote(Type::Bestask, 408, 3)],
            )],
            ..Default::default()
        })
        .await;
        let disconnected = state_where(&cme, |m| m.reason == Reason::Disconnected as u8).await;
        let disconnected = CqgMarketDataMsg::from_bytes(&disconnected).unwrap();
        assert_eq!(disconnected.flags & control::DATA_FLAGS, 0);
        assert!(disconnected.generation > initial.generation);
        assert!(bbo.receive().unwrap().is_none());
        let sibling = state_where(&nymex, |m| {
            m.liveness_us >= disconnected.liveness_us && m.flags & control::BBO_VALID != 0
        })
        .await;
        let sibling = CqgMarketDataMsg::from_bytes(&sibling).unwrap();
        assert_eq!(sibling.generation, negative.generation);
        assert_eq!(sibling.seq.bbo, negative.seq.bbo);
        assert!(timeout(Duration::from_millis(40), peer.socket.next())
            .await
            .is_err());
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![granted_l2(StatusCode::Success)],
            real_time_market_data: vec![
                snapshot(
                    ES,
                    vec![
                        quote(Type::Bestbid, 407, 2),
                        quote(Type::Bestask, 408, 3),
                        quote(Type::Bid, 407, 6),
                    ],
                ),
                snapshot(
                    CL,
                    vec![quote(Type::Bestbid, 1, 2), quote(Type::Bestask, 2, 2)],
                ),
            ],
            ..Default::default()
        })
        .await;
        let resumed = state_where(&cme, |m| m.seq.bbo == 2).await;
        let resumed = CqgMarketDataMsg::from_bytes(&resumed).unwrap();
        assert!(resumed.generation > disconnected.generation);
        assert_eq!(resumed.epoch, initial.epoch);
        assert_eq!(resumed.actions_known, 0);
        let recovered = sample(&bbo).await;
        assert_eq!(AskBidSpreadMsg::get_bid_price(&recovered), 101.75);
        assert_eq!(AskBidSpreadMsg::get_timestamp(&recovered), 0);
        assert_eq!(assert_inc(&sample(&inc).await).bids, [(101.75, 6.0)]);
        assert_eq!(
            AskBidSpreadMsg::get_bid_price(&sample(&nymex_bbo).await),
            0.25
        );

        // The delta and recovery each emitted a depth25 before the empty reset.
        let _ = sample(&depth).await;
        let _ = sample(&depth).await;
        peer.send(data(snapshot(ES, vec![]))).await;
        let empty_inc = assert_inc(&sample(&inc).await);
        assert!(empty_inc.is_snapshot && empty_inc.is_last);
        assert!(empty_inc.bids.is_empty() && empty_inc.asks.is_empty());
        let empty_depth = sample(&depth).await;
        assert_padded(
            &empty_depth,
            &DepthMsg::depth25("ESZ26".into(), 0, vec![], vec![]).to_bytes(),
        );
        let cleared = state_where(&cme, |m| {
            m.seq.incremental == resumed.seq.incremental + 1 && m.flags & control::DOM_VALID != 0
        })
        .await;
        assert!(CqgMarketDataMsg::from_bytes(&cleared).unwrap().generation > resumed.generation);

        peer.close().await;
        let ended = state_where(&cme, |m| m.reason == Reason::SessionEnded as u8).await;
        assert_eq!(
            CqgMarketDataMsg::from_bytes(&ended).unwrap().flags & control::DATA_FLAGS,
            0
        );
    };
    let (result, ()) = tokio::join!(session, scenario);
    assert!(result.unwrap_err().is::<RestartRequired>());
    drop((
        cme, nymex, bbo, trade, depth, inc, nymex_bbo, node, publisher,
    ));
    dir.close().unwrap();
}

#[tokio::test]
async fn cqg_fake_wss_periodic_control_uses_confirmed_frames_and_heartbeat_timeout_revokes_every_contract(
) {
    let (mut peer, transport) = Peer::start().await;
    let mut feed = feed(
        ["CME:ESZ26".parse().unwrap(), "NYMEX:CLZ26".parse().unwrap()],
        SubLevel::TradesBbaVolumes,
    );
    feed.control_publish_interval = Duration::from_millis(25);
    feed.heartbeat_interval = Duration::from_millis(150);
    feed.heartbeat_timeout = Duration::from_millis(600);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let logon = make_logon();
    let session = run_connected(
        &feed,
        transport,
        &logon,
        |update| {
            tx.send((update.key.venue(), update.status, update.bbo.is_some()))?;
            Ok(())
        },
        future::pending(),
    );
    let scenario = async {
        peer.login(None).await;
        let subscriptions = peer
            .subscribe(2, |symbol| match symbol {
                "ESZ26" => (ES, 15),
                "CLZ26" => (CL, 17),
                _ => panic!("unexpected symbol {symbol}"),
            })
            .await;
        peer.send(ServerMsg {
            market_data_subscription_statuses: subscriptions
                .iter()
                .map(|sub| MarketDataSubscriptionStatus {
                    status_code: StatusCode::Success as u32,
                    contract_id: sub.contract_id,
                    level: sub.level,
                    request_id: sub.request_id,
                    market_state_included: Some(true),
                    ..Default::default()
                })
                .collect(),
            real_time_market_data: [ES, CL]
                .into_iter()
                .map(|id| {
                    let mut data = snapshot(
                        id,
                        vec![quote(Type::Bestbid, 400, 2), quote(Type::Bestask, 401, 3)],
                    );
                    data.market_state = Some(MarketState {
                        trading_state: Some(TradingState {
                            allow_place_order: Some(true),
                            matching_enabled: Some(true),
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                    data
                })
                .collect(),
            ..Default::default()
        })
        .await;

        let mut initial = HashMap::new();
        while initial.len() < 2 {
            let (venue, status, has_bbo) = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
            if has_bbo {
                assert!(status.bbo_valid && status.trades_ready);
                assert_eq!(status.trading.unwrap().place, Some(true));
                initial.insert(venue, status);
            }
        }
        // Let the publisher send a periodic control while the WSS peer is silent.
        let (_, quiet, has_bbo) = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
        assert!(!has_bbo && quiet.bbo_valid);
        assert_eq!(quiet.liveness_us, initial[&CME].liveness_us);

        let probe = peer.receive_message().await.ping.unwrap();
        peer.answer_ping(probe).await;
        let mut refreshed = HashSet::new();
        while refreshed.len() < 2 {
            let (venue, status, has_bbo) = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
            let prior = initial[&venue];
            assert!(!has_bbo && status.bbo_valid && status.trades_ready);
            assert_eq!(status.bbo_receive_us, prior.bbo_receive_us);
            if status.liveness_us > prior.liveness_us {
                refreshed.insert(venue);
            }
        }
        // Keep the peer socket open and stop answering probes.
        let mut ended = HashSet::new();
        while ended.len() < 2 {
            let (venue, status, _) = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
            if status.reason == Reason::SessionEnded {
                assert_eq!(status.liveness_us, None);
                assert!(!status.bbo_valid && !status.dom_valid && !status.trades_ready);
                assert_eq!(status.trading, None);
                ended.insert(venue);
            }
        }
    };
    let (result, ()) = tokio::join!(session, scenario);
    let error = result.unwrap_err();
    assert_eq!(
        error.downcast_ref::<RestartRequired>().unwrap().0,
        "market data heartbeat timed out"
    );
}

fn assert_padded<const N: usize>(bytes: &[u8; N], expected: &[u8]) {
    assert_eq!(&bytes[..expected.len()], expected);
    assert!(bytes[expected.len()..].iter().all(|&byte| byte == 0));
}

fn assert_inc(
    bytes: &[u8; INCREMENTAL_PAYLOAD_BYTES],
) -> crate::depth_pub::app::DecodedIncremental {
    let decoded = decode_incremental(bytes, CME).unwrap();
    let mut expected = IncMsg::create(
        decoded.symbol.clone(),
        decoded.first_update_id,
        decoded.final_update_id,
        decoded.timestamp,
        decoded.is_snapshot,
        decoded.bids.len() as u32,
        decoded.asks.len() as u32,
    );
    expected.set_is_last(decoded.is_last);
    expected.set_chunk_index(decoded.chunk_index);
    for (destination, &(price, amount)) in expected
        .levels
        .iter_mut()
        .zip(decoded.bids.iter().chain(&decoded.asks))
    {
        *destination = IncLevel::from_values(price, amount);
    }
    assert_padded(bytes, &expected.to_bytes());
    decoded
}

#[tokio::test]
async fn fake_wss_caps_201_contracts_at_200_and_reuses_a_released_slot() {
    let (mut peer, transport) = Peer::start().await;
    let keys = (0..201).map(|i| format!("CME:F{i}Z26").parse().unwrap());
    let feed = feed(keys, SubLevel::TradesBbaVolumes);
    let logon = make_logon();
    let session = run_connected(&feed, transport, &logon, |_| Ok(()), future::pending());
    let catalog = |symbol: &str| {
        (
            1000 + symbol[1..symbol.len() - 3].parse::<u32>().unwrap(),
            15,
        )
    };
    let scenario = async {
        peer.login(None).await;
        let subscriptions = peer.subscribe(200, catalog).await;
        for request in &subscriptions {
            assert_eq!(request.level, SubLevel::TradesBbaVolumes as u32);
            assert_eq!(request.dom_subscription_type, None);
        }
        let ids: HashSet<_> = subscriptions.iter().map(|req| req.contract_id).collect();
        assert_eq!(ids.len(), 200);
        assert!(timeout(Duration::from_millis(60), peer.socket.next())
            .await
            .is_err());
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![status(
                &subscriptions[0],
                StatusCode::Deleted,
                SubLevel::None,
                None,
            )],
            ..Default::default()
        })
        .await;
        let deferred = peer.subscribe(1, catalog).await;
        assert!(!ids.contains(&deferred[0].contract_id));
        peer.close().await;
    };
    let (result, ()) = tokio::join!(session, scenario);
    assert!(result.unwrap_err().is::<RestartRequired>());
}

#[tokio::test]
async fn fake_wss_honors_reported_slots_and_local_loss_invalidation() {
    let (mut peer, transport) = Peer::start().await;
    let feed = feed(
        ["CME:ESZ26".parse().unwrap(), "CME:NQZ26".parse().unwrap()],
        SubLevel::TradesBbaVolumes,
    );
    let logon = make_logon();
    let mut losses = HashSet::new();
    let session = run_connected(
        &feed,
        transport,
        &logon,
        |update| {
            if update.status.reason == Reason::LocalLoss {
                assert!(!update.status.bbo_valid);
                losses.insert(update.key.clone());
            }
            ensure!(update.bbo.is_none(), "synthetic IPC loss");
            Ok(())
        },
        future::pending(),
    );
    let scenario = async {
        peer.login(Some(1)).await;
        let subscriptions = peer
            .subscribe(1, |symbol| {
                (if symbol == "ESZ26" { ES } else { ES + 1 }, 15)
            })
            .await;
        assert!(timeout(Duration::from_millis(60), peer.socket.next())
            .await
            .is_err());
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![status(
                &subscriptions[0],
                StatusCode::Success,
                SubLevel::TradesBbaVolumes,
                None,
            )],
            real_time_market_data: vec![snapshot(
                ES,
                vec![quote(Type::Bestbid, 400, 4), quote(Type::Bestask, 404, 4)],
            )],
            ..Default::default()
        })
        .await;
    };
    let (result, ()) = tokio::join!(session, scenario);
    let error = result.unwrap_err();
    assert!(!error.is::<RestartRequired>());
    assert!(format!("{error:#}").contains("synthetic IPC loss"));
    assert_eq!(losses.len(), 2);
}

#[tokio::test]
async fn fake_wss_rebuilds_a_collapsed_dom_without_reusing_the_request_id() {
    let (mut peer, transport) = Peer::start().await;
    let feed = feed(["CME:ESZ26".parse().unwrap()], SubLevel::TradesBbaDom);
    let logon = make_logon();
    let mut updates = Vec::new();
    let session = run_connected(
        &feed,
        transport,
        &logon,
        |update| {
            updates.push((
                update.status,
                update.bbo.is_some(),
                update.book.map(|book| book.snapshot),
            ));
            Ok(())
        },
        future::pending(),
    );
    let scenario = async {
        peer.login(None).await;
        let requests = peer.subscribe(1, |_| (ES, 15)).await;
        let initial = &requests[0];
        let success = |request| {
            status(
                request,
                StatusCode::Success,
                SubLevel::TradesBbaDom,
                Some(DomType::ImpliedAndCombined),
            )
        };
        let quotes = || {
            vec![
                quote(Type::Bestbid, 400, 4),
                quote(Type::Bestask, 404, 4),
                quote(Type::Bid, 400, 6),
            ]
        };
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![success(initial)],
            real_time_market_data: vec![
                snapshot(ES, quotes()),
                RealTimeMarketData {
                    collapsing_level: Some(RealTimeCollapsingLevel::Dom as u32),
                    ..rt(
                        ES,
                        vec![quote(Type::Bestask, 408, 5), quote(Type::Bid, 400, 100)],
                    )
                },
            ],
            ..Default::default()
        })
        .await;
        let unsubscribe = peer.receive().await.market_data_subscriptions.remove(0);
        assert_eq!(unsubscribe.level, SubLevel::None as u32);
        assert_ne!(unsubscribe.request_id, initial.request_id);
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![status(
                &unsubscribe,
                StatusCode::Success,
                SubLevel::None,
                None,
            )],
            ..Default::default()
        })
        .await;
        let renewed = peer.receive().await.market_data_subscriptions.remove(0);
        assert_eq!(renewed.contract_id, ES);
        assert_eq!(renewed.level, SubLevel::TradesBbaDom as u32);
        assert_ne!(renewed.request_id, unsubscribe.request_id);
        peer.send(ServerMsg {
            market_data_subscription_statuses: vec![
                status(initial, StatusCode::Deleted, SubLevel::None, None),
                success(&renewed),
            ],
            real_time_market_data: vec![snapshot(ES, quotes())],
            ..Default::default()
        })
        .await;
        peer.close().await;
    };
    let (result, ()) = tokio::join!(session, scenario);
    assert!(result.unwrap_err().is::<RestartRequired>());
    let collapsed = updates
        .iter()
        .find(|(state, _, _)| state.reason == Reason::Collapsed)
        .unwrap();
    assert!(collapsed.0.bbo_valid && collapsed.0.trades_ready && collapsed.1);
    assert!(!collapsed.0.dom_valid && collapsed.2.is_none());
    let full: Vec<_> = updates
        .iter()
        .filter(|(_, _, snapshot)| *snapshot == Some(true))
        .collect();
    assert_eq!(full.len(), 2);
    assert!(full[1].0.generation > full[0].0.generation);
    assert!(full[1].0.dom_valid && full[1].0.dom_continuous);
}
