use super::*;
use cqg::{
    codec::decode_client,
    contract::{ExchangeListing, ExchangeMap},
    proto::{
        api_limit_2::{ApiLimit, ApiLimitEntry, ApiLimitReport},
        metadata_2::{
            ContractMetadata, ContractMetadataReport, ExchangeMetadata, ExchangeMetadataReport,
        },
        order_2::{
            OrderEntitlement, OrderEntitlementReport, OrderStatusReport, Trade, TransactionStatus,
        },
        trade_routing_2::{
            HistoricalOrdersReport, TradeSnapshotCompletion, TradeSubscriptionStatus,
        },
        trading_account_2::{Account, AccountsReport, Brokerage, SalesSeries},
        user_session_2::{LogonResult, Ping},
    },
};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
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

type Peer = WebSocketStream<TlsStream<TcpStream>>;
const ACCOUNT: i32 = 9;
const CONTRACT: &str = "CME:EPZ26";
const CHAIN: &str = "chain";
const DAY: u32 = order::Duration::Day as u32;

#[derive(Default)]
struct Recording {
    facts: Vec<(Event, serde_json::Value)>,
    trades: Vec<CqgTradeOutcome>,
    queries: Vec<QueryExecOutcome>,
}

impl Output for Recording {
    fn fact(&mut self, event: Event, data: Vec<u8>) -> Result<()> {
        self.facts.push((event, serde_json::from_slice(&data)?));
        Ok(())
    }
    fn trade(&mut self, out: CqgTradeOutcome) {
        self.trades.push(out);
    }
    fn query(&mut self, out: QueryExecOutcome) {
        self.queries.push(out);
    }
}

async fn pair() -> (Config, Transport, Peer) {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(&include_bytes!("fixtures/ca.der")[..]))
        .unwrap();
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
            vec![CertificateDer::from(
                &include_bytes!("fixtures/server.der")[..],
            )],
            PrivatePkcs8KeyDer::from(&include_bytes!("fixtures/server-key.der")[..]).into(),
        )
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://{}/", listener.local_addr().unwrap());
    let tls = TlsAcceptor::from(Arc::new(server));
    let config = Config {
        url,
        namespace: "cqg-test".into(),
        logon: session::logon(
            session::Credentials::Password {
                username: "test",
                password: "fake password",
                one_time_password: None,
                client_app_id: "fake application",
                private_label: None,
            },
            "test",
        )
        .unwrap(),
        account: ACCOUNT,
        venue: TradingVenue::CmeFutures,
        exchange_id: 15,
        exchanges: ExchangeMap::new([ExchangeListing {
            exchange_id: 15,
            abbreviation: "CME".into(),
            venue: TradingVenue::CmeFutures,
        }])
        .unwrap(),
    };
    let (client, server) = tokio::join!(
        Transport::connect_with_tls(&config.url, Some(Connector::Rustls(Arc::new(client)))),
        async {
            let (stream, _) = listener.accept().await.unwrap();
            accept_async(tls.accept(stream).await.unwrap())
                .await
                .unwrap()
        }
    );
    (config, client.unwrap(), server)
}

async fn write(peer: &mut Peer, frame: ServerMsg) {
    peer.send(Message::Binary(frame.encode_to_vec().into()))
        .await
        .unwrap();
}

async fn read(peer: &mut Peer) -> ClientMsg {
    match tokio::time::timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Message::Binary(bytes) => decode_client(&bytes).unwrap(),
        _ => panic!("expected binary WebAPI frame"),
    }
}

fn logged_in(minor: u32, code: u32) -> ServerMsg {
    ServerMsg {
        logon_result: Some(LogonResult {
            result_code: code,
            protocol_version_major: 2,
            protocol_version_minor: minor,
            base_time: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn exchange_login(
    config: &Config,
    socket: &mut Transport,
    peer: &mut Peer,
    response: ServerMsg,
) -> Result<(TradeSession, ServerMsg)> {
    let (login_result, ()) = tokio::join!(login(socket, config, false), async {
        let first = read(peer).await;
        let auth = first.logon.unwrap();
        assert_eq!(auth.protocol_version_minor, Some(303));
        assert_eq!(auth.drop_concurrent_session, Some(false));
        assert!(
            first.information_requests.is_empty()
                && first.trade_subscriptions.is_empty()
                && first.order_requests.is_empty()
        );
        write(peer, response).await;
    });
    login_result
}

fn account_frame() -> ServerMsg {
    ServerMsg {
        information_reports: vec![
            InformationReport {
                id: EXCHANGE_INFO_ID,
                exchange_metadata_report: Some(ExchangeMetadataReport {
                    exchange_metadata: vec![ExchangeMetadata {
                        exchange_id: Some(15),
                        abbreviation: Some("CME".into()),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
            InformationReport {
                id: cqg::trade_session::ACCOUNTS_ID,
                accounts_report: Some(AccountsReport {
                    brokerages: vec![Brokerage {
                        sales_series: vec![SalesSeries {
                            accounts: vec![Account {
                                account_id: ACCOUNT,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        ping: Some(Ping {
            token: Some("ping".into()),
            ping_utc_time: 99,
        }),
        ..Default::default()
    }
}

async fn frame(
    actor: &mut Actor<'_>,
    socket: &mut Transport,
    peer: &mut Peer,
    out: &mut Recording,
    frame: ServerMsg,
) {
    write(peer, frame).await;
    let received = socket.receive().await.unwrap();
    actor
        .frame(received, socket, out, Some(Duration::from_secs(1)))
        .await
        .unwrap();
}

async fn bind_account(
    actor: &mut Actor<'_>,
    socket: &mut Transport,
    peer: &mut Peer,
    out: &mut Recording,
) {
    actor.startup(socket).await.unwrap();
    let startup = read(peer).await;
    assert!(startup.information_requests[0].accounts_request.is_some());
    assert!(read(peer).await.information_requests[0].subscribe());
    assert!(read(peer).await.information_requests[0]
        .exchange_metadata_request
        .is_some());
    frame(actor, socket, peer, out, account_frame()).await;
    let pong = read(peer).await.pong.unwrap();
    assert_eq!(
        (pong.token.as_deref(), pong.ping_utc_time),
        (Some("ping"), 99)
    );
    let subscription = &read(peer).await.trade_subscriptions[0];
    assert_eq!(subscription.account_ids, [ACCOUNT as u32]);
    assert_eq!(subscription.subscription_scopes, [1]);
    assert!(subscription.order_snapshot_filter.is_none());
    assert!(!actor.ready);
}

fn completion(orders: Vec<NativeStatus>) -> ServerMsg {
    ServerMsg {
        trade_subscription_statuses: vec![TradeSubscriptionStatus {
            id: SUBSCRIPTION_ID,
            ..Default::default()
        }],
        trade_snapshot_completions: vec![TradeSnapshotCompletion {
            subscription_id: SUBSCRIPTION_ID,
            subscription_scopes: vec![1],
        }],
        order_statuses: orders,
        ..Default::default()
    }
}

fn metadata() -> ContractMetadata {
    ContractMetadata {
        contract_id: 37,
        contract_symbol: Some("EPZ26".into()),
        dialect_contract_symbol: "EPZ26".into(),
        cfi_code: "FXXXXX".into(),
        maturity_month_year: Some("Z26".into()),
        exchange_id: Some(15),
        correct_price_scale: 0.25,
        tick_size: 0.25,
        tick_value: 12.50,
        currency: "USD".into(),
        trade_size_increment: Some(qty(1)),
        position_tracking: Some(1),
        open_close_type: Some(0),
        ..Default::default()
    }
}

fn qty(n: i64) -> cqg::proto::cqg::Decimal {
    DecimalValue {
        significand: n,
        exponent: 0,
    }
    .to_proto()
}

fn attrs(cl: &str, duration: u32) -> Order {
    Order {
        account_id: ACCOUNT,
        contract_id: 37,
        cl_order_id: cl.into(),
        order_type: order::OrderType::Lmt as u32,
        duration,
        side: Some(Side::Buy.to_u8() as u32),
        qty: Some(qty(4)),
        scaled_limit_price: Some(400),
        ..Default::default()
    }
}

fn status(chain: &str, order_id: &str, native: u32, moment: i64) -> NativeStatus {
    NativeStatus {
        subscription_ids: vec![SUBSCRIPTION_ID],
        chain_order_id: chain.into(),
        order_id: order_id.into(),
        account_id: ACCOUNT,
        status: native,
        status_utc_timestamp: timestamp(moment * 1_000_000),
        fill_qty: Some(qty(0)),
        remaining_qty: Some(qty(4)),
        ..Default::default()
    }
}

fn tx(code: Tx, id: u64, cl: &str) -> TransactionStatus {
    TransactionStatus {
        status: code as u32,
        trans_id: id,
        cl_order_id: cl.into(),
        trans_utc_timestamp: timestamp(id as i64 * 1_000_000),
        ..Default::default()
    }
}

fn fill(code: Tx, id: u64, cl: &str, trade_id: &str, n: i64) -> TransactionStatus {
    TransactionStatus {
        trades: vec![Trade {
            trade_id: trade_id.into(),
            contract_id: 37,
            qty: Some(qty(n)),
            side: 1,
            scaled_price: 400,
            price_correct: 100.0,
            trade_utc_timestamp: timestamp(id as i64 * 1_000_000),
            is_aggressive: Some(true),
            ..Default::default()
        }],
        ..tx(code, id, cl)
    }
}

fn prepare_new(client: i64) -> TradeRequestMsg {
    prepare_new_intent(client, false)
}

fn prepare_new_intent(client: i64, reduce_only: bool) -> TradeRequestMsg {
    let now = get_timestamp_us();
    let request = NewOrderParams {
        account_id: ACCOUNT,
        contract: CONTRACT.into(),
        side: Side::Buy,
        reduce_only,
        qty: 4,
        limit_price: 100.0,
        valid_until_us: now + 10_000_000,
    }
    .prepare(now, client)
    .unwrap();
    TradeRequestMsg::parse(&request.to_bytes()).unwrap()
}

fn prepare_cancel(client: i64, chain: &str) -> TradeRequestMsg {
    let request = CancelOrderParams {
        account_id: ACCOUNT,
        contract: CONTRACT.into(),
        chain_order_id: chain.into(),
    }
    .prepare(get_timestamp_us(), client)
    .unwrap();
    TradeRequestMsg::parse(&request.to_bytes()).unwrap()
}

#[tokio::test]
async fn cqg_fake_wss_logon_rejection_and_protocol_version() {
    for (minor, code, expected) in [(303, 101, "rejected"), (302, 0, "unsupported")] {
        let (config, mut socket, mut peer) = pair().await;
        let result = exchange_login(&config, &mut socket, &mut peer, logged_in(minor, code)).await;
        let error = result.err().unwrap();
        assert!(error.to_string().contains(expected));
        assert!(!restart_required(&error));
    }
}

#[tokio::test]
async fn cqg_fake_wss_sparse_fill_correction_has_distinct_fact_ids_and_bust_clears_fill_reconcile()
{
    let (config, mut socket, mut peer) = pair().await;
    let (session, _) = exchange_login(&config, &mut socket, &mut peer, logged_in(303, 0))
        .await
        .unwrap();
    let mut actor = Actor::new(&config, session, false);
    let mut out = Recording::default();
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![]),
    )
    .await;
    assert!(!actor.ready);
    bind_account(&mut actor, &mut socket, &mut peer, &mut out).await;
    actor
        .place(prepare_new(8), &mut socket, &mut out)
        .await
        .unwrap();
    assert_eq!(out.trades.last().unwrap().status, 503);

    let mut existing = status(CHAIN, "old", 3, 1);
    existing.is_snapshot = Some(true);
    existing.order = Some(attrs("external", DAY));
    existing.transaction_statuses = vec![tx(Tx::AckPlace, 1, "external")];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![existing],
            ..Default::default()
        },
    )
    .await;
    assert!(!actor.ready);
    actor.maintain(&mut socket, &mut out).await.unwrap();
    let metadata_id = read(&mut peer).await.information_requests[0].id;

    let mut second = status("second", "second", 3, 2);
    second.is_snapshot = Some(true);
    second.order = Some(attrs("second-cl", DAY));
    let mut combined = completion(vec![second]);
    combined.information_reports.push(InformationReport {
        id: metadata_id,
        status_code: 1,
        contract_metadata_report: Some(ContractMetadataReport {
            contract_metadata: Some(metadata()),
        }),
        ..Default::default()
    });
    frame(&mut actor, &mut socket, &mut peer, &mut out, combined).await;
    assert!(actor.ready);
    assert_eq!(
        out.facts
            .iter()
            .filter(|(kind, _)| *kind == Event::OrderUpdate)
            .count(),
        2
    );

    let mut modifying = status(CHAIN, "old", 6, 3);
    modifying.transaction_statuses = vec![tx(Tx::InModify, 2, "outside-change")];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![modifying],
            ..Default::default()
        },
    )
    .await;
    actor
        .place(prepare_cancel(20, CHAIN), &mut socket, &mut out)
        .await
        .unwrap();
    assert_eq!(out.trades.last().unwrap().status, 409);
    let mut changed = status(CHAIN, "new", 3, 4);
    changed.transaction_statuses = vec![TransactionStatus {
        order_qty: Some(qty(3)),
        scaled_limit_price: Some(401),
        ..tx(Tx::AckModify, 3, "outside-change")
    }];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![changed],
            ..Default::default()
        },
    )
    .await;

    let updated = actor.orders.chains[CHAIN].order.as_ref().unwrap();
    assert_eq!(orders::quantity(updated.qty.as_ref()).unwrap(), Some(3));
    assert_eq!(updated.scaled_limit_price, Some(401));
    actor
        .place(prepare_cancel(21, CHAIN), &mut socket, &mut out)
        .await
        .unwrap();
    let sent = read(&mut peer)
        .await
        .order_requests
        .pop()
        .unwrap()
        .cancel_order
        .unwrap();
    assert_eq!(
        (sent.order_id.as_str(), sent.orig_cl_order_id.as_str()),
        ("new", "outside-change")
    );
    let mut rejected = status(CHAIN, "new", 3, 5);
    rejected.transaction_statuses = vec![
        tx(Tx::RejectCancel, 4, &sent.cl_order_id),
        tx(Tx::RejectModify, 5, "another-attempt"),
    ];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![rejected],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(out.trades.last().unwrap().status, 422);
    assert_eq!(
        actor.orders.chains[CHAIN].active.as_ref().unwrap().order_id,
        "new"
    );

    actor.chain_retries.clear();
    actor
        .place(prepare_new(31), &mut socket, &mut out)
        .await
        .unwrap();
    let entitlement_id = read(&mut peer).await.information_requests[0].id;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            information_reports: vec![InformationReport {
                id: entitlement_id,
                order_entitlement_report: Some(OrderEntitlementReport {
                    order_entitlements: vec![OrderEntitlement {
                        order_type: 2,
                        duration: 5,
                        exec_instruction: order::ExecInstruction::None as u32,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await;
    actor
        .place(prepare_new(32), &mut socket, &mut out)
        .await
        .unwrap();
    let sent = read(&mut peer)
        .await
        .order_requests
        .pop()
        .unwrap()
        .new_order
        .unwrap()
        .order;
    assert_eq!(
        (
            sent.order_type,
            sent.duration,
            orders::quantity(sent.qty.as_ref()).unwrap()
        ),
        (2, 5, Some(4))
    );
    assert!(sent.cl_order_id.len() <= 64);
    let mut canceled = status("fak", "fak", 7, 11);
    canceled.exec_order_id = Some("cme-exec-exact".into());
    canceled.order = Some(attrs(&sent.cl_order_id, 5));
    canceled.fill_qty = Some(qty(2));
    canceled.fill_cnt = 1;
    canceled.remaining_qty = Some(qty(0));
    canceled.transaction_statuses = vec![
        tx(Tx::AckCancel, 3, &sent.cl_order_id),
        fill(Tx::Fill, 2, &sent.cl_order_id, "trade-1", 2),
        tx(Tx::AckPlace, 1, &sent.cl_order_id),
    ];
    let mut stale = status("fak", "fak", 3, 10);
    stale.transaction_statuses = vec![fill(Tx::Fill, 2, &sent.cl_order_id, "trade-1", 2)];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![canceled, stale],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        actor.orders.chains["fak"].lifecycle,
        Some(Lifecycle::Canceled)
    );
    assert_eq!(actor.orders.chains["fak"].filled, 2);
    assert_eq!(
        out.facts
            .iter()
            .filter(|(kind, _)| *kind == Event::TradeUpdateLite)
            .count(),
        1
    );

    let mut correction = status("fak", "fak", 7, 12);
    correction.fill_qty = Some(qty(3));
    correction.fill_cnt = 2;
    correction.remaining_qty = Some(qty(0));
    correction.transaction_statuses = vec![TransactionStatus {
        ref_trans_id: Some(2),
        fill_qty: Some(qty(3)),
        ..tx(Tx::FillCorrect, 4, &sent.cl_order_id)
    }];
    let mut bust = status("fak", "fak", 3, 13);
    bust.fill_cnt = 3;
    bust.transaction_statuses = vec![TransactionStatus {
        ref_trans_id: Some(4),
        ..tx(Tx::FillBust, 5, &sent.cl_order_id)
    }];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![correction, bust],
            ..Default::default()
        },
    )
    .await;
    let deltas = out
        .facts
        .iter()
        .filter(|(kind, _)| *kind == Event::TradeUpdateLite)
        .map(|(_, value)| value["delta"].as_i64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(deltas, [2, -2, 3, -3]);
    use order_common::TradeUpdate;
    let facts: Vec<TradeFact> = out
        .facts
        .iter()
        .filter(|(kind, _)| *kind == Event::TradeUpdateLite)
        .map(|(_, value)| serde_json::from_value(value.clone()).unwrap())
        .collect();
    assert!(facts.iter().all(|fact| fact.trade_id == "trade-1"));
    assert_eq!(
        facts[0].native.exec_order_id.as_deref(),
        Some("cme-exec-exact")
    );
    assert_eq!(facts[0].native.order_status, Some(7));
    assert_eq!(facts[0].native.price.unwrap().scale_significand, 25);
    assert_eq!(facts[0].native.price.unwrap().scale_exponent, -2);
    assert_eq!(
        facts[1].native.transaction_status,
        Some(Tx::FillCorrect as u32)
    );
    assert_eq!(facts[2].native.ref_trans_id, Some(2));
    assert_eq!(facts[2].native.ref_trade_id.as_deref(), Some("trade-1"));
    assert_eq!(facts[2].native.quantity.unwrap().significand, 3);
    assert_eq!(
        facts
            .iter()
            .map(|fact| TradeUpdate::trade_id(fact).unwrap())
            .collect::<HashSet<_>>()
            .len(),
        4
    );
    assert_eq!(actor.orders.chains["fak"].lifecycle, Some(Lifecycle::New));
    assert!(!actor.orders.chains["fak"].needs_query);
    assert_eq!(&out.trades.last().unwrap().encode()[22..55], &[0; 33]);

    let mut delta_first = status("out-of-order", "out-of-order", 3, 20);
    delta_first.fill_qty = Some(qty(1));
    delta_first.fill_cnt = 1;
    delta_first.remaining_qty = Some(qty(3));
    delta_first.transaction_statuses = vec![fill(Tx::Fill, 2, "other-cl", "early-fill", 1)];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![delta_first],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(actor.delayed.len(), 1);
    let mut older_base = status("out-of-order", "out-of-order", 3, 19);
    older_base.order = Some(attrs("other-cl", DAY));
    older_base.transaction_statuses = vec![tx(Tx::AckPlace, 1, "other-cl")];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_statuses: vec![older_base],
            ..Default::default()
        },
    )
    .await;
    assert!(actor.delayed.is_empty());
    assert_eq!(
        actor.orders.chains["out-of-order"].lifecycle,
        Some(Lifecycle::Partial)
    );
}

#[tokio::test]
async fn cqg_fake_wss_limits_cancel_priority_and_query_correlation() {
    let (config, mut socket, mut peer) = pair().await;
    let (session, _) = exchange_login(&config, &mut socket, &mut peer, logged_in(303, 0))
        .await
        .unwrap();
    let mut actor = Actor::new(&config, session, false);
    let mut out = Recording::default();
    bind_account(&mut actor, &mut socket, &mut peer, &mut out).await;
    let mut existing = status(CHAIN, "old", 3, 1);
    existing.order = Some(attrs("external", DAY));
    existing.contract_metadata.push(metadata());
    let mut combined = completion(vec![existing]);
    combined.information_reports.push(InformationReport {
        id: LIMITS_ID,
        status_code: 1,
        api_limit_report: Some(ApiLimitReport {
            limit_entries: vec![ApiLimitEntry {
                limit: Some(ApiLimit::OrderRequestsAccountRate as u32),
                status_code: Some(1),
                value: Some(1),
                period_sec: Some(2),
                ..Default::default()
            }],
        }),
        ..Default::default()
    });
    frame(&mut actor, &mut socket, &mut peer, &mut out, combined).await;
    let cancel = prepare_cancel(52, CHAIN);
    let new = prepare_new(51);
    for request in priority_batch(vec![new, cancel]) {
        actor.place(request, &mut socket, &mut out).await.unwrap();
    }
    assert!(read(&mut peer).await.order_requests[0]
        .cancel_order
        .is_some());
    let deferred = out.trades.last().unwrap();
    assert_eq!((deferred.client_id, deferred.status), (51, 429));
    assert!(deferred.retry_at_us.unwrap() > get_timestamp_us());
    use order_common::{TradeEngineResponse, TradeEngineResponseMessage};
    let payload = deferred.encode();
    let response = TradeEngineResponseMessage::new_with_tail(
        429,
        deferred.req_type as u32,
        Exchange::Cqg as u32,
        51,
        0,
        0,
        0,
        i64::from_le_bytes(payload[31..39].try_into().unwrap()),
        0.0,
        0.0,
    )
    .with_cqg_action_tail(&payload);
    assert_eq!(response.order_update_time(), None);
    assert_eq!(response.cqg_retry_at_us(), deferred.retry_at_us);

    actor
        .explicit_query(
            &QueryRequestMsg {
                req_type: QueryRequestType::CqgOrderStatus,
                create_time: get_timestamp_us(),
                client_query_id: 406,
                params: serde_json::to_vec(&StatusParams {
                    account_id: ACCOUNT,
                    contract: CONTRACT.into(),
                    order_id: "old".into(),
                })
                .unwrap()
                .into(),
            },
            &mut socket,
            &mut out,
        )
        .await
        .unwrap();
    let query = read(&mut peer).await.information_requests.remove(0);
    assert_eq!(
        query
            .order_status_request
            .as_ref()
            .unwrap()
            .order_id
            .as_deref(),
        Some("old")
    );
    assert_eq!(
        query.order_status_request.as_ref().unwrap().account_id,
        Some(ACCOUNT)
    );
    let mut query_status = status(CHAIN, "old", 3, 2);
    query_status.order = Some(attrs("external", DAY));
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            information_reports: vec![InformationReport {
                id: query.id,
                order_status_report: Some(OrderStatusReport {
                    order_status: Some(query_status),
                }),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(out.queries.last().unwrap().client_query_id, 406);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.queries.last().unwrap().body).unwrap()
            ["result"],
        "found"
    );
}

fn recovery_request(
    query_id: i64,
    client_id: i64,
    sent_us: i64,
    cancel: Option<UnconfirmedCancel>,
) -> QueryRequestMsg {
    let params = UnconfirmedOrderParams {
        account_id: ACCOUNT,
        contract: CONTRACT.into(),
        client_order_id: client_id,
        sent_us,
        previously_received: false,
        order_id: None,
        cancel,
    };
    let bytes = params.prepare_query(get_timestamp_us(), query_id).unwrap();
    QueryRequestMsg::parse(&bytes).unwrap()
}

fn result_of(outcome: &QueryExecOutcome) -> String {
    serde_json::from_slice::<serde_json::Value>(&outcome.body).unwrap()["result"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn recover(present: bool) {
    let (cl_id, sent_us) = {
        let (config, mut socket, mut peer) = pair().await;
        let (session, _) = exchange_login(&config, &mut socket, &mut peer, logged_in(303, 0))
            .await
            .unwrap();
        let mut actor = Actor::new(&config, session, false);
        let mut out = Recording::default();
        bind_account(&mut actor, &mut socket, &mut peer, &mut out).await;
        frame(
            &mut actor,
            &mut socket,
            &mut peer,
            &mut out,
            completion(vec![]),
        )
        .await;
        actor
            .contracts
            .bind(&metadata(), &config.exchanges)
            .unwrap();
        actor.contracts.subscribed.insert(37);
        actor.contracts.allowed.insert(37, true);
        actor
            .place(prepare_new(81), &mut socket, &mut out)
            .await
            .unwrap();
        let sent = read(&mut peer)
            .await
            .order_requests
            .pop()
            .unwrap()
            .new_order
            .unwrap()
            .order;
        drop(peer);
        assert!(restart_required(
            &socket.receive().await.err().unwrap().into()
        ));
        actor.unresolved(&mut out);
        assert_eq!(out.trades.last().unwrap().status, 504);
        assert_eq!(&out.trades.last().unwrap().encode()[22..55], &[0; 33]);
        // Simulate time passing before the new session without sleeping in the test.
        let sent_us = actor.pending[&sent.cl_order_id].sent_us - 10_000_000;
        (sent.cl_order_id, sent_us)
    };

    let (config, mut socket, mut peer) = pair().await;
    let (session, _) = exchange_login(&config, &mut socket, &mut peer, logged_in(303, 0))
        .await
        .unwrap();
    let mut actor = Actor::new(&config, session, false);
    let mut out = Recording::default();
    assert!(actor.pending.is_empty());
    bind_account(&mut actor, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![]),
    )
    .await;
    let request = recovery_request(456, 81, sent_us, None);
    actor
        .explicit_query(&request, &mut socket, &mut out)
        .await
        .unwrap();
    assert!(actor.pending.contains_key(&cl_id));
    for truncated in [true, false] {
        if let Some(retry) = actor.retry.get_mut(&cl_id) {
            retry.at = Instant::now();
        }
        actor.maintain(&mut socket, &mut out).await.unwrap();
        let query = read(&mut peer).await.information_requests.remove(0);
        assert_eq!(
            query
                .historical_orders_request
                .as_ref()
                .unwrap()
                .account_ids,
            [ACCOUNT]
        );
        if !present && !truncated {
            // A local timer cannot discard the outstanding server processing slot or ID.
            assert!(actor.queries[&query.id].deadline > Instant::now() + CONTROL_TIMEOUT);
            actor.queries.get_mut(&query.id).unwrap().deadline = Instant::now();
            actor.maintain(&mut socket, &mut out).await.unwrap();
            assert!(actor.queries.contains_key(&query.id));
            assert!(actor.delay(Class::History, Instant::now()).is_some());
            frame(
                &mut actor,
                &mut socket,
                &mut peer,
                &mut out,
                ServerMsg {
                    information_reports: vec![InformationReport {
                        id: query.id,
                        status_code: 107,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await;
            assert!(actor.queries.contains_key(&query.id));
            assert_eq!(result_of(out.queries.last().unwrap()), "reconciling");
            actor.queries.get_mut(&query.id).unwrap().deadline = Instant::now();
            actor.maintain(&mut socket, &mut out).await.unwrap();
            assert_eq!(read(&mut peer).await.information_requests[0].id, query.id);
            frame(
                &mut actor,
                &mut socket,
                &mut peer,
                &mut out,
                ServerMsg {
                    information_reports: vec![
                        InformationReport {
                            id: query.id,
                            is_report_complete: Some(false),
                            historical_orders_report: Some(HistoricalOrdersReport::default()),
                            ..Default::default()
                        },
                        InformationReport {
                            id: query.id,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
            )
            .await;
            assert!(!actor.pending.contains_key(&cl_id));
            break;
        }
        let mut found = status("recovered-order", "recovered-order", 7, 1);
        found.order = Some(attrs(&cl_id, 5));
        found.contract_metadata.push(metadata());
        found.transaction_statuses.push(tx(Tx::AckPlace, 1, &cl_id));
        frame(
            &mut actor,
            &mut socket,
            &mut peer,
            &mut out,
            ServerMsg {
                information_reports: vec![InformationReport {
                    id: query.id,
                    historical_orders_report: Some(HistoricalOrdersReport {
                        order_statuses: if present && !truncated {
                            vec![found]
                        } else {
                            vec![]
                        },
                        transaction_status_limit_reached: Some(truncated),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await;
        assert_eq!(actor.pending.contains_key(&cl_id), truncated);
    }
    let results = out
        .facts
        .iter()
        .filter_map(|(_, v)| v.get("Resolved"))
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]["result"],
        if present { "found" } else { "not_received" }
    );
    assert!(out.trades.is_empty());
    assert_eq!(out.queries.last().unwrap().client_query_id, 456);
    assert_eq!(
        result_of(out.queries.last().unwrap()),
        if present { "found" } else { "not_received" }
    );
    if present {
        let chain = &actor.orders.chains["recovered-order"];
        assert!(chain.active.is_none());
    } else {
        assert_eq!(results[0]["history_through_current"], true);
        let mut late = status("late", "late", 3, 9);
        late.order = Some(attrs(&cl_id, 5));
        late.contract_metadata.push(metadata());
        frame(
            &mut actor,
            &mut socket,
            &mut peer,
            &mut out,
            ServerMsg {
                order_statuses: vec![late],
                ..Default::default()
            },
        )
        .await;
        assert!(actor.released[&cl_id].seen);
        assert!(out
            .facts
            .iter()
            .any(|(_, value)| value.get("LateEvidence").is_some()));
        actor
            .place(prepare_new(93), &mut socket, &mut out)
            .await
            .unwrap();
        assert_eq!(out.trades.last().unwrap().status, 409);
    }
}

#[tokio::test]
async fn cqg_fake_wss_recovery_query_after_restart_from_history() {
    recover(true).await;
}

#[tokio::test]
async fn cqg_fake_wss_recovery_double_empty_accepts_late_multipart_history_and_107() {
    recover(false).await;
}

#[tokio::test]
async fn cqg_fake_wss_control_ping_and_oversized_binary() {
    let (_, mut socket, mut peer) = pair().await;
    let (received, ()) = tokio::join!(socket.receive(), async {
        peer.send(Message::Ping(vec![10, 20].into())).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(2), peer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply, Message::Pong(vec![10, 20].into()));
        write(&mut peer, logged_in(303, 0)).await;
    });
    assert!(received.unwrap().logon_result.is_some());
    let (received, _) = tokio::join!(
        socket.receive(),
        tokio::time::timeout(
            Duration::from_secs(2),
            peer.send(Message::Binary(vec![0; 4 * 1024 * 1024 + 1].into()))
        )
    );
    assert!(restart_required(&received.err().unwrap().into()));
}

async fn bound_actor<'a>(
    config: &'a Config,
    socket: &mut Transport,
    peer: &mut Peer,
    out: &mut Recording,
) -> Actor<'a> {
    let (session, _) = exchange_login(config, socket, peer, logged_in(303, 0))
        .await
        .unwrap();
    let mut actor = Actor::new(config, session, false);
    bind_account(&mut actor, socket, peer, out).await;
    actor
}

fn scoped_working(chain: &str, client: &str) -> NativeStatus {
    let mut row = status(chain, chain, 3, 1);
    row.order = Some(attrs(client, DAY));
    row.contract_metadata.push(metadata());
    row
}

fn enable_new_order(actor: &mut Actor<'_>) {
    actor.contracts.subscribed.insert(37);
    actor.contracts.allowed.insert(37, true);
}

fn report_frame(report: InformationReport) -> ServerMsg {
    ServerMsg {
        information_reports: vec![report],
        ..Default::default()
    }
}

fn order_frame(row: NativeStatus) -> ServerMsg {
    ServerMsg {
        order_statuses: vec![row],
        ..Default::default()
    }
}

#[tokio::test]
async fn cqg_fake_wss_recovered_snapshot_facts_restore_owner() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let previous = CqgOrderSource::new(&config.namespace, ACCOUNT);
    let cl = cqg_cl_order_id_from_client_order_id(&previous, 801).unwrap();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    let mut recovered = scoped_working("snapshot-owner", &cl);
    recovered.is_snapshot = Some(true);
    recovered.fill_qty = Some(qty(2));
    recovered.fill_cnt = 1;
    recovered.remaining_qty = Some(qty(2));
    recovered.transaction_statuses = vec![
        tx(Tx::AckPlace, 1, &cl),
        fill(Tx::Fill, 2, &cl, "recovered-fill", 2),
    ];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![recovered]),
    )
    .await;
    for event in [Event::OrderUpdate, Event::TradeUpdateLite] {
        let fact = &out.facts.iter().find(|(kind, _)| *kind == event).unwrap().1;
        assert_eq!(fact["identity"]["client_order_id"], 801);
    }
    let recovery = recovery_request(908, 801, get_timestamp_us() - 2_000_000, None);
    actor
        .explicit_query(&recovery, &mut socket, &mut out)
        .await
        .unwrap();
    assert_eq!(result_of(out.queries.last().unwrap()), "found");
    assert!(actor.pending.is_empty());
    assert!(actor.queries.is_empty());

    let params = UnconfirmedOrderParams {
        account_id: ACCOUNT,
        contract: CONTRACT.into(),
        client_order_id: 802,
        sent_us: get_timestamp_us() - 2_000_000,
        previously_received: true,
        order_id: Some("cabinet-known".into()),
        cancel: None,
    };
    let request =
        QueryRequestMsg::parse(&params.prepare_query(get_timestamp_us(), 909).unwrap()).unwrap();
    actor
        .explicit_query(&request, &mut socket, &mut out)
        .await
        .unwrap();
    actor.maintain(&mut socket, &mut out).await.unwrap();
    let query = read(&mut peer).await.information_requests.remove(0);
    assert_eq!(
        query.order_status_request.unwrap().order_id.as_deref(),
        Some("cabinet-known")
    );
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: query.id,
            order_status_report: Some(OrderStatusReport {
                order_status: Some(scoped_working("cabinet-known", "current-cl")),
            }),
            ..Default::default()
        }),
    )
    .await;
    assert_eq!(out.queries.last().unwrap().client_query_id, 909);
    assert_eq!(result_of(out.queries.last().unwrap()), "found");
}

#[tokio::test]
async fn cqg_fake_wss_sparse_working_status_enables_cancel() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    let mut pending = scoped_working(CHAIN, "our-known-cl");
    pending.status = order_status::Status::InTransit as u32;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![pending]),
    )
    .await;
    assert!(actor.orders.chains[CHAIN].active.is_none());
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        order_frame(status(CHAIN, CHAIN, 3, 2)),
    )
    .await;
    actor
        .place(prepare_cancel(700, CHAIN), &mut socket, &mut out)
        .await
        .unwrap();
    let request = read(&mut peer)
        .await
        .order_requests
        .remove(0)
        .cancel_order
        .unwrap();
    assert_eq!(request.order_id, CHAIN);
    assert_eq!(request.orig_cl_order_id, "our-known-cl");
}

#[tokio::test]
async fn cqg_fake_wss_nonquota_rejection_does_not_delay_next_order_for_contract() {
    use cqg::proto::order_2::OrderRequestReject;
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    let old_cl = cqg_cl_order_id_from_client_order_id(&actor.order_source, 510).unwrap();
    let mut old = scoped_working("old-reject", &old_cl);
    old.status = 2;
    old.is_snapshot = Some(true);
    old.transaction_statuses = vec![tx(Tx::Rejected, 1, &old_cl)];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![old.clone()]),
    )
    .await;
    old.order_id = "history-reject".into();
    old.chain_order_id = old.order_id.clone();
    old.transaction_statuses = vec![tx(Tx::Rejected, 2, &old_cl)];
    actor.ingest(old, false, &mut out).unwrap();

    enable_new_order(&mut actor);
    actor
        .place(prepare_new(511), &mut socket, &mut out)
        .await
        .unwrap();
    let rejected = read(&mut peer).await.order_requests.remove(0);
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        ServerMsg {
            order_request_rejects: vec![OrderRequestReject {
                request_id: rejected.request_id,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(out.trades.last().unwrap().status, 422);
    assert_eq!(out.trades.last().unwrap().retry_at_us, None);
    actor
        .place(prepare_new(512), &mut socket, &mut out)
        .await
        .unwrap();
    let fak = read(&mut peer)
        .await
        .order_requests
        .remove(0)
        .new_order
        .unwrap()
        .order;
    let mut expired = scoped_working("empty-fak", &fak.cl_order_id);
    expired.status = 4;
    expired.transaction_statuses = vec![tx(Tx::Expired, 3, &fak.cl_order_id)];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        order_frame(expired),
    )
    .await;
    assert_eq!(out.trades.last().unwrap().status, 200);
}

#[tokio::test]
async fn cqg_fake_wss_reduce_only_requires_and_encodes_native_close() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![]),
    )
    .await;
    actor.contracts.bind(&metadata(), actor.exchanges).unwrap();
    enable_new_order(&mut actor);
    actor
        .place(prepare_new_intent(701, true), &mut socket, &mut out)
        .await
        .unwrap();
    let blocked = out.trades.last().unwrap();
    assert_eq!(
        (blocked.status, blocked.code, blocked.retry_at_us),
        (422, CQG_ACTION_NOT_SENT, None)
    );
    assert!(actor.pending.is_empty());

    let mut native = metadata();
    native.open_close_type = Some(cqg::proto::metadata_2::OpenCloseType::Optional as u32);
    actor.contracts.bind(&native, actor.exchanges).unwrap();
    actor
        .place(prepare_new_intent(702, true), &mut socket, &mut out)
        .await
        .unwrap();
    let order = read(&mut peer)
        .await
        .order_requests
        .remove(0)
        .new_order
        .unwrap()
        .order;
    assert_eq!(
        order.open_close_instruction,
        Some(order::OpenCloseInstruction::Close as u32)
    );
}

#[tokio::test]
async fn cqg_fake_wss_requires_a_complete_live_metadata_subscription_for_new_orders() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![]),
    )
    .await;
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    let resolve = read(&mut peer).await.information_requests.remove(0);
    assert!(resolve.symbol_resolution_request.is_some() && resolve.subscribe.is_none());
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: resolve.id,
            symbol_resolution_report: Some(cqg::proto::metadata_2::SymbolResolutionReport {
                contract_metadata: metadata(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    let request = read(&mut peer).await.information_requests.remove(0);
    assert_eq!(request.contract_metadata_request.unwrap().contract_id, 37);
    assert_eq!(request.subscribe, Some(true));
    let contract_report = |status: InfoStatus, complete: bool, data: bool| {
        report_frame(InformationReport {
            id: request.id,
            status_code: status as u32,
            is_report_complete: Some(complete),
            contract_metadata_report: data.then(|| ContractMetadataReport {
                contract_metadata: Some(metadata()),
            }),
            ..Default::default()
        })
    };
    actor.contracts.allowed.insert(37, true);
    for (status, complete, data, ready) in [
        (InfoStatus::Subscribed, false, true, false),
        (InfoStatus::Subscribed, true, false, true),
        (InfoStatus::Disconnected, true, true, false),
        (InfoStatus::Update, true, true, false),
        (InfoStatus::Subscribed, true, false, true),
    ] {
        frame(
            &mut actor,
            &mut socket,
            &mut peer,
            &mut out,
            contract_report(status, complete, data),
        )
        .await;
        assert_eq!(actor.contracts.subscribed.contains(&37), ready);
        if !ready {
            actor
                .place(prepare_new(641), &mut socket, &mut out)
                .await
                .unwrap();
            assert_eq!(out.trades.last().unwrap().status, 503);
        }
    }
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    // A duplicate subscription, or an early placement, would arrive here first.
    let sent = read(&mut peer).await;
    assert!(sent.order_requests[0].new_order.is_some());
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        contract_report(InfoStatus::Dropped, true, false),
    )
    .await;
    assert!(!actor.contracts.subscribed.contains(&37));
    assert!(!actor.metadata_subscriptions.contains_key(&request.id));
}

#[tokio::test]
async fn cqg_fake_wss_entitlement_failure_retries_and_multipart_permission_is_merged() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![scoped_working(CHAIN, "external")]),
    )
    .await;
    actor.contracts.subscribed.insert(37);
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    let first = read(&mut peer).await.information_requests.remove(0);
    let purpose = Purpose::Entitlement(37);
    assert!(first.order_entitlement_request.is_some());
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: first.id,
            status_code: 101,
            ..Default::default()
        }),
    )
    .await;
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    assert_eq!(out.trades.last().unwrap().status, 503);
    assert!(!actor.contracts.allowed.contains_key(&37));
    assert!(!actor.has_query(&purpose));
    actor.lookup_retries.get_mut(&purpose).unwrap().at = Instant::now();
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    let retry = read(&mut peer).await.information_requests.remove(0);
    assert_ne!(retry.id, first.id);
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: retry.id,
            is_report_complete: Some(false),
            order_entitlement_report: Some(OrderEntitlementReport {
                order_entitlements: vec![OrderEntitlement {
                    order_type: 2,
                    duration: 5,
                    exec_instruction: order::ExecInstruction::None as u32,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(!actor.contracts.allowed.contains_key(&37));
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: retry.id,
            order_entitlement_report: Some(OrderEntitlementReport::default()),
            ..Default::default()
        }),
    )
    .await;
    assert!(actor.contracts.allowed[&37]);
    actor
        .place(prepare_new(641), &mut socket, &mut out)
        .await
        .unwrap();
    assert!(read(&mut peer).await.order_requests[0].new_order.is_some());
}

#[tokio::test]
async fn cqg_fake_wss_missing_fill_reference_raises_bounded_reconciliation_and_recovers() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    let mut busted = scoped_working(CHAIN, "external");
    busted.fill_cnt = 2;
    busted.transaction_statuses = vec![TransactionStatus {
        ref_trans_id: Some(1),
        ..tx(Tx::FillBust, 2, "external")
    }];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![busted.clone()]),
    )
    .await;
    assert!(actor.orders.chains[CHAIN].missing_fill_references());
    for attempt in 1..=3 {
        actor.chain_retries.get_mut(CHAIN).unwrap().at = Instant::now();
        actor.maintain(&mut socket, &mut out).await.unwrap();
        let request = read(&mut peer).await.information_requests.remove(0);
        frame(
            &mut actor,
            &mut socket,
            &mut peer,
            &mut out,
            report_frame(InformationReport {
                id: request.id,
                order_status_report: Some(OrderStatusReport {
                    order_status: Some(busted.clone()),
                }),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(actor.chain_retries[CHAIN].attempt, attempt);
    }
    assert!(out
        .facts
        .iter()
        .any(|(_, body)| body["Reconciling"]["symbol"] == CONTRACT));
    assert_eq!(cqg_query::retry_delay(u32::MAX), Duration::from_secs(300));
    let mut reference = status(CHAIN, CHAIN, 3, 1);
    reference.transaction_statuses = vec![fill(Tx::Fill, 1, "external", "late-reference", 2)];
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        order_frame(reference),
    )
    .await;
    assert!(!actor.orders.chains[CHAIN].needs_query);
    assert!(!actor.chain_retries.contains_key(CHAIN));
}

#[tokio::test]
async fn cqg_fake_wss_old_metadata_not_found_backs_off_without_blocking_snapshot() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    let mut old = status("old", "old", 4, 1);
    old.order = Some(Order {
        contract_id: 999,
        ..attrs("old-cl", DAY)
    });
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![old, scoped_working(CHAIN, "active-cl")]),
    )
    .await;
    assert!(!actor.ready);
    actor.maintain(&mut socket, &mut out).await.unwrap();
    let lookup = read(&mut peer).await.information_requests.remove(0);
    assert_eq!(lookup.contract_metadata_request.unwrap().contract_id, 999);
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: lookup.id,
            status_code: 104,
            ..Default::default()
        }),
    )
    .await;
    assert!(actor.ready);
    assert_eq!(actor.delayed.len(), 1);
    let purpose = Purpose::Metadata(999);
    for _ in 0..4 {
        actor.maintain(&mut socket, &mut out).await.unwrap();
    }
    assert!(!actor.has_query(&purpose));
    assert!(actor.lookup_retries[&purpose].at > Instant::now());
    enable_new_order(&mut actor);
    actor
        .place(prepare_new(117), &mut socket, &mut out)
        .await
        .unwrap();
    assert!(read(&mut peer).await.order_requests[0].new_order.is_some());
    actor.lookup_retries.get_mut(&purpose).unwrap().at = Instant::now();
    actor.maintain(&mut socket, &mut out).await.unwrap();
    assert!(!actor.has_query(&purpose));
    let mut active = status("new-on-old-id", "new-on-old-id", 3, 3);
    active.order = Some(Order {
        contract_id: 999,
        ..attrs("active-cl-999", DAY)
    });
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        order_frame(active),
    )
    .await;
    actor.maintain(&mut socket, &mut out).await.unwrap();
    assert_eq!(
        read(&mut peer).await.information_requests[0]
            .contract_metadata_request
            .as_ref()
            .unwrap()
            .contract_id,
        999
    );
}

#[tokio::test]
async fn cqg_fake_wss_batch_failure_reports_current_and_remaining_ipc_requests_not_sent() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![scoped_working(CHAIN, "external")]),
    )
    .await;
    actor.next_id = u32::MAX;
    let request = recovery_request(19, 801, get_timestamp_us() - 1, None);
    let result = actor
        .process_batch(
            &mut socket,
            &mut out,
            vec![prepare_new(18), prepare_cancel(17, CHAIN)],
            vec![request],
        )
        .await;
    assert!(result.is_err());
    assert_eq!(
        out.trades
            .iter()
            .map(|r| (r.client_id, r.status, r.code))
            .collect::<Vec<_>>(),
        [
            (17, 503, CQG_ACTION_NOT_SENT),
            (18, 503, CQG_ACTION_NOT_SENT)
        ]
    );
    assert_eq!(out.queries[0].client_query_id, 19);
    assert_eq!(result_of(&out.queries[0]), "not_sent");
    assert!(actor.pending.is_empty());
}

#[tokio::test]
async fn cqg_fake_wss_lost_and_recovered_cancel_do_not_block_new_and_can_be_retried() {
    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut actor = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![scoped_working(CHAIN, "external")]),
    )
    .await;
    enable_new_order(&mut actor);
    let cancel = prepare_cancel(777, CHAIN);
    let created_us = cancel.create_time;
    actor.place(cancel, &mut socket, &mut out).await.unwrap();
    let sent = read(&mut peer)
        .await
        .order_requests
        .remove(0)
        .cancel_order
        .unwrap();
    let pending = actor.pending.get_mut(&sent.cl_order_id).unwrap();
    pending.origin = Origin::Live {
        sent_at: Instant::now() - RESPONSE_TIMEOUT,
        unknown_reported: false,
    };
    let sent_us = pending.sent_us;
    actor.maintain(&mut socket, &mut out).await.unwrap();
    assert_eq!(out.trades.last().unwrap().code, ACTION_RESULT_UNKNOWN);
    actor
        .place(prepare_new(779), &mut socket, &mut out)
        .await
        .unwrap();
    assert!(read(&mut peer).await.order_requests[0].new_order.is_some());
    actor.retry.get_mut(&sent.cl_order_id).unwrap().at = Instant::now();
    actor.maintain(&mut socket, &mut out).await.unwrap();
    let status_query = read(&mut peer).await.information_requests.remove(0);
    assert_eq!(
        status_query
            .order_status_request
            .unwrap()
            .order_id
            .as_deref(),
        Some(CHAIN)
    );
    frame(
        &mut actor,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: status_query.id,
            order_status_report: Some(OrderStatusReport {
                order_status: Some(status(CHAIN, CHAIN, 3, 3)),
            }),
            ..Default::default()
        }),
    )
    .await;
    assert_eq!(out.trades.last().unwrap().code, CQG_CANCEL_NOT_EFFECTIVE);
    assert!(!actor.pending.contains_key(&sent.cl_order_id));
    let retry = CancelOrderParams {
        account_id: ACCOUNT,
        contract: CONTRACT.into(),
        chain_order_id: CHAIN.into(),
    }
    .prepare(created_us + 1, 777)
    .unwrap();
    actor
        .place(
            TradeRequestMsg::parse(&retry.to_bytes()).unwrap(),
            &mut socket,
            &mut out,
        )
        .await
        .unwrap();
    let retry = read(&mut peer)
        .await
        .order_requests
        .remove(0)
        .cancel_order
        .unwrap();
    assert_ne!(retry.cl_order_id, sent.cl_order_id);

    let (config, mut socket, mut peer) = pair().await;
    let mut out = Recording::default();
    let mut recovered = bound_actor(&config, &mut socket, &mut peer, &mut out).await;
    frame(
        &mut recovered,
        &mut socket,
        &mut peer,
        &mut out,
        completion(vec![scoped_working(CHAIN, "external")]),
    )
    .await;
    let request = recovery_request(
        780,
        777,
        sent_us,
        Some(UnconfirmedCancel {
            chain_order_id: CHAIN.into(),
            created_us,
        }),
    );
    recovered
        .explicit_query(&request, &mut socket, &mut out)
        .await
        .unwrap();
    assert!(recovered.pending.contains_key(&sent.cl_order_id));
    recovered.maintain(&mut socket, &mut out).await.unwrap();
    let query = read(&mut peer).await.information_requests.remove(0);
    frame(
        &mut recovered,
        &mut socket,
        &mut peer,
        &mut out,
        report_frame(InformationReport {
            id: query.id,
            order_status_report: Some(OrderStatusReport {
                order_status: Some(status(CHAIN, CHAIN, 3, 3)),
            }),
            ..Default::default()
        }),
    )
    .await;
    assert_eq!(
        result_of(out.queries.last().unwrap()),
        "cancel_not_effective"
    );
    assert_eq!(out.queries.last().unwrap().client_query_id, 780);
    assert!(recovered.pending.is_empty());
}
