use super::*;
use cqg::{
    codec::decode_client,
    contract::{ExchangeListing, ExchangeMap},
    decimal::DecimalValue,
    proto::{
        api_limit_2::{ApiLimit, ApiLimitEntry, ApiLimitEntryStatusCode, ApiLimitReport},
        metadata_2::{
            ContractMetadata, ContractMetadataReport, ExchangeMetadata, ExchangeMetadataReport,
        },
        trade_routing_2::{
            AccountSummaryStatus, OpenPosition, PositionStatus, PurchaseAndSalesGroup,
            TradeSnapshotCompletion, TradeSubscriptionStatus,
        },
        trading_account_2::{Account, AccountsReport, Brokerage, SalesSeries},
        user_session_2::{LogonResult, Ping},
    },
    trade_session::{summary_field as field, ACCOUNTS_ID},
};
use futures_util::{SinkExt, StreamExt};
use mkt_parsers::msg::cqg_account_msg::{CqgAccountSummary, CqgSummaryField as Field};
use prost::Message as _;
use std::{future, sync::Arc};
use symbol_utils::TradingVenue;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc::{self, UnboundedReceiver},
    task::JoinHandle,
    time::timeout,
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

type Peer = WebSocketStream<TlsStream<TcpStream>>;
const ACCOUNT: i32 = 9;
const EXCHANGE: i32 = 15;
const FIRST_CONTRACT: u32 = 71;
const SECOND_CONTRACT: u32 = 83;
const WAIT: Duration = Duration::from_secs(3);

struct Fake {
    peer: Peer,
    task: JoinHandle<Result<()>>,
    events: UnboundedReceiver<CqgAccountMsg>,
}

impl Fake {
    async fn start(fail: impl Fn(&CqgAccountEvent) -> bool + Send + 'static) -> Self {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(
                include_bytes!("../../../trade_engine/src/cqg_ws/fixtures/ca.der").as_slice(),
            ))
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
                    include_bytes!("../../../trade_engine/src/cqg_ws/fixtures/server.der")
                        .as_slice(),
                )],
                PrivatePkcs8KeyDer::from(
                    include_bytes!("../../../trade_engine/src/cqg_ws/fixtures/server-key.der")
                        .as_slice(),
                )
                .into(),
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            url: format!("wss://{}/", listener.local_addr().unwrap()),
            logon: session::logon(session::Credentials::AccessToken("fake token"), "test").unwrap(),
            account: ACCOUNT,
            namespace: "cqg-account-test".into(),
            exchange_id: EXCHANGE,
            exchanges: ExchangeMap::new([ExchangeListing {
                exchange_id: EXCHANGE,
                abbreviation: "CME".into(),
                venue: TradingVenue::CmeFutures,
            }])
            .unwrap(),
            venue: TradingVenue::CmeFutures,
        };
        let tls = TlsAcceptor::from(Arc::new(server));
        let (client, peer) = tokio::join!(
            Transport::connect_with_tls(&config.url, Some(Connector::Rustls(Arc::new(client)))),
            async {
                let (tcp, _) = listener.accept().await.unwrap();
                accept_async(tls.accept(tcp).await.unwrap()).await.unwrap()
            }
        );
        let (tx, events) = mpsc::unbounded_channel();
        let client = client.unwrap();
        let task = tokio::spawn(async move {
            run_connected(
                &config,
                client,
                move |bytes| {
                    let event = CqgAccountMsg::from_bytes(bytes).unwrap();
                    !fail(&event.event) && tx.send(event).is_ok()
                },
                future::pending(),
            )
            .await
        });
        Self { peer, task, events }
    }

    async fn send(&mut self, frame: ServerMsg) {
        self.peer
            .send(Message::Binary(frame.encode_to_vec().into()))
            .await
            .unwrap();
    }

    async fn receive(&mut self) -> ClientMsg {
        let message = timeout(WAIT, self.peer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Binary(bytes) = message else {
            panic!("expected binary WebAPI")
        };
        let message = decode_client(&bytes).unwrap();
        assert!(message.order_requests.is_empty());
        message
    }

    async fn logon(&mut self) {
        let first = self.receive().await;
        assert_eq!(
            first.logon.as_ref().unwrap().protocol_version_minor,
            Some(303)
        );
        assert_eq!(
            first.logon.as_ref().unwrap().drop_concurrent_session,
            Some(false)
        );
        assert!(first.information_requests.is_empty());
        assert!(first.trade_subscriptions.is_empty());
        self.send(ServerMsg {
            logon_result: Some(LogonResult {
                protocol_version_major: 2,
                protocol_version_minor: 303,
                base_time: "2026-01-01T00:00:00Z".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
        for (expected, check) in [(ACCOUNTS_ID, 0), (LIMITS_ID, 1), (EXCHANGE_INFO_ID, 2)] {
            let message = self.receive().await;
            assert!(message.trade_subscriptions.is_empty());
            let [request] = message.information_requests.as_slice() else {
                panic!("expected one startup information request")
            };
            assert_eq!(request.id, expected);
            match check {
                0 => assert!(request.accounts_request.is_some()),
                1 => assert!(request.api_limit_request.is_some() && request.subscribe()),
                _ => assert!(request.exchange_metadata_request.is_some()),
            }
        }
        assert_eq!(self.drain(), invalidated());
    }

    async fn bind(&mut self, statements: bool) {
        self.send(binding(ACCOUNT, statements, false)).await;
        let message = self.receive().await;
        let [request] = message.trade_subscriptions.as_slice() else {
            panic!("expected account subscription")
        };
        assert_eq!(request.id, SUBSCRIPTION_ID);
        assert_eq!(request.account_ids, [ACCOUNT as u32]);
        assert_eq!(request.publication_type, Some(1));
        assert!(request.subscribe);
        assert_eq!(request.confirmed_positions_only, Some(false));
        assert_eq!(request.subscription_scopes, [2, 4]);
        assert_eq!(
            request
                .account_summary_parameters
                .as_ref()
                .unwrap()
                .requested_fields,
            [4, 6, 7, 8, 9, 15, 40]
        );
    }

    /// Await a server Ping response as an in-order processing barrier.
    async fn barrier(&mut self) {
        self.send(ServerMsg {
            ping: Some(Ping {
                token: Some("barrier".into()),
                ping_utc_time: 99,
            }),
            ..Default::default()
        })
        .await;
        let reply = self.receive().await;
        let pong = reply.pong.unwrap();
        assert_eq!(pong.token.as_deref(), Some("barrier"));
        assert_eq!(pong.ping_utc_time, 99);
    }

    fn drain(&mut self) -> Vec<CqgAccountEvent> {
        std::iter::from_fn(|| self.events.try_recv().ok())
            .map(|msg| msg.event)
            .collect()
    }

    async fn close(&mut self) -> anyhow::Error {
        self.peer.send(Message::Close(None)).await.unwrap();
        self.failure().await
    }

    async fn failure(&mut self) -> anyhow::Error {
        timeout(WAIT, &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
    }
}

fn binding(account_id: i32, statements: bool, unauthorized: bool) -> ServerMsg {
    ServerMsg {
        information_reports: vec![
            InformationReport {
                id: ACCOUNTS_ID,
                accounts_report: Some(AccountsReport {
                    brokerages: vec![Brokerage {
                        sales_series: vec![SalesSeries {
                            accounts: vec![Account {
                                account_id,
                                cleared_by_statements: Some(statements),
                                is_view_only: Some(true),
                                is_unauthorized: Some(unauthorized),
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
            InformationReport {
                id: EXCHANGE_INFO_ID,
                exchange_metadata_report: Some(ExchangeMetadataReport {
                    exchange_metadata: vec![ExchangeMetadata {
                        exchange_id: Some(EXCHANGE),
                        abbreviation: Some("CME".into()),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

fn subscription(code: StatusCode) -> TradeSubscriptionStatus {
    TradeSubscriptionStatus {
        id: SUBSCRIPTION_ID,
        status_code: code as u32,
        ..Default::default()
    }
}

fn complete(scopes: &[u32]) -> TradeSnapshotCompletion {
    TradeSnapshotCompletion {
        subscription_id: SUBSCRIPTION_ID,
        subscription_scopes: scopes.to_vec(),
    }
}

fn invalidated() -> Vec<CqgAccountEvent> {
    vec![
        PositionEvent(PositionUpdate::Invalidated),
        AccountSummary(SummaryUpdate::Invalidated),
    ]
}

fn lot(id: i32, qty: i64, is_short: bool) -> OpenPosition {
    OpenPosition {
        id,
        is_short,
        qty: Some(
            DecimalValue {
                significand: qty,
                exponent: 0,
            }
            .to_proto(),
        ),
        ..Default::default()
    }
}

fn meta(id: u32, symbol: &str) -> ContractMetadata {
    ContractMetadata {
        contract_id: id,
        contract_symbol: Some(symbol.into()),
        exchange_id: Some(EXCHANGE),
        maturity_month_year: Some("Z26".into()),
        cfi_code: "FXXXXX".into(),
        ..Default::default()
    }
}

fn position(id: u32, snapshot: bool, lots: Vec<OpenPosition>) -> PositionStatus {
    PositionStatus {
        account_id: ACCOUNT,
        contract_id: id,
        subscription_ids: vec![SUBSCRIPTION_ID],
        is_snapshot: Some(snapshot),
        open_positions: lots,
        // Paired trades carry no net position.
        purchase_and_sales_groups: vec![PurchaseAndSalesGroup::default()],
        ..Default::default()
    }
}

fn summary(snapshot: bool) -> AccountSummaryStatus {
    AccountSummaryStatus {
        account_id: Some(ACCOUNT),
        subscription_ids: vec![SUBSCRIPTION_ID],
        is_snapshot: Some(snapshot),
        ..Default::default()
    }
}

fn position_snapshot(positions: &[(&str, i64)], missing_is_zero: bool) -> Vec<CqgAccountEvent> {
    let mut events = vec![PositionEvent(PositionUpdate::SnapshotBegin {
        venue: "CmeFutures".into(),
    })];
    events.extend(positions.iter().map(|&(contract, net_contracts)| {
        PositionEvent(PositionUpdate::SnapshotRow {
            contract: contract.into(),
            net_contracts,
        })
    }));
    events.push(PositionEvent(PositionUpdate::SnapshotComplete {
        missing_is_zero,
    }));
    events
}

#[tokio::test]
async fn absent_or_unauthorized_account_cannot_subscribe() {
    for (account, unauthorized, detail) in [
        (ACCOUNT + 1, false, "configured CQG account is absent"),
        (ACCOUNT, true, "CQG account is unauthorized"),
    ] {
        let mut fake = Fake::start(|_| false).await;
        fake.logon().await;
        fake.send(binding(account, true, unauthorized)).await;
        assert!(fake.failure().await.to_string().contains(detail));
        assert_eq!(fake.drain(), invalidated());
        assert!(!matches!(
            fake.peer.next().await,
            Some(Ok(Message::Binary(_)))
        ));
    }
}

#[tokio::test]
async fn update_for_a_different_account_cannot_commit_the_snapshot() {
    let mut fake = Fake::start(|_| false).await;
    fake.logon().await;
    fake.bind(true).await;
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        trade_snapshot_completions: vec![complete(&[ACCOUNT_SUMMARY])],
        account_summary_statuses: vec![AccountSummaryStatus {
            account_id: Some(ACCOUNT + 1),
            ..summary(true)
        }],
        ..Default::default()
    })
    .await;
    let failure = fake.failure().await;
    assert!(failure.is::<RestartRequired>());
    assert!(format!("{failure:#}").contains("CQG summary account mismatch"));
    assert_eq!(fake.drain(), invalidated());
}

#[tokio::test]
async fn split_empty_snapshots_confirm_zero_only_for_a_statement_account() {
    for statements in [true, false] {
        let mut fake = Fake::start(|_| false).await;
        fake.logon().await;
        fake.bind(statements).await;
        fake.send(ServerMsg {
            trade_snapshot_completions: vec![
                TradeSnapshotCompletion {
                    subscription_id: 99,
                    subscription_scopes: vec![POSITIONS],
                },
                complete(&[ACCOUNT_SUMMARY]),
            ],
            ..Default::default()
        })
        .await;
        fake.barrier().await;
        assert!(fake.drain().is_empty());
        fake.send(ServerMsg {
            trade_subscription_statuses: vec![subscription(StatusCode::Success)],
            ..Default::default()
        })
        .await;
        fake.barrier().await;
        assert_eq!(
            fake.drain(),
            [AccountSummary(SummaryUpdate::Snapshot { summary: None })]
        );
        fake.send(ServerMsg {
            trade_snapshot_completions: vec![complete(&[POSITIONS])],
            ..Default::default()
        })
        .await;
        fake.barrier().await;
        assert_eq!(fake.drain(), position_snapshot(&[], statements));
        assert!(fake.close().await.is::<RestartRequired>());
        assert_eq!(fake.drain(), invalidated());
    }
}

#[tokio::test]
async fn positions_buffer_early_deltas_resolve_metadata_and_emit_absolute_nets() {
    let mut fake = Fake::start(|_| false).await;
    fake.logon().await;
    fake.bind(true).await;
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        position_statuses: vec![position(FIRST_CONTRACT, false, vec![lot(1, 7, false)])],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert!(fake.drain().is_empty());

    fake.send(ServerMsg {
        position_statuses: vec![
            position(
                FIRST_CONTRACT,
                true,
                vec![lot(1, 5, false), lot(2, 3, true)],
            ),
            PositionStatus {
                contract_metadata: Some(meta(SECOND_CONTRACT, "NQZ26")),
                ..position(SECOND_CONTRACT, true, vec![lot(1, 4, true)])
            },
        ],
        trade_snapshot_completions: vec![complete(&[POSITIONS])],
        ..Default::default()
    })
    .await;
    let lookup = fake.receive().await;
    let [request] = lookup.information_requests.as_slice() else {
        panic!("expected metadata lookup")
    };
    assert_eq!(
        request
            .contract_metadata_request
            .as_ref()
            .unwrap()
            .contract_id,
        FIRST_CONTRACT
    );
    assert!(!request.subscribe());
    assert!(fake.drain().is_empty());

    fake.send(ServerMsg {
        information_reports: vec![InformationReport {
            id: request.id,
            contract_metadata_report: Some(ContractMetadataReport {
                contract_metadata: Some(meta(FIRST_CONTRACT, "EPZ26")),
            }),
            ..Default::default()
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(
        fake.drain(),
        position_snapshot(&[("CME:EPZ26", 4), ("CME:NQZ26", -4)], true)
    );

    fake.send(ServerMsg {
        position_statuses: vec![
            position(
                FIRST_CONTRACT,
                false,
                vec![lot(1, 0, true), lot(2, 2, true)],
            ),
            position(SECOND_CONTRACT, false, vec![lot(1, 0, false)]),
        ],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(
        fake.drain(),
        [
            PositionEvent(PositionUpdate::Delta {
                contract: "CME:EPZ26".into(),
                net_contracts: -2
            }),
            PositionEvent(PositionUpdate::Delta {
                contract: "CME:NQZ26".into(),
                net_contracts: 0
            }),
        ]
    );
    assert!(fake.close().await.is::<RestartRequired>());
}

#[tokio::test]
async fn summary_preserves_currency_cleared_failed_and_deleted_fields() {
    let mut fake = Fake::start(|_| false).await;
    fake.logon().await;
    fake.bind(true).await;
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        account_summary_statuses: vec![AccountSummaryStatus {
            current_balance: Some(1200.5),
            ..summary(false)
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert!(fake.drain().is_empty());

    fake.send(ServerMsg {
        account_summary_statuses: vec![AccountSummaryStatus {
            currency: Some("EUR".into()),
            current_balance: Some(1100.0),
            purchasing_power: Some(725.0),
            total_margin: Some(300.0),
            position_margin: Some(225.0),
            cash_reserve: Some(50.0),
            ote: Some(-4.5),
            ..summary(true)
        }],
        trade_snapshot_completions: vec![complete(&[ACCOUNT_SUMMARY])],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    let mut expected = CqgAccountSummary {
        currency: Some("EUR".into()),
        fields: BTreeMap::from([
            (field::CURRENT_BALANCE, Field::Value(1200.5)),
            (field::PURCHASING_POWER, Field::Value(725.0)),
            (field::TOTAL_MARGIN, Field::Value(300.0)),
            (field::POSITION_MARGIN, Field::Value(225.0)),
            (field::CASH_RESERVE, Field::Value(50.0)),
            (field::OTE, Field::Value(-4.5)),
        ]),
    };
    assert_eq!(
        fake.drain(),
        [AccountSummary(SummaryUpdate::Snapshot {
            summary: Some(expected.clone())
        })]
    );

    fake.send(ServerMsg {
        account_summary_statuses: vec![AccountSummaryStatus {
            cleared_fields: vec![field::TOTAL_MARGIN, field::OTE],
            failed_fields: vec![field::OTE],
            ..summary(false)
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    expected.fields.insert(field::TOTAL_MARGIN, Field::Cleared);
    expected.fields.insert(field::OTE, Field::Failed);
    assert_eq!(
        fake.drain(),
        [AccountSummary(SummaryUpdate::Delta {
            summary: expected.clone()
        })]
    );

    fake.send(ServerMsg {
        account_summary_statuses: vec![AccountSummaryStatus {
            cleared_fields: vec![field::OTE],
            ..summary(false)
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    expected.fields.insert(field::OTE, Field::Cleared);
    assert_eq!(
        fake.drain(),
        [AccountSummary(SummaryUpdate::Delta { summary: expected })]
    );

    fake.send(ServerMsg {
        account_summary_statuses: vec![AccountSummaryStatus {
            currency: Some("USD".into()),
            current_balance: Some(300.0),
            ..summary(false)
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(
        fake.drain(),
        [AccountSummary(SummaryUpdate::Delta {
            summary: CqgAccountSummary {
                currency: Some("USD".into()),
                fields: BTreeMap::from([(field::CURRENT_BALANCE, Field::Value(300.0))]),
            }
        })]
    );

    fake.send(ServerMsg {
        account_summary_statuses: vec![AccountSummaryStatus {
            deleted: Some(true),
            ..summary(false)
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(fake.drain(), [AccountSummary(SummaryUpdate::Deleted)]);
    assert!(fake.close().await.is::<RestartRequired>());
}

#[tokio::test]
async fn subscription_disconnect_invalidates_then_success_uses_retained_completion() {
    let mut fake = Fake::start(|_| false).await;
    fake.logon().await;
    fake.bind(true).await;
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        trade_snapshot_completions: vec![complete(&[POSITIONS, ACCOUNT_SUMMARY])],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(
        fake.drain(),
        [
            position_snapshot(&[], true),
            vec![AccountSummary(SummaryUpdate::Snapshot { summary: None })],
        ]
        .concat()
    );

    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Disconnected)],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert_eq!(fake.drain(), invalidated());

    fake.send(ServerMsg {
        position_statuses: vec![PositionStatus {
            contract_metadata: Some(meta(FIRST_CONTRACT, "EPZ26")),
            ..position(FIRST_CONTRACT, false, vec![lot(1, 3, false)])
        }],
        ..Default::default()
    })
    .await;
    fake.barrier().await;
    assert!(fake.drain().is_empty());
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        position_statuses: vec![position(FIRST_CONTRACT, false, vec![lot(1, 5, true)])],
        ..Default::default()
    })
    .await;
    fake.barrier().await; // A new subscription request would fail this assertion.
    assert_eq!(
        fake.drain(),
        [
            position_snapshot(&[("CME:EPZ26", -5)], true),
            vec![AccountSummary(SummaryUpdate::Snapshot { summary: None })],
        ]
        .concat()
    );
    let failure = fake.close().await;
    assert!(failure.is::<RestartRequired>(), "{failure:#}");
    assert_eq!(fake.drain(), invalidated());
}

#[tokio::test]
async fn publication_failure_stops_before_snapshot_commit_and_invalidates_both_scopes() {
    let mut fake =
        Fake::start(|event| matches!(event, PositionEvent(PositionUpdate::SnapshotRow { .. })))
            .await;
    fake.logon().await;
    fake.bind(true).await;
    fake.send(ServerMsg {
        trade_subscription_statuses: vec![subscription(StatusCode::Success)],
        trade_snapshot_completions: vec![complete(&[POSITIONS])],
        position_statuses: vec![PositionStatus {
            contract_metadata: Some(meta(FIRST_CONTRACT, "EPZ26")),
            ..position(FIRST_CONTRACT, true, vec![lot(1, 1, false)])
        }],
        ..Default::default()
    })
    .await;
    let failure = fake.failure().await;
    assert!(!failure.is::<RestartRequired>());
    assert!(failure.to_string().contains("IPC publication failed"));
    let begin = fake.events.try_recv().unwrap();
    let stale = fake.events.try_recv().unwrap();
    assert_eq!(begin.account_id, ACCOUNT);
    assert_eq!(begin.epoch, stale.epoch);
    assert_eq!(stale.sequence, begin.sequence + 2);
    assert!(matches!(
        begin.event,
        PositionEvent(PositionUpdate::SnapshotBegin { .. })
    ));
    assert_eq!(stale.event, PositionEvent(PositionUpdate::Invalidated));
    assert_eq!(fake.drain(), [AccountSummary(SummaryUpdate::Invalidated)]);
}

#[tokio::test]
async fn zero_subscription_quota_prevents_subscription() {
    let mut fake = Fake::start(|_| false).await;
    fake.logon().await;
    let mut frame = binding(ACCOUNT, true, false);
    frame.information_reports.push(InformationReport {
        id: LIMITS_ID,
        api_limit_report: Some(ApiLimitReport {
            limit_entries: vec![ApiLimitEntry {
                limit: Some(ApiLimit::TradeSubscriptions as u32),
                status_code: Some(ApiLimitEntryStatusCode::Success as u32),
                value: Some(0),
                ..Default::default()
            }],
        }),
        ..Default::default()
    });
    fake.send(frame).await;
    fake.barrier().await;
    assert!(fake.drain().is_empty());
    assert!(fake.close().await.is::<RestartRequired>());
}
