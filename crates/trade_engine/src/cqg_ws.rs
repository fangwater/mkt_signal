//! Single-writer CQG execution, with order facts and action responses on separate IPC sources.

use crate::{
    cqg_precheck::{self, Contracts},
    cqg_query::{self, Evidence, Origin, Pending, DAY_US, HISTORY_DAYS_BEFORE_SEND},
    engine::{recv_query_req_from_ipc, recv_trade_req_from_ipc},
    query_request::{GenericQueryRequest, QueryRequestMsg, QueryRequestType},
    query_response_handle::QueryExecOutcome,
    response_sink::{QueryResponseSink, TradeResponseSink},
    trade_request::{
        PreparedTradeRequest, TradeRequestIpcPayload, TradeRequestMsg, TradeRequestParams,
        TradeRequestType,
    },
    trade_response_handle::CqgTradeOutcome,
};
use account_monitor_common::pm_forwarder::PmForwarder;
use anyhow::{ensure, Context, Result};
use cqg::{
    config::Config,
    contract::{metadata_request, ContractKey},
    decimal::DecimalValue,
    limits::{Class, Limits},
    orders::{self, Action, Lifecycle, Orders},
    proto::{
        metadata_2::{ExchangeMetadataRequest, SymbolResolutionRequest},
        order_2::{
            order, CancelOrder, NewOrder, Order, OrderEntitlementRequest, OrderRequest,
            OrderStatus as NativeStatus,
        },
        shared_1::{order_status, transaction_status::Status as Tx},
        web_api_2::{
            information_report::StatusCode as InfoStatus, ClientMsg, InformationReport,
            InformationRequest, ServerMsg,
        },
    },
    session,
    trade_session::{Subscription, TradeSession, LIMITS_ID, SUBSCRIPTION_ID},
    transport::{RestartRequired, Transport, CONTROL_TIMEOUT},
};
use iceoryx2::{port::subscriber::Subscriber, prelude::*};
use ipc_common::iceoryx_publisher::{
    QUERY_REQ_PAYLOAD, QUERY_RESP_PAYLOAD, QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use mkt_parsers::msg::basic_account_msg::{
    BasicAccountEventMsg, BasicAccountEventType as Event, BasicAccountScope,
};
use order_common::{
    cqg_cancel_cl_order_id, cqg_cl_order_id_from_client_order_id,
    cqg_client_order_id_from_cl_order_id,
    cqg_updates::{
        trade_fact_id, Identity, NativeDetails, NativePrice, NativeQuantity, OrderFact, Recovery,
        TradeFact,
    },
    trade_error_code::{ACTION_RESULT_UNKNOWN, CQG_ACTION_NOT_SENT, CQG_CANCEL_NOT_EFFECTIVE},
    CqgOrderSource, ExecutionType, OrderStatus, OrderType, Side, TimeInForce, TradingVenue,
};
use runtime_common::{exchange::Exchange, ipc_service_name::build_service_name};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};
use symbol_utils::time_util::get_timestamp_us;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const EXCHANGE_INFO_ID: u32 = 4;
const MAX_INGRESS: usize = 64;
const MAX_DEFERRED_FACTS: usize = 4096;
const HISTORY_REPORT_INTERVAL: Duration = Duration::from_secs(120);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_EXACT_QTY: u64 = 1 << 53;

#[derive(Serialize, Deserialize)]
pub struct NewOrderParams {
    pub account_id: i32,
    pub contract: String,
    pub side: Side,
    pub reduce_only: bool,
    pub qty: u64,
    /// Executable limit derived from the caller's current opposite quote.
    pub limit_price: f64,
    pub valid_until_us: i64,
}

#[derive(Serialize, Deserialize)]
pub struct CancelOrderParams {
    pub account_id: i32,
    pub contract: String,
    pub chain_order_id: String,
}

#[derive(Serialize, Deserialize)]
pub struct StatusParams {
    pub account_id: i32,
    pub contract: String,
    pub order_id: String,
}

/// Look up an unresolved action using the original pre-trade ID. Positive
/// evidence from the caller precludes release by negative evidence.
#[derive(Serialize, Deserialize)]
pub struct UnconfirmedOrderParams {
    pub account_id: i32,
    pub contract: String,
    pub client_order_id: i64,
    pub sent_us: i64,
    #[serde(default)]
    pub previously_received: bool,
    pub order_id: Option<String>,
    pub cancel: Option<UnconfirmedCancel>,
}

impl UnconfirmedOrderParams {
    pub fn prepare_query(&self, create_us: i64, query_id: i64) -> Result<bytes::Bytes> {
        let params = serde_json::to_vec(self)?.into();
        Ok(GenericQueryRequest::create(
            QueryRequestType::CqgOrderStatus,
            create_us,
            query_id,
            params,
        )
        .to_bytes())
    }
}

#[derive(Serialize, Deserialize)]
pub struct UnconfirmedCancel {
    pub chain_order_id: String,
    pub created_us: i64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StatusLookup {
    Unconfirmed(UnconfirmedOrderParams),
    Native(StatusParams),
}

#[derive(Serialize, Deserialize)]
pub struct HistoryParams {
    pub account_id: i32,
    /// UTC midnight representing the first FCM business-date label.
    pub from_date_us: i64,
    pub to_date_us: Option<i64>,
}

impl NewOrderParams {
    pub fn prepare(&self, create_us: i64, client_id: i64) -> Result<PreparedTradeRequest> {
        Ok(PreparedTradeRequest::new(
            TradeRequestType::CqgNewOrder,
            create_us,
            client_id,
            TradeRequestParams::try_from_slice(&serde_json::to_vec(self)?)
                .context("CQG order parameters exceed IPC capacity")?,
        ))
    }
}

impl CancelOrderParams {
    pub fn prepare(&self, create_us: i64, client_id: i64) -> Result<PreparedTradeRequest> {
        Ok(PreparedTradeRequest::new(
            TradeRequestType::CqgCancelOrder,
            create_us,
            client_id,
            TradeRequestParams::try_from_slice(&serde_json::to_vec(self)?)
                .context("CQG order parameters exceed IPC capacity")?,
        ))
    }
}

struct Ipc {
    trades: Subscriber<ipc::Service, TradeRequestIpcPayload, ()>,
    queries: Subscriber<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()>,
    trade_response: TradeResponseSink,
    query_response: QueryResponseSink,
    facts: PmForwarder,
    fact_sequence: u64,
}

impl Ipc {
    fn open() -> Result<Self> {
        let node = NodeBuilder::new()
            .name(&NodeName::new("trade_engine_cqg_async")?)
            .create::<ipc::Service>()?;
        let trades = node
            .service_builder(&ServiceName::new(&build_service_name("order_reqs/cqg"))?)
            .publish_subscribe::<TradeRequestIpcPayload>()
            .subscriber_max_buffer_size(256)
            .open_or_create()?
            .subscriber_builder()
            .create()?;
        let queries = node
            .service_builder(&ServiceName::new(&build_service_name("query_reqs/cqg"))?)
            .publish_subscribe::<[u8; QUERY_REQ_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?
            .subscriber_builder()
            .create()?;
        let trade_response = node
            .service_builder(&ServiceName::new(&build_service_name("order_resps/cqg"))?)
            .publish_subscribe::<[u8; 64]>()
            .subscriber_max_buffer_size(256)
            .open_or_create()?
            .publisher_builder()
            .create()?;
        let query_response = node
            .service_builder(&ServiceName::new(&build_service_name("query_resps/cqg"))?)
            .publish_subscribe::<[u8; QUERY_RESP_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open_or_create()?
            .publisher_builder()
            .create()?;
        Ok(Self {
            trades,
            queries,
            trade_response: TradeResponseSink::new(trade_response),
            query_response: QueryResponseSink::new(query_response),
            facts: PmForwarder::new_non_overflowing_bounded("cqg_orders")?,
            fact_sequence: 0,
        })
    }
}

trait Output {
    fn fact(&mut self, kind: Event, bytes: Vec<u8>) -> Result<()>;
    fn trade(&mut self, out: CqgTradeOutcome);
    fn query(&mut self, out: QueryExecOutcome);
}

impl Output for Ipc {
    fn fact(&mut self, kind: Event, bytes: Vec<u8>) -> Result<()> {
        self.fact_sequence = self
            .fact_sequence
            .checked_add(1)
            .context("CQG order IPC sequence exhausted")?;
        let payload = order_common::cqg_updates::encode_fact_payload(self.fact_sequence, &bytes);
        let message =
            BasicAccountEventMsg::create(kind, BasicAccountScope::Unknown, payload.into());
        ensure!(
            self.facts.send_raw(&message.to_bytes()),
            "CQG evidence publication failed"
        );
        Ok(())
    }
    fn trade(&mut self, out: CqgTradeOutcome) {
        self.trade_response.send_cqg(out);
    }
    fn query(&mut self, out: QueryExecOutcome) {
        let _ = self.query_response.send(out);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Purpose {
    Resolve(ContractKey),
    Metadata(u32),
    Entitlement(u32),
    ReconcileAction(String),
    ReconcileChain(String),
    ExplicitStatus { order_id: String, key: ContractKey },
    ExplicitHistory,
}

struct Query {
    purpose: Purpose,
    class: Class,
    deadline: Instant,
    ipc: Option<(QueryRequestType, i64)>,
    evidence: Evidence,
    matched: bool,
    entitlement: Option<bool>,
    lookup_data: bool,
    history: Option<InFlightHistory>,
    from_us: Option<i64>,
}

struct InFlightHistory {
    request: InformationRequest,
    busy_attempts: u32,
    resend: bool,
}

#[derive(Clone, Copy)]
struct Retry {
    attempt: u32,
    at: Instant,
}

struct Actor<'a> {
    exchanges: &'a cqg::contract::ExchangeMap,
    namespace: &'a str,
    exchange_id: i32,
    listing_seen: bool,
    listing_deadline: Option<Instant>,
    account: i32,
    venue: TradingVenue,
    session: TradeSession,
    contracts: Contracts,
    orders: Orders,
    limits: Limits,
    order_source: CqgOrderSource,
    pending: HashMap<String, Pending>,
    released: HashMap<String, Pending>,
    session_id: String,
    next_id: u32,
    live_requests: HashMap<u32, String>,
    submitted: HashSet<String>,
    queries: HashMap<u32, Query>,
    metadata_subscriptions: HashMap<u32, u32>,
    delayed: VecDeque<(NativeStatus, bool)>,
    retry: HashMap<String, Retry>,
    chain_retries: HashMap<String, Retry>,
    lookup_retries: HashMap<Purpose, Retry>,
    metadata_unavailable: HashSet<u32>,
    reported_client_ids: HashSet<String>,
    public_ids: HashMap<i64, String>,
    snapshot_us: Option<i64>,
    snapshot_started_us: Option<i64>,
    initial_snapshot: bool,
    snapshot_fact_deadline: Option<Instant>,
    ready: bool,
    read_only: bool,
    control_queue: VecDeque<(Class, ClientMsg, Instant)>,
}

impl<'a> Actor<'a> {
    fn new(config: &'a Config, session: TradeSession, read_only: bool) -> Self {
        Self {
            exchanges: &config.exchanges,
            namespace: &config.namespace,
            exchange_id: config.exchange_id,
            listing_seen: false,
            listing_deadline: Some(Instant::now() + CONTROL_TIMEOUT),
            account: config.account,
            venue: config.venue,
            session,
            contracts: Contracts::default(),
            orders: Orders::new(config.account),
            limits: Limits::default(),
            order_source: CqgOrderSource::new(&config.namespace, config.account),
            pending: HashMap::new(),
            released: HashMap::new(),
            session_id: Uuid::new_v4().simple().to_string(),
            next_id: EXCHANGE_INFO_ID,
            live_requests: HashMap::new(),
            submitted: HashSet::new(),
            queries: HashMap::new(),
            metadata_subscriptions: HashMap::new(),
            delayed: VecDeque::new(),
            retry: HashMap::new(),
            chain_retries: HashMap::new(),
            lookup_retries: HashMap::new(),
            metadata_unavailable: HashSet::new(),
            reported_client_ids: HashSet::new(),
            public_ids: HashMap::new(),
            snapshot_us: None,
            snapshot_started_us: None,
            initial_snapshot: true,
            snapshot_fact_deadline: None,
            ready: false,
            read_only,
            control_queue: VecDeque::new(),
        }
    }

    fn id(&mut self) -> Result<u32> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .context("CQG request IDs exhausted")?;
        Ok(self.next_id)
    }

    fn recovery(&self, out: &mut impl Output, ready: Option<bool>) -> Result<()> {
        let account_id = self.account;
        let session = self.session_id.clone();
        let marker = match ready {
            Some(true) => Recovery::Ready {
                account_id,
                session,
                completed_us: get_timestamp_us(),
            },
            Some(false) => Recovery::Stale {
                account_id,
                session,
            },
            None => Recovery::Loading {
                account_id,
                session,
            },
        };
        out.fact(Event::CqgOrderRecovery, serde_json::to_vec(&marker)?)
    }

    async fn send(
        &mut self,
        socket: &mut Transport,
        class: Class,
        message: &ClientMsg,
    ) -> Result<()> {
        self.limits.written(class, Instant::now());
        socket.send(message).await?;
        Ok(())
    }

    fn delay(&self, class: Class, now: Instant) -> Option<Instant> {
        self.limits.retry_at(class, now).or_else(|| {
            let in_processing = self.queries.values().filter(|query| query.class == class);
            let count = in_processing.clone().count();
            (!self.limits.slot_available(class, count)).then(|| {
                in_processing
                    .map(|query| query.deadline)
                    .min()
                    .unwrap_or(now + Duration::from_secs(1))
            })
        })
    }

    async fn startup(&mut self, socket: &mut Transport) -> Result<()> {
        let now = Instant::now();
        self.limits.written(Class::Control, now); // Logon was already written.
        for (class, request) in [Class::Account, Class::Information]
            .into_iter()
            .zip(TradeSession::startup_requests())
        {
            self.control_queue.push_back((
                class,
                ClientMsg {
                    information_requests: vec![request],
                    ..Default::default()
                },
                now + CONTROL_TIMEOUT,
            ));
        }
        self.control_queue.push_back((
            Class::Information,
            ClientMsg {
                information_requests: vec![InformationRequest {
                    id: EXCHANGE_INFO_ID,
                    exchange_metadata_request: Some(ExchangeMetadataRequest {}),
                    ..Default::default()
                }],
                ..Default::default()
            },
            now + CONTROL_TIMEOUT,
        ));
        self.control(socket).await
    }

    async fn control(&mut self, socket: &mut Transport) -> Result<()> {
        while let Some((class, _, deadline)) = self.control_queue.front() {
            let now = Instant::now();
            if now >= *deadline {
                return Err(RestartRequired("control send quota timed out").into());
            }
            if self.delay(*class, now).is_some() {
                break;
            }
            if let Some((class, message, _)) = self.control_queue.pop_front() {
                let snapshot_start = (class == Class::TradeSubscription).then(get_timestamp_us);
                self.send(socket, class, &message).await?;
                if let Some(start) = snapshot_start {
                    self.session.subscription_written();
                    self.snapshot_started_us = Some(start);
                }
            }
        }
        Ok(())
    }

    async fn query_send(
        &mut self,
        socket: &mut Transport,
        mut request: InformationRequest,
        mut query: Query,
    ) -> Result<()> {
        request.id = self.id()?;
        let id = request.id;
        let class = query.class;
        query.deadline = Instant::now()
            + if class == Class::History {
                HISTORY_REPORT_INTERVAL
            } else {
                CONTROL_TIMEOUT
            };
        if class == Class::History {
            query.history = Some(InFlightHistory {
                request: request.clone(),
                busy_attempts: 0,
                resend: false,
            });
        }
        self.queries.insert(id, query);
        self.send(
            socket,
            class,
            &ClientMsg {
                information_requests: vec![request],
                ..Default::default()
            },
        )
        .await
    }

    fn has_query(&self, purpose: &Purpose) -> bool {
        self.queries.values().any(|query| &query.purpose == purpose)
    }

    async fn load_metadata(&mut self, socket: &mut Transport, purpose: Purpose) -> Result<()> {
        if self.has_query(&purpose)
            || matches!(&purpose, Purpose::Metadata(id) if self.metadata_subscriptions.values().any(|active| active == id))
            || self
                .lookup_retries
                .get(&purpose)
                .is_some_and(|retry| Instant::now() < retry.at)
        {
            return Ok(());
        }
        let (request, class) = match &purpose {
            Purpose::Metadata(id) => (metadata_request(*id, true), Class::Contract),
            Purpose::Resolve(key) => (
                InformationRequest {
                    symbol_resolution_request: Some(SymbolResolutionRequest {
                        symbol: Some(key.symbol().into()),
                        preferred_types: Some("F".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Class::Resolve,
            ),
            Purpose::Entitlement(id) => (
                InformationRequest {
                    order_entitlement_request: Some(OrderEntitlementRequest {
                        contract_id: *id,
                        account_id: self.account,
                    }),
                    ..Default::default()
                },
                Class::Entitlement,
            ),
            _ => return Ok(()),
        };
        if self.delay(class, Instant::now()).is_none() {
            self.query_send(socket, request, Query::new(purpose, class))
                .await?;
        }
        Ok(())
    }

    fn lookup_failed(&mut self, purpose: &Purpose, status: Option<u32>) {
        let at = bump(&mut self.lookup_retries, purpose, Instant::now());
        if let Purpose::Metadata(id) = purpose {
            if status == Some(104) && !self.contracts.observed.contains_key(id) {
                self.metadata_unavailable.insert(*id);
            }
        }
        log::warn!(
            "CQG contract lookup incomplete purpose={purpose:?} status={status:?} retry_at={}",
            to_utc(Instant::now(), at)
        );
    }

    fn fact_ids(&self, status: &NativeStatus) -> Vec<u32> {
        let mut ids = Vec::new();
        if let Some(id) = status
            .order
            .as_ref()
            .map(|order| order.contract_id)
            .or_else(|| {
                self.orders
                    .chains
                    .get(&status.chain_order_id)
                    .and_then(|chain| chain.order.as_ref().map(|order| order.contract_id))
            })
        {
            ids.push(id);
        }
        ids.extend(
            status
                .transaction_statuses
                .iter()
                .flat_map(|tx| tx.trades.iter().map(|trade| trade.contract_id)),
        );
        ids
    }

    fn chain_contract(&self, chain: &orders::Chain) -> Option<&ContractKey> {
        self.contracts.ids.key(chain.order.as_ref()?.contract_id)
    }

    fn missing_order_attributes(&self, status: &NativeStatus) -> bool {
        status.order.is_none()
            && self
                .orders
                .chains
                .get(&status.chain_order_id)
                .is_none_or(|chain| chain.order.is_none())
    }

    fn ingest(
        &mut self,
        status: NativeStatus,
        subscription: bool,
        out: &mut impl Output,
    ) -> Result<()> {
        if status.account_id != self.account {
            return Ok(());
        }
        if let Some(order) = &status.order {
            self.reported_client_ids.insert(order.cl_order_id.clone());
        }
        for tx in &status.transaction_statuses {
            self.reported_client_ids.insert(tx.cl_order_id.clone());
            self.reported_client_ids
                .extend(tx.orig_cl_order_id.iter().cloned());
        }
        let ids = self.fact_ids(&status);
        if ids
            .iter()
            .any(|id| !self.contracts.observed.contains_key(id))
            || self.missing_order_attributes(&status)
        {
            ensure!(
                self.delayed.len() < MAX_DEFERRED_FACTS,
                "CQG pending metadata fact buffer exhausted"
            );
            self.delayed.push_back((status, subscription));
            return Ok(());
        }
        self.merge(status, subscription, out)
    }

    fn merge(
        &mut self,
        status: NativeStatus,
        subscription: bool,
        out: &mut impl Output,
    ) -> Result<()> {
        let chain_id = status.chain_order_id.clone();
        let native_order_id = status.order_id.clone();
        let result = self
            .orders
            .merge(status, subscription, |id| {
                self.contracts
                    .observed
                    .get(&id)?
                    .as_ref()
                    .map(|rules| rules.prices.scale())
            })
            .map_err(|_| RestartRequired("invalid order facts in reliable stream"))?;
        let chain = &self.orders.chains[&chain_id];
        let symbol = self.chain_contract(chain).map(ToString::to_string);
        let mut subject = self
            .pending
            .values()
            .filter(|pending| {
                symbol.as_deref() == Some(pending.symbol.as_str())
                    && (chain.matches_client(&pending.cl_id)
                        || pending.chain_id.as_deref() == Some(chain_id.as_str()))
            })
            .cloned()
            .collect::<Vec<_>>();
        for pending in &mut subject {
            if !pending.seen && chain.matches_client(&pending.cl_id) {
                pending.seen = true;
                pending.order_id = Some(native_order_id.clone());
                pending.chain_id = Some(chain_id.clone());
                if let Some(current) = self.pending.get_mut(&pending.cl_id) {
                    *current = pending.clone();
                }
            }
        }
        let client_id = chain
            .original_cl_id
            .as_deref()
            .and_then(|id| cqg_client_order_id_from_cl_order_id(&self.order_source, id))
            .or_else(|| {
                let mut candidates = chain
                    .client_ids()
                    .filter_map(|id| cqg_client_order_id_from_cl_order_id(&self.order_source, id));
                let id = candidates.next()?;
                candidates.all(|other| other == id).then_some(id)
            })
            .unwrap_or(0);
        let public_id = public_order_id(self.namespace, self.account, self.venue, &chain_id);
        ensure!(
            self.public_ids
                .entry(public_id)
                .or_insert_with(|| chain_id.clone())
                == &chain_id,
            "CQG stable public order ID collision"
        );
        let identity = |contract: &ContractKey| Identity {
            account_id: self.account,
            venue: contract.venue(),
            symbol: contract.symbol().into(),
            public_order_id: public_id,
            client_order_id: client_id,
            chain_order_id: chain_id.clone(),
            order_id: chain
                .active
                .as_ref()
                .map_or_else(|| native_order_id.clone(), |active| active.order_id.clone()),
            original_cl_id: chain.original_cl_id.clone(),
        };
        let received_us = get_timestamp_us();
        for change in result.fills {
            let fill = change.fill;
            let Some(Some(rules)) = self.contracts.observed.get(&fill.trade.contract_id) else {
                continue;
            };
            ensure!(
                fill.qty <= MAX_EXACT_QTY && change.cumulative <= MAX_EXACT_QTY,
                "CQG fill exceeds exact quantity range"
            );
            let reversing = change.reversal.is_some();
            let delta = if reversing {
                -(fill.qty as i64)
            } else {
                fill.qty as i64
            };
            let identity = identity(&rules.key);
            let trans_id = change.reversal.unwrap_or(fill.trans_id);
            let reversal_trans_id = change.reversal.map(|_| fill.trans_id);
            let fact_id =
                trade_fact_id(&identity, &fill.trade.trade_id, trans_id, reversal_trans_id);
            let mut native = native_details(&change.evidence.order, Some(&change.evidence));
            native.price = Some(native_price(rules, fill.trade.scaled_price)?);
            native.quantity = native_quantity(fill.trade.qty.as_ref());
            native.leg_execution_id = fill.trade.leg_execution_id;
            native.trade_match_id = fill.trade.trade_match_id.or(native.trade_match_id);
            native.trade_date = Some(fill.trade.trade_date);
            native.statement_date = Some(fill.trade.statement_date);
            native.position_effect = fill.trade.open_close_effect.or(native.position_effect);
            native.ref_trade_id = change.ref_trade_id;
            let fact = TradeFact {
                identity,
                received_us,
                event_us: change.event_us,
                trade_us: session::timestamp_us(&fill.trade.trade_utc_timestamp)?,
                trade_id: fill.trade.trade_id,
                fact_id,
                trans_id,
                reversal_trans_id,
                side: cqg_side(fill.trade.side)?,
                price: fill.trade.price_correct,
                native,
                delta,
                filled: change.cumulative,
                maker: fill.maker,
                commission: change.commission,
            };
            out.fact(Event::TradeUpdateLite, serde_json::to_vec(&fact)?)?;
        }
        if result.changed {
            Self::publish_chain_order(&self.contracts, out, chain, identity, received_us)?;
        }
        let late = chain
            .client_ids()
            .filter_map(|id| self.released.get(id))
            .filter(|pending| !pending.seen && symbol.as_deref() == Some(pending.symbol.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let needs_chain_query = chain.needs_query && symbol.is_some();
        let lifecycle = chain.lifecycle;
        let mut decisions = Vec::with_capacity(subject.len());
        for pending in subject {
            let action = result
                .actions
                .iter()
                .rev()
                .find(|action| action.cl_order_id == pending.cl_id);
            let resolved = action
                .and_then(|action| action_result(action, pending.cancel))
                .or_else(|| {
                    (chain.matches_client(&pending.cl_id) && !pending.cancel)
                        .then_some(lifecycle)
                        .flatten()
                        .and_then(|status| match status {
                            Lifecycle::Expired
                                if chain.raw_status == order_status::Status::Rejected as u32 =>
                            {
                                Some((422, 0))
                            }
                            Lifecycle::Partial
                            | Lifecycle::Filled
                            | Lifecycle::Canceled
                            | Lifecycle::Expired => Some((200, 0)),
                            Lifecycle::New
                                if chain.raw_status == order_status::Status::Working as u32 =>
                            {
                                Some((200, 0))
                            }
                            Lifecycle::New => None,
                        })
                });
            decisions.push((pending, resolved));
        }
        for (pending, resolved) in decisions {
            if let Some((status, code)) = resolved {
                self.finish_action(out, &pending, status, code)?;
            }
        }
        for pending in late {
            let fact = Recovery::LateEvidence {
                account_id: self.account,
                symbol: pending.symbol,
                cl_order_id: pending.cl_id.clone(),
                chain_order_id: chain_id.clone(),
            };
            log::warn!("CQG received order evidence after missing-order resolution cl_order_id={} chain_order_id={}",
                pending.cl_id, chain_id);
            if let Some(released) = self.released.get_mut(&pending.cl_id) {
                released.seen = true;
            }
            out.fact(Event::CqgOrderRecovery, serde_json::to_vec(&fact)?)?;
        }
        if needs_chain_query {
            self.chain_retries.entry(chain_id).or_insert(Retry {
                attempt: 0,
                at: Instant::now(),
            });
        } else {
            self.chain_retries.remove(&chain_id);
        }
        Ok(())
    }

    fn publish_chain_order(
        contracts: &Contracts,
        out: &mut impl Output,
        chain: &orders::Chain,
        identity: impl FnOnce(&ContractKey) -> Identity,
        received_us: i64,
    ) -> Result<()> {
        if let Some(order) = &chain.order {
            if let Some(Some(rules)) = contracts.observed.get(&order.contract_id) {
                if let Some(fact) =
                    project_order(identity(&rules.key), order, chain, rules, received_us)?
                {
                    out.fact(Event::OrderUpdate, serde_json::to_vec(&fact)?)?;
                }
            }
        }
        Ok(())
    }

    fn finish_action(
        &mut self,
        out: &mut impl Output,
        pending: &Pending,
        status: u16,
        code: i32,
    ) -> Result<()> {
        if matches!(pending.origin, Origin::Live { .. }) {
            send_trade_result(out, pending, status, code, None);
        }
        if pending.client_query_id.is_some() {
            let result = if code == CQG_CANCEL_NOT_EFFECTIVE {
                "cancel_not_effective"
            } else if status >= 400 {
                "rejected"
            } else {
                "found"
            };
            self.publish_recovery_result(out, pending, result, None)?;
        }
        self.forget_pending(&pending.cl_id);
        Ok(())
    }

    fn forget_pending(&mut self, cl_id: &str) {
        self.pending.remove(cl_id);
        self.live_requests.retain(|_, value| value != cl_id);
        self.retry.remove(cl_id);
    }

    fn publish_recovery_result(
        &self,
        out: &mut impl Output,
        pending: &Pending,
        result: &str,
        history_from_us: Option<i64>,
    ) -> Result<()> {
        let fact = Recovery::Resolved {
            account_id: self.account,
            symbol: pending.symbol.clone(),
            cl_order_id: pending.cl_id.clone(),
            client_order_id: pending.client_id,
            result: result.into(),
            snapshot_us: self.snapshot_us,
            session: self.session_id.clone(),
            history_from_us,
            history_through_current: history_from_us.is_some(),
        };
        out.fact(Event::CqgOrderRecovery, serde_json::to_vec(&fact)?)?;
        if let Some(client_query_id) = pending.client_query_id {
            send_query_result(
                out,
                QueryRequestType::CqgOrderStatus,
                client_query_id,
                200,
                json!({"result": result, "account_id": self.account, "client_order_id": pending.client_id,
                    "chain_order_id": pending.chain_id, "order_id": pending.order_id, "cl_order_id": pending.cl_id, "complete": true}),
            );
        }
        Ok(())
    }

    fn drain_delayed(&mut self, out: &mut impl Output) -> Result<()> {
        // Repeat when a full row supplies attributes for an earlier delta.
        loop {
            let before = self.delayed.len();
            for _ in 0..before {
                if let Some((status, subscription)) = self.delayed.pop_front() {
                    self.ingest(status, subscription, out)?;
                }
            }
            if self.delayed.len() == before {
                return Ok(());
            }
        }
    }

    async fn frame(
        &mut self,
        mut frame: ServerMsg,
        socket: &mut Transport,
        out: &mut impl Output,
        absence_grace: Option<Duration>,
    ) -> Result<()> {
        let was_ready = self.ready;
        let logged_off = frame.logged_off.take();
        let critical_notice = frame.user_messages.iter().any(|msg| {
            let code = msg.message_type;
            log::warn!(
                "CQG user message type={} source={}",
                code,
                msg.source.escape_debug()
            );
            code == cqg::proto::user_session_2::user_message::MessageType::CriticalError as u32
        });
        for join in &frame.concurrent_connection_join_results {
            log::info!(
                "CQG concurrent connection joined same_app={}",
                join.is_same_app_type
            );
        }
        let now = Instant::now();
        for report in &frame.information_reports {
            if report.id == LIMITS_ID && matches!(report.status_code, 0 | 1 | 3) {
                if let Some(limits) = &report.api_limit_report {
                    self.limits.apply(limits);
                }
            }
        }
        for control in self.session.control(&frame, now, get_timestamp_us())? {
            if control.pong.is_some() {
                self.control_queue
                    .push_front((Class::Pong, control, now + CONTROL_TIMEOUT));
            } else {
                self.control_queue.push_back((
                    Class::TradeSubscription,
                    control,
                    now + CONTROL_TIMEOUT,
                ));
            }
        }
        if self
            .control_queue
            .front()
            .is_some_and(|(class, _, _)| *class == Class::Pong)
            && self.delay(Class::Pong, now).is_none()
        {
            if let Some((class, pong, _)) = self.control_queue.pop_front() {
                self.send(socket, class, &pong).await?;
            }
        }
        if self.session.accepts_updates() {
            // Metadata can appear on any order in the message, including a later row.
            let scoped =
                |status: &&NativeStatus| status.subscription_ids.contains(&SUBSCRIPTION_ID);
            for status in frame.order_statuses.iter().filter(scoped) {
                if status.account_id != self.account {
                    return Err(
                        RestartRequired("ORDERS snapshot or update account mismatch").into(),
                    );
                }
                for metadata in &status.contract_metadata {
                    self.contracts.bind(metadata, self.exchanges)?;
                }
            }
            for status in frame
                .order_statuses
                .drain(..)
                .filter(|status| status.subscription_ids.contains(&SUBSCRIPTION_ID))
            {
                self.ingest(status, true, out)?;
            }
        }
        let absence_grace = absence_grace.filter(|_| logged_off.is_none() && !critical_notice);
        for report in frame.information_reports.drain(..) {
            self.report(report, out, absence_grace)?;
        }
        self.drain_delayed(out)?;
        for reject in frame.order_request_rejects.drain(..) {
            if let Some(pending) = self
                .live_requests
                .get(&reject.request_id)
                .and_then(|id| self.pending.get(id))
                .cloned()
            {
                self.finish_action(out, &pending, 422, reject.reject_code as i32)?;
            }
        }
        if let Some(notice) = logged_off {
            log::warn!(
                "CQG logged off reason={} forced_reason={:?}",
                notice.logoff_reason,
                notice.forced_logoff_reason
            );
            return Err(RestartRequired("logged off by server").into());
        }
        if critical_notice {
            return Err(RestartRequired("critical server notice invalidated order facts").into());
        }
        self.session.finish_frame(&frame);
        self.refresh_ready(out, was_ready, now)?;
        self.control(socket).await
    }

    fn refresh_ready(
        &mut self,
        out: &mut impl Output,
        was_ready: bool,
        now: Instant,
    ) -> Result<()> {
        let scope_ready = self.session.ready() && self.listing_deadline.is_none();
        let unresolved = self.initial_snapshot
            && self.delayed.iter().any(|(status, _)| {
                let ids = self.fact_ids(status);
                ids.is_empty()
                    || (self.missing_order_attributes(status)
                        && ids.iter().any(|id| !self.metadata_unavailable.contains(id)))
                    || ids.iter().any(|id| {
                        !self.contracts.observed.contains_key(id)
                            && !self.metadata_unavailable.contains(id)
                    })
            });
        let timed_out = scope_ready
            && unresolved
            && now
                >= *self
                    .snapshot_fact_deadline
                    .get_or_insert(now + CONTROL_TIMEOUT);
        if timed_out {
            log::warn!("CQG ORDERS snapshot has unresolved contracts; continuing reconciliation");
        }
        self.ready = scope_ready && (!unresolved || timed_out);
        if self.ready {
            if self.initial_snapshot {
                self.snapshot_us = Some(get_timestamp_us());
                self.initial_snapshot = false;
                self.snapshot_fact_deadline = None;
            }
            if !was_ready {
                self.recovery(out, Some(true))?;
            }
        } else if was_ready {
            self.snapshot_us = None;
            self.snapshot_started_us = None;
            self.recovery(out, Some(false))?;
        }
        Ok(())
    }

    fn report(
        &mut self,
        report: InformationReport,
        out: &mut impl Output,
        absence_grace: Option<Duration>,
    ) -> Result<()> {
        let id = report.id;
        if id == EXCHANGE_INFO_ID {
            ensure!(
                report.status_code == 0,
                "CQG exchange metadata request failed ({})",
                report.status_code
            );
            let listing = report
                .exchange_metadata_report
                .as_ref()
                .context("missing CQG ExchangeMetadataReport")?;
            for exchange in listing
                .exchange_metadata
                .iter()
                .filter(|entry| entry.exchange_id == Some(self.exchange_id))
            {
                ensure!(
                    self.exchanges.validate_exchange_metadata(exchange)? == self.venue,
                    "CQG exchange metadata disagrees with EXEC_VENUE"
                );
                self.listing_seen = true;
            }
            if report.is_report_complete() {
                ensure!(self.listing_seen, "configured CQG listing venue is absent");
                self.listing_deadline = None;
            }
            return Ok(());
        }
        let Some(mut query) = self.queries.remove(&id) else {
            if let Some(&contract_id) = self.metadata_subscriptions.get(&id) {
                self.metadata_report(contract_id, &report)?;
                match InfoStatus::try_from(report.status_code as i32) {
                    Ok(InfoStatus::Subscribed) if report.is_report_complete() => {
                        if self.contracts.observed.contains_key(&contract_id) {
                            self.contracts.subscribed.insert(contract_id);
                        }
                    }
                    Ok(InfoStatus::Subscribed | InfoStatus::Disconnected) => {
                        self.contracts.subscribed.remove(&contract_id);
                    }
                    Ok(InfoStatus::Update) => {}
                    _ => {
                        self.contracts.subscribed.remove(&contract_id);
                        self.metadata_subscriptions.remove(&id);
                        self.lookup_failed(
                            &Purpose::Metadata(contract_id),
                            Some(report.status_code),
                        );
                    }
                }
            }
            return Ok(());
        };
        match &query.purpose {
            Purpose::Entitlement(contract_id) => {
                if report.status_code != 0 {
                    self.lookup_failed(&query.purpose, Some(report.status_code));
                } else {
                    if let Some(entitlements) = &report.order_entitlement_report {
                        query.entitlement = Some(
                            query.entitlement.unwrap_or(false)
                                || cqg_precheck::permits_fak(entitlements),
                        );
                    }
                    if !report.is_report_complete() {
                        self.queries.insert(id, query);
                    } else if let Some(allowed) = query.entitlement {
                        self.contracts.allowed.insert(*contract_id, allowed);
                        self.lookup_retries.remove(&query.purpose);
                    } else {
                        self.lookup_failed(&query.purpose, None);
                    }
                }
            }
            Purpose::Metadata(contract_id) => {
                let contract_id = *contract_id;
                query.lookup_data |= self.metadata_report(contract_id, &report)?;
                let status = InfoStatus::try_from(report.status_code as i32);
                if status == Ok(InfoStatus::Disconnected) {
                    self.metadata_subscriptions.insert(id, contract_id);
                    self.contracts.subscribed.remove(&contract_id);
                } else if matches!(status, Ok(InfoStatus::Success | InfoStatus::Subscribed))
                    && !report.is_report_complete()
                {
                    self.queries.insert(id, query);
                } else if status == Ok(InfoStatus::Subscribed) && query.lookup_data {
                    self.lookup_retries.remove(&query.purpose);
                    self.metadata_subscriptions.insert(id, contract_id);
                    self.contracts.subscribed.insert(contract_id);
                } else {
                    // A one-off report can price historical facts but cannot authorize trading.
                    self.lookup_failed(&query.purpose, Some(report.status_code));
                }
            }
            Purpose::Resolve(key) => {
                if let Some(resolved) = &report.symbol_resolution_report {
                    let metadata = &resolved.contract_metadata;
                    if report.status_code == InfoStatus::Success as u32
                        && !resolved.deleted()
                        && metadata.contract_symbol.as_deref() == Some(key.symbol())
                        && metadata
                            .exchange_id
                            .and_then(|id| self.exchanges.venue_for_id(id).ok())
                            == Some(key.venue())
                    {
                        self.contracts.bind(metadata, self.exchanges)?;
                        query.lookup_data |=
                            self.contracts.ids.contract_id(key) == Some(metadata.contract_id);
                    }
                }
                if report.status_code == InfoStatus::Success as u32 && !report.is_report_complete()
                {
                    self.queries.insert(id, query);
                } else if report.status_code == InfoStatus::Success as u32 && query.lookup_data {
                    self.lookup_retries.remove(&query.purpose);
                } else {
                    self.lookup_failed(&query.purpose, Some(report.status_code));
                }
            }
            _ => {
                let history = query.class == Class::History;
                if let Some(history) = query.history.as_mut() {
                    if report.status_code == 107 {
                        let delay = cqg_query::retry_delay(history.busy_attempts);
                        history.busy_attempts = history.busy_attempts.saturating_add(1);
                        history.resend = true;
                        query.deadline = Instant::now() + delay;
                        self.queries.insert(id, query);
                        return Ok(());
                    }
                    history.resend = false;
                    query.deadline = Instant::now() + HISTORY_REPORT_INTERVAL;
                }
                query.evidence.add(report, self.account, history);
                if query.evidence.statuses.len() > MAX_DEFERRED_FACTS {
                    query.evidence.full = false;
                    query.evidence.complete = true;
                }
                if query.evidence.complete {
                    self.finish_query(query, out, absence_grace)?;
                } else {
                    self.queries.insert(id, query);
                }
            }
        }
        Ok(())
    }

    fn metadata_report(&mut self, id: u32, report: &InformationReport) -> Result<bool> {
        if !matches!(
            InfoStatus::try_from(report.status_code as i32),
            Ok(InfoStatus::Success | InfoStatus::Subscribed | InfoStatus::Update)
        ) {
            return Ok(false);
        }
        let Some(metadata) = report
            .contract_metadata_report
            .as_ref()
            .and_then(|r| r.contract_metadata.as_ref())
        else {
            return Ok(false);
        };
        ensure!(metadata.contract_id == id, "CQG metadata ID mismatch");
        self.contracts.bind(metadata, self.exchanges)?;
        let found = self.contracts.observed.contains_key(&id);
        if found {
            self.metadata_unavailable.remove(&id);
        }
        Ok(found)
    }

    fn finish_query(
        &mut self,
        mut query: Query,
        out: &mut impl Output,
        absence_grace: Option<Duration>,
    ) -> Result<()> {
        let mut chains = HashSet::new();
        let mut working = HashSet::new();
        for status in std::mem::take(&mut query.evidence.statuses) {
            let exact_order_id = match &query.purpose {
                Purpose::ExplicitStatus { order_id, .. } => Some(order_id.as_str()),
                Purpose::ReconcileChain(chain_id) if status.chain_order_id != *chain_id => {
                    query.evidence.full = false;
                    continue;
                }
                Purpose::ReconcileAction(cl_id) if query.class == Class::Status => {
                    self.pending.get(cl_id).and_then(|p| p.order_id.as_deref())
                }
                _ => None,
            };
            if query.class == Class::Status
                && !chains.is_empty()
                && !chains.contains(&status.chain_order_id)
            {
                query.evidence.full = false;
                continue;
            }
            if let Some(order_id) = exact_order_id {
                let expected_chain = match &query.purpose {
                    Purpose::ReconcileAction(cl_id) => self
                        .pending
                        .get(cl_id)
                        .and_then(|pending| pending.chain_id.as_deref()),
                    _ => None,
                }
                .or_else(|| {
                    self.orders.chains.iter().find_map(|(id, chain)| {
                        chain.matches_order(order_id).then_some(id.as_str())
                    })
                });
                if expected_chain.is_some_and(|id| id != status.chain_order_id) {
                    query.evidence.full = false;
                    continue;
                }
            }
            for metadata in &status.contract_metadata {
                self.contracts.bind(metadata, self.exchanges)?;
            }
            if let Purpose::ReconcileAction(cl_id) = &query.purpose {
                query.matched |= status
                    .order
                    .as_ref()
                    .is_some_and(|order| order.cl_order_id == *cl_id)
                    || status.transaction_statuses.iter().any(|tx| {
                        tx.cl_order_id == *cl_id || tx.orig_cl_order_id.as_deref() == Some(cl_id)
                    });
            }
            if status.status == order_status::Status::Working as u32 {
                working.insert(status.chain_order_id.clone());
            }
            chains.insert(status.chain_order_id.clone());
            self.ingest(status, false, out)?;
        }
        self.drain_delayed(out)?;
        let complete = query.evidence.complete && query.evidence.full;
        if let Some((kind, client)) = query.ipc {
            let found = chains
                .iter()
                .filter_map(|chain| self.orders.chains.get(chain))
                .filter_map(|chain| chain.order.as_ref())
                .filter_map(|order| self.contracts.ids.key(order.contract_id))
                .any(|key| match &query.purpose {
                    Purpose::ExplicitStatus { key: expected, .. } => key == expected,
                    _ => key.venue() == self.venue,
                });
            let outcome = if !complete {
                "reconciling"
            } else if found {
                "found"
            } else if query.class == Class::History {
                "complete"
            } else {
                "reconciling"
            };
            send_query_result(
                out,
                kind,
                client,
                if complete { 200 } else { 502 },
                json!({"result": outcome, "account_id": self.account, "chains": chains.len(), "complete": complete}),
            );
        }
        match query.purpose {
            Purpose::ReconcileAction(cl_id) => {
                let Some(pending) = self.pending.get(&cl_id).cloned() else {
                    return Ok(());
                };
                let same_contract = |chain: &orders::Chain| {
                    self.chain_contract(chain)
                        .is_some_and(|key| key.to_string() == pending.symbol)
                };
                let cancel_chain = pending
                    .chain_id
                    .as_ref()
                    .filter(|id| chains.contains(*id))
                    .and_then(|id| self.orders.chains.get(id).map(|chain| (id, chain)))
                    .filter(|(_, chain)| same_contract(chain));
                let status_chain = if complete
                    && query.class == Class::Status
                    && !pending.cancel
                    && pending.order_id.is_some()
                {
                    chains.iter().find_map(|id| {
                        self.orders
                            .chains
                            .get(id)
                            .filter(|chain| same_contract(chain))
                            .map(|chain| (id, chain))
                    })
                } else {
                    None
                };
                if let Some((chain_id, chain)) = status_chain {
                    let mut resolved = pending;
                    resolved.chain_id = Some(chain_id.clone());
                    resolved.order_id = chain
                        .query_order_id()
                        .map(str::to_owned)
                        .or(resolved.order_id);
                    let status = if chain.raw_status == order_status::Status::Rejected as u32 {
                        422
                    } else {
                        200
                    };
                    self.finish_action(out, &resolved, status, 0)?;
                } else if pending.cancel
                    && complete
                    && cancel_chain
                        .is_some_and(|(_, chain)| chain.lifecycle.is_some_and(Lifecycle::terminal))
                {
                    self.finish_action(out, &pending, 200, 0)?;
                } else if pending.cancel
                    && complete
                    && !pending.seen
                    && !query.matched
                    && cancel_chain.is_some_and(|(id, chain)| {
                        working.contains(id)
                            && chain.raw_status == order_status::Status::Working as u32
                            && !chain.action_in_flight
                            && !chain.matches_client(&cl_id)
                    })
                {
                    self.finish_action(out, &pending, 409, CQG_CANCEL_NOT_EFFECTIVE)?;
                } else if query.class == Class::History
                    && !query.matched
                    && self.ready
                    && self.session.ready()
                    && self.snapshot_us.is_some()
                    && !self.reported_client_ids.contains(&cl_id)
                    && !self.delayed.iter().any(|(status, subscription)| {
                        *subscription && self.missing_order_attributes(status)
                    })
                    && cqg_query::proves_absence(
                        &pending,
                        self.snapshot_started_us,
                        &query.evidence,
                        absence_grace,
                    )
                {
                    self.publish_recovery_result(out, &pending, "not_received", query.from_us)?;
                    log::info!("CQG not_received account={} cl_order_id={} session={} history_from_us={:?}",
                        self.account, cl_id, self.session_id, query.from_us);
                    self.forget_pending(&cl_id);
                    self.released.insert(cl_id, pending);
                } else {
                    self.defer_action(&pending, out)?;
                }
            }
            Purpose::ReconcileChain(chain_id) => {
                let unresolved_attributes = self.delayed.iter().any(|(status, _)| {
                    status.chain_order_id == chain_id && self.missing_order_attributes(status)
                });
                let chain = self.orders.chains.get(&chain_id);
                if unresolved_attributes || chain.is_some_and(|chain| chain.needs_query) {
                    let at = bump(&mut self.chain_retries, &chain_id, Instant::now());
                    if self.chain_retries[&chain_id].attempt == 3
                        && chain.is_some_and(orders::Chain::missing_fill_references)
                    {
                        self.warn_missing_fill(out, &chain_id, at)?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn defer_action(&mut self, pending: &Pending, out: &mut impl Output) -> Result<()> {
        let now = Instant::now();
        let at = bump(&mut self.retry, &pending.cl_id, now);
        let fact = Recovery::Reconciling {
            account_id: self.account,
            symbol: pending.symbol.clone(),
            cl_order_id: pending.cl_id.clone(),
            retry_at: to_utc(now, at),
        };
        out.fact(Event::CqgOrderRecovery, serde_json::to_vec(&fact)?)?;
        if let Some(id) = pending.client_query_id {
            send_query_result(
                out,
                QueryRequestType::CqgOrderStatus,
                id,
                202,
                json!({"result": "reconciling", "retry_at": to_utc(now, at), "complete": false}),
            );
        }
        log::warn!(
            "CQG order reconciling account={} contract={} cl_order_id={} retry_at={}",
            self.account,
            pending.symbol,
            pending.cl_id,
            to_utc(now, at)
        );
        Ok(())
    }

    fn warn_missing_fill(&self, out: &mut impl Output, chain_id: &str, at: Instant) -> Result<()> {
        let Some(chain) = self.orders.chains.get(chain_id) else {
            return Ok(());
        };
        let Some(key) = chain
            .order
            .as_ref()
            .and_then(|order| self.contracts.ids.key(order.contract_id))
        else {
            return Ok(());
        };
        log::warn!(
            "CQG unresolved fill revision account={} contract={key} chain_order_id={chain_id}",
            self.account
        );
        let fact = Recovery::Reconciling {
            account_id: self.account,
            symbol: key.to_string(),
            cl_order_id: chain.original_cl_id.as_deref().unwrap_or(chain_id).into(),
            retry_at: to_utc(Instant::now(), at),
        };
        out.fact(Event::CqgOrderRecovery, serde_json::to_vec(&fact)?)
    }

    async fn maintain(&mut self, socket: &mut Transport, out: &mut impl Output) -> Result<()> {
        let now = Instant::now();
        if self
            .listing_deadline
            .is_some_and(|deadline| now >= deadline)
        {
            return Err(RestartRequired("exchange metadata timed out").into());
        }
        self.refresh_ready(out, self.ready, now)?;
        if let Some(ping) = self.session.tick(now, get_timestamp_us())? {
            self.control_queue
                .push_back((Class::Control, ping, now + CONTROL_TIMEOUT));
        }
        self.control(socket).await?;
        let expired = self
            .queries
            .iter()
            .filter_map(|(&id, q)| (q.deadline <= now).then_some(id))
            .collect::<Vec<_>>();
        for id in expired {
            let Some(mut query) = self.queries.remove(&id) else {
                continue;
            };
            if let Some(history) = query.history.as_mut() {
                if history.resend {
                    if let Some(at) = self.limits.retry_at(Class::History, now) {
                        query.deadline = at;
                    } else {
                        let message = ClientMsg {
                            information_requests: vec![history.request.clone()],
                            ..Default::default()
                        };
                        history.resend = false;
                        query.deadline = now + HISTORY_REPORT_INTERVAL;
                        self.queries.insert(id, query);
                        self.send(socket, Class::History, &message).await?;
                        continue;
                    }
                } else {
                    // CQG provides a processing slot count, without a finish SLA.
                    // Keep the slot and correlation until a definitive report.
                    log::warn!("CQG HistoricalOrdersReport still processing request_id={id}");
                    query.deadline = now + HISTORY_REPORT_INTERVAL;
                    let waiter = query.ipc.or_else(|| match &query.purpose {
                        Purpose::ReconcileAction(cl_id) => self
                            .pending
                            .get(cl_id)
                            .and_then(|pending| pending.client_query_id)
                            .map(|id| (QueryRequestType::CqgOrderStatus, id)),
                        _ => None,
                    });
                    if let Some((kind, client_id)) = waiter {
                        send_query_result(
                            out,
                            kind,
                            client_id,
                            202,
                            json!({
                                "result": "reconciling", "complete": false, "retry_at": to_utc(now, query.deadline)
                            }),
                        );
                    }
                }
                self.queries.insert(id, query);
                continue;
            }
            match query.purpose {
                Purpose::Entitlement(_) | Purpose::Resolve(_) | Purpose::Metadata(_) => {
                    self.lookup_failed(&query.purpose, None);
                }
                _ => self.finish_query(query, out, None)?,
            }
        }
        let mut missing = HashSet::new();
        let mut unknown_chains = HashSet::new();
        for (status, _) in &self.delayed {
            let ids = self.fact_ids(status);
            let terminal = matches!(
                order_status::Status::try_from(status.status as i32).ok(),
                Some(
                    order_status::Status::Expired
                        | order_status::Status::Rejected
                        | order_status::Status::Cancelled
                        | order_status::Status::Filled
                        | order_status::Status::ApproveRejected
                )
            );
            if self.missing_order_attributes(status)
                && (!terminal
                    || ids.is_empty()
                    || !ids.iter().all(|id| self.metadata_unavailable.contains(id)))
            {
                unknown_chains.insert((status.chain_order_id.clone(), status.order_id.clone()));
            }
            // A terminal order on an obsolete contract does not consume the
            // recurring lookup budget once CQG has confirmed NOT_FOUND.
            missing.extend(ids.into_iter().filter(|id| {
                !(self.contracts.observed.contains_key(id)
                    || terminal && self.metadata_unavailable.contains(id))
            }));
        }
        for id in missing.into_iter().take(MAX_INGRESS) {
            self.load_metadata(socket, Purpose::Metadata(id)).await?;
        }
        for (chain, order_id) in unknown_chains.into_iter().take(MAX_INGRESS) {
            let purpose = Purpose::ReconcileChain(chain);
            let due = match &purpose {
                Purpose::ReconcileChain(chain_id) => self
                    .chain_retries
                    .get(chain_id)
                    .is_none_or(|retry| retry.at <= now),
                _ => false,
            };
            if due && !self.has_query(&purpose) && self.delay(Class::Status, now).is_none() {
                let request = cqg_query::status_request(order_id, self.account);
                self.query_send(socket, request, Query::new(purpose, Class::Status))
                    .await?;
            }
        }
        if !self.ready {
            return Ok(());
        }
        let pending = self
            .pending
            .values()
            .filter(|pending| {
                let expired = match pending.origin {
                    Origin::Live { sent_at, .. } => {
                        now.saturating_duration_since(sent_at) >= RESPONSE_TIMEOUT
                    }
                    Origin::Recovery => true,
                };
                expired
                    && self
                        .retry
                        .get(&pending.cl_id)
                        .is_none_or(|retry| retry.at <= now)
            })
            .take(MAX_INGRESS)
            .cloned()
            .collect::<Vec<_>>();
        for pending in pending {
            let purpose = Purpose::ReconcileAction(pending.cl_id.clone());
            if self.has_query(&purpose) {
                continue;
            }
            if matches!(
                pending.origin,
                Origin::Live {
                    unknown_reported: false,
                    ..
                }
            ) {
                send_trade_result(out, &pending, 504, ACTION_RESULT_UNKNOWN, None);
                if let Some(current) = self.pending.get_mut(&pending.cl_id) {
                    if let Origin::Live {
                        unknown_reported, ..
                    } = &mut current.origin
                    {
                        *unknown_reported = true;
                    }
                }
                self.defer_action(&pending, out)?;
                continue;
            }
            let (class, request, from_us) = if let Some(order_id) = pending.order_id.clone() {
                (
                    Class::Status,
                    cqg_query::status_request(order_id, self.account),
                    None,
                )
            } else {
                let from = (pending.sent_us.div_euclid(DAY_US) - HISTORY_DAYS_BEFORE_SEND) * DAY_US;
                if self.limits.history_days().is_some_and(|days| {
                    get_timestamp_us().div_euclid(DAY_US) - from.div_euclid(DAY_US)
                        > i64::from(days)
                }) {
                    self.defer_action(&pending, out)?;
                    continue;
                }
                (
                    Class::History,
                    cqg_query::history_request(
                        self.session.login.base_time,
                        from,
                        None,
                        self.account,
                    ),
                    Some(from),
                )
            };
            if self.delay(class, now).is_none() {
                let mut query = Query::new(purpose, class);
                query.from_us = from_us;
                self.query_send(socket, request, query).await?;
            }
        }
        let chains = self
            .chain_retries
            .iter()
            .filter_map(|(chain, retry)| (retry.at <= now).then_some(chain.clone()))
            .take(MAX_INGRESS)
            .collect::<Vec<_>>();
        for chain in chains {
            let purpose = Purpose::ReconcileChain(chain.clone());
            if self.has_query(&purpose) || self.delay(Class::Status, now).is_some() {
                continue;
            }
            if let Some(order_id) = self
                .orders
                .chains
                .get(&chain)
                .and_then(orders::Chain::query_order_id)
            {
                let request = cqg_query::status_request(order_id.into(), self.account);
                self.query_send(socket, request, Query::new(purpose, Class::Status))
                    .await?;
            }
        }
        Ok(())
    }

    async fn place(
        &mut self,
        request: TradeRequestMsg,
        socket: &mut Transport,
        out: &mut impl Output,
    ) -> Result<()> {
        let mut writing = false;
        let result = self.place_inner(&request, socket, out, &mut writing).await;
        if result.is_err() && !writing {
            not_sent_trade(out, &request);
        }
        result
    }

    async fn place_inner(
        &mut self,
        request: &TradeRequestMsg,
        socket: &mut Transport,
        out: &mut impl Output,
        writing: &mut bool,
    ) -> Result<()> {
        let new = request.req_type == TradeRequestType::CqgNewOrder;
        let cancel = request.req_type == TradeRequestType::CqgCancelOrder;
        let parsed = if new {
            serde_json::from_slice::<NewOrderParams>(request.params.as_slice())
                .ok()
                .map(Placement::New)
        } else if cancel {
            serde_json::from_slice::<CancelOrderParams>(request.params.as_slice())
                .ok()
                .map(Placement::Cancel)
        } else {
            None
        };
        let Some(placement) = parsed else {
            return reject_trade(out, request, 400, None);
        };
        let (account, contract) = placement.scope();
        let Ok(key) = contract.parse::<ContractKey>() else {
            return reject_trade(out, request, 400, None);
        };
        if account != self.account
            || key.venue() != self.venue
            || request.client_order_id <= 0
            || self.read_only
        {
            return reject_trade(out, request, 403, None);
        }
        let cl_id = match &placement {
            Placement::New(_) => {
                cqg_cl_order_id_from_client_order_id(&self.order_source, request.client_order_id)
            }
            Placement::Cancel(params) => cqg_cancel_cl_order_id(
                &self.order_source,
                &params.chain_order_id,
                request.client_order_id,
                request.create_time,
            ),
        };
        let Some(cl_id) = cl_id else {
            return reject_trade(out, request, 400, None);
        };
        if self.submitted.contains(&cl_id) || self.reported_client_ids.contains(&cl_id) {
            // A replay cannot acquire a new venue identity after reconnect.
            trade_result(
                out,
                request.req_type,
                request.client_order_id,
                409,
                ACTION_RESULT_UNKNOWN,
                None,
            );
            return Ok(());
        }
        let now = Instant::now();
        let now_us = get_timestamp_us();
        if !self.ready {
            return reject_trade(out, request, 503, None);
        }
        let class = if new { Class::New } else { Class::Cancel };
        if let Some(at) = self.delay(class, now) {
            return reject_trade(out, request, 429, Some(to_utc(now, at)));
        }
        let symbol = key.to_string();
        if new {
            let missing = self.delayed.iter().any(|(status, _)| {
                let ids = self.fact_ids(status);
                ids.contains(&self.contracts.ids.contract_id(&key).unwrap_or(0))
            });
            let chain_uncertain = self.chain_retries.keys().any(|id| {
                self.orders.chains[id]
                    .order
                    .as_ref()
                    .and_then(|order| self.contracts.ids.key(order.contract_id))
                    == Some(&key)
            });
            let late_evidence = self.released.values().any(|p| p.seen && p.symbol == symbol);
            if missing
                || chain_uncertain
                || late_evidence
                || self
                    .pending
                    .values()
                    .any(|p| !p.cancel && p.symbol == symbol)
            {
                return reject_trade(out, request, 409, None);
            }
        }
        let id = self.id()?;
        let mut pending = Pending {
            symbol,
            cl_id: cl_id.clone(),
            client_id: request.client_order_id,
            sent_us: now_us,
            origin: Origin::Live {
                sent_at: now,
                unknown_reported: false,
            },
            client_query_id: None,
            order_id: None,
            chain_id: None,
            cancel,
            seen: false,
        };
        let mut action = OrderRequest {
            request_id: id,
            is_automated: Some(true),
            ..Default::default()
        };
        let mut valid_until = None;
        match placement {
            Placement::New(params) => {
                if params.valid_until_us <= now_us
                    || !params.limit_price.is_finite()
                    || params.qty == 0
                    || params.qty > MAX_EXACT_QTY
                {
                    return reject_trade(out, request, 400, None);
                }
                valid_until = Some(params.valid_until_us);
                let Some((contract_id, rules)) = self.contracts.rules(&key) else {
                    let purpose = Purpose::Resolve(key);
                    self.load_metadata(socket, purpose.clone()).await?;
                    return reject_trade(out, request, 503, None);
                };
                if !self.contracts.subscribed.contains(&contract_id) {
                    let purpose = Purpose::Metadata(contract_id);
                    self.load_metadata(socket, purpose.clone()).await?;
                    return reject_trade(out, request, 503, None);
                }
                if !self.contracts.eligible.contains(&contract_id) {
                    return reject_trade(out, request, 422, None);
                }
                match self.contracts.allowed.get(&contract_id) {
                    None => {
                        let purpose = Purpose::Entitlement(contract_id);
                        self.load_metadata(socket, purpose.clone()).await?;
                        return reject_trade(out, request, 503, None);
                    }
                    Some(false) => return reject_trade(out, request, 422, None),
                    Some(true) => {}
                }
                if params.reduce_only && !self.contracts.native_close.contains(&contract_id) {
                    return reject_trade(out, request, 422, None);
                }
                let qty = DecimalValue {
                    significand: params.qty as i64,
                    exponent: 0,
                };
                let Ok(price) = rules.prices.exact_tick(params.limit_price) else {
                    return reject_trade(out, request, 422, None);
                };
                if rules.validate_order_qty(qty).is_err() {
                    return reject_trade(out, request, 422, None);
                }
                action.new_order = Some(NewOrder {
                    order: Order {
                        account_id: self.account,
                        contract_id,
                        cl_order_id: cl_id.clone(),
                        when_utc_timestamp: Some(timestamp(now_us)),
                        order_type: order::OrderType::Lmt as u32,
                        duration: order::Duration::Fak as u32,
                        side: Some(params.side.to_u8() as u32),
                        scaled_limit_price: Some(price),
                        qty: Some(qty.to_proto()),
                        open_close_instruction: params
                            .reduce_only
                            .then_some(order::OpenCloseInstruction::Close as u32),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
            Placement::Cancel(params) => {
                let Some(chain) = self.orders.chains.get(&params.chain_order_id) else {
                    return reject_trade(out, request, 409, None);
                };
                if chain
                    .order
                    .as_ref()
                    .and_then(|order| self.contracts.ids.key(order.contract_id))
                    != Some(&key)
                {
                    return reject_trade(out, request, 403, None);
                }
                if chain.lifecycle.is_some_and(Lifecycle::terminal) {
                    return reject_trade(out, request, 409, None);
                }
                if chain.action_in_flight
                    || self
                        .pending
                        .values()
                        .any(|p| p.cancel && p.chain_id.as_ref() == Some(&params.chain_order_id))
                {
                    return reject_trade(out, request, 409, None);
                }
                let Some(active) = &chain.active else {
                    return reject_trade(out, request, 409, None);
                };
                if chain
                    .order
                    .as_ref()
                    .is_none_or(|order| order.cl_order_id != active.cl_order_id)
                    || chain.raw_status == order_status::Status::Disconnected as u32
                {
                    return reject_trade(out, request, 409, None);
                }
                pending.order_id = Some(active.order_id.clone());
                pending.chain_id = Some(params.chain_order_id);
                action.cancel_order = Some(CancelOrder {
                    order_id: active.order_id.clone(),
                    orig_cl_order_id: active.cl_order_id.clone(),
                    cl_order_id: cl_id.clone(),
                    account_id: self.account,
                    when_utc_timestamp: Some(timestamp(now_us)),
                    ..Default::default()
                });
            }
        }
        if valid_until.is_some_and(|until| get_timestamp_us() >= until) {
            return reject_trade(out, request, 400, None);
        }
        self.submitted.insert(cl_id.clone());
        self.live_requests.insert(id, cl_id.clone());
        let contract = pending.symbol.clone();
        self.pending.insert(cl_id, pending);
        *writing = true;
        log::debug!(
            "CQG dispatch request_id={} client_order_id={} contract={} class={:?}",
            id,
            request.client_order_id,
            contract,
            class
        );
        self.send(
            socket,
            class,
            &ClientMsg {
                order_requests: vec![action],
                ..Default::default()
            },
        )
        .await
    }

    fn accept_recovery(
        &mut self,
        params: UnconfirmedOrderParams,
        client_query_id: i64,
        out: &mut impl Output,
    ) -> Result<()> {
        let kind = QueryRequestType::CqgOrderStatus;
        let now_us = get_timestamp_us();
        let valid = params.account_id == self.account
            && params.sent_us > 0
            && params.sent_us <= now_us
            && params
                .contract
                .parse::<ContractKey>()
                .is_ok_and(|key| key.venue() == self.venue)
            && params.order_id.as_ref().is_none_or(|id| !id.is_empty());
        let cl_id = if let Some(cancel) = &params.cancel {
            cqg_cancel_cl_order_id(
                &self.order_source,
                &cancel.chain_order_id,
                params.client_order_id,
                cancel.created_us,
            )
        } else {
            cqg_cl_order_id_from_client_order_id(&self.order_source, params.client_order_id)
        };
        let Some(cl_id) = cl_id.filter(|_| valid) else {
            send_query_result(
                out,
                kind,
                client_query_id,
                400,
                json!({"result": "invalid_request"}),
            );
            return Ok(());
        };
        if !self.ready {
            send_query_result(
                out,
                kind,
                client_query_id,
                429,
                json!({"result": "not_sent", "retry_at": now_us + 1_000_000}),
            );
            return Ok(());
        }
        if let Some(current) = self.pending.get_mut(&cl_id) {
            if current.symbol != params.contract || current.cancel != params.cancel.is_some() {
                send_query_result(
                    out,
                    kind,
                    client_query_id,
                    409,
                    json!({"result": "identity_mismatch"}),
                );
            } else {
                if let Some(previous) = current
                    .client_query_id
                    .replace(client_query_id)
                    .filter(|&previous| previous != client_query_id)
                {
                    send_query_result(out, kind, previous, 202, json!({"result": "reconciling"}));
                }
                current.seen |= params.previously_received;
                if current.order_id.is_none() {
                    current.order_id = params.order_id;
                }
            }
            return Ok(());
        }
        let cancel_chain = params
            .cancel
            .as_ref()
            .map(|cancel| cancel.chain_order_id.as_str());
        let mut pending = Pending {
            symbol: params.contract,
            cl_id: cl_id.clone(),
            client_id: params.client_order_id,
            sent_us: params.sent_us,
            origin: Origin::Recovery,
            client_query_id: Some(client_query_id),
            order_id: params.order_id,
            chain_id: cancel_chain.map(str::to_owned),
            cancel: cancel_chain.is_some(),
            seen: params.previously_received || self.reported_client_ids.contains(&cl_id),
        };
        for (chain_id, chain) in &self.orders.chains {
            if cancel_chain != Some(chain_id.as_str()) && !chain.matches_client(&cl_id) {
                continue;
            }
            let stable_key = chain
                .order
                .as_ref()
                .and_then(|order| self.contracts.ids.key(order.contract_id));
            if stable_key.is_some_and(|key| key.to_string() != pending.symbol) {
                send_query_result(
                    out,
                    kind,
                    client_query_id,
                    409,
                    json!({"result": "identity_mismatch"}),
                );
                return Ok(());
            }
            pending.order_id = chain
                .query_order_id()
                .map(str::to_owned)
                .or(pending.order_id);
            pending.chain_id = Some(chain_id.clone());
            if !pending.cancel && stable_key.is_some() {
                if let Some(order_id) = pending.order_id.as_ref() {
                    Self::publish_chain_order(
                        &self.contracts,
                        out,
                        chain,
                        |key| Identity {
                            account_id: self.account,
                            venue: key.venue(),
                            symbol: key.symbol().into(),
                            public_order_id: public_order_id(
                                self.namespace,
                                self.account,
                                self.venue,
                                chain_id,
                            ),
                            client_order_id: pending.client_id,
                            chain_order_id: chain_id.clone(),
                            order_id: order_id.clone(),
                            original_cl_id: chain.original_cl_id.clone(),
                        },
                        now_us,
                    )?;
                }
                let result = if chain.raw_status == order_status::Status::Rejected as u32 {
                    "rejected"
                } else {
                    "found"
                };
                return self.publish_recovery_result(out, &pending, result, None);
            }
            if pending.cancel {
                if let Some(action) = chain.cancel_outcome(&cl_id) {
                    let result = if action { "found" } else { "rejected" };
                    return self.publish_recovery_result(out, &pending, result, None);
                }
            }
            break;
        }
        if pending.cancel && pending.order_id.is_none() {
            pending.order_id.clone_from(&pending.chain_id);
        }
        self.pending.insert(cl_id, pending);
        Ok(())
    }

    async fn explicit_query(
        &mut self,
        request: &QueryRequestMsg,
        socket: &mut Transport,
        out: &mut impl Output,
    ) -> Result<()> {
        let (kind, client) = (request.req_type, request.client_query_id);
        let invalid = |out: &mut _| {
            send_query_result(out, kind, client, 400, json!({"result": "invalid_request"}))
        };
        let (class, purpose, message) = match kind {
            QueryRequestType::CqgOrderStatus => {
                let params = match serde_json::from_slice::<StatusLookup>(&request.params) {
                    Ok(StatusLookup::Unconfirmed(params)) => {
                        return self.accept_recovery(params, client, out)
                    }
                    Ok(StatusLookup::Native(params)) => params,
                    Err(_) => {
                        invalid(out);
                        return Ok(());
                    }
                };
                let Ok(key) = params.contract.parse::<ContractKey>() else {
                    invalid(out);
                    return Ok(());
                };
                if params.account_id != self.account
                    || params.order_id.is_empty()
                    || key.venue() != self.venue
                {
                    invalid(out);
                    return Ok(());
                }
                let message = cqg_query::status_request(params.order_id.clone(), self.account);
                (
                    Class::Status,
                    Purpose::ExplicitStatus {
                        order_id: params.order_id,
                        key,
                    },
                    message,
                )
            }
            QueryRequestType::CqgHistoricalOrders => {
                let Ok(params) = serde_json::from_slice::<HistoryParams>(&request.params) else {
                    invalid(out);
                    return Ok(());
                };
                let today = get_timestamp_us().div_euclid(DAY_US) * DAY_US;
                let too_old = self.limits.history_days().is_some_and(|days| {
                    params.from_date_us
                        < today.saturating_sub(i64::from(days).saturating_mul(DAY_US))
                });
                if params.account_id != self.account
                    || params.from_date_us % DAY_US != 0
                    || too_old
                    || params.from_date_us > today + DAY_US
                    || params.to_date_us.is_some_and(|to| {
                        to % DAY_US != 0 || !(params.from_date_us..=today + DAY_US).contains(&to)
                    })
                {
                    invalid(out);
                    return Ok(());
                }
                let message = cqg_query::history_request(
                    self.session.login.base_time,
                    params.from_date_us,
                    params.to_date_us,
                    self.account,
                );
                (Class::History, Purpose::ExplicitHistory, message)
            }
            _ => {
                invalid(out);
                return Ok(());
            }
        };
        let now = Instant::now();
        let at = if self.ready {
            self.delay(class, now)
        } else {
            Some(now + Duration::from_secs(1))
        };
        if let Some(at) = at {
            send_query_result(
                out,
                kind,
                client,
                429,
                json!({"result": "not_sent", "retry_at": to_utc(now, at)}),
            );
            return Ok(());
        }
        let mut query = Query::new(purpose, class);
        query.ipc = Some((kind, client));
        self.query_send(socket, message, query).await
    }

    async fn process_batch(
        &mut self,
        socket: &mut Transport,
        out: &mut impl Output,
        placements: Vec<TradeRequestMsg>,
        queries: Vec<QueryRequestMsg>,
    ) -> Result<()> {
        let mut placements = VecDeque::from(priority_batch(placements));
        let mut queries = VecDeque::from(queries);
        let result = async {
            while placements
                .front()
                .is_some_and(|req| req.req_type == TradeRequestType::CqgCancelOrder)
            {
                if let Some(request) = placements.pop_front() {
                    self.place(request, socket, out).await?;
                }
            }
            self.maintain(socket, out).await?;
            while let Some(request) = queries.pop_front() {
                if let Err(err) = self.explicit_query(&request, socket, out).await {
                    let key = (request.req_type, request.client_query_id);
                    if !self.queries.values().any(|query| query.ipc == Some(key)) {
                        not_sent_query(out, &request);
                    }
                    return Err(err);
                }
            }
            while let Some(request) = placements.pop_front() {
                self.place(request, socket, out).await?;
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            for request in placements {
                not_sent_trade(out, &request);
            }
            for request in queries {
                not_sent_query(out, &request);
            }
        }
        result
    }

    fn unresolved(&self, out: &mut impl Output) {
        for pending in self.pending.values() {
            if matches!(
                pending.origin,
                Origin::Live {
                    unknown_reported: false,
                    ..
                }
            ) {
                send_trade_result(out, pending, 504, ACTION_RESULT_UNKNOWN, None);
            }
            if let Some(id) = pending.client_query_id {
                send_query_result(
                    out,
                    QueryRequestType::CqgOrderStatus,
                    id,
                    504,
                    json!({"result": "reconciling"}),
                );
            }
        }
        for query in self.queries.values() {
            if let Some((kind, id)) = query.ipc {
                send_query_result(out, kind, id, 504, json!({"result": "reconciling"}));
            }
        }
    }
}

impl Query {
    fn new(purpose: Purpose, class: Class) -> Self {
        Self {
            purpose,
            class,
            deadline: Instant::now(),
            ipc: None,
            evidence: Evidence::default(),
            matched: false,
            entitlement: None,
            lookup_data: false,
            history: None,
            from_us: None,
        }
    }
}

enum Placement {
    New(NewOrderParams),
    Cancel(CancelOrderParams),
}

impl Placement {
    fn scope(&self) -> (i32, &str) {
        match self {
            Self::New(params) => (params.account_id, &params.contract),
            Self::Cancel(params) => (params.account_id, &params.contract),
        }
    }
}

fn action_result(action: &Action, cancel: bool) -> Option<(u16, i32)> {
    match (cancel, action.code) {
        (false, Tx::AckPlace) | (true, Tx::AckCancel) => Some((200, 0)),
        (false, Tx::Rejected) | (true, Tx::RejectCancel) => {
            Some((422, action.reject_code.unwrap_or(0) as i32))
        }
        _ => None,
    }
}

fn bump<K: Eq + std::hash::Hash + Clone>(
    retries: &mut HashMap<K, Retry>,
    key: &K,
    now: Instant,
) -> Instant {
    let attempt = retries
        .get(key)
        .map_or(0, |retry| retry.attempt.saturating_add(1));
    let at = now + cqg_query::retry_delay(attempt);
    retries.insert(key.clone(), Retry { attempt, at });
    at
}

fn to_utc(now: Instant, at: Instant) -> i64 {
    get_timestamp_us().saturating_add(
        at.saturating_duration_since(now)
            .as_micros()
            .min(i64::MAX as u128) as i64,
    )
}

fn timestamp(us: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: us.div_euclid(1_000_000),
        nanos: (us.rem_euclid(1_000_000) as i32) * 1000,
    }
}

fn public_order_id(namespace: &str, account: i32, venue: TradingVenue, chain: &str) -> i64 {
    let digest = Sha256::new()
        .chain_update(b"mkt_signal/cqg/order")
        .chain_update((namespace.len() as u64).to_be_bytes())
        .chain_update(namespace)
        .chain_update(account.to_be_bytes())
        .chain_update([venue.to_u8()])
        .chain_update(chain)
        .finalize();
    let mut head = [0; 8];
    head.copy_from_slice(&digest[..8]);
    (i64::from_be_bytes(head) & i64::MAX).max(1)
}

fn cqg_side(side: u32) -> Result<Side> {
    u8::try_from(side)
        .ok()
        .and_then(Side::from_u8)
        .context("unknown CQG order side")
}

fn native_details(
    order: &orders::OrderEvidence,
    transaction: Option<&orders::TransactionEvidence>,
) -> NativeDetails {
    let mut native = NativeDetails {
        order_id: Some(order.order_id.clone()),
        exec_order_id: order.exec_order_id.clone(),
        order_status: Some(order.status),
        ..Default::default()
    };
    if let Some(tx) = transaction {
        native.orig_cl_order_id.clone_from(&tx.orig_cl_order_id);
        native.cl_order_id = Some(tx.cl_order_id.clone());
        native.transaction_status = Some(tx.status);
        native.trans_id = Some(tx.trans_id);
        native.ref_trans_id = tx.ref_trans_id;
        native.reject_code = tx.reject_code;
        native.trade_match_id.clone_from(&tx.trade_match_id);
        native.position_effect = tx.position_effect;
        native.transaction_fee.clone_from(&tx.commission);
    }
    native
}

fn native_price(rules: &cqg::contract::ContractRules, scaled: i64) -> Result<NativePrice> {
    let (scale_significand, scale_exponent) = rules.prices.scale().decimal_parts()?;
    Ok(NativePrice {
        scaled,
        scale_significand,
        scale_exponent,
    })
}

fn native_quantity(value: Option<&cqg::proto::cqg::Decimal>) -> Option<NativeQuantity> {
    let value = cqg::decimal::DecimalValue::from_optional(value)?;
    Some(NativeQuantity {
        significand: value.significand,
        exponent: value.exponent,
    })
}

fn project_order(
    identity: Identity,
    order: &Order,
    chain: &orders::Chain,
    rules: &cqg::contract::ContractRules,
    received_us: i64,
) -> Result<Option<OrderFact>> {
    let Some(lifecycle) = chain.lifecycle else {
        return Ok(None);
    };
    let status = match lifecycle {
        Lifecycle::New => OrderStatus::New,
        Lifecycle::Partial => OrderStatus::PartiallyFilled,
        Lifecycle::Filled => OrderStatus::Filled,
        Lifecycle::Canceled => OrderStatus::Canceled,
        Lifecycle::Expired => OrderStatus::Expired,
    };
    let tif = match order::Duration::try_from(order.duration as i32).ok() {
        Some(order::Duration::Fak) => TimeInForce::IOC,
        Some(order::Duration::Fok) => TimeInForce::FOK,
        Some(order::Duration::Day) => TimeInForce::DAY,
        Some(order::Duration::Gtc) => TimeInForce::GTC,
        _ => return Ok(None),
    };
    let order_type = match order::OrderType::try_from(order.order_type as i32).ok() {
        Some(order::OrderType::Lmt) => OrderType::Limit,
        Some(order::OrderType::Mkt) => OrderType::Market,
        Some(order::OrderType::Stl) => OrderType::StopLossLimit,
        Some(order::OrderType::Stp) => OrderType::StopLoss,
        _ => return Ok(None),
    };
    let qty = orders::quantity(order.qty.as_ref())?.context("CQG order missing quantity")?;
    ensure!(
        qty <= MAX_EXACT_QTY && chain.filled <= MAX_EXACT_QTY,
        "CQG order exceeds exact quantity range"
    );
    let scaled_price = order.scaled_limit_price.or(order.scaled_stop_price);
    let price = if let Some(price) = scaled_price {
        let (n, d) = rules.prices.scale().scaled_to_correct(price)?.ratio();
        n as f64 / d as f64
    } else {
        0.0
    };
    let execution = match (
        lifecycle,
        chain.amendment,
        order_status::Status::try_from(chain.raw_status as i32).ok(),
    ) {
        (Lifecycle::Canceled, _, _) => ExecutionType::Canceled,
        (Lifecycle::Expired, _, Some(order_status::Status::Rejected)) => ExecutionType::Rejected,
        (Lifecycle::Expired, _, _) => ExecutionType::Expired,
        (_, Some(true), _) => ExecutionType::Replaced,
        _ => ExecutionType::New,
    };
    let mut native = native_details(&chain.evidence, chain.transaction_evidence.as_ref());
    if native.cl_order_id.is_none() {
        native.cl_order_id = Some(order.cl_order_id.clone());
    }
    native.price = scaled_price
        .map(|scaled| native_price(rules, scaled))
        .transpose()?;
    native.quantity = native_quantity(order.qty.as_ref());
    native.position_effect = order.open_close_instruction;
    native
        .cumulative_fee
        .clone_from(&chain.evidence.cumulative_fee);
    Ok(Some(OrderFact {
        identity,
        event_us: chain.event_us,
        received_us,
        side: cqg_side(order.side.context("CQG order missing side")?)?,
        order_type,
        time_in_force: tif,
        post_only: order
            .exec_instructions
            .contains(&(order::ExecInstruction::Postonly as u32)),
        price,
        qty,
        filled: chain.filled,
        remaining: chain.remaining,
        status,
        execution,
        native_status: chain.raw_status,
        native,
        amendment: chain.amendment,
        reconciling: chain.needs_query,
    }))
}

fn send_query_result(
    out: &mut impl Output,
    kind: QueryRequestType,
    id: i64,
    status: u16,
    body: serde_json::Value,
) {
    out.query(QueryExecOutcome {
        req_type: kind,
        client_query_id: id,
        status,
        body: body.to_string().into(),
        exchange: Exchange::Cqg,
        ip_used_weight_1m: None,
        query_count_1m: None,
    });
}

fn send_trade_result(
    out: &mut impl Output,
    pending: &Pending,
    status: u16,
    code: i32,
    retry_at: Option<i64>,
) {
    let req_type = if pending.cancel {
        TradeRequestType::CqgCancelOrder
    } else {
        TradeRequestType::CqgNewOrder
    };
    trade_result(out, req_type, pending.client_id, status, code, retry_at);
}

fn not_sent_trade(out: &mut impl Output, request: &TradeRequestMsg) {
    trade_result(
        out,
        request.req_type,
        request.client_order_id,
        503,
        CQG_ACTION_NOT_SENT,
        None,
    );
}

fn not_sent_query(out: &mut impl Output, request: &QueryRequestMsg) {
    send_query_result(
        out,
        request.req_type,
        request.client_query_id,
        503,
        json!({"result": "not_sent"}),
    );
}

fn reject_trade(
    out: &mut impl Output,
    request: &TradeRequestMsg,
    status: u16,
    retry_at: Option<i64>,
) -> Result<()> {
    trade_result(
        out,
        request.req_type,
        request.client_order_id,
        status,
        CQG_ACTION_NOT_SENT,
        retry_at,
    );
    Ok(())
}

fn trade_result(
    out: &mut impl Output,
    req_type: TradeRequestType,
    id: i64,
    status: u16,
    code: i32,
    retry_at: Option<i64>,
) {
    out.trade(CqgTradeOutcome {
        req_type,
        client_id: id,
        status,
        code,
        retry_at_us: retry_at,
    });
}

async fn login(
    socket: &mut Transport,
    config: &Config,
    read_only: bool,
) -> Result<(TradeSession, ServerMsg)> {
    let frame = socket.logon(&config.logon).await?;
    let session = TradeSession::from_logon(
        &frame,
        config.account,
        Subscription::Orders { read_only },
        Instant::now(),
    )?;
    log::info!("CQG authenticated session: {:?}", session.login);
    Ok((session, frame))
}

pub fn restart_required(error: &anyhow::Error) -> bool {
    error.is::<RestartRequired>()
}

pub(crate) async fn run(
    venue: TradingVenue,
    read_only: bool,
    fast_poll: bool,
    shutdown: CancellationToken,
) -> Result<()> {
    let config = Config::from_env(venue)?;
    let absence_grace = cqg_precheck::absence_grace_from_env()?;
    let mut ipc = Ipc::open()?;
    let mut socket = Transport::connect(&config.url).await?;
    let (session, first) = login(&mut socket, &config, read_only).await?;
    let mut actor = Actor::new(&config, session, read_only);
    let result = run_loop(
        absence_grace,
        &mut actor,
        &mut socket,
        &mut ipc,
        first,
        fast_poll,
        shutdown,
    )
    .await;
    if result.is_err() {
        actor.unresolved(&mut ipc);
        actor.recovery(&mut ipc, Some(false))?;
    }
    result
}

fn priority_batch(mut placements: Vec<TradeRequestMsg>) -> Vec<TradeRequestMsg> {
    placements.sort_by_key(|req| {
        if req.req_type == TradeRequestType::CqgCancelOrder {
            Class::Cancel.priority()
        } else {
            Class::New.priority()
        }
    });
    placements
}

async fn run_loop(
    absence_grace: Option<Duration>,
    actor: &mut Actor<'_>,
    socket: &mut Transport,
    ipc: &mut Ipc,
    first: ServerMsg,
    fast_poll: bool,
    shutdown: CancellationToken,
) -> Result<()> {
    actor.recovery(ipc, None)?;
    actor.frame(first, socket, ipc, absence_grace).await?;
    actor.startup(socket).await?;
    let mut interval = tokio::time::interval(Duration::from_millis(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                actor.unresolved(ipc);
                actor.recovery(ipc, Some(false))?;
                let drain = tokio::time::timeout(Duration::from_secs(2), async {
                    actor.send(socket, Class::Control, &session::logoff()).await?;
                    loop {
                        let mut frame = socket.receive().await?;
                        let logged_off = frame.logged_off.take().is_some();
                        actor.frame(frame, socket, ipc, None).await?;
                        if logged_off { return Ok::<(), anyhow::Error>(()); }
                    }
                }).await;
                return match drain {
                    Ok(Err(err)) if !restart_required(&err) => Err(err),
                    _ => Ok(()),
                };
            }
            incoming = socket.receive() => {
                actor.frame(incoming?, socket, ipc, absence_grace).await?;
            }
            _ = async {
                if fast_poll { tokio::task::yield_now().await; } else { interval.tick().await; }
            } => {
                let mut placements = Vec::new();
                for _ in 0..MAX_INGRESS {
                    let Some(request) = recv_trade_req_from_ipc(&ipc.trades, fast_poll) else { break; };
                    placements.push(request);
                }
                let mut queries = Vec::new();
                for _ in 0..MAX_INGRESS {
                    let Some(request) = recv_query_req_from_ipc(&ipc.queries) else { break; };
                    queries.push(request);
                }
                actor.process_batch(socket, ipc, placements, queries).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests;
