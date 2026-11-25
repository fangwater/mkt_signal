use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

use account_common::pm_ipc::{
    PM_HISTORY_SIZE, PM_MAX_BYTES, PM_MAX_SUBSCRIBERS, PM_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use anyhow::{ensure, Context, Result};
use cqg::contract::ContractKey;
use iceoryx2::{
    port::{port_identifiers::UniquePublisherId, subscriber::Subscriber},
    prelude::*,
    service::{ipc, port_factory::publish_subscribe::PortFactory as PubSubFactory},
};
use mkt_parsers::msg::{
    basic_account_msg::{
        split_basic_account_event, BasicAccountEventType as Event, BasicAccountScope,
    },
    cqg_account_msg::{
        CqgAccountEvent, CqgAccountMsg, CqgAccountSummary, CqgPositionUpdate, CqgSummaryUpdate,
    },
};
use order_common::{
    cqg_client_order_id_from_cl_order_id,
    cqg_updates::{decode_fact_payload, Identity, OrderFact, Recovery, TradeFact},
    CqgOrderSource, OrderStatus, Side, TradingVenue,
};
use runtime_common::ipc_service_name::build_service_name;
use runtime_common::time_util::get_timestamp_us;

thread_local! {
    static CQG_ACCOUNT: RefCell<Option<CqgAccount>> = const { RefCell::new(None) };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CqgPosition {
    Unknown,
    Stale,
    Verified {
        net_contracts: i64,
        observed_us: i64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum CqgFunds {
    Unknown,
    Stale,
    Observed {
        summary: Option<CqgAccountSummary>,
        observed_us: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CqgOrdersReadiness {
    #[default]
    Unknown,
    Loading,
    Ready,
    Stale,
}

#[derive(Default)]
struct PositionBook {
    snapshot: Option<HashMap<String, (i64, i64)>>,
    live: Option<HashMap<String, (i64, i64)>>,
    missing_zero_at: Option<i64>,
    stale: bool,
    generation: u64,
}

impl PositionBook {
    fn invalidate(&mut self) {
        self.stale = true;
        self.snapshot = None;
        self.live = None;
        self.missing_zero_at = None;
    }

    fn get(&self, symbol: &str) -> CqgPosition {
        let Some(rows) = &self.live else {
            return if self.stale {
                CqgPosition::Stale
            } else {
                CqgPosition::Unknown
            };
        };
        let Some((net_contracts, observed_us)) = rows
            .get(symbol)
            .copied()
            .or(self.missing_zero_at.map(|time| (0, time)))
        else {
            return CqgPosition::Unknown;
        };
        CqgPosition::Verified {
            net_contracts,
            observed_us,
        }
    }
}

#[derive(Clone)]
pub(crate) struct KnownOrder {
    pub identity: Identity,
    pub status: OrderStatus,
    pub reconciling: bool,
    pub side: Side,
    pub potential_qty: u64,
    pub event_us: i64,
}

#[derive(Default)]
struct OrderBook {
    readiness: CqgOrdersReadiness,
    session: Option<String>,
    generation: u64,
    sequence: u64,
    continuous: bool,
    known: HashMap<i64, KnownOrder>,
    reserved: HashSet<i64>,
    recent_terminal: VecDeque<i64>,
    trade_ids: RecentTradeFacts,
}

const RECENT_TERMINAL_LIMIT: usize = 4096;
const DAY_US: i64 = 86_400_000_000;
// CQG's default history covers 30 days. Keep 32 UTC days, including the
// current day and margin around the clearing-day boundary.
const TRADE_FACT_DAYS: i64 = 32;
const MAX_RECENT_TRADE_FACTS: usize = 1_000_000;

#[derive(Default)]
struct RecentTradeFacts {
    by_day: BTreeMap<i64, HashSet<String>>,
    oldest_day: i64,
    len: usize,
}

impl RecentTradeFacts {
    fn admit(&mut self, id: &str, event_us: i64, now_us: i64) -> Result<bool> {
        ensure!(
            event_us > 0 && event_us <= now_us.saturating_add(DAY_US),
            "invalid CQG fact transaction time"
        );
        let cutoff = now_us.div_euclid(DAY_US) - (TRADE_FACT_DAYS - 1);
        if cutoff > self.oldest_day {
            let retained = self.by_day.split_off(&cutoff);
            self.len -= self.by_day.values().map(HashSet::len).sum::<usize>();
            self.by_day = retained;
            self.oldest_day = cutoff;
        }

        // Native transaction time is immutable across subscriptions and queries.
        // A revision uses the correcting transaction's time, even for an old fill.
        let day = event_us.div_euclid(DAY_US);
        if day < self.oldest_day || self.by_day.get(&day).is_some_and(|ids| ids.contains(id)) {
            return Ok(false);
        }
        ensure!(self.len < MAX_RECENT_TRADE_FACTS, "CQG trade dedup capacity exceeded, recover factual order stream from a complete snapshot");
        self.by_day.entry(day).or_default().insert(id.to_owned());
        self.len += 1;
        Ok(true)
    }
}

impl OrderBook {
    fn remember_terminal(&mut self, id: i64) {
        self.recent_terminal.retain(|old| *old != id);
        self.recent_terminal.push_back(id);
        if self.recent_terminal.len() > RECENT_TERMINAL_LIMIT {
            if let Some(old) = self.recent_terminal.pop_front() {
                if !self.reserved.contains(&old) {
                    self.known.remove(&old);
                }
            }
        }
    }

    fn lost_ipc(&mut self) {
        self.continuous = false;
        self.readiness = CqgOrdersReadiness::Stale;
    }
}

pub(crate) struct CqgAccount {
    pub id: i32,
    pub venue: TradingVenue,
    source: CqgOrderSource,
    position_epoch: Option<String>,
    position_sequence: u64,
    positions: PositionBook,
    funds: CqgFunds,
    orders: OrderBook,
    pub retries: HashMap<String, [i64; 2]>,
    pub query_retries: HashMap<i64, i64>,
    orphan_reconciliation: HashMap<i64, String>,
    pub cancel_attempts: HashMap<i64, (String, i64)>,
}

pub(crate) enum OrderInput {
    Lifecycle(OrderFact),
    Fill(TradeFact),
    Recovery(Recovery),
}

impl CqgAccount {
    pub(crate) fn initialize(venue: TradingVenue) -> Result<()> {
        let id = cqg::config::account_id_from_env()?;
        let namespace = std::env::var("IPC_NAMESPACE").context("missing IPC_NAMESPACE")?;
        ensure!(!namespace.trim().is_empty(), "empty IPC_NAMESPACE");
        CQG_ACCOUNT.with(|state| *state.borrow_mut() = Some(Self::new(id, venue, &namespace)));
        Ok(())
    }

    fn new(id: i32, venue: TradingVenue, namespace: &str) -> Self {
        Self {
            id,
            venue,
            source: CqgOrderSource::new(namespace, id),
            position_epoch: None,
            position_sequence: 0,
            positions: PositionBook::default(),
            funds: CqgFunds::Unknown,
            orders: OrderBook::default(),
            retries: HashMap::new(),
            query_retries: HashMap::new(),
            orphan_reconciliation: HashMap::new(),
            cancel_attempts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn install_test_account() {
        CQG_ACCOUNT.with(|state| {
            *state.borrow_mut() = Some(Self::new(9, TradingVenue::CmeFutures, "test-cqg"));
        });
    }

    #[cfg(test)]
    pub(crate) fn replay_test_order(
        event: Event,
        payload: &[u8],
        now: i64,
    ) -> Result<Option<OrderInput>> {
        Self::with_mut(|account| account.order_payload(event, payload, now))
            .context("CQG test account not installed")?
    }

    pub(crate) fn with<R>(f: impl FnOnce(&Self) -> R) -> Option<R> {
        CQG_ACCOUNT.with(|state| state.borrow().as_ref().map(f))
    }

    pub(crate) fn with_mut<R>(f: impl FnOnce(&mut Self) -> R) -> Option<R> {
        CQG_ACCOUNT.with(|state| state.borrow_mut().as_mut().map(f))
    }

    pub(crate) fn position(&self, symbol: &str) -> CqgPosition {
        self.positions.get(symbol)
    }

    pub(crate) fn funds(&self) -> CqgFunds {
        self.funds.clone()
    }

    pub(crate) fn funds_observation(&self) -> &CqgFunds {
        &self.funds
    }

    pub(crate) fn orders_readiness(&self) -> CqgOrdersReadiness {
        self.orders.readiness
    }

    pub(crate) fn observation_streams(
        &self,
    ) -> (viz_common::cqg_exec::Stream, viz_common::cqg_exec::Stream) {
        use viz_common::cqg_exec::{Stream, StreamState};
        let orders = Stream {
            state: match self.orders.readiness {
                CqgOrdersReadiness::Unknown => StreamState::Unknown,
                CqgOrdersReadiness::Loading => StreamState::Loading,
                CqgOrdersReadiness::Ready => StreamState::Ready,
                CqgOrdersReadiness::Stale => StreamState::Stale,
            },
            generation: self.orders.generation,
        };
        let positions = Stream {
            state: if self.positions.snapshot.is_some() {
                StreamState::Loading
            } else if self.positions.live.is_some() {
                StreamState::Ready
            } else if self.positions.stale {
                StreamState::Stale
            } else {
                StreamState::Unknown
            },
            generation: self.positions.generation,
        };
        (orders, positions)
    }

    pub(crate) fn missing_position_is_zero(&self) -> bool {
        self.positions.missing_zero_at.is_some()
    }

    pub(crate) fn known_order(&self, public_id: i64) -> Option<&KnownOrder> {
        self.orders.known.get(&public_id)
    }

    pub(crate) fn reserved_orders(&self) -> impl Iterator<Item = &KnownOrder> {
        self.orders
            .reserved
            .iter()
            .filter_map(|id| self.orders.known.get(id))
    }

    pub(crate) fn acknowledge_terminal_risk(&mut self, symbol: &str, baseline_us: i64) {
        let covered: Vec<_> = self
            .orders
            .reserved
            .iter()
            .copied()
            .filter(|id| {
                self.orders.known.get(id).is_some_and(|order| {
                    order.identity.symbol == symbol
                        && order.status.is_finished()
                        && order.event_us <= baseline_us
                })
            })
            .collect();
        for id in covered {
            self.orders.reserved.remove(&id);
            self.orders.remember_terminal(id);
        }
    }

    pub(crate) fn position_generation(&self) -> u64 {
        self.positions.generation
    }

    pub(crate) fn position_symbols(&self) -> impl Iterator<Item = &str> {
        self.positions
            .live
            .iter()
            .flat_map(|rows| rows.keys().map(String::as_str))
    }

    pub(crate) fn check_new_order_position(&self, symbol: &str, reduce_only: bool) -> Result<()> {
        ensure!(
            self.orders_readiness() == CqgOrdersReadiness::Ready,
            "CQG order facts are not ready"
        );
        if !reduce_only {
            ensure!(
                matches!(self.position(symbol), CqgPosition::Verified { .. }),
                "CQG {symbol} position is unavailable for risk expansion"
            );
            ensure!(
                !self.has_orphan_discrepancy(symbol),
                "CQG {symbol} orphan fills require reconciliation"
            );
        }
        Ok(())
    }

    pub(crate) fn set_orphan_discrepancy(client_id: i64, symbol: Option<&str>) {
        Self::with_mut(|account| match symbol {
            Some(symbol) => {
                account
                    .orphan_reconciliation
                    .insert(client_id, symbol.to_owned());
            }
            None => {
                account.orphan_reconciliation.remove(&client_id);
            }
        });
    }

    fn has_orphan_discrepancy(&self, symbol: &str) -> bool {
        self.orphan_reconciliation
            .values()
            .any(|pending| pending == symbol)
    }

    pub(crate) fn position_agrees(&self, symbol: &str, attributed_net: i64) -> bool {
        self.orders.readiness == CqgOrdersReadiness::Ready
            && !self.has_orphan_discrepancy(symbol)
            && matches!(self.position(symbol), CqgPosition::Verified { net_contracts, .. }
                if net_contracts == attributed_net)
            && !self
                .orders
                .known
                .values()
                .any(|order| order.identity.symbol == symbol && order.reconciling)
    }

    fn invalidate_positions_source(&mut self) {
        self.positions.invalidate();
        self.funds = CqgFunds::Stale;
    }

    fn contract(&self, contract: &str) -> Result<String> {
        let key = contract.parse::<ContractKey>()?;
        ensure!(
            key.venue() == self.venue,
            "CQG fact has the wrong listing venue"
        );
        Ok(key.symbol().to_owned())
    }

    pub(crate) fn local_client_id(&self, cl_id: &str) -> Option<i64> {
        cqg_client_order_id_from_cl_order_id(&self.source, cl_id)
    }

    pub(crate) fn cancel_cl_id(
        &self,
        chain: &str,
        client_id: i64,
        created_us: i64,
    ) -> Option<String> {
        order_common::cqg_cancel_cl_order_id(&self.source, chain, client_id, created_us)
    }

    fn account_message(&mut self, msg: CqgAccountMsg) -> Result<()> {
        ensure!(
            msg.account_id == self.id
                && msg.sequence > 0
                && !msg.epoch.is_empty()
                && msg.observed_us > 0,
            "CQG account event has invalid account, epoch, sequence or time"
        );
        // A PmForwarder owns one epoch. Only a new registered IPC origin
        // may replace it. Queued frames cannot reopen a retired origin.
        if let Some(epoch) = &self.position_epoch {
            if epoch != &msg.epoch {
                return Ok(());
            }
        } else {
            self.position_epoch = Some(msg.epoch);
        }
        if msg.sequence <= self.position_sequence {
            return Ok(());
        }
        if self.position_sequence.checked_add(1) != Some(msg.sequence) {
            self.invalidate_positions_source();
        }
        self.position_sequence = msg.sequence;
        let at = msg.observed_us;
        match msg.event {
            CqgAccountEvent::Positions(update) => match update {
                CqgPositionUpdate::Invalidated => self.positions.invalidate(),
                CqgPositionUpdate::SnapshotBegin { venue } => {
                    ensure!(
                        venue == self.venue.as_str(),
                        "CQG position snapshot venue mismatch"
                    );
                    self.positions.invalidate();
                    self.positions.snapshot = Some(HashMap::new());
                }
                CqgPositionUpdate::SnapshotRow {
                    contract,
                    net_contracts,
                } => {
                    let symbol = self.contract(&contract)?;
                    if let Some(rows) = &mut self.positions.snapshot {
                        ensure!(
                            rows.insert(symbol, (net_contracts, at)).is_none(),
                            "duplicate CQG position snapshot row"
                        );
                    }
                }
                CqgPositionUpdate::SnapshotComplete { missing_is_zero } => {
                    if let Some(rows) = self.positions.snapshot.take() {
                        self.positions.live = Some(rows);
                        self.positions.missing_zero_at = missing_is_zero.then_some(at);
                        self.positions.stale = false;
                        self.positions.generation = self.positions.generation.saturating_add(1);
                    }
                }
                CqgPositionUpdate::Delta {
                    contract,
                    net_contracts,
                } => {
                    let symbol = self.contract(&contract)?;
                    ensure!(
                        self.positions.snapshot.is_none(),
                        "CQG delta inside position snapshot"
                    );
                    if let Some(rows) = &mut self.positions.live {
                        rows.insert(symbol, (net_contracts, at));
                    }
                }
            },
            CqgAccountEvent::AccountSummary(update) => match update {
                CqgSummaryUpdate::Invalidated => self.funds = CqgFunds::Stale,
                CqgSummaryUpdate::Snapshot { summary } => {
                    self.funds = CqgFunds::Observed {
                        summary,
                        observed_us: at,
                    };
                }
                CqgSummaryUpdate::Deleted => {
                    self.funds = CqgFunds::Observed {
                        summary: None,
                        observed_us: at,
                    };
                }
                CqgSummaryUpdate::Delta { summary } => {
                    if matches!(self.funds, CqgFunds::Observed { .. }) {
                        self.funds = CqgFunds::Observed {
                            summary: Some(summary),
                            observed_us: at,
                        };
                    }
                }
            },
        }
        Ok(())
    }

    fn bind_identity(&self, identity: &mut Identity) -> Result<()> {
        ensure!(
            identity.account_id == self.id
                && identity.venue == self.venue
                && identity.public_order_id > 0
                && !identity.chain_order_id.is_empty()
                && !identity.order_id.is_empty(),
            "CQG order fact has invalid identity"
        );
        ContractKey::new(identity.venue, &identity.symbol)?;
        if let Some(old) = self.orders.known.get(&identity.public_order_id) {
            ensure!(
                (
                    old.identity.chain_order_id.as_str(),
                    old.identity.symbol.as_str()
                ) == (identity.chain_order_id.as_str(), identity.symbol.as_str()),
                "CQG public order ID collision"
            );
        }
        // The publisher also verifies linked transaction cl IDs. An explicit
        // deployment-scoped cl ID, when present, must agree with its projection.
        if let Some(decoded) = identity
            .original_cl_id
            .as_deref()
            .and_then(|cl| self.local_client_id(cl))
        {
            ensure!(
                identity.client_order_id == 0 || identity.client_order_id == decoded,
                "CQG client ID and cl ID disagree"
            );
            identity.client_order_id = decoded;
        }
        ensure!(identity.client_order_id >= 0, "invalid CQG client order ID");
        Ok(())
    }

    fn order_payload(
        &mut self,
        kind: Event,
        bytes: &[u8],
        now_us: i64,
    ) -> Result<Option<OrderInput>> {
        let (sequence, body) = decode_fact_payload(bytes)
            .context("unsupported CQG order fact magic/version or sequence")?;
        self.order_message(kind, sequence, body, now_us)
    }

    fn order_message(
        &mut self,
        kind: Event,
        sequence: u64,
        body: &[u8],
        now_us: i64,
    ) -> Result<Option<OrderInput>> {
        ensure!(sequence > 0, "invalid CQG fact sequence");
        if sequence <= self.orders.sequence {
            return Ok(None);
        }
        if self.orders.sequence.checked_add(1) != Some(sequence) {
            self.orders.lost_ipc();
        }
        self.orders.sequence = sequence;
        let input = match kind {
            Event::OrderUpdate => {
                let mut fact: OrderFact = serde_json::from_slice(body)?;
                self.bind_identity(&mut fact.identity)?;
                ensure!(
                    fact.qty <= 1 << 53 && fact.filled <= 1 << 53 && fact.price.is_finite(),
                    "invalid CQG order price or quantity"
                );
                let public_id = fact.identity.public_order_id;
                let potential_qty = if fact.reconciling {
                    fact.qty.max(fact.remaining.unwrap_or_default())
                } else if fact.status.is_finished() {
                    0
                } else {
                    fact.remaining.unwrap_or(fact.qty)
                };
                ensure!(potential_qty <= 1 << 53, "invalid CQG remaining quantity");
                if potential_qty != 0 || fact.reconciling {
                    self.orders.reserved.insert(public_id);
                } else {
                    self.orders.reserved.remove(&public_id);
                    if fact.status.is_finished() {
                        self.orders.remember_terminal(public_id);
                    }
                }
                self.orders.known.insert(
                    public_id,
                    KnownOrder {
                        identity: fact.identity.clone(),
                        status: fact.status,
                        reconciling: fact.reconciling,
                        side: fact.side,
                        potential_qty,
                        event_us: fact.event_us,
                    },
                );
                OrderInput::Lifecycle(fact)
            }
            Event::TradeUpdateLite => {
                let mut fact: TradeFact = serde_json::from_slice(body)?;
                self.bind_identity(&mut fact.identity)?;
                ensure!(
                    fact.delta != 0
                        && fact.delta.unsigned_abs() <= 1 << 53
                        && fact.filled <= 1 << 53
                        && fact.price.is_finite()
                        && (fact.delta < 0) == fact.reversal_trans_id.is_some()
                        && fact.fact_id
                            == order_common::cqg_updates::trade_fact_id(
                                &fact.identity,
                                &fact.trade_id,
                                fact.trans_id,
                                fact.reversal_trans_id
                            ),
                    "invalid CQG trade fact"
                );
                if !self
                    .orders
                    .trade_ids
                    .admit(&fact.fact_id, fact.event_us, now_us)?
                {
                    return Ok(None);
                }
                OrderInput::Fill(fact)
            }
            Event::CqgOrderRecovery => {
                let recovery: Recovery = serde_json::from_slice(body)?;
                match &recovery {
                    Recovery::Loading {
                        account_id,
                        session,
                    } => {
                        ensure!(
                            *account_id == self.id && !session.is_empty(),
                            "invalid CQG Loading marker"
                        );
                        self.orders.generation = self.orders.generation.saturating_add(1);
                        self.orders.session = Some(session.clone());
                        self.orders.continuous = true;
                        self.orders.readiness = CqgOrdersReadiness::Loading;
                        // The new ORDERS snapshot replaces the old session's activity.
                        self.orders.known.clear();
                        self.orders.reserved.clear();
                        self.orders.recent_terminal.clear();
                    }
                    Recovery::Ready {
                        account_id,
                        session,
                        ..
                    } => {
                        ensure!(*account_id == self.id, "wrong CQG Ready account");
                        if self.orders.continuous && self.orders.session.as_ref() == Some(session) {
                            self.orders.readiness = CqgOrdersReadiness::Ready;
                        }
                    }
                    Recovery::Stale {
                        account_id,
                        session,
                    } => {
                        ensure!(*account_id == self.id, "wrong CQG Stale account");
                        if self.orders.session.as_ref() == Some(session) {
                            self.orders.readiness = CqgOrdersReadiness::Stale;
                        }
                    }
                    Recovery::Resolved {
                        account_id,
                        session,
                        symbol,
                        ..
                    } => {
                        ensure!(*account_id == self.id, "wrong CQG recovery account");
                        self.contract(symbol)?;
                        if !self.orders.continuous || self.orders.session.as_ref() != Some(session)
                        {
                            return Ok(None);
                        }
                    }
                    Recovery::LateEvidence {
                        account_id, symbol, ..
                    }
                    | Recovery::Reconciling {
                        account_id, symbol, ..
                    } => {
                        ensure!(*account_id == self.id, "wrong CQG recovery account");
                        self.contract(symbol)?;
                    }
                }
                OrderInput::Recovery(recovery)
            }
            _ => anyhow::bail!("unexpected CQG order fact type {kind:?}"),
        };
        Ok(Some(input))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Role {
    Orders,
    Account,
}

pub(crate) struct CqgAccountListener {
    role: Role,
    service: PubSubFactory<ipc::Service, [u8; PM_MAX_BYTES], ()>,
    subscriber: Subscriber<ipc::Service, [u8; PM_MAX_BYTES], ()>,
    origin: Option<UniquePublisherId>,
    next_presence_check: Instant,
}

impl CqgAccountListener {
    pub(crate) fn new(role: Role) -> Result<Self> {
        let slug = match role {
            Role::Orders => "cqg_orders",
            Role::Account => "cqg",
        };
        let node = NodeBuilder::new()
            .name(&NodeName::new(&format!(
                "pre_trade_account_pubs_{slug}_pm"
            ))?)
            .create::<ipc::Service>()?;
        Self::open(
            role,
            &node,
            &build_service_name(&format!("account_pubs/{slug}_pm")),
        )
    }

    fn open(role: Role, node: &Node<ipc::Service>, service_name: &str) -> Result<Self> {
        let service = node
            .service_builder(&ServiceName::new(service_name)?)
            .publish_subscribe::<[u8; PM_MAX_BYTES]>()
            .max_publishers(1)
            .max_subscribers(PM_MAX_SUBSCRIBERS)
            .history_size(PM_HISTORY_SIZE)
            .subscriber_max_buffer_size(PM_SUBSCRIBER_MAX_BUFFER_SIZE)
            .enable_safe_overflow(false)
            .open_or_create()?;
        let subscriber = service.subscriber_builder().create()?;
        Ok(Self {
            role,
            service,
            subscriber,
            origin: None,
            next_presence_check: Instant::now(),
        })
    }

    pub(crate) fn drain(&mut self, limit: usize, mut on_order: impl FnMut(OrderInput)) -> usize {
        let mut received = 0;
        for _ in 0..limit {
            let sample = match self.subscriber.receive() {
                Ok(Some(sample)) => sample,
                Ok(None) => break,
                Err(error) => {
                    self.invalidate(false);
                    log::warn!("CQG account IPC receive failed: {error}");
                    break;
                }
            };
            received += 1;
            if self.origin != Some(sample.origin()) {
                if !self.publisher_is_live(sample.origin()) {
                    continue;
                }
                self.origin = Some(sample.origin());
                self.invalidate(true);
            }
            match self.apply(sample.payload()) {
                Ok(Some(fact)) => on_order(fact),
                Ok(None) => {}
                Err(error) => {
                    self.invalidate(false);
                    log::warn!("CQG account IPC fact rejected: {error:#}");
                }
            }
        }
        let now = Instant::now();
        if now >= self.next_presence_check {
            self.next_presence_check = now + Duration::from_millis(100);
            if let Some(origin) = self.origin {
                if !self.publisher_is_live(origin) {
                    self.origin = None;
                    self.invalidate(false);
                }
            }
        }
        received
    }

    fn publisher_is_live(&self, origin: UniquePublisherId) -> bool {
        let mut live = false;
        self.service.dynamic_config().list_publishers(|publisher| {
            if publisher.publisher_id == origin {
                live = true;
                CallbackProgression::Stop
            } else {
                CallbackProgression::Continue
            }
        });
        live
    }

    fn invalidate(&self, origin_changed: bool) {
        CqgAccount::with_mut(|state| match self.role {
            Role::Orders => {
                state.orders.lost_ipc();
                if origin_changed {
                    state.orders.sequence = 0;
                }
            }
            Role::Account => {
                state.invalidate_positions_source();
                if origin_changed {
                    state.position_epoch = None;
                    state.position_sequence = 0;
                }
            }
        });
    }

    fn apply(&self, payload: &[u8]) -> Result<Option<OrderInput>> {
        CqgAccount::with_mut(|state| match self.role {
            Role::Account => {
                state.account_message(CqgAccountMsg::from_bytes(payload)?)?;
                Ok(None)
            }
            Role::Orders => {
                let (kind, scope, bytes) =
                    split_basic_account_event(payload).context("invalid CQG order envelope")?;
                ensure!(
                    scope == BasicAccountScope::Unknown,
                    "invalid CQG order account scope"
                );
                state.order_payload(kind, bytes, get_timestamp_us())
            }
        })
        .context("CQG account input is uninitialized")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::msg::{
        basic_account_msg::BasicAccountEventMsg,
        cqg_account_msg::{
            CqgAccountEvent::{AccountSummary, Positions},
            CqgSummaryField,
        },
    };
    use order_common::{cqg_cl_order_id_from_client_order_id, cqg_updates::trade_fact_id, Side};

    const CME: TradingVenue = TradingVenue::CmeFutures;
    const EPOCH: &str = "position-generation-a";

    fn account_msg(epoch: &str, sequence: u64, event: CqgAccountEvent) -> CqgAccountMsg {
        CqgAccountMsg {
            account_id: 9,
            epoch: epoch.into(),
            sequence,
            observed_us: 1000 + sequence as i64,
            event,
        }
    }

    fn pos(msg: CqgPositionUpdate) -> CqgAccountEvent {
        Positions(msg)
    }

    fn begin() -> CqgAccountEvent {
        pos(CqgPositionUpdate::SnapshotBegin {
            venue: CME.as_str().into(),
        })
    }

    fn complete(missing_is_zero: bool) -> CqgAccountEvent {
        pos(CqgPositionUpdate::SnapshotComplete { missing_is_zero })
    }

    fn loading(session: &str) -> Recovery {
        Recovery::Loading {
            account_id: 9,
            session: session.into(),
        }
    }

    fn ready(session: &str) -> Recovery {
        Recovery::Ready {
            account_id: 9,
            session: session.into(),
            completed_us: 1000,
        }
    }

    fn recovery(account: &mut CqgAccount, sequence: u64, recovery: Recovery) {
        account
            .order_message(
                Event::CqgOrderRecovery,
                sequence,
                &serde_json::to_vec(&recovery).unwrap(),
                2_000,
            )
            .unwrap();
    }

    #[test]
    fn cqg_old_order_ipc_layouts_cannot_advance_the_sequence() {
        use order_common::cqg_updates::encode_fact_payload;
        let mut account = CqgAccount::new(9, CME, "account-test");
        let body = serde_json::to_vec(&loading("actual-session")).unwrap();
        let mut old_sequence_only = u64::MAX.to_le_bytes().to_vec();
        old_sequence_only.extend_from_slice(&body);
        let mut unsupported_version = encode_fact_payload(u64::MAX, &body);
        unsupported_version[4] = 2;
        for bad in [&body, &old_sequence_only, &unsupported_version] {
            assert!(account
                .order_payload(Event::CqgOrderRecovery, bad, 2_000)
                .is_err());
            assert_eq!(account.orders.sequence, 0);
        }
        account
            .order_payload(
                Event::CqgOrderRecovery,
                &encode_fact_payload(1, &body),
                2_000,
            )
            .unwrap();
        recovery(&mut account, 2, ready("actual-session"));
        assert_eq!(account.orders_readiness(), CqgOrdersReadiness::Ready);
    }

    #[test]
    fn cqg_trade_window_evicts_without_readmitting_replays_and_keeps_new_revisions() {
        let mut recent = RecentTradeFacts::default();
        let first = 100 * DAY_US + 100;
        assert!(recent.admit("original", first, first).unwrap());
        assert!(!recent
            .admit("original", first, first + 30 * DAY_US)
            .unwrap());
        let now = first + 32 * DAY_US;
        assert!(!recent.admit("original", first, now).unwrap());
        assert_eq!(recent.len, 0);
        assert!(!recent.admit("original", first, first).unwrap()); // clock rollback
        assert!(recent.admit("correction", now, now).unwrap());
        assert!(!recent.admit("correction", now, now).unwrap());
        assert_eq!(recent.len, 1);
    }

    #[test]
    fn cqg_position_epochs_are_bound_to_one_publisher_and_retired_replay_is_ignored() {
        let mut account = CqgAccount::new(9, CME, "account-test");
        account
            .account_message(account_msg("current", 1, begin()))
            .unwrap();
        account
            .account_message(account_msg("current", 2, complete(true)))
            .unwrap();
        for n in 1..100 {
            account
                .account_message(account_msg(
                    &format!("retired-{n}"),
                    n,
                    pos(CqgPositionUpdate::Invalidated),
                ))
                .unwrap();
        }
        assert_eq!(account.position_epoch.as_deref(), Some("current"));
        assert_eq!(account.position_sequence, 2);
        assert!(matches!(
            account.position("EPZ26"),
            CqgPosition::Verified { .. }
        ));
    }

    #[test]
    fn cqg_new_orders_require_ready_orders_and_expansion_requires_verified_contract_position() {
        let mut account = CqgAccount::new(9, CME, "account-test");
        account
            .account_message(account_msg(EPOCH, 1, begin()))
            .unwrap();
        account
            .account_message(account_msg(
                EPOCH,
                2,
                pos(CqgPositionUpdate::SnapshotRow {
                    contract: "CME:EPZ26".into(),
                    net_contracts: 3,
                }),
            ))
            .unwrap();
        account
            .account_message(account_msg(EPOCH, 3, complete(false)))
            .unwrap();
        assert!(account.check_new_order_position("EPZ26", false).is_err());
        recovery(&mut account, 1, loading("orders"));
        assert!(account.check_new_order_position("EPZ26", true).is_err());
        recovery(&mut account, 2, ready("orders"));
        assert!(account.check_new_order_position("EPZ26", false).is_ok());
        assert!(account.check_new_order_position("EPM27", false).is_err());
        assert!(account.check_new_order_position("EPM27", true).is_ok());
        account.orphan_reconciliation.insert(42, "EPZ26".into());
        assert!(account.check_new_order_position("EPZ26", false).is_err());
        assert!(account.check_new_order_position("EPZ26", true).is_ok());
        account.orphan_reconciliation.clear();
        assert!(account.check_new_order_position("EPZ26", false).is_ok());
        account
            .account_message(account_msg(EPOCH, 4, pos(CqgPositionUpdate::Invalidated)))
            .unwrap();
        assert!(account.check_new_order_position("EPZ26", false).is_err());
        assert!(account.check_new_order_position("EPZ26", true).is_ok());

        use crate::pre_trade::cqg_routing::validate_trade_request;
        let now = get_timestamp_us();
        let request = trade_engine::cqg_ws::NewOrderParams {
            account_id: 9,
            contract: "CME:EPZ26".into(),
            side: Side::Buy,
            qty: 1,
            limit_price: 100.0,
            valid_until_us: now + 10_000_000,
            reduce_only: false,
        }
        .prepare(now, 123)
        .unwrap();
        CQG_ACCOUNT.with(|state| *state.borrow_mut() = Some(account));
        assert!(
            format!("{:#}", validate_trade_request(&request).unwrap_err())
                .contains("position is unavailable")
        );
        CqgAccount::install_test_account();
        assert!(
            format!("{:#}", validate_trade_request(&request).unwrap_err())
                .contains("order facts are not ready")
        );
    }

    #[test]
    fn cqg_positions_and_funds_reject_gaps_and_replace_only_on_complete_snapshots() {
        let mut account = CqgAccount::new(9, CME, "account-test");
        assert_eq!(account.position("EPZ26"), CqgPosition::Unknown);
        account
            .account_message(account_msg(EPOCH, 1, begin()))
            .unwrap();
        account
            .account_message(account_msg(EPOCH, 2, complete(false)))
            .unwrap();
        assert_eq!(account.position("EPZ26"), CqgPosition::Unknown);

        account
            .account_message(account_msg(EPOCH, 3, begin()))
            .unwrap();
        let explicit_zero = pos(CqgPositionUpdate::SnapshotRow {
            contract: "CME:EPZ26".into(),
            net_contracts: 0,
        });
        account
            .account_message(account_msg(EPOCH, 4, explicit_zero))
            .unwrap();
        assert_eq!(account.position("EPZ26"), CqgPosition::Stale);
        account
            .account_message(account_msg(EPOCH, 5, complete(false)))
            .unwrap();
        assert_eq!(
            account.position("EPZ26"),
            CqgPosition::Verified {
                net_contracts: 0,
                observed_us: 1004
            }
        );
        assert_eq!(account.position("EPM27"), CqgPosition::Unknown);

        let summary = CqgAccountSummary {
            currency: Some("EUR".into()),
            fields: [(8, CqgSummaryField::Value(123.0))].into(),
        };
        account
            .account_message(account_msg(
                EPOCH,
                6,
                AccountSummary(CqgSummaryUpdate::Snapshot {
                    summary: Some(summary.clone()),
                }),
            ))
            .unwrap();
        assert_eq!(
            account.funds(),
            CqgFunds::Observed {
                summary: Some(summary.clone()),
                observed_us: 1006
            }
        );
        account
            .account_message(account_msg(EPOCH, 5, pos(CqgPositionUpdate::Invalidated)))
            .unwrap();
        assert!(matches!(
            account.position("EPZ26"),
            CqgPosition::Verified { .. }
        ));
        account
            .account_message(account_msg(
                EPOCH,
                8,
                AccountSummary(CqgSummaryUpdate::Delta { summary }),
            ))
            .unwrap();
        assert_eq!(account.position("EPZ26"), CqgPosition::Stale);
        assert_eq!(account.funds(), CqgFunds::Stale);
        account
            .account_message(account_msg(EPOCH, 9, complete(true)))
            .unwrap();
        assert_eq!(account.position("EPZ26"), CqgPosition::Stale);

        account.position_epoch = None;
        account.position_sequence = 0;
        account.invalidate_positions_source();
        account
            .account_message(account_msg("new-epoch", 1, begin()))
            .unwrap();
        account
            .account_message(account_msg("new-epoch", 2, complete(true)))
            .unwrap();
        assert_eq!(
            account.position("EPZ26"),
            CqgPosition::Verified {
                net_contracts: 0,
                observed_us: 1002
            }
        );
        assert_eq!(account.funds(), CqgFunds::Stale);
    }

    #[test]
    fn cqg_trade_replay_and_position_delta_do_not_count_the_same_fill_twice() {
        let mut account = CqgAccount::new(9, CME, "account-test");
        recovery(&mut account, 1, loading("orders-a"));
        recovery(&mut account, 2, ready("orders-a"));
        account
            .account_message(account_msg(EPOCH, 1, begin()))
            .unwrap();
        account
            .account_message(account_msg(EPOCH, 2, complete(true)))
            .unwrap();
        assert!(account.position_agrees("EPZ26", 0));
        assert!(account.position_agrees("EPM27", 0));
        let mut trade = TradeFact {
            identity: Identity {
                account_id: 9,
                venue: CME,
                symbol: "EPZ26".into(),
                public_order_id: 10,
                client_order_id: 0,
                chain_order_id: "chain".into(),
                order_id: "active".into(),
                original_cl_id: Some(
                    cqg_cl_order_id_from_client_order_id(&account.source, 33).unwrap(),
                ),
            },
            received_us: 1010,
            event_us: 1008,
            trade_us: 1008,
            trade_id: "trade".into(),
            fact_id: String::new(),
            trans_id: 12,
            reversal_trans_id: None,
            side: Side::Buy,
            price: 0.0,
            native: Default::default(),
            delta: 3,
            filled: 3,
            maker: None,
            commission: None,
        };
        trade.fact_id = trade_fact_id(&trade.identity, &trade.trade_id, trade.trans_id, None);
        let wire = serde_json::to_vec(&trade).unwrap();
        let Some(OrderInput::Fill(fill)) = account
            .order_message(Event::TradeUpdateLite, 3, &wire, 2_000)
            .unwrap()
        else {
            panic!("expected factual fill");
        };
        assert_eq!(fill.identity.client_order_id, 33);
        assert!(!account.position_agrees("EPZ26", fill.delta));
        assert!(account.position_agrees("EPM27", 0));
        account
            .account_message(account_msg(
                EPOCH,
                3,
                pos(CqgPositionUpdate::Delta {
                    contract: "CME:EPZ26".into(),
                    net_contracts: 3,
                }),
            ))
            .unwrap();
        assert!(account.position_agrees("EPZ26", fill.delta));
        assert!(!account.position_agrees("EPZ26", 2 * fill.delta));

        recovery(&mut account, 5, ready("orders-a"));
        assert_eq!(account.orders_readiness(), CqgOrdersReadiness::Stale);
        assert!(matches!(
            account.position("EPZ26"),
            CqgPosition::Verified {
                net_contracts: 3,
                ..
            }
        ));
        recovery(&mut account, 6, loading("orders-b"));
        trade.native.exec_order_id = Some("追加的柜台证据".into());
        trade.commission = Some(("USD".into(), 0.75));
        let enriched = serde_json::to_vec(&trade).unwrap();
        assert!(account
            .order_message(Event::TradeUpdateLite, 7, &enriched, 2_000)
            .unwrap()
            .is_none());
        recovery(&mut account, 8, ready("orders-a"));
        assert_eq!(account.orders_readiness(), CqgOrdersReadiness::Loading);
        recovery(&mut account, 9, ready("orders-b"));
        assert!(account.position_agrees("EPZ26", fill.delta));

        trade.delta = -3;
        trade.filled = 0;
        trade.trans_id = 14;
        trade.reversal_trans_id = Some(12);
        trade.commission = None;
        trade.fact_id = trade_fact_id(
            &trade.identity,
            &trade.trade_id,
            trade.trans_id,
            trade.reversal_trans_id,
        );
        let corrected = serde_json::to_vec(&trade).unwrap();
        let Some(OrderInput::Fill(fill)) = account
            .order_message(Event::TradeUpdateLite, 10, &corrected, 2_000)
            .unwrap()
        else {
            panic!("expected explicit reversal");
        };
        assert_eq!(fill.delta, -3);
        assert!(!account.position_agrees("EPZ26", 0));
        assert!(account.position_agrees("EPM27", 0));
    }

    #[test]
    fn cqg_ipc_roles_disconnect_independently() {
        CqgAccount::install_test_account();
        let dir = tempfile::Builder::new()
            .prefix("cqg-pre-trade-ipc-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let namespace = dir.path().file_name().unwrap().to_str().unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(dir.path().as_os_str().as_encoded_bytes()).unwrap(),
        );
        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let mut orders = CqgAccountListener::open(
            Role::Orders,
            &node,
            &format!("{namespace}/account_pubs/cqg_orders_pm"),
        )
        .unwrap();
        let mut positions = CqgAccountListener::open(
            Role::Account,
            &node,
            &format!("{namespace}/account_pubs/cqg_pm"),
        )
        .unwrap();
        let order_pub = orders.service.publisher_builder().create().unwrap();
        let position_pub = positions.service.publisher_builder().create().unwrap();
        fn padded(bytes: &[u8]) -> [u8; PM_MAX_BYTES] {
            let mut data = [0; PM_MAX_BYTES];
            data[..bytes.len()].copy_from_slice(bytes);
            data
        }
        for (idx, event) in [loading("ipc-session"), ready("ipc-session")]
            .into_iter()
            .enumerate()
        {
            let sequence = idx as u64 + 1;
            let body = order_common::cqg_updates::encode_fact_payload(
                sequence,
                &serde_json::to_vec(&event).unwrap(),
            );
            let msg = BasicAccountEventMsg::create(
                Event::CqgOrderRecovery,
                BasicAccountScope::Unknown,
                body.into(),
            );
            order_pub.send_copy(padded(&msg.to_bytes())).unwrap();
        }
        for (idx, event) in [begin(), complete(true)].into_iter().enumerate() {
            let msg = account_msg(EPOCH, idx as u64 + 1, event);
            position_pub
                .send_copy(padded(&msg.to_bytes().unwrap()))
                .unwrap();
        }
        assert_eq!(orders.drain(32, |_| {}), 2);
        assert_eq!(positions.drain(32, |_| {}), 2);
        assert!(CqgAccount::with(|state| state.position_agrees("EPZ26", 0)).unwrap());
        drop(order_pub);
        orders.next_presence_check = Instant::now();
        orders.drain(32, |_| {});
        CqgAccount::with(|state| {
            assert_eq!(state.orders_readiness(), CqgOrdersReadiness::Stale);
            assert!(matches!(
                state.position("EPZ26"),
                CqgPosition::Verified { .. }
            ));
        });
        drop(position_pub);
        positions.next_presence_check = Instant::now();
        positions.drain(32, |_| {});
        assert_eq!(
            CqgAccount::with(|state| state.position("EPZ26")),
            Some(CqgPosition::Stale)
        );

        let replacement = positions.service.publisher_builder().create().unwrap();
        for (epoch, seq, event) in [
            ("replacement", 1, begin()),
            ("replacement", 2, complete(true)),
            (EPOCH, 3, pos(CqgPositionUpdate::Invalidated)),
        ] {
            let msg = account_msg(epoch, seq, event);
            replacement
                .send_copy(padded(&msg.to_bytes().unwrap()))
                .unwrap();
        }
        assert_eq!(positions.drain(32, |_| {}), 3);
        CqgAccount::with(|state| {
            assert_eq!(state.position_epoch.as_deref(), Some("replacement"));
            assert!(matches!(
                state.position("EPZ26"),
                CqgPosition::Verified { .. }
            ));
        });
    }
}
