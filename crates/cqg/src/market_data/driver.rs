use super::state::{Entitlement, Feed, Reason, Rules, Update};
use crate::{
    contract::{metadata_request, ContractKey, ExchangeMap, SessionContracts},
    limits::{Class, Limits},
    proto::{
        market_data_2::{
            market_data_subscription::{DomType, Level},
            market_data_subscription_status::StatusCode,
            MarketDataSubscription, MarketDataSubscriptionStatus,
        },
        metadata_2::{ContractMetadata, SymbolResolutionRequest},
        user_session_2::{Ping, RealTimeCollapsingLevel},
        web_api_2::{
            information_report::StatusCode as InfoStatus, ClientMsg, InformationReport,
            InformationRequest, ServerMsg,
        },
    },
    session::{self, BaseTime, LIMITS_ID},
    transport::{RestartRequired, Transport, CONTROL_TIMEOUT},
};
use anyhow::{ensure, Context, Result};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    time::{Duration, Instant},
};
use symbol_utils::time_util::get_timestamp_us;

const POLL: Duration = Duration::from_millis(5);
const REFRESH_GRACE: Duration = Duration::from_secs(1);
const MAX_MALFORMED_BACKOFF: Duration = Duration::from_secs(5 * 60);
const MAX_SENDS_PER_TICK: usize = 8;

pub struct SubscriptionSpec {
    pub key: ContractKey,
    pub level: Level,
    pub dom: Option<DomType>,
}

pub struct FeedConfig {
    pub exchanges: ExchangeMap,
    pub subscriptions: Vec<SubscriptionSpec>,
    pub control_publish_interval: Duration,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
}

impl FeedConfig {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.subscriptions.is_empty(),
            "no CQG market data contracts configured"
        );
        ensure!(
            !self.control_publish_interval.is_zero()
                && !self.heartbeat_interval.is_zero()
                && self.heartbeat_timeout > self.heartbeat_interval,
            "CQG control and heartbeat intervals must be positive and the heartbeat timeout must exceed its interval"
        );
        let mut keys = HashSet::new();
        for spec in &self.subscriptions {
            ensure!(
                self.exchanges.contains_venue(spec.key.venue()),
                "missing listing exchange for {}",
                spec.key
            );
            ensure!(
                keys.insert(&spec.key),
                "duplicate CQG contract {}",
                spec.key
            );
            ensure!(
                matches!(
                    (spec.level, spec.dom),
                    (Level::TradesBbaVolumes, None)
                        | (
                            Level::TradesBbaDom,
                            Some(DomType::Combined | DomType::ImpliedAndCombined)
                        )
                ),
                "invalid CQG L1/L2 subscription for {}",
                spec.key
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Resolve,
    Resolving,
    Queued,
    Subscribing,
    Active,
    Disconnected,
    Unsubscribing,
    Ended,
}

#[derive(Clone, Copy)]
enum Metadata {
    Pending,
    Loading { id: u32, until: Instant },
    Disconnected { id: u32, until: Instant },
    Ready(u32),
}

impl Metadata {
    fn ready(self) -> bool {
        matches!(self, Self::Ready(_))
    }

    fn retry_due(self, now: Instant) -> bool {
        match self {
            Self::Loading { until, .. } | Self::Disconnected { until, .. } => now >= until,
            _ => false,
        }
    }

    fn id(self) -> Option<u32> {
        match self {
            Self::Pending => None,
            Self::Loading { id, .. } | Self::Disconnected { id, .. } | Self::Ready(id) => Some(id),
        }
    }
}

#[derive(Clone, Copy)]
struct Refresh {
    at: Instant,
    reason: Reason,
}

struct Contract<'a> {
    spec: &'a SubscriptionSpec,
    feed: Feed,
    phase: Phase,
    metadata: Metadata,
    deadline: Option<Instant>,
    retry_at: Option<Instant>,
    refresh: Option<Refresh>,
    malformed_backoff: Duration,
    healthy_since: Option<Instant>,
    request_id: Option<u32>,
}

impl Contract<'_> {
    fn update(&self) -> Update<'_> {
        self.feed.empty(&self.spec.key)
    }

    fn waiting(&mut self, phase: Phase, deadline: Instant) {
        self.phase = phase;
        self.deadline = Some(deadline);
    }

    fn advance(&mut self, phase: Phase) {
        self.phase = phase;
        self.deadline = None;
    }

    fn occupies_slot(&self) -> bool {
        matches!(
            self.phase,
            Phase::Subscribing | Phase::Active | Phase::Disconnected | Phase::Unsubscribing
        )
    }

    fn schedule_refresh(&mut self, reason: Reason, now: Instant) {
        self.deadline = None;
        self.healthy_since = None;
        if self.refresh.is_some_and(|pending| {
            pending.reason == Reason::Malformed || reason != Reason::Malformed
        }) {
            return;
        }
        let delay = if reason == Reason::Malformed {
            log::warn!(
                "CQG market data for {}: retry after Malformed update in {} s",
                self.spec.key,
                self.malformed_backoff.as_secs()
            );
            self.malformed_backoff
        } else {
            REFRESH_GRACE
        };
        self.refresh = Some(Refresh {
            at: now + delay,
            reason,
        });
    }

    fn observe_data(&mut self, reason: Reason, now: Instant) {
        if self.feed.wants_refresh() {
            self.schedule_refresh(reason, now);
            return;
        }
        self.refresh = None;
        if self.feed.has_baseline() {
            self.deadline = None;
            if self.malformed_backoff > REFRESH_GRACE
                && now.duration_since(*self.healthy_since.get_or_insert(now))
                    >= MAX_MALFORMED_BACKOFF
            {
                self.malformed_backoff = REFRESH_GRACE;
            }
        } else {
            self.healthy_since = None;
            if !self.feed.waiting_for_snapshot() {
                self.deadline = None;
            }
        }
    }

    fn metadata_disconnected(&mut self, id: u32, now: Instant) -> bool {
        if matches!(self.metadata, Metadata::Disconnected { .. }) {
            return false;
        }
        self.metadata = Metadata::Disconnected {
            id,
            until: now + CONTROL_TIMEOUT,
        };
        if self.phase == Phase::Active {
            self.deadline = None;
        }
        self.refresh = None;
        self.healthy_since = None;
        self.feed.invalidate(Reason::MetadataDisconnected);
        true
    }
}

#[derive(Clone, Copy)]
enum Request {
    Resolve(usize),
    Metadata(usize),
}

struct Driver<'a> {
    config: &'a FeedConfig,
    contracts: Vec<Contract<'a>>,
    indices: HashMap<&'a ContractKey, usize>,
    ids: SessionContracts,
    requests: HashMap<u32, Request>,
    limits: Limits,
    limits_wait_until: Option<Instant>,
    next_id: u32,
    base: BaseTime,
}

impl<'a> Driver<'a> {
    fn new(config: &'a FeedConfig, base: BaseTime, now: Instant) -> Self {
        let mut limits = Limits::default();
        limits.written(Class::Control, now); // Logon was already sent.
        Self {
            config,
            contracts: config
                .subscriptions
                .iter()
                .map(|spec| Contract {
                    spec,
                    feed: Feed::new(),
                    phase: Phase::Resolve,
                    metadata: Metadata::Pending,
                    deadline: None,
                    retry_at: None,
                    refresh: None,
                    malformed_backoff: REFRESH_GRACE,
                    healthy_since: None,
                    request_id: None,
                })
                .collect(),
            indices: config
                .subscriptions
                .iter()
                .enumerate()
                .map(|(index, spec)| (&spec.key, index))
                .collect(),
            ids: SessionContracts::default(),
            requests: HashMap::new(),
            limits,
            limits_wait_until: Some(now + CONTROL_TIMEOUT),
            next_id: LIMITS_ID + 1,
            base,
        }
    }

    fn next_id(&mut self) -> Result<u32> {
        let id = self.next_id;
        self.next_id = id.checked_add(1).context("CQG request ID exhausted")?;
        Ok(id)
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

    fn checked_metadata(&self, index: usize, metadata: &ContractMetadata) -> Result<()> {
        let key = ContractKey::from_metadata(metadata, &self.config.exchanges)?;
        ensure!(metadata.contract_id != 0, "zero CQG contract ID");
        ensure!(
            key == self.contracts[index].spec.key,
            "CQG resolved a different listed contract ({key})"
        );
        Ok(())
    }

    fn report(
        &mut self,
        report: &InformationReport,
        now: Instant,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        if report.id == LIMITS_ID {
            if matches!(report.status_code, 0 | 1 | 3) {
                if let Some(limits) = &report.api_limit_report {
                    self.limits.apply(limits);
                }
            }
            if report.is_report_complete() {
                self.limits_wait_until = None;
            }
            return Ok(());
        }

        match self.requests.get(&report.id).copied() {
            Some(Request::Resolve(index)) => {
                if !report.is_report_complete() {
                    return Ok(());
                }
                self.requests.remove(&report.id);
                let result = report
                    .symbol_resolution_report
                    .as_ref()
                    .filter(|result| report.status_code == 0 && !result.deleted());
                let Some(result) = result else {
                    let contract = &mut self.contracts[index];
                    contract.advance(Phase::Ended);
                    contract.feed.subscription_lost(Reason::Rejected);
                    return emit(contract.update());
                };
                if let Err(error) = self.checked_metadata(index, &result.contract_metadata) {
                    log::warn!(
                        "CQG symbol resolution for {}: {error:#}",
                        self.contracts[index].spec.key
                    );
                    let contract = &mut self.contracts[index];
                    contract.advance(Phase::Ended);
                    contract.feed.subscription_lost(Reason::Rejected);
                    return emit(contract.update());
                }
                self.ids.bind(
                    result.contract_metadata.contract_id,
                    self.contracts[index].spec.key.clone(),
                )?;
                self.contracts[index].advance(Phase::Queued);
            }
            Some(Request::Metadata(index)) => self.metadata_report(index, report, now, emit)?,
            None => {}
        }
        Ok(())
    }

    fn metadata_report(
        &mut self,
        index: usize,
        report: &InformationReport,
        now: Instant,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        let contract = &self.contracts[index];
        if contract.phase == Phase::Ended {
            return Ok(());
        }
        let status = InfoStatus::try_from(report.status_code as i32);
        if status == Ok(InfoStatus::Disconnected) {
            let contract = &mut self.contracts[index];
            if contract.metadata_disconnected(report.id, now) {
                emit(contract.update())?;
            }
            return Ok(());
        }

        let was_ready = contract.metadata.ready();
        let was_known = contract.feed.has_metadata();
        let subscribed = match status {
            Ok(InfoStatus::Subscribed) if !report.is_report_complete() => return Ok(()),
            Ok(InfoStatus::Subscribed) => true,
            Ok(InfoStatus::Update) if was_known => false,
            Ok(InfoStatus::Update) => return Ok(()),
            _ => {
                if !was_known {
                    self.requests.remove(&report.id);
                    let contract = &mut self.contracts[index];
                    contract.advance(Phase::Ended);
                    contract.feed.subscription_lost(Reason::Rejected);
                    return emit(contract.update());
                }
                let contract = &mut self.contracts[index];
                if contract.metadata_disconnected(report.id, now) {
                    log::warn!(
                        "CQG metadata for {} returned status {}",
                        contract.spec.key,
                        report.status_code
                    );
                    emit(contract.update())?;
                }
                return Ok(());
            }
        };

        let metadata = report
            .contract_metadata_report
            .as_ref()
            .and_then(|report| report.contract_metadata.as_ref());
        if let Some(metadata) = metadata {
            let identity = self.checked_metadata(index, metadata).and_then(|()| {
                ensure!(
                    self.ids.contract_id(&self.contracts[index].spec.key)
                        == Some(metadata.contract_id),
                    "CQG contract metadata ID changed"
                );
                Ok(())
            });
            if let Err(error) = identity {
                let contract = &mut self.contracts[index];
                if contract.metadata_disconnected(report.id, now) {
                    log::warn!("CQG metadata for {}: {error:#}", contract.spec.key);
                    emit(contract.update())?;
                }
                return Ok(());
            }
        } else if !was_known {
            return Ok(());
        }

        let contract = &mut self.contracts[index];
        let changed =
            metadata.is_some_and(|metadata| contract.feed.metadata(Rules::read(metadata)));
        if !was_ready && !subscribed {
            if changed {
                contract.feed.invalidate(Reason::MetadataDisconnected);
                emit(contract.update())?;
            }
            return Ok(());
        }
        contract.metadata = Metadata::Ready(report.id);
        if !was_ready && contract.phase == Phase::Active {
            contract.feed.require_snapshot();
            contract.schedule_refresh(Reason::AwaitingSnapshot, now);
        } else if changed && contract.phase == Phase::Active && contract.feed.wants_refresh() {
            contract.schedule_refresh(Reason::RulesChanged, now);
        }
        if !was_ready || changed {
            emit(contract.update())?;
        }
        Ok(())
    }

    fn status(
        &mut self,
        status: &MarketDataSubscriptionStatus,
        now: Instant,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        let Some(index) = self
            .ids
            .key(status.contract_id)
            .and_then(|key| self.indices.get(key))
            .copied()
        else {
            return Ok(());
        };
        let contract = &mut self.contracts[index];
        if !contract.occupies_slot()
            || status
                .request_id
                .is_some_and(|id| Some(id) != contract.request_id)
        {
            return Ok(());
        }
        match StatusCode::try_from(status.status_code as i32) {
            Ok(StatusCode::Success | StatusCode::Disconnected)
                if contract.phase == Phase::Unsubscribing =>
            {
                let confirmed =
                    status.status_code == StatusCode::Success as u32 || status.request_id.is_some();
                if confirmed && status.level == Level::None as u32 {
                    contract.advance(Phase::Queued);
                    contract.refresh = None;
                    contract.retry_at = None;
                }
            }
            _ if contract.phase == Phase::Unsubscribing
                && status.status_code != StatusCode::Deleted as u32 =>
            {
                contract.deadline = None;
                contract.retry_at.get_or_insert(now + CONTROL_TIMEOUT);
                log::warn!(
                    "CQG market data unsubscribe for {} returned status {}",
                    contract.spec.key,
                    status.status_code
                );
            }
            Ok(StatusCode::Success) if status.level != Level::None as u32 => {
                let entitlement = Entitlement::from_status(status, contract.spec.dom);
                if contract
                    .feed
                    .entitlement(entitlement, contract.spec.level, contract.spec.dom)
                {
                    if contract.metadata.ready() {
                        contract.waiting(Phase::Active, now + CONTROL_TIMEOUT);
                    } else {
                        contract.advance(Phase::Active);
                        contract.feed.invalidate(Reason::MetadataDisconnected);
                    }
                    emit(contract.update())?;
                }
            }
            Ok(StatusCode::Disconnected) => {
                if contract.phase != Phase::Disconnected {
                    contract.waiting(Phase::Disconnected, now + CONTROL_TIMEOUT);
                    contract.feed.subscription_lost(Reason::Disconnected);
                    contract.refresh = None;
                    contract.healthy_since = None;
                    emit(contract.update())?;
                }
            }
            Ok(
                StatusCode::SubscriptionRateLimitViolation | StatusCode::SubscriptionLimitViolation,
            ) => {
                if contract.phase != Phase::Subscribing {
                    return Err(RestartRequired("CQG market data slot state is uncertain").into());
                }
                contract.advance(Phase::Queued);
                contract.feed.subscription_lost(Reason::Queued);
                contract.retry_at = Some(now + CONTROL_TIMEOUT);
                emit(contract.update())?;
            }
            _ => {
                contract.advance(Phase::Ended);
                contract.feed.subscription_lost(Reason::Rejected);
                emit(contract.update())?;
            }
        }
        Ok(())
    }

    fn frame(
        &mut self,
        frame: ServerMsg,
        now: Instant,
        now_us: i64,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        for report in &frame.information_reports {
            self.report(report, now, emit)?;
        }
        for status in &frame.market_data_subscription_statuses {
            self.status(status, now, emit)?;
        }
        for data in &frame.real_time_market_data {
            let Some(index) = self
                .ids
                .key(data.contract_id)
                .and_then(|key| self.indices.get(key))
                .copied()
            else {
                continue;
            };
            let contract = &mut self.contracts[index];
            if contract.phase == Phase::Active && contract.metadata.ready() {
                let update = contract
                    .feed
                    .apply(&contract.spec.key, data, self.base, now_us);
                let reason = update.status.reason;
                let last_trade_us = update.trades.last().map(|trade| trade.source_us);
                emit(update)?;
                contract.feed.trades_published(last_trade_us);
                contract.observe_data(reason, now);
            }
        }
        Ok(())
    }

    fn expire(
        &mut self,
        now: Instant,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        for contract in &mut self.contracts {
            if contract.deadline.is_some_and(|deadline| now >= deadline) {
                match contract.phase {
                    Phase::Resolving => {
                        return Err(
                            RestartRequired("market data symbol resolution timed out").into()
                        );
                    }
                    Phase::Unsubscribing => {
                        // The old slot may still exist. Retry LEVEL_NONE before offering the slot.
                        contract.deadline = None;
                        log::warn!(
                            "CQG market data unsubscribe timed out for {}",
                            contract.spec.key
                        );
                    }
                    _ if contract.occupies_slot() => {
                        contract.feed.subscription_lost(Reason::AwaitingSnapshot);
                        contract.schedule_refresh(Reason::AwaitingSnapshot, now);
                        emit(contract.update())?;
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn publish_subscription_states(
        &self,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<()> {
        for contract in &self.contracts {
            if matches!(contract.phase, Phase::Active | Phase::Disconnected) {
                emit(contract.update())?;
            }
        }
        Ok(())
    }

    fn next(&self, now: Instant) -> Option<(usize, Class)> {
        if self.limits_wait_until.is_some_and(|until| now < until) {
            return None;
        }
        let available = |class| self.limits.retry_at(class, now).is_none();
        if available(Class::MarketUnsubscribe) {
            if let Some(index) = self.contracts.iter().position(|contract| {
                if contract.phase == Phase::Unsubscribing {
                    return contract.deadline.is_none()
                        && contract.retry_at.is_none_or(|at| now >= at);
                }
                contract.occupies_slot()
                    && contract.metadata.ready()
                    && contract.refresh.is_some_and(|refresh| now >= refresh.at)
            }) {
                return Some((index, Class::MarketUnsubscribe));
            }
        }
        if available(Class::Contract) {
            if let Some(index) = self.contracts.iter().position(|contract| {
                contract.phase != Phase::Ended && contract.metadata.retry_due(now)
            }) {
                return Some((index, Class::Contract));
            }
        }
        let used = self
            .contracts
            .iter()
            .filter(|contract| contract.occupies_slot())
            .count();
        if !self.limits.slot_available(Class::MarketSubscribe, used) {
            return None;
        }
        self.contracts
            .iter()
            .enumerate()
            .find_map(|(index, contract)| {
                let class = match contract.phase {
                    Phase::Resolve => Class::Resolve,
                    Phase::Queued if matches!(contract.metadata, Metadata::Pending) => {
                        Class::Contract
                    }
                    Phase::Queued if contract.metadata.ready() => Class::MarketSubscribe,
                    _ => return None,
                };
                (contract.retry_at.is_none_or(|at| now >= at) && available(class))
                    .then_some((index, class))
            })
    }

    fn request(
        &mut self,
        index: usize,
        class: Class,
        now: Instant,
        emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    ) -> Result<ClientMsg> {
        // A metadata renewal addresses the same information subscription on this session.
        let id = match self.contracts[index]
            .metadata
            .id()
            .filter(|_| class == Class::Contract)
        {
            Some(id) => id,
            None => self.next_id()?,
        };
        let contract = &mut self.contracts[index];
        let deadline = now + CONTROL_TIMEOUT;
        let mut message = ClientMsg::default();
        if class == Class::Resolve {
            message.information_requests.push(InformationRequest {
                id,
                symbol_resolution_request: Some(SymbolResolutionRequest {
                    symbol: Some(contract.spec.key.symbol().into()),
                    preferred_types: Some("F".into()),
                    ..Default::default()
                }),
                ..Default::default()
            });
            self.requests.insert(id, Request::Resolve(index));
            contract.waiting(Phase::Resolving, deadline);
            return Ok(message);
        }
        let contract_id = self
            .ids
            .contract_id(&contract.spec.key)
            .context("missing CQG session contract ID")?;
        if class == Class::Contract {
            let mut request = metadata_request(contract_id, true);
            request.id = id;
            message.information_requests.push(request);
            self.requests.insert(id, Request::Metadata(index));
            contract.metadata = Metadata::Loading {
                id,
                until: deadline,
            };
        } else {
            let subscribe = class == Class::MarketSubscribe;
            let request = if subscribe {
                MarketDataSubscription {
                    contract_id,
                    request_id: Some(id),
                    level: contract.spec.level as u32,
                    dom_subscription_type: contract.spec.dom.map(|dom| dom as u32),
                    include_market_state: Some(true),
                    include_trade_attributes: Some(true),
                    ..Default::default()
                }
            } else {
                MarketDataSubscription {
                    contract_id,
                    request_id: Some(id),
                    level: Level::None as u32,
                    ..Default::default()
                }
            };
            if !subscribe
                && contract.phase != Phase::Unsubscribing
                && contract
                    .refresh
                    .is_some_and(|refresh| refresh.reason == Reason::Malformed)
            {
                contract.malformed_backoff =
                    (contract.malformed_backoff * 2).min(MAX_MALFORMED_BACKOFF);
            }
            contract.request_id = Some(id);
            contract.retry_at = None;
            contract.waiting(
                if subscribe {
                    Phase::Subscribing
                } else {
                    Phase::Unsubscribing
                },
                deadline,
            );
            message.market_data_subscriptions.push(request);
            if !subscribe {
                let reason = contract
                    .refresh
                    .map_or(Reason::AwaitingSnapshot, |refresh| refresh.reason);
                contract.feed.subscription_lost(reason);
                emit(contract.update())?;
            }
        }
        Ok(message)
    }
}

// Distinguish an IPC failure from a dead/restarting CQG connection.
#[derive(Debug)]
struct PublishError(anyhow::Error);

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CQG market data publication failed: {:#}", self.0)
    }
}
impl std::error::Error for PublishError {}

pub async fn run(
    config: &FeedConfig,
    url: &str,
    logon: &ClientMsg,
    emit: impl FnMut(Update<'_>) -> Result<()>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    config.validate()?;
    run_connected(
        config,
        Transport::connect(url).await?,
        logon,
        emit,
        shutdown,
    )
    .await
}

pub async fn run_connected(
    config: &FeedConfig,
    mut socket: Transport,
    logon: &ClientMsg,
    mut emit: impl FnMut(Update<'_>) -> Result<()>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    config.validate()?;
    let mut logon = logon.clone();
    logon
        .logon
        .as_mut()
        .context("missing CQG Logon")?
        .max_collapsing_level = Some(RealTimeCollapsingLevel::None as u32);
    let frame = socket.logon(&logon).await?;
    let login = session::parse_logon_result(
        frame
            .logon_result
            .as_ref()
            .context("CQG expected LogonResult")?,
    )?;
    let now = Instant::now();
    let mut driver = Driver::new(config, login.base_time, now);
    let result = drive(
        &mut driver,
        &mut socket,
        frame,
        &mut |update| emit(update).map_err(|error| PublishError(error).into()),
        shutdown,
    )
    .await;

    let reason = if result
        .as_ref()
        .is_err_and(|error| error.is::<PublishError>())
    {
        Reason::LocalLoss
    } else {
        Reason::SessionEnded
    };
    let mut failure = None;
    for contract in &mut driver.contracts {
        contract.feed.subscription_lost(reason);
        if let Err(error) = emit(contract.update()) {
            failure.get_or_insert(PublishError(error));
        }
    }
    if let Some(error) = failure {
        return Err(error.into());
    }
    result?;
    // The consumer has already seen the invalidation before we wait for Logoff.
    if driver
        .send(&mut socket, Class::Control, &session::logoff())
        .await
        .is_ok()
    {
        let _ = tokio::time::timeout(CONTROL_TIMEOUT, async {
            while let Ok(frame) = socket.receive().await {
                if frame.logged_off.is_some() {
                    break;
                }
                if let Some(ping) = &frame.ping {
                    let pong = session::pong(ping, driver.base, get_timestamp_us());
                    if driver.send(&mut socket, Class::Pong, &pong).await.is_err() {
                        break;
                    }
                }
            }
        })
        .await;
    }
    Ok(())
}

async fn drive(
    driver: &mut Driver<'_>,
    socket: &mut Transport,
    logon_frame: ServerMsg,
    emit: &mut impl FnMut(Update<'_>) -> Result<()>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(shutdown);
    let mut last_frame_at = Instant::now();
    let mut liveness_us = get_timestamp_us();
    let mut next_probe = last_frame_at + driver.config.heartbeat_interval;
    let mut next_control = last_frame_at + driver.config.control_publish_interval;
    for contract in &driver.contracts {
        let mut update = contract.update();
        update.status.liveness_us = Some(liveness_us);
        emit(update)?;
    }
    if logon_frame.logged_off.is_some() {
        return Err(RestartRequired("logged off by server").into());
    }
    if let Some(ping) = &logon_frame.ping {
        let pong = session::pong(ping, driver.base, liveness_us);
        driver.send(socket, Class::Pong, &pong).await?;
    }
    driver
        .send(
            socket,
            Class::Information,
            &ClientMsg {
                information_requests: vec![session::limits_request()],
                ..Default::default()
            },
        )
        .await?;
    loop {
        let frame = tokio::select! {
            biased;
            _ = &mut shutdown => return Ok(()),
            _ = tick.tick() => None,
            frame = socket.receive() => Some(frame?),
        };
        let now = Instant::now();
        if let Some(frame) = &frame {
            if frame.logged_off.is_some() {
                return Err(RestartRequired("logged off by server").into());
            }
            last_frame_at = now;
            liveness_us = get_timestamp_us();
        } else if now.duration_since(last_frame_at) >= driver.config.heartbeat_timeout {
            return Err(RestartRequired("market data heartbeat timed out").into());
        }
        let mut publish = |mut update: Update<'_>| {
            update.status.liveness_us = Some(liveness_us);
            emit(update)
        };
        if let Some(frame) = frame {
            if let Some(ping) = &frame.ping {
                let pong = session::pong(ping, driver.base, liveness_us);
                driver.send(socket, Class::Pong, &pong).await?;
            }
            driver.frame(frame, now, liveness_us, &mut publish)?;
            continue;
        }

        driver.expire(now, &mut publish)?;
        if now >= next_control {
            next_control = now + driver.config.control_publish_interval;
            driver.publish_subscription_states(&mut publish)?;
        }
        if now >= next_probe && driver.limits.retry_at(Class::Control, now).is_none() {
            let now_us = get_timestamp_us();
            let ping = ClientMsg {
                ping: Some(Ping {
                    token: Some(now_us.to_string()),
                    ping_utc_time: driver.base.offset_ms(now_us),
                }),
                ..Default::default()
            };
            next_probe = now + driver.config.heartbeat_interval;
            driver.send(socket, Class::Control, &ping).await?;
        }
        for _ in 0..MAX_SENDS_PER_TICK {
            let now = Instant::now();
            let Some((index, class)) = driver.next(now) else {
                break;
            };
            let request = driver.request(index, class, now, &mut publish)?;
            driver.send(socket, class, &request).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        contract::ExchangeListing,
        proto::{
            api_limit_2::{ApiLimit, ApiLimitEntry, ApiLimitEntryStatusCode, ApiLimitReport},
            cqg::Decimal,
            market_data_2::{quote::Type, Quote, RealTimeMarketData},
            metadata_2::{ContractMetadataReport, SymbolResolutionReport},
        },
    };
    use symbol_utils::TradingVenue;

    const IDS: [u32; 2] = [81, 82];

    fn config() -> FeedConfig {
        FeedConfig {
            exchanges: ExchangeMap::new([ExchangeListing {
                exchange_id: 15,
                abbreviation: "CME".into(),
                venue: TradingVenue::CmeFutures,
            }])
            .unwrap(),
            subscriptions: ["CME:ESZ26", "CME:NQZ26"]
                .into_iter()
                .map(|key| SubscriptionSpec {
                    key: key.parse().unwrap(),
                    level: Level::TradesBbaDom,
                    dom: Some(DomType::Combined),
                })
                .collect(),
            control_publish_interval: Duration::from_millis(250),
            heartbeat_interval: Duration::from_millis(500),
            heartbeat_timeout: Duration::from_secs(10),
        }
    }

    fn driver(config: &FeedConfig, now: Instant) -> Driver<'_> {
        let base = BaseTime::parse("2026-01-01T00:00:00Z").unwrap();
        let mut driver = Driver::new(config, base, now);
        driver.limits_wait_until = None;
        driver
    }

    fn no_output(_: Update<'_>) -> Result<()> {
        Ok(())
    }

    fn metadata(driver: &Driver<'_>, index: usize) -> ContractMetadata {
        ContractMetadata {
            contract_id: IDS[index],
            exchange_id: Some(15),
            contract_symbol: Some(driver.contracts[index].spec.key.symbol().into()),
            maturity_month_year: Some("Z26".into()),
            cfi_code: "FXXXXX".into(),
            correct_price_scale: 0.25,
            tick_size: 0.25,
            tick_value: 1.0,
            ..Default::default()
        }
    }

    fn begin_metadata(driver: &mut Driver<'_>, index: usize, now: Instant) -> u32 {
        let request = driver
            .request(index, Class::Resolve, now, &mut no_output)
            .unwrap();
        driver
            .report(
                &InformationReport {
                    id: request.information_requests[0].id,
                    status_code: InfoStatus::Success as u32,
                    symbol_resolution_report: Some(SymbolResolutionReport {
                        contract_metadata: metadata(driver, index),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                now,
                &mut no_output,
            )
            .unwrap();
        let request = driver
            .request(index, Class::Contract, now, &mut no_output)
            .unwrap();
        request.information_requests[0].id
    }

    fn metadata_status(
        id: u32,
        status: InfoStatus,
        metadata: Option<ContractMetadata>,
    ) -> InformationReport {
        InformationReport {
            id,
            status_code: status as u32,
            contract_metadata_report: metadata.map(|metadata| ContractMetadataReport {
                contract_metadata: Some(metadata),
            }),
            ..Default::default()
        }
    }

    fn ready_metadata(driver: &mut Driver<'_>, index: usize, now: Instant) -> u32 {
        let id = begin_metadata(driver, index, now);
        driver
            .report(
                &metadata_status(id, InfoStatus::Subscribed, Some(metadata(driver, index))),
                now,
                &mut no_output,
            )
            .unwrap();
        id
    }

    fn slots(driver: &mut Driver<'_>, limit: u32) {
        driver.limits.apply(&ApiLimitReport {
            limit_entries: vec![ApiLimitEntry {
                limit: Some(ApiLimit::MarketDataSubscriptions as u32),
                status_code: Some(ApiLimitEntryStatusCode::Success as u32),
                value: Some(limit),
                ..Default::default()
            }],
        });
    }

    fn market_status(
        request: &MarketDataSubscription,
        code: StatusCode,
        level: Level,
    ) -> MarketDataSubscriptionStatus {
        MarketDataSubscriptionStatus {
            contract_id: request.contract_id,
            request_id: request.request_id,
            status_code: code as u32,
            level: level as u32,
            market_state_included: Some(true),
            ..Default::default()
        }
    }

    fn request_market(
        driver: &mut Driver<'_>,
        index: usize,
        class: Class,
        now: Instant,
    ) -> MarketDataSubscription {
        driver
            .request(index, class, now, &mut no_output)
            .unwrap()
            .market_data_subscriptions
            .remove(0)
    }

    fn apply_market(
        driver: &mut Driver<'_>,
        index: usize,
        now: Instant,
        snapshot: bool,
        size: i64,
    ) -> Option<Reason> {
        let mut result = None;
        let now_us = driver.base.timestamp_us(100).unwrap();
        driver
            .frame(
                ServerMsg {
                    real_time_market_data: vec![RealTimeMarketData {
                        contract_id: IDS[index],
                        is_snapshot: Some(snapshot),
                        quotes: vec![Quote {
                            r#type: Type::Bid as u32,
                            scaled_price: 400,
                            volume: Some(Decimal {
                                significand: Some(size),
                                exponent: Some(0),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                now,
                now_us,
                &mut |update| {
                    result = Some((update.status.reason, update.book.is_some()));
                    Ok(())
                },
            )
            .unwrap();
        result.map(|(reason, has_book)| {
            if size > 0 {
                assert!(has_book);
            }
            reason
        })
    }

    fn activate(driver: &mut Driver<'_>, index: usize, now: Instant) -> MarketDataSubscription {
        let request = request_market(driver, index, Class::MarketSubscribe, now);
        driver
            .status(
                &market_status(&request, StatusCode::Success, Level::TradesBbaDom),
                now,
                &mut no_output,
            )
            .unwrap();
        assert!(apply_market(driver, index, now, true, 1).is_some());
        request
    }

    #[test]
    fn metadata_refresh_unsubscribe_disconnect_waits_until_slot_is_released() {
        let now = Instant::now();
        let config = config();
        let mut driver = driver(&config, now);
        let id = ready_metadata(&mut driver, 0, now);
        ready_metadata(&mut driver, 1, now);
        slots(&mut driver, 1);
        let original = activate(&mut driver, 0, now);

        let newer = ContractMetadata {
            tick_value: 2.0,
            ..metadata(&driver, 0)
        };
        driver
            .report(
                &metadata_status(id, InfoStatus::Update, Some(newer)),
                now,
                &mut no_output,
            )
            .unwrap();
        let refresh = now + REFRESH_GRACE;
        assert_eq!(driver.next(refresh), Some((0, Class::MarketUnsubscribe)));
        let unsubscribe = request_market(&mut driver, 0, Class::MarketUnsubscribe, refresh);
        assert_eq!(unsubscribe.level, Level::None as u32);
        assert_ne!(original.request_id, unsubscribe.request_id);

        for disconnect in [
            market_status(&unsubscribe, StatusCode::Disconnected, Level::TradesBbaDom),
            MarketDataSubscriptionStatus {
                request_id: None,
                ..market_status(&unsubscribe, StatusCode::Disconnected, Level::None)
            },
        ] {
            driver.status(&disconnect, refresh, &mut no_output).unwrap();
            assert!(driver.contracts[0].occupies_slot());
            assert_eq!(driver.next(refresh), None);
        }

        let retry_at = refresh + CONTROL_TIMEOUT;
        driver.expire(retry_at, &mut no_output).unwrap();
        assert_eq!(driver.next(retry_at), Some((0, Class::MarketUnsubscribe)));
        let retry = request_market(&mut driver, 0, Class::MarketUnsubscribe, retry_at);
        assert_ne!(unsubscribe.request_id, retry.request_id);
        driver
            .status(
                &market_status(&retry, StatusCode::Disconnected, Level::None),
                retry_at,
                &mut no_output,
            )
            .unwrap();
        assert!(!driver.contracts[0].occupies_slot());
        assert_eq!(driver.next(retry_at), Some((0, Class::MarketSubscribe)));
        let renewed = activate(&mut driver, 0, retry_at);
        assert_ne!(renewed.request_id, retry.request_id);
        assert_eq!(renewed.contract_id, original.contract_id);
        assert_eq!(driver.next(retry_at), None);
    }

    #[test]
    fn loading_metadata_disconnect_waits_for_subscribed() {
        let now = Instant::now();
        let config = config();
        let mut driver = driver(&config, now);
        let id = begin_metadata(&mut driver, 0, now);
        ready_metadata(&mut driver, 1, now);
        activate(&mut driver, 1, now);
        let mut reason = None;
        driver
            .report(
                &metadata_status(id, InfoStatus::Disconnected, None),
                now,
                &mut |update| {
                    reason = Some(update.status.reason);
                    assert!(!update.status.dom_valid);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(reason, Some(Reason::MetadataDisconnected));
        assert_eq!(driver.next(now), None);

        let resume = now + Duration::from_secs(1);
        driver
            .report(
                &metadata_status(id, InfoStatus::Subscribed, Some(metadata(&driver, 0))),
                resume,
                &mut no_output,
            )
            .unwrap();
        assert_eq!(driver.next(resume), Some((0, Class::MarketSubscribe)));
        activate(&mut driver, 0, resume);
        assert!(apply_market(&mut driver, 1, resume, false, 2).is_some());
    }

    #[test]
    fn active_metadata_disconnect_retries_only_its_contract_when_slots_are_full() {
        let now = Instant::now();
        let config = config();
        let mut driver = driver(&config, now);
        let id = ready_metadata(&mut driver, 0, now);
        ready_metadata(&mut driver, 1, now);
        slots(&mut driver, 2);
        activate(&mut driver, 0, now);
        activate(&mut driver, 1, now);

        let disconnected = metadata_status(id, InfoStatus::Disconnected, None);
        driver
            .report(&disconnected, now, &mut |update| {
                assert_eq!(update.status.reason, Reason::MetadataDisconnected);
                assert!(!update.status.dom_valid);
                Ok(())
            })
            .unwrap();
        let duplicate = now + CONTROL_TIMEOUT - Duration::from_millis(1);
        driver
            .report(&disconnected, duplicate, &mut |_| {
                panic!("duplicate disconnect reset status")
            })
            .unwrap();
        assert!(apply_market(&mut driver, 1, duplicate, false, 2).is_some());
        assert_eq!(apply_market(&mut driver, 0, duplicate, true, 2), None);
        assert_eq!(driver.next(duplicate), None);

        let due = now + CONTROL_TIMEOUT;
        driver.expire(due, &mut no_output).unwrap();
        assert_eq!(driver.next(due), Some((0, Class::Contract)));
        let retry = driver
            .request(0, Class::Contract, due, &mut no_output)
            .unwrap();
        assert_eq!(retry.information_requests[0].id, id);
        assert_eq!(retry.information_requests[0].subscribe, Some(true));
        assert_eq!(
            retry.information_requests[0]
                .contract_metadata_request
                .as_ref()
                .unwrap()
                .contract_id,
            IDS[0]
        );
        assert!(driver.contracts[0].occupies_slot());
        assert_eq!(driver.next(due), None);

        let changed = ContractMetadata {
            tick_value: 2.0,
            ..metadata(&driver, 0)
        };
        driver
            .report(
                &metadata_status(id, InfoStatus::Update, Some(changed)),
                due,
                &mut no_output,
            )
            .unwrap();
        assert_eq!(apply_market(&mut driver, 0, due, true, 3), None);
        driver
            .report(
                &metadata_status(id, InfoStatus::Subscribed, None),
                due,
                &mut no_output,
            )
            .unwrap();
        assert!(apply_market(&mut driver, 0, due, true, 3).is_some());
        assert!(apply_market(&mut driver, 1, due, false, 3).is_some());
        assert_eq!(driver.next(due + REFRESH_GRACE), None);
    }

    #[test]
    fn repeated_malformed_resubscriptions_back_off_and_keep_other_contracts_live() {
        let now = Instant::now();
        let config = config();
        let mut driver = driver(&config, now);
        ready_metadata(&mut driver, 0, now);
        ready_metadata(&mut driver, 1, now);
        activate(&mut driver, 0, now);
        activate(&mut driver, 1, now);

        let mut observed = now;
        for delay in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
            assert_eq!(
                apply_market(&mut driver, 0, observed, false, -1),
                Some(Reason::Malformed)
            );
            let due = observed + Duration::from_secs(delay);
            let before = due - Duration::from_millis(1);
            driver.expire(before, &mut no_output).unwrap();
            assert!(apply_market(&mut driver, 1, before, false, 2).is_some());
            assert_eq!(driver.next(before), None);
            assert_eq!(driver.next(due), Some((0, Class::MarketUnsubscribe)));
            let unsubscribe = request_market(&mut driver, 0, Class::MarketUnsubscribe, due);
            driver
                .status(
                    &market_status(&unsubscribe, StatusCode::Success, Level::None),
                    due,
                    &mut no_output,
                )
                .unwrap();
            assert_eq!(driver.next(due), Some((0, Class::MarketSubscribe)));
            activate(&mut driver, 0, due);
            observed = due;
        }

        let recovered = observed + MAX_MALFORMED_BACKOFF;
        assert!(apply_market(&mut driver, 0, recovered, true, 2).is_some());
        assert_eq!(
            apply_market(&mut driver, 0, recovered, false, -1),
            Some(Reason::Malformed)
        );
        assert_eq!(
            driver.next(recovered + REFRESH_GRACE),
            Some((0, Class::MarketUnsubscribe))
        );
    }
}
