//! Read-only CQG positions and account summary connection.

mod state;

use crate::pm_forwarder::PmForwarder;
use anyhow::{ensure, Context, Result};
use cqg::{
    config::Config,
    contract::metadata_request,
    limits::{Class, Limits},
    proto::{
        metadata_2::ExchangeMetadataRequest,
        trade_routing_2::trade_subscription_status::StatusCode,
        user_session_2::user_message::MessageType,
        web_api_2::{ClientMsg, InformationReport, InformationRequest, ServerMsg},
    },
    session,
    trade_session::{
        Subscription, TradeSession, ACCOUNT_SUMMARY, LIMITS_ID, POSITIONS, SUBSCRIPTION_ID,
    },
    transport::{RestartRequired, Transport, CONTROL_TIMEOUT},
};
use mkt_parsers::msg::cqg_account_msg::{
    CqgAccountEvent::{self, AccountSummary, Positions as PositionEvent},
    CqgAccountMsg, CqgPositionUpdate as PositionUpdate, CqgSummaryUpdate as SummaryUpdate,
};
use state::{Positions, Summary};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    time::{Duration, Instant},
};
use symbol_utils::time_util::get_timestamp_us;
use uuid::Uuid;

const EXCHANGE_INFO_ID: u32 = 4;
const METADATA_BATCH: usize = 64;

pub async fn run(config: &Config, shutdown: impl Future<Output = ()>) -> Result<()> {
    let mut ipc = PmForwarder::new_non_overflowing_bounded("cqg")?;
    let socket = Transport::connect(&config.url).await?;
    run_connected(config, socket, |bytes| ipc.send_raw(bytes), shutdown).await
}

async fn run_connected(
    config: &Config,
    mut socket: Transport,
    send: impl FnMut(&[u8]) -> bool,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let mut output = Output {
        account_id: config.account,
        epoch: Uuid::new_v4().simple().to_string(),
        sequence: 0,
        send,
    };
    output.invalidate()?;
    let result = async {
        let first = socket.logon(&config.logon).await?;
        let session = TradeSession::from_logon(
            &first,
            config.account,
            Subscription::AccountMonitor,
            Instant::now(),
        )?;
        Monitor::new(config, session)
            .drive(first, &mut socket, &mut output, shutdown)
            .await
    }
    .await;
    let invalidation = output.invalidate();
    // Publication failure takes precedence over a reconnectable WSS failure.
    invalidation.and(result)
}

struct Output<F> {
    account_id: i32,
    epoch: String,
    sequence: u64,
    send: F,
}

impl<F: FnMut(&[u8]) -> bool> Output<F> {
    fn publish(&mut self, observed_us: i64, event: CqgAccountEvent) -> Result<()> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("CQG IPC sequence exhausted")?;
        let bytes = CqgAccountMsg {
            account_id: self.account_id,
            epoch: self.epoch.clone(),
            sequence: self.sequence,
            observed_us,
            event,
        }
        .to_bytes()?;
        ensure!(
            (self.send)(&bytes),
            "CQG account IPC publication failed at sequence {}",
            self.sequence
        );
        Ok(())
    }

    fn invalidate(&mut self) -> Result<()> {
        let now_us = get_timestamp_us();
        let positions = self.publish(now_us, PositionEvent(PositionUpdate::Invalidated));
        let summary = self.publish(now_us, AccountSummary(SummaryUpdate::Invalidated));
        positions.and(summary)
    }
}

struct Monitor<'a> {
    config: &'a Config,
    session: TradeSession,
    limits: Limits,
    control: VecDeque<(Class, ClientMsg, Instant)>,
    listing_seen: bool,
    listing_deadline: Option<Instant>,
    positions: Positions,
    summary: Summary,
    last_positions: Option<BTreeMap<String, i64>>,
    last_summary: Option<SummaryUpdate>,
    next_id: u32,
    requested_metadata: HashMap<u32, u32>,
    metadata_deadline: Option<Instant>,
}

impl<'a> Monitor<'a> {
    fn new(config: &'a Config, session: TradeSession) -> Self {
        let now = Instant::now();
        let mut limits = Limits::default();
        limits.written(Class::Control, now);
        let mut control: VecDeque<_> = [Class::Account, Class::Information]
            .into_iter()
            .zip(TradeSession::startup_requests())
            .map(|(class, request)| (class, info(request), now + CONTROL_TIMEOUT))
            .collect();
        control.push_back((
            Class::Information,
            info(InformationRequest {
                id: EXCHANGE_INFO_ID,
                exchange_metadata_request: Some(ExchangeMetadataRequest {}),
                ..Default::default()
            }),
            now + CONTROL_TIMEOUT,
        ));
        Self {
            config,
            session,
            limits,
            control,
            listing_seen: false,
            listing_deadline: Some(now + CONTROL_TIMEOUT),
            positions: Positions::default(),
            summary: Summary::default(),
            last_positions: None,
            last_summary: None,
            next_id: EXCHANGE_INFO_ID,
            requested_metadata: HashMap::new(),
            metadata_deadline: None,
        }
    }

    async fn drive(
        &mut self,
        first: ServerMsg,
        socket: &mut Transport,
        output: &mut Output<impl FnMut(&[u8]) -> bool>,
        shutdown: impl Future<Output = ()>,
    ) -> Result<()> {
        self.frame(first, output)?;
        self.flush(socket).await?;
        tokio::pin!(shutdown);
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    if self.limits.retry_at(Class::Control, Instant::now()).is_none() {
                        let _ = tokio::time::timeout(Duration::from_secs(2), async {
                            socket.send(&session::logoff()).await?;
                            loop {
                                if socket.receive().await?.logged_off.is_some() {
                                    return Ok::<_, RestartRequired>(());
                                }
                            }
                        }).await;
                    }
                    return Ok(());
                }
                _ = interval.tick() => {
                    let now = Instant::now();
                    if self.listing_deadline.is_some_and(|deadline| now >= deadline) {
                        return Err(RestartRequired("exchange metadata timed out").into());
                    }
                    if let Some(ping) = self.session.tick(now, get_timestamp_us())? {
                        self.control.push_back((Class::Control, ping, now + CONTROL_TIMEOUT));
                    }
                }
                incoming = socket.receive() => self.frame(incoming?, output)?,
            }
            self.flush(socket).await?;
        }
    }

    fn frame(
        &mut self,
        mut frame: ServerMsg,
        output: &mut Output<impl FnMut(&[u8]) -> bool>,
    ) -> Result<()> {
        if frame
            .user_messages
            .iter()
            .any(|message| message.message_type == MessageType::CriticalError as u32)
        {
            return Err(RestartRequired("critical server notice invalidated account state").into());
        }
        let now = Instant::now();
        let observed_us = get_timestamp_us();
        let disconnected = self.session.accepts_updates()
            && frame.trade_subscription_statuses.iter().any(|status| {
                status.id == SUBSCRIPTION_ID
                    && status.status_code == StatusCode::Disconnected as u32
            });
        for message in self.session.control(&frame, now, observed_us)? {
            if message.pong.is_some() {
                self.control
                    .push_front((Class::Pong, message, now + CONTROL_TIMEOUT));
            } else {
                self.control
                    .push_back((Class::TradeSubscription, message, now + CONTROL_TIMEOUT));
            }
        }
        if disconnected {
            let positions_live = self.last_positions.take().is_some();
            let summary_live = self.last_summary.take().is_some();
            if positions_live || summary_live {
                output.invalidate()?;
            }
        }
        self.ingest(&mut frame)
            .map_err(|error| error.context(RestartRequired("invalid account observations")))?;
        self.publish(output, observed_us)
    }

    fn ingest(&mut self, frame: &mut ServerMsg) -> Result<()> {
        let position_complete = self.session.scope_complete(POSITIONS);
        let summary_complete = self.session.scope_complete(ACCOUNT_SUMMARY);
        if self.session.accepts_updates() {
            let positions = frame
                .position_statuses
                .iter()
                .filter(|status| status.subscription_ids.contains(&SUBSCRIPTION_ID));
            for status in positions.clone() {
                ensure!(
                    status.account_id == self.config.account,
                    "CQG position account mismatch"
                );
                if let Some(metadata) = &status.contract_metadata {
                    self.positions.metadata(metadata, &self.config.exchanges)?;
                }
            }
            // A colocated order can carry shared metadata. Its order facts stay on cqg_orders.
            for metadata in frame
                .order_statuses
                .iter()
                .filter(|order| order.account_id == self.config.account)
                .flat_map(|order| &order.contract_metadata)
            {
                self.positions.metadata(metadata, &self.config.exchanges)?;
            }
            for status in positions {
                self.positions.ingest(status, position_complete)?;
            }
            for status in frame
                .account_summary_statuses
                .drain(..)
                .filter(|status| status.subscription_ids.contains(&SUBSCRIPTION_ID))
            {
                ensure!(
                    status.account_id == Some(self.config.account),
                    "CQG summary account mismatch"
                );
                self.summary.ingest(status, summary_complete)?;
            }
        }
        for report in &frame.information_reports {
            self.report(report)?;
        }
        self.session.finish_frame(frame);
        if !position_complete && self.session.scope_complete(POSITIONS) {
            self.positions.finish_snapshot();
        }
        if !summary_complete && self.session.scope_complete(ACCOUNT_SUMMARY) {
            self.summary.finish_snapshot();
        }
        Ok(())
    }

    fn report(&mut self, report: &InformationReport) -> Result<()> {
        if report.id == LIMITS_ID && matches!(report.status_code, 0 | 1 | 3) {
            if let Some(limits) = &report.api_limit_report {
                self.limits.apply(limits);
            }
        } else if report.id == EXCHANGE_INFO_ID {
            ensure!(
                report.status_code == 0,
                "CQG exchange metadata failed ({})",
                report.status_code
            );
            let listing = report
                .exchange_metadata_report
                .as_ref()
                .context("missing CQG ExchangeMetadataReport")?;
            for exchange in listing
                .exchange_metadata
                .iter()
                .filter(|entry| entry.exchange_id == Some(self.config.exchange_id))
            {
                self.config.exchanges.validate_exchange_metadata(exchange)?;
                self.listing_seen = true;
            }
            if report.is_report_complete() {
                ensure!(self.listing_seen, "configured CQG listing venue is absent");
                self.listing_deadline = None;
            }
        } else if let Some(&id) = self.requested_metadata.get(&report.id) {
            if matches!(report.status_code, 0 | 1 | 3) {
                if let Some(metadata) = report
                    .contract_metadata_report
                    .as_ref()
                    .and_then(|report| report.contract_metadata.as_ref())
                {
                    ensure!(
                        metadata.contract_id == id,
                        "CQG position metadata ID mismatch"
                    );
                    self.positions.metadata(metadata, &self.config.exchanges)?;
                }
            }
            if report.is_report_complete() || report.status_code >= 100 {
                self.requested_metadata.remove(&report.id);
                ensure!(
                    self.positions.knows(id),
                    "CQG metadata unavailable for contract ID {id}"
                );
            }
        }
        Ok(())
    }

    fn publish(
        &mut self,
        output: &mut Output<impl FnMut(&[u8]) -> bool>,
        observed_us: i64,
    ) -> Result<()> {
        if self.session.scope_ready(POSITIONS)
            && self.listing_deadline.is_none()
            && self.positions.missing_ids().next().is_none()
        {
            let net = self
                .positions
                .net()
                .map_err(|error| error.context(RestartRequired("invalid net position")))?;
            if let Some(last) = &self.last_positions {
                for (contract, &net_contracts) in &net {
                    if last.get(contract) != Some(&net_contracts) {
                        output.publish(
                            observed_us,
                            PositionEvent(PositionUpdate::Delta {
                                contract: contract.clone(),
                                net_contracts,
                            }),
                        )?;
                    }
                }
            } else {
                output.publish(
                    observed_us,
                    PositionEvent(PositionUpdate::SnapshotBegin {
                        venue: self.config.venue.as_str().into(),
                    }),
                )?;
                for (contract, &net_contracts) in &net {
                    output.publish(
                        observed_us,
                        PositionEvent(PositionUpdate::SnapshotRow {
                            contract: contract.clone(),
                            net_contracts,
                        }),
                    )?;
                }
                let missing_is_zero = self.session.account().is_some_and(|account| {
                    account.cleared_by_statements()
                        && !account.is_omnibus()
                        && !account.is_group_member()
                        && account.account_group_info.is_none()
                        && !account.is_managed_account()
                        && !account.force_care_orders()
                        && !account.allow_external_accounts()
                });
                output.publish(
                    observed_us,
                    PositionEvent(PositionUpdate::SnapshotComplete { missing_is_zero }),
                )?;
            }
            self.last_positions = Some(net);
        } else if self.last_positions.take().is_some() {
            output.publish(observed_us, PositionEvent(PositionUpdate::Invalidated))?;
        }
        if self.session.scope_ready(ACCOUNT_SUMMARY) {
            let current = self.summary.delta();
            let update = match &self.last_summary {
                None => Some(self.summary.snapshot()),
                Some(last) if *last != current => Some(current.clone()),
                _ => None,
            };
            if let Some(update) = update {
                output.publish(observed_us, AccountSummary(update))?;
                self.last_summary = Some(current);
            }
        }
        Ok(())
    }

    async fn flush(&mut self, socket: &mut Transport) -> Result<()> {
        while let Some((class, _, deadline)) = self.control.front() {
            let now = Instant::now();
            if now >= *deadline {
                return Err(RestartRequired("account control send quota timed out").into());
            }
            if self.limits.retry_at(*class, now).is_some() || !self.limits.slot_available(*class, 0)
            {
                return Ok(());
            }
            if let Some((class, message, _)) = self.control.pop_front() {
                self.limits.written(class, now);
                socket.send(&message).await?;
                if class == Class::TradeSubscription {
                    self.session.subscription_written();
                }
            }
        }

        let now = Instant::now();
        self.requested_metadata
            .retain(|_, id| !self.positions.knows(*id));
        if self.positions.missing_ids().next().is_none() {
            self.metadata_deadline = None;
            return Ok(());
        }
        if now >= *self.metadata_deadline.get_or_insert(now + CONTROL_TIMEOUT) {
            return Err(RestartRequired("position metadata timed out").into());
        }
        let pending: HashSet<_> = self.requested_metadata.values().copied().collect();
        let missing: Vec<_> = self
            .positions
            .missing_ids()
            .filter(|id| !pending.contains(id))
            .take(METADATA_BATCH.saturating_sub(pending.len()))
            .collect();
        for id in missing {
            let now = Instant::now();
            if self.limits.retry_at(Class::Contract, now).is_some() {
                break;
            }
            self.next_id = self
                .next_id
                .checked_add(1)
                .context("CQG metadata request IDs exhausted")?;
            let mut request = metadata_request(id, false);
            request.id = self.next_id;
            self.requested_metadata.insert(request.id, id);
            self.limits.written(Class::Contract, now);
            socket.send(&info(request)).await?;
        }
        Ok(())
    }
}

fn info(request: InformationRequest) -> ClientMsg {
    ClientMsg {
        information_requests: vec![request],
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
