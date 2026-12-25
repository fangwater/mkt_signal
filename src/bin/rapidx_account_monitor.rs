use account_monitor_common::pm_forwarder::PmForwarder;
use anyhow::{bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use mkt_parsers::msg::basic_account_msg::{
    split_basic_account_event, BasicAccountEventMsg, BasicAccountEventType, BasicAccountRiskMsg,
    BasicAccountScope, BasicBalanceMsg, BasicPositionMsg,
};
use runtime_common::exchange::Exchange;
use runtime_common::execution_backend::{
    account_stream_slug, rapidx_exec_loan_disabled, ExecBackend,
};
use runtime_common::{hot_core, ws_connection::WsConnector};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;
use trade_engine::ltp_account::{account_events, PositionSnapshotState};
use trade_engine::ltp_facts::{lookback_ms, StatementFeed};
use trade_engine::ltp_finance::PortfolioFinancialSnapshot;
use trade_engine::ltp_order_stream::OrderStream;
use trade_engine::ltp_rest::{LtpBorrowingNotPermitted, LtpRestClient};
use trade_engine::ltp_snapshot::{AccountSnapshotState, RecoveryReadiness};
use trade_engine::ltp_ws::{LtpCredentials, LtpWsResponse, DEFAULT_WS_URL};

const HOUR_MS: i64 = 3_600_000;
/// Trades around the edge of a disconnect are read again; their IDs repeat.
const GAP_OVERLAP_MS: i64 = 60_000;

struct Forwarder {
    ipc: PmForwarder,
    statements: StatementFeed,
    orders: OrderStream,
    started_ms: i64,
    known_symbols: BTreeSet<String>,
    portfolio: String,
    exchange: &'static str,
    scope: BasicAccountScope,
    positions: PositionSnapshotState,
    assets: AccountSnapshotState,
    readiness: RecoveryReadiness,
    financial: PortfolioFinancialSnapshot,
    loan_disabled: bool,
    borrowing_not_permitted: bool,
    last_risk_timestamp: i64,
}

fn decode_private_push(payload: &str) -> Result<Option<Value>> {
    if payload.trim().is_empty() {
        return Ok(None);
    }
    serde_json::from_str(payload)
        .with_context(|| {
            format!(
                "decode RapidX private push len={} first_byte={:?}",
                payload.len(),
                payload.as_bytes().first().copied()
            )
        })
        .map(Some)
}

impl Forwarder {
    fn recovery_ready(&self) -> bool {
        self.readiness.is_ready(!self.loan_disabled)
            && (!self.loan_disabled || self.financial.has_zero_debt())
    }

    async fn process(
        &mut self,
        payload: &str,
        source: &str,
        snapshot_started_ms: Option<i64>,
    ) -> Result<()> {
        let Some(value) = decode_private_push(payload)? else {
            return Ok(());
        };
        let Some(channel) = value.get("channel").and_then(Value::as_str) else {
            return Ok(());
        };
        if matches!(channel, "Orders" | "Trades")
            && value["data"]["exchangeType"]
                .as_str()
                .is_some_and(|source| source != self.exchange)
        {
            return Ok(());
        }
        if matches!(channel, "Orders" | "Trades") {
            let events = if channel == "Orders" {
                self.orders.order(&value, Instant::now())?
            } else {
                match self.orders.trade(&value["data"], false, Instant::now()) {
                    Ok(events) => events,
                    Err(error) => {
                        // The order totals still account for its quantity.
                        log::error!("RapidX trade push not usable: {error:#}");
                        vec![]
                    }
                }
            };
            return self.send(events);
        }
        let observed_ms = chrono::Utc::now().timestamp_millis();
        self.financial.apply_account(
            &value,
            source == "rest_snapshot" && channel == "Assets",
            snapshot_started_ms.unwrap_or(observed_ms),
        )?;
        let mut events = account_events(&value, &self.portfolio, self.exchange)?;
        self.positions.reconcile(
            &mut events,
            source == "rest_snapshot" && channel == "Positions",
            snapshot_started_ms.unwrap_or(observed_ms),
        )?;
        if channel == "Assets" {
            events = self.assets.reconcile_assets_snapshot(
                self.scope,
                source == "rest_snapshot",
                &events,
                snapshot_started_ms.unwrap_or(observed_ms),
            )?;
        }
        if source == "rest_snapshot" {
            self.readiness.mark_complete(channel);
        }
        if self.loan_disabled && channel == "Assets" && !self.financial.has_zero_debt() {
            self.publish_invalid_risk()?;
        }
        for event in events.drain(..) {
            if let Some((BasicAccountEventType::AccountRisk, _, data)) =
                split_basic_account_event(&event)
            {
                let risk = BasicAccountRiskMsg::from_bytes(data)?;
                if risk.timestamp < self.last_risk_timestamp {
                    continue;
                }
                self.last_risk_timestamp = risk.timestamp;
            }
            if split_basic_account_event(&event)
                .is_some_and(|(kind, _, _)| kind == BasicAccountEventType::AccountRisk)
                && (!self.recovery_ready()
                    || (!self.loan_disabled
                        && self.financial.loan_status.as_deref() != Some("NORMAL"))
                    || self
                        .financial
                        .raw_account
                        .as_ref()
                        .and_then(|row| row["accountStatus"].as_str())
                        != Some("NORMAL")
                    || (channel == "MarginCall"
                        && value["data"]["accountStatus"].as_str() != Some("NORMAL")))
            {
                self.publish_invalid_risk()?;
                continue;
            }
            if !self.ipc.send_raw(&event) {
                bail!("RapidX account IPC delivery failed");
            }
        }
        if source == "ws" && matches!(channel, "Accounts" | "MarginCall") {
            self.publish_financial()?;
        }
        Ok(())
    }

    fn send(&mut self, events: Vec<bytes::Bytes>) -> Result<()> {
        for event in events {
            if !self.ipc.send_raw(&event) {
                bail!("RapidX order IPC delivery failed");
            }
        }
        Ok(())
    }

    /// Trades of one history window. Those from before this process started only
    /// name symbols the snapshot may clear.
    fn recovered(&mut self, rows: Vec<Value>) -> Result<()> {
        for row in &rows {
            if trade_time(row).is_some_and(|time| time >= self.started_ms) {
                match self.orders.trade(row, true, Instant::now()) {
                    Ok(events) => self.send(events)?,
                    Err(error) => log::error!("RapidX execution history row: {error:#}"),
                }
            }
            if let Some(symbol) = row["sym"].as_str() {
                if self.known_symbols.insert(symbol.to_string()) {
                    self.expect_symbol(symbol)?;
                }
            }
        }
        Ok(())
    }

    fn invalidate(&mut self) -> Result<()> {
        self.readiness = RecoveryReadiness::default();
        self.publish_invalid_risk()?;
        self.publish_financial()?;
        Ok(())
    }

    fn publish_financial(&mut self) -> Result<()> {
        let stored = self.statements.status();
        // A verified account snapshot is also useful while trading risk is held
        // at its fail-closed value. Keep its observation time across heartbeats.
        let equity = self
            .financial
            .total_equity
            .as_deref()
            .filter(|_| self.readiness.is_complete("Accounts"));
        let body = serde_json::to_vec(&json!({
            "portfolio":self.portfolio,"exchange":self.exchange,
            "published_ms":chrono::Utc::now().timestamp_millis(),
            "recovery_ready":self.recovery_ready(),
            "accounts_observed_ms":self.financial.source_observed_ms.get("Accounts"),
            "equity_usdt":equity,
            "borrowing_not_permitted":self.borrowing_not_permitted,
            "loan_disabled":self.loan_disabled,
            "frozen_margin":self.financial.frozen_margin,
            "statement_persistence_pending":stored.pending,
            "statement_history_end_ms":stored.history_end_ms,
        }))?;
        let event = BasicAccountEventMsg::create(
            BasicAccountEventType::RapidXFinancial,
            self.scope,
            body.into(),
        )
        .to_bytes();
        if !self.ipc.send_raw(&event) {
            bail!("RapidX financial IPC delivery failed");
        }
        Ok(())
    }

    fn publish_invalid_risk(&mut self) -> Result<()> {
        let risk = BasicAccountRiskMsg::ratio_only(chrono::Utc::now().timestamp_millis(), 0.0);
        let event = BasicAccountEventMsg::create(
            BasicAccountEventType::AccountRisk,
            self.scope,
            risk.to_bytes(),
        )
        .to_bytes();
        if !self.ipc.send_raw(&event) {
            bail!("RapidX account invalidation could not be delivered");
        }
        Ok(())
    }

    async fn apply_refresh(&mut self, refresh: Refresh) -> Result<()> {
        match refresh {
            Refresh::Account(payload, started_ms) => {
                self.process(&payload, "rest_snapshot", Some(started_ms))
                    .await?
            }
            Refresh::Financial(channel, response) => {
                let now = chrono::Utc::now().timestamp_millis();
                if channel == "LoanInfo" {
                    self.financial.apply_loan_info(&response, now)?;
                    self.borrowing_not_permitted = false;
                    if self.financial.loan_status.as_deref() != Some("NORMAL") {
                        self.publish_invalid_risk()?;
                    }
                } else {
                    self.financial.apply_loan_capacity(&response, now)?;
                }
                self.readiness.mark_complete(channel);
            }
            Refresh::BorrowingNotPermitted => {
                self.readiness.mark_incomplete("LoanInfo");
                self.financial.loan_status = None;
                if !std::mem::replace(&mut self.borrowing_not_permitted, true) {
                    log::warn!(
                        "RapidX margin borrowing not permitted; account observation continues"
                    );
                    self.publish_invalid_risk()?;
                }
            }
        }
        self.publish_financial()
    }

    fn expire_orders(&mut self) -> Result<()> {
        let events = self.orders.expire(Instant::now())?;
        self.send(events)
    }

    /// A position closed while the monitor was down is missing from the next
    /// complete snapshot. Its trade names it, so that snapshot can clear it.
    fn expect_symbol(&mut self, symbol: &str) -> Result<()> {
        for event in possible_leftovers(symbol, self.scope) {
            self.assets.observe(&event)?;
            if is_position(&event) {
                self.positions.reconcile(&mut vec![event], false, 0)?;
            }
        }
        Ok(())
    }
}

fn trade_time(row: &Value) -> Option<i64> {
    row["createAt"].as_str()?.parse().ok()
}

fn is_position(event: &[u8]) -> bool {
    split_basic_account_event(event)
        .is_some_and(|(kind, _, _)| kind == BasicAccountEventType::PositionUpdate)
}

/// Zero-time entries for everything a `VENUE_BUSINESS_BASE_QUOTE` trade can leave.
fn possible_leftovers(symbol: &str, scope: BasicAccountScope) -> Vec<bytes::Bytes> {
    let parts: Vec<_> = symbol.split('_').collect();
    let [venue, business, base, quote] = parts[..] else {
        return vec![];
    };
    if business != "PERP" {
        return [base, quote]
            .map(|coin| {
                BasicAccountEventMsg::create(
                    BasicAccountEventType::BalanceUpdate,
                    scope,
                    BasicBalanceMsg::create(0, coin.into(), 0.0).to_bytes(),
                )
                .to_bytes()
            })
            .into();
    }
    let inst = if venue == "OKX" {
        format!("{base}-{quote}-SWAP")
    } else {
        format!("{base}{quote}")
    };
    ['N', 'L', 'S']
        .map(|side| {
            BasicAccountEventMsg::create(
                BasicAccountEventType::PositionUpdate,
                scope,
                BasicPositionMsg::create(0, inst.clone(), side, 0.0).to_bytes(),
            )
            .to_bytes()
        })
        .into()
}

enum Refresh {
    Account(String, i64),
    Financial(&'static str, Value),
    BorrowingNotPermitted,
}

impl Refresh {
    fn loan_info(response: Result<Value>) -> Result<Self> {
        match response {
            Ok(value) => Ok(Self::Financial("LoanInfo", value)),
            Err(error) if error.is::<LtpBorrowingNotPermitted>() => Ok(Self::BorrowingNotPermitted),
            Err(error) => Err(error),
        }
    }
}

async fn refresh_accounts(
    rest: LtpRestClient,
    exchange: &'static str,
    loan_disabled: bool,
    tx: tokio::sync::mpsc::Sender<Result<Refresh>>,
) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut index = 0usize;
    let channel_count = if loan_disabled { 3 } else { 5 };
    loop {
        tick.tick().await;
        let started_ms = chrono::Utc::now().timestamp_millis();
        let result = match index {
            0..=2 => {
                let channel = ["Assets", "Positions", "Accounts"][index];
                match tokio::time::timeout(
                    Duration::from_secs(20),
                    rest.fetch_account_push(channel, exchange),
                )
                .await
                {
                    Ok(result) => result.map(|value| Refresh::Account(value, started_ms)),
                    Err(error) => Err(error).context("RapidX complete account snapshot deadline"),
                }
            }
            3 => Refresh::loan_info(rest.fetch_loan_info().await),
            _ => rest
                .fetch_loan_capacity(exchange)
                .await
                .map(|value| Refresh::Financial("LoanCapacity", value)),
        };
        let failed = result.is_err();
        if tx.send(result).await.is_err() || failed {
            return;
        }
        index = (index + 1) % channel_count;
    }
}

/// Reads the trades between two connections once. Nothing polls afterwards.
async fn read_gap(
    rest: LtpRestClient,
    exchange: &'static str,
    mut begin: i64,
    tx: tokio::sync::mpsc::Sender<Vec<Value>>,
) {
    let end = chrono::Utc::now().timestamp_millis();
    let mut retry = Duration::from_secs(3);
    while begin < end {
        let until = (begin + HOUR_MS).min(end);
        match rest.fetch_transaction_history(exchange, begin, until).await {
            Ok(mut rows) => {
                rows.sort_by_key(trade_time);
                if tx.send(rows).await.is_err() {
                    return;
                }
                begin = until;
                retry = Duration::from_secs(3);
                // The venue allows 5 execution queries per 10 seconds.
                tokio::time::sleep(Duration::from_millis(2100)).await;
            }
            Err(error) => {
                log::warn!("RapidX trades of the gap failed, retrying in {retry:?}: {error:#}");
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(Duration::from_secs(60));
            }
        }
    }
}

pub async fn run(
    exchange: Exchange,
    local_ip: Option<String>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    if ExecBackend::for_exchange(exchange)? != ExecBackend::Ltp {
        bail!("rapidx_account_monitor requires the RapidX execution backend for its exchange");
    }
    let loan_disabled = rapidx_exec_loan_disabled(exchange)?;
    if loan_disabled {
        log::info!("RapidX Exec loan disabled; using account and asset snapshots for debt checks");
    }
    let local_ip = match local_ip {
        Some(ip) => ip,
        None if runtime_common::mkt_cfg::find_trade_engine_local_cfg_path()?.is_some() => {
            runtime_common::mkt_cfg::load_primary_local_ip_from_trade_engine_sync()?.0
        }
        None => "0.0.0.0".into(),
    };
    let rest = LtpRestClient::from_env_with_local_ip(Some(
        local_ip
            .parse()
            .context("invalid account monitor source IP")?,
    ))?;
    let credentials = LtpCredentials::from_env()?;
    let slug = account_stream_slug(exchange)?;
    let wire_exchange = if exchange == Exchange::Binance {
        "BINANCE"
    } else {
        "OKX"
    };
    let started_ms = chrono::Utc::now().timestamp_millis();
    let mut forwarder = Forwarder {
        ipc: PmForwarder::new_non_overflowing(&slug)?,
        statements: StatementFeed::start(rest.clone(), wire_exchange).await?,
        orders: OrderStream::new(rest.portfolio_id().to_string(), wire_exchange, started_ms),
        started_ms,
        known_symbols: BTreeSet::new(),
        portfolio: rest.portfolio_id().to_string(),
        exchange: wire_exchange,
        scope: if exchange == Exchange::Binance {
            BasicAccountScope::BinanceUnified
        } else {
            BasicAccountScope::OkexUnified
        },
        positions: PositionSnapshotState::default(),
        assets: AccountSnapshotState::default(),
        readiness: RecoveryReadiness::default(),
        loan_disabled,
        financial: PortfolioFinancialSnapshot::new(
            rest.portfolio_id().into(),
            wire_exchange.into(),
        )?,
        borrowing_not_permitted: false,
        last_risk_timestamp: 0,
    };
    let url = std::env::var("LTP_WS_URL").unwrap_or_else(|_| DEFAULT_WS_URL.to_string());
    let mut financial_tick = tokio::time::interval(Duration::from_secs(5));
    financial_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut order_tick = tokio::time::interval(Duration::from_millis(100));
    order_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut shutdown = false;
    // Trades up to here were received or read from history.
    let mut covered_ms = started_ms - lookback_ms()?;
    loop {
        forwarder.invalidate()?;
        let connect = tokio::time::timeout(
            Duration::from_secs(15),
            WsConnector::connect_with_local_ip_raw(&url, &local_ip),
        );
        tokio::pin!(connect);
        let connection = loop {
            tokio::select! {
                result = &mut connect => break Some(result),
                _ = order_tick.tick() => forwarder.expire_orders()?,
                _ = financial_tick.tick() => forwarder.publish_financial()?,
                _ = stop.changed() => break None,
            }
        };
        let Some(connection) = connection else {
            break;
        };
        if let Ok(Ok(connection)) = connection {
            let mut ws = connection.ws_stream.lock().await;
            let mut workers = Vec::new();
            let session: Result<()> = async {
                ws.send(Message::Text(credentials.build_login_payload(false)?)).await?;
                let login = tokio::time::timeout(Duration::from_secs(10), ws.next()).await?
                    .context("RapidX login connection closed")??;
                let response = LtpWsResponse::from_json_str(login.to_text()?).context("invalid RapidX login response")?;
                if !response.is_login() || !response.is_success() { bail!("RapidX account login rejected"); }
                log::info!("RapidX account websocket login successful exchange={wire_exchange}");
                let (tx, mut rx) = tokio::sync::mpsc::channel(8);
                workers.push(hot_core::spawn(refresh_accounts(rest.clone(), wire_exchange, loan_disabled, tx)));
                let (gap_tx, mut gap_rx) = tokio::sync::mpsc::channel(1);
                workers.push(hot_core::spawn(read_gap(rest.clone(), wire_exchange, covered_ms, gap_tx)));
                let mut gap_open = true;
                let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
                heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut waiting_pong = false;
                loop {
                    tokio::select! {
                        _ = stop.changed() => { return Ok(()); }
                        message = ws.next() => {
                            match message.context("RapidX account disconnected")?? {
                                Message::Text(text) => {
                                    if trade_engine::ltp_ws::is_text_pong(&text) { waiting_pong = false; }
                                    else { forwarder.process(&text, "ws", None).await?; }
                                }
                                Message::Binary(bytes) => {
                                    let text = std::str::from_utf8(&bytes)?;
                                    if trade_engine::ltp_ws::is_text_pong(text) { waiting_pong = false; }
                                    else { forwarder.process(text, "ws", None).await?; }
                                },
                                Message::Ping(bytes) => ws.send(Message::Pong(bytes)).await?,
                                Message::Close(_) => bail!("RapidX account websocket closed"),
                                _ => {}
                            }
                        }
                        update = rx.recv() => forwarder.apply_refresh(update.context("RapidX recovery worker stopped")??).await?,
                        rows = gap_rx.recv(), if gap_open => match rows {
                            Some(rows) => forwarder.recovered(rows)?,
                            None => {
                                gap_open = false;
                                covered_ms = chrono::Utc::now().timestamp_millis() - GAP_OVERLAP_MS;
                            }
                        },
                        _ = order_tick.tick() => forwarder.expire_orders()?,
                        _ = financial_tick.tick() => forwarder.publish_financial()?,
                        _ = heartbeat.tick() => {
                            if waiting_pong { bail!("RapidX account heartbeat expired"); }
                            if !gap_open {
                                // Everything before the last answered ping has arrived.
                                covered_ms = chrono::Utc::now().timestamp_millis() - GAP_OVERLAP_MS;
                            }
                            ws.send(Message::Text("ping".into())).await?;
                            waiting_pong = true;
                        }
                    }
                }
            }.await;
            for worker in workers {
                worker.abort();
                let _ = worker.await;
            }
            forwarder.invalidate()?;
            let _ = ws.close(None).await;
            if session.is_ok() {
                break;
            }
            log::warn!(
                "RapidX account session ended; refreshing on reconnect: {:#}",
                session.unwrap_err()
            );
        } else {
            log::warn!("RapidX account connection unavailable");
        }
        let backoff = tokio::time::sleep(Duration::from_secs(3));
        tokio::pin!(backoff);
        loop {
            tokio::select! {
                _ = stop.changed() => { shutdown = true; break; },
                _ = &mut backoff => break,
                _ = order_tick.tick() => forwarder.expire_orders()?,
                _ = financial_tick.tick() => forwarder.publish_financial()?,
            }
        }
        if shutdown {
            break;
        }
    }
    forwarder.statements.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loan_permission_denial_does_not_end_account_refresh() {
        assert!(matches!(
            Refresh::loan_info(Err(LtpBorrowingNotPermitted.into())),
            Ok(Refresh::BorrowingNotPermitted)
        ));
        assert!(matches!(
            Refresh::loan_info(Ok(json!({"code": 200000}))),
            Ok(Refresh::Financial("LoanInfo", _))
        ));
        assert!(Refresh::loan_info(Err(anyhow::anyhow!("financial HTTP failure"))).is_err());
    }

    #[test]
    fn empty_private_frames_are_ignored() {
        assert!(decode_private_push("").unwrap().is_none());
        assert!(decode_private_push(" \r\n\t").unwrap().is_none());
    }

    #[test]
    fn nonempty_invalid_private_frames_still_fail() {
        assert!(decode_private_push("not-json").is_err());
    }

    #[test]
    fn a_position_closed_while_down_is_cleared_by_the_first_snapshot() {
        let mut positions = PositionSnapshotState::default();
        for event in possible_leftovers("BINANCE_PERP_XAU_USDT", BasicAccountScope::BinanceUnified)
        {
            positions.reconcile(&mut vec![event], false, 0).unwrap();
        }
        let mut cleared = vec![];
        positions.reconcile(&mut cleared, true, 200).unwrap();
        let sides: Vec<_> = cleared
            .iter()
            .filter(|event| is_position(event))
            .map(|event| {
                let (_, _, data) = split_basic_account_event(event).unwrap();
                let position = BasicPositionMsg::from_bytes(data).unwrap();
                assert_eq!(position.inst_id, "XAUUSDT");
                assert_eq!((position.timestamp, position.position_amount), (200, 0.0));
                position.position_side
            })
            .collect();
        assert_eq!(sides.len(), 3);
    }
}
