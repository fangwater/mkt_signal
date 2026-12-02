#[path = "binance_account_monitor/coin_snapshot.rs"]
mod coin_snapshot;
use account_common::{init_binance_account_mode, BinanceAccountMode};
use account_monitor_common::binance_spot_ws_api_user_stream::BinanceSpotWsApiUserDataConnection;
use account_monitor_common::binance_user_stream::{
    BinanceUserDataConnection, SessionRestartPolicy,
};
use account_monitor_common::listen_key::BinanceListenKeyService;
use account_monitor_common::pm_forwarder::PmForwarder;
use anyhow::{Context, Result};
use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use log::{debug, error, info, warn};
use mkt_parsers::account_event::binance_basic_account_event_parser::BinanceBasicAccountEventParser;
use mkt_parsers::account_event::{
    binance_order_dedup_key, AccountEventSink, Parser as AccountEventParser,
};
use mkt_parsers::msg::basic_account_msg::{
    get_basic_event_type, split_basic_account_event, BasicAccountEventMsg, BasicAccountEventType,
    BasicAccountRiskMsg, BasicAccountScope, BasicBalanceMsg, BasicBorrowInterestMsg,
    BasicPositionMsg, BasicTradeLiteMsg, BasicUmUnrealizedMsg, BinanceBasicOrderMsg,
    BinanceStdUmWalletSnapshotMsg,
};
use order_common::Side;
use order_common::{ExecutionType, OrderStatus};
use reqwest::Client;
use runtime_common::affinity::maybe_pin_current_thread;
use runtime_common::mkt_cfg::{
    binance_um_ip_whitelist_mode_enabled,
    load_trade_engine_local_ip_config_preferring_trade_engine,
    validate_binance_um_whitelist_ip_config,
};
use runtime_common::ws_connection::{MktConnection, MktConnectionHandler, WsConnector};
use serde::Deserialize;
use sha2::Sha256;
use std::cell::RefCell;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::collections::{HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, UdpSocket};
use std::time::Duration;
use tokio::signal;
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use trade_engine::binance_fix::{spawn_binance_spot_fix_er_listener, BinanceSpotFixConfig};
use trade_engine::query_parsers::binance_pm_account_risk::parse_binance_pm_account_risk;
use trade_engine::query_parsers::binance_pm_balance_snapshot::parse_binance_pm_balance_snapshot;
use trade_engine::query_parsers::binance_spot_account_snapshot_std::parse_binance_spot_account_snapshot_std;
use trade_engine::query_parsers::binance_um_account_snapshot::{
    parse_binance_um_account_risk_std, parse_binance_um_account_snapshot,
    parse_binance_um_account_snapshot_std,
};
use trade_engine::query_parsers::binance_um_balance_snapshot_std::parse_binance_um_balance_snapshot_std;
use url::form_urlencoded;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_BINANCE_PM_SNAPSHOT_POLL_INTERVAL_SECS: u64 = 30;

#[derive(Parser, Debug)]
#[command(name = "binance_account_monitor")]
#[command(about = "Binance account monitor")]
struct Args {
    /// Bind the main runtime thread to a CPU core. Falls back to ACCOUNT_MONITOR_CORE.
    #[arg(long)]
    core: Option<usize>,
}

struct DirectAccountForwarder {
    forwarder: PmForwarder,
    deduper: AccountEventDeduper,
    exec_venue: Option<order_common::TradingVenue>,
}

thread_local! {
    static DIRECT_FORWARDER: RefCell<Option<DirectAccountForwarder>> = const { RefCell::new(None) };
}

#[derive(Clone, Copy)]
struct DirectAccountEventSink;

impl AccountEventSink for DirectAccountEventSink {
    fn emit(&self, msg: Bytes) -> bool {
        emit_direct_account_event(msg, None)
    }

    fn emit_with_dedup_key(&self, msg: Bytes, dedup_key: u64) -> bool {
        emit_direct_account_event(msg, Some(dedup_key))
    }
}

fn emit_direct_account_event(msg: Bytes, dedup_key: Option<u64>) -> bool {
    DIRECT_FORWARDER.with(|cell| {
        let mut state = cell.borrow_mut();
        let Some(state) = state.as_mut() else {
            return false;
        };
        if state
            .exec_venue
            .is_some_and(|venue| !exec_account_event_allowed(venue, &msg))
        {
            return true;
        }
        let should_forward = match dedup_key {
            Some(key) => state.deduper.should_forward_key(key),
            None => state.deduper.should_forward(&msg),
        };
        if should_forward {
            let sent = state.forwarder.send_raw(&msg);
            log_parsed_event(&msg);
            sent
        } else {
            true
        }
    })
}

fn init_direct_forwarder(exchange: &str) -> Result<()> {
    let state = DirectAccountForwarder {
        forwarder: PmForwarder::new(exchange)?,
        deduper: AccountEventDeduper::new(8192),
        exec_venue: runtime_common::exec_market::configured_venue()?,
    };
    DIRECT_FORWARDER.with(|cell| {
        *cell.borrow_mut() = Some(state);
    });
    Ok(())
}

fn forward_account_event(msg: Bytes) -> bool {
    DirectAccountEventSink.emit(msg)
}

fn log_forwarder_stats() {
    DIRECT_FORWARDER.with(|cell| {
        if let Some(state) = cell.borrow_mut().as_mut() {
            state.forwarder.log_stats();
        }
    });
}

fn env_flag_enabled(name: &str) -> bool {
    std::env::var(name).ok().is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn configured_venue_values() -> Vec<String> {
    [
        "OPEN_VENUE",
        "HEDGE_VENUE",
        "EXEC_VENUE",
        "EXEC_START_VENUE",
        "VENUE",
    ]
    .into_iter()
    .filter_map(|name| std::env::var(name).ok())
    .map(|value| value.trim().to_ascii_lowercase().replace('_', "-"))
    .filter(|value| !value.is_empty())
    .collect()
}

fn coin_futures_enabled(configured_venues: &[String]) -> bool {
    if let Ok(Some(venue)) = runtime_common::exec_market::configured_venue() {
        return venue == order_common::TradingVenue::BinanceCoinFutures;
    }
    if env_flag_enabled("BINANCE_ENABLE_COIN_FUTURES") {
        return true;
    }
    configured_venues
        .iter()
        .any(|value| value.contains("binance-coin-futures"))
}

fn exec_account_event_allowed(venue: order_common::TradingVenue, msg: &[u8]) -> bool {
    let Some((kind, scope, payload)) = split_basic_account_event(msg) else {
        return false;
    };
    let coin = venue == order_common::TradingVenue::BinanceCoinFutures;
    match kind {
        BasicAccountEventType::OrderUpdate => {
            BinanceBasicOrderMsg::from_bytes(payload).is_ok_and(|order| {
                order.venue
                    == if coin {
                        BinanceBasicOrderMsg::VENUE_CM
                    } else {
                        BinanceBasicOrderMsg::VENUE_UM
                    }
            })
        }
        BasicAccountEventType::TradeUpdateLite => {
            !coin
                && matches!(
                    scope,
                    BasicAccountScope::BinanceUnified | BasicAccountScope::BinanceStdUm
                )
        }
        BasicAccountEventType::PositionUpdate
        | BasicAccountEventType::UnrealizedPnlUpdate
        | BasicAccountEventType::BinanceStdUmWalletSnapshot => {
            if coin {
                matches!(
                    scope,
                    BasicAccountScope::BinanceStdCm | BasicAccountScope::BinanceUnifiedCm
                )
            } else {
                matches!(
                    scope,
                    BasicAccountScope::BinanceStdUm | BasicAccountScope::BinanceUnified
                )
            }
        }
        // Unified collateral/debt/risk must remain available to both isolated markets.
        BasicAccountEventType::BalanceUpdate
        | BasicAccountEventType::BorrowInterest
        | BasicAccountEventType::AccountRisk => {
            scope == BasicAccountScope::BinanceUnified
                || if coin {
                    matches!(
                        scope,
                        BasicAccountScope::BinanceStdCm | BasicAccountScope::BinanceUnifiedCm
                    )
                } else {
                    scope == BasicAccountScope::BinanceStdUm
                }
        }
        _ => false,
    }
}

/// 构造最终的用户数据 WS URL。
/// - 新版 private 入口优先使用 `.../private/ws?listenKey=...`
fn build_ws_url(ws_base: &str, listen_key: &str) -> String {
    let base = ws_base.trim_end_matches('/');
    if base.ends_with("/private/ws") {
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        serializer.append_pair("listenKey", listen_key);
        format!("{}?{}", base, serializer.finish())
    } else if base.ends_with("/private") {
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        serializer.append_pair("listenKey", listen_key);
        format!("{}/ws?{}", base, serializer.finish())
    } else {
        format!("{}/ws/{}", base, listen_key)
    }
}

async fn signed_get_binance(
    client: &Client,
    base_url: &str,
    path: &str,
    api_key: &str,
    api_secret: &str,
) -> Result<String> {
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert(
        "timestamp".to_string(),
        chrono::Utc::now().timestamp_millis().to_string(),
    );

    let query = {
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        for (k, v) in &params {
            serializer.append_pair(k, v);
        }
        serializer.finish()
    };

    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid binance api secret"))?;
    mac.update(query.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());

    let url = format!(
        "{}{}?{}&signature={}",
        base_url.trim_end_matches('/'),
        path,
        query,
        signature
    );

    let resp = client
        .get(url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?;
    let status = resp.status();
    let body = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!(
            "binance signed GET failed: path={} status={} body={}",
            path,
            status.as_u16(),
            body
        );
    }
    Ok(body)
}

fn account_query_local_ip(configured: &str) -> Result<IpAddr> {
    let configured: IpAddr = configured
        .trim()
        .parse()
        .context("invalid account local IP")?;
    if !configured.is_unspecified() {
        return Ok(configured);
    }
    // UDP connect selects a route without sending packets. Resolve once at
    // startup so later account requests retain the configured trading route.
    let destination: IpAddr = if configured.is_ipv4() {
        "192.0.2.1"
    } else {
        "2001:db8::1"
    }
    .parse()?;
    let socket = UdpSocket::bind((configured, 0)).context("bind account route probe")?;
    socket
        .connect((destination, 443))
        .context("resolve account route")?;
    let local = socket.local_addr()?.ip();
    anyhow::ensure!(
        !local.is_unspecified(),
        "account route has no concrete local IP"
    );
    Ok(local)
}

fn build_binance_rest_client(local_ip: Option<&str>, timeout: Duration) -> Result<Client> {
    let local = account_query_local_ip(local_ip.context("account query requires a local IP")?)?;
    Client::builder()
        .timeout(timeout)
        .local_address(local)
        .no_proxy()
        .build()
        .context("build Binance REST client failed")
}

fn wrap_basic_payload(account_scope: BasicAccountScope, payload: Bytes) -> Option<Bytes> {
    let event_type = get_basic_event_type(&payload);
    if matches!(event_type, BasicAccountEventType::Error) {
        return None;
    }
    Some(BasicAccountEventMsg::create(event_type, account_scope, payload).to_bytes())
}

fn forward_unified_snapshot_payloads(payloads: Vec<Bytes>) -> usize {
    let mut emitted = 0usize;
    for payload in payloads {
        if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceUnified, payload) {
            let _ = forward_account_event(wrapped);
            emitted += 1;
        }
    }
    emitted
}

async fn refresh_unified_balance_snapshot(
    client: &Client,
    api_key: &str,
    api_secret: &str,
) -> Result<usize> {
    let body = signed_get_binance(
        client,
        "https://papi.binance.com",
        "/papi/v1/balance",
        api_key,
        api_secret,
    )
    .await?;
    let payloads = parse_binance_pm_balance_snapshot(&body)
        .ok_or_else(|| anyhow::anyhow!("parse /papi/v1/balance response failed"))?;
    Ok(forward_unified_snapshot_payloads(payloads))
}

async fn refresh_unified_um_snapshot(
    client: &Client,
    api_key: &str,
    api_secret: &str,
) -> Result<usize> {
    let body = signed_get_binance(
        client,
        "https://papi.binance.com",
        "/papi/v1/um/account",
        api_key,
        api_secret,
    )
    .await?;
    let payloads = parse_binance_um_account_snapshot(&body)
        .ok_or_else(|| anyhow::anyhow!("parse /papi/v1/um/account response failed"))?;
    Ok(forward_unified_snapshot_payloads(payloads))
}

async fn bootstrap_standard_snapshots(
    api_key: &str,
    api_secret: &str,
    fapi_rest_base: &str,
    fapi_local_ip: Option<&str>,
    spot_local_ip: Option<&str>,
    include_um: bool,
    include_spot: bool,
) -> Result<()> {
    let fapi_client = build_binance_rest_client(fapi_local_ip, Duration::from_secs(10))?;
    let spot_client = build_binance_rest_client(spot_local_ip, Duration::from_secs(10))?;
    let mut emitted = 0usize;
    info!(
        "bootstrap standard snapshots via fapi_rest_base={} fapi_local_ip={} spot_local_ip={}",
        fapi_rest_base,
        fapi_local_ip.unwrap_or("system-default"),
        spot_local_ip.unwrap_or("system-default")
    );

    if include_um {
        let um_balance_body = signed_get_binance(
            &fapi_client,
            fapi_rest_base,
            "/fapi/v2/balance",
            api_key,
            api_secret,
        )
        .await?;
        if let Some(msgs) = parse_binance_um_balance_snapshot_std(&um_balance_body) {
            for payload in msgs {
                if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceStdUm, payload)
                {
                    let _ = forward_account_event(wrapped);
                    emitted += 1;
                }
            }
        }

        let um_account_body = signed_get_binance(
            &fapi_client,
            fapi_rest_base,
            "/fapi/v2/account",
            api_key,
            api_secret,
        )
        .await?;
        if let Some(msgs) = parse_binance_um_account_snapshot_std(&um_account_body) {
            for payload in msgs {
                if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceStdUm, payload)
                {
                    let _ = forward_account_event(wrapped);
                    emitted += 1;
                }
            }
        }
    }

    if include_spot {
        let spot_account_body = signed_get_binance(
            &spot_client,
            "https://api.binance.com",
            "/api/v3/account",
            api_key,
            api_secret,
        )
        .await?;
        if let Some(msgs) = parse_binance_spot_account_snapshot_std(&spot_account_body) {
            for payload in msgs {
                if let Some(wrapped) =
                    wrap_basic_payload(BasicAccountScope::BinanceStdSpot, payload)
                {
                    let _ = forward_account_event(wrapped);
                    emitted += 1;
                }
            }
        }
    }

    info!(
        "bootstrap standard snapshots emitted {} basic account event(s)",
        emitted
    );
    Ok(())
}

async fn bootstrap_standard_cm_snapshots(
    api_key: &str,
    api_secret: &str,
    dapi_rest_base: &str,
    local_ip: Option<&str>,
) -> Result<()> {
    let client = build_binance_rest_client(local_ip, Duration::from_secs(10))?;
    let mut emitted = 0usize;
    let cm_balance_body = signed_get_binance(
        &client,
        dapi_rest_base,
        "/dapi/v1/balance",
        api_key,
        api_secret,
    )
    .await?;
    if let Some(msgs) = parse_binance_um_balance_snapshot_std(&cm_balance_body) {
        for payload in msgs {
            if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceStdCm, payload) {
                let _ = forward_account_event(wrapped);
                emitted += 1;
            }
        }
    }
    let cm_account_body = signed_get_binance(
        &client,
        dapi_rest_base,
        "/dapi/v1/account",
        api_key,
        api_secret,
    )
    .await?;
    if let Some(msgs) = parse_binance_um_account_snapshot(&cm_account_body) {
        for payload in msgs {
            if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceStdCm, payload) {
                let _ = forward_account_event(wrapped);
                emitted += 1;
            }
        }
    }
    info!("bootstrap standard CM snapshots emitted {emitted} event(s)");
    Ok(())
}

async fn bootstrap_unified_snapshots(
    api_key: &str,
    api_secret: &str,
    local_ip: Option<&str>,
    include_um: bool,
) -> Result<()> {
    let client = build_binance_rest_client(local_ip, Duration::from_secs(10))?;
    let mut emitted = 0usize;
    info!(
        "bootstrap unified snapshots via local_ip={}",
        local_ip.unwrap_or("system-default")
    );

    emitted += refresh_unified_balance_snapshot(&client, api_key, api_secret).await?;

    if include_um {
        emitted += refresh_unified_um_snapshot(&client, api_key, api_secret).await?;
    }

    info!(
        "bootstrap unified snapshots emitted {} basic account event(s)",
        emitted
    );
    Ok(())
}

fn spawn_pm_snapshot_poller(
    api_key: String,
    api_secret: String,
    local_ip: Option<String>,
    include_um: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let client = match build_binance_rest_client(local_ip.as_deref(), Duration::from_secs(10)) {
            Ok(client) => client,
            Err(err) => {
                error!("Binance PM snapshot poller: build client failed: {err:#}");
                return;
            }
        };
        let interval_secs = std::env::var("BINANCE_PM_SNAPSHOT_POLL_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_BINANCE_PM_SNAPSHOT_POLL_INTERVAL_SECS);
        let interval = Duration::from_secs(interval_secs);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        info!(
            "Binance PM snapshot poller started: interval={}s include_um={} local_ip={}",
            interval_secs,
            include_um,
            local_ip.as_deref().unwrap_or("system-default")
        );

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = tick.tick() => {
                    match refresh_unified_balance_snapshot(&client, &api_key, &api_secret).await {
                        Ok(emitted) => debug!(
                            "Binance PM balance snapshot refreshed: emitted={} interval={}s",
                            emitted, interval_secs
                        ),
                        Err(err) => warn!("Binance PM balance snapshot refresh failed: {err:#}"),
                    }
                    if include_um {
                        match refresh_unified_um_snapshot(&client, &api_key, &api_secret).await {
                            Ok(emitted) => debug!(
                                "Binance PM UM snapshot refreshed: emitted={} interval={}s",
                                emitted, interval_secs
                            ),
                            Err(err) => warn!("Binance PM UM snapshot refresh failed: {err:#}"),
                        }
                    }
                }
            }
        }
        info!("Binance PM snapshot poller stopped");
    });
}

async fn bootstrap_unified_cm_snapshot(
    api_key: &str,
    api_secret: &str,
    local_ip: Option<&str>,
) -> Result<()> {
    let client = build_binance_rest_client(local_ip, Duration::from_secs(10))?;
    let papi_base = std::env::var("BINANCE_PAPI_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "https://papi.binance.com".to_string());
    let body = signed_get_binance(
        &client,
        &papi_base,
        "/papi/v1/cm/account",
        api_key,
        api_secret,
    )
    .await?;
    let mut emitted = 0usize;
    if let Some(msgs) = parse_binance_um_account_snapshot(&body) {
        for payload in msgs {
            if let Some(wrapped) = wrap_basic_payload(BasicAccountScope::BinanceUnifiedCm, payload)
            {
                let _ = forward_account_event(wrapped);
                emitted += 1;
            }
        }
    }
    info!("bootstrap unified CM snapshot emitted {emitted} event(s)");
    Ok(())
}

fn spawn_pm_risk_poller(
    api_key: String,
    api_secret: String,
    local_ip: Option<String>,
    interval_secs: u64,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let client = match build_binance_rest_client(local_ip.as_deref(), Duration::from_secs(10)) {
            Ok(client) => client,
            Err(err) => {
                error!("pm_risk_poller: build client failed: {err:#}");
                return;
            }
        };

        info!(
            "pm_risk_poller started: interval={}s local_ip={}",
            interval_secs,
            local_ip.as_deref().unwrap_or("system-default")
        );

        let mut tick = tokio::time::interval(Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("pm_risk_poller shutting down");
                        break;
                    }
                }
                _ = tick.tick() => {
                    match signed_get_binance(
                        &client,
                        "https://papi.binance.com",
                        "/papi/v1/account",
                        &api_key,
                        &api_secret,
                    )
                    .await
                    {
                        Ok(body) => {
                            if let Some(payload) = parse_binance_pm_account_risk(&body) {
                                let event = BasicAccountEventMsg::create(
                                    BasicAccountEventType::AccountRisk,
                                    BasicAccountScope::BinanceUnified,
                                    payload,
                                );
                                if !forward_account_event(event.to_bytes()) {
                                    warn!("pm_risk_poller: failed to forward account event");
                                }
                            } else {
                                warn!("pm_risk_poller: parse failed body_len={}", body.len());
                            }
                        }
                        Err(err) => warn!("pm_risk_poller: /papi/v1/account failed: {err:#}"),
                    }
                }
            }
        }
    });
}

#[derive(Debug, Deserialize)]
struct BinanceWsApiRateLimit {
    #[serde(default, rename = "rateLimitType")]
    rate_limit_type: String,
    #[serde(default)]
    interval: String,
    #[serde(default, rename = "intervalNum")]
    interval_num: i64,
    #[serde(default)]
    limit: i64,
    #[serde(default)]
    count: i64,
}

#[derive(Debug, Deserialize)]
struct BinanceStdUmBalanceRow {
    #[serde(default)]
    asset: String,
    #[serde(default, alias = "walletBalance")]
    balance: String,
    #[serde(default, rename = "crossWalletBalance")]
    cross_wallet_balance: String,
    #[serde(default, rename = "crossUnPnl")]
    cross_un_pnl: String,
    #[serde(default, rename = "availableBalance")]
    available_balance: String,
    #[serde(default, rename = "maxWithdrawAmount", alias = "withdrawAvailable")]
    max_withdraw_amount: String,
    #[serde(default, rename = "marginAvailable")]
    margin_available: bool,
    #[serde(default, rename = "updateTime")]
    update_time: i64,
}

#[derive(Debug, Deserialize)]
struct BinanceWsApiAccountResponse {
    #[serde(default)]
    id: String,
    #[serde(default)]
    status: u16,
    #[serde(default)]
    result: serde_json::Value,
    #[serde(default, rename = "rateLimits")]
    rate_limits: Vec<BinanceWsApiRateLimit>,
    #[serde(default)]
    error: Option<serde_json::Value>,
}

fn binance_std_um_account_status_from_result(
    result: &serde_json::Value,
    poll_ts_ms: i64,
) -> Result<(BasicAccountRiskMsg, Vec<BinanceStdUmWalletSnapshotMsg>)> {
    let account_json =
        serde_json::to_string(result).context("serialize Binance WS API account.status result")?;
    let risk_payload = parse_binance_um_account_risk_std(&account_json)
        .ok_or_else(|| anyhow::anyhow!("missing or invalid Binance account-level risk totals"))?;
    let risk = BasicAccountRiskMsg::from_bytes(&risk_payload)
        .context("decode Binance account-level risk totals")?;
    let rows = serde_json::from_value::<Vec<BinanceStdUmBalanceRow>>(
        result
            .get("assets")
            .cloned()
            .unwrap_or(serde_json::Value::Null),
    )
    .context("parse Binance WS API account.status assets")?;
    let wallets = rows
        .iter()
        .filter(|row| {
            matches!(
                row.asset.trim().to_ascii_uppercase().as_str(),
                "USDT" | "BFUSD"
            )
        })
        .map(|row| binance_std_um_wallet_msg_from_row(row, poll_ts_ms))
        .collect::<Result<Vec<_>>>()?;
    if wallets.is_empty() {
        anyhow::bail!(
            "Binance WS API account.status contains neither USDT nor BFUSD; assets={:?}",
            rows.iter()
                .map(|row| row.asset.as_str())
                .collect::<Vec<_>>()
        );
    }
    Ok((risk, wallets))
}

fn parse_f64_field(value: &str, field: &str) -> Result<f64> {
    value
        .trim()
        .parse::<f64>()
        .with_context(|| format!("parse Binance WS account.balance field {field}={value:?}"))
}

fn serialize_param_strings(params: &BTreeMap<String, String>) -> String {
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    for (key, value) in params {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

fn sign_param_strings(params: &BTreeMap<String, String>, api_secret: &str) -> Result<String> {
    let query = serialize_param_strings(params);
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid binance api secret for WS API signed request"))?;
    mac.update(query.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

fn build_binance_ws_api_signed_request(
    method: &str,
    api_key: &str,
    api_secret: &str,
    recv_window_ms: u64,
) -> Result<(String, String)> {
    let request_id = Uuid::new_v4().to_string();
    let mut params = BTreeMap::new();
    params.insert("apiKey".to_string(), api_key.trim().to_string());
    params.insert(
        "timestamp".to_string(),
        chrono::Utc::now().timestamp_millis().to_string(),
    );
    if recv_window_ms > 0 {
        params.insert("recvWindow".to_string(), recv_window_ms.to_string());
    }
    let signature = sign_param_strings(&params, api_secret.trim())?;
    params.insert("signature".to_string(), signature);

    let payload = serde_json::json!({
        "id": request_id,
        "method": method,
        "params": params,
    });
    let text = serde_json::to_string(&payload).context("serialize Binance WS API request")?;
    Ok((request_id, text))
}

fn binance_std_um_wallet_msg_from_row(
    row: &BinanceStdUmBalanceRow,
    poll_ts_ms: i64,
) -> Result<BinanceStdUmWalletSnapshotMsg> {
    Ok(BinanceStdUmWalletSnapshotMsg::create(
        poll_ts_ms,
        row.update_time,
        row.asset.trim().to_ascii_uppercase(),
        row.margin_available,
        parse_f64_field(&row.balance, "balance")?,
        parse_f64_field(&row.cross_wallet_balance, "crossWalletBalance")?,
        parse_f64_field(&row.cross_un_pnl, "crossUnPnl")?,
        parse_f64_field(&row.available_balance, "availableBalance")?,
        parse_f64_field(&row.max_withdraw_amount, "maxWithdrawAmount")?,
    ))
}

fn binance_std_cm_wallet_msg_from_row(
    row: &BinanceStdUmBalanceRow,
    poll_ts_ms: i64,
) -> Result<BinanceStdUmWalletSnapshotMsg> {
    Ok(BinanceStdUmWalletSnapshotMsg::create(
        poll_ts_ms,
        row.update_time,
        row.asset.trim().to_ascii_uppercase(),
        true,
        parse_f64_field(&row.balance, "balance")?,
        parse_f64_field(&row.cross_wallet_balance, "crossWalletBalance")?,
        parse_f64_field(&row.cross_un_pnl, "crossUnPnl")?,
        parse_f64_field(&row.available_balance, "availableBalance")?,
        parse_f64_field(&row.max_withdraw_amount, "withdrawAvailable")?,
    ))
}

// This publisher only emits complete account observations. It has no order IPC.
thread_local! {
    static COIN_ACCOUNT_PUBLISHER: RefCell<Option<ipc_common::iceoryx_publisher::ResamplePublisher>> = const { RefCell::new(None) };
}

fn publish_coin_account_snapshot(body: &str) -> Result<()> {
    use ipc_common::iceoryx_publisher::ResamplePublisher;
    use viz_common::coin_account::COIN_ACCOUNT_CHANNEL;
    let snapshot = coin_snapshot::parse(body, chrono::Utc::now().timestamp_millis())?;
    let encoded = bincode::serialize(&snapshot)?;
    let mut payload = Vec::with_capacity(encoded.len() + 4);
    payload.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
    payload.extend_from_slice(&encoded);
    COIN_ACCOUNT_PUBLISHER.with(|cell| {
        let mut publisher = cell.borrow_mut();
        if publisher.is_none() {
            *publisher = Some(ResamplePublisher::new_with_prefix(
                "viz_pubs",
                COIN_ACCOUNT_CHANNEL,
            )?);
        }
        publisher
            .as_ref()
            .context("account snapshot publisher missing")?
            .publish(&payload)
    })
}

fn spawn_binance_std_cm_wallet_poller(
    api_key: String,
    api_secret: String,
    dapi_rest_base: String,
    local_ip: Option<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let client = match build_binance_rest_client(local_ip.as_deref(), Duration::from_secs(10)) {
            Ok(client) => client,
            Err(err) => {
                error!("binance std CM wallet poller: build client failed: {err:#}");
                return;
            }
        };
        let interval_secs = std::env::var("BINANCE_CM_WALLET_POLL_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(5);
        let mut tick = tokio::time::interval(Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        info!(
            "binance std CM wallet poller started interval={}s local_ip={}",
            interval_secs,
            local_ip.as_deref().unwrap_or("system-default")
        );
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = tick.tick() => {
                    match signed_get_binance(
                        &client,
                        &dapi_rest_base,
                        "/dapi/v1/balance",
                        &api_key,
                        &api_secret,
                    ).await {
                        Ok(body) => match serde_json::from_str::<Vec<BinanceStdUmBalanceRow>>(&body) {
                            Ok(rows) => {
                                let poll_ts_ms = chrono::Utc::now().timestamp_millis();
                                for row in rows {
                                    if row.asset.trim().is_empty() {
                                        continue;
                                    }
                                    match binance_std_cm_wallet_msg_from_row(&row, poll_ts_ms) {
                                        Ok(snapshot) => {
                                            let event = BasicAccountEventMsg::create(
                                                BasicAccountEventType::BinanceStdUmWalletSnapshot,
                                                BasicAccountScope::BinanceStdCm,
                                                snapshot.to_bytes(),
                                            );
                                            if !forward_account_event(event.to_bytes()) {
                                                warn!("binance std CM wallet poller: failed to forward event");
                                            }
                                        }
                                        Err(err) => warn!("binance std CM wallet row parse failed: {err:#}"),
                                    }
                                }
                            }
                            Err(err) => warn!("binance std CM wallet response parse failed: {err:#}"),
                        },
                        Err(err) => warn!("binance std CM wallet poll failed: {err:#}"),
                    }
                    match signed_get_binance(&client, &dapi_rest_base, "/dapi/v1/account", &api_key, &api_secret).await {
                        Ok(body) => {
                            if let Err(err) = publish_coin_account_snapshot(&body) {
                                warn!("binance std CM account observation failed: {err:#}");
                            }
                        }
                        Err(err) => warn!("binance std CM account observation request failed: {err:#}"),
                    }
                }
            }
        }
        info!("binance std CM wallet poller stopped");
    });
}

fn request_weight_summary(rate_limits: &[BinanceWsApiRateLimit]) -> String {
    rate_limits
        .iter()
        .find(|limit| limit.rate_limit_type == "REQUEST_WEIGHT")
        .map(|limit| {
            format!(
                "{}/{} {}{}",
                limit.count, limit.limit, limit.interval_num, limit.interval
            )
        })
        .unwrap_or_else(|| "n/a".to_string())
}

async fn query_binance_std_um_wallet_once<S>(
    ws: &mut S,
    api_key: &str,
    api_secret: &str,
    recv_window_ms: u64,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
        + futures_util::Stream<
            Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
{
    let poll_ts_ms = chrono::Utc::now().timestamp_millis();
    let (request_id, payload) = build_binance_ws_api_signed_request(
        "v2/account.status",
        api_key,
        api_secret,
        recv_window_ms,
    )?;
    ws.send(Message::Text(payload))
        .await
        .context("send Binance WS API account.status request")?;

    let deadline = tokio::time::sleep(Duration::from_secs(10));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => {
                anyhow::bail!("Binance WS API account.status timeout request_id={request_id}");
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Binance WS API account.status stream closed");
                };
                match msg.context("receive Binance WS API account.status response")? {
                    Message::Text(text) => {
                        let response: BinanceWsApiAccountResponse = serde_json::from_str(&text)
                            .with_context(|| format!("parse Binance WS API account.status response: {text}"))?;
                        if !response.id.is_empty() && response.id != request_id {
                            debug!(
                                "binance std UM account poller skipped response for request_id={} wanted={}",
                                response.id, request_id
                            );
                            continue;
                        }
                        if response.status != 200 {
                            anyhow::bail!(
                                "Binance WS API account.status status={} error={:?}",
                                response.status,
                                response.error
                            );
                        }
                        let (risk, snapshots) = binance_std_um_account_status_from_result(
                            &response.result,
                            poll_ts_ms,
                        )?;
                        let risk_event = BasicAccountEventMsg::create(
                            BasicAccountEventType::AccountRisk,
                            BasicAccountScope::BinanceStdUm,
                            risk.to_bytes(),
                        );
                        if !forward_account_event(risk_event.to_bytes()) {
                            warn!("binance std UM account poller: failed to forward risk event");
                        }
                        debug!(
                            "Binance StdUmAccountSnapshot: equity_usd={:.8} initial_margin_usd={:.8} maintenance_margin_usd={:.8} margin_ratio={:.8} stable_asset_rows={} weight={}",
                            risk.actual_equity_usd,
                            risk.initial_margin_usd,
                            risk.maintenance_margin_usd,
                            risk.margin_ratio,
                            snapshots.len(),
                            request_weight_summary(&response.rate_limits)
                        );
                        for snapshot in snapshots {
                            let event = BasicAccountEventMsg::create(
                                BasicAccountEventType::BinanceStdUmWalletSnapshot,
                                BasicAccountScope::BinanceStdUm,
                                snapshot.to_bytes(),
                            );
                            if !forward_account_event(event.to_bytes()) {
                                warn!("binance std UM account poller: failed to forward wallet event");
                            }
                            debug!(
                                "Binance StdUmWalletSnapshot: asset={} balance={:.8} cross_wallet={:.8} cross_un_pnl={:.8} available={:.8} max_withdraw={:.8} margin_available={} update_time={}",
                                snapshot.asset,
                                snapshot.balance,
                                snapshot.cross_wallet_balance,
                                snapshot.cross_un_pnl,
                                snapshot.available_balance,
                                snapshot.max_withdraw_amount,
                                snapshot.margin_available != 0,
                                snapshot.update_time,
                            );
                        }
                        return Ok(());
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload))
                            .await
                            .context("send Binance WS API pong")?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(frame) => {
                        anyhow::bail!("Binance WS API account.status close frame: {:?}", frame);
                    }
                    Message::Binary(_) | Message::Frame(_) => {}
                }
            }
        }
    }
}

async fn run_binance_std_um_wallet_poller_session(
    url: &str,
    local_ip: &str,
    api_key: &str,
    api_secret: &str,
    interval_secs: u64,
    recv_window_ms: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let connection = WsConnector::connect_with_local_ip_raw(url, local_ip)
        .await
        .with_context(|| format!("connect Binance WS API account.status url={url}"))?;
    let mut ws = connection.ws_stream.lock().await;
    info!(
        "binance std UM account poller connected: url={} local_ip={} wallet_assets=USDT,BFUSD interval={}s",
        url, local_ip, interval_secs
    );

    let mut tick = tokio::time::interval(Duration::from_secs(interval_secs));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = ws.close(None).await;
                    info!("binance std UM wallet poller shutting down");
                    return Ok(());
                }
            }
            _ = tick.tick() => {
                query_binance_std_um_wallet_once(&mut *ws, api_key, api_secret, recv_window_ms).await?;
            }
        }
    }
}

fn spawn_binance_std_um_wallet_poller(
    api_key: String,
    api_secret: String,
    local_ip: String,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let url = std::env::var("BINANCE_STD_UM_BALANCE_WS_API_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "wss://ws-fapi.binance.com/ws-fapi/v1".to_string());
    let interval_secs = std::env::var("BINANCE_STD_UM_BALANCE_POLL_INTERVAL_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(20);
    let recv_window_ms = std::env::var("BINANCE_STD_UM_BALANCE_RECV_WINDOW_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(5000);
    tokio::spawn(async move {
        info!(
            "binance std UM account poller enabled: url={} wallet_assets=USDT,BFUSD interval={}s recv_window_ms={}",
            url, interval_secs, recv_window_ms
        );
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            match run_binance_std_um_wallet_poller_session(
                &url,
                &local_ip,
                &api_key,
                &api_secret,
                interval_secs,
                recv_window_ms,
                &mut shutdown_rx,
            )
            .await
            {
                Ok(()) => break,
                Err(err) => warn!(
                    "binance std UM account poller session failed; reconnecting in 5s: {err:#}"
                ),
            }
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
        info!("binance std UM account poller stopped");
    });
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var("RUST_LOG", "debug");
    }
    env_logger::init();
    let args = Args::parse();
    maybe_pin_current_thread(args.core, "ACCOUNT_MONITOR_CORE")?;

    let binance_account_mode = init_binance_account_mode("binance_account_monitor");
    info!("BINANCE_ACCOUNT_MODE={}", binance_account_mode.as_str());
    let api_key_raw = std::env::var("BINANCE_API_KEY").map_err(|_| {
        anyhow::anyhow!("BINANCE_API_KEY not set. Export it before running account_monitor")
    })?;
    let api_key = api_key_raw.trim().to_string();

    let api_secret = match std::env::var("BINANCE_API_SECRET") {
        Ok(secret_raw) => {
            let secret = secret_raw.trim().to_string();
            secret
        }
        Err(_) => {
            info!("BINANCE_API_SECRET not set or empty");
            String::new()
        }
    };

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    setup_signals(shutdown_tx.clone());

    // Resolve endpoints from config
    const BINANCE_PM_WS: &str = "wss://fstream.binance.com/pm";
    const BINANCE_PM_REST: &str = "https://papi.binance.com";
    const BINANCE_STD_FAPI_WS: &str = "wss://fstream.binance.com/private";
    const BINANCE_STD_FAPI_REST: &str = "https://fapi.binance.com";
    const BINANCE_STD_FAPI_MM_REST: &str = "https://fapi-mm.binance.com";
    const BINANCE_STD_DAPI_WS: &str = "wss://dstream.binance.com";
    const BINANCE_STD_DAPI_REST: &str = "https://dapi.binance.com";
    const BINANCE_STD_SPOT_WS_API: &str = "wss://ws-api.binance.com:443/ws-api/v3";
    const BINANCE_STD_SPOT_REST: &str = "https://api.binance.com";
    let binance_is_standard = binance_account_mode == BinanceAccountMode::Standard;
    let exec_venue = runtime_common::exec_market::configured_venue()?;
    let configured_venues = exec_venue
        .map(|venue| vec![venue.data_pub_slug().to_string()])
        .unwrap_or_else(configured_venue_values);
    let binance_coin_futures_enabled = coin_futures_enabled(&configured_venues);
    let binance_um_enabled = configured_venues.is_empty()
        || configured_venues
            .iter()
            .any(|venue| venue == "binance-futures");
    let binance_spot_enabled = configured_venues.is_empty()
        || configured_venues
            .iter()
            .any(|venue| venue == "binance-margin");
    let std_dapi_rest = std::env::var("BINANCE_DAPI_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| BINANCE_STD_DAPI_REST.to_string());
    info!(
        "Binance COIN-M account monitoring enabled={}",
        binance_coin_futures_enabled
    );
    let binance_um_ip_whitelist_mode = binance_um_ip_whitelist_mode_enabled();
    // Binance's MM REST host accepts listenKey/snapshot requests from the whitelist IP,
    // but the futures user-data WS is served by the normal private stream host.
    let std_fapi_ws = BINANCE_STD_FAPI_WS;
    let std_fapi_rest = if binance_um_ip_whitelist_mode {
        BINANCE_STD_FAPI_MM_REST
    } else {
        BINANCE_STD_FAPI_REST
    };
    let std_fapi_secondary_ws = binance_um_ip_whitelist_mode.then_some(BINANCE_STD_FAPI_WS);
    let std_fapi_secondary_rest = binance_um_ip_whitelist_mode.then_some(BINANCE_STD_FAPI_REST);
    if binance_is_standard && binance_um_ip_whitelist_mode {
        info!(
            "binance UM IP whitelist mode enabled; standard FAPI primary ws_base={} rest_base={} secondary ws_base={} rest_base={}",
            std_fapi_ws,
            std_fapi_rest,
            std_fapi_secondary_ws.unwrap_or(std_fapi_ws),
            std_fapi_secondary_rest.unwrap_or(std_fapi_rest)
        );
    }
    let mut stream_cfgs: Vec<UserStreamConfig> = if binance_is_standard {
        let mut configs = Vec::new();
        if binance_um_enabled {
            configs.push(UserStreamConfig {
                stream_label: "fapi",
                ws_base: std_fapi_ws.to_string(),
                rest_base: std_fapi_rest.to_string(),
                secondary_ws_base: std_fapi_secondary_ws.map(str::to_string),
                secondary_rest_base: std_fapi_secondary_rest.map(str::to_string),
                listen_key_path: "/fapi/v1/listenKey".to_string(),
                parse_balances_from_account_update: true,
                account_scope: BasicAccountScope::BinanceStdUm,
                stream_kind: UserStreamKind::ListenKeyUrl,
                primary_listen_key_rx: None,
                secondary_listen_key_rx: None,
            });
        }
        if binance_spot_enabled {
            configs.push(UserStreamConfig {
                stream_label: "spot-ws-api",
                ws_base: BINANCE_STD_SPOT_WS_API.to_string(),
                rest_base: BINANCE_STD_SPOT_REST.to_string(),
                secondary_ws_base: None,
                secondary_rest_base: None,
                listen_key_path: "/api/v3/userDataStream".to_string(),
                parse_balances_from_account_update: false,
                account_scope: BasicAccountScope::BinanceStdSpot,
                stream_kind: UserStreamKind::SpotWsApiSignature {
                    api_key: api_key.clone(),
                    api_secret: api_secret.clone(),
                },
                primary_listen_key_rx: None,
                secondary_listen_key_rx: None,
            });
        }
        if binance_coin_futures_enabled {
            configs.push(UserStreamConfig {
                stream_label: "dapi",
                ws_base: BINANCE_STD_DAPI_WS.to_string(),
                rest_base: std_dapi_rest.clone(),
                secondary_ws_base: None,
                secondary_rest_base: None,
                listen_key_path: "/dapi/v1/listenKey".to_string(),
                parse_balances_from_account_update: true,
                account_scope: BasicAccountScope::BinanceStdCm,
                stream_kind: UserStreamKind::ListenKeyUrl,
                primary_listen_key_rx: None,
                secondary_listen_key_rx: None,
            });
        }
        configs
    } else {
        vec![UserStreamConfig {
            stream_label: "papi",
            ws_base: BINANCE_PM_WS.to_string(),
            rest_base: BINANCE_PM_REST.to_string(),
            secondary_ws_base: None,
            secondary_rest_base: None,
            listen_key_path: "/papi/v1/listenKey".to_string(),
            parse_balances_from_account_update: false,
            account_scope: BasicAccountScope::BinanceUnified,
            stream_kind: UserStreamKind::ListenKeyUrl,
            primary_listen_key_rx: None,
            secondary_listen_key_rx: None,
        }]
    };

    if api_secret.is_empty() {
        return Err(anyhow::anyhow!(
            "BINANCE_API_SECRET not set. binance_account_monitor uses signed account endpoints"
        ));
    }

    for cfg in &stream_cfgs {
        info!(
            "binance account stream [{}]: ws_base={} rest_base={} listen_key_path={} kind={}",
            cfg.stream_label,
            cfg.ws_base,
            cfg.rest_base,
            cfg.listen_key_path,
            cfg.stream_kind.as_str()
        );
    }

    // IP and session settings
    let (local_ip_cfg, ip_source) =
        load_trade_engine_local_ip_config_preferring_trade_engine().await?;
    if local_ip_cfg.local_ips.len() < 2 {
        return Err(anyhow::anyhow!(
            "trade_engine config {} must provide at least 2 local IPs for account monitors",
            ip_source
        ));
    }
    validate_binance_um_whitelist_ip_config(
        &local_ip_cfg.local_ips,
        local_ip_cfg.binance_um_whitelist_ip.as_deref(),
        binance_um_ip_whitelist_mode,
        &ip_source,
        "binance_account_monitor",
    );
    let primary_ip = account_query_local_ip(&local_ip_cfg.local_ips[0])?.to_string();
    let secondary_ip = account_query_local_ip(&local_ip_cfg.local_ips[1])?.to_string();
    let binance_um_whitelist_ip = if binance_is_standard && binance_um_ip_whitelist_mode {
        Some(
            local_ip_cfg
                .binance_um_whitelist_ip
                .as_deref()
                .expect("validate_binance_um_whitelist_ip_config must require whitelist ip")
                .trim()
                .to_string(),
        )
    } else {
        None
    };
    info!(
        "Primary IP='{}', Secondary IP='{}', session_restart=primary_odd_2h_boundary_secondary_even_2h_boundary (local_ip_source: {})",
        primary_ip, secondary_ip, ip_source
    );
    if let Some(ip) = binance_um_whitelist_ip.as_deref() {
        info!(
            "binance UM IP whitelist mode enabled; standard FAPI primary listenKey/user-stream pinned to whitelist local_ip={}, secondary keeps normal local_ip={}",
            ip, secondary_ip
        );
    }
    let (non_um_primary_ip, non_um_secondary_ip) = if let Some(whitelist_ip) =
        binance_um_whitelist_ip.as_deref()
    {
        info!(
            "binance UM IP whitelist mode enabled; standard non-UM account streams keep primary={} secondary={} while FAPI is pinned to {}",
            primary_ip, secondary_ip, whitelist_ip
        );
        (primary_ip.clone(), secondary_ip.clone())
    } else {
        (primary_ip.clone(), secondary_ip.clone())
    };

    // Start listenKey services
    for cfg in stream_cfgs.iter_mut() {
        let (cfg_primary_ip, cfg_secondary_ip) = stream_local_ips(
            cfg.stream_label,
            &non_um_primary_ip,
            &non_um_secondary_ip,
            binance_um_whitelist_ip.as_deref(),
        );
        if matches!(cfg.stream_kind, UserStreamKind::ListenKeyUrl) {
            let secondary_rest_base = cfg
                .secondary_rest_base
                .clone()
                .unwrap_or_else(|| cfg.rest_base.clone());
            let primary_listen_key_rx = BinanceListenKeyService::new(
                cfg.rest_base.clone(),
                api_key.clone(),
                cfg.listen_key_path.clone(),
                Some(cfg_primary_ip.clone()),
            )?
            .start(shutdown_rx.clone())
            .await?;
            let secondary_listen_key_rx = BinanceListenKeyService::new(
                secondary_rest_base,
                api_key.clone(),
                cfg.listen_key_path.clone(),
                Some(cfg_secondary_ip.clone()),
            )?
            .start(shutdown_rx.clone())
            .await?;
            cfg.primary_listen_key_rx = Some(primary_listen_key_rx);
            cfg.secondary_listen_key_rx = Some(secondary_listen_key_rx);
        }
    }

    init_direct_forwarder("binance")?;

    if binance_is_standard {
        let fapi_snapshot_ip = binance_um_whitelist_ip.as_deref().unwrap_or(&primary_ip);
        if binance_coin_futures_enabled {
            match bootstrap_standard_cm_snapshots(
                &api_key,
                &api_secret,
                &std_dapi_rest,
                Some(&non_um_primary_ip),
            )
            .await
            {
                Ok(()) => info!("bootstrap standard CM snapshots completed"),
                Err(err) => warn!("bootstrap standard CM snapshots failed: {err:#}"),
            }
            spawn_binance_std_cm_wallet_poller(
                api_key.clone(),
                api_secret.clone(),
                std_dapi_rest.clone(),
                Some(non_um_primary_ip.clone()),
                shutdown_rx.clone(),
            );
        }
        match bootstrap_standard_snapshots(
            &api_key,
            &api_secret,
            std_fapi_rest,
            Some(fapi_snapshot_ip),
            Some(&non_um_primary_ip),
            binance_um_enabled,
            binance_spot_enabled,
        )
        .await
        {
            Ok(()) => info!("bootstrap standard snapshots completed"),
            Err(err) => warn!("bootstrap standard snapshots failed: {err:#}"),
        }
        if binance_um_enabled {
            spawn_binance_std_um_wallet_poller(
                api_key.clone(),
                api_secret.clone(),
                primary_ip.clone(),
                shutdown_rx.clone(),
            );
        }
    } else {
        if binance_coin_futures_enabled {
            match bootstrap_unified_cm_snapshot(&api_key, &api_secret, Some(&primary_ip)).await {
                Ok(()) => info!("bootstrap unified CM snapshot completed"),
                Err(err) => warn!("bootstrap unified CM snapshot failed: {err:#}"),
            }
        }
        match bootstrap_unified_snapshots(
            &api_key,
            &api_secret,
            Some(&primary_ip),
            binance_um_enabled,
        )
        .await
        {
            Ok(()) => info!("bootstrap unified snapshots completed"),
            Err(err) => warn!("bootstrap unified snapshots failed: {err:#}"),
        }
        spawn_pm_snapshot_poller(
            api_key.clone(),
            api_secret.clone(),
            Some(primary_ip.clone()),
            binance_um_enabled,
            shutdown_rx.clone(),
        );
        let interval_secs = std::env::var("BINANCE_PM_RISK_POLL_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(5);
        spawn_pm_risk_poller(
            api_key.clone(),
            api_secret.clone(),
            Some(primary_ip.clone()),
            interval_secs,
            shutdown_rx.clone(),
        );
    }

    let mut stats = tokio::time::interval(Duration::from_secs(30));

    // Spawn primary and secondary paths for each enabled stream.
    for cfg in stream_cfgs {
        let (cfg_primary_ip, cfg_secondary_ip) = stream_local_ips(
            cfg.stream_label,
            &non_um_primary_ip,
            &non_um_secondary_ip,
            binance_um_whitelist_ip.as_deref(),
        );
        let primary_name = format!("{}-primary", cfg.stream_label);
        let secondary_ws_base = cfg
            .secondary_ws_base
            .clone()
            .unwrap_or_else(|| cfg.ws_base.clone());
        spawn_user_stream_path(
            primary_name,
            cfg.ws_base.clone(),
            cfg_primary_ip,
            cfg.primary_listen_key_rx.clone(),
            shutdown_rx.clone(),
            Some(SessionRestartPolicy::OddTwoHourBoundary),
            cfg.parse_balances_from_account_update,
            cfg.account_scope,
            cfg.stream_kind.clone(),
        );

        let secondary_name = format!("{}-secondary", cfg.stream_label);
        spawn_user_stream_path(
            secondary_name,
            secondary_ws_base,
            cfg_secondary_ip,
            cfg.secondary_listen_key_rx,
            shutdown_rx.clone(),
            Some(SessionRestartPolicy::EvenTwoHourBoundary),
            cfg.parse_balances_from_account_update,
            cfg.account_scope,
            cfg.stream_kind,
        );
    }

    // std 现货第三路：FIX OE EVERYTHING。UM / unified 不走这条。
    // listener 用 spawn_local，必须在 LocalSet 里驱动。
    tokio::task::LocalSet::new()
        .run_until(async move {
            if binance_is_standard && binance_spot_enabled && account_monitor_fix_er_enabled() {
                spawn_std_spot_fix_er_path(non_um_primary_ip.parse().ok(), shutdown_rx.clone());
            }
            loop {
                tokio::select! {
                    _ = stats.tick() => {
                        log_forwarder_stats();
                    }
                    _ = shutdown_rx.changed() => { break; }
                }
            }
        })
        .await;

    Ok(())
}

fn account_monitor_fix_er_enabled() -> bool {
    match std::env::var("BINANCE_ACCOUNT_MONITOR_FIX_ER") {
        Ok(value) => {
            let value = value.trim().to_ascii_lowercase();
            !matches!(value.as_str(), "0" | "false" | "off" | "no")
        }
        Err(_) => true,
    }
}

fn spawn_std_spot_fix_er_path(source_ip: Option<IpAddr>, mut shutdown_rx: watch::Receiver<bool>) {
    let config = match BinanceSpotFixConfig::from_env_listener(source_ip) {
        Ok(config) => config,
        Err(err) => {
            warn!("std spot FIX ER path disabled: {err:#}");
            return;
        }
    };
    info!(
        "std spot FIX ER path enabled sender_comp_id={} source_ip={}",
        config.sender_comp_id(),
        config
            .source_ip()
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "system-default".to_string())
    );

    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::task::spawn_local(async move {
        let _ = shutdown_rx.changed().await;
        stop.cancel();
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    let _listener = spawn_binance_spot_fix_er_listener(config, tx, shutdown);
    tokio::task::spawn_local(async move {
        while let Some(event) = rx.recv().await {
            let Some(msg) = event.to_std_spot_order_msg() else {
                continue;
            };
            let wrapped = BasicAccountEventMsg::create(
                BasicAccountEventType::OrderUpdate,
                BasicAccountScope::BinanceStdSpot,
                msg.to_bytes(),
            );
            let key = binance_order_dedup_key(BasicAccountScope::BinanceStdSpot, &msg);
            let _ = DirectAccountEventSink.emit_with_dedup_key(wrapped.to_bytes(), key);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{
        account_monitor_fix_er_enabled, binance_std_cm_wallet_msg_from_row,
        binance_std_um_account_status_from_result, build_ws_url, exec_account_event_allowed,
        BinanceStdUmBalanceRow,
    };
    use bytes::Bytes;
    use mkt_parsers::msg::basic_account_msg::{
        BasicAccountEventMsg, BasicAccountEventType, BasicAccountScope,
    };
    use order_common::TradingVenue;

    #[tokio::test]
    async fn account_rest_uses_required_source_address() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let accepted = tokio::spawn(async move {
            let (mut socket, peer) = server.accept().await.unwrap();
            let mut request = [0; 4096];
            let read = socket.read(&mut request).await.unwrap();
            assert!(read > 0, "client sent no request");
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .unwrap();
            peer.ip()
        });
        let timeout = std::time::Duration::from_secs(3);
        assert!(super::build_binance_rest_client(None, timeout).is_err());
        assert!(super::build_binance_rest_client(Some("invalid"), timeout).is_err());
        let client = super::build_binance_rest_client(Some("127.0.0.2"), timeout).unwrap();
        let response = client
            .get(format!("http://{address}/account"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(accepted.await.unwrap().to_string(), "127.0.0.2");
    }

    #[tokio::test]
    async fn account_wallet_websocket_keeps_source_address() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let accepted = tokio::spawn(async move {
            let (socket, peer) = server.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let request = ws.next().await.unwrap().unwrap();
            let value: serde_json::Value =
                serde_json::from_str(request.to_text().unwrap()).unwrap();
            assert_eq!(value["method"], "v2/account.status");
            ws.send(Message::Close(None)).await.unwrap();
            peer.ip()
        });
        let (_shutdown, mut receiver) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            super::run_binance_std_um_wallet_poller_session(
                &format!("ws://{address}/account"),
                "127.0.0.2",
                "test-key",
                "test-secret",
                20,
                5000,
                &mut receiver,
            ),
        )
        .await
        .unwrap();
        assert!(result.is_err()); // The mock server closes after the first query.
        assert_eq!(accepted.await.unwrap().to_string(), "127.0.0.2");
    }

    #[test]
    fn exec_forwarding_isolates_positions_but_retains_shared_collateral_risk() {
        for kind in [
            BasicAccountEventType::PositionUpdate,
            BasicAccountEventType::UnrealizedPnlUpdate,
        ] {
            let cm = BasicAccountEventMsg::create(
                kind,
                BasicAccountScope::BinanceUnifiedCm,
                Bytes::new(),
            )
            .to_bytes();
            let um =
                BasicAccountEventMsg::create(kind, BasicAccountScope::BinanceUnified, Bytes::new())
                    .to_bytes();
            assert!(exec_account_event_allowed(
                TradingVenue::BinanceCoinFutures,
                &cm
            ));
            assert!(!exec_account_event_allowed(
                TradingVenue::BinanceFutures,
                &cm
            ));
            assert!(exec_account_event_allowed(
                TradingVenue::BinanceFutures,
                &um
            ));
            assert!(!exec_account_event_allowed(
                TradingVenue::BinanceCoinFutures,
                &um
            ));
        }
        for kind in [
            BasicAccountEventType::BalanceUpdate,
            BasicAccountEventType::AccountRisk,
            BasicAccountEventType::BorrowInterest,
        ] {
            let shared =
                BasicAccountEventMsg::create(kind, BasicAccountScope::BinanceUnified, Bytes::new())
                    .to_bytes();
            assert!(exec_account_event_allowed(
                TradingVenue::BinanceCoinFutures,
                &shared
            ));
            assert!(exec_account_event_allowed(
                TradingVenue::BinanceFutures,
                &shared
            ));
        }
    }

    #[tokio::test]
    async fn listen_key_rotation_replaces_live_and_connecting_sockets() {
        use super::{spawn_user_stream_path, UserStreamKind};
        use std::time::Duration;
        use tokio::{net::TcpListener, sync::watch, time::timeout};
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (key, rx) = watch::channel("first".to_string());
        let (stop, shutdown) = watch::channel(false);
        let task = spawn_user_stream_path(
            "test".to_string(),
            format!("ws://{}/private", server.local_addr().unwrap()),
            "127.0.0.1".to_string(),
            Some(rx),
            shutdown,
            None,
            true,
            BasicAccountScope::BinanceStdUm,
            UserStreamKind::ListenKeyUrl,
        );

        timeout(Duration::from_secs(3), async {
            let (first, _) = server.accept().await.unwrap();
            let _open =
                tokio_tungstenite::accept_hdr_async(first, |r: &Request, response: Response| {
                    assert_eq!(r.uri().query(), Some("listenKey=first"));
                    Ok(response)
                })
                .await
                .unwrap();
            key.send("first".to_string()).unwrap();
            assert!(timeout(Duration::from_millis(40), server.accept())
                .await
                .is_err());

            key.send("second".to_string()).unwrap();
            let (_stalled_handshake, _) = server.accept().await.unwrap();
            key.send("third".to_string()).unwrap();
            let (third, _) = server.accept().await.unwrap();
            let _active =
                tokio_tungstenite::accept_hdr_async(third, |r: &Request, response: Response| {
                    assert_eq!(r.uri().query(), Some("listenKey=third"));
                    Ok(response)
                })
                .await
                .unwrap();
            stop.send(true).unwrap();
            task.await.unwrap();
        })
        .await
        .expect("rotation and shutdown must interrupt the connection");
    }

    #[test]
    fn build_ws_url_uses_private_query_format_for_new_private_base() {
        assert_eq!(
            build_ws_url("wss://fstream.binance.com/private", "abc123"),
            "wss://fstream.binance.com/private/ws?listenKey=abc123"
        );
        assert_eq!(
            build_ws_url("wss://fstream.binance.com/private/ws", "abc123"),
            "wss://fstream.binance.com/private/ws?listenKey=abc123"
        );
    }

    #[test]
    fn build_ws_url_keeps_pm_path_format() {
        assert_eq!(
            build_ws_url("wss://fstream.binance.com/pm", "abc123"),
            "wss://fstream.binance.com/pm/ws/abc123"
        );
    }

    #[test]
    fn build_ws_url_uses_dstream_listen_key_path_for_coin_futures() {
        assert_eq!(
            build_ws_url("wss://dstream.binance.com", "cm-key"),
            "wss://dstream.binance.com/ws/cm-key"
        );
    }

    #[test]
    fn coin_wallet_row_uses_withdraw_available_and_coin_equity() {
        let row = BinanceStdUmBalanceRow {
            asset: "BTC".to_string(),
            balance: "1.2".to_string(),
            cross_wallet_balance: "1.0".to_string(),
            cross_un_pnl: "0.1".to_string(),
            available_balance: "0.3".to_string(),
            max_withdraw_amount: "0.25".to_string(),
            margin_available: false,
            update_time: 123,
        };
        let msg = binance_std_cm_wallet_msg_from_row(&row, 456).unwrap();
        assert_eq!(msg.asset, "BTC");
        assert!((msg.cross_equity() - 1.1).abs() < 1e-12);
        assert!((msg.available_balance - 0.3).abs() < 1e-12);
        assert!(msg.margin_available != 0);
    }

    #[test]
    fn std_um_account_status_uses_account_totals_with_mixed_collateral() {
        let result = serde_json::json!({
            "multiAssetsMargin": true,
            "totalMarginBalance": "14750.5",
            "totalMaintMargin": "500",
            "totalInitialMargin": "2500",
            "updateTime": 1700000000007_i64,
            "assets": [
                {
                    "asset": "USDT",
                    "walletBalance": "5000",
                    "crossWalletBalance": "4900",
                    "crossUnPnl": "100",
                    "availableBalance": "2500",
                    "maxWithdrawAmount": "2000",
                    "marginAvailable": true,
                    "updateTime": 1700000000008_i64
                },
                {
                    "asset": "BFUSD",
                    "walletBalance": "10000",
                    "crossWalletBalance": "10000",
                    "crossUnPnl": "0",
                    "availableBalance": "9750.5",
                    "maxWithdrawAmount": "10000",
                    "marginAvailable": true,
                    "updateTime": 1700000000009_i64
                }
            ],
            "positions": []
        });

        let (risk, wallets) = binance_std_um_account_status_from_result(&result, 1_700_000_000_010)
            .expect("mixed collateral account status");
        assert!((risk.actual_equity_usd - 14_750.5).abs() < 1e-9);
        assert!((risk.margin_ratio - 29.501).abs() < 1e-9);
        assert_eq!(wallets.len(), 2);
        assert_eq!(wallets[0].asset, "USDT");
        assert!((wallets[0].balance - 5_000.0).abs() < 1e-9);
        assert!((wallets[0].cross_equity() - 5_000.0).abs() < 1e-9);
        assert_eq!(wallets[1].asset, "BFUSD");
        assert!((wallets[1].balance - 10_000.0).abs() < 1e-9);
        assert!((wallets[1].cross_equity() - 10_000.0).abs() < 1e-9);
    }

    #[test]
    fn std_spot_fix_er_defaults_on_and_can_be_disabled() {
        std::env::remove_var("BINANCE_ACCOUNT_MONITOR_FIX_ER");
        assert!(account_monitor_fix_er_enabled());
        std::env::set_var("BINANCE_ACCOUNT_MONITOR_FIX_ER", "off");
        assert!(!account_monitor_fix_er_enabled());
        std::env::remove_var("BINANCE_ACCOUNT_MONITOR_FIX_ER");
    }
}

fn setup_signals(shutdown_tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        if signal::ctrl_c().await.is_ok() {
            let _ = shutdown_tx.send(true);
        }
    });
}

#[derive(Clone)]
enum UserStreamKind {
    ListenKeyUrl,
    SpotWsApiSignature { api_key: String, api_secret: String },
}

impl UserStreamKind {
    fn as_str(&self) -> &'static str {
        match self {
            UserStreamKind::ListenKeyUrl => "listen_key_url",
            UserStreamKind::SpotWsApiSignature { .. } => "spot_ws_api_signature",
        }
    }
}

struct UserStreamConfig {
    stream_label: &'static str,
    ws_base: String,
    rest_base: String,
    secondary_ws_base: Option<String>,
    secondary_rest_base: Option<String>,
    listen_key_path: String,
    parse_balances_from_account_update: bool,
    account_scope: BasicAccountScope,
    stream_kind: UserStreamKind,
    primary_listen_key_rx: Option<watch::Receiver<String>>,
    secondary_listen_key_rx: Option<watch::Receiver<String>>,
}

fn stream_local_ips(
    stream_label: &str,
    non_um_primary_ip: &str,
    non_um_secondary_ip: &str,
    binance_um_whitelist_ip: Option<&str>,
) -> (String, String) {
    if stream_label == "fapi" {
        if let Some(ip) = binance_um_whitelist_ip {
            let secondary_ip = if non_um_primary_ip != ip {
                non_um_primary_ip
            } else {
                non_um_secondary_ip
            };
            return (ip.to_string(), secondary_ip.to_string());
        }
    }
    (
        non_um_primary_ip.to_string(),
        non_um_secondary_ip.to_string(),
    )
}

fn spawn_user_stream_path(
    name: String,
    ws_base: String,
    local_ip: String,
    mut listen_key_rx: Option<watch::Receiver<String>>,
    shutdown_rx: watch::Receiver<bool>,
    restart_policy: Option<SessionRestartPolicy>,
    parse_balances_from_account_update: bool,
    account_scope: BasicAccountScope,
    stream_kind: UserStreamKind,
) -> tokio::task::JoinHandle<()> {
    let mut stopping = shutdown_rx.clone();
    let run_path = async move {
        loop {
            let listen_key = match &stream_kind {
                UserStreamKind::ListenKeyUrl => {
                    let Some(rx) = listen_key_rx.as_mut() else {
                        error!(
                            "[{}] missing listenKey receiver for ListenKeyUrl stream",
                            name
                        );
                        break;
                    };

                    let mut key = rx.borrow().clone();
                    while key.is_empty() {
                        if rx.changed().await.is_err() {
                            return;
                        }
                        key = rx.borrow().clone();
                    }
                    key
                }
                UserStreamKind::SpotWsApiSignature { .. } => String::new(),
            };

            let url = match &stream_kind {
                UserStreamKind::ListenKeyUrl => build_ws_url(&ws_base, &listen_key),
                UserStreamKind::SpotWsApiSignature { .. } => ws_base.clone(),
            };
            info!(
                "[{}] connecting to {} (local_ip='{}')",
                name, ws_base, local_ip
            );
            let (raw_tx, _) = tokio::sync::broadcast::channel::<Bytes>(1);
            let mut conn = MktConnection::new(
                url,
                serde_json::json!({}),
                raw_tx.clone(),
                shutdown_rx.clone(),
            );
            if !local_ip.is_empty() {
                conn.local_ip = Some(local_ip.clone());
            }
            let parser = BinanceBasicAccountEventParser::new(
                parse_balances_from_account_update,
                account_scope,
            );
            let handler_name = name.clone();
            let handler_local_ip = local_ip.clone();
            let raw_handler = Box::new(move |b: Bytes| {
                if let Ok(s) = std::str::from_utf8(&b) {
                    debug!("[{}][ip={}] ws json: {}", handler_name, handler_local_ip, s);
                } else {
                    debug!(
                        "[{}][ip={}] ws bin: {} bytes",
                        handler_name,
                        handler_local_ip,
                        b.len()
                    );
                }
                let _ = parser.parse(b, &DirectAccountEventSink);
            });

            let mut runner: Box<dyn MktConnectionHandler> = match &stream_kind {
                UserStreamKind::ListenKeyUrl => {
                    let mut runner = BinanceUserDataConnection::new(conn, restart_policy)
                        .with_connection_label(name.clone());
                    runner.set_raw_handler(raw_handler);
                    Box::new(runner)
                }
                UserStreamKind::SpotWsApiSignature {
                    api_key,
                    api_secret,
                } => {
                    let mut runner = BinanceSpotWsApiUserDataConnection::new(
                        conn,
                        api_key.clone(),
                        api_secret.clone(),
                    );
                    runner.set_raw_handler(raw_handler);
                    Box::new(runner)
                }
            };

            // start_ws retries internally, including while the socket is idle or connecting.
            // Dropping it on rotation also drops the old socket and its pending retries.
            let run = async {
                if let Err(e) = runner.start_ws().await {
                    error!("[{}] connection error: {}", name, e);
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            };
            if let Some(rx) = listen_key_rx.as_mut() {
                tokio::select! {
                    biased;
                    changed = rx.wait_for(|key| key != &listen_key) => {
                        if changed.is_err() {
                            return;
                        }
                        info!("[{}] listenKey changed; rebuilding user-data connection", name);
                    }
                    _ = run => {}
                }
            } else {
                run.await;
            }
        }
    };
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = stopping.wait_for(|stop| *stop) => {}
            _ = run_path => {}
        }
    })
}

/// 打印解析后的账户事件（basic）
fn log_parsed_event(msg: &Bytes) {
    let Some((event_type, account_scope, payload)) = split_basic_account_event(msg.as_ref()) else {
        return;
    };

    match event_type {
        BasicAccountEventType::OrderUpdate => {
            if let Ok(m) = BinanceBasicOrderMsg::from_bytes(payload) {
                let venue = match m.venue {
                    BinanceBasicOrderMsg::VENUE_MARGIN => "margin",
                    BinanceBasicOrderMsg::VENUE_UM => "um",
                    BinanceBasicOrderMsg::VENUE_CM => "cm",
                    _ => "unknown",
                };
                debug!(
                    "Binance OrderUpdate: scope={} venue={} sym={} side={:?} x={} X={} cli_id={} ord_id={} price={} qty={} last_qty={} filled={}",
                    account_scope.as_str(),
                    venue,
                    m.symbol,
                    Side::from_u8(m.side).unwrap_or(Side::Buy),
                    ExecutionType::from_u8(m.execution_type)
                        .unwrap_or(ExecutionType::New)
                        .as_str(),
                    OrderStatus::from_u8(m.order_status)
                        .unwrap_or(OrderStatus::New)
                        .as_str(),
                    m.client_order_id,
                    m.order_id,
                    m.price,
                    m.quantity,
                    m.last_executed_quantity,
                    m.cumulative_filled_quantity
                );
            }
        }
        BasicAccountEventType::TradeUpdateLite => {
            if let Ok(m) = BasicTradeLiteMsg::from_bytes(payload) {
                debug!(
                    "Binance TradeUpdateLite: scope={} venue=um sym={} side={:?} cli_id={} trade_id={} last_px={} last_qty={} maker={}",
                    account_scope.as_str(),
                    m.symbol,
                    Side::from_u8(m.side).unwrap_or(Side::Buy),
                    m.client_order_id,
                    m.trade_id_str(),
                    m.last_executed_price,
                    m.last_executed_quantity,
                    m.is_maker != 0
                );
            }
        }
        BasicAccountEventType::BalanceUpdate => {
            if let Ok(m) = BasicBalanceMsg::from_bytes(payload) {
                debug!(
                    "Binance BalanceUpdate: scope={} ts={} symbol={} wallet={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.symbol,
                    m.wallet
                );
            }
        }
        BasicAccountEventType::PositionUpdate => {
            if let Ok(m) = BasicPositionMsg::from_bytes(payload) {
                debug!(
                    "Binance PositionUpdate: scope={} ts={} inst={} side={} amt={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.inst_id,
                    m.position_side,
                    m.position_amount
                );
            }
        }
        BasicAccountEventType::BorrowInterest => {
            if let Ok(m) = BasicBorrowInterestMsg::from_bytes(payload) {
                info!(
                    "Binance BorrowInterest: scope={} ts={} symbol={} borrowed={} interest={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.symbol,
                    m.borrowed,
                    m.interest
                );
            }
        }
        BasicAccountEventType::UnrealizedPnlUpdate => {
            if let Ok(m) = BasicUmUnrealizedMsg::from_bytes(payload) {
                debug!(
                    "Binance UnrealizedPnl: scope={} ts={} inst={} side={} pnl={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.inst_id,
                    m.position_side,
                    m.unrealized_pnl
                );
            }
        }
        BasicAccountEventType::AccountRisk => {
            if let Ok(m) = BasicAccountRiskMsg::from_bytes(payload) {
                let calc_margin_ratio = if m.maintenance_margin_usd.abs() > f64::EPSILON {
                    m.adj_equity_usd / m.maintenance_margin_usd
                } else {
                    0.0
                };
                let diff = m.margin_ratio - calc_margin_ratio;
                debug!(
                    "Binance AccountRisk: scope={} ts={} adj_eq_usd={:.2} actual_eq_usd={:.2} maint_margin_usd={:.2} initial_margin_usd={:.2} margin_ratio={:.6} calc_margin_ratio={:.6} diff={:.6}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.adj_equity_usd,
                    m.actual_equity_usd,
                    m.maintenance_margin_usd,
                    m.initial_margin_usd,
                    m.margin_ratio,
                    calc_margin_ratio,
                    diff
                );
            }
        }
        BasicAccountEventType::BinanceStdUmWalletSnapshot => {
            if let Ok(m) = BinanceStdUmWalletSnapshotMsg::from_bytes(payload) {
                debug!(
                    "Binance StdUmWalletSnapshot event: scope={} ts={} asset={} balance={:.8} cross_wallet={:.8} cross_un_pnl={:.8} cross_equity={:.8} available={:.8} max_withdraw={:.8} margin_available={} update_time={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.asset,
                    m.balance,
                    m.cross_wallet_balance,
                    m.cross_un_pnl,
                    m.cross_equity(),
                    m.available_balance,
                    m.max_withdraw_amount,
                    m.margin_available != 0,
                    m.update_time
                );
            }
        }
        BasicAccountEventType::HyperliquidFill
        | BasicAccountEventType::HyperliquidSnapshotComplete
        | BasicAccountEventType::HyperliquidFactReplayControl
        | BasicAccountEventType::HyperliquidFunding
        | BasicAccountEventType::HyperliquidLedger
        | BasicAccountEventType::HyperliquidSpotBalance
        | BasicAccountEventType::HyperliquidPerpDexState
        | BasicAccountEventType::HyperliquidTwapSliceFill
        | BasicAccountEventType::HyperliquidTwapHistory
        | BasicAccountEventType::HyperliquidNativeEvent
        | BasicAccountEventType::ExternalFuturesFill
        | BasicAccountEventType::CqgOrderRecovery
        | BasicAccountEventType::CqgAccount
        | BasicAccountEventType::RapidXFinancial => {}
        BasicAccountEventType::Error => {}
    }
}

/// 统一的账户事件去重器（basic）
struct AccountEventDeduper {
    seen: HashSet<u64>,
    order: VecDeque<u64>,
    capacity: usize,
}

impl AccountEventDeduper {
    fn new(capacity: usize) -> Self {
        Self {
            seen: HashSet::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn should_forward_key(&mut self, key: u64) -> bool {
        self.remember_key(key)
    }

    /// 检查是否应该转发此消息（返回 true 表示应该转发，false 表示重复消息）
    fn should_forward(&mut self, msg: &Bytes) -> bool {
        let Some((event_type, account_scope, payload)) = split_basic_account_event(msg.as_ref())
        else {
            return true;
        };

        let key_opt = match event_type {
            BasicAccountEventType::BalanceUpdate => BasicBalanceMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_balance(&m)),
            BasicAccountEventType::PositionUpdate => BasicPositionMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_position(&m)),
            BasicAccountEventType::BorrowInterest => BasicBorrowInterestMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_borrow_interest(&m)),
            BasicAccountEventType::UnrealizedPnlUpdate => BasicUmUnrealizedMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_unrealized_pnl(&m)),
            BasicAccountEventType::TradeUpdateLite => BasicTradeLiteMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_trade_lite(&m)),
            BasicAccountEventType::AccountRisk => BasicAccountRiskMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_account_risk(&m)),
            BasicAccountEventType::BinanceStdUmWalletSnapshot => {
                BinanceStdUmWalletSnapshotMsg::from_bytes(payload)
                    .ok()
                    .map(|m| self.key_binance_std_um_wallet_snapshot(&m))
            }
            BasicAccountEventType::OrderUpdate => BinanceBasicOrderMsg::from_bytes(payload)
                .ok()
                .map(|m| self.key_binance_basic_order(&m)),
            BasicAccountEventType::HyperliquidFill
            | BasicAccountEventType::HyperliquidSnapshotComplete
            | BasicAccountEventType::HyperliquidFactReplayControl
            | BasicAccountEventType::HyperliquidFunding
            | BasicAccountEventType::HyperliquidLedger
            | BasicAccountEventType::HyperliquidSpotBalance
            | BasicAccountEventType::HyperliquidPerpDexState
            | BasicAccountEventType::HyperliquidTwapSliceFill
            | BasicAccountEventType::HyperliquidTwapHistory
            | BasicAccountEventType::HyperliquidNativeEvent
            | BasicAccountEventType::ExternalFuturesFill
            | BasicAccountEventType::CqgOrderRecovery
            | BasicAccountEventType::CqgAccount
            | BasicAccountEventType::RapidXFinancial => return true,
            BasicAccountEventType::Error => return true,
        };

        let Some(key) = key_opt else {
            return true;
        };

        let key = self.hash64(&[account_scope as u32 as u64, key]);

        self.remember_key(key)
    }

    fn remember_key(&mut self, key: u64) -> bool {
        if self.seen.contains(&key) {
            return false;
        }

        self.seen.insert(key);
        self.order.push_back(key);

        if self.order.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.seen.remove(&old);
            }
        }

        true
    }

    fn hash64(&self, parts: &[u64]) -> u64 {
        let mut hasher = DefaultHasher::new();
        for p in parts {
            p.hash(&mut hasher);
        }
        hasher.finish()
    }

    fn hash_str64(&self, s: &str) -> u64 {
        let mut hasher = DefaultHasher::new();
        s.hash(&mut hasher);
        hasher.finish()
    }

    fn key_balance(&self, msg: &BasicBalanceMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::BalanceUpdate as u32 as u64,
            msg.timestamp as u64,
            self.hash_str64(&msg.symbol),
            msg.wallet.to_bits(),
        ])
    }

    fn key_borrow_interest(&self, msg: &BasicBorrowInterestMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::BorrowInterest as u32 as u64,
            msg.timestamp as u64,
            self.hash_str64(&msg.symbol),
            msg.borrowed.to_bits(),
            msg.interest.to_bits(),
        ])
    }

    fn key_position(&self, msg: &BasicPositionMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::PositionUpdate as u32 as u64,
            msg.timestamp as u64,
            self.hash_str64(&msg.inst_id),
            msg.position_side as u8 as u64,
            msg.position_amount.to_bits() as u64,
        ])
    }

    fn key_unrealized_pnl(&self, msg: &BasicUmUnrealizedMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::UnrealizedPnlUpdate as u32 as u64,
            msg.timestamp as u64,
            self.hash_str64(&msg.inst_id),
            msg.position_side as u8 as u64,
            msg.unrealized_pnl.to_bits(),
        ])
    }

    fn key_account_risk(&self, msg: &BasicAccountRiskMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::AccountRisk as u32 as u64,
            msg.timestamp as u64,
            msg.adj_equity_usd.to_bits(),
            msg.maintenance_margin_usd.to_bits(),
            msg.margin_ratio.to_bits(),
        ])
    }

    fn key_binance_std_um_wallet_snapshot(&self, msg: &BinanceStdUmWalletSnapshotMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::BinanceStdUmWalletSnapshot as u32 as u64,
            msg.timestamp as u64,
            msg.update_time as u64,
            self.hash_str64(&msg.asset),
            msg.balance.to_bits(),
            msg.cross_wallet_balance.to_bits(),
            msg.cross_un_pnl.to_bits(),
            msg.available_balance.to_bits(),
            msg.max_withdraw_amount.to_bits(),
        ])
    }

    fn key_binance_basic_order(&self, msg: &BinanceBasicOrderMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::OrderUpdate as u32 as u64,
            msg.order_id as u64,
            msg.client_order_id as u64,
            msg.event_time as u64,
            msg.order_status as u64,
            msg.cumulative_filled_quantity.to_bits(),
        ])
    }

    fn key_trade_lite(&self, msg: &BasicTradeLiteMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::TradeUpdateLite as u32 as u64,
            msg.client_order_id as u64,
            self.hash_str64(msg.trade_id_str()),
            msg.event_time as u64,
            msg.last_executed_price.to_bits(),
            msg.last_executed_quantity.to_bits(),
        ])
    }
}
