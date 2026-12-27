//! Bitget UTA 账户监控程序
//!
//! 功能：
//! - 连接 Bitget UTA 私有 WebSocket 频道
//! - 使用 API Key/Secret/Passphrase 登录鉴权
//! - 订阅 account / positions / orders 频道
//! - 解析账户事件并通过 Iceoryx 转发
//! - 支持主备双路连接

use account_common::bitget_auth::{
    build_account_subscribe_message, build_fast_fill_subscribe_message,
    build_orders_subscribe_message, build_positions_subscribe_message, BitgetCredentials,
    BitgetPrivateWsUrls,
};
use account_monitor_common::bitget_user_stream::BitgetUserDataConnection;
use account_monitor_common::order_stream_health::{OrderHealthPublisher, OrderVenue, HEARTBEAT};
use account_monitor_common::pm_forwarder::PmForwarder;
use anyhow::Result;
use bytes::Bytes;
use log::{debug, error, info, warn};
use mkt_parsers::account_event::bitget_account_event_parser::BitgetAccountEventParser;
use mkt_parsers::account_event::{AccountEventSink, Parser as AccountEventParser};
use mkt_parsers::msg::basic_account_msg::{
    split_basic_account_event, BasicAccountEventMsg, BasicAccountEventType, BasicAccountRiskMsg,
    BasicAccountScope, BasicBalanceMsg, BasicBorrowInterestMsg, BasicPositionMsg,
    BasicTradeLiteMsg, BasicUmUnrealizedMsg,
};
use mkt_parsers::msg::bitget_account_msg::BitgetBasicOrderMsg;
use runtime_common::mkt_cfg::load_local_ips_preferring_trade_engine;
use runtime_common::ws_connection::{MktConnection, MktConnectionHandler};
use std::cell::RefCell;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::net::IpAddr;
use std::time::Duration;
use tokio::sync::watch;
use trade_engine::query_parsers::bitget_account_balance_snapshot::parse_bitget_account_balance_snapshot;
use trade_engine::query_parsers::bitget_positions_snapshot::parse_bitget_positions_snapshot;

struct DirectAccountForwarder {
    forwarder: PmForwarder,
    order_health: OrderHealthPublisher,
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
            .is_some_and(|venue| !trade_engine::native_uta_exec::account_event_allowed(venue, &msg))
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

fn init_direct_forwarder(
    exchange: &str,
    exec_venue: Option<order_common::TradingVenue>,
) -> Result<()> {
    // The stream allows one publisher, so a restarted monitor closes its old one first.
    DIRECT_FORWARDER.with(|cell| cell.borrow_mut().take());
    let state = DirectAccountForwarder {
        forwarder: PmForwarder::new(exchange)?,
        order_health: OrderHealthPublisher::new(OrderVenue::Bitget)?,
        deduper: AccountEventDeduper::new(8192),
        exec_venue,
    };
    DIRECT_FORWARDER.with(|cell| {
        *cell.borrow_mut() = Some(state);
    });
    Ok(())
}

fn forward_account_event(msg: Bytes) -> bool {
    DirectAccountEventSink.emit(msg)
}

fn update_order_health(f: impl FnOnce(&mut OrderHealthPublisher)) {
    DIRECT_FORWARDER.with(|cell| {
        if let Some(state) = cell.borrow_mut().as_mut() {
            f(&mut state.order_health);
        }
    });
}

fn log_forwarder_stats() {
    DIRECT_FORWARDER.with(|cell| {
        if let Some(state) = cell.borrow_mut().as_mut() {
            state.forwarder.log_stats();
        }
    });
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
    configured_venues
        .iter()
        .any(|value| value == "bitget-coin-futures")
}

pub async fn run(
    mut shutdown_rx: watch::Receiver<bool>,
    exec_venue: Option<order_common::TradingVenue>,
) -> Result<()> {
    let credentials = BitgetCredentials::from_env()?;
    let configured_venues = exec_venue
        .map(|v| vec![v.data_pub_slug().to_owned()])
        .unwrap_or_else(configured_venue_values);
    let poll_coin_futures = coin_futures_enabled(&configured_venues);
    info!(
        "Bitget position scopes: usdt_futures=true coin_futures={} configured_venues={:?}",
        poll_coin_futures, configured_venues
    );

    let ws_url = BitgetPrivateWsUrls::PRIVATE.to_string();

    let ((primary_ip, secondary_ip), ip_source) = load_local_ips_preferring_trade_engine().await?;
    let session_max = None;
    info!(
        "Primary IP='{}', Secondary IP='{}', session_max={:?} (local_ip_source: {})",
        primary_ip, secondary_ip, session_max, ip_source
    );

    let mut subscribe_messages = vec![
        build_account_subscribe_message(),
        build_positions_subscribe_message(),
        build_fast_fill_subscribe_message(),
        serde_json::json!({"op":"subscribe","args":[{"instType":"UTA","topic":"fill"}]}),
    ];
    subscribe_messages.extend(build_orders_subscribe_message());

    init_direct_forwarder("bitget", exec_venue)?;
    let mut orders_tick = tokio::time::interval(HEARTBEAT);
    orders_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stats = tokio::time::interval(Duration::from_secs(30));
    let mut balance_poll = spawn_bitget_balance_poll(
        credentials.clone(),
        primary_ip.clone(),
        exec_venue,
        shutdown_rx.clone(),
    );
    let mut position_poll = spawn_bitget_position_poll(
        credentials.clone(),
        primary_ip.clone(),
        exec_venue,
        shutdown_rx.clone(),
        poll_coin_futures,
    );

    let mut primary = spawn_bitget_stream_path(
        "primary",
        &ws_url,
        primary_ip.clone(),
        credentials.clone(),
        subscribe_messages.clone(),
        shutdown_rx.clone(),
        session_max,
    );
    let mut secondary = spawn_bitget_stream_path(
        "secondary",
        &ws_url,
        secondary_ip.clone(),
        credentials.clone(),
        subscribe_messages.clone(),
        shutdown_rx.clone(),
        session_max,
    );

    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => { break; }
            _ = orders_tick.tick() => update_order_health(|p| p.heartbeat()),
            _ = stats.tick() => {
                log_forwarder_stats();
            }
            res = &mut balance_poll => {
                match res {
                    Ok(()) => warn!("balance poll task exited; restarting"),
                    Err(e) => warn!("balance poll task join error: {}; restarting", e),
                }
                if !*shutdown_rx.borrow() {
                    balance_poll = spawn_bitget_balance_poll(
                        credentials.clone(),
                        primary_ip.clone(),
                        exec_venue, shutdown_rx.clone(),
                    );
                }
            }
            res = &mut position_poll => {
                match res {
                    Ok(()) => warn!("position poll task exited; restarting"),
                    Err(e) => warn!("position poll task join error: {}; restarting", e),
                }
                if !*shutdown_rx.borrow() {
                    position_poll = spawn_bitget_position_poll(
                        credentials.clone(),
                        primary_ip.clone(),
                        exec_venue, shutdown_rx.clone(),
                        poll_coin_futures,
                    );
                }
            }
            res = &mut primary => {
                match res {
                    Ok(()) => warn!("primary task exited; restarting"),
                    Err(e) => warn!("primary task join error: {}; restarting", e),
                }
                if !*shutdown_rx.borrow() {
                    primary = spawn_bitget_stream_path(
                        "primary",
                        &ws_url,
                        primary_ip.clone(),
                        credentials.clone(),
                        subscribe_messages.clone(),
                        shutdown_rx.clone(),
                        session_max,
                    );
                }
            }
            res = &mut secondary => {
                match res {
                    Ok(()) => warn!("secondary task exited; restarting"),
                    Err(e) => warn!("secondary task join error: {}; restarting", e),
                }
                if !*shutdown_rx.borrow() {
                    secondary = spawn_bitget_stream_path(
                        "secondary",
                        &ws_url,
                        secondary_ip.clone(),
                        credentials.clone(),
                        subscribe_messages.clone(),
                        shutdown_rx.clone(),
                        session_max,
                    );
                }
            }
        }
    }

    update_order_health(OrderHealthPublisher::disconnect);
    info!("Bitget account monitor shutdown complete");
    Ok(())
}

fn build_bitget_rest_client(
    exec_venue: Option<order_common::TradingVenue>,
    local_ip: Option<&str>,
    timeout: Duration,
) -> Result<reqwest::Client> {
    if exec_venue == Some(order_common::TradingVenue::BitgetFutures) {
        return trade_engine::native_uta_exec::account_client();
    }
    let builder = runtime_common::rest::client_builder().timeout(timeout);
    let builder = match local_ip.map(str::trim).filter(|ip| !ip.is_empty()) {
        Some(ip) if ip != "0.0.0.0" => {
            let parsed: IpAddr = ip
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid Bitget REST local_ip {}: {}", ip, e))?;
            builder.local_address(parsed)
        }
        _ => builder,
    };
    builder
        .build()
        .map_err(|e| anyhow::anyhow!("build Bitget REST client failed: {}", e))
}

fn wrap_basic_payload(account_scope: BasicAccountScope, payload: Bytes) -> Option<Bytes> {
    let event_type = mkt_parsers::msg::basic_account_msg::get_basic_event_type(&payload);
    if matches!(event_type, BasicAccountEventType::Error) {
        return None;
    }
    Some(BasicAccountEventMsg::create(event_type, account_scope, payload).to_bytes())
}

fn send_wrapped_payload(payload: Bytes, context: &str) {
    send_wrapped_payload_for_scope(BasicAccountScope::BitgetUnified, payload, context);
}

fn send_wrapped_payload_for_scope(scope: BasicAccountScope, payload: Bytes, context: &str) {
    if let Some(wrapped) = wrap_basic_payload(scope, payload) {
        if !forward_account_event(wrapped) {
            warn!("failed to forward {}", context);
        }
    }
}

fn sign_bitget_rest_request(
    credentials: &BitgetCredentials,
    timestamp_ms: i64,
    method: &str,
    request_path: &str,
) -> String {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    type HmacSha256 = Hmac<Sha256>;
    let payload = format!("{}{}{}", timestamp_ms, method.to_uppercase(), request_path);
    let mut mac = HmacSha256::new_from_slice(credentials.secret_key.as_bytes())
        .expect("HMAC can take any size");
    mac.update(payload.as_bytes());
    BASE64.encode(mac.finalize().into_bytes())
}

async fn bitget_rest_get_account_assets(
    client: &reqwest::Client,
    credentials: &BitgetCredentials,
) -> Result<String> {
    let timestamp_ms = chrono::Utc::now().timestamp_millis();
    let path = "/api/v3/account/assets";
    let sign = sign_bitget_rest_request(credentials, timestamp_ms, "GET", path);
    let url = format!("https://api.bitget.com{}", path);

    let request = client
        .get(url)
        .header("ACCESS-KEY", &credentials.api_key)
        .header("ACCESS-SIGN", sign)
        .header("ACCESS-TIMESTAMP", timestamp_ms.to_string())
        .header("ACCESS-PASSPHRASE", &credentials.passphrase)
        .header("locale", "zh-CN");
    let (status, body) = runtime_common::rest::fetch_complete(request).await?;
    if !(200..300).contains(&status) {
        anyhow::bail!(
            "bitget account assets GET failed: status={} body={}",
            status,
            body
        );
    }
    Ok(body)
}

fn parse_bitget_account_assets_snapshot(json: &str) -> Option<Vec<Bytes>> {
    parse_bitget_account_balance_snapshot(json)
}

async fn bitget_rest_get_positions(
    client: &reqwest::Client,
    credentials: &BitgetCredentials,
    category: &str,
) -> Result<String> {
    let timestamp_ms = chrono::Utc::now().timestamp_millis();
    let path = "/api/v3/position/current-position";
    let query = format!("category={category}");
    let request_path = format!("{}?{}", path, query);
    let sign = sign_bitget_rest_request(credentials, timestamp_ms, "GET", &request_path);
    let url = format!("https://api.bitget.com{}", request_path);

    let request = client
        .get(url)
        .header("ACCESS-KEY", &credentials.api_key)
        .header("ACCESS-SIGN", sign)
        .header("ACCESS-TIMESTAMP", timestamp_ms.to_string())
        .header("ACCESS-PASSPHRASE", &credentials.passphrase)
        .header("locale", "zh-CN");
    let (status, body) = runtime_common::rest::fetch_complete(request).await?;
    if !(200..300).contains(&status) {
        anyhow::bail!(
            "bitget current-position GET failed: status={} body={}",
            status,
            body
        );
    }
    Ok(body)
}

fn spawn_bitget_balance_poll(
    credentials: BitgetCredentials,
    local_ip: String,
    exec_venue: Option<order_common::TradingVenue>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client =
            match build_bitget_rest_client(exec_venue, Some(&local_ip), Duration::from_secs(10)) {
                Ok(c) => c,
                Err(e) => {
                    warn!("build Bitget REST client failed: {:?}", e);
                    return;
                }
            };
        let mut ticker = tokio::time::interval(Duration::from_secs(30));
        let mut previous_borrow_symbols: HashSet<String> = HashSet::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = ticker.tick() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    match bitget_rest_get_account_assets(&client, &credentials).await {
                        Ok(body) => {
                            if let Some(msgs) = parse_bitget_account_assets_snapshot(&body) {
                                let mut current_borrow_symbols: HashSet<String> = HashSet::new();
                                for payload in msgs {
                                    if let Ok(msg) = BasicBorrowInterestMsg::from_bytes(&payload) {
                                        current_borrow_symbols.insert(msg.symbol.clone());
                                    }
                                    send_wrapped_payload(
                                        payload,
                                        "Bitget REST balance msg",
                                    );
                                }
                                let mut stale_symbols: Vec<String> = previous_borrow_symbols
                                    .difference(&current_borrow_symbols)
                                    .cloned()
                                    .collect();
                                stale_symbols.sort();
                                let now_ms = chrono::Utc::now().timestamp_millis();
                                for symbol in stale_symbols {
                                    info!(
                                        "Bitget REST balance snapshot missing previously-seen borrow; emitting zero cleanup: symbol={}",
                                        symbol
                                    );
                                    let payload = BasicBorrowInterestMsg::create(
                                        now_ms,
                                        symbol,
                                        0.0,
                                        0.0,
                                    )
                                    .to_bytes();
                                    send_wrapped_payload(
                                        payload,
                                        "Bitget REST zero borrow cleanup",
                                    );
                                }
                                previous_borrow_symbols = current_borrow_symbols;
                            }
                        }
                        Err(e) => {
                            warn!("Bitget balance poll failed: {:?}", e);
                        }
                    }
                }
            }
        }
        info!("Bitget balance poller exiting");
    })
}

fn spawn_bitget_position_poll(
    credentials: BitgetCredentials,
    local_ip: String,
    exec_venue: Option<order_common::TradingVenue>,
    mut shutdown_rx: watch::Receiver<bool>,
    include_coin_futures: bool,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client =
            match build_bitget_rest_client(exec_venue, Some(&local_ip), Duration::from_secs(10)) {
                Ok(c) => c,
                Err(e) => {
                    warn!("build Bitget REST client failed: {:?}", e);
                    return;
                }
            };
        let mut ticker = tokio::time::interval(Duration::from_secs(30));
        let mut categories = vec![("USDT-FUTURES", BasicAccountScope::BitgetUnified)];
        if include_coin_futures {
            categories.push(("COIN-FUTURES", BasicAccountScope::BitgetUnifiedCoinFutures));
        }
        let mut previous_positions: HashMap<BasicAccountScope, HashSet<(String, char)>> =
            HashMap::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = ticker.tick() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    for (category, scope) in &categories {
                    match bitget_rest_get_positions(&client, &credentials, category).await {
                        Ok(body) => {
                            if let Some(msgs) = parse_bitget_positions_snapshot(&body) {
                                let mut current_positions: HashSet<(String, char)> = HashSet::new();
                                for payload in msgs {
                                    let event_type =
                                        mkt_parsers::msg::basic_account_msg::get_basic_event_type(&payload);
                                    if matches!(event_type, BasicAccountEventType::PositionUpdate) {
                                        if let Ok(msg) = BasicPositionMsg::from_bytes(&payload) {
                                            current_positions.insert((
                                                msg.inst_id().to_string(),
                                                msg.position_side(),
                                            ));
                                        }
                                    }
                                    send_wrapped_payload_for_scope(
                                        *scope,
                                        payload,
                                        "Bitget REST position msg",
                                    );
                                }

                                let previous = previous_positions.entry(*scope).or_default();
                                let mut stale_positions: Vec<(String, char)> = previous
                                    .difference(&current_positions)
                                    .cloned()
                                    .collect();
                                stale_positions.sort();
                                for (inst_id, side) in stale_positions {
                                    let ts = chrono::Utc::now().timestamp_millis();
                                    info!(
                                        "Bitget REST position snapshot missing previously-seen position; emitting zero cleanup: category={} inst_id={} side={}",
                                        category, inst_id, side
                                    );
                                    send_wrapped_payload_for_scope(
                                        *scope,
                                        BasicPositionMsg::create(ts, inst_id.clone(), side, 0.0)
                                            .to_bytes(),
                                        "Bitget REST zero position cleanup",
                                    );
                                    send_wrapped_payload_for_scope(
                                        *scope,
                                        BasicUmUnrealizedMsg::create(ts, inst_id, side, 0.0)
                                            .to_bytes(),
                                        "Bitget REST zero pnl cleanup",
                                    );
                                }
                                *previous = current_positions;
                            }
                        }
                        Err(e) => {
                            warn!("Bitget {} position poll failed: {:?}", category, e);
                        }
                    }
                    }
                }
            }
        }
        info!("Bitget position poller exiting");
    })
}

fn spawn_bitget_stream_path(
    name: &'static str,
    ws_url: &str,
    local_ip: String,
    credentials: BitgetCredentials,
    subscribe_messages: Vec<serde_json::Value>,
    shutdown_rx: watch::Receiver<bool>,
    session_max: Option<Duration>,
) -> tokio::task::JoinHandle<()> {
    let ws_url = ws_url.to_string();
    tokio::spawn(async move {
        loop {
            info!(
                "[{}] connecting to {} (local_ip='{}')",
                name, ws_url, local_ip
            );

            let (raw_tx, _) = tokio::sync::broadcast::channel::<Bytes>(1);

            let mut conn = MktConnection::new(
                ws_url.clone(),
                serde_json::json!({}),
                raw_tx.clone(),
                shutdown_rx.clone(),
            );
            if !local_ip.is_empty() {
                conn.local_ip = Some(local_ip.clone());
            }

            let mut runner = BitgetUserDataConnection::new(
                conn,
                credentials.clone(),
                subscribe_messages.clone(),
                session_max,
            );
            match name {
                "primary" => {
                    runner.set_order_health_handler(|up| update_order_health(|p| p.set(false, up)))
                }
                "secondary" => {
                    runner.set_order_health_handler(|up| update_order_health(|p| p.set(true, up)))
                }
                _ => {}
            }
            let parser = BitgetAccountEventParser::new();
            let handler_name = name;
            let handler_local_ip = local_ip.clone();
            runner.set_raw_handler(Box::new(move |b: Bytes| {
                if let Ok(s) = std::str::from_utf8(&b) {
                    debug!(
                        "[{}][ip={}] bitget ws json: {}",
                        handler_name, handler_local_ip, s
                    );
                } else {
                    debug!(
                        "[{}][ip={}] bitget ws bin: {} bytes",
                        handler_name,
                        handler_local_ip,
                        b.len()
                    );
                }
                let _ = parser.parse(b, &DirectAccountEventSink);
            }));

            if let Err(e) = runner.start_ws().await {
                error!("[{}] connection error: {}", name, e);
            }

            if *shutdown_rx.borrow() {
                info!("[{}] shutdown signal received, exiting", name);
                break;
            }

            info!("[{}] connection closed, reconnecting in 2s...", name);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    })
}

fn log_parsed_event(msg: &Bytes) {
    if !log::log_enabled!(target: "account_event", log::Level::Info) {
        return;
    }
    let Some((event_type, account_scope, payload)) = split_basic_account_event(msg.as_ref()) else {
        return;
    };

    if matches!(event_type, BasicAccountEventType::Error) {
        return;
    }

    match event_type {
        BasicAccountEventType::OrderUpdate => {
            if let Ok(m) = BitgetBasicOrderMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget OrderUpdate: scope={} venue={} ts={} symbol={} oid={} cloid={} side={} type={} exec={} status={} maker={} px={} qty={} filled={} fill_px={}",
                    account_scope.as_str(),
                    m.venue, m.event_time, m.symbol, m.order_id, m.client_order_id,
                    m.side, m.order_type, m.execution_type, m.order_status,
                    m.is_maker, m.price, m.quantity, m.cumulative_filled_quantity, m.last_executed_price
                );
            }
        }
        BasicAccountEventType::BalanceUpdate => {
            if let Ok(m) = BasicBalanceMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget BalanceUpdate: scope={} ts={} symbol={} wallet={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.symbol,
                    m.wallet
                );
            }
        }
        BasicAccountEventType::PositionUpdate => {
            if let Ok(m) = BasicPositionMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget PositionUpdate: scope={} ts={} inst={} side={} pos={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.inst_id,
                    m.position_side,
                    m.position_amount
                );
            }
        }
        BasicAccountEventType::UnrealizedPnlUpdate => {
            if let Ok(m) = BasicUmUnrealizedMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget UnrealizedPnl: scope={} ts={} inst={} side={} pnl={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.inst_id,
                    m.position_side,
                    m.unrealized_pnl
                );
            }
        }
        BasicAccountEventType::BorrowInterest => {
            if let Ok(m) = BasicBorrowInterestMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget BorrowInterest: scope={} ts={} symbol={} borrowed={} interest={}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.symbol,
                    m.borrowed,
                    m.interest
                );
            }
        }
        BasicAccountEventType::AccountRisk => {
            if let Ok(m) = BasicAccountRiskMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget AccountRisk: scope={} ts={} adj_eq_usd={:.2} actual_eq_usd={:.2} maint_margin_usd={:.2} initial_margin_usd={:.2} margin_ratio={:.6}",
                    account_scope.as_str(),
                    m.timestamp,
                    m.adj_equity_usd,
                    m.actual_equity_usd,
                    m.maintenance_margin_usd,
                    m.initial_margin_usd,
                    m.margin_ratio
                );
            }
        }
        BasicAccountEventType::TradeUpdateLite => {
            if let Ok(m) = BasicTradeLiteMsg::from_bytes(payload) {
                info!(target: "account_event",
                    "Bitget TradeUpdateLite: scope={} venue={} ts={} symbol={} cloid={} trade_id={} side={} maker={} last_px={} last_qty={}",
                    account_scope.as_str(),
                    m.venue,
                    m.event_time,
                    m.symbol,
                    m.client_order_id,
                    m.trade_id_str(),
                    m.side,
                    m.is_maker,
                    m.last_executed_price,
                    m.last_executed_quantity
                );
            }
        }
        _ => {}
    }
}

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

    fn should_forward(&mut self, msg: &Bytes) -> bool {
        let Some((event_type, account_scope, payload)) = split_basic_account_event(msg.as_ref())
        else {
            return true;
        };
        let key_opt = match event_type {
            BasicAccountEventType::OrderUpdate => BitgetBasicOrderMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_order(&msg)),
            BasicAccountEventType::BalanceUpdate => BasicBalanceMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_balance(&msg)),
            BasicAccountEventType::PositionUpdate => BasicPositionMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_position(&msg)),
            BasicAccountEventType::UnrealizedPnlUpdate => BasicUmUnrealizedMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_unrealized_pnl(&msg)),
            BasicAccountEventType::BorrowInterest => BasicBorrowInterestMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_borrow_interest(&msg)),
            BasicAccountEventType::AccountRisk => BasicAccountRiskMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_account_risk(&msg)),
            BasicAccountEventType::TradeUpdateLite => BasicTradeLiteMsg::from_bytes(payload)
                .ok()
                .map(|msg| self.key_trade_lite(&msg)),
            BasicAccountEventType::BinanceStdUmWalletSnapshot => return true,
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

    fn key_order(&self, msg: &BitgetBasicOrderMsg) -> u64 {
        self.hash64(&[
            BasicAccountEventType::OrderUpdate as u32 as u64,
            msg.order_id as u64,
            msg.client_order_id as u64,
            msg.event_time as u64,
            msg.order_status as u64,
            msg.cumulative_filled_quantity.to_bits(),
            msg.price.to_bits(),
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
