use account_common::bybit_auth::BybitCredentials;
use account_common::gate_auth::GateCredentials;
use account_common::{init_binance_account_mode, BinanceAccountMode};
use account_monitor_common::hyperliquid_account::discover_account_mode;
use anyhow::{bail, Context, Result};
use clap::{Parser, ValueEnum};
use hmac::{Hmac, Mac};
use log::{error, info, warn};
use mkt_signal::pre_trade::auto_collection_service::AutoCollectionService;
use mkt_signal::pre_trade::auto_repay::{BinanceRepayer, BybitRepayer, GateRepayer, RapidXRepayer};
use mkt_signal::pre_trade::auto_repay_service::AutoRepayService;
use mkt_signal::pre_trade::batch_exec_config::BatchExecConfigReloader;
use mkt_signal::pre_trade::binance_fr_position_limit_guard::BinanceFrPositionLimitGuard;
use mkt_signal::pre_trade::bitget_position_tier_guard::BitgetPositionTierGuard;
use mkt_signal::pre_trade::chase_exec_config::ChaseExecConfigReloader;
use mkt_signal::pre_trade::exec_resample_channel::ExecResampleChannel;
use mkt_signal::pre_trade::fr_position_concentration_guard::FrPositionConcentrationGuard;
use mkt_signal::pre_trade::gate_fr_risk_limit_guard::GateFrRiskLimitGuard;
use mkt_signal::pre_trade::intra_bwd_symbol_list::IntraBwdSymbolList;
use mkt_signal::pre_trade::leverage_guard::LeverageGuard;
use mkt_signal::pre_trade::manager_market_rules::ManagerMarketRulesReloader;
use mkt_signal::pre_trade::monitor_channel::{adl_spot_repair_enabled, MonitorChannel};
use mkt_signal::pre_trade::notification_client::{
    LocalNotificationClient, NotificationRequest, NotificationSeverity,
};
use mkt_signal::pre_trade::params_load::PreTradeParamsLoader;
use mkt_signal::pre_trade::persist_channel::PersistChannel;
use mkt_signal::pre_trade::publish_snapshot_queries;
use mkt_signal::pre_trade::rebalance_usdt::{RebalanceUsdtConfig, RebalanceUsdtService};
use mkt_signal::pre_trade::resample_channel::ResampleChannel;
use mkt_signal::pre_trade::runtime_flags::enable_ipc_fast_poll;
use mkt_signal::pre_trade::signal_channel::{
    SignalChannel, DEFAULT_BACKWARD_CHANNEL, DEFAULT_SIGNAL_CHANNEL,
};
use mkt_signal::pre_trade::taker_decision_model::PreTradeTakerDecisionModel;
use mkt_signal::pre_trade::unimmr_force_close::UnimmrForceClose;
use mkt_signal::pre_trade::unimmr_open_lock::UnimmrOpenLock;
use mkt_signal::pre_trade::QueryEngHub;
use mkt_signal::pre_trade::TradeEngHub;
use mkt_signal::pre_trade::{
    IntraBwdRefreshConfig, OrderQueuePositionChannel, ParamRefreshConfig, PreTrade,
    SnapshotQueryConfig, TakerDecisionModelRefreshConfig,
};
use mkt_signal::strategy::StrategyManager;
use order_common::TradingVenue;
use runtime_common::affinity::maybe_pin_current_thread;
use runtime_common::mkt_cfg::load_primary_local_ip_from_trade_engine_sync;
use runtime_common::redis_client::RedisSettings;
use sha2::Sha256;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::{IpAddr, UdpSocket};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use trade_engine::config::RestConstants;
use trade_engine::ltp_rest::LtpRestClient;
use trade_signal::ArbMode;

#[derive(Parser, Debug)]
#[command(name = env!("CARGO_BIN_NAME"))]
#[command(about = "Pre-trade risk management and order execution")]
struct Args {
    /// The configured execution market (OKX unified Exec also owns USDT cash).
    #[arg(long, value_enum)]
    venue: Option<ExecVenue>,

    /// Redis reload interval for BatchExec config and targets.
    #[arg(long, default_value_t = 30_000)]
    config_reload_ms: u64,

    /// Venue for opening leg (e.g., binance-margin).
    /// If omitted (and hedge_venue also omitted), venues will be inferred from current directory name.
    #[arg(long, value_enum)]
    open_venue: Option<TradingVenue>,

    /// Venue for hedging leg (e.g., binance-futures).
    /// If omitted (and open_venue also omitted), venues will be inferred from current directory name.
    #[arg(long, value_enum)]
    hedge_venue: Option<TradingVenue>,

    /// 绑定到指定 CPU 核（可选）；未提供则尝试 PRE_TRADE_CORE 环境变量
    #[arg(long)]
    core: Option<usize>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ExecVenue {
    BinanceFutures,
    BinanceCoinFutures,
    OkexFutures,
    #[value(name = "cme-futures")]
    Cme,
    #[value(name = "cbot-futures")]
    Cbot,
    #[value(name = "nymex-futures")]
    Nymex,
    #[value(name = "comex-futures")]
    Comex,
    #[value(name = "cn-equity")]
    CnEquity,
}

const FR_STARTUP_STABILITY_DELAY: Duration = Duration::from_secs(3);
type HmacSha256 = Hmac<Sha256>;

fn exec_runtime_venues(venue: TradingVenue) -> Result<Vec<TradingVenue>> {
    let exchange = runtime_common::exchange::Exchange::from_str(venue.trade_engine_exchange())
        .context("invalid Exec exchange")?;
    Ok(runtime_common::exec_market::runtime_venues(
        venue,
        runtime_common::execution_backend::ExecBackend::for_exchange(exchange)?,
    ))
}

#[derive(Debug, Clone)]
struct FrStartupContext {
    env_name: String,
    open_venue: TradingVenue,
    hedge_venue: TradingVenue,
}

impl From<ExecVenue> for TradingVenue {
    fn from(value: ExecVenue) -> Self {
        match value {
            ExecVenue::BinanceFutures => Self::BinanceFutures,
            ExecVenue::BinanceCoinFutures => Self::BinanceCoinFutures,
            ExecVenue::OkexFutures => Self::OkexFutures,
            ExecVenue::Cme => Self::CmeFutures,
            ExecVenue::Cbot => Self::CbotFutures,
            ExecVenue::Nymex => Self::NymexFutures,
            ExecVenue::Comex => Self::ComexFutures,
            ExecVenue::CnEquity => Self::CnEquity,
        }
    }
}

fn build_fr_startup_notification(
    env_name: &str,
    open_venue: TradingVenue,
    hedge_venue: TradingVenue,
) -> NotificationRequest {
    NotificationRequest {
        source: "fr_pre_trade".to_string(),
        title: "FR Pre-Trade启动".to_string(),
        message: format!(
            "{env_name}｜启动成功\n{} → {}",
            open_venue.data_pub_slug(),
            hedge_venue.data_pub_slug()
        ),
        severity: NotificationSeverity::Info,
        fields: Default::default(),
        dedup_key: None,
    }
}

fn build_fr_failure_notification(
    context: &FrStartupContext,
    reason: &str,
    startup_stable: bool,
) -> NotificationRequest {
    let (title, state) = if startup_stable {
        ("FR Pre-Trade异常退出", "运行异常退出")
    } else {
        ("FR Pre-Trade启动失败", "启动失败")
    };
    NotificationRequest {
        source: "fr_pre_trade".to_string(),
        title: title.to_string(),
        message: format!(
            "{}｜{}\n{} → {}\n原因：{}",
            context.env_name,
            state,
            context.open_venue.data_pub_slug(),
            context.hedge_venue.data_pub_slug(),
            concise_failure_reason(reason)
        ),
        severity: NotificationSeverity::Critical,
        fields: Default::default(),
        dedup_key: None,
    }
}

fn concise_failure_reason(reason: &str) -> String {
    let first_line = reason.lines().next().unwrap_or("unknown error").trim();
    let mut concise = first_line.chars().take(300).collect::<String>();
    if first_line.chars().count() > 300 {
        concise.push_str("...");
    }
    if concise.is_empty() {
        "unknown error".to_string()
    } else {
        concise
    }
}

fn fr_startup_context_from_cwd() -> Option<FrStartupContext> {
    let cwd = std::env::current_dir().ok()?;
    let env_name = cwd.file_name()?.to_string_lossy().trim().to_string();
    if infer_arb_mode_from_dir_name(&env_name) != Some(ArbMode::FundingArb) {
        return None;
    }
    let (open_venue, hedge_venue) = infer_venues_from_dir_name(&env_name)?;
    Some(FrStartupContext {
        env_name,
        open_venue,
        hedge_venue,
    })
}

async fn send_fr_notification(notification: &NotificationRequest, description: &str) {
    let result = match LocalNotificationClient::from_env() {
        Ok(client) => client.send(notification).await,
        Err(err) => Err(err),
    };
    match result {
        Ok(()) => info!("FR pre_trade {description} notification accepted"),
        Err(err) => warn!("FR pre_trade {description} notification failed: {err:#}"),
    }
}

/// For the exit path, after the trading runtime is gone.
fn send_fr_exit_notification(notification: &NotificationRequest, description: &str) {
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(send_fr_notification(notification, description)),
        Err(err) => warn!("FR pre_trade {description} notification runtime failed: {err}"),
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic without message".to_string()
    }
}

fn normalize_exchange(ex: &str) -> &str {
    match ex {
        "okx" => "okex",
        _ => ex,
    }
}

fn futures_venue(ex: &str) -> Option<TradingVenue> {
    match ex {
        "binance" => Some(TradingVenue::BinanceFutures),
        "okex" => Some(TradingVenue::OkexFutures),
        "gate" => Some(TradingVenue::GateFutures),
        "bybit" => Some(TradingVenue::BybitFutures),
        "bitget" => Some(TradingVenue::BitgetFutures),
        "hyperliquid" => Some(TradingVenue::HyperliquidFutures),
        _ => None,
    }
}

fn margin_venue(ex: &str) -> Option<TradingVenue> {
    match ex {
        "binance" => Some(TradingVenue::BinanceMargin),
        "okex" => Some(TradingVenue::OkexMargin),
        "gate" => Some(TradingVenue::GateMargin),
        "bybit" => Some(TradingVenue::BybitMargin),
        "bitget" => Some(TradingVenue::BitgetMargin),
        "hyperliquid" => Some(TradingVenue::HyperliquidMargin),
        _ => None,
    }
}

fn normalized_dir_parts(dir_name: &str) -> Vec<String> {
    dir_name
        .to_lowercase()
        .replace('_', "-")
        .split('-')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn infer_venues_from_dir_name(dir_name: &str) -> Option<(TradingVenue, TradingVenue)> {
    let parts = normalized_dir_parts(dir_name);

    // intra: <exchange>-intra-<trade|test|...> → margin × futures (same exchange)
    if parts.len() >= 2 && parts[1] == "intra" {
        let ex = normalize_exchange(&parts[0]);
        return Some((margin_venue(ex)?, futures_venue(ex)?));
    }

    // cross: <open>-<hedge>-cross-<trade|test|...> → futures × futures (different exchanges)
    if parts.len() >= 3 && parts[2] == "cross" {
        let open_ex = normalize_exchange(&parts[0]);
        let hedge_ex = normalize_exchange(&parts[1]);
        return Some((futures_venue(open_ex)?, futures_venue(hedge_ex)?));
    }

    // fr: <exchange>-fr-<trade|test|...> → margin × futures (cross-exchange funding-rate arb)
    if parts.len() >= 2 && parts[1] == "fr" {
        let ex = normalize_exchange(&parts[0]);
        return Some((margin_venue(ex)?, futures_venue(ex)?));
    }

    None
}

fn infer_venues_from_cwd() -> Option<(TradingVenue, TradingVenue)> {
    let cwd = std::env::current_dir().ok()?;
    let leaf = cwd.file_name()?.to_string_lossy().to_string();
    infer_venues_from_dir_name(&leaf)
}

fn ensure_execution_env_supported(env_name: &str) -> Result<()> {
    anyhow::ensure!(
        normalized_dir_parts(env_name).get(1).map(String::as_str) != Some("cta"),
        "CTA environments publish targets only; use a separate Exec environment for execution"
    );
    Ok(())
}

fn infer_arb_mode_from_dir_name(dir_name: &str) -> Option<ArbMode> {
    let parts = normalized_dir_parts(dir_name);
    if parts.len() >= 2 && parts[1] == "intra" {
        return Some(ArbMode::IntraArb);
    }
    if parts.len() >= 3 && parts[2] == "cross" {
        return Some(ArbMode::CrossArb);
    }
    if parts.len() >= 2 && parts[1] == "fr" {
        return Some(ArbMode::FundingArb);
    }
    None
}

fn infer_arb_mode_from_cwd() -> Option<ArbMode> {
    let cwd = std::env::current_dir().ok()?;
    let leaf = cwd.file_name()?.to_string_lossy().to_string();
    infer_arb_mode_from_dir_name(&leaf)
}

fn infer_dir_prefix_from_cwd() -> Option<String> {
    let cwd = std::env::current_dir().ok()?;
    let leaf = cwd.file_name()?.to_string_lossy().trim().to_string();
    if leaf.is_empty() {
        return None;
    }
    Some(leaf.to_lowercase())
}

fn is_mm_pre_trade_mode(open_venue: TradingVenue, hedge_venue: TradingVenue) -> bool {
    open_venue == hedge_venue
}

fn pre_trade_protection_bbo_venues(
    open_venue: TradingVenue,
    hedge_venue: TradingVenue,
    arb_mode: ArbMode,
) -> Option<(TradingVenue, TradingVenue)> {
    if arb_mode == ArbMode::IntraArb
        || matches!(
            open_venue,
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures
        )
        || matches!(
            hedge_venue,
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures
        )
    {
        return Some((open_venue, hedge_venue));
    }
    // Passing the spot venue twice creates one subscriber for ADL repair.
    adl_spot_repair_enabled(open_venue, hedge_venue, arb_mode, false)
        .then_some((open_venue, open_venue))
}

fn exec_cancel_script(name: &str) -> Result<PathBuf> {
    let cwd = std::env::current_dir().context("resolve current directory")?;
    let candidates = [
        cwd.join("scripts").join(name),
        cwd.join(name),
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("scripts")
            .join(name),
    ];
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .ok_or_else(|| anyhow::anyhow!("startup cancel script not found: scripts/{name}"))
}

fn exec_python_bin() -> String {
    std::env::var("PYTHON_BIN")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            let deployed = "/home/ubuntu/jupyter_env/bin/python";
            if Path::new(deployed).is_file() {
                deployed.to_string()
            } else {
                "python3".to_string()
            }
        })
}

fn exec_redis_prefix(source: Option<&str>, venue: TradingVenue) -> String {
    match source {
        Some(name) if !name.is_empty() => format!("{}:{}:", name, venue.data_pub_slug()),
        _ => format!("{}:", venue.data_pub_slug()),
    }
}

fn parse_binance_multi_assets_mode(body: &str) -> Result<bool> {
    let value: serde_json::Value =
        serde_json::from_str(body).context("Binance accountConfig response is not JSON")?;
    let mode = value
        .get("multiAssetsMargin")
        .context("Binance accountConfig response is missing multiAssetsMargin")?;
    mode.as_bool()
        .or_else(|| match mode.as_str() {
            Some(value) if value.eq_ignore_ascii_case("true") => Some(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Some(false),
            _ => None,
        })
        .context("Binance accountConfig response has invalid multiAssetsMargin")
}

fn exec_account_query_local_ip(configured: IpAddr) -> Result<IpAddr> {
    if !configured.is_unspecified() {
        return Ok(configured);
    }
    // UDP connect selects the local route without sending a packet.
    let destination: IpAddr = if configured.is_ipv4() {
        "192.0.2.1"
    } else {
        "2001:db8::1"
    }
    .parse()?;
    let socket = UdpSocket::bind((configured, 0)).context("bind account-query route probe")?;
    socket
        .connect((destination, 443))
        .context("resolve account-query default route without sending packets")?;
    let local_ip = socket.local_addr()?.ip();
    anyhow::ensure!(
        !local_ip.is_unspecified(),
        "account-query default route has no concrete local address"
    );
    Ok(local_ip)
}

async fn require_binance_multi_assets_mode_on_exec_startup(local_ip: IpAddr) -> Result<()> {
    let api_key = std::env::var("BINANCE_API_KEY")
        .context("BINANCE_API_KEY is required for the Exec account-mode startup gate")?;
    let api_secret = std::env::var("BINANCE_API_SECRET")
        .context("BINANCE_API_SECRET is required for the Exec account-mode startup gate")?;
    let base_url = std::env::var("BINANCE_FAPI_URL")
        .unwrap_or_else(|_| "https://fapi.binance.com".to_string());
    let mut params = BTreeMap::new();
    params.insert("recvWindow", "5000".to_string());
    params.insert(
        "timestamp",
        chrono::Utc::now().timestamp_millis().to_string(),
    );
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.extend_pairs(params);
    let query = serializer.finish();
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .context("invalid Binance API secret for account-mode startup gate")?;
    mac.update(query.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());
    let url = format!(
        "{}/fapi/v1/accountConfig?{}&signature={}",
        base_url.trim_end_matches('/'),
        query,
        signature
    );
    let client = reqwest::Client::builder()
        .local_address(local_ip)
        .timeout(Duration::from_secs(10))
        .no_proxy()
        .build()
        .context("build Binance account-mode startup client")?;
    let response = client
        .get(url)
        .header("X-MBX-APIKEY", api_key.trim())
        .send()
        .await
        .context("query Binance accountConfig for Exec startup")?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!(
            "Binance account-mode startup query failed status={} body={}",
            status.as_u16(),
            body.chars().take(300).collect::<String>()
        );
    }
    if !parse_binance_multi_assets_mode(&body)? {
        bail!("Binance USD-M Multi-Assets Mode is disabled; refusing to start exec-pre-trade");
    }
    info!(
        "exec-pre-trade account-mode startup gate passed: Binance USD-M Multi-Assets Mode enabled via local_ip={}",
        local_ip
    );
    Ok(())
}

async fn cancel_all_orders_on_startup(
    venue: TradingVenue,
    binance_account_mode: Option<BinanceAccountMode>,
    gate_name: &str,
    account_query_local_ip: Option<IpAddr>,
) -> Result<()> {
    let exchange = runtime_common::exchange::Exchange::from_str(venue.trade_engine_exchange())
        .context("invalid startup cancellation exchange")?;
    if runtime_common::execution_backend::ExecBackend::for_exchange(exchange)?
        == runtime_common::execution_backend::ExecBackend::Ltp
    {
        let wire_exchange = match venue {
            TradingVenue::BinanceFutures | TradingVenue::BinanceMargin => "BINANCE",
            TradingVenue::OkexFutures | TradingVenue::OkexMargin => "OKX",
            _ => anyhow::bail!(
                "RapidX startup cancellation supports Binance/OKX linear and cash venues only"
            ),
        };
        let timeout = std::env::var("EXEC_STARTUP_CANCEL_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(120)
            .max(1);
        let client = trade_engine::ltp_rest::LtpRestClient::from_env()?;
        let business_type = match venue {
            TradingVenue::BinanceMargin => {
                match runtime_common::execution_backend::rapidx_binance_cash_business_type()? {
                    runtime_common::execution_backend::RapidXCashBusinessType::Spot => "SPOT",
                    runtime_common::execution_backend::RapidXCashBusinessType::Margin => "MARGIN",
                }
            }
            TradingVenue::OkexMargin => "SPOT",
            _ => "PERP",
        };
        warn!(
            "{} startup gate: cancelling RapidX {} {} orders in portfolio {} and verifying empty",
            gate_name,
            wire_exchange,
            business_type,
            client.portfolio_id()
        );
        return client
            .cancel_open_orders(wire_exchange, business_type, Duration::from_secs(timeout))
            .await;
    }
    if matches!(
        venue,
        TradingVenue::BybitFutures | TradingVenue::BitgetFutures
    ) {
        return trade_engine::native_uta_exec::cancel_orders_on_startup(venue).await;
    }
    let cwd = std::env::current_dir().context("resolve current directory")?;
    let (script_name, mut args): (&str, Vec<String>) = match venue {
        TradingVenue::BinanceFutures => match binance_account_mode {
            Some(BinanceAccountMode::Standard) => (
                "binance_cancel_all_std_um_ws_orders.py",
                vec![
                    "--execute".to_string(),
                    "--env-dir".to_string(),
                    cwd.display().to_string(),
                ],
            ),
            Some(BinanceAccountMode::Unified) => (
                "binance_cancel_all_unified_open_orders.py",
                vec![
                    "--scope".to_string(),
                    "um".to_string(),
                    "--execute".to_string(),
                ],
            ),
            None => anyhow::bail!("BINANCE_ACCOUNT_MODE is required for binance-futures"),
        },
        TradingVenue::BinanceCoinFutures => match binance_account_mode {
            Some(BinanceAccountMode::Standard) => (
                "binance_cancel_all_std_cm_orders.py",
                vec![
                    "--execute".to_string(),
                    "--env-dir".to_string(),
                    cwd.display().to_string(),
                ],
            ),
            Some(BinanceAccountMode::Unified) => (
                "binance_cancel_all_unified_open_orders.py",
                vec![
                    "--scope".to_string(),
                    "cm".to_string(),
                    "--execute".to_string(),
                ],
            ),
            None => anyhow::bail!("BINANCE_ACCOUNT_MODE is required for binance-coin-futures"),
        },
        TradingVenue::OkexFutures | TradingVenue::OkexMargin => (
            "okx_swap_open_orders.py",
            vec![
                "--inst-type".to_string(),
                if venue.is_spot() { "SPOT" } else { "SWAP" }.to_string(),
                "--quote-ccy".to_string(),
                "USDT".to_string(),
                "--fetch-all".to_string(),
                "--max-pages".to_string(),
                "0".to_string(),
                "--cancel".to_string(),
            ],
        ),
        _ => anyhow::bail!("unsupported startup cancellation venue={venue:?}"),
    };
    if let Some(local_ip) =
        account_query_local_ip.filter(|_| venue.trade_engine_exchange() == "binance")
    {
        // Reuse the fixed binding from accountConfig for the STANDARD UM
        // startup order query; leave the live trade-engine configuration intact.
        args.extend(["--local-address".to_string(), local_ip.to_string()]);
    }
    let script = exec_cancel_script(script_name)?;
    let timeout_secs = std::env::var("EXEC_STARTUP_CANCEL_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(120)
        .max(1);

    warn!(
        "{} startup gate: cancelling all {:?} open orders with {}",
        gate_name,
        venue,
        script.display()
    );
    let mut command = Command::new(exec_python_bin());
    command
        .arg(&script)
        .args(&args)
        .current_dir(&cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if account_query_local_ip.is_some() {
        command.env("NO_PROXY", "*").env("no_proxy", "*");
    }
    if venue.trade_engine_exchange() == "okex" {
        if let Some(local_ip) = account_query_local_ip {
            command.env("OKX_LOCAL_IP", local_ip.to_string());
        }
    }
    let status = tokio::time::timeout(Duration::from_secs(timeout_secs), command.status())
        .await
        .with_context(|| {
            format!(
                "startup cancel timed out after {timeout_secs}s: {}",
                script.display()
            )
        })?
        .with_context(|| format!("run startup cancel script {}", script.display()))?;
    if !status.success() {
        anyhow::bail!(
            "startup cancel failed: script={} status={status}",
            script.display()
        );
    }
    info!(
        "{} startup gate passed: all {:?} open orders cancelled",
        gate_name, venue
    );
    Ok(())
}

#[path = "pre_trade/fair_cross.rs"]
mod fair_dispatch;

fn main() -> Result<()> {
    // 独立入口须早于 FR 初始化、启动撤单及账户访问。不可从目录名推断。
    if env!("CARGO_BIN_NAME") == "pre_trade"
        && std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--fair-cross"))
    {
        return fair_dispatch::run();
    }
    // Formatting stays on the caller; stderr writes run on the async-log thread.
    let _log = async_log::init_default("info")?;

    let startup_context = fr_startup_context_from_cwd();
    let startup_stable = Arc::new(AtomicBool::new(false));
    let run_stable = Arc::clone(&startup_stable);
    let outcome = catch_unwind(AssertUnwindSafe(|| -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("build pre_trade Tokio runtime")?;
        runtime.block_on(run_pre_trade(run_stable))
    }));

    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => {
            error!("pre_trade exited with error: {err:#}");
            if let Some(context) = startup_context.as_ref() {
                let notification = build_fr_failure_notification(
                    context,
                    &format!("{err:#}"),
                    startup_stable.load(Ordering::Acquire),
                );
                send_fr_exit_notification(&notification, "failure");
            }
            Err(err)
        }
        Err(payload) => {
            let reason = panic_message(payload.as_ref());
            error!("pre_trade panicked: {reason}");
            if let Some(context) = startup_context.as_ref() {
                let notification = build_fr_failure_notification(
                    context,
                    &reason,
                    startup_stable.load(Ordering::Acquire),
                );
                send_fr_exit_notification(&notification, "panic");
            }
            std::panic::resume_unwind(payload)
        }
    }
}

async fn run_cqg_inputs(venue: TradingVenue, reload_ms: u64) -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async move {
            let strategies = Rc::new(RefCell::new(StrategyManager::new()));
            MonitorChannel::init_singleton(
                strategies,
                venue,
                venue,
                ArbMode::from_venues(venue, venue),
                None,
                None,
                false,
            )
            .await?;
            trade_signal::MktChannel::init_bbo_singleton_readonly(venue, venue)?;
            TradeEngHub::initialize(["cqg"])?;
            QueryEngHub::initialize(["cqg"])?;
            PersistChannel::with(|_| ());
            let redis = RedisSettings {
                prefix: Some(exec_redis_prefix(
                    infer_dir_prefix_from_cwd().as_deref(),
                    venue,
                )),
                ..RedisSettings::default()
            };
            mkt_signal::strategy::batch_exec_strategy::run_cqg_batch(
                venue,
                redis,
                Duration::from_millis(reload_ms.max(100)),
            )
            .await
        })
        .await
}

/// A shares and ETFs at the EMT counter. The process needs no exchange account
/// channels: `emt_engine` serves it.
async fn run_emt(venue: TradingVenue, reload_ms: u64) -> Result<()> {
    let redis = RedisSettings {
        prefix: Some(exec_redis_prefix(
            infer_dir_prefix_from_cwd().as_deref(),
            venue,
        )),
        ..RedisSettings::default()
    };
    let interval = Duration::from_millis(reload_ms.max(100));
    tokio::task::LocalSet::new()
        .run_until(mkt_signal::strategy::batch_exec_strategy::run_emt(
            venue, redis, interval,
        ))
        .await
}

async fn run_pre_trade(startup_stable: Arc<AtomicBool>) -> Result<()> {
    // 解析命令行参数
    let args = Args::parse();
    runtime_common::strategy_env::ensure_standalone_env()?;
    let env_name = infer_dir_prefix_from_cwd().unwrap_or_default();
    ensure_execution_env_supported(&env_name)?;
    let exec_pre_trade = env!("CARGO_BIN_NAME") == "exec-pre-trade";
    maybe_pin_current_thread(args.core, "PRE_TRADE_CORE")?;
    let (open_venue, hedge_venue) = if exec_pre_trade {
        if args.open_venue.is_some() || args.hedge_venue.is_some() {
            return Err(anyhow::anyhow!(
                "exec-pre-trade accepts --venue, not --open-venue/--hedge-venue"
            ));
        }
        let configured = runtime_common::exec_market::configured_venue()?;
        let venue = args
            .venue
            .map(TradingVenue::from)
            .or(configured.filter(|venue| venue.is_cqg()))
            .context("exec-pre-trade requires --venue or a CQG EXEC_VENUE")?;
        if !venue.is_cqg()
            && !matches!(
                venue,
                TradingVenue::BinanceFutures
                    | TradingVenue::OkexFutures
                    | TradingVenue::BinanceCoinFutures
                    | TradingVenue::BybitFutures
                    | TradingVenue::BitgetFutures
                    | TradingVenue::CnEquity
            )
        {
            return Err(anyhow::anyhow!(
                "exec-pre-trade requires a supported native futures venue or RapidX Binance/OKX"
            ));
        }
        if let Some(configured) = configured {
            anyhow::ensure!(
                configured == venue,
                "Exec --venue must match EXEC_VENUE / EXEC_START_VENUE"
            );
        }
        (venue, venue)
    } else {
        if args.venue.is_some() {
            return Err(anyhow::anyhow!(
                "pre_trade accepts --open-venue/--hedge-venue; BatchExec flags belong to exec-pre-trade"
            ));
        }
        match (args.open_venue, args.hedge_venue) {
            (Some(open), Some(hedge)) => (open, hedge),
            (None, None) => {
                let cwd = std::env::current_dir().ok();
                let inferred = infer_venues_from_cwd().ok_or_else(|| {
                anyhow::anyhow!(
                    "missing --open-venue/--hedge-venue and failed to infer from cwd={:?}; please pass both flags explicitly",
                    cwd
                )
            })?;
                info!(
                    "venues inferred from cwd={:?}: open_venue={:?} hedge_venue={:?}",
                    cwd, inferred.0, inferred.1
                );
                inferred
            }
            _ => {
                return Err(anyhow::anyhow!(
                    "invalid args: --open-venue and --hedge-venue must be provided together, or both omitted"
                ));
            }
        }
    };
    if open_venue.is_cqg() || hedge_venue.is_cqg() {
        anyhow::ensure!(
            exec_pre_trade && open_venue == hedge_venue,
            "CQG requires one exec-pre-trade listing"
        );
        anyhow::ensure!(
            exec_runtime_venues(open_venue)? == [open_venue],
            "CQG Exec venue scope mismatch"
        );
        return run_cqg_inputs(open_venue, args.config_reload_ms).await;
    }
    if exec_pre_trade && open_venue == TradingVenue::CnEquity {
        return run_emt(open_venue, args.config_reload_ms).await;
    }
    let mut pre_trade = PreTrade::new();
    if exec_pre_trade {
        pre_trade = pre_trade
            .with_exec_strategy_clock_ms(std::env::var_os("EXEC_STRATEGY_CLOCK_MS").as_deref())?;
    }
    let venue_arb_mode = ArbMode::from_venues(open_venue, hedge_venue);
    let cwd_arb_mode = infer_arb_mode_from_cwd();
    let arb_mode = cwd_arb_mode.unwrap_or(venue_arb_mode);
    if exec_pre_trade {
        info!("exec-pre-trade starting, venue={:?}", open_venue);
    } else {
        info!(
            "pre_trade starting, open_venue={:?}, hedge_venue={:?}, arb_mode={} (venue_derived={})",
            open_venue,
            hedge_venue,
            arb_mode.as_str(),
            venue_arb_mode.as_str()
        );
    }
    let need_binance = open_venue.trade_engine_exchange() == "binance"
        || hedge_venue.trade_engine_exchange() == "binance";
    let mut rapidx_exchanges = std::collections::HashSet::new();
    for venue in [open_venue, hedge_venue] {
        let exchange = runtime_common::exchange::Exchange::from_str(venue.trade_engine_exchange())
            .context("invalid trade engine exchange")?;
        if runtime_common::execution_backend::ExecBackend::for_exchange(exchange)?
            == runtime_common::execution_backend::ExecBackend::Ltp
        {
            runtime_common::execution_backend::rapidx_portfolio_id()?;
            rapidx_exchanges.insert(exchange);
        }
    }
    let rapidx_binance = rapidx_exchanges.contains(&runtime_common::exchange::Exchange::Binance);
    let rapidx_okex = rapidx_exchanges.contains(&runtime_common::exchange::Exchange::Okex);
    let mut rapidx_loan_disabled = false;
    for &exchange in &rapidx_exchanges {
        rapidx_loan_disabled |=
            runtime_common::execution_backend::rapidx_exec_loan_disabled(exchange)?;
    }
    anyhow::ensure!(
        !rapidx_loan_disabled || exec_pre_trade,
        "RAPIDX_EXEC_DISABLE_LOAN is supported by exec-pre-trade only"
    );
    let exec_venues = if exec_pre_trade {
        exec_runtime_venues(open_venue)?
    } else {
        vec![open_venue]
    };
    let hedge_venue = if exec_pre_trade {
        *exec_venues.last().expect("Exec always has a venue")
    } else {
        hedge_venue
    };
    if exec_pre_trade && (!rapidx_exchanges.is_empty() || open_venue == TradingVenue::OkexFutures) {
        anyhow::ensure!(
            matches!(
                open_venue,
                TradingVenue::BinanceFutures | TradingVenue::OkexFutures
            ),
            "multi-market Exec supports Binance/OKX linear venues only"
        );
        for venue in &exec_venues {
            let mut redis = RedisSettings::default();
            redis.prefix = Some(exec_redis_prefix(
                infer_dir_prefix_from_cwd().as_deref(),
                *venue,
            ));
            ManagerMarketRulesReloader::verify_startup(redis, *venue).await?;
        }
    }
    if exec_pre_trade
        && matches!(
            open_venue,
            TradingVenue::BybitFutures | TradingVenue::BitgetFutures
        )
    {
        let mut redis = RedisSettings::default();
        redis.prefix = Some(exec_redis_prefix(
            infer_dir_prefix_from_cwd().as_deref(),
            open_venue,
        ));
        ManagerMarketRulesReloader::verify_startup(redis, open_venue).await?;
        trade_engine::native_uta_exec::validate_startup(open_venue).await?;
    }
    let binance_account_mode = if need_binance {
        Some(if rapidx_binance {
            BinanceAccountMode::Unified
        } else {
            init_binance_account_mode("pre_trade")
        })
    } else {
        None
    };
    let need_hyperliquid = open_venue.trade_engine_exchange() == "hyperliquid"
        || hedge_venue.trade_engine_exchange() == "hyperliquid";
    let hyperliquid_account_mode = if need_hyperliquid {
        let endpoints = signal_common::hyperliquid::HyperliquidEndpoints::from_env()?;
        let user = std::env::var("HYPERLIQUID_ACCOUNT_ADDRESS")
            .context("Hyperliquid pre_trade requires the target account address")?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("build Hyperliquid read-only account discovery client")?;
        Some(
            discover_account_mode(&client, &endpoints.info_url, &user)
                .await
                .context("discover Hyperliquid exchange account rules")?,
        )
    } else {
        None
    };
    let bybit_in_play = open_venue.trade_engine_exchange() == "bybit"
        || hedge_venue.trade_engine_exchange() == "bybit";
    let bybit_rest_local_ip = if bybit_in_play {
        let (raw_ip, source) = load_primary_local_ip_from_trade_engine_sync()
            .context("load pre_trade Bybit REST local IP from trade_engine config")?;
        let local_ip = raw_ip.parse::<IpAddr>().with_context(|| {
            format!("invalid pre_trade Bybit REST local IP {raw_ip} from {source}")
        })?;
        info!(
            "pre_trade Bybit REST source local IP: {} ({})",
            local_ip, source
        );
        Some(local_ip)
    } else {
        None
    };
    let mut required_env: Vec<&str> = Vec::new();
    if need_binance && !rapidx_binance {
        required_env.extend(["BINANCE_API_KEY", "BINANCE_API_SECRET"]);
    }
    if need_binance && !rapidx_binance {
        required_env.push("BINANCE_ACCOUNT_MODE");
    }
    if need_hyperliquid {
        required_env.push("HYPERLIQUID_ACCOUNT_ADDRESS");
    }
    if !rapidx_okex
        && (open_venue.trade_engine_exchange() == "okex"
            || hedge_venue.trade_engine_exchange() == "okex")
    {
        required_env.extend(["OKX_API_KEY", "OKX_API_SECRET", "OKX_PASSPHRASE"]);
    }
    if !rapidx_exchanges.is_empty() {
        required_env.extend(["LTP_API_KEY", "LTP_API_SECRET", "LTP_PORTFOLIO_ID"]);
    }
    if !required_env.is_empty() {
        info!("Required env vars: {}", required_env.join(", "));
    }
    if let Some(mode) = binance_account_mode {
        info!("BINANCE_ACCOUNT_MODE={}", mode.as_str());
    }
    let mut startup_query_ip = None;
    if exec_pre_trade
        && open_venue == TradingVenue::BinanceFutures
        && !rapidx_binance
        && binance_account_mode == Some(BinanceAccountMode::Standard)
    {
        let (raw_ip, source) = load_primary_local_ip_from_trade_engine_sync()
            .context("load Binance REST local IP for the Exec account-mode startup gate")?;
        let configured_ip = raw_ip
            .parse::<IpAddr>()
            .with_context(|| format!("invalid Binance REST local IP {raw_ip} from {source}"))?;
        let local_ip = exec_account_query_local_ip(configured_ip)?;
        startup_query_ip = Some(local_ip);
        info!(
            "exec-pre-trade account-mode startup gate using Binance REST local_ip={} ({})",
            local_ip, source
        );
        require_binance_multi_assets_mode_on_exec_startup(local_ip).await?;
    }
    if exec_pre_trade && open_venue == TradingVenue::OkexFutures && !rapidx_okex {
        let (raw_ip, _) = load_primary_local_ip_from_trade_engine_sync()
            .context("load OKX Exec account trading IP")?;
        let local_ip = exec_account_query_local_ip(raw_ip.parse()?)?;
        startup_query_ip = Some(local_ip);
        let client = reqwest::Client::builder()
            .local_address(local_ip)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;
        trade_engine::okex_precheck::ensure_unified_margin_mode(
            &client,
            &account_common::okex_auth::OkexCredentials::from_env()?,
        )
        .await?;
    }
    if let Some(mode) = hyperliquid_account_mode {
        info!(
            "Hyperliquid account rules detected from exchange: {}",
            mode.as_str()
        );
    }
    let startup_cancel_gate = exec_pre_trade.then_some("exec-pre-trade");
    if let Some(gate_name) = startup_cancel_gate {
        for venue in &exec_venues {
            cancel_all_orders_on_startup(*venue, binance_account_mode, gate_name, startup_query_ip)
                .await?;
        }
    }
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let fast_poll = enable_ipc_fast_poll();
            // 1. 初始化 PreTradeParamsLoader（从 Redis 加载风控参数）
            info!("Initializing PreTradeParamsLoader singleton...");

            // 使用默认 Redis 设置（127.0.0.1:6379/0）
            // 普通模式：<dir>:<open>:<hedge>:pre_trade_risk_params
            // Exec 模式：<dir>:<venue>:pre_trade_risk_params
            let mut redis_settings = RedisSettings::default();
            // 统一标准：使用 kebab-case venue slug（例如 okex-margin），与 scripts/ 运维保持一致。
            let dir_prefix = infer_dir_prefix_from_cwd();
            let prefix = if exec_pre_trade {
                exec_redis_prefix(dir_prefix.as_deref(), open_venue)
            } else {
                match dir_prefix.as_deref() {
                Some(name) if !name.is_empty() => format!(
                    "{}:{}:{}:",
                    name,
                    open_venue.data_pub_slug(),
                    hedge_venue.data_pub_slug()
                ),
                _ => format!(
                    "{}:{}:",
                    open_venue.data_pub_slug(),
                    hedge_venue.data_pub_slug()
                ),
                }
            };
            redis_settings.prefix = Some(prefix.clone());
            info!(
                "pre_trade redis key prefix={:?} (dir_prefix={:?})",
                redis_settings.prefix.as_deref(),
                dir_prefix
            );

            let loader = PreTradeParamsLoader::instance();
            loader
                .load_from_redis(&redis_settings, dir_prefix.as_deref(), open_venue, hedge_venue)
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "Failed to load pre-trade risk params from Redis (open={:?} hedge={:?}): {err:#}. expected hash key: '{}'",
                        open_venue,
                        hedge_venue,
                        format!("{}pre_trade_risk_params", prefix),
                    )
                });
            info!("Risk parameters loaded successfully");
            if exec_pre_trade {
                mkt_signal::pre_trade::exec_leverage_guard::start(redis_settings.clone()).await?;
            }

            // 打印风控参数三线表
            loader.print_params_table();

            let param_refresh = ParamRefreshConfig::new(
                redis_settings.clone(),
                dir_prefix.clone(),
                open_venue,
                hedge_venue,
            );
            info!("Risk parameter refresh configured (interval: 60s)");

            // IntraArb 部署：拉取 trade_signal 维护的 intra_bwd_trade_symbols 作为
            // PM 借贷白名单（仅在 UNIFIED 账户下生效，详见 open_strategy_common）。
            // 启动时同步加载一次，避免首个开仓信号到来时白名单还是空的；
            // 之后由后台任务按 60s 周期 reload。
            // 与 trade_signal 共用同一份 Redis key（无 prefix）以保证两侧视图一致。
            let mut intra_bwd_refresh = None;
            let mut taker_decision_model_refresh = None;
            if arb_mode == ArbMode::IntraArb {
                let bwd_key_suffix = open_venue.trade_engine_exchange().to_string();
                let bwd_env_name = dir_prefix.clone().unwrap_or_else(|| {
                    panic!("intra_bwd_trade_symbols requires an env directory prefix")
                });
                let bwd_redis = RedisSettings::default();
                if let Err(err) =
                    IntraBwdSymbolList::load_from_redis(&bwd_redis, &bwd_env_name, &bwd_key_suffix).await
                {
                    warn!(
                        "intra_bwd 借贷白名单初次加载失败 key_suffix='{}': {:#}",
                        bwd_key_suffix, err
                    );
                }
                if fast_poll {
                    intra_bwd_refresh = Some(IntraBwdRefreshConfig::new(bwd_redis, bwd_env_name, bwd_key_suffix));
                } else {
                    IntraBwdSymbolList::start_background_refresh(bwd_redis, bwd_env_name, bwd_key_suffix);
                }
            }

            if matches!(arb_mode, ArbMode::IntraArb | ArbMode::CrossArb) {
                let strategy_redis = RedisSettings::default();
                match PreTradeTakerDecisionModel::reload_config_global(
                    &strategy_redis,
                    dir_prefix.as_deref(),
                    open_venue,
                    hedge_venue,
                )
                .await
                {
                    Ok(Some(stats)) => info!(
                        "pre_trade taker decision model initial load key={} fields={} ready_symbols={} cached_symbols={} invalid_payloads={}",
                        stats.output_hash_key,
                        stats.fields,
                        stats.ready_symbols,
                        stats.cached_symbols,
                        stats.invalid_payloads
                    ),
                    Ok(None) => info!("pre_trade taker decision model initial load: disabled"),
                    Err(err) => warn!(
                        "pre_trade taker decision model initial load failed; fallback to no model: {:#}",
                        err
                    ),
                }

                taker_decision_model_refresh = Some(TakerDecisionModelRefreshConfig::new(
                    strategy_redis,
                    dir_prefix.clone(),
                    open_venue,
                    hedge_venue,
                ));
            }

            info!(
                "MM-only pre_trade path enabled={} (open={:?} hedge={:?})",
                is_mm_pre_trade_mode(open_venue, hedge_venue),
                open_venue,
                hedge_venue
            );

            // 2. 初始化 StrategyManager
            info!("Initializing StrategyManager...");
            let strategy_mgr = Rc::new(RefCell::new(StrategyManager::new()));

            // 3. 初始化 MonitorChannel（包含所有账户管理器）
            info!("Initializing MonitorChannel singleton...");
            MonitorChannel::init_singleton(
                    strategy_mgr.clone(),
                    open_venue,
                    hedge_venue,
                    arb_mode,
                    binance_account_mode,
                    hyperliquid_account_mode,
                    !exec_pre_trade,
                )
                .await?;
            info!("MonitorChannel initialized successfully");
            if exec_pre_trade {
                trade_signal::MktChannel::init_bbo_singleton_readonly(open_venue, hedge_venue)?;
                mkt_signal::pre_trade::exec_paced_cdf::start(&exec_venues);
                mkt_signal::pre_trade::exec_volume_channel::start(&exec_venues);
                mkt_signal::pre_trade::exec_volatility_channel::start(&exec_venues);
                info!(
                    "exec-pre-trade BBO subscribers initialized: open={} hedge={}",
                    open_venue.data_pub_slug(),
                    hedge_venue.data_pub_slug()
                );
            } else if let Some((first, second)) =
                pre_trade_protection_bbo_venues(open_venue, hedge_venue, arb_mode)
            {
                trade_signal::MktChannel::init_bbo_singleton_readonly(first, second)?;
                info!(
                    "Pre-trade protection BBO subscribers initialized: first={} second={}",
                    first.data_pub_slug(),
                    second.data_pub_slug()
                );
            }
            UnimmrOpenLock::initialize(dir_prefix.clone(), arb_mode, binance_account_mode)?;
            UnimmrForceClose::initialize(arb_mode, binance_account_mode);

            if exec_pre_trade {
                let position_lock = Rc::new(tokio::sync::Mutex::new(()));
                for venue in &exec_venues {
                    let mut batch_redis = RedisSettings::default();
                    batch_redis.prefix = Some(exec_redis_prefix(dir_prefix.as_deref(), *venue));
                    let mut market_rules = ManagerMarketRulesReloader::connect(
                        batch_redis.clone(),
                        *venue,
                    )
                    .await?;
                    if !market_rules.reload().await? {
                        warn!(
                            "Manager market-rules cache is not available yet; symbols remain blocked until Manager publishes it"
                        );
                    }
                    market_rules.spawn(Duration::from_millis(args.config_reload_ms.max(100)));
                    let mut reloader = BatchExecConfigReloader::connect(
                        batch_redis.clone(),
                        *venue,
                        binance_account_mode,
                    )
                    .await?;
                    reloader.reload(&strategy_mgr).await?;
                    let mut chase_reloader = ChaseExecConfigReloader::connect(
                        batch_redis,
                        *venue,
                        binance_account_mode,
                        reloader.preserves_bnb_reserve(),
                    )
                    .await?;
                    chase_reloader.reload(&strategy_mgr).await?;
                    mkt_signal::pre_trade::exec_position_ledger::cross_family_unexecuted_targets(
                        &strategy_mgr,
                        *venue,
                    );
                    reloader.spawn(
                        strategy_mgr.clone(),
                        Duration::from_millis(args.config_reload_ms.max(100)),
                        position_lock.clone(),
                    );
                    info!(
                        "BatchExec Redis reload started: interval_ms={} notify=batch_exec_pubs/reload_notify index_key=batch_exec:strategy_names position_ledger_key=batch_exec_state:position_allocations leverage_init_key=batch_exec_state:leverage_initialized default_leverage=5",
                        args.config_reload_ms.max(100)
                    );
                    chase_reloader.spawn(
                        strategy_mgr.clone(),
                        Duration::from_millis(args.config_reload_ms.max(100)),
                        position_lock.clone(),
                    );
                    info!(
                        "ChaseExec Redis reload started: interval_ms={} notify=batch_exec_pubs/reload_notify index_key=chase_exec:strategy_names position_ledger_key=chase_exec_state:position_allocations leverage_init_key=chase_exec_state:leverage_initialized default_leverage=5",
                        args.config_reload_ms.max(100)
                    );
                }
            }

            // 3.1 启动多交易所自动还款服务（启动即跑一次 + 每小时 :55 UTC）。
            //     - Binance：仅 PM (UNIFIED) 账户模式注册，端点 /papi/v1/repayLoan；
            //               RapidX 执行后端走 LTP rapidxLoan/loan/repay
            //     - Gate   ：UNIFIED 账户，端点 POST /api/v4/unified/loans (type=repay)
            //     - Bybit  ：UNIFIED 账户，仅为 USDT 调用 /v5/account/no-convert-repay；
            //               非 USDT 持仓币禁止自动还款，避免绕开策略对冲状态。
            let mut auto_repay_service = None;
            {
                let mut repay_svc = AutoRepayService::new();

                let binance_in_play = matches!(open_venue, TradingVenue::BinanceMargin)
                    || matches!(hedge_venue, TradingVenue::BinanceMargin);
                let binance_is_unified =
                    matches!(binance_account_mode, Some(BinanceAccountMode::Unified));
                if binance_in_play && binance_is_unified && !rapidx_binance {
                    let binance_api_key = std::env::var("BINANCE_API_KEY").unwrap_or_default();
                    let binance_api_secret =
                        std::env::var("BINANCE_API_SECRET").unwrap_or_default();
                    if binance_api_key.trim().is_empty() || binance_api_secret.trim().is_empty() {
                        warn!(
                            "binance auto-repay disabled: BINANCE_API_KEY/SECRET missing"
                        );
                    } else {
                        let rest_base = match std::env::var("BINANCE_PAPI_URL")
                            .or_else(|_| std::env::var("BINANCE_FAPI_URL"))
                        {
                            Ok(url) if !url.trim().is_empty() => url,
                            _ => RestConstants::BINANCE_BASE_URL.to_string(),
                        };
                        let usdt_reserve = if mkt_signal::pre_trade::binance_pm_buy_capacity::is_binance_fr_pair(
                            open_venue, hedge_venue, arb_mode,
                        ) {
                            2_000.0
                        } else {
                            0.0
                        };
                        info!("binance auto-repay: usdt_reserve={usdt_reserve}");
                        repay_svc.register(Box::new(BinanceRepayer::new(
                            rest_base,
                            binance_api_key,
                            binance_api_secret,
                            RestConstants::RECV_WINDOW_MS,
                            usdt_reserve,
                        )));
                    }
                } else if binance_in_play && rapidx_binance {
                    if !rapidx_loan_disabled {
                        match LtpRestClient::from_env() {
                            Ok(client) => repay_svc.register(Box::new(RapidXRepayer::new(
                                client, "BINANCE",
                            ))),
                            Err(e) => warn!("rapidx auto-repay disabled: {e:#}"),
                        }
                    }
                } else if binance_in_play {
                    info!(
                        "binance auto-repay disabled: account_mode={:?} (requires UNIFIED/PM)",
                        binance_account_mode
                    );
                }

                if matches!(open_venue, TradingVenue::GateMargin)
                    || matches!(hedge_venue, TradingVenue::GateMargin)
                {
                    match GateCredentials::from_env() {
                        Ok(creds) => repay_svc.register(Box::new(GateRepayer::new(creds))),
                        Err(e) => {
                            warn!("gate auto-repay disabled: {e}");
                        }
                    }
                }

                if matches!(open_venue, TradingVenue::BybitMargin)
                    || matches!(hedge_venue, TradingVenue::BybitMargin)
                {
                    match BybitCredentials::from_env() {
                        Ok(creds) => repay_svc.register(Box::new(BybitRepayer::new(
                            creds,
                            bybit_rest_local_ip,
                        )?)),
                        Err(e) => {
                            warn!("bybit auto-repay disabled: {e}");
                        }
                    }
                }

                if !repay_svc.is_empty() {
                    auto_repay_service = Some(repay_svc);
                }
            }

            // 3.2 启动 Binance PM 自动资金归集任务：
            // - pre_trade 重启后立即执行一次；
            // - 每天 UTC+8 12:00 执行一次；
            let mut auto_collection_service = None;
            if !rapidx_binance && (matches!(open_venue, TradingVenue::BinanceMargin)
                || matches!(hedge_venue, TradingVenue::BinanceMargin)) {
                let is_unified = matches!(binance_account_mode, Some(BinanceAccountMode::Unified));
                if is_unified {
                    let binance_api_key = std::env::var("BINANCE_API_KEY").unwrap_or_default();
                    let binance_api_secret = std::env::var("BINANCE_API_SECRET").unwrap_or_default();
                    if binance_api_key.trim().is_empty() || binance_api_secret.trim().is_empty() {
                        warn!(
                            "BINANCE_API_KEY/SECRET missing; auto collection disabled (binance-margin detected)"
                        );
                    } else {
                        let rest_base = match std::env::var("BINANCE_SAPI_URL")
                            .or_else(|_| std::env::var("BINANCE_API_URL"))
                            .or_else(|_| std::env::var("BINANCE_PAPI_URL"))
                            .or_else(|_| std::env::var("BINANCE_FAPI_URL"))
                        {
                            Ok(url) if !url.trim().is_empty() => url,
                            _ => "https://api.binance.com".to_string(),
                        };

                        info!(
                            "auto collection enabled (binance-margin detected, account_mode={:?}, rest_base={})",
                            binance_account_mode, rest_base
                        );
                        auto_collection_service = Some(AutoCollectionService::new(
                            rest_base,
                            binance_api_key,
                            binance_api_secret,
                            RestConstants::RECV_WINDOW_MS,
                        ));
                    }
                } else {
                    info!(
                        "auto collection disabled: account_mode={:?} (requires UNIFIED)",
                        binance_account_mode
                    );
                }
            }

            // 4. 启动前杠杆保护：读取当前 online symbols，并阻塞完成 5/4/3 杠杆设置。
            //    运行期只做内存同步检查；未知 symbol 会触发全局 ArbOpen 阻断。
            info!("Initializing ArbOpen leverage guard...");
            let leverage_guard_redis = RedisSettings::default();
            LeverageGuard::initialize(
                &leverage_guard_redis,
                dir_prefix.clone(),
                arb_mode,
                open_venue,
                hedge_venue,
                binance_account_mode,
                bybit_rest_local_ip,
            )
            .await?;
            info!("ArbOpen leverage guard initialized");

            info!("Initializing Binance FR position-limit guard...");
            BinanceFrPositionLimitGuard::initialize(
                &leverage_guard_redis,
                dir_prefix.clone(),
                arb_mode,
                open_venue,
                hedge_venue,
                binance_account_mode,
            )
            .await?;
            info!("Binance FR position-limit guard initialized");

            info!("Initializing FR position concentration guard...");
            FrPositionConcentrationGuard::initialize(
                &leverage_guard_redis,
                dir_prefix.clone(),
                arb_mode,
                open_venue,
                hedge_venue,
            )?;
            info!("FR position concentration guard initialized");

            info!("Initializing Gate risk-limit guard...");
            GateFrRiskLimitGuard::initialize(
                &leverage_guard_redis,
                dir_prefix.clone(),
                arb_mode,
                open_venue,
                hedge_venue,
            )
            .await?;
            info!("Gate risk-limit guard initialized");

            info!("Initializing Bitget position-tier guard...");
            BitgetPositionTierGuard::initialize(
                &leverage_guard_redis,
                dir_prefix.clone(),
                arb_mode,
                open_venue,
                hedge_venue,
            )
            .await?;
            info!("Bitget position-tier guard initialized");

            // 5. 初始化 SignalChannel
            info!("Initializing SignalChannel singleton...");
            if exec_pre_trade {
                SignalChannel::initialize("exec_pre_trade_unused", None)?;
                info!("SignalChannel initialized without backward channel for shared reactor");
            } else {
                SignalChannel::initialize(DEFAULT_SIGNAL_CHANNEL, Some(DEFAULT_BACKWARD_CHANNEL))?;
                info!(
                    "SignalChannel initialized on channel: {} backward_channel: {}",
                    DEFAULT_SIGNAL_CHANNEL, DEFAULT_BACKWARD_CHANNEL
                );
            }

            // 6. 初始化观测输出。BatchExec 使用单账户语义的独立频道。
            if exec_pre_trade {
                ExecResampleChannel::initialize()?;
                ExecResampleChannel::start(Duration::from_secs(1));
            } else {
                info!("Initializing ResampleChannel singleton...");
                let exposure_ch = "pre_trade_exposure".to_string();
                let risk_ch = "pre_trade_risk".to_string();
                if let Err(err) = ResampleChannel::initialize(&exposure_ch, &risk_ch) {
                    warn!("Failed to initialize ResampleChannel: {err:#}");
                } else {
                    info!(
                        "ResampleChannel initialized successfully (exposure={} risk={})",
                        exposure_ch, risk_ch
                    );
                }
                if !fast_poll {
                    ResampleChannel::start_exposure_table_printer(Duration::from_secs(10));
                }
            }

            // 7. 初始化 TradeEngHub（按 open/hedge 需求注册交易所）
            use std::collections::BTreeSet;
            let mut trade_eng_set = BTreeSet::new();
            trade_eng_set.insert(open_venue.trade_engine_exchange().to_string());
            trade_eng_set.insert(hedge_venue.trade_engine_exchange().to_string());
            let trade_eng_list: Vec<String> = trade_eng_set.into_iter().collect();
            info!(
                "Initializing TradeEngHub singleton (trade_eng_exchanges={})",
                trade_eng_list.join(", ")
            );
            if let Err(err) = TradeEngHub::initialize(trade_eng_list.iter().map(|s| s.as_str())) {
                warn!("Failed to initialize TradeEngHub: {err:#}");
            } else {
                info!(
                    "TradeEngHub initialized for exchanges: {}",
                    trade_eng_list.join(", ")
                );
            }

            // 7.1 初始化 QueryEngHub（查询请求/响应通道）
            info!(
                "Initializing QueryEngHub singleton (query_exchanges={})",
                trade_eng_list.join(", ")
            );
            if let Err(err) = QueryEngHub::initialize(trade_eng_list.iter().map(|s| s.as_str())) {
                warn!("Failed to initialize QueryEngHub: {err:#}");
            } else {
                info!(
                    "QueryEngHub initialized for exchanges: {}",
                    trade_eng_list.join(", ")
                );
            }

            let enable_binance_std_usdt_rebalance = arb_mode == ArbMode::IntraArb
                && open_venue == TradingVenue::BinanceMargin
                && hedge_venue == TradingVenue::BinanceFutures
                && matches!(binance_account_mode, Some(BinanceAccountMode::Standard));
            if enable_binance_std_usdt_rebalance {
                if let Err(err) = RebalanceUsdtService::initialize(RebalanceUsdtConfig::from_env())
                {
                    warn!("Binance std USDT rebalance disabled: {err:#}");
                }
            } else if open_venue == TradingVenue::BinanceMargin
                || hedge_venue == TradingVenue::BinanceFutures
            {
                info!(
                    "Binance std USDT rebalance disabled: arb_mode={} open={:?} hedge={:?} account_mode={:?}",
                    arb_mode.as_str(),
                    open_venue,
                    hedge_venue,
                    binance_account_mode
                );
            }

            // 7.2 启动时执行一次账户快照查询（用于补齐/初始化本地风控状态）
            let snapshot_query = if exec_pre_trade {
                SnapshotQueryConfig::new_exec(open_venue, hedge_venue, binance_account_mode)
            } else {
                SnapshotQueryConfig::new(open_venue, hedge_venue, binance_account_mode)
            };
            if !fast_poll {
                let snapshot_query = snapshot_query.clone();
                tokio::task::spawn_local(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(60));

                    // Run once at startup.
                    publish_snapshot_queries(&snapshot_query);

                    // interval.tick() returns immediately on first call; consume it to avoid a duplicate send.
                    interval.tick().await;

                    // Re-run every 1 minute.
                    loop {
                        interval.tick().await;
                        publish_snapshot_queries(&snapshot_query);
                    }
                });
            }

            // 7. 预热 PersistChannel（自动初始化，调用一次即可）
            info!("Initializing PersistChannel singleton...");
            PersistChannel::with(|_ch| {
                info!("PersistChannel initialized successfully");
            });

            let order_queue_position =
                match OrderQueuePositionChannel::new([open_venue, hedge_venue]) {
                    Ok(channel) => Some(channel),
                    Err(err) => {
                        warn!("order-position lifecycle tracking disabled: {err:#}");
                        None
                    }
                };

            info!("All singletons initialized, starting pre_trade main loop...");
            if arb_mode == ArbMode::FundingArb {
                let env_name = dir_prefix.as_deref().unwrap_or("pre-trade");
                let startup_stable = Arc::clone(&startup_stable);
                let notification =
                    build_fr_startup_notification(env_name, open_venue, hedge_venue);
                tokio::task::spawn_local(async move {
                    tokio::time::sleep(FR_STARTUP_STABILITY_DELAY).await;
                    startup_stable.store(true, Ordering::Release);
                    send_fr_notification(&notification, "startup").await;
                });
            }

            // 8. 运行主循环
            let mut pre_trade = pre_trade.with_snapshot_query(snapshot_query);
            // Both refresh from a local task on the reactor thread; exec has no FR
            // concentration or UniMMR maintenance.
            if exec_pre_trade {
                param_refresh.spawn_params_only();
            } else {
                pre_trade = pre_trade.with_param_refresh(param_refresh);
            }
            if let Some(channel) = order_queue_position {
                pre_trade = pre_trade.with_order_queue_position(channel);
            }
            if exec_pre_trade {
                pre_trade = pre_trade.without_legacy_resample();
            }
            if let Some(config) = intra_bwd_refresh {
                pre_trade = pre_trade.with_intra_bwd_refresh(config);
            }
            if let Some(config) = taker_decision_model_refresh {
                pre_trade = pre_trade.with_taker_decision_model_refresh(config);
            }
            if let Some(service) = auto_repay_service {
                pre_trade = pre_trade.with_auto_repay(service);
            }
            if let Some(service) = auto_collection_service {
                pre_trade = pre_trade.with_auto_collection(service);
            }
            pre_trade.run().await
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_account_query_preserves_explicit_trading_address() {
        for address in ["192.0.2.10", "2001:db8::10"] {
            let configured = address.parse().unwrap();
            assert_eq!(exec_account_query_local_ip(configured).unwrap(), configured);
        }
    }

    #[test]
    fn exec_account_query_resolves_wildcard_without_sending_packets() {
        let address = exec_account_query_local_ip("0.0.0.0".parse().unwrap()).unwrap();
        assert!(address.is_ipv4());
        assert!(!address.is_unspecified());
        // A later query reuses this concrete address instead of looking up a
        // potentially changed default route again.
        assert_eq!(exec_account_query_local_ip(address).unwrap(), address);
    }

    #[test]
    fn rejects_cta_execution_environments_before_startup() {
        for env in [
            "binance-cta-rx01",
            "binance-cta-special-rx02",
            "binance-cta-perp-rx02",
            "binance_cta_spread_rx01",
        ] {
            assert!(ensure_execution_env_supported(env).is_err());
        }
        assert!(ensure_execution_env_supported("binance_exec_trade05").is_ok());
        assert!(ensure_execution_env_supported("binance-exec-cta-spread-test").is_ok());
        assert!(ensure_execution_env_supported("cta_exec_trade").is_ok());
        assert!(ensure_execution_env_supported("binance-intra-arb01").is_ok());
    }

    #[test]
    fn native_exec_keeps_binance_markets_separate_and_adds_okx_cash() {
        assert_eq!(
            runtime_common::exec_market::runtime_venues(
                TradingVenue::BinanceFutures,
                runtime_common::execution_backend::ExecBackend::Native
            ),
            vec![TradingVenue::BinanceFutures]
        );
        assert_eq!(
            runtime_common::exec_market::runtime_venues(
                TradingVenue::BinanceCoinFutures,
                runtime_common::execution_backend::ExecBackend::Native
            ),
            vec![TradingVenue::BinanceCoinFutures]
        );
        assert_eq!(
            runtime_common::exec_market::runtime_venues(
                TradingVenue::OkexFutures,
                runtime_common::execution_backend::ExecBackend::Native
            ),
            vec![TradingVenue::OkexFutures, TradingVenue::OkexMargin]
        );
    }

    #[test]
    fn infer_arb_mode_uses_dir_namespace_before_venue_shape() {
        assert_eq!(
            infer_arb_mode_from_dir_name("binance_fr_arb03"),
            Some(ArbMode::FundingArb)
        );
        assert_eq!(
            infer_venues_from_dir_name("binance_fr_arb03"),
            Some((TradingVenue::BinanceMargin, TradingVenue::BinanceFutures))
        );
        assert_eq!(
            ArbMode::from_venues(TradingVenue::BinanceMargin, TradingVenue::BinanceFutures),
            ArbMode::IntraArb
        );
        assert_eq!(
            infer_arb_mode_from_dir_name("binance-intra-arb03"),
            Some(ArbMode::IntraArb)
        );
        assert_eq!(
            infer_arb_mode_from_dir_name("binance-cta-special-rx02"),
            None
        );
        assert_eq!(infer_venues_from_dir_name("binance-cta-special-rx02"), None);
    }

    #[test]
    fn funding_rate_pre_trade_subscribes_to_spot_bbo_for_adl_repair() {
        use TradingVenue::*;

        for env in [
            "binance_fr_arb04",
            "bybit_fr_arb01",
            "gate_fr_arb01",
            "bitget_fr_arb01",
            "okex_fr_arb01",
        ] {
            let (spot, futures) = infer_venues_from_dir_name(env).unwrap();
            let mode = infer_arb_mode_from_dir_name(env).unwrap();
            assert_eq!(
                pre_trade_protection_bbo_venues(spot, futures, mode),
                Some((spot, spot)),
                "{env} must load its own spot BBO for ADL"
            );
        }

        assert_eq!(
            pre_trade_protection_bbo_venues(BinanceMargin, BinanceCoinFutures, ArbMode::FundingArb),
            None
        );
        assert_eq!(
            pre_trade_protection_bbo_venues(BinanceMargin, BybitFutures, ArbMode::FundingArb),
            None
        );
        assert_eq!(
            pre_trade_protection_bbo_venues(BinanceMargin, BinanceFutures, ArbMode::IntraArb),
            Some((BinanceMargin, BinanceFutures))
        );
        assert_eq!(
            pre_trade_protection_bbo_venues(BinanceMargin, HyperliquidFutures, ArbMode::CrossArb),
            Some((BinanceMargin, HyperliquidFutures))
        );
    }

    #[test]
    fn parses_binance_multi_assets_mode_for_exec_startup_gate() {
        assert!(parse_binance_multi_assets_mode(r#"{"multiAssetsMargin":true}"#).unwrap());
        assert!(!parse_binance_multi_assets_mode(r#"{"multiAssetsMargin":false}"#).unwrap());
        assert!(parse_binance_multi_assets_mode(r#"{}"#).is_err());
    }

    #[test]
    fn builds_concise_fr_startup_notification() {
        let notification = build_fr_startup_notification(
            "binance_fr_arb04",
            TradingVenue::BinanceMargin,
            TradingVenue::BinanceFutures,
        );
        assert_eq!(notification.title, "FR Pre-Trade启动");
        assert_eq!(
            notification.message,
            "binance_fr_arb04｜启动成功\nbinance-margin → binance-futures"
        );
        assert_eq!(notification.severity, NotificationSeverity::Info);
        assert!(notification.fields.is_empty());
        assert!(notification.dedup_key.is_none());
    }

    #[test]
    fn builds_concise_fr_failure_notifications() {
        let context = FrStartupContext {
            env_name: "binance_fr_arb04".to_string(),
            open_venue: TradingVenue::BinanceMargin,
            hedge_venue: TradingVenue::BinanceFutures,
        };

        let startup = build_fr_failure_notification(&context, "IPC already exists\ndetail", false);
        assert_eq!(startup.title, "FR Pre-Trade启动失败");
        assert_eq!(
            startup.message,
            "binance_fr_arb04｜启动失败\nbinance-margin → binance-futures\n原因：IPC already exists"
        );
        assert_eq!(startup.severity, NotificationSeverity::Critical);

        let runtime = build_fr_failure_notification(&context, "reactor panic", true);
        assert_eq!(runtime.title, "FR Pre-Trade异常退出");
        assert!(runtime.message.contains("运行异常退出"));
    }
}
