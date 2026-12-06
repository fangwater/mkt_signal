//! FR Open 币对流动性监控：
//! 1. 从 NAV 活跃 FR 账户清单 + Redis (`fr_fwd_trade_symbols` / `fr_bwd_trade_symbols`)
//!    汇总全部 FR open 币对及其所属上线交易所与关联账户；
//! 2. 定期从 5 个交易所（Binance / Gate / Bitget / Bybit / OKX）公开 24h ticker 接口
//!    拉取全市场现货与永续合约 24h 日成交额（USDT）；
//! 3. 按用户可配置的日流动性阈值（币安现货/合约 + 对应上线交易所现货/合约，单位 USDT）
//!    逐腿判定并筛选不满足项。

use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use mkt_signal::common::delist_accounts::{load_fr_symbol_list, AccountSpec};
use mkt_signal::common::delist_risk::normalize_symbol;
use mkt_signal::common::delist_store::DelistStore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use signal_common::public_api::{
    bitget_public_api_base, bitget_public_api_url, DEFAULT_BITGET_PUBLIC_API_BASE,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

pub const NON_BINANCE_EXCHANGES: [&str; 4] = ["gate", "bitget", "bybit", "okex"];
pub const MAX_THRESHOLD_USDT: f64 = 1e13;
pub const MANUAL_REFRESH_COOLDOWN_MS: i64 = 15_000;

const DEFAULT_BINANCE_SPOT_MIN_USDT: f64 = 100_000.0;
const DEFAULT_BINANCE_FUTURES_MIN_USDT: f64 = 500_000.0;
const DEFAULT_EXCHANGE_SPOT_MIN_USDT: f64 = 50_000.0;
const DEFAULT_EXCHANGE_FUTURES_MIN_USDT: f64 = 200_000.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExchangeThreshold {
    pub spot_min_usdt: f64,
    pub futures_min_usdt: f64,
}

impl Default for ExchangeThreshold {
    fn default() -> Self {
        Self {
            spot_min_usdt: DEFAULT_EXCHANGE_SPOT_MIN_USDT,
            futures_min_usdt: DEFAULT_EXCHANGE_FUTURES_MIN_USDT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidityThresholds {
    pub binance_spot_min_usdt: f64,
    pub binance_futures_min_usdt: f64,
    #[serde(default)]
    pub exchanges: BTreeMap<String, ExchangeThreshold>,
    #[serde(default)]
    pub updated_ms: i64,
}

impl Default for LiquidityThresholds {
    fn default() -> Self {
        let mut exchanges = BTreeMap::new();
        for ex in NON_BINANCE_EXCHANGES {
            exchanges.insert(ex.to_string(), ExchangeThreshold::default());
        }
        Self {
            binance_spot_min_usdt: DEFAULT_BINANCE_SPOT_MIN_USDT,
            binance_futures_min_usdt: DEFAULT_BINANCE_FUTURES_MIN_USDT,
            exchanges,
            updated_ms: 0,
        }
    }
}

impl LiquidityThresholds {
    /// Fill any missing non-Binance exchange entry with defaults and validate bounds.
    pub fn normalized_and_validate(mut self) -> Result<Self> {
        validate_usdt("binance_spot_min_usdt", self.binance_spot_min_usdt)?;
        validate_usdt("binance_futures_min_usdt", self.binance_futures_min_usdt)?;
        for (exchange, entry) in &self.exchanges {
            ensure!(
                NON_BINANCE_EXCHANGES.contains(&exchange.as_str()),
                "unsupported exchange threshold key: {exchange}"
            );
            validate_usdt(&format!("{exchange}.spot_min_usdt"), entry.spot_min_usdt)?;
            validate_usdt(
                &format!("{exchange}.futures_min_usdt"),
                entry.futures_min_usdt,
            )?;
        }
        for ex in NON_BINANCE_EXCHANGES {
            self.exchanges
                .entry(ex.to_string())
                .or_insert_with(ExchangeThreshold::default);
        }
        Ok(self)
    }

    pub fn exchange_threshold(&self, exchange: &str) -> ExchangeThreshold {
        if exchange == "binance" {
            ExchangeThreshold {
                spot_min_usdt: self.binance_spot_min_usdt,
                futures_min_usdt: self.binance_futures_min_usdt,
            }
        } else {
            self.exchanges.get(exchange).cloned().unwrap_or_default()
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateThresholdsRequest {
    pub binance_spot_min_usdt: f64,
    pub binance_futures_min_usdt: f64,
    #[serde(default)]
    pub exchanges: BTreeMap<String, ExchangeThreshold>,
}

impl UpdateThresholdsRequest {
    pub fn into_thresholds(self, now_ms: i64) -> Result<LiquidityThresholds> {
        LiquidityThresholds {
            binance_spot_min_usdt: self.binance_spot_min_usdt,
            binance_futures_min_usdt: self.binance_futures_min_usdt,
            exchanges: self.exchanges,
            updated_ms: now_ms,
        }
        .normalized_and_validate()
    }
}

fn validate_usdt(field: &str, value: f64) -> Result<()> {
    ensure!(
        value.is_finite() && (0.0..=MAX_THRESHOLD_USDT).contains(&value),
        "{field} must be finite and within [0, {MAX_THRESHOLD_USDT}]"
    );
    Ok(())
}

pub fn load_thresholds_file(path: &Path) -> Result<Option<LiquidityThresholds>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("read liquidity thresholds {}", path.display()))?;
    let parsed: LiquidityThresholds = serde_json::from_str(&raw)
        .with_context(|| format!("parse liquidity thresholds {}", path.display()))?;
    Ok(Some(parsed.normalized_and_validate()?))
}

pub async fn save_thresholds_file(path: &Path, thresholds: &LiquidityThresholds) -> Result<()> {
    let encoded =
        serde_json::to_vec_pretty(thresholds).context("serialize liquidity thresholds failed")?;
    let tmp = path.with_extension("json.tmp");
    tokio::fs::write(&tmp, encoded)
        .await
        .with_context(|| format!("write temporary thresholds {}", tmp.display()))?;
    tokio::fs::rename(&tmp, path)
        .await
        .with_context(|| format!("replace thresholds {}", path.display()))?;
    Ok(())
}

pub async fn load_persisted_thresholds(
    store: Option<&Arc<DelistStore>>,
    file_path: &Path,
) -> LiquidityThresholds {
    if let Some(store) = store {
        match store.load_fr_liquidity_thresholds().await {
            Ok(Some((value, updated_ms))) => {
                match serde_json::from_value::<LiquidityThresholds>(value).and_then(|mut cfg| {
                    if cfg.updated_ms == 0 {
                        cfg.updated_ms = updated_ms;
                    }
                    Ok(cfg)
                }) {
                    Ok(cfg) => match cfg.normalized_and_validate() {
                        Ok(valid) => return valid,
                        Err(err) => log::warn!("invalid Postgres liquidity thresholds: {err:#}"),
                    },
                    Err(err) => log::warn!("decode Postgres liquidity thresholds failed: {err:#}"),
                }
            }
            Ok(None) => {}
            Err(err) => log::warn!("load Postgres liquidity thresholds failed: {err:#}"),
        }
    }
    match load_thresholds_file(file_path) {
        Ok(Some(cfg)) => cfg,
        Ok(None) => LiquidityThresholds::default(),
        Err(err) => {
            log::warn!("load file liquidity thresholds failed, using defaults: {err:#}");
            LiquidityThresholds::default()
        }
    }
}

pub async fn persist_thresholds(
    store: Option<&Arc<DelistStore>>,
    file_path: &Path,
    thresholds: &LiquidityThresholds,
) -> Result<()> {
    save_thresholds_file(file_path, thresholds).await?;
    if let Some(store) = store {
        let value =
            serde_json::to_value(thresholds).context("encode liquidity thresholds for Postgres")?;
        if let Err(err) = store
            .save_fr_liquidity_thresholds(value, thresholds.updated_ms)
            .await
        {
            log::warn!("persist liquidity thresholds to Postgres failed (file saved): {err:#}");
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct VenueFeedStatus {
    pub venue: String,
    pub exchange: String,
    pub market: String,
    pub ok: bool,
    pub fetched_ms: i64,
    pub symbol_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct VenueTickerBook {
    /// venue -> normalized_symbol -> 24h quote volume in USDT
    pub volumes: BTreeMap<String, BTreeMap<String, f64>>,
    pub feeds: BTreeMap<String, VenueFeedStatus>,
    pub updated_ms: i64,
}

impl VenueTickerBook {
    pub fn apply_venue(
        &mut self,
        exchange: &str,
        market: &str,
        result: Result<BTreeMap<String, f64>>,
        now_ms: i64,
    ) {
        let venue = venue_key(exchange, market);
        match result {
            Ok(map) => {
                let symbol_count = map.len();
                self.volumes.insert(venue.clone(), map);
                self.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: market.to_string(),
                        ok: true,
                        fetched_ms: now_ms,
                        symbol_count,
                        error: None,
                    },
                );
            }
            Err(err) => {
                let prev_count = self.volumes.get(&venue).map_or(0, BTreeMap::len);
                self.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: market.to_string(),
                        ok: false,
                        fetched_ms: now_ms,
                        symbol_count: prev_count,
                        error: Some(format!("{err:#}")),
                    },
                );
            }
        }
        self.updated_ms = now_ms;
    }

    /// Look up 24h USDT quote volume on a venue, with transparent 1000x multiplier fallback.
    pub fn lookup(&self, exchange: &str, market: &str, symbol: &str) -> VenueLookup {
        let venue = venue_key(exchange, market);
        let Some(feed) = self.feeds.get(&venue) else {
            return VenueLookup::Unavailable;
        };
        if !feed.ok {
            return VenueLookup::Unavailable;
        }
        let Some(book) = self.volumes.get(&venue) else {
            return VenueLookup::Unavailable;
        };
        let norm = normalize_symbol(symbol);
        if let Some(&vol) = book.get(&norm) {
            return VenueLookup::Found {
                volume_24h_usdt: vol,
                matched_symbol: None,
            };
        }
        // Fallback for 1000x perpetual vs spot symbol convention (e.g. PEPEUSDT <-> 1000PEPEUSDT).
        if market == "futures" && !norm.starts_with("1000") {
            let alias = format!("1000{norm}");
            if let Some(&vol) = book.get(&alias) {
                return VenueLookup::Found {
                    volume_24h_usdt: vol,
                    matched_symbol: Some(alias),
                };
            }
        } else if market == "spot" {
            if let Some(stripped) = norm.strip_prefix("1000") {
                if !stripped.is_empty() {
                    if let Some(&vol) = book.get(stripped) {
                        return VenueLookup::Found {
                            volume_24h_usdt: vol,
                            matched_symbol: Some(stripped.to_string()),
                        };
                    }
                }
            }
        }
        VenueLookup::Missing
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum VenueLookup {
    Found {
        volume_24h_usdt: f64,
        matched_symbol: Option<String>,
    },
    Missing,
    Unavailable,
}

fn venue_key(exchange: &str, market: &str) -> String {
    let suffix = if market == "spot" {
        "margin"
    } else {
        "futures"
    };
    format!("{exchange}-{suffix}")
}

/// Refresh all 10 spot/futures 24h USDT ticker books concurrently.
pub async fn fetch_all_venue_tickers(client: &Client) -> VenueTickerBook {
    let now_ms = Utc::now().timestamp_millis();
    let (bn_spot, bn_fut, gate_spot, gate_fut, bg_spot, bg_fut, bb_spot, bb_fut, okx_spot, okx_fut) = tokio::join!(
        fetch_binance_spot_tickers(client),
        fetch_binance_futures_tickers(client),
        fetch_gate_spot_tickers(client),
        fetch_gate_futures_tickers(client),
        fetch_bitget_spot_tickers(client),
        fetch_bitget_futures_tickers(client),
        fetch_bybit_spot_tickers(client),
        fetch_bybit_futures_tickers(client),
        fetch_okx_spot_tickers(client),
        fetch_okx_futures_tickers(client),
    );
    let mut book = VenueTickerBook::default();
    book.apply_venue("binance", "spot", bn_spot, now_ms);
    book.apply_venue("binance", "futures", bn_fut, now_ms);
    book.apply_venue("gate", "spot", gate_spot, now_ms);
    book.apply_venue("gate", "futures", gate_fut, now_ms);
    book.apply_venue("bitget", "spot", bg_spot, now_ms);
    book.apply_venue("bitget", "futures", bg_fut, now_ms);
    book.apply_venue("bybit", "spot", bb_spot, now_ms);
    book.apply_venue("bybit", "futures", bb_fut, now_ms);
    book.apply_venue("okex", "spot", okx_spot, now_ms);
    book.apply_venue("okex", "futures", okx_fut, now_ms);
    book
}

async fn get_text(client: &Client, url: &str, label: &str) -> Result<String> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("request {label} failed"))?
        .error_for_status()
        .with_context(|| format!("{label} HTTP status error"))?;
    resp.text()
        .await
        .with_context(|| format!("read {label} response body failed"))
}

fn parse_nonneg_f64(raw: Option<&Value>) -> Option<f64> {
    match raw? {
        Value::Number(n) => n.as_f64().filter(|v| v.is_finite() && *v >= 0.0),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0),
        _ => None,
    }
}

async fn fetch_binance_spot_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://api.binance.com/api/v3/ticker/24hr",
        "Binance spot 24hr tickers",
    )
    .await?;
    parse_binance_tickers(&body, "Binance spot")
}

async fn fetch_binance_futures_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://fapi.binance.com/fapi/v1/ticker/24hr",
        "Binance futures 24hr tickers",
    )
    .await?;
    parse_binance_tickers(&body, "Binance futures")
}

fn parse_binance_tickers(body: &str, label: &str) -> Result<BTreeMap<String, f64>> {
    let rows: Vec<Value> =
        serde_json::from_str(body).with_context(|| format!("parse {label} 24hr tickers JSON"))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let Some(vol) = parse_nonneg_f64(row.get("quoteVolume")) else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, vol);
        }
    }
    ensure!(!out.is_empty(), "{label} 24hr tickers returned no symbols");
    Ok(out)
}

async fn fetch_gate_spot_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://api.gateio.ws/api/v4/spot/tickers",
        "Gate spot tickers",
    )
    .await?;
    parse_gate_spot_tickers(&body)
}

fn parse_gate_spot_tickers(body: &str) -> Result<BTreeMap<String, f64>> {
    let rows: Vec<Value> = serde_json::from_str(body).context("parse Gate spot tickers JSON")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(pair) = row.get("currency_pair").and_then(Value::as_str) else {
            continue;
        };
        let Some(vol) = parse_nonneg_f64(row.get("quote_volume")) else {
            continue;
        };
        let norm = normalize_symbol(pair);
        if !norm.is_empty() {
            out.insert(norm, vol);
        }
    }
    ensure!(!out.is_empty(), "Gate spot tickers returned no symbols");
    Ok(out)
}

async fn fetch_gate_futures_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://api.gateio.ws/api/v4/futures/usdt/tickers",
        "Gate USDT futures tickers",
    )
    .await?;
    parse_gate_futures_tickers(&body)
}

fn parse_gate_futures_tickers(body: &str) -> Result<BTreeMap<String, f64>> {
    let rows: Vec<Value> =
        serde_json::from_str(body).context("parse Gate USDT futures tickers JSON")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(contract) = row.get("contract").and_then(Value::as_str) else {
            continue;
        };
        let vol = parse_nonneg_f64(row.get("volume_24h_quote"))
            .or_else(|| parse_nonneg_f64(row.get("volume_24h_settle")));
        let Some(vol) = vol else {
            continue;
        };
        let norm = normalize_symbol(contract);
        if !norm.is_empty() {
            out.insert(norm, vol);
        }
    }
    ensure!(
        !out.is_empty(),
        "Gate USDT futures tickers returned no symbols"
    );
    Ok(out)
}

async fn get_bitget_text(client: &Client, path_and_query: &str, label: &str) -> Result<String> {
    let primary = bitget_public_api_url(path_and_query);
    match get_text(client, &primary, label).await {
        Ok(body) => Ok(body),
        Err(err) if bitget_public_api_base() != DEFAULT_BITGET_PUBLIC_API_BASE => {
            let direct = format!(
                "{DEFAULT_BITGET_PUBLIC_API_BASE}/{}",
                path_and_query.trim_start_matches('/')
            );
            get_text(client, &direct, label)
                .await
                .with_context(|| format!("Bitget fallback failed after primary error: {err:#}"))
        }
        Err(err) => Err(err),
    }
}

async fn fetch_bitget_spot_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body =
        get_bitget_text(client, "/api/v2/spot/market/tickers", "Bitget spot tickers").await?;
    parse_bitget_tickers(&body, "Bitget spot")
}

async fn fetch_bitget_futures_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_bitget_text(
        client,
        "/api/v2/mix/market/tickers?productType=USDT-FUTURES",
        "Bitget USDT futures tickers",
    )
    .await?;
    parse_bitget_tickers(&body, "Bitget futures")
}

fn parse_bitget_tickers(body: &str, label: &str) -> Result<BTreeMap<String, f64>> {
    let root: Value =
        serde_json::from_str(body).with_context(|| format!("parse {label} tickers JSON"))?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "00000" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("{label} tickers API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .with_context(|| format!("{label} tickers missing data array"))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let vol = parse_nonneg_f64(row.get("usdtVolume"))
            .or_else(|| parse_nonneg_f64(row.get("quoteVolume")));
        let Some(vol) = vol else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, vol);
        }
    }
    ensure!(!out.is_empty(), "{label} tickers returned no symbols");
    Ok(out)
}

async fn fetch_bybit_spot_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://api.bybit.com/v5/market/tickers?category=spot",
        "Bybit spot tickers",
    )
    .await?;
    parse_bybit_tickers(&body, "Bybit spot")
}

async fn fetch_bybit_futures_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://api.bybit.com/v5/market/tickers?category=linear",
        "Bybit linear tickers",
    )
    .await?;
    parse_bybit_tickers(&body, "Bybit linear")
}

fn parse_bybit_tickers(body: &str, label: &str) -> Result<BTreeMap<String, f64>> {
    let root: Value =
        serde_json::from_str(body).with_context(|| format!("parse {label} tickers JSON"))?;
    let ret_code = root.get("retCode").and_then(Value::as_i64).unwrap_or(-1);
    if ret_code != 0 {
        let msg = root.get("retMsg").and_then(Value::as_str).unwrap_or("");
        bail!("{label} tickers API retCode={ret_code} retMsg={msg}");
    }
    let rows = root
        .pointer("/result/list")
        .and_then(Value::as_array)
        .with_context(|| format!("{label} tickers missing result.list"))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let Some(vol) = parse_nonneg_f64(row.get("turnover24h")) else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, vol);
        }
    }
    ensure!(!out.is_empty(), "{label} tickers returned no symbols");
    Ok(out)
}

async fn fetch_okx_spot_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
        "OKX spot tickers",
    )
    .await?;
    parse_okx_tickers(&body, false)
}

async fn fetch_okx_futures_tickers(client: &Client) -> Result<BTreeMap<String, f64>> {
    let body = get_text(
        client,
        "https://www.okx.com/api/v5/market/tickers?instType=SWAP",
        "OKX swap tickers",
    )
    .await?;
    parse_okx_tickers(&body, true)
}

fn parse_okx_tickers(body: &str, is_swap: bool) -> Result<BTreeMap<String, f64>> {
    let label = if is_swap { "OKX swap" } else { "OKX spot" };
    let root: Value =
        serde_json::from_str(body).with_context(|| format!("parse {label} tickers JSON"))?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "0" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("{label} tickers API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .with_context(|| format!("{label} tickers missing data array"))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(inst_id) = row.get("instId").and_then(Value::as_str) else {
            continue;
        };
        let (norm, vol_usdt) = if is_swap {
            // OKX linear USDT-SWAP: volCcy24h is in base currency; multiply by last price for USDT turnover.
            let Some(base_pair) = inst_id.strip_suffix("-SWAP") else {
                continue;
            };
            if !base_pair.ends_with("-USDT") {
                continue;
            }
            let Some(vol_base) = parse_nonneg_f64(row.get("volCcy24h")) else {
                continue;
            };
            let Some(last) = parse_nonneg_f64(row.get("last")) else {
                continue;
            };
            let turnover = vol_base * last;
            if !turnover.is_finite() {
                continue;
            }
            (normalize_symbol(base_pair), turnover)
        } else {
            // OKX SPOT: volCcy24h is already in quote currency (USDT for *-USDT pairs).
            if !inst_id.ends_with("-USDT") {
                continue;
            }
            let Some(vol) = parse_nonneg_f64(row.get("volCcy24h")) else {
                continue;
            };
            (normalize_symbol(inst_id), vol)
        };
        if !norm.is_empty() {
            out.insert(norm, vol_usdt);
        }
    }
    ensure!(!out.is_empty(), "{label} tickers returned no USDT symbols");
    Ok(out)
}

#[derive(Debug, Clone, Serialize)]
pub struct OpenAccountRef {
    pub slug: String,
    pub alias: String,
    pub fwd: bool,
    pub bwd: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct FrAccountLiquiditySummary {
    pub slug: String,
    pub alias: String,
    pub exchange: String,
    pub redis_ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redis_error: Option<String>,
    pub fwd_count: usize,
    pub bwd_count: usize,
    pub open_count: usize,
    pub breach_count: usize,
    pub unavailable_count: usize,
}

#[derive(Debug, Clone)]
pub struct FrOpenAccountData {
    pub spec: AccountSpec,
    pub redis_ok: bool,
    pub redis_error: Option<String>,
    pub fwd: BTreeSet<String>,
    pub bwd: BTreeSet<String>,
}

/// Read `fr_fwd_trade_symbols` and `fr_bwd_trade_symbols` for every active FR account from Redis.
pub async fn load_fr_open_symbols(
    accounts: &[AccountSpec],
    jp_redis: &str,
) -> Vec<FrOpenAccountData> {
    let fr_specs: Vec<AccountSpec> = accounts
        .iter()
        .filter(|a| a.kind == "funding_rate")
        .cloned()
        .collect();
    let (fwd_map, bwd_map) = tokio::join!(
        load_fr_symbol_list(&fr_specs, "fwd_trade_symbols", jp_redis),
        load_fr_symbol_list(&fr_specs, "bwd_trade_symbols", jp_redis),
    );
    let mut out = Vec::with_capacity(fr_specs.len());
    for spec in fr_specs {
        let fwd_res = fwd_map.get(&spec.slug);
        let bwd_res = bwd_map.get(&spec.slug);
        match (fwd_res, bwd_res) {
            (Some(Ok(fwd)), Some(Ok(bwd))) => out.push(FrOpenAccountData {
                spec,
                redis_ok: true,
                redis_error: None,
                fwd: fwd.symbols.clone(),
                bwd: bwd.symbols.clone(),
            }),
            (Some(Err(err)), _) | (_, Some(Err(err))) => out.push(FrOpenAccountData {
                spec,
                redis_ok: false,
                redis_error: Some(err.clone()),
                fwd: BTreeSet::new(),
                bwd: BTreeSet::new(),
            }),
            _ => out.push(FrOpenAccountData {
                spec,
                redis_ok: false,
                redis_error: Some("FR open Redis keys not queried".into()),
                fwd: BTreeSet::new(),
                bwd: BTreeSet::new(),
            }),
        }
    }
    out
}

#[derive(Debug, Clone, Serialize)]
pub struct LegEval {
    pub status: String,
    pub threshold_usdt: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_24h_usdt: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ratio: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_symbol: Option<String>,
}

fn evaluate_leg(lookup: VenueLookup, threshold_usdt: f64) -> LegEval {
    let enabled = threshold_usdt > 0.0;
    match lookup {
        VenueLookup::Unavailable => LegEval {
            status: if enabled { "unavailable" } else { "disabled" }.into(),
            threshold_usdt,
            volume_24h_usdt: None,
            ratio: None,
            matched_symbol: None,
        },
        VenueLookup::Missing => LegEval {
            status: if enabled { "missing" } else { "disabled" }.into(),
            threshold_usdt,
            volume_24h_usdt: None,
            ratio: enabled.then_some(0.0),
            matched_symbol: None,
        },
        VenueLookup::Found {
            volume_24h_usdt,
            matched_symbol,
        } => {
            if !enabled {
                LegEval {
                    status: "disabled".into(),
                    threshold_usdt,
                    volume_24h_usdt: Some(volume_24h_usdt),
                    ratio: None,
                    matched_symbol,
                }
            } else {
                let ratio = volume_24h_usdt / threshold_usdt;
                let status = if volume_24h_usdt >= threshold_usdt {
                    "ok"
                } else {
                    "below"
                };
                LegEval {
                    status: status.into(),
                    threshold_usdt,
                    volume_24h_usdt: Some(volume_24h_usdt),
                    ratio: Some(ratio),
                    matched_symbol,
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PairLiquidityRow {
    pub exchange: String,
    pub symbol: String,
    pub has_fwd: bool,
    pub has_bwd: bool,
    pub accounts: Vec<OpenAccountRef>,
    pub binance_spot: LegEval,
    pub binance_futures: LegEval,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_spot: Option<LegEval>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_futures: Option<LegEval>,
    pub compliant: bool,
    pub has_unavailable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worst_ratio: Option<f64>,
    pub breach_legs: Vec<String>,
    pub breach_reasons: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ExchangeSummary {
    pub exchange: String,
    pub account_count: usize,
    pub total_pairs: usize,
    pub non_compliant_pairs: usize,
    pub unavailable_pairs: usize,
    pub exchange_spot_breaches: usize,
    pub exchange_futures_breaches: usize,
    pub binance_spot_breaches: usize,
    pub binance_futures_breaches: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct LiquiditySummary {
    pub total_pairs: usize,
    pub non_compliant_pairs: usize,
    pub compliant_pairs: usize,
    pub unavailable_pairs: usize,
    pub exchange_spot_breaches: usize,
    pub exchange_futures_breaches: usize,
    pub binance_spot_breaches: usize,
    pub binance_futures_breaches: usize,
    pub affected_accounts: usize,
    pub total_accounts: usize,
    pub redis_failed_accounts: usize,
    pub healthy_feeds: usize,
    pub total_feeds: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiquidityReport {
    pub ok: bool,
    pub as_of_ms: i64,
    pub tickers_updated_ms: i64,
    pub nav_accounts_current: bool,
    pub notify_enabled: bool,
    pub thresholds: LiquidityThresholds,
    pub summary: LiquiditySummary,
    pub exchanges: Vec<ExchangeSummary>,
    pub accounts: Vec<FrAccountLiquiditySummary>,
    pub feeds: Vec<VenueFeedStatus>,
    pub rows: Vec<PairLiquidityRow>,
}

fn exchange_display(exchange: &str) -> &str {
    match exchange {
        "binance" => "Binance",
        "gate" => "Gate",
        "bitget" => "Bitget",
        "bybit" => "Bybit",
        "okex" => "OKX",
        other => other,
    }
}

fn is_breach(leg: &LegEval) -> bool {
    matches!(leg.status.as_str(), "below" | "missing")
}

fn is_unavailable(leg: &LegEval) -> bool {
    leg.status == "unavailable"
}

fn describe_breach(leg_name: &str, leg: &LegEval) -> String {
    match leg.status.as_str() {
        "missing" => format!("{leg_name}未上线"),
        "below" => format!(
            "{leg_name} {} < {}",
            format_compact_usdt(leg.volume_24h_usdt.unwrap_or(0.0)),
            format_compact_usdt(leg.threshold_usdt)
        ),
        _ => String::new(),
    }
}

fn format_compact_usdt(v: f64) -> String {
    if v >= 1e8 {
        format!("{:.2}亿U", v / 1e8)
    } else if v >= 1e4 {
        format!("{:.1}万U", v / 1e4)
    } else {
        format!("{:.0}U", v)
    }
}

pub fn evaluate(
    open_accounts: &[FrOpenAccountData],
    tickers: &VenueTickerBook,
    thresholds: &LiquidityThresholds,
    nav_accounts_current: bool,
    now_ms: i64,
) -> LiquidityReport {
    // Group open symbols by (exchange, symbol).
    let mut grouped: BTreeMap<(String, String), Vec<OpenAccountRef>> = BTreeMap::new();
    let mut ex_accounts: BTreeMap<String, usize> = BTreeMap::new();
    let mut account_stats: BTreeMap<String, FrAccountLiquiditySummary> = BTreeMap::new();

    for acc in open_accounts {
        *ex_accounts.entry(acc.spec.exchange.clone()).or_insert(0) += 1;
        let union: BTreeSet<&String> = acc.fwd.union(&acc.bwd).collect();
        account_stats.insert(
            acc.spec.slug.clone(),
            FrAccountLiquiditySummary {
                slug: acc.spec.slug.clone(),
                alias: acc.spec.alias.clone(),
                exchange: acc.spec.exchange.clone(),
                redis_ok: acc.redis_ok,
                redis_error: acc.redis_error.clone(),
                fwd_count: acc.fwd.len(),
                bwd_count: acc.bwd.len(),
                open_count: union.len(),
                breach_count: 0,
                unavailable_count: 0,
            },
        );
        if !acc.redis_ok {
            continue;
        }
        for sym in union {
            let entry = grouped
                .entry((acc.spec.exchange.clone(), sym.clone()))
                .or_default();
            entry.push(OpenAccountRef {
                slug: acc.spec.slug.clone(),
                alias: acc.spec.alias.clone(),
                fwd: acc.fwd.contains(sym),
                bwd: acc.bwd.contains(sym),
            });
        }
    }

    let mut summary = LiquiditySummary {
        total_accounts: open_accounts.len(),
        redis_failed_accounts: open_accounts.iter().filter(|a| !a.redis_ok).count(),
        healthy_feeds: tickers.feeds.values().filter(|f| f.ok).count(),
        total_feeds: tickers.feeds.len(),
        ..LiquiditySummary::default()
    };
    let mut ex_summaries: BTreeMap<String, ExchangeSummary> = BTreeMap::new();
    for (ex, count) in &ex_accounts {
        ex_summaries.insert(
            ex.clone(),
            ExchangeSummary {
                exchange: ex.clone(),
                account_count: *count,
                ..ExchangeSummary::default()
            },
        );
    }

    let mut rows = Vec::with_capacity(grouped.len());
    for ((exchange, symbol), mut accounts) in grouped {
        accounts.sort_by(|a, b| a.slug.cmp(&b.slug));
        let has_fwd = accounts.iter().any(|a| a.fwd);
        let has_bwd = accounts.iter().any(|a| a.bwd);

        let bn_spot = evaluate_leg(
            tickers.lookup("binance", "spot", &symbol),
            thresholds.binance_spot_min_usdt,
        );
        let bn_fut = evaluate_leg(
            tickers.lookup("binance", "futures", &symbol),
            thresholds.binance_futures_min_usdt,
        );

        let (ex_spot, ex_fut) = if exchange == "binance" {
            (None, None)
        } else {
            let ex_th = thresholds.exchange_threshold(&exchange);
            (
                Some(evaluate_leg(
                    tickers.lookup(&exchange, "spot", &symbol),
                    ex_th.spot_min_usdt,
                )),
                Some(evaluate_leg(
                    tickers.lookup(&exchange, "futures", &symbol),
                    ex_th.futures_min_usdt,
                )),
            )
        };

        let mut breach_legs = Vec::new();
        let mut breach_reasons = Vec::new();
        let mut has_unavailable = false;
        let mut worst_ratio: Option<f64> = None;

        let mut inspect_leg = |code: &str, label: &str, leg: &LegEval| {
            if let Some(r) = leg.ratio {
                worst_ratio = Some(match worst_ratio {
                    Some(prev) => prev.min(r),
                    None => r,
                });
            }
            if is_breach(leg) {
                breach_legs.push(code.to_string());
                breach_reasons.push(describe_breach(label, leg));
            } else if is_unavailable(leg) {
                has_unavailable = true;
            }
        };

        let ex_label = exchange_display(&exchange);
        if let Some(leg) = ex_spot.as_ref() {
            inspect_leg("exchange_spot", &format!("{ex_label}现货"), leg);
        }
        if let Some(leg) = ex_fut.as_ref() {
            inspect_leg("exchange_futures", &format!("{ex_label}合约"), leg);
        }
        inspect_leg("binance_spot", "币安现货", &bn_spot);
        inspect_leg("binance_futures", "币安合约", &bn_fut);

        let compliant = breach_legs.is_empty() && !has_unavailable;
        let ex_entry = ex_summaries
            .entry(exchange.clone())
            .or_insert_with(|| ExchangeSummary {
                exchange: exchange.clone(),
                ..ExchangeSummary::default()
            });
        ex_entry.total_pairs += 1;
        summary.total_pairs += 1;

        if !breach_legs.is_empty() {
            summary.non_compliant_pairs += 1;
            ex_entry.non_compliant_pairs += 1;
            if ex_spot.as_ref().is_some_and(is_breach) {
                summary.exchange_spot_breaches += 1;
                ex_entry.exchange_spot_breaches += 1;
            }
            if ex_fut.as_ref().is_some_and(is_breach) {
                summary.exchange_futures_breaches += 1;
                ex_entry.exchange_futures_breaches += 1;
            }
            if is_breach(&bn_spot) {
                summary.binance_spot_breaches += 1;
                ex_entry.binance_spot_breaches += 1;
            }
            if is_breach(&bn_fut) {
                summary.binance_futures_breaches += 1;
                ex_entry.binance_futures_breaches += 1;
            }
            for acc in &accounts {
                if let Some(stat) = account_stats.get_mut(&acc.slug) {
                    stat.breach_count += 1;
                }
            }
        } else if has_unavailable {
            summary.unavailable_pairs += 1;
            ex_entry.unavailable_pairs += 1;
            for acc in &accounts {
                if let Some(stat) = account_stats.get_mut(&acc.slug) {
                    stat.unavailable_count += 1;
                }
            }
        } else {
            summary.compliant_pairs += 1;
        }

        rows.push(PairLiquidityRow {
            exchange,
            symbol,
            has_fwd,
            has_bwd,
            accounts,
            binance_spot: bn_spot,
            binance_futures: bn_fut,
            exchange_spot: ex_spot,
            exchange_futures: ex_fut,
            compliant,
            has_unavailable,
            worst_ratio,
            breach_legs,
            breach_reasons,
        });
    }

    summary.affected_accounts = account_stats
        .values()
        .filter(|a| a.breach_count > 0)
        .count();

    // Sort non-compliant first, then lowest worst_ratio ascending, then exchange/symbol.
    rows.sort_by(|a, b| {
        let a_rank = if !a.breach_legs.is_empty() {
            0
        } else if a.has_unavailable {
            1
        } else {
            2
        };
        let b_rank = if !b.breach_legs.is_empty() {
            0
        } else if b.has_unavailable {
            1
        } else {
            2
        };
        a_rank
            .cmp(&b_rank)
            .then_with(|| {
                a.worst_ratio
                    .unwrap_or(f64::INFINITY)
                    .total_cmp(&b.worst_ratio.unwrap_or(f64::INFINITY))
            })
            .then_with(|| a.exchange.cmp(&b.exchange))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    let mut feeds: Vec<VenueFeedStatus> = tickers.feeds.values().cloned().collect();
    feeds.sort_by(|a, b| a.exchange.cmp(&b.exchange).then(b.market.cmp(&a.market)));

    let mut exchanges: Vec<ExchangeSummary> = ex_summaries.into_values().collect();
    exchanges.sort_by(|a, b| {
        b.non_compliant_pairs
            .cmp(&a.non_compliant_pairs)
            .then_with(|| a.exchange.cmp(&b.exchange))
    });

    let accounts: Vec<FrAccountLiquiditySummary> = account_stats.into_values().collect();

    LiquidityReport {
        ok: true,
        as_of_ms: now_ms,
        tickers_updated_ms: tickers.updated_ms,
        nav_accounts_current,
        notify_enabled: false,
        thresholds: thresholds.clone(),
        summary,
        exchanges,
        accounts,
        feeds,
        rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_signal::common::delist_accounts::RedisSite;

    fn sample_spec(slug: &str, exchange: &str) -> AccountSpec {
        AccountSpec {
            slug: slug.into(),
            alias: slug.into(),
            exchange: exchange.into(),
            kind: "funding_rate".into(),
            host: "jp".into(),
            site: RedisSite::Jp,
            config_url: String::new(),
        }
    }

    #[test]
    fn parses_all_exchange_ticker_payloads() {
        let bn = parse_binance_tickers(
            r#"[{"symbol":"BTCUSDT","quoteVolume":"6664866812.02"},{"symbol":"ALPINEUSDT","quoteVolume":"420000.5"}]"#,
            "Binance spot",
        )
        .unwrap();
        assert!((bn["BTCUSDT"] - 6_664_866_812.02).abs() < 1e-2);
        assert!((bn["ALPINEUSDT"] - 420_000.5).abs() < 1e-2);

        let gate_spot = parse_gate_spot_tickers(
            r#"[{"currency_pair":"ALPINE_USDT","quote_volume":"12345.67"}]"#,
        )
        .unwrap();
        assert!((gate_spot["ALPINEUSDT"] - 12_345.67).abs() < 1e-2);

        let gate_fut = parse_gate_futures_tickers(
            r#"[{"contract":"ALPINE_USDT","volume_24h_quote":"987654.32","volume_24h_settle":"987654.32"}]"#,
        )
        .unwrap();
        assert!((gate_fut["ALPINEUSDT"] - 987_654.32).abs() < 1e-2);

        let bg = parse_bitget_tickers(
            r#"{"code":"00000","msg":"success","data":[{"symbol":"BTCUSDT","usdtVolume":"1270831227.89"}]}"#,
            "Bitget spot",
        )
        .unwrap();
        assert!((bg["BTCUSDT"] - 1_270_831_227.89).abs() < 1e-2);

        let bb = parse_bybit_tickers(
            r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"symbol":"ETHUSDT","turnover24h":"550000000.1"}]}}"#,
            "Bybit spot",
        )
        .unwrap();
        assert!((bb["ETHUSDT"] - 550_000_000.1).abs() < 1e-2);

        let okx_spot = parse_okx_tickers(
            r#"{"code":"0","data":[{"instId":"BTC-USDT","volCcy24h":"2537574427.6","last":"44666.5"},{"instId":"BTC-USDC","volCcy24h":"100","last":"44666.5"}]}"#,
            false,
        )
        .unwrap();
        assert_eq!(okx_spot.len(), 1);
        assert!((okx_spot["BTCUSDT"] - 2_537_574_427.6).abs() < 1e-1);

        let okx_swap = parse_okx_tickers(
            r#"{"code":"0","data":[{"instId":"BTC-USDT-SWAP","volCcy24h":"100.0","last":"50000.0"},{"instId":"BTC-USD-SWAP","volCcy24h":"100.0","last":"50000.0"}]}"#,
            true,
        )
        .unwrap();
        assert_eq!(okx_swap.len(), 1);
        assert!((okx_swap["BTCUSDT"] - 5_000_000.0).abs() < 1e-1);
    }

    #[test]
    fn lookup_supports_exact_priority_and_1000x_alias_fallback() {
        let mut book = VenueTickerBook::default();
        book.apply_venue(
            "binance",
            "spot",
            Ok(BTreeMap::from([
                ("PEPEUSDT".into(), 100_000_000.0),
                ("1000SATSUSDT".into(), 20_000_000.0),
            ])),
            1000,
        );
        book.apply_venue(
            "binance",
            "futures",
            Ok(BTreeMap::from([
                ("1000PEPEUSDT".into(), 500_000_000.0),
                ("1000SATSUSDT".into(), 80_000_000.0),
            ])),
            1000,
        );

        assert_eq!(
            book.lookup("binance", "futures", "PEPEUSDT"),
            VenueLookup::Found {
                volume_24h_usdt: 500_000_000.0,
                matched_symbol: Some("1000PEPEUSDT".into()),
            }
        );
        assert_eq!(
            book.lookup("binance", "spot", "1000PEPEUSDT"),
            VenueLookup::Found {
                volume_24h_usdt: 100_000_000.0,
                matched_symbol: Some("PEPEUSDT".into()),
            }
        );
        // Exact match wins for 1000SATSUSDT on spot.
        assert_eq!(
            book.lookup("binance", "spot", "1000SATSUSDT"),
            VenueLookup::Found {
                volume_24h_usdt: 20_000_000.0,
                matched_symbol: None,
            }
        );
    }

    #[test]
    fn evaluates_breaches_missing_listings_and_unavailable_feeds_distinctly() {
        let mut book = VenueTickerBook::default();
        book.apply_venue(
            "binance",
            "spot",
            Ok(BTreeMap::from([
                ("BTCUSDT".into(), 5_000_000_000.0),
                ("ALPINEUSDT".into(), 2_000_000.0),
            ])),
            1_000,
        );
        book.apply_venue(
            "binance",
            "futures",
            Ok(BTreeMap::from([
                ("BTCUSDT".into(), 20_000_000_000.0),
                ("ALPINEUSDT".into(), 8_000_000.0),
                ("JELLYJELLYUSDT".into(), 300_000.0),
            ])),
            1_000,
        );
        book.apply_venue(
            "gate",
            "spot",
            Ok(BTreeMap::from([
                ("ALPINEUSDT".into(), 12_000.0),
                ("JELLYJELLYUSDT".into(), 40_000.0),
            ])),
            1_000,
        );
        book.apply_venue(
            "gate",
            "futures",
            Ok(BTreeMap::from([
                ("ALPINEUSDT".into(), 3_000_000.0),
                ("JELLYJELLYUSDT".into(), 100_000.0),
            ])),
            1_000,
        );
        book.apply_venue("bitget", "spot", Err(anyhow::anyhow!("timeout")), 1_000);
        book.apply_venue(
            "bitget",
            "futures",
            Ok(BTreeMap::from([("BTCUSDT".into(), 1_000_000_000.0)])),
            1_000,
        );

        let open_accounts = vec![
            FrOpenAccountData {
                spec: sample_spec("gate_fr_arb02", "gate"),
                redis_ok: true,
                redis_error: None,
                fwd: BTreeSet::from(["ALPINEUSDT".into(), "JELLYJELLYUSDT".into()]),
                bwd: BTreeSet::new(),
            },
            FrOpenAccountData {
                spec: sample_spec("binance_fr_arb02", "binance"),
                redis_ok: true,
                redis_error: None,
                fwd: BTreeSet::from(["BTCUSDT".into()]),
                bwd: BTreeSet::from(["BTCUSDT".into()]),
            },
            FrOpenAccountData {
                spec: sample_spec("bitget_fr_arb01", "bitget"),
                redis_ok: true,
                redis_error: None,
                fwd: BTreeSet::from(["BTCUSDT".into()]),
                bwd: BTreeSet::new(),
            },
        ];

        let thresholds = LiquidityThresholds::default();
        let report = evaluate(&open_accounts, &book, &thresholds, true, 2_000);
        assert_eq!(report.summary.total_pairs, 4);
        assert_eq!(report.summary.non_compliant_pairs, 2);
        assert_eq!(report.summary.unavailable_pairs, 1);
        assert_eq!(report.summary.compliant_pairs, 1);

        // JELLYJELLYUSDT has missing Binance spot (ratio = 0.0) so it sorts first.
        let jelly = &report.rows[0];
        assert_eq!(jelly.symbol, "JELLYJELLYUSDT");
        assert!(!jelly.compliant);
        assert_eq!(jelly.binance_spot.status, "missing");
        assert_eq!(jelly.binance_futures.status, "below");
        assert_eq!(jelly.exchange_spot.as_ref().unwrap().status, "below");
        assert_eq!(jelly.exchange_futures.as_ref().unwrap().status, "below");

        // ALPINEUSDT breaches Gate spot (12k < 500k), passes Binance spot/futures & Gate futures.
        let alpine = &report.rows[1];
        assert_eq!(alpine.symbol, "ALPINEUSDT");
        assert_eq!(alpine.breach_legs, vec!["exchange_spot"]);

        // Bitget BTCUSDT has unavailable bitget spot feed -> NOT misclassified as breach!
        let bg_btc = &report.rows[2];
        assert_eq!(bg_btc.exchange, "bitget");
        assert!(bg_btc.breach_legs.is_empty());
        assert!(bg_btc.has_unavailable);
        assert!(!bg_btc.compliant);

        // Binance BTCUSDT has no duplicate exchange_spot / exchange_futures legs and passes.
        let bn_btc = &report.rows[3];
        assert_eq!(bn_btc.exchange, "binance");
        assert!(bn_btc.exchange_spot.is_none());
        assert!(bn_btc.exchange_futures.is_none());
        assert!(bn_btc.compliant);
    }

    #[test]
    fn rejects_invalid_thresholds_and_fills_missing_exchanges() {
        let req = UpdateThresholdsRequest {
            binance_spot_min_usdt: 2_000_000.0,
            binance_futures_min_usdt: 10_000_000.0,
            exchanges: BTreeMap::from([(
                "gate".into(),
                ExchangeThreshold {
                    spot_min_usdt: 800_000.0,
                    futures_min_usdt: 3_000_000.0,
                },
            )]),
        };
        let cfg = req.into_thresholds(123).unwrap();
        assert_eq!(cfg.exchanges.len(), 4);
        assert_eq!(cfg.exchanges["gate"].spot_min_usdt, 800_000.0);
        assert_eq!(
            cfg.exchanges["bitget"].spot_min_usdt,
            DEFAULT_EXCHANGE_SPOT_MIN_USDT
        );

        let bad = UpdateThresholdsRequest {
            binance_spot_min_usdt: -1.0,
            binance_futures_min_usdt: 0.0,
            exchanges: BTreeMap::new(),
        };
        assert!(bad.into_thresholds(123).is_err());

        let bad_ex = UpdateThresholdsRequest {
            binance_spot_min_usdt: 0.0,
            binance_futures_min_usdt: 0.0,
            exchanges: BTreeMap::from([("unknown".into(), ExchangeThreshold::default())]),
        };
        assert!(bad_ex.into_thresholds(123).is_err());
    }

    #[tokio::test]
    async fn thresholds_file_round_trip_and_zero_threshold_disables_leg() {
        let dir = std::env::temp_dir().join(format!(
            "fr_liquidity_test_{}_{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fr_liquidity_thresholds.json");
        let cfg = LiquidityThresholds {
            binance_spot_min_usdt: 0.0,
            binance_futures_min_usdt: 2_500_000.0,
            exchanges: BTreeMap::from([(
                "gate".into(),
                ExchangeThreshold {
                    spot_min_usdt: 300_000.0,
                    futures_min_usdt: 0.0,
                },
            )]),
            updated_ms: 999_000,
        }
        .normalized_and_validate()
        .unwrap();
        save_thresholds_file(&path, &cfg).await.unwrap();
        let loaded = load_thresholds_file(&path).unwrap().unwrap();
        assert_eq!(loaded, cfg);

        let mut book = VenueTickerBook::default();
        book.apply_venue("binance", "spot", Ok(BTreeMap::new()), 1_000);
        book.apply_venue(
            "binance",
            "futures",
            Ok(BTreeMap::from([("JELLYJELLYUSDT".into(), 3_000_000.0)])),
            1_000,
        );
        book.apply_venue(
            "gate",
            "spot",
            Ok(BTreeMap::from([("JELLYJELLYUSDT".into(), 500_000.0)])),
            1_000,
        );
        book.apply_venue("gate", "futures", Err(anyhow::anyhow!("offline")), 1_000);
        let accounts = vec![FrOpenAccountData {
            spec: sample_spec("gate_fr_arb04", "gate"),
            redis_ok: true,
            redis_error: None,
            fwd: BTreeSet::from(["JELLYJELLYUSDT".into()]),
            bwd: BTreeSet::new(),
        }];
        let report = evaluate(&accounts, &book, &loaded, true, 2_000);
        assert_eq!(report.rows.len(), 1);
        // Binance spot = 0 (disabled) and Gate futures = 0 (disabled), so row is compliant!
        assert!(report.rows[0].compliant);
        assert_eq!(report.rows[0].binance_spot.status, "disabled");
        assert_eq!(
            report.rows[0].exchange_futures.as_ref().unwrap().status,
            "disabled"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
