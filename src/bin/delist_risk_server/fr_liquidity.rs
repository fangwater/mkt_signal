//! FR 现货流动性监控（近 20 日均成交额，UTC 00:00 截断）：
//! 1. 从 NAV 活跃 FR 账户清单 + Redis (`fr_fwd_trade_symbols` / `fr_bwd_trade_symbols`)
//!    及本地 Viz `pre_trade_exposure` 快照汇总全部 FR Open 与持仓币对；
//! 2. 定期从 5 个交易所（Binance / Gate / Bitget / Bybit / OKX）公开现货目录与 1D (UTC0) K线接口
//!    拉取最近 20 个完整 UTC 自然日（严格剔除当日未收盘日 K）的现货日均成交额（USDT）；
//! 3. 按用户可配置的现货日均阈值（大所 Binance/OKX/Bybit 默认 30万U，小所 Gate/Bitget 默认 25万U）
//!    逐腿判定并实时估算各账户预计平仓金额。

use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use futures_util::future::join_all;
use mkt_signal::common::delist_accounts::{load_fr_symbol_list, AccountSpec};
use mkt_signal::common::delist_dump::POSITION_REMOVAL_THRESHOLD_USDT;
use mkt_signal::common::delist_risk::normalize_symbol;
use mkt_signal::common::delist_snapshot::SnapshotClient;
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
use std::time::Duration;
use tokio::sync::Semaphore;

pub const ALL_EXCHANGES: [&str; 5] = ["binance", "gate", "bitget", "bybit", "okex"];
pub const NON_BINANCE_EXCHANGES: [&str; 4] = ["gate", "bitget", "bybit", "okex"];
pub const SMALL_EXCHANGES: [&str; 2] = ["gate", "bitget"];
pub const LOOKBACK_DAYS: usize = 20;
pub const DAY_MS: i64 = 86_400_000;
pub const MAX_THRESHOLD_USDT: f64 = 1e13;
pub const MANUAL_REFRESH_COOLDOWN_MS: i64 = 15_000;

const KLINE_FETCH_LIMIT: usize = 25;
const POSITION_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(4);
/// Quote/collateral/fee assets excluded from generating position-only rows when not in FR Open lists.
const IGNORED_POSITION_ONLY_ASSETS: [&str; 8] =
    ["USDT", "USDC", "BUSD", "FDUSD", "BNB", "GT", "BGB", "MNT"];

/// 大所（Binance / OKX / Bybit）默认现货 20 日均成交额阈值：30万 USDT。
const DEFAULT_MAJOR_SPOT_MIN_USDT: f64 = 300_000.0;
/// 小所（Gate / Bitget）默认现货 20 日均成交额阈值：25万 USDT。
const DEFAULT_SMALL_SPOT_MIN_USDT: f64 = 250_000.0;

pub fn utc_day_start_ms(now_ms: i64) -> i64 {
    now_ms.div_euclid(DAY_MS) * DAY_MS
}

pub fn default_exchange_threshold(exchange: &str) -> ExchangeThreshold {
    if SMALL_EXCHANGES.contains(&exchange) {
        ExchangeThreshold {
            spot_min_usdt: DEFAULT_SMALL_SPOT_MIN_USDT,
        }
    } else {
        ExchangeThreshold {
            spot_min_usdt: DEFAULT_MAJOR_SPOT_MIN_USDT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExchangeThreshold {
    pub spot_min_usdt: f64,
}

impl Default for ExchangeThreshold {
    fn default() -> Self {
        Self {
            spot_min_usdt: DEFAULT_MAJOR_SPOT_MIN_USDT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidityThresholds {
    pub binance_spot_min_usdt: f64,
    #[serde(default)]
    pub exchanges: BTreeMap<String, ExchangeThreshold>,
    #[serde(default)]
    pub updated_ms: i64,
}

impl Default for LiquidityThresholds {
    fn default() -> Self {
        let mut exchanges = BTreeMap::new();
        for ex in NON_BINANCE_EXCHANGES {
            exchanges.insert(ex.to_string(), default_exchange_threshold(ex));
        }
        Self {
            binance_spot_min_usdt: DEFAULT_MAJOR_SPOT_MIN_USDT,
            exchanges,
            updated_ms: 0,
        }
    }
}

impl LiquidityThresholds {
    /// Fill any missing non-Binance exchange entry with defaults and validate bounds.
    pub fn normalized_and_validate(mut self) -> Result<Self> {
        validate_usdt("binance_spot_min_usdt", self.binance_spot_min_usdt)?;
        for (exchange, entry) in &self.exchanges {
            ensure!(
                NON_BINANCE_EXCHANGES.contains(&exchange.as_str()),
                "unsupported exchange threshold key: {exchange}"
            );
            validate_usdt(&format!("{exchange}.spot_min_usdt"), entry.spot_min_usdt)?;
        }
        for ex in NON_BINANCE_EXCHANGES {
            self.exchanges
                .entry(ex.to_string())
                .or_insert_with(|| default_exchange_threshold(ex));
        }
        Ok(self)
    }

    pub fn exchange_threshold(&self, exchange: &str) -> ExchangeThreshold {
        if exchange == "binance" {
            ExchangeThreshold {
                spot_min_usdt: self.binance_spot_min_usdt,
            }
        } else {
            self.exchanges
                .get(exchange)
                .cloned()
                .unwrap_or_else(|| default_exchange_threshold(exchange))
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateThresholdsRequest {
    pub binance_spot_min_usdt: f64,
    #[serde(default)]
    pub exchanges: BTreeMap<String, ExchangeThreshold>,
}

impl UpdateThresholdsRequest {
    pub fn into_thresholds(self, now_ms: i64) -> Result<LiquidityThresholds> {
        LiquidityThresholds {
            binance_spot_min_usdt: self.binance_spot_min_usdt,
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
                match serde_json::from_value::<LiquidityThresholds>(value).map(|mut cfg| {
                    if cfg.updated_ms == 0 {
                        cfg.updated_ms = updated_ms;
                    }
                    cfg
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

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct AvgDailyVolume {
    pub avg_usdt: f64,
    pub days: usize,
}

/// Average daily quote volume (USDT) over complete UTC days strictly before `cutoff_utc0_ms`
/// within the `[cutoff_utc0_ms - LOOKBACK_DAYS * DAY_MS, cutoff_utc0_ms)` window.
pub fn average_closed_utc_days(
    candles: &[(i64, f64)],
    cutoff_utc0_ms: i64,
) -> Option<AvgDailyVolume> {
    let window_start = cutoff_utc0_ms - (LOOKBACK_DAYS as i64) * DAY_MS;
    let mut by_day: BTreeMap<i64, f64> = BTreeMap::new();
    let mut saw_any_valid = false;
    for &(open_ms, vol) in candles {
        if !vol.is_finite() || vol < 0.0 {
            continue;
        }
        saw_any_valid = true;
        if open_ms >= window_start && open_ms < cutoff_utc0_ms {
            by_day.insert(open_ms, vol);
        }
    }
    if by_day.is_empty() {
        return saw_any_valid.then_some(AvgDailyVolume {
            avg_usdt: 0.0,
            days: 0,
        });
    }
    let days = by_day.len();
    let sum: f64 = by_day.values().sum();
    Some(AvgDailyVolume {
        avg_usdt: sum / (days as f64),
        days,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct VenueFeedStatus {
    pub venue: String,
    pub exchange: String,
    pub market: String,
    pub ok: bool,
    pub fetched_ms: i64,
    pub symbol_count: usize,
    pub fetched_kline_count: usize,
    pub failed_kline_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct VenueTickerBook {
    /// UTC 00:00 cutoff timestamp (ms) of the closed-day window `[cutoff - 20d, cutoff)`.
    pub cutoff_utc0_ms: i64,
    /// venue (`{exchange}-margin`) -> normalized_symbol -> raw exchange symbol name.
    pub catalogs: BTreeMap<String, BTreeMap<String, String>>,
    /// venue (`{exchange}-margin`) -> normalized_symbol -> 20-day UTC0 average daily USDT volume.
    pub volumes: BTreeMap<String, BTreeMap<String, AvgDailyVolume>>,
    pub feeds: BTreeMap<String, VenueFeedStatus>,
    pub updated_ms: i64,
}

impl VenueTickerBook {
    /// Test & offline helper: apply a precomputed spot average volume map for an exchange.
    #[cfg(test)]
    pub fn apply_spot_volumes(
        &mut self,
        exchange: &str,
        result: Result<BTreeMap<String, AvgDailyVolume>>,
        now_ms: i64,
    ) {
        let venue = spot_venue_key(exchange);
        self.cutoff_utc0_ms = utc_day_start_ms(now_ms);
        match result {
            Ok(map) => {
                let catalog: BTreeMap<String, String> =
                    map.keys().map(|k| (k.clone(), k.clone())).collect();
                let count = map.len();
                self.catalogs.insert(venue.clone(), catalog);
                self.volumes.insert(venue.clone(), map);
                self.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: "spot".into(),
                        ok: true,
                        fetched_ms: now_ms,
                        symbol_count: count,
                        fetched_kline_count: count,
                        failed_kline_count: 0,
                        error: None,
                    },
                );
            }
            Err(err) => {
                let prev_count = self.catalogs.get(&venue).map_or(0, BTreeMap::len);
                self.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: "spot".into(),
                        ok: false,
                        fetched_ms: now_ms,
                        symbol_count: prev_count,
                        fetched_kline_count: 0,
                        failed_kline_count: 0,
                        error: Some(format!("{err:#}")),
                    },
                );
            }
        }
        self.updated_ms = now_ms;
    }

    /// Look up 20-day UTC0 average daily USDT spot volume on an exchange, with `1000` prefix
    /// strip fallback (e.g. `1000PEPEUSDT` -> `PEPEUSDT`).
    pub fn lookup_spot(&self, exchange: &str, symbol: &str) -> VenueLookup {
        let venue = spot_venue_key(exchange);
        let Some(feed) = self.feeds.get(&venue) else {
            return VenueLookup::Unavailable;
        };
        if !feed.ok {
            return VenueLookup::Unavailable;
        }
        let Some(catalog) = self.catalogs.get(&venue) else {
            return VenueLookup::Unavailable;
        };
        let norm = normalize_symbol(symbol);
        let resolved = if catalog.contains_key(&norm) {
            Some((norm.clone(), None))
        } else if let Some(stripped) = norm.strip_prefix("1000").filter(|s| !s.is_empty()) {
            catalog
                .contains_key(stripped)
                .then(|| (stripped.to_string(), Some(stripped.to_string())))
        } else {
            None
        };
        let Some((matched_key, alias)) = resolved else {
            return VenueLookup::Missing;
        };
        let Some(avg) = self.volumes.get(&venue).and_then(|m| m.get(&matched_key)) else {
            return VenueLookup::Unavailable;
        };
        VenueLookup::Found {
            avg_daily_volume_usdt: avg.avg_usdt,
            sample_days: avg.days,
            matched_symbol: alias,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum VenueLookup {
    Found {
        avg_daily_volume_usdt: f64,
        sample_days: usize,
        matched_symbol: Option<String>,
    },
    Missing,
    Unavailable,
}

fn spot_venue_key(exchange: &str) -> String {
    format!("{exchange}-margin")
}

fn resolve_spot_catalog_symbol(
    catalog: &BTreeMap<String, String>,
    symbol: &str,
) -> Option<(String, String)> {
    let norm = normalize_symbol(symbol);
    if let Some(raw) = catalog.get(&norm) {
        return Some((norm, raw.clone()));
    }
    if let Some(stripped) = norm.strip_prefix("1000").filter(|s| !s.is_empty()) {
        if let Some(raw) = catalog.get(stripped) {
            return Some((stripped.to_string(), raw.clone()));
        }
    }
    None
}

/// Collect the normalized symbols that need spot 20-day kline data for each exchange.
/// `"binance"` receives the union across all FR accounts because Binance spot is the global reference leg.
pub fn collect_target_symbols(
    open_accounts: &[FrOpenAccountData],
    account_positions: &BTreeMap<String, AccountPositionData>,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut by_exchange: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut all_symbols: BTreeSet<String> = BTreeSet::new();

    for acc in open_accounts {
        let ex_set = by_exchange.entry(acc.spec.exchange.clone()).or_default();
        if acc.redis_ok {
            for sym in acc.fwd.iter().chain(acc.bwd.iter()) {
                let norm = normalize_symbol(sym);
                if !norm.is_empty() {
                    ex_set.insert(norm.clone());
                    all_symbols.insert(norm);
                }
            }
        }
        if let Some(pos) = account_positions
            .get(&acc.spec.slug)
            .filter(|p| p.snapshot_ok)
        {
            for (pos_sym, p) in &pos.positions {
                if p.position_usdt < POSITION_REMOVAL_THRESHOLD_USDT
                    || is_ignored_position_only_symbol(pos_sym)
                {
                    continue;
                }
                let norm = normalize_symbol(pos_sym);
                if !norm.is_empty() {
                    ex_set.insert(norm.clone());
                    all_symbols.insert(norm);
                }
            }
        }
    }

    by_exchange
        .entry("binance".to_string())
        .or_default()
        .extend(all_symbols);
    by_exchange
}

/// Refresh spot 20-day UTC0-truncated average daily quote volumes across all 5 exchanges.
/// Within the same UTC day (`cutoff_utc0_ms`), already-cached symbol averages in `previous` are
/// reused unless `force_refresh` is true.
pub async fn fetch_all_spot_volumes(
    client: &Client,
    targets: &BTreeMap<String, BTreeSet<String>>,
    previous: Option<&VenueTickerBook>,
    force_refresh: bool,
) -> VenueTickerBook {
    let now_ms = Utc::now().timestamp_millis();
    let cutoff_utc0_ms = utc_day_start_ms(now_ms);
    let reuse_prev = !force_refresh && previous.is_some_and(|p| p.cutoff_utc0_ms == cutoff_utc0_ms);

    let futs = ALL_EXCHANGES.into_iter().map(|exchange| async move {
        let syms = targets.get(exchange);
        let prev_vols = reuse_prev
            .then(|| previous.and_then(|p| p.volumes.get(&spot_venue_key(exchange))))
            .flatten();
        let res =
            fetch_exchange_spot_volumes(client, exchange, syms, prev_vols, cutoff_utc0_ms).await;
        (exchange, res)
    });
    let results = join_all(futs).await;

    let mut book = VenueTickerBook {
        cutoff_utc0_ms,
        updated_ms: now_ms,
        ..VenueTickerBook::default()
    };
    for (exchange, res) in results {
        let venue = spot_venue_key(exchange);
        match res {
            Ok(outcome) => {
                let symbol_count = outcome.catalog.len();
                let fetched_kline_count = outcome.volumes.len();
                let failed_kline_count = outcome.failed_symbols.len();
                let error = if failed_kline_count > 0 {
                    let preview = outcome
                        .failed_symbols
                        .iter()
                        .take(4)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ");
                    Some(format!(
                        "{failed_kline_count} 个币种日K拉取失败（{preview}{}）",
                        if failed_kline_count > 4 { " 等" } else { "" }
                    ))
                } else {
                    None
                };
                book.catalogs.insert(venue.clone(), outcome.catalog);
                book.volumes.insert(venue.clone(), outcome.volumes);
                book.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: "spot".into(),
                        ok: true,
                        fetched_ms: now_ms,
                        symbol_count,
                        fetched_kline_count,
                        failed_kline_count,
                        error,
                    },
                );
            }
            Err(err) => {
                if let Some(prev) = previous {
                    if let Some(prev_cat) = prev.catalogs.get(&venue) {
                        book.catalogs.insert(venue.clone(), prev_cat.clone());
                    }
                    if prev.cutoff_utc0_ms == cutoff_utc0_ms {
                        if let Some(prev_vol) = prev.volumes.get(&venue) {
                            book.volumes.insert(venue.clone(), prev_vol.clone());
                        }
                    }
                }
                let prev_count = book.catalogs.get(&venue).map_or(0, BTreeMap::len);
                let prev_kline_count = book.volumes.get(&venue).map_or(0, BTreeMap::len);
                book.feeds.insert(
                    venue.clone(),
                    VenueFeedStatus {
                        venue,
                        exchange: exchange.to_string(),
                        market: "spot".into(),
                        ok: false,
                        fetched_ms: now_ms,
                        symbol_count: prev_count,
                        fetched_kline_count: prev_kline_count,
                        failed_kline_count: 0,
                        error: Some(format!("{err:#}")),
                    },
                );
            }
        }
    }
    book
}

struct ExchangeSpotFetchOutcome {
    catalog: BTreeMap<String, String>,
    volumes: BTreeMap<String, AvgDailyVolume>,
    failed_symbols: Vec<String>,
}

async fn fetch_exchange_spot_volumes(
    client: &Client,
    exchange: &str,
    target_symbols: Option<&BTreeSet<String>>,
    cached_volumes: Option<&BTreeMap<String, AvgDailyVolume>>,
    cutoff_utc0_ms: i64,
) -> Result<ExchangeSpotFetchOutcome> {
    let catalog = fetch_spot_catalog(client, exchange).await?;
    let mut volumes = BTreeMap::new();
    let mut to_fetch: Vec<(String, String)> = Vec::new();
    let mut seen_norm: BTreeSet<String> = BTreeSet::new();

    if let Some(symbols) = target_symbols {
        for sym in symbols {
            let Some((matched_norm, raw_sym)) = resolve_spot_catalog_symbol(&catalog, sym) else {
                continue;
            };
            if !seen_norm.insert(matched_norm.clone()) {
                continue;
            }
            if let Some(&cached) = cached_volumes.and_then(|m| m.get(&matched_norm)) {
                volumes.insert(matched_norm, cached);
            } else {
                to_fetch.push((matched_norm, raw_sym));
            }
        }
    }

    let concurrency = match exchange {
        "binance" => 8,
        "gate" | "bybit" => 6,
        _ => 4,
    };
    let pace_ms = match exchange {
        "bitget" | "okex" => 40,
        _ => 0,
    };
    let sem = Arc::new(Semaphore::new(concurrency));
    let fetched = join_all(to_fetch.into_iter().map(|(norm_sym, raw_sym)| {
        let sem = Arc::clone(&sem);
        async move {
            let _permit = sem.acquire_owned().await.ok();
            let res = fetch_spot_20d_avg(client, exchange, &raw_sym, cutoff_utc0_ms).await;
            if pace_ms > 0 {
                tokio::time::sleep(Duration::from_millis(pace_ms)).await;
            }
            (norm_sym, res)
        }
    }))
    .await;

    let mut failed_symbols = Vec::new();
    for (norm_sym, res) in fetched {
        match res {
            Ok(Some(avg)) => {
                volumes.insert(norm_sym, avg);
            }
            Ok(None) => {
                failed_symbols.push(norm_sym);
            }
            Err(err) => {
                log::warn!("FR liquidity spot 1d kline failed exchange={exchange} symbol={norm_sym}: {err:#}");
                failed_symbols.push(norm_sym);
            }
        }
    }

    Ok(ExchangeSpotFetchOutcome {
        catalog,
        volumes,
        failed_symbols,
    })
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

fn parse_i64_val(raw: Option<&Value>) -> Option<i64> {
    match raw? {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

async fn fetch_spot_catalog(client: &Client, exchange: &str) -> Result<BTreeMap<String, String>> {
    match exchange {
        "binance" => {
            let body = get_text(
                client,
                "https://api.binance.com/api/v3/ticker/24hr",
                "Binance spot catalog",
            )
            .await?;
            parse_binance_spot_catalog(&body)
        }
        "gate" => {
            let body = get_text(
                client,
                "https://api.gateio.ws/api/v4/spot/tickers",
                "Gate spot catalog",
            )
            .await?;
            parse_gate_spot_catalog(&body)
        }
        "bitget" => {
            let body =
                get_bitget_text(client, "/api/v2/spot/market/tickers", "Bitget spot catalog")
                    .await?;
            parse_bitget_spot_catalog(&body)
        }
        "bybit" => {
            let body = get_text(
                client,
                "https://api.bybit.com/v5/market/tickers?category=spot",
                "Bybit spot catalog",
            )
            .await?;
            parse_bybit_spot_catalog(&body)
        }
        "okex" => {
            let body = get_text(
                client,
                "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
                "OKX spot catalog",
            )
            .await?;
            parse_okx_spot_catalog(&body)
        }
        other => bail!("unsupported spot exchange: {other}"),
    }
}

fn parse_binance_spot_catalog(body: &str) -> Result<BTreeMap<String, String>> {
    let rows: Vec<Value> = serde_json::from_str(body).context("parse Binance spot catalog JSON")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, sym.to_string());
        }
    }
    ensure!(!out.is_empty(), "Binance spot catalog returned no symbols");
    Ok(out)
}

fn parse_gate_spot_catalog(body: &str) -> Result<BTreeMap<String, String>> {
    let rows: Vec<Value> = serde_json::from_str(body).context("parse Gate spot catalog JSON")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(pair) = row.get("currency_pair").and_then(Value::as_str) else {
            continue;
        };
        let norm = normalize_symbol(pair);
        if !norm.is_empty() {
            out.insert(norm, pair.to_string());
        }
    }
    ensure!(!out.is_empty(), "Gate spot catalog returned no symbols");
    Ok(out)
}

fn parse_bitget_spot_catalog(body: &str) -> Result<BTreeMap<String, String>> {
    let root: Value = serde_json::from_str(body).context("parse Bitget spot catalog JSON")?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "00000" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("Bitget spot catalog API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .context("Bitget spot catalog missing data array")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, sym.to_string());
        }
    }
    ensure!(!out.is_empty(), "Bitget spot catalog returned no symbols");
    Ok(out)
}

fn parse_bybit_spot_catalog(body: &str) -> Result<BTreeMap<String, String>> {
    let root: Value = serde_json::from_str(body).context("parse Bybit spot catalog JSON")?;
    let ret_code = root.get("retCode").and_then(Value::as_i64).unwrap_or(-1);
    if ret_code != 0 {
        let msg = root.get("retMsg").and_then(Value::as_str).unwrap_or("");
        bail!("Bybit spot catalog API retCode={ret_code} retMsg={msg}");
    }
    let rows = root
        .pointer("/result/list")
        .and_then(Value::as_array)
        .context("Bybit spot catalog missing result.list")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(sym) = row.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let norm = normalize_symbol(sym);
        if !norm.is_empty() {
            out.insert(norm, sym.to_string());
        }
    }
    ensure!(!out.is_empty(), "Bybit spot catalog returned no symbols");
    Ok(out)
}

fn parse_okx_spot_catalog(body: &str) -> Result<BTreeMap<String, String>> {
    let root: Value = serde_json::from_str(body).context("parse OKX spot catalog JSON")?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "0" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("OKX spot catalog API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .context("OKX spot catalog missing data array")?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(inst_id) = row.get("instId").and_then(Value::as_str) else {
            continue;
        };
        if !inst_id.ends_with("-USDT") {
            continue;
        }
        let norm = normalize_symbol(inst_id);
        if !norm.is_empty() {
            out.insert(norm, inst_id.to_string());
        }
    }
    ensure!(!out.is_empty(), "OKX spot catalog returned no USDT symbols");
    Ok(out)
}

async fn fetch_spot_20d_avg(
    client: &Client,
    exchange: &str,
    raw_symbol: &str,
    cutoff_utc0_ms: i64,
) -> Result<Option<AvgDailyVolume>> {
    let candles = match exchange {
        "binance" => {
            let url = format!(
                "https://api.binance.com/api/v3/klines?symbol={raw_symbol}&interval=1d&limit={KLINE_FETCH_LIMIT}"
            );
            let body = get_text(client, &url, "Binance spot 1d klines").await?;
            parse_binance_spot_klines(&body)?
        }
        "gate" => {
            let url = format!(
                "https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={raw_symbol}&interval=1d&limit={KLINE_FETCH_LIMIT}"
            );
            let body = get_text(client, &url, "Gate spot 1d candlesticks").await?;
            parse_gate_spot_klines(&body)?
        }
        "bitget" => {
            let path = format!(
                "/api/v2/spot/market/candles?symbol={raw_symbol}&granularity=1Dutc&limit={KLINE_FETCH_LIMIT}"
            );
            let body = get_bitget_text(client, &path, "Bitget spot 1Dutc candles").await?;
            parse_bitget_spot_klines(&body)?
        }
        "bybit" => {
            let url = format!(
                "https://api.bybit.com/v5/market/kline?category=spot&symbol={raw_symbol}&interval=D&limit={KLINE_FETCH_LIMIT}"
            );
            let body = get_text(client, &url, "Bybit spot 1D kline").await?;
            parse_bybit_spot_klines(&body)?
        }
        "okex" => {
            let url = format!(
                "https://www.okx.com/api/v5/market/candles?instId={raw_symbol}&bar=1Dutc&limit={KLINE_FETCH_LIMIT}"
            );
            let body = get_text(client, &url, "OKX spot 1Dutc candles").await?;
            parse_okx_spot_klines(&body)?
        }
        other => bail!("unsupported spot kline exchange: {other}"),
    };
    Ok(average_closed_utc_days(&candles, cutoff_utc0_ms))
}

fn parse_binance_spot_klines(body: &str) -> Result<Vec<(i64, f64)>> {
    let rows: Vec<Vec<Value>> =
        serde_json::from_str(body).context("parse Binance spot klines JSON")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(open_ms) = parse_i64_val(row.first()) else {
            continue;
        };
        let Some(quote_vol) = parse_nonneg_f64(row.get(7)) else {
            continue;
        };
        out.push((open_ms, quote_vol));
    }
    Ok(out)
}

fn parse_gate_spot_klines(body: &str) -> Result<Vec<(i64, f64)>> {
    let rows: Vec<Vec<Value>> =
        serde_json::from_str(body).context("parse Gate spot candlesticks JSON")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(open_sec) = parse_i64_val(row.first()) else {
            continue;
        };
        let Some(quote_vol) = parse_nonneg_f64(row.get(1)) else {
            continue;
        };
        out.push((open_sec * 1_000, quote_vol));
    }
    Ok(out)
}

fn parse_bitget_spot_klines(body: &str) -> Result<Vec<(i64, f64)>> {
    let root: Value = serde_json::from_str(body).context("parse Bitget spot candles JSON")?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "00000" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("Bitget spot candles API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .context("Bitget spot candles missing data array")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(arr) = row.as_array() else {
            continue;
        };
        let Some(open_ms) = parse_i64_val(arr.first()) else {
            continue;
        };
        let quote_vol = parse_nonneg_f64(arr.get(7)).or_else(|| parse_nonneg_f64(arr.get(6)));
        let Some(quote_vol) = quote_vol else {
            continue;
        };
        out.push((open_ms, quote_vol));
    }
    Ok(out)
}

fn parse_bybit_spot_klines(body: &str) -> Result<Vec<(i64, f64)>> {
    let root: Value = serde_json::from_str(body).context("parse Bybit spot kline JSON")?;
    let ret_code = root.get("retCode").and_then(Value::as_i64).unwrap_or(-1);
    if ret_code != 0 {
        let msg = root.get("retMsg").and_then(Value::as_str).unwrap_or("");
        bail!("Bybit spot kline API retCode={ret_code} retMsg={msg}");
    }
    let rows = root
        .pointer("/result/list")
        .and_then(Value::as_array)
        .context("Bybit spot kline missing result.list")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(arr) = row.as_array() else {
            continue;
        };
        let Some(open_ms) = parse_i64_val(arr.first()) else {
            continue;
        };
        let Some(turnover) = parse_nonneg_f64(arr.get(6)) else {
            continue;
        };
        out.push((open_ms, turnover));
    }
    Ok(out)
}

fn parse_okx_spot_klines(body: &str) -> Result<Vec<(i64, f64)>> {
    let root: Value = serde_json::from_str(body).context("parse OKX spot candles JSON")?;
    let code = root.get("code").and_then(Value::as_str).unwrap_or("");
    if code != "0" {
        let msg = root.get("msg").and_then(Value::as_str).unwrap_or("");
        bail!("OKX spot candles API code={code} msg={msg}");
    }
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .context("OKX spot candles missing data array")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(arr) = row.as_array() else {
            continue;
        };
        let Some(open_ms) = parse_i64_val(arr.first()) else {
            continue;
        };
        let quote_vol = parse_nonneg_f64(arr.get(7)).or_else(|| parse_nonneg_f64(arr.get(6)));
        let Some(quote_vol) = quote_vol else {
            continue;
        };
        out.push((open_ms, quote_vol));
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct SymbolPosition {
    pub spot_usdt: f64,
    pub futures_usdt: f64,
    /// Single-leg notional `max(|spot_usdt|, |futures_usdt|)`.
    pub position_usdt: f64,
}

#[derive(Debug, Clone, Default)]
pub struct AccountPositionData {
    pub snapshot_ok: bool,
    pub snapshot_ms: Option<i64>,
    pub snapshot_error: Option<String>,
    /// Normalized symbol (`<ASSET>USDT`) -> live position notional from Viz `pre_trade_exposure`.
    pub positions: BTreeMap<String, SymbolPosition>,
}

/// Parse live per-symbol positions from a Viz `/snapshot` JSON payload (`pre_trade_exposure`).
pub fn parse_exposure_positions(
    snapshot: &Value,
) -> Result<(i64, BTreeMap<String, SymbolPosition>)> {
    let entries = snapshot
        .get("entries")
        .and_then(Value::as_array)
        .context("Viz snapshot entries missing")?;
    let exposure = entries
        .iter()
        .find(|entry| entry.get("channel").and_then(Value::as_str) == Some("pre_trade_exposure"))
        .context("pre_trade_exposure missing")?;
    let entry = exposure
        .get("entry")
        .context("pre_trade_exposure entry missing")?;
    let snapshot_ms = entry
        .get("ts_ms")
        .and_then(Value::as_i64)
        .context("pre_trade_exposure ts_ms missing")?;
    let rows = entry
        .get("rows")
        .and_then(Value::as_array)
        .context("pre_trade_exposure rows missing")?;
    let mut positions = BTreeMap::new();
    for row in rows {
        if row.get("is_total").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let Some(raw_asset) = row.get("asset").and_then(Value::as_str) else {
            continue;
        };
        let asset = normalize_symbol(raw_asset);
        if asset.is_empty() || asset == "TOTAL" {
            continue;
        }
        let Some(open_usdt) = row.get("open_usdt").and_then(Value::as_f64) else {
            continue;
        };
        let Some(hedge_usdt) = row.get("hedge_usdt").and_then(Value::as_f64) else {
            continue;
        };
        if !open_usdt.is_finite() || !hedge_usdt.is_finite() {
            continue;
        }
        let position_usdt = open_usdt.abs().max(hedge_usdt.abs());
        if position_usdt < POSITION_REMOVAL_THRESHOLD_USDT {
            continue;
        }
        positions.insert(
            format!("{asset}USDT"),
            SymbolPosition {
                spot_usdt: open_usdt,
                futures_usdt: hedge_usdt,
                position_usdt,
            },
        );
    }
    Ok((snapshot_ms, positions))
}

/// Concurrently fetch live Viz `pre_trade_exposure` positions for every active FR account.
pub async fn load_fr_positions(
    accounts: &[AccountSpec],
    snapshots: &SnapshotClient,
) -> BTreeMap<String, AccountPositionData> {
    let fr_specs: Vec<AccountSpec> = accounts
        .iter()
        .filter(|a| a.kind == "funding_rate")
        .cloned()
        .collect();
    let results = join_all(fr_specs.into_iter().map(|spec| async move {
        let data = match snapshots.fetch(&spec.slug, POSITION_SNAPSHOT_TIMEOUT).await {
            Ok(snapshot) => match parse_exposure_positions(&snapshot) {
                Ok((snapshot_ms, positions)) => AccountPositionData {
                    snapshot_ok: true,
                    snapshot_ms: Some(snapshot_ms),
                    snapshot_error: None,
                    positions,
                },
                Err(err) => AccountPositionData {
                    snapshot_ok: false,
                    snapshot_ms: None,
                    snapshot_error: Some(format!("{err:#}")),
                    positions: BTreeMap::new(),
                },
            },
            Err(err) => AccountPositionData {
                snapshot_ok: false,
                snapshot_ms: None,
                snapshot_error: Some(format!("{err:#}")),
                positions: BTreeMap::new(),
            },
        };
        (spec.slug, data)
    }))
    .await;
    results.into_iter().collect()
}

fn match_position_key(
    positions: &BTreeMap<String, SymbolPosition>,
    symbol: &str,
) -> Option<(String, SymbolPosition)> {
    let norm = normalize_symbol(symbol);
    if let Some(&pos) = positions.get(&norm) {
        return Some((norm, pos));
    }
    if let Some(stripped) = norm.strip_prefix("1000") {
        if !stripped.is_empty() {
            if let Some(&pos) = positions.get(stripped) {
                return Some((stripped.to_string(), pos));
            }
        }
    } else {
        let prefixed = format!("1000{norm}");
        if let Some(&pos) = positions.get(&prefixed) {
            return Some((prefixed, pos));
        }
    }
    None
}

fn is_ignored_position_only_symbol(symbol: &str) -> bool {
    let base = symbol.strip_suffix("USDT").unwrap_or(symbol);
    IGNORED_POSITION_ONLY_ASSETS.contains(&base)
}

#[derive(Debug, Clone, Serialize)]
pub struct OpenAccountRef {
    pub slug: String,
    pub alias: String,
    pub fwd: bool,
    pub bwd: bool,
    pub position_usdt: f64,
    pub spot_usdt: f64,
    pub futures_usdt: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FrAccountLiquiditySummary {
    pub slug: String,
    pub alias: String,
    pub exchange: String,
    pub redis_ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redis_error: Option<String>,
    pub snapshot_ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_error: Option<String>,
    pub fwd_count: usize,
    pub bwd_count: usize,
    pub open_count: usize,
    pub breach_count: usize,
    pub unavailable_count: usize,
    pub position_symbol_count: usize,
    pub breach_position_symbol_count: usize,
    pub total_position_usdt: f64,
    pub closeout_usdt: f64,
    pub closeout_two_leg_usdt: f64,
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
    pub avg_daily_volume_usdt: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample_days: Option<usize>,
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
            avg_daily_volume_usdt: None,
            sample_days: None,
            ratio: None,
            matched_symbol: None,
        },
        VenueLookup::Missing => LegEval {
            status: if enabled { "missing" } else { "disabled" }.into(),
            threshold_usdt,
            avg_daily_volume_usdt: None,
            sample_days: None,
            ratio: enabled.then_some(0.0),
            matched_symbol: None,
        },
        VenueLookup::Found {
            avg_daily_volume_usdt,
            sample_days,
            matched_symbol,
        } => {
            if !enabled {
                LegEval {
                    status: "disabled".into(),
                    threshold_usdt,
                    avg_daily_volume_usdt: Some(avg_daily_volume_usdt),
                    sample_days: Some(sample_days),
                    ratio: None,
                    matched_symbol,
                }
            } else {
                let ratio = avg_daily_volume_usdt / threshold_usdt;
                let status = if avg_daily_volume_usdt >= threshold_usdt {
                    "ok"
                } else {
                    "below"
                };
                LegEval {
                    status: status.into(),
                    threshold_usdt,
                    avg_daily_volume_usdt: Some(avg_daily_volume_usdt),
                    sample_days: Some(sample_days),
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
    pub in_open: bool,
    pub has_fwd: bool,
    pub has_bwd: bool,
    pub position_usdt: f64,
    pub two_leg_position_usdt: f64,
    pub accounts: Vec<OpenAccountRef>,
    pub binance_spot: LegEval,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_spot: Option<LegEval>,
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
    pub binance_spot_breaches: usize,
    pub total_position_usdt: f64,
    pub closeout_usdt: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct LiquiditySummary {
    pub total_pairs: usize,
    pub non_compliant_pairs: usize,
    pub compliant_pairs: usize,
    pub unavailable_pairs: usize,
    pub exchange_spot_breaches: usize,
    pub binance_spot_breaches: usize,
    pub affected_accounts: usize,
    pub total_accounts: usize,
    pub redis_failed_accounts: usize,
    pub snapshot_ok_accounts: usize,
    pub snapshot_failed_accounts: usize,
    pub total_position_usdt: f64,
    pub closeout_usdt: f64,
    pub closeout_two_leg_usdt: f64,
    pub total_position_symbols: usize,
    pub closeout_position_symbols: usize,
    pub healthy_feeds: usize,
    pub total_feeds: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiquidityReport {
    pub ok: bool,
    pub as_of_ms: i64,
    pub lookback_days: usize,
    pub cutoff_utc0_ms: i64,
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
            format_compact_usdt(leg.avg_daily_volume_usdt.unwrap_or(0.0)),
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

#[cfg(test)]
pub fn evaluate(
    open_accounts: &[FrOpenAccountData],
    tickers: &VenueTickerBook,
    thresholds: &LiquidityThresholds,
    nav_accounts_current: bool,
    now_ms: i64,
) -> LiquidityReport {
    evaluate_with_positions(
        open_accounts,
        &BTreeMap::new(),
        tickers,
        thresholds,
        nav_accounts_current,
        now_ms,
    )
}

pub fn evaluate_with_positions(
    open_accounts: &[FrOpenAccountData],
    account_positions: &BTreeMap<String, AccountPositionData>,
    tickers: &VenueTickerBook,
    thresholds: &LiquidityThresholds,
    nav_accounts_current: bool,
    now_ms: i64,
) -> LiquidityReport {
    // Group open + held symbols by (exchange, symbol).
    let mut grouped: BTreeMap<(String, String), Vec<OpenAccountRef>> = BTreeMap::new();
    let mut ex_accounts: BTreeMap<String, usize> = BTreeMap::new();
    let mut account_stats: BTreeMap<String, FrAccountLiquiditySummary> = BTreeMap::new();
    let mut snapshot_ok_accounts = 0usize;
    let mut snapshot_failed_accounts = 0usize;

    for acc in open_accounts {
        *ex_accounts.entry(acc.spec.exchange.clone()).or_insert(0) += 1;
        let union: BTreeSet<&String> = acc.fwd.union(&acc.bwd).collect();
        let pos_data = account_positions.get(&acc.spec.slug);
        let snapshot_ok = pos_data.is_some_and(|p| p.snapshot_ok);
        if snapshot_ok {
            snapshot_ok_accounts += 1;
        } else if pos_data.is_some() {
            snapshot_failed_accounts += 1;
        }
        account_stats.insert(
            acc.spec.slug.clone(),
            FrAccountLiquiditySummary {
                slug: acc.spec.slug.clone(),
                alias: acc.spec.alias.clone(),
                exchange: acc.spec.exchange.clone(),
                redis_ok: acc.redis_ok,
                redis_error: acc.redis_error.clone(),
                snapshot_ok,
                snapshot_ms: pos_data.and_then(|p| p.snapshot_ms),
                snapshot_error: pos_data.and_then(|p| p.snapshot_error.clone()),
                fwd_count: acc.fwd.len(),
                bwd_count: acc.bwd.len(),
                open_count: union.len(),
                breach_count: 0,
                unavailable_count: 0,
                position_symbol_count: 0,
                breach_position_symbol_count: 0,
                total_position_usdt: 0.0,
                closeout_usdt: 0.0,
                closeout_two_leg_usdt: 0.0,
            },
        );

        let mut consumed_pos_keys: BTreeSet<String> = BTreeSet::new();
        if acc.redis_ok {
            for sym in union {
                let matched_pos = pos_data
                    .filter(|p| p.snapshot_ok)
                    .and_then(|p| match_position_key(&p.positions, sym));
                let pos = if let Some((pos_key, pos)) = matched_pos {
                    consumed_pos_keys.insert(pos_key);
                    pos
                } else {
                    SymbolPosition::default()
                };
                if pos.position_usdt >= POSITION_REMOVAL_THRESHOLD_USDT {
                    if let Some(stat) = account_stats.get_mut(&acc.spec.slug) {
                        stat.position_symbol_count += 1;
                        stat.total_position_usdt += pos.position_usdt;
                    }
                }
                let entry = grouped
                    .entry((acc.spec.exchange.clone(), sym.clone()))
                    .or_default();
                entry.push(OpenAccountRef {
                    slug: acc.spec.slug.clone(),
                    alias: acc.spec.alias.clone(),
                    fwd: acc.fwd.contains(sym),
                    bwd: acc.bwd.contains(sym),
                    position_usdt: pos.position_usdt,
                    spot_usdt: pos.spot_usdt,
                    futures_usdt: pos.futures_usdt,
                });
            }
        }

        // Also include held positions that are no longer in fwd/bwd_trade_symbols so closeout
        // estimates reflect the account's actual remaining exposure.
        if let Some(p) = pos_data.filter(|p| p.snapshot_ok) {
            for (pos_sym, pos) in &p.positions {
                if consumed_pos_keys.contains(pos_sym)
                    || pos.position_usdt < POSITION_REMOVAL_THRESHOLD_USDT
                    || is_ignored_position_only_symbol(pos_sym)
                {
                    continue;
                }
                if let Some(stat) = account_stats.get_mut(&acc.spec.slug) {
                    stat.position_symbol_count += 1;
                    stat.total_position_usdt += pos.position_usdt;
                }
                let entry = grouped
                    .entry((acc.spec.exchange.clone(), pos_sym.clone()))
                    .or_default();
                entry.push(OpenAccountRef {
                    slug: acc.spec.slug.clone(),
                    alias: acc.spec.alias.clone(),
                    fwd: false,
                    bwd: false,
                    position_usdt: pos.position_usdt,
                    spot_usdt: pos.spot_usdt,
                    futures_usdt: pos.futures_usdt,
                });
            }
        }
    }

    let mut summary = LiquiditySummary {
        total_accounts: open_accounts.len(),
        redis_failed_accounts: open_accounts.iter().filter(|a| !a.redis_ok).count(),
        snapshot_ok_accounts,
        snapshot_failed_accounts,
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
        let in_open = has_fwd || has_bwd;
        let position_usdt: f64 = accounts.iter().map(|a| a.position_usdt).sum();
        let two_leg_position_usdt: f64 = accounts
            .iter()
            .map(|a| a.spot_usdt.abs() + a.futures_usdt.abs())
            .sum();

        let bn_spot = evaluate_leg(
            tickers.lookup_spot("binance", &symbol),
            thresholds.binance_spot_min_usdt,
        );
        let ex_spot = if exchange == "binance" {
            None
        } else {
            let ex_th = thresholds.exchange_threshold(&exchange);
            Some(evaluate_leg(
                tickers.lookup_spot(&exchange, &symbol),
                ex_th.spot_min_usdt,
            ))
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
        inspect_leg("binance_spot", "币安现货", &bn_spot);

        let compliant = breach_legs.is_empty() && !has_unavailable;
        let ex_entry = ex_summaries
            .entry(exchange.clone())
            .or_insert_with(|| ExchangeSummary {
                exchange: exchange.clone(),
                ..ExchangeSummary::default()
            });

        if position_usdt >= POSITION_REMOVAL_THRESHOLD_USDT {
            summary.total_position_usdt += position_usdt;
            summary.total_position_symbols += 1;
            ex_entry.total_position_usdt += position_usdt;
        }

        if in_open {
            ex_entry.total_pairs += 1;
            summary.total_pairs += 1;
        }

        if !breach_legs.is_empty() {
            if in_open {
                summary.non_compliant_pairs += 1;
                ex_entry.non_compliant_pairs += 1;
                if ex_spot.as_ref().is_some_and(is_breach) {
                    summary.exchange_spot_breaches += 1;
                    ex_entry.exchange_spot_breaches += 1;
                }
                if is_breach(&bn_spot) {
                    summary.binance_spot_breaches += 1;
                    ex_entry.binance_spot_breaches += 1;
                }
            }
            if position_usdt >= POSITION_REMOVAL_THRESHOLD_USDT {
                summary.closeout_usdt += position_usdt;
                summary.closeout_two_leg_usdt += two_leg_position_usdt;
                summary.closeout_position_symbols += 1;
                ex_entry.closeout_usdt += position_usdt;
            }
            for acc in &accounts {
                if let Some(stat) = account_stats.get_mut(&acc.slug) {
                    if acc.fwd || acc.bwd {
                        stat.breach_count += 1;
                    }
                    if acc.position_usdt >= POSITION_REMOVAL_THRESHOLD_USDT {
                        stat.breach_position_symbol_count += 1;
                        stat.closeout_usdt += acc.position_usdt;
                        stat.closeout_two_leg_usdt += acc.spot_usdt.abs() + acc.futures_usdt.abs();
                    }
                }
            }
        } else if has_unavailable {
            if in_open {
                summary.unavailable_pairs += 1;
                ex_entry.unavailable_pairs += 1;
                for acc in &accounts {
                    if acc.fwd || acc.bwd {
                        if let Some(stat) = account_stats.get_mut(&acc.slug) {
                            stat.unavailable_count += 1;
                        }
                    }
                }
            }
        } else if in_open {
            summary.compliant_pairs += 1;
        }

        rows.push(PairLiquidityRow {
            exchange,
            symbol,
            in_open,
            has_fwd,
            has_bwd,
            position_usdt,
            two_leg_position_usdt,
            accounts,
            binance_spot: bn_spot,
            exchange_spot: ex_spot,
            compliant,
            has_unavailable,
            worst_ratio,
            breach_legs,
            breach_reasons,
        });
    }

    summary.affected_accounts = account_stats
        .values()
        .filter(|a| a.breach_count > 0 || a.breach_position_symbol_count > 0)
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
    feeds.sort_by(|a, b| a.exchange.cmp(&b.exchange));

    let mut exchanges: Vec<ExchangeSummary> = ex_summaries.into_values().collect();
    exchanges.sort_by(|a, b| {
        b.non_compliant_pairs
            .cmp(&a.non_compliant_pairs)
            .then_with(|| a.exchange.cmp(&b.exchange))
    });

    let accounts: Vec<FrAccountLiquiditySummary> = account_stats.into_values().collect();
    let cutoff_utc0_ms = if tickers.cutoff_utc0_ms > 0 {
        tickers.cutoff_utc0_ms
    } else {
        utc_day_start_ms(now_ms)
    };

    LiquidityReport {
        ok: true,
        as_of_ms: now_ms,
        lookback_days: LOOKBACK_DAYS,
        cutoff_utc0_ms,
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

    fn avg20(v: f64) -> AvgDailyVolume {
        AvgDailyVolume {
            avg_usdt: v,
            days: LOOKBACK_DAYS,
        }
    }

    #[test]
    fn utc0_truncation_excludes_in_progress_day_and_older_than_20_days() {
        let cutoff = 1_765_065_600_000i64; // exact UTC 00:00:00
        assert_eq!(utc_day_start_ms(cutoff + 3_600_000), cutoff);
        let mut candles = Vec::new();
        // 1 candle too old (day -21)
        candles.push((cutoff - 21 * DAY_MS, 9_999_999.0));
        // 20 closed UTC days [cutoff - 20d, cutoff): 100k..2_000k (avg = 1_050_000)
        for d in 1..=20 {
            candles.push((cutoff - d * DAY_MS, (d as f64) * 100_000.0));
        }
        // Today's unclosed candle at cutoff -> must be excluded
        candles.push((cutoff, 1.0));
        let avg = average_closed_utc_days(&candles, cutoff).unwrap();
        assert_eq!(avg.days, 20);
        assert!((avg.avg_usdt - 1_050_000.0).abs() < 1e-6);

        // Newly listed coin with only 5 closed days + today
        let short = vec![
            (cutoff - 5 * DAY_MS, 200_000.0),
            (cutoff - 4 * DAY_MS, 300_000.0),
            (cutoff - 3 * DAY_MS, 400_000.0),
            (cutoff - 2 * DAY_MS, 500_000.0),
            (cutoff - DAY_MS, 600_000.0),
            (cutoff, 50_000.0),
        ];
        let avg_short = average_closed_utc_days(&short, cutoff).unwrap();
        assert_eq!(avg_short.days, 5);
        assert!((avg_short.avg_usdt - 400_000.0).abs() < 1e-6);
    }

    #[test]
    fn parses_all_five_exchange_spot_1d_kline_payloads() {
        let bn = parse_binance_spot_klines(
            r#"[[1765065600000,"1","2","1","2","100",1765151999999,"420000.5",10,"50","210000","0"]]"#,
        )
        .unwrap();
        assert_eq!(bn.len(), 1);
        assert_eq!(bn[0].0, 1765065600000);
        assert!((bn[0].1 - 420_000.5).abs() < 1e-3);

        let gt =
            parse_gate_spot_klines(r#"[["1765065600","123456.78","2","2","1","1","500","true"]]"#)
                .unwrap();
        assert_eq!(gt[0].0, 1765065600000);
        assert!((gt[0].1 - 123_456.78).abs() < 1e-3);

        let bg = parse_bitget_spot_klines(
            r#"{"code":"00000","msg":"success","data":[["1765065600000","1","2","1","2","100","987654.3","987654.3"]]}"#,
        )
        .unwrap();
        assert_eq!(bg[0].0, 1765065600000);
        assert!((bg[0].1 - 987_654.3).abs() < 1e-2);

        let bb = parse_bybit_spot_klines(
            r#"{"retCode":0,"retMsg":"OK","result":{"list":[["1765065600000","1","2","1","2","100","550000.25"]]}}"#,
        )
        .unwrap();
        assert_eq!(bb[0].0, 1765065600000);
        assert!((bb[0].1 - 550_000.25).abs() < 1e-2);

        let ok = parse_okx_spot_klines(
            r#"{"code":"0","data":[["1765065600000","1","2","1","2","100","777777.5","777777.5","1"]]}"#,
        )
        .unwrap();
        assert_eq!(ok[0].0, 1765065600000);
        assert!((ok[0].1 - 777_777.5).abs() < 1e-2);
    }

    #[test]
    fn lookup_supports_exact_priority_and_1000x_spot_strip_fallback() {
        let mut book = VenueTickerBook::default();
        book.apply_spot_volumes(
            "binance",
            Ok(BTreeMap::from([
                ("PEPEUSDT".into(), avg20(100_000_000.0)),
                ("1000SATSUSDT".into(), avg20(20_000_000.0)),
            ])),
            1_000,
        );
        assert_eq!(
            book.lookup_spot("binance", "1000PEPEUSDT"),
            VenueLookup::Found {
                avg_daily_volume_usdt: 100_000_000.0,
                sample_days: 20,
                matched_symbol: Some("PEPEUSDT".into()),
            }
        );
        assert_eq!(
            book.lookup_spot("binance", "1000SATSUSDT"),
            VenueLookup::Found {
                avg_daily_volume_usdt: 20_000_000.0,
                sample_days: 20,
                matched_symbol: None,
            }
        );
        assert_eq!(
            book.lookup_spot("binance", "UNKNOWNUSDT"),
            VenueLookup::Missing
        );
    }

    #[test]
    fn evaluates_spot_only_breaches_missing_listings_and_unavailable_feeds_distinctly() {
        let mut book = VenueTickerBook::default();
        book.apply_spot_volumes(
            "binance",
            Ok(BTreeMap::from([
                ("BTCUSDT".into(), avg20(5_000_000_000.0)),
                ("ALPINEUSDT".into(), avg20(2_000_000.0)),
            ])),
            1_000,
        );
        book.apply_spot_volumes(
            "gate",
            Ok(BTreeMap::from([
                ("ALPINEUSDT".into(), avg20(12_000.0)),
                ("JELLYJELLYUSDT".into(), avg20(40_000.0)),
            ])),
            1_000,
        );
        book.apply_spot_volumes("bitget", Err(anyhow::anyhow!("timeout")), 1_000);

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
        assert_eq!(report.lookback_days, 20);
        assert_eq!(report.summary.total_pairs, 4);
        assert_eq!(report.summary.non_compliant_pairs, 2);
        assert_eq!(report.summary.unavailable_pairs, 1);
        assert_eq!(report.summary.compliant_pairs, 1);

        // JELLYJELLYUSDT has missing Binance spot (ratio = 0.0) so it sorts first.
        let jelly = &report.rows[0];
        assert_eq!(jelly.symbol, "JELLYJELLYUSDT");
        assert!(!jelly.compliant);
        assert_eq!(jelly.binance_spot.status, "missing");
        assert_eq!(jelly.exchange_spot.as_ref().unwrap().status, "below");

        // ALPINEUSDT breaches Gate spot (12k < 250k), passes Binance spot (2M >= 300k).
        let alpine = &report.rows[1];
        assert_eq!(alpine.symbol, "ALPINEUSDT");
        assert_eq!(alpine.breach_legs, vec!["exchange_spot"]);

        // Bitget BTCUSDT has unavailable bitget spot feed -> NOT misclassified as breach!
        let bg_btc = &report.rows[2];
        assert_eq!(bg_btc.exchange, "bitget");
        assert!(bg_btc.breach_legs.is_empty());
        assert!(bg_btc.has_unavailable);
        assert!(!bg_btc.compliant);

        // Binance BTCUSDT has no duplicate exchange_spot leg and passes.
        let bn_btc = &report.rows[3];
        assert_eq!(bn_btc.exchange, "binance");
        assert!(bn_btc.exchange_spot.is_none());
        assert!(bn_btc.compliant);
    }

    #[test]
    fn defaults_and_validation_use_300k_major_and_250k_small_spot_only() {
        let def = LiquidityThresholds::default();
        assert_eq!(def.binance_spot_min_usdt, 300_000.0);
        assert_eq!(def.exchanges["bybit"].spot_min_usdt, 300_000.0);
        assert_eq!(def.exchanges["okex"].spot_min_usdt, 300_000.0);
        assert_eq!(def.exchanges["gate"].spot_min_usdt, 250_000.0);
        assert_eq!(def.exchanges["bitget"].spot_min_usdt, 250_000.0);

        let req = UpdateThresholdsRequest {
            binance_spot_min_usdt: 400_000.0,
            exchanges: BTreeMap::from([(
                "gate".into(),
                ExchangeThreshold {
                    spot_min_usdt: 200_000.0,
                },
            )]),
        };
        let cfg = req.into_thresholds(123).unwrap();
        assert_eq!(cfg.exchanges.len(), 4);
        assert_eq!(cfg.exchanges["gate"].spot_min_usdt, 200_000.0);
        assert_eq!(cfg.exchanges["bitget"].spot_min_usdt, 250_000.0);
        assert_eq!(cfg.exchanges["bybit"].spot_min_usdt, 300_000.0);
        assert_eq!(cfg.exchanges["okex"].spot_min_usdt, 300_000.0);

        let bad = UpdateThresholdsRequest {
            binance_spot_min_usdt: -1.0,
            exchanges: BTreeMap::new(),
        };
        assert!(bad.into_thresholds(123).is_err());

        let bad_ex = UpdateThresholdsRequest {
            binance_spot_min_usdt: 0.0,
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
            exchanges: BTreeMap::from([(
                "gate".into(),
                ExchangeThreshold {
                    spot_min_usdt: 250_000.0,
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
        book.apply_spot_volumes("binance", Ok(BTreeMap::new()), 1_000);
        book.apply_spot_volumes(
            "gate",
            Ok(BTreeMap::from([(
                "JELLYJELLYUSDT".into(),
                avg20(500_000.0),
            )])),
            1_000,
        );
        let accounts = vec![FrOpenAccountData {
            spec: sample_spec("gate_fr_arb04", "gate"),
            redis_ok: true,
            redis_error: None,
            fwd: BTreeSet::from(["JELLYJELLYUSDT".into()]),
            bwd: BTreeSet::new(),
        }];
        let report = evaluate(&accounts, &book, &loaded, true, 2_000);
        assert_eq!(report.rows.len(), 1);
        assert!(report.rows[0].compliant);
        assert_eq!(report.rows[0].binance_spot.status, "disabled");
        assert_eq!(report.rows[0].exchange_spot.as_ref().unwrap().status, "ok");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parses_positions_and_estimates_per_account_closeout_including_non_open_positions() {
        let snapshot = serde_json::json!({
            "entries": [
                {
                    "channel": "pre_trade_exposure",
                    "entry": {
                        "ts_ms": 1_700_000_000_000i64,
                        "rows": [
                            {"asset": "TOTAL", "is_total": true, "open_usdt": 100_000.0, "hedge_usdt": -100_000.0},
                            {"asset": "BTC", "is_total": false, "open_usdt": 50_000.0, "hedge_usdt": -49_800.0},
                            {"asset": "ALPINE", "is_total": false, "open_usdt": 12_000.0, "hedge_usdt": -12_100.0},
                            {"asset": "USTC", "is_total": false, "open_usdt": 8_500.0, "hedge_usdt": -8_400.0},
                            {"asset": "BNB", "is_total": false, "open_usdt": 500.0, "hedge_usdt": 0.0},
                            {"asset": "DUST", "is_total": false, "open_usdt": 0.4, "hedge_usdt": -0.4}
                        ]
                    }
                }
            ]
        });
        let (ts, positions) = parse_exposure_positions(&snapshot).unwrap();
        assert_eq!(ts, 1_700_000_000_000);
        assert!(!positions.contains_key("DUSTUSDT"));

        let mut book = VenueTickerBook::default();
        book.apply_spot_volumes(
            "binance",
            Ok(BTreeMap::from([
                ("BTCUSDT".into(), avg20(5_000_000_000.0)),
                ("ALPINEUSDT".into(), avg20(200_000.0)),
                ("USTCUSDT".into(), avg20(100_000.0)),
            ])),
            1_000,
        );

        let open_accounts = vec![FrOpenAccountData {
            spec: sample_spec("binance_fr_arb04", "binance"),
            redis_ok: true,
            redis_error: None,
            fwd: BTreeSet::from(["BTCUSDT".into(), "ALPINEUSDT".into()]),
            bwd: BTreeSet::new(),
        }];
        let acc_positions = BTreeMap::from([(
            "binance_fr_arb04".to_string(),
            AccountPositionData {
                snapshot_ok: true,
                snapshot_ms: Some(ts),
                snapshot_error: None,
                positions,
            },
        )]);
        let thresholds = LiquidityThresholds::default(); // Binance spot = 300,000 USDT

        let report = evaluate_with_positions(
            &open_accounts,
            &acc_positions,
            &book,
            &thresholds,
            true,
            2_000,
        );
        assert_eq!(report.summary.total_pairs, 2);
        assert_eq!(report.summary.non_compliant_pairs, 1);
        assert_eq!(report.summary.snapshot_ok_accounts, 1);
        assert!((report.summary.total_position_usdt - 70_600.0).abs() < 1e-6);
        assert!((report.summary.closeout_usdt - 20_600.0).abs() < 1e-6);
        assert!((report.summary.closeout_two_leg_usdt - 41_000.0).abs() < 1e-6);
        let acc = &report.accounts[0];
        assert_eq!(acc.position_symbol_count, 3);
        assert_eq!(acc.breach_position_symbol_count, 2);
        assert!((acc.closeout_usdt - 20_600.0).abs() < 1e-6);
        let ustc_row = report.rows.iter().find(|r| r.symbol == "USTCUSDT").unwrap();
        assert!(!ustc_row.in_open);
    }
}
