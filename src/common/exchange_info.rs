//! Public exchangeInfo / instrument catalogs.
//! Distinguishes listed vs pending-delist vs already gone, without API keys.

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use signal_common::public_api::bitget_public_api_url;
use std::collections::{BTreeMap, BTreeSet};

use crate::common::delist_risk::{normalize_symbol, RiskQueryResponse};
use crate::common::delist_schedule::{fetch_bybit_instruments, BybitInstrument};

const LISTED_STATUS: &[&str] = &["trading", "online", "tradable", "listed", "normal"];

#[derive(Debug, Clone, Default)]
pub struct ListingIndex {
    /// venue -> compact symbol -> row
    books: BTreeMap<String, BTreeMap<String, ListingRow>>,
    unavailable: BTreeSet<String>,
    expires_ms: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ListingSnapshotRow {
    pub exchange: String,
    pub venue: String,
    pub market_type: String,
    pub symbol: String,
    pub normalized_symbol: String,
    pub status: String,
    pub listed: bool,
    pub pending: bool,
}

#[derive(Debug, Clone)]
pub struct ListingRow {
    pub symbol: String,
    pub status: String,
    pub listed: bool,
    pub pending: bool,
}

impl ListingIndex {
    pub fn has_venue(&self, venue: &str) -> bool {
        !self.unavailable.contains(venue)
            && !self
                .expires_ms
                .get(venue)
                .is_some_and(|ms| *ms <= chrono::Utc::now().timestamp_millis())
            && self.books.get(venue).is_some_and(|book| !book.is_empty())
    }

    pub(crate) fn has_delisted_status(&self, venue: &str, normalized_symbol: &str) -> bool {
        self.has_venue(venue)
            && self
                .books
                .get(venue)
                .and_then(|book| book.get(normalized_symbol))
                .is_some_and(|row| row.status.eq_ignore_ascii_case("delisted"))
    }

    pub fn snapshot_rows(&self) -> Vec<ListingSnapshotRow> {
        self.books
            .iter()
            .filter(|(venue, _)| !self.unavailable.contains(*venue))
            .flat_map(|(venue, book)| {
                let (exchange, market_type) = snapshot_scope(venue);
                book.iter()
                    .map(move |(normalized_symbol, row)| ListingSnapshotRow {
                        exchange: exchange.to_string(),
                        venue: venue.clone(),
                        market_type: market_type.to_string(),
                        symbol: row.symbol.clone(),
                        normalized_symbol: normalized_symbol.clone(),
                        status: row.status.clone(),
                        listed: row.listed,
                        pending: row.pending,
                    })
            })
            .collect()
    }

    pub fn listing_for(&self, venue: &str, symbols: &[String], assets: &[String]) -> String {
        if self.unavailable.contains(venue)
            || self
                .expires_ms
                .get(venue)
                .is_some_and(|ms| *ms <= chrono::Utc::now().timestamp_millis())
        {
            return "unknown".to_string();
        }
        let Some(book) = self.books.get(venue) else {
            return "unknown".to_string();
        };
        let scoped_symbols;
        let symbols = if venue == "okex-futures" {
            scoped_symbols = symbols
                .iter()
                .map(|symbol| symbol.strip_suffix("-SWAP").unwrap_or(symbol).to_string())
                .collect::<Vec<_>>();
            scoped_symbols.as_slice()
        } else {
            symbols
        };
        let keys = lookup_keys(symbols, assets);
        if keys.is_empty() {
            return "unknown".to_string();
        }
        let mut any_found = false;
        let mut any_listed = false;
        let mut any_pending = false;
        let mut any_unknown = false;
        for key in keys {
            if let Some(row) = book.get(&key) {
                any_found = true;
                any_unknown |= row.status.starts_with("okx:") && !row.listed && !row.pending;
                if row.listed {
                    any_listed = true;
                }
                if row.pending {
                    any_pending = true;
                }
            }
        }
        if !any_found {
            "delisted".to_string()
        } else if any_pending {
            "pending".to_string()
        } else if any_unknown {
            "unknown".to_string()
        } else if any_listed {
            "listed".to_string()
        } else {
            "delisted".to_string()
        }
    }

    pub fn decorate(&self, resp: &mut RiskQueryResponse) {
        for bucket in resp.exchanges.values_mut() {
            for item in &mut bucket.items {
                item.listing = self.listing_for(&item.venue, &item.symbols, &item.assets);
            }
        }
    }

    fn insert(&mut self, venue: &str, symbol: &str, mut row: ListingRow) {
        let key = if venue == "okex-futures" {
            normalize_symbol(symbol.strip_suffix("-SWAP").unwrap_or(symbol))
        } else {
            normalize_symbol(symbol)
        };
        if key.is_empty() {
            return;
        }
        row.symbol = symbol.to_string();
        self.books
            .entry(venue.to_string())
            .or_default()
            .insert(key, row);
    }

    /// Publish successful venues independently, retaining failed books as unavailable evidence.
    pub fn merge_refresh(&mut self, fresh: Self) {
        for venue in self.books.keys() {
            self.unavailable.insert(venue.clone());
        }
        self.expires_ms.extend(fresh.expires_ms);
        for (venue, book) in fresh.books {
            self.unavailable.remove(&venue);
            self.books.insert(venue, book);
        }
    }

    #[cfg(test)]
    pub(crate) fn insert_test(&mut self, venue: &str, symbol: &str) {
        self.insert(venue, symbol, row("TRADING", false));
    }
}

fn lookup_keys(symbols: &[String], assets: &[String]) -> Vec<String> {
    let mut keys = Vec::new();
    for symbol in symbols {
        let key = normalize_symbol(symbol);
        if !key.is_empty() && !keys.iter().any(|seen| seen == &key) {
            keys.push(key);
        }
    }
    for asset in assets {
        let asset = normalize_symbol(asset);
        if asset.is_empty() {
            continue;
        }
        let as_usdt = format!("{asset}USDT");
        if !keys.iter().any(|seen| seen == &as_usdt) {
            keys.push(as_usdt);
        }
    }
    keys
}

fn row(status: &str, pending: bool) -> ListingRow {
    let listed = is_listed_status(status) && !pending;
    ListingRow {
        symbol: String::new(),
        status: status.to_string(),
        listed,
        pending,
    }
}

fn snapshot_scope(venue: &str) -> (&str, &str) {
    let exchange = venue.split('-').next().unwrap_or(venue);
    let market_type = if venue.ends_with("-coin-futures") {
        "coin_futures"
    } else if venue.ends_with("-futures") {
        "usdt_futures"
    } else {
        "spot"
    };
    (exchange, market_type)
}

fn is_listed_status(status: &str) -> bool {
    let key = status.trim().to_ascii_lowercase();
    LISTED_STATUS.iter().any(|want| key == *want)
}

fn future_ms(raw: Option<i64>, now_ms: i64) -> bool {
    raw.is_some_and(|ms| ms > now_ms)
}

pub async fn fetch_listing_index(client: &Client) -> (ListingIndex, Vec<(String, String)>) {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut index = ListingIndex::default();
    let mut errors = Vec::new();
    for (source, result) in [
        (
            "okex_spot_exchange_info",
            fetch_okx(client, &mut index, "SPOT", now_ms).await,
        ),
        (
            "okex_futures_exchange_info",
            fetch_okx(client, &mut index, "SWAP", now_ms).await,
        ),
        (
            "binance_spot_exchange_info",
            fetch_binance_spot(client, &mut index, now_ms).await,
        ),
        (
            "binance_futures_exchange_info",
            fetch_binance_futures(client, &mut index, now_ms).await,
        ),
        (
            "binance_coin_futures_exchange_info",
            fetch_binance_coin_futures(client, &mut index, now_ms).await,
        ),
        (
            "bitget_spot_exchange_info",
            fetch_bitget_spot(client, &mut index, now_ms).await,
        ),
        (
            "bitget_futures_exchange_info",
            fetch_bitget_futures(client, &mut index, now_ms).await,
        ),
        (
            "bitget_coin_futures_exchange_info",
            fetch_bitget_coin_futures(client, &mut index, now_ms).await,
        ),
        (
            "gate_spot_exchange_info",
            fetch_gate_spot(client, &mut index, now_ms).await,
        ),
        (
            "gate_futures_exchange_info",
            fetch_gate_futures(client, &mut index).await,
        ),
        (
            "gate_coin_futures_exchange_info",
            fetch_gate_coin_futures(client, &mut index).await,
        ),
        (
            "bybit_spot_exchange_info",
            fetch_bybit(client, &mut index, "spot", now_ms).await,
        ),
        (
            "bybit_futures_exchange_info",
            fetch_bybit(client, &mut index, "linear", now_ms).await,
        ),
    ] {
        if let Err(err) = result {
            errors.push((source.to_string(), format!("{err:#}")));
        }
    }
    (index, errors)
}

async fn fetch_okx(
    client: &Client,
    index: &mut ListingIndex,
    inst_type: &str,
    now_ms: i64,
) -> Result<()> {
    let instruments = crate::common::okx_public::fetch_instruments(client, inst_type).await?;
    ingest_okx(instruments, index, inst_type, now_ms)
}

fn ingest_okx(
    instruments: Vec<crate::common::okx_public::Instrument>,
    index: &mut ListingIndex,
    inst_type: &str,
    now_ms: i64,
) -> Result<()> {
    let mut complete = ListingIndex::default();
    for item in instruments {
        if !item.target_market() {
            continue;
        }
        let expiry = item.expiry_ms()?;
        let pending = expiry.is_some_and(|ms| ms > now_ms);
        // Suspension, preopen, test and unknown states are not permanent removal.
        let listed = item.state == "live" && expiry.is_none();
        let expired = expiry.is_some_and(|ms| ms <= now_ms);
        let status = if expired {
            "expired".to_string()
        } else {
            format!("okx:{}", item.state)
        };
        complete.insert(
            if inst_type == "SPOT" {
                "okex-margin"
            } else {
                "okex-futures"
            },
            &item.inst_id,
            ListingRow {
                symbol: String::new(),
                status,
                listed,
                pending,
            },
        );
    }
    index.books.extend(complete.books);
    index.expires_ms.insert(
        if inst_type == "SPOT" {
            "okex-margin"
        } else {
            "okex-futures"
        }
        .into(),
        now_ms.saturating_add(2 * 86_400_000),
    );
    Ok(())
}

async fn fetch_bybit(
    client: &Client,
    index: &mut ListingIndex,
    category: &str,
    now_ms: i64,
) -> Result<()> {
    let items = fetch_bybit_instruments(client, category).await?;
    ingest_bybit_instruments(items, index, category, now_ms);
    let venue = if category == "spot" {
        "bybit-margin"
    } else {
        "bybit-futures"
    };
    if !index.has_venue(venue) {
        bail!("Bybit {category} has no supported instruments");
    }
    Ok(())
}

fn ingest_bybit_instruments(
    items: Vec<BybitInstrument>,
    index: &mut ListingIndex,
    category: &str,
    now_ms: i64,
) {
    let venue = if category == "spot" {
        "bybit-margin"
    } else {
        "bybit-futures"
    };
    for item in items {
        if category == "linear"
            && (item.contract_type.as_deref() != Some("LinearPerpetual")
                || item.quote_coin != "USDT")
        {
            continue;
        }
        let pending = item
            .delivery_time
            .parse::<i64>()
            .ok()
            .is_some_and(|time| time > now_ms);
        index.insert(venue, &item.symbol, row(&item.status, pending));
    }
}

async fn fetch_binance_spot(client: &Client, index: &mut ListingIndex, now_ms: i64) -> Result<()> {
    let body = get_json(
        client,
        "https://api.binance.com/api/v3/exchangeInfo",
        "Binance spot exchangeInfo",
    )
    .await?;
    ingest_binance_symbols(&body, "binance-margin", index, now_ms)?;
    Ok(())
}

async fn fetch_binance_futures(
    client: &Client,
    index: &mut ListingIndex,
    now_ms: i64,
) -> Result<()> {
    let body = get_json(
        client,
        "https://fapi.binance.com/fapi/v1/exchangeInfo",
        "Binance futures exchangeInfo",
    )
    .await?;
    ingest_binance_symbols(&body, "binance-futures", index, now_ms)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceFuturesContract {
    pub symbol: String,
    pub status: String,
    /// Perpetual on a stock, metal, index or other non-crypto asset.
    pub tradfi: bool,
}

/// One complete Binance USD-M status catalog for configuration-time filtering.
/// Keep raw statuses: a future delisting date does not make TRADING inactive.
pub async fn fetch_binance_futures_listing(
    client: &Client,
    exchange_info_url: &str,
) -> Result<Vec<BinanceFuturesContract>> {
    let body = get_json(client, exchange_info_url, "Binance futures exchangeInfo").await?;
    let mut index = ListingIndex::default();
    ingest_binance_symbols(
        &body,
        "binance-futures",
        &mut index,
        chrono::Utc::now().timestamp_millis(),
    )?;
    let rows = index.snapshot_rows();
    if rows.iter().any(|row| row.status.is_empty()) {
        bail!("Binance futures exchangeInfo contains a missing symbol status");
    }
    let tradfi: BTreeSet<_> = body["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["contractType"] == "TRADIFI_PERPETUAL")
        .filter_map(|item| item["symbol"].as_str())
        .map(normalize_symbol)
        .collect();
    Ok(rows
        .into_iter()
        .map(|row| BinanceFuturesContract {
            tradfi: tradfi.contains(&row.normalized_symbol),
            symbol: row.normalized_symbol,
            status: row.status,
        })
        .collect())
}

async fn fetch_binance_coin_futures(
    client: &Client,
    index: &mut ListingIndex,
    now_ms: i64,
) -> Result<()> {
    let body = get_json(
        client,
        "https://dapi.binance.com/dapi/v1/exchangeInfo",
        "Binance coin futures exchangeInfo",
    )
    .await?;
    ingest_binance_symbols(&body, "binance-coin-futures", index, now_ms)?;
    Ok(())
}

fn ingest_binance_symbols(
    body: &Value,
    venue: &str,
    index: &mut ListingIndex,
    now_ms: i64,
) -> Result<()> {
    let symbols = body
        .get("symbols")
        .and_then(Value::as_array)
        .with_context(|| format!("{venue} exchangeInfo is missing symbols"))?;
    if symbols.is_empty() {
        bail!("{venue} exchangeInfo returned an empty symbol catalog");
    }
    let mut inserted = 0usize;
    for item in symbols {
        let symbol = item.get("symbol").and_then(Value::as_str).unwrap_or("");
        if symbol.is_empty() {
            continue;
        }
        let status = item
            .get("status")
            .or_else(|| item.get("contractStatus"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let delivery = item
            .get("deliveryDate")
            .and_then(Value::as_i64)
            .filter(|ms| *ms > now_ms && *ms < now_ms + 400 * 86_400_000);
        let mut listing = row(status, delivery.is_some());
        if venue == "binance-margin" {
            let margin_allowed = item
                .get("isMarginTradingAllowed")
                .and_then(Value::as_bool)
                .with_context(|| {
                    format!("{venue} exchangeInfo symbol={symbol} missing boolean isMarginTradingAllowed")
                })?;
            // Spot can remain TRADING after cross/isolated margin is delisted.
            listing.listed &= margin_allowed;
        }
        index.insert(venue, symbol, listing);
        inserted += 1;
    }
    if inserted == 0 {
        bail!("{venue} exchangeInfo contains no valid symbols");
    }
    Ok(())
}

async fn fetch_bitget_spot(client: &Client, index: &mut ListingIndex, now_ms: i64) -> Result<()> {
    let url = bitget_public_api_url("/api/v2/spot/public/symbols");
    let parsed: BitgetEnvelope<Vec<BitgetSpot>> =
        get_typed(client, &url, "Bitget spot symbols").await?;
    if parsed.data.is_empty() {
        bail!("Bitget spot symbols returned an empty catalog");
    }
    for item in parsed.data {
        let pending = future_ms(parse_ms(item.off_time.as_deref()), now_ms);
        index.insert("bitget-margin", &item.symbol, row(&item.status, pending));
    }
    Ok(())
}

async fn fetch_bitget_futures(
    client: &Client,
    index: &mut ListingIndex,
    now_ms: i64,
) -> Result<()> {
    let url = bitget_public_api_url("/api/v3/market/instruments?category=USDT-FUTURES");
    let parsed: BitgetEnvelope<Vec<BitgetMix>> =
        get_typed(client, &url, "Bitget USDT futures").await?;
    if parsed.data.is_empty() {
        bail!("Bitget USDT futures returned an empty catalog");
    }
    for item in parsed.data {
        let off =
            parse_ms(item.off_time.as_deref()).or_else(|| parse_ms(item.delivery_time.as_deref()));
        let pending = future_ms(off, now_ms);
        index.insert("bitget-futures", &item.symbol, row(&item.status, pending));
    }
    Ok(())
}

async fn fetch_bitget_coin_futures(
    client: &Client,
    index: &mut ListingIndex,
    now_ms: i64,
) -> Result<()> {
    let url = bitget_public_api_url("/api/v3/market/instruments?category=COIN-FUTURES");
    let parsed: BitgetEnvelope<Vec<BitgetMix>> =
        get_typed(client, &url, "Bitget coin futures").await?;
    if parsed.data.is_empty() {
        bail!("Bitget coin futures returned an empty catalog");
    }
    for item in parsed.data {
        let off =
            parse_ms(item.off_time.as_deref()).or_else(|| parse_ms(item.delivery_time.as_deref()));
        let pending = future_ms(off, now_ms);
        index.insert(
            "bitget-coin-futures",
            &item.symbol,
            row(&item.status, pending),
        );
    }
    Ok(())
}

async fn fetch_gate_spot(client: &Client, index: &mut ListingIndex, now_ms: i64) -> Result<()> {
    let body = get_text(
        client,
        "https://api.gateio.ws/api/v4/spot/currency_pairs",
        "Gate spot currency_pairs",
    )
    .await?;
    let pairs: Vec<GateSpot> =
        serde_json::from_str(&body).context("parse Gate spot currency_pairs JSON failed")?;
    if pairs.is_empty() {
        bail!("Gate spot currency_pairs returned an empty catalog");
    }
    let now_sec = now_ms / 1000;
    for pair in pairs {
        let off_ms = pair
            .delisting_time
            .filter(|ts| *ts > now_sec)
            .map(|ts| ts.saturating_mul(1000));
        let pending = off_ms.is_some();
        index.insert("gate-margin", &pair.id, row(&pair.trade_status, pending));
    }
    Ok(())
}

async fn fetch_gate_futures(client: &Client, index: &mut ListingIndex) -> Result<()> {
    let body = get_text(
        client,
        "https://api.gateio.ws/api/v4/futures/usdt/contracts",
        "Gate USDT futures",
    )
    .await?;
    let contracts: Vec<GateFutures> =
        serde_json::from_str(&body).context("parse Gate USDT futures JSON failed")?;
    if contracts.is_empty() {
        bail!("Gate USDT futures returned an empty catalog");
    }
    for contract in contracts {
        index.insert("gate-futures", &contract.name, contract.listing_row());
    }
    Ok(())
}

async fn fetch_gate_coin_futures(client: &Client, index: &mut ListingIndex) -> Result<()> {
    let body = get_text(
        client,
        "https://api.gateio.ws/api/v4/futures/btc/contracts",
        "Gate BTC futures",
    )
    .await?;
    let contracts: Vec<GateFutures> =
        serde_json::from_str(&body).context("parse Gate BTC futures JSON failed")?;
    if contracts.is_empty() {
        bail!("Gate BTC futures returned an empty catalog");
    }
    for contract in contracts {
        index.insert("gate-coin-futures", &contract.name, contract.listing_row());
    }
    Ok(())
}

async fn get_json(client: &Client, url: &str, label: &str) -> Result<Value> {
    let body = get_text(client, url, label).await?;
    serde_json::from_str(&body).with_context(|| format!("parse {label} JSON failed"))
}

async fn get_typed<T: serde::de::DeserializeOwned>(
    client: &Client,
    url: &str,
    label: &str,
) -> Result<BitgetEnvelope<T>> {
    let body = get_text(client, url, label).await?;
    let parsed: BitgetEnvelope<T> =
        serde_json::from_str(&body).with_context(|| format!("parse {label} JSON failed"))?;
    if parsed.code != "00000" {
        bail!("{label} rejected: code={} msg={}", parsed.code, parsed.msg);
    }
    Ok(parsed)
}

async fn get_text(client: &Client, url: &str, label: &str) -> Result<String> {
    let response = client
        .get(url)
        .header("Accept", "application/json")
        .send()
        .await
        .with_context(|| format!("request {label} failed"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .with_context(|| format!("read {label} failed"))?;
    if !status.is_success() {
        bail!(
            "{label} failed: status={status} body={}",
            body.chars().take(300).collect::<String>()
        );
    }
    Ok(body)
}

fn parse_ms(raw: Option<&str>) -> Option<i64> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed == "0" || trimmed == "-1" {
        return None;
    }
    trimmed.parse::<i64>().ok().filter(|ms| *ms > 0)
}

#[derive(Debug, Deserialize)]
struct BitgetEnvelope<T> {
    code: String,
    #[serde(default)]
    msg: String,
    data: T,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BitgetSpot {
    symbol: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    off_time: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BitgetMix {
    symbol: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    off_time: Option<String>,
    #[serde(default)]
    delivery_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GateSpot {
    id: String,
    #[serde(default)]
    trade_status: String,
    #[serde(default)]
    delisting_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct GateFutures {
    name: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    in_delisting: bool,
}

impl GateFutures {
    fn listing_row(&self) -> ListingRow {
        // Gate can keep in_delisting=true after the contract reaches delisted.
        let pending = self.in_delisting && !self.status.eq_ignore_ascii_case("delisted");
        row(&self.status, pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_futures_terminal_status_takes_precedence_over_in_delisting() {
        let contracts: Vec<GateFutures> = serde_json::from_value(serde_json::json!([
            {"name":"CHR_USDT","status":"delisted","in_delisting":true},
            {"name":"PTB_USDT","status":"delisting","in_delisting":true}
        ]))
        .unwrap();
        let venue = "gate-futures";
        let mut index = ListingIndex::default();
        for contract in contracts {
            index.insert(venue, &contract.name, contract.listing_row());
        }
        assert_eq!(
            index.listing_for(venue, &["CHRUSDT".into()], &[]),
            "delisted"
        );
        assert!(index.has_delisted_status(venue, "CHRUSDT"));
        assert_eq!(
            index.listing_for(venue, &["PTBUSDT".into()], &[]),
            "pending"
        );
        assert!(!index.has_delisted_status(venue, "PTBUSDT"));
        assert!(!index.has_delisted_status(venue, "MISSINGUSDT"));
        index.merge_refresh(ListingIndex::default());
        assert!(!index.has_delisted_status(venue, "CHRUSDT"));
    }

    #[test]
    fn okx_catalog_market_mapping_status_and_failed_refresh() {
        let now = chrono::Utc::now().timestamp_millis();
        let mut index = ListingIndex::default();
        let spot = serde_json::json!({"code":"0","data":[
            {"instId":"BTC-USDT","instType":"SPOT","quoteCcy":"USDT","expTime":"","state":"live"},
            {"instId":"BTC-USDC","instType":"SPOT","quoteCcy":"USDC","expTime":"","state":"live"},
            {"instId":"HALT-USDT","instType":"SPOT","quoteCcy":"USDT","expTime":"","state":"suspend"}
        ]});
        ingest_okx(
            crate::common::okx_public::parse_instruments(&spot.to_string(), "SPOT").unwrap(),
            &mut index,
            "SPOT",
            now,
        )
        .unwrap();
        let swap = serde_json::json!({"code":"0","data":[
            {"instId":"BTC-USDT-SWAP","instType":"SWAP","ctType":"linear","settleCcy":"USDT","expTime":"","state":"live"},
            {"instId":"FUTURE-USDT-SWAP","instType":"SWAP","ctType":"linear","settleCcy":"USDT","expTime":(now+3600000).to_string(),"state":"live"},
            {"instId":"OLD-USDT-SWAP","instType":"SWAP","ctType":"linear","settleCcy":"USDT","expTime":(now-1).to_string(),"state":"live"},
            {"instId":"MYSTERY-USDT-SWAP","instType":"SWAP","ctType":"linear","settleCcy":"USDT","expTime":"","state":"new_state"},
            {"instId":"BTC-USD-SWAP","instType":"SWAP","ctType":"inverse","settleCcy":"BTC","expTime":"","state":"live"}
        ]});
        ingest_okx(
            crate::common::okx_public::parse_instruments(&swap.to_string(), "SWAP").unwrap(),
            &mut index,
            "SWAP",
            now,
        )
        .unwrap();
        let lookup =
            |i: &ListingIndex, venue, symbol: &str| i.listing_for(venue, &[symbol.into()], &[]);
        assert_eq!(lookup(&index, "okex-futures", "BTCUSDT"), "listed");
        assert_eq!(lookup(&index, "okex-futures", "BTC-USDT-SWAP"), "listed");
        assert_eq!(lookup(&index, "okex-margin", "BTCUSDT"), "listed");
        assert_eq!(lookup(&index, "okex-margin", "HALTUSDT"), "unknown");
        assert_eq!(lookup(&index, "okex-futures", "MYSTERYUSDT"), "unknown");
        assert_eq!(lookup(&index, "okex-futures", "FUTUREUSDT"), "pending");
        assert_eq!(lookup(&index, "okex-futures", "OLDUSDT"), "delisted");
        assert_eq!(lookup(&index, "okex-futures", "MISSINGUSDT"), "delisted");
        assert!(!index
            .snapshot_rows()
            .iter()
            .any(|r| r.symbol == "BTC-USD-SWAP" || r.symbol == "BTC-USDC"));
        assert!(index
            .snapshot_rows()
            .iter()
            .any(|r| r.symbol == "BTC-USDT-SWAP" && r.normalized_symbol == "BTCUSDT"));
        let mut fresh = ListingIndex::default();
        fresh.insert_test("binance-futures", "BTCUSDT");
        index.merge_refresh(fresh);
        assert_eq!(lookup(&index, "okex-futures", "BTCUSDT"), "unknown");
        assert_eq!(lookup(&index, "binance-futures", "BTCUSDT"), "listed");
        assert!(index.books.contains_key("okex-futures"));
        index.unavailable.clear();
        index.expires_ms.insert("okex-futures".into(), now - 1);
        assert!(!index.has_venue("okex-futures"));
        assert_eq!(lookup(&index, "okex-futures", "MISSINGUSDT"), "unknown");
    }

    #[test]
    fn bybit_catalog_separates_usdt_perpetuals_and_scheduled_delists() {
        let items: Vec<BybitInstrument> = serde_json::from_value(serde_json::json!([
            {"symbol":"BTCUSDT","status":"Trading","quoteCoin":"USDT","contractType":"LinearPerpetual","deliveryTime":"0"},
            {"symbol":"BLASTUSDT","status":"Trading","quoteCoin":"USDT","contractType":"LinearPerpetual","deliveryTime":"2000"},
            {"symbol":"BTC-PERP","status":"Trading","quoteCoin":"USDC","contractType":"LinearPerpetual","deliveryTime":"0"},
            {"symbol":"BTCUSDT-26DEC26","status":"Trading","quoteCoin":"USDT","contractType":"LinearFutures","deliveryTime":"2000"}
        ])).unwrap();
        let mut index = ListingIndex::default();
        ingest_bybit_instruments(items, &mut index, "linear", 1000);
        assert_eq!(
            index.listing_for("bybit-futures", &["BTCUSDT".into()], &[]),
            "listed"
        );
        assert_eq!(
            index.listing_for("bybit-futures", &["BLASTUSDT".into()], &[]),
            "pending"
        );
        assert_eq!(index.snapshot_rows().len(), 2);
        let spot = serde_json::from_value(serde_json::json!([
            {"symbol":"SCORUSDT","status":"Trading"},
            {"symbol":"OLDUSDT","status":"Closed"}
        ]))
        .unwrap();
        ingest_bybit_instruments(spot, &mut index, "spot", 1000);
        assert_eq!(
            index.listing_for("bybit-margin", &["SCORUSDT".into()], &[]),
            "listed"
        );
        assert_eq!(
            index.listing_for("bybit-margin", &["OLDUSDT".into()], &[]),
            "delisted"
        );
    }

    #[test]
    fn missing_symbol_is_delisted() {
        let mut index = ListingIndex::default();
        index.insert("binance-margin", "BTCUSDT", row("TRADING", false));
        assert_eq!(
            index.listing_for("binance-margin", &["SUIBNB".into()], &[]),
            "delisted"
        );
        assert_eq!(
            index.listing_for("binance-margin", &["BTCUSDT".into()], &[]),
            "listed"
        );
        assert_eq!(
            index.listing_for("binance-futures", &["BTCUSDT".into()], &[]),
            "unknown"
        );
    }

    #[test]
    fn asset_looks_up_usdt_pair() {
        let mut index = ListingIndex::default();
        index.insert("binance-futures", "ICXUSDT", row("TRADING", true));
        assert_eq!(
            index.listing_for("binance-futures", &[], &["ICX".into()]),
            "pending"
        );
    }

    #[test]
    fn pair_only_event_does_not_use_other_quotes() {
        let mut index = ListingIndex::default();
        index.insert("binance-margin", "SUIUSDT", row("TRADING", false));
        assert_eq!(
            index.listing_for("binance-margin", &["SUIBNB".into()], &[]),
            "delisted"
        );
    }

    #[test]
    fn halted_catalog_row_is_delisted() {
        let mut index = ListingIndex::default();
        index.insert("binance-margin", "AAAUSDT", row("BREAK", false));
        assert_eq!(
            index.listing_for("binance-margin", &["AAAUSDT".into()], &[]),
            "delisted"
        );
    }

    #[test]
    fn binance_margin_permissions_surface_risk_without_announcements() {
        use crate::common::delist_accounts::{build_account_views, AccountSpec, RedisSite};
        use crate::common::delist_risk::{RiskBook, RiskQuery};
        use std::collections::BTreeSet;

        let body = serde_json::json!({"symbols": [
            {"symbol": "HOTUSDT", "status": "TRADING", "isSpotTradingAllowed": true, "isMarginTradingAllowed": false},
            {"symbol": "THEUSDT", "status": "TRADING", "isSpotTradingAllowed": true, "isMarginTradingAllowed": false},
            {"symbol": "PARTIUSDT", "status": "TRADING", "isMarginTradingAllowed": true},
            {"symbol": "HALTEDUSDT", "status": "BREAK", "isMarginTradingAllowed": true}
        ]});
        let mut index = ListingIndex::default();
        ingest_binance_symbols(&body, "binance-margin", &mut index, 1).unwrap();
        let futures = serde_json::json!({"symbols": [
            {"symbol": "HOTUSDT", "status": "TRADING"},
            {"symbol": "THEUSDT", "status": "TRADING"},
            {"symbol": "PARTIUSDT", "status": "TRADING"}
        ]});
        ingest_binance_symbols(&futures, "binance-futures", &mut index, 1).unwrap();
        for symbol in ["HOTUSDT", "THEUSDT", "HALTEDUSDT"] {
            assert_eq!(
                index.listing_for("binance-margin", &[symbol.into()], &[]),
                "delisted"
            );
        }
        assert_eq!(
            index.listing_for("binance-margin", &["PARTIUSDT".into()], &[]),
            "listed"
        );

        let account = AccountSpec {
            slug: "binance_fr_arb04".into(),
            alias: "test".into(),
            exchange: "binance".into(),
            kind: "funding_rate".into(),
            host: "jp".into(),
            site: RedisSite::Jp,
            config_url: String::new(),
        };
        let symbols: BTreeSet<String> = ["HOTUSDT", "THEUSDT", "PARTIUSDT"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let universes = BTreeMap::from([(account.slug.clone(), Ok(symbols))]);
        let risk = RiskBook::default().query(&RiskQuery::default());
        let views = build_account_views(&[account], &risk, &index, &universes);
        assert_eq!(views[0].tone, "risk");
        assert_eq!(views[0].risk_n, 2);
        for hit in &views[0].hits {
            assert_eq!(hit.events[0].venue, "binance-margin");
            assert_eq!(hit.events[0].action, "catalog_removed");
        }
        let hot = index
            .snapshot_rows()
            .into_iter()
            .find(|row| row.venue == "binance-margin" && row.symbol == "HOTUSDT")
            .unwrap();
        assert_eq!(hot.status, "TRADING");
        assert!(!hot.listed);
    }

    #[test]
    fn binance_margin_catalog_rejects_missing_or_malformed_permission() {
        for permission in [Value::Null, Value::String("false".into())] {
            let body = serde_json::json!({"symbols": [{
                "symbol": "HOTUSDT", "status": "TRADING", "isMarginTradingAllowed": permission
            }]});
            let error =
                ingest_binance_symbols(&body, "binance-margin", &mut ListingIndex::default(), 1)
                    .unwrap_err()
                    .to_string();
            assert!(error.contains("HOTUSDT"));
            assert!(error.contains("isMarginTradingAllowed"));
        }
    }

    #[test]
    fn binance_coin_futures_uses_contract_status() {
        let body = serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSD_PERP",
                "contractStatus": "TRADING",
                "deliveryDate": 4133404800000_i64
            }]
        });
        let mut index = ListingIndex::default();
        ingest_binance_symbols(&body, "binance-coin-futures", &mut index, 1).unwrap();
        assert_eq!(
            index.listing_for("binance-coin-futures", &["BTCUSD_PERP".into()], &[]),
            "listed"
        );
    }

    #[test]
    fn snapshot_rows_cover_raw_symbols_and_market_types() {
        let mut index = ListingIndex::default();
        index.insert("gate-margin", "BTC_USDT", row("tradable", false));
        index.insert("binance-coin-futures", "BTCUSD_PERP", row("TRADING", false));

        let rows = index.snapshot_rows();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].market_type, "coin_futures");
        assert_eq!(rows[0].symbol, "BTCUSD_PERP");
        assert_eq!(rows[0].normalized_symbol, "BTCUSD");
        assert_eq!(rows[1].market_type, "spot");
        assert_eq!(rows[1].symbol, "BTC_USDT");
        assert_eq!(rows[1].normalized_symbol, "BTCUSDT");
    }
}
