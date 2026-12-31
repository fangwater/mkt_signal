use anyhow::{Context, Result};
use log::{error, info, warn};
use order_common::TradingVenue;
use prettytable::{format, Cell, Row, Table};
use runtime_common::exchange::Exchange;
use serde::Deserialize;
use serde_yaml;
use signal_common::public_api::bitget_public_api_url;
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::fs;
use tokio::sync::Mutex as AsyncMutex;

const BINANCE_FUTURES_EXCHANGE_INFO_URL: &str = "https://fapi.binance.com/fapi/v1/exchangeInfo";
const BINANCE_COIN_FUTURES_EXCHANGE_INFO_URL: &str =
    "https://dapi.binance.com/dapi/v1/exchangeInfo";
const BINANCE_CONTRACT_PERPETUAL: &str = "PERPETUAL";
const BINANCE_CONTRACT_TRADIFI_PERPETUAL: &str = "TRADIFI_PERPETUAL";

fn symbols_cache() -> &'static AsyncMutex<HashMap<TradingVenue, Vec<String>>> {
    static CACHE: OnceLock<AsyncMutex<HashMap<TradingVenue, Vec<String>>>> = OnceLock::new();
    CACHE.get_or_init(|| AsyncMutex::new(HashMap::new()))
}

#[derive(Debug, Deserialize)]
struct ConfigFile {
    restart_duration_secs: u64,
    primary_local_ip: String,
    secondary_local_ip: String,
    // 数据类型开关
    data_types: DataTypesConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct DataTypesConfig {
    pub enable_incremental: bool,    // 增量行情
    pub enable_trade: bool,          // 逐笔成交
    pub enable_kline: bool,          // K线数据
    pub enable_derivatives: bool,    // 衍生品指标
    pub enable_ask_bid_spread: bool, // 买卖价差（最优买卖价）
    #[serde(default)]
    pub okex_mark_price_only: bool,
    /// Also publish the OKX stock, commodity, FX and index perpetuals, which have no spot market.
    #[serde(default)]
    pub okex_tradfi_perps: bool,
    #[serde(default)]
    pub max_levels_per_msg: Option<usize>, // 每条增量消息最大档数限制(bids+asks)，超过则截断
}

#[derive(Debug, Deserialize)]
struct BinanceExchangeInfoResponse {
    symbols: Vec<BinanceSymbolInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BinanceSymbolInfo {
    symbol: String,
    #[serde(alias = "contractStatus")]
    status: String,
    quote_asset: String,
    #[serde(default)]
    contract_type: Option<String>,
    #[serde(default)]
    is_spot_trading_allowed: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitInstrumentsResponse {
    ret_code: i32,
    ret_msg: String,
    result: Option<BybitInstrumentsResult>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitInstrumentsResult {
    #[serde(default)]
    list: Vec<BybitInstrument>,
    #[serde(default)]
    next_page_cursor: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitInstrument {
    symbol: String,
    status: String,
    #[serde(default)]
    quote_coin: Option<String>,
    #[serde(default)]
    contract_type: Option<String>,
}

// 添加表格打印函数
fn print_symbol_comparison(
    futures_symbols: &[String],
    spot_symbols: &[String],
    common_symbols: &[String],
) {
    let mut table = Table::new();

    // 设置表格格式
    table.set_format(*format::consts::FORMAT_NO_BORDER_LINE_SEPARATOR);
    table.set_titles(Row::from(vec![
        Cell::new("Symbol").style_spec("c"),
        Cell::new("Futures").style_spec("c"),
        Cell::new("Spot").style_spec("c"),
    ]));

    // 添加公共交易对（两者都存在）
    for symbol in common_symbols {
        table.add_row(Row::from(vec![
            Cell::new(symbol),
            Cell::new("✓").style_spec("Fg"),
            Cell::new("✓").style_spec("Fg"),
        ]));
    }

    // 添加只有 futures 的交易对
    for symbol in futures_symbols {
        if !common_symbols.contains(symbol) {
            table.add_row(Row::from(vec![
                Cell::new(symbol),
                Cell::new("✓").style_spec("Fg"),
                Cell::new("✗").style_spec("Fr"),
            ]));
        }
    }

    // 添加只有 spot 的交易对
    for symbol in spot_symbols {
        if !common_symbols.contains(symbol) {
            table.add_row(Row::from(vec![
                Cell::new(symbol),
                Cell::new("✗").style_spec("Fr"),
                Cell::new("✓").style_spec("Fg"),
            ]));
        }
    }

    // 打印表格
    info!("Symbol comparison:");
    table.printstd();
}

/// 仅打印匹配到的成对交易对（左：衍生品；右：现货/杠杆）
fn print_matched_pairs(title_left: &str, title_right: &str, pairs: &[(String, String)]) {
    let mut table = Table::new();
    table.set_format(*format::consts::FORMAT_NO_BORDER_LINE_SEPARATOR);
    table.set_titles(Row::from(vec![
        Cell::new(title_left).style_spec("c"),
        Cell::new(title_right).style_spec("c"),
    ]));

    for (left, right) in pairs {
        table.add_row(Row::from(vec![Cell::new(left), Cell::new(right)]));
    }

    info!(
        "Matched symbols ({} <-> {}): {}",
        title_left,
        title_right,
        pairs.len()
    );
    table.printstd();
}

#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
pub struct Config {
    pub restart_duration_secs: u64,
    pub primary_local_ip: String,
    pub secondary_local_ip: String,
    pub data_types: DataTypesConfig, // 数据类型开关
    pub venue: TradingVenue,         // 在运行时设置，不从配置文件读取（区分资产类型）
}

impl Config {
    pub async fn load_config(path: &str, venue: TradingVenue) -> Result<Self> {
        anyhow::ensure!(
            !venue.is_cqg(),
            "CQG market-data publishing is not implemented"
        );
        let content = fs::read_to_string(path)
            .await
            .with_context(|| format!("read mkt cfg: {}", path))?;
        let config_file: ConfigFile =
            serde_yaml::from_str(&content).with_context(|| format!("parse mkt cfg: {}", path))?;
        anyhow::ensure!(
            !config_file.data_types.okex_mark_price_only
                || (venue == TradingVenue::OkexFutures
                    && config_file.data_types.enable_derivatives),
            "okex_mark_price_only requires derivatives enabled on okex-futures"
        );

        // 构造 Config 结构体，使用默认值如果配置不存在
        let config = Config {
            restart_duration_secs: config_file.restart_duration_secs,
            primary_local_ip: config_file.primary_local_ip,
            secondary_local_ip: config_file.secondary_local_ip,
            data_types: config_file.data_types, // 数据类型开关
            venue,                              // 从命令行参数设置
        };

        Ok(config)
    }

    pub fn get_exchange(&self) -> Exchange {
        Exchange::from_str(self.venue.trade_engine_exchange())
            .expect("Invalid exchange name in venue configuration")
    }

    pub fn get_batch_size(&self) -> Result<usize> {
        Ok(match self.venue {
            TradingVenue::BinanceFutures | TradingVenue::BinanceCoinFutures => 50,
            TradingVenue::BinanceMargin => 100,
            TradingVenue::OkexFutures | TradingVenue::OkexMargin => 50,
            TradingVenue::BybitFutures => 300,
            TradingVenue::BybitMargin => 10,
            TradingVenue::BitgetMargin
            | TradingVenue::BitgetFutures
            | TradingVenue::BitgetCoinFutures => 50,
            TradingVenue::GateMargin | TradingVenue::GateFutures => 50,
            TradingVenue::AsterFutures => 50,
            TradingVenue::AsterMargin => 100,
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => 200,
            TradingVenue::CmeFutures
            | TradingVenue::CbotFutures
            | TradingVenue::NymexFutures
            | TradingVenue::ComexFutures => {
                anyhow::bail!("CQG market-data batching is not implemented");
            }
            order_common::domestic_venues!() => {
                unreachable!("crypto market-data publisher never serves domestic futures")
            }
        })
    }

    fn collect_matched_symbols<F>(
        futures_symbols: &[String],
        spot_symbols: &[String],
        mut is_pair: F,
    ) -> (Vec<String>, Vec<String>, Vec<(String, String)>)
    where
        F: FnMut(&str, &str) -> bool,
    {
        let mut matched_futures = Vec::new();
        let mut matched_pairs = Vec::new();
        for futures_symbol in futures_symbols {
            if let Some(spot_symbol) = spot_symbols
                .iter()
                .find(|spot_symbol| is_pair(spot_symbol, futures_symbol))
            {
                matched_futures.push(futures_symbol.clone());
                matched_pairs.push((futures_symbol.clone(), (*spot_symbol).clone()));
            }
        }

        let matched_spots: Vec<String> = spot_symbols
            .iter()
            .filter(|spot_symbol| {
                futures_symbols
                    .iter()
                    .any(|futures_symbol| is_pair(spot_symbol, futures_symbol))
            })
            .cloned()
            .collect();

        (matched_futures, matched_spots, matched_pairs)
    }

    fn is_okex_spot_symbol_related_to_swap(spot_symbol: &str, swap_symbol: &str) -> bool {
        use mkt_parsers::symbol_match::normalize_symbol_for_pairing;

        normalize_symbol_for_pairing(spot_symbol, "okex-spot")
            == normalize_symbol_for_pairing(swap_symbol, "okex-futures")
    }

    async fn fetch_binance_exchange_info(url: &str) -> Result<BinanceExchangeInfoResponse> {
        info!("Fetching Binance exchangeInfo from: {}", url);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .context("Failed to build Binance HTTP client")?;

        let response = client
            .get(url)
            .send()
            .await
            .context("Failed to request Binance exchangeInfo")?;

        let status = response.status();
        if !status.is_success() {
            anyhow::bail!(
                "Binance exchangeInfo request failed: status={} url={}",
                status,
                url
            );
        }

        let body = response
            .text()
            .await
            .context("Failed to read Binance exchangeInfo response body")?;
        let parsed: BinanceExchangeInfoResponse =
            serde_json::from_str(&body).context("Failed to parse Binance exchangeInfo JSON")?;
        Ok(parsed)
    }

    async fn get_symbol_for_binance_futures() -> Result<Vec<String>> {
        let info = Self::fetch_binance_exchange_info(BINANCE_FUTURES_EXCHANGE_INFO_URL).await?;
        let symbols = Self::filter_binance_usdt_trading_futures_symbols(
            &info.symbols,
            BINANCE_CONTRACT_PERPETUAL,
        );
        info!(
            "Binance futures USDT-denominated symbol count {:?}",
            symbols.len()
        );
        Ok(symbols)
    }

    pub async fn get_all_binance_futures_symbols() -> Result<Vec<String>> {
        Self::with_retry("get_all_binance_futures_symbols", || async {
            let info = Self::fetch_binance_exchange_info(BINANCE_FUTURES_EXCHANGE_INFO_URL).await?;
            let symbols = Self::filter_binance_usdm_trading_futures_symbols(&info.symbols);
            info!(
                "Binance futures all-market trading symbol count {}",
                symbols.len()
            );
            Ok(symbols)
        })
        .await
    }

    async fn get_futures_symbols_related_to_binance_spot() -> Result<Vec<String>> {
        let futures_info =
            Self::fetch_binance_exchange_info(BINANCE_FUTURES_EXCHANGE_INFO_URL).await?;
        let futures_symbols = Self::filter_binance_usdt_trading_futures_symbols(
            &futures_info.symbols,
            BINANCE_CONTRACT_PERPETUAL,
        );
        let tradifi_symbols = Self::filter_binance_usdt_trading_futures_symbols(
            &futures_info.symbols,
            BINANCE_CONTRACT_TRADIFI_PERPETUAL,
        );
        info!(
            "Binance futures USDT-denominated symbol count {:?}",
            futures_symbols.len()
        );
        info!(
            "Binance futures TRADIFI_PERPETUAL USDT-denominated symbol count {:?}",
            tradifi_symbols.len()
        );
        let spot_symbols = Self::get_spot_symbols_from_binance_api().await?;
        let (matched_futures, _, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &spot_symbols,
            |spot_symbol, futures_symbol| {
                Self::is_spot_symbol_related_to_futures(spot_symbol, futures_symbol)
            },
        );
        info!(
            "Binance futures symbols related to spot {:?}",
            matched_futures.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);

        let mut selected = matched_futures;
        let matched_count = selected.len();
        Self::extend_unique_symbols(&mut selected, tradifi_symbols);
        info!(
            "Binance futures symbols selected for subscription: spot_related={} total_with_tradifi={}",
            matched_count,
            selected.len()
        );
        Ok(selected)
    }

    async fn get_binance_coin_futures_symbols() -> Result<Vec<String>> {
        let info =
            Self::fetch_binance_exchange_info(BINANCE_COIN_FUTURES_EXCHANGE_INFO_URL).await?;
        let symbols = Self::filter_binance_coin_trading_futures_symbols(&info.symbols);
        info!("Binance COIN-M trading contract count {}", symbols.len());
        Ok(symbols)
    }

    fn filter_binance_coin_trading_futures_symbols(symbols: &[BinanceSymbolInfo]) -> Vec<String> {
        symbols
            .iter()
            .filter(|symbol| symbol.status == "TRADING")
            .filter(|symbol| symbol.quote_asset == "USD")
            .filter(|symbol| symbol.contract_type.as_deref() == Some(BINANCE_CONTRACT_PERPETUAL))
            .map(|symbol| symbol.symbol.clone())
            .collect()
    }

    fn filter_binance_usdm_trading_futures_symbols(symbols: &[BinanceSymbolInfo]) -> Vec<String> {
        symbols
            .iter()
            .filter(|symbol| symbol.status == "TRADING")
            .map(|symbol| symbol.symbol.clone())
            .collect()
    }

    fn filter_binance_usdt_trading_futures_symbols(
        symbols: &[BinanceSymbolInfo],
        contract_type: &str,
    ) -> Vec<String> {
        symbols
            .iter()
            .filter(|s| s.quote_asset == "USDT")
            .filter(|s| s.status == "TRADING")
            .filter(|s| s.contract_type.as_deref() == Some(contract_type))
            .map(|s| s.symbol.clone())
            .collect()
    }

    fn extend_unique_symbols(base: &mut Vec<String>, extras: Vec<String>) {
        for symbol in extras {
            if !base.contains(&symbol) {
                base.push(symbol);
            }
        }
    }

    async fn get_spot_symbols_from_binance_api() -> Result<Vec<String>> {
        const URL: &str = "https://api.binance.com/api/v3/exchangeInfo";
        let info = Self::fetch_binance_exchange_info(URL).await?;
        let symbols: Vec<String> = info
            .symbols
            .into_iter()
            .filter(|s| s.quote_asset == "USDT")
            .filter(|s| s.status == "TRADING")
            .filter(|s| s.is_spot_trading_allowed.unwrap_or(false))
            .map(|s| s.symbol)
            .collect();
        info!(
            "Binance spot USDT-denominated symbol count {:?}",
            symbols.len()
        );
        Ok(symbols)
    }

    async fn fetch_bybit_instruments(category: &str) -> Result<Vec<BybitInstrument>> {
        const BYBIT_INSTRUMENTS_URL: &str = "https://api.bybit.com/v5/market/instruments-info";
        const BYBIT_INSTRUMENTS_LIMIT: &str = "1000";

        info!(
            "Fetching Bybit instruments from: {} category={} limit={}",
            BYBIT_INSTRUMENTS_URL, category, BYBIT_INSTRUMENTS_LIMIT
        );
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build Bybit HTTP client")?;

        let mut cursor = String::new();
        let mut instruments = Vec::new();
        let mut page_count = 0usize;

        loop {
            let mut request = client
                .get(BYBIT_INSTRUMENTS_URL)
                .query(&[("category", category), ("limit", BYBIT_INSTRUMENTS_LIMIT)]);
            if !cursor.is_empty() {
                request = request.query(&[("cursor", cursor.as_str())]);
            }

            let response = request
                .send()
                .await
                .context("Failed to request Bybit instruments")?;
            let status = response.status();
            if !status.is_success() {
                anyhow::bail!(
                    "Bybit instruments request failed: status={} category={} cursor={}",
                    status,
                    category,
                    if cursor.is_empty() {
                        "-"
                    } else {
                        cursor.as_str()
                    }
                );
            }

            let body = response
                .text()
                .await
                .context("Failed to read Bybit response body")?;
            let parsed: BybitInstrumentsResponse =
                serde_json::from_str(&body).context("Failed to parse Bybit response JSON")?;
            if parsed.ret_code != 0 {
                anyhow::bail!(
                    "Bybit API error: code={} msg={} category={} cursor={}",
                    parsed.ret_code,
                    parsed.ret_msg,
                    category,
                    if cursor.is_empty() {
                        "-"
                    } else {
                        cursor.as_str()
                    }
                );
            }

            page_count = page_count.saturating_add(1);
            let Some(result) = parsed.result else {
                break;
            };
            let next_cursor = result.next_page_cursor.trim().to_string();
            instruments.extend(result.list);
            if next_cursor.is_empty() {
                break;
            }
            if next_cursor == cursor {
                anyhow::bail!(
                    "Bybit instruments pagination cursor did not advance: category={} cursor={}",
                    category,
                    next_cursor
                );
            }
            cursor = next_cursor;
        }

        info!(
            "Fetched Bybit instruments category={} pages={} total={}",
            category,
            page_count,
            instruments.len()
        );
        Ok(instruments)
    }

    async fn get_symbol_for_aster_futures() -> Result<Vec<String>> {
        const URL: &str = "https://fapi.asterdex.com/fapi/v1/exchangeInfo";
        let info = Self::fetch_binance_exchange_info(URL).await?;
        let symbols: Vec<String> = info
            .symbols
            .into_iter()
            .filter(|s| s.quote_asset == "USDT")
            .filter(|s| s.status == "TRADING")
            .filter(|s| s.contract_type.as_deref() == Some("PERPETUAL"))
            .map(|s| s.symbol)
            .collect();
        info!(
            "Aster futures USDT-denominated symbol count {:?}",
            symbols.len()
        );
        Ok(symbols)
    }

    async fn get_futures_symbols_related_to_aster_spot() -> Result<Vec<String>> {
        let futures_symbols = Self::get_symbol_for_aster_futures().await?;
        let spot_symbols = Self::get_spot_symbols_from_aster_api().await?;
        let (matched_futures, _, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &spot_symbols,
            |spot_symbol, futures_symbol| {
                Self::is_spot_symbol_related_to_futures(spot_symbol, futures_symbol)
            },
        );
        info!(
            "Aster futures symbols related to spot {:?}",
            matched_futures.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_futures)
    }

    async fn get_spot_symbols_from_aster_api() -> Result<Vec<String>> {
        const URL: &str = "https://sapi.asterdex.com/api/v3/exchangeInfo";
        let info = Self::fetch_binance_exchange_info(URL).await?;
        let symbols: Vec<String> = info
            .symbols
            .into_iter()
            .filter(|s| s.quote_asset == "USDT")
            .filter(|s| s.status == "TRADING")
            .filter(|s| s.is_spot_trading_allowed.unwrap_or(true))
            .map(|s| s.symbol)
            .collect();
        info!(
            "Aster spot USDT-denominated symbol count {:?}",
            symbols.len()
        );
        Ok(symbols)
    }

    async fn get_spot_symbols_related_to_aster_futures() -> Result<Vec<String>> {
        let symbols = Self::get_spot_symbols_from_aster_api().await?;
        let futures_symbols = Self::get_symbol_for_aster_futures().await?;
        let spot_symbols_related_to_futures: Vec<String> = symbols
            .iter()
            .filter(|spot_symbol| {
                futures_symbols.iter().any(|futures_symbol| {
                    Self::is_spot_symbol_related_to_futures(spot_symbol, futures_symbol)
                })
            })
            .cloned()
            .collect();
        info!(
            "Aster spot symbols related to futures {:?}",
            spot_symbols_related_to_futures.len()
        );
        print_symbol_comparison(&futures_symbols, &symbols, &spot_symbols_related_to_futures);
        Ok(spot_symbols_related_to_futures)
    }

    async fn get_spot_symbols_related_to_binance_futures() -> Result<Vec<String>> {
        let symbols = Self::get_spot_symbols_from_binance_api().await?;
        let futures_symbols = Self::get_symbol_for_binance_futures().await?;
        let spot_symbols_related_to_futures: Vec<String> = symbols
            .iter()
            .filter(|spot_symbol| {
                futures_symbols.iter().any(|futures_symbol| {
                    Self::is_spot_symbol_related_to_futures(spot_symbol, futures_symbol)
                })
            })
            .cloned()
            .collect();
        info!(
            "Binance spot symbols related to futures {:?}",
            spot_symbols_related_to_futures.len()
        );
        //用三线表打印，哪些符号在futures中存在，但是在spot中不存在
        print_symbol_comparison(&futures_symbols, &symbols, &spot_symbols_related_to_futures);
        Ok(spot_symbols_related_to_futures)
    }

    /// `instCategory` 1 is crypto; stocks, commodities, FX and the like have other values.
    fn okex_usdt_swaps(json: &serde_json::Value, tradfi_only: bool) -> Result<Vec<String>> {
        Ok(json["data"]
            .as_array()
            .context("data field not found or not an array")?
            .iter()
            .filter(|item| item["ctType"].as_str() == Some("linear"))
            .filter(|item| item["settleCcy"].as_str() == Some("USDT"))
            .filter(|item| item["state"].as_str() == Some("live"))
            .filter(|item| {
                !tradfi_only || !matches!(item["instCategory"].as_str(), None | Some("" | "1"))
            })
            .filter_map(|item| item["instId"].as_str())
            .map(|s| s.to_string())
            .collect())
    }

    /// 从 OKEx HTTP API 获取 USDT 永续合约列表
    async fn get_symbol_for_okex_swap(tradfi_only: bool) -> Result<Vec<String>> {
        let url = "https://www.okx.com/api/v5/public/instruments?instType=SWAP";
        info!("Fetching OKEx swap symbols from: {}", url);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build HTTP client")?;
        let response = client
            .get(url)
            .send()
            .await
            .context("Failed to fetch OKEx instruments")?;
        let body = response
            .text()
            .await
            .context("Failed to read OKEx response body")?;
        let json: serde_json::Value =
            serde_json::from_str(&body).context("Failed to parse OKEx response JSON")?;
        if json["code"].as_str() != Some("0") {
            return Err(anyhow::anyhow!(
                "OKEx API error: code={}, msg={}",
                json["code"],
                json["msg"]
            ));
        }
        let symbols = Self::okex_usdt_swaps(&json, tradfi_only)?;
        info!("OKEx swap USDT symbol count: {}", symbols.len());
        Ok(symbols)
    }

    /// 从 OKEx HTTP API 获取现货交易对列表
    async fn get_spot_symbols_from_okex_api() -> Result<Vec<String>> {
        let url = "https://www.okx.com/api/v5/public/instruments?instType=SPOT";
        info!("Fetching OKEx spot symbols from: {}", url);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build HTTP client")?;
        let response = client
            .get(url)
            .send()
            .await
            .context("Failed to fetch OKEx instruments")?;
        let body = response
            .text()
            .await
            .context("Failed to read OKEx response body")?;
        let json: serde_json::Value =
            serde_json::from_str(&body).context("Failed to parse OKEx response JSON")?;
        if json["code"].as_str() != Some("0") {
            return Err(anyhow::anyhow!(
                "OKEx API error: code={}, msg={}",
                json["code"],
                json["msg"]
            ));
        }
        let symbols: Vec<String> = json["data"]
            .as_array()
            .context("data field not found or not an array")?
            .iter()
            .filter(|item| item["state"].as_str() == Some("live"))
            .filter_map(|item| item["instId"].as_str())
            .filter(|s| s.ends_with("-USDT"))
            .map(|s| s.to_string())
            .collect();
        info!("OKEx spot USDT symbol count: {}", symbols.len());
        Ok(symbols)
    }

    /// 获取 OKEx SWAP 交易对（只返回与 SPOT 有关联的；返回 SWAP 原始格式）
    async fn get_swap_symbols_related_to_okex_spot() -> Result<Vec<String>> {
        let swap_symbols = Self::get_symbol_for_okex_swap(false).await?;
        let spot_symbols = Self::get_spot_symbols_from_okex_api().await?;
        let (matched_swaps, _, matched_pairs) = Self::collect_matched_symbols(
            &swap_symbols,
            &spot_symbols,
            Self::is_okex_spot_symbol_related_to_swap,
        );
        info!("OKEx swap symbols related to spot: {}", matched_swaps.len());
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_swaps)
    }

    /// 获取 OKEx 现货交易对（只返回与 SWAP 有关联的；兼容无 -SWAP 后缀）
    async fn get_spot_symbols_related_to_okex_swap() -> Result<Vec<String>> {
        use mkt_parsers::symbol_match::normalize_symbol_for_pairing;
        use std::collections::HashMap;

        let spot_symbols = Self::get_spot_symbols_from_okex_api().await?;
        let swap_symbols = Self::get_symbol_for_okex_swap(false).await?;

        // 先按标准化符号建立现货映射，便于配对
        let mut spot_by_norm: HashMap<String, String> = HashMap::new();
        for spot in &spot_symbols {
            let norm = normalize_symbol_for_pairing(spot, "okex-spot");
            spot_by_norm.entry(norm).or_insert_with(|| spot.clone());
        }

        let mut spot_symbols_related_to_swap = Vec::new();
        let mut matched_pairs = Vec::new();
        for swap in &swap_symbols {
            let norm = normalize_symbol_for_pairing(swap, "okex-futures");
            if let Some(spot) = spot_by_norm.get(&norm) {
                spot_symbols_related_to_swap.push(spot.clone());
                matched_pairs.push((swap.clone(), spot.clone()));
            }
        }

        info!(
            "OKEx spot symbols related to swap: {}",
            spot_symbols_related_to_swap.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(spot_symbols_related_to_swap)
    }

    async fn get_symbol_for_bybit_linear() -> Result<Vec<String>> {
        let instruments = Self::fetch_bybit_instruments("linear").await?;
        let symbols: Vec<String> = instruments
            .into_iter()
            .filter(|item| item.status == "Trading")
            .filter(|item| item.quote_coin.as_deref() == Some("USDT"))
            .filter(|item| item.contract_type.as_deref() == Some("LinearPerpetual"))
            .map(|item| item.symbol)
            .collect();
        info!(
            "Bybit linear USDT-denominated symbol count {:?}",
            symbols.len()
        );
        Ok(symbols)
    }

    async fn get_bybit_linear_symbols_related_to_spot() -> Result<Vec<String>> {
        let linear_contract_symbols = Self::get_symbol_for_bybit_linear().await?;
        let spot_instruments = Self::fetch_bybit_instruments("spot").await?;
        let spot_symbols: Vec<String> = spot_instruments
            .into_iter()
            .filter(|item| item.status == "Trading")
            .filter(|item| item.quote_coin.as_deref() == Some("USDT"))
            .map(|item| item.symbol)
            .collect();
        info!(
            "Bybit spot USDT-denominated symbol count {:?}",
            spot_symbols.len()
        );
        let (matched_linear, _, matched_pairs) = Self::collect_matched_symbols(
            &linear_contract_symbols,
            &spot_symbols,
            |spot_symbol, linear_symbol| {
                Self::is_spot_symbol_related_to_futures(spot_symbol, linear_symbol)
            },
        );
        info!(
            "Bybit linear symbols related to spot {:?}",
            matched_linear.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_linear)
    }

    async fn get_spot_symbols_related_to_bybit() -> Result<Vec<String>> {
        let spot_instruments = Self::fetch_bybit_instruments("spot").await?;
        let spot_symbols: Vec<String> = spot_instruments
            .into_iter()
            .filter(|item| item.status == "Trading")
            .filter(|item| item.quote_coin.as_deref() == Some("USDT"))
            .map(|item| item.symbol)
            .collect();
        info!(
            "Bybit spot USDT-denominated symbol count {:?}",
            spot_symbols.len()
        );
        let linear_contract_symbols = Self::get_symbol_for_bybit_linear().await?;
        let spot_symbols_related_to_linear: Vec<String> = spot_symbols
            .iter()
            .filter(|spot_symbol| {
                linear_contract_symbols.iter().any(|linear_symbol| {
                    Self::is_spot_symbol_related_to_futures(spot_symbol, linear_symbol)
                })
            })
            .cloned()
            .collect();
        info!(
            "Bybit spot symbols related to linear {:?}",
            spot_symbols_related_to_linear.len()
        );
        print_symbol_comparison(
            &linear_contract_symbols,
            &spot_symbols,
            &spot_symbols_related_to_linear,
        );
        Ok(spot_symbols_related_to_linear)
    }

    /// 从 Bitget HTTP API 获取交易对列表
    /// category: "MARGIN" 或 "USDT-FUTURES"
    async fn get_symbols_from_bitget_api(category: &str) -> Result<Vec<String>> {
        let url = bitget_public_api_url(&format!("/api/v3/market/instruments?category={category}"));
        info!("Fetching Bitget symbols from: {}", url);

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build HTTP client")?;
        let response = client
            .get(&url)
            .send()
            .await
            .context("Failed to fetch Bitget instruments")?;

        let body = response
            .text()
            .await
            .context("Failed to read Bitget response body")?;

        let json: serde_json::Value =
            serde_json::from_str(&body).context("Failed to parse Bitget response JSON")?;

        if json["code"].as_str() != Some("00000") {
            return Err(anyhow::anyhow!(
                "Bitget API error: code={}, msg={}",
                json["code"],
                json["msg"]
            ));
        }

        let symbols: Vec<String> = json["data"]
            .as_array()
            .context("data field not found or not an array")?
            .iter()
            .filter(|item| item["status"].as_str() == Some("online"))
            .map(|item| item["symbol"].as_str().unwrap_or("").to_string())
            .filter(|symbol| {
                !symbol.is_empty()
                    && (category == "COIN-FUTURES" || symbol.to_ascii_lowercase().ends_with("usdt"))
            })
            .collect();

        info!("Bitget {} online symbol count: {}", category, symbols.len());
        Ok(symbols)
    }

    /// 获取 Bitget Futures (USDT-FUTURES) 交易对
    async fn get_symbol_for_bitget_futures() -> Result<Vec<String>> {
        Self::get_symbols_from_bitget_api("USDT-FUTURES").await
    }

    async fn get_symbol_for_bitget_coin_futures() -> Result<Vec<String>> {
        Self::get_symbols_from_bitget_api("COIN-FUTURES").await
    }

    /// 获取 Bitget Futures (USDT-FUTURES) 交易对（只返回与 Margin 有关联的）
    async fn get_bitget_futures_symbols_related_to_margin() -> Result<Vec<String>> {
        let futures_symbols = Self::get_symbol_for_bitget_futures().await?;
        let margin_symbols = Self::get_symbols_from_bitget_api("MARGIN").await?;
        let (matched_futures, _, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &margin_symbols,
            |margin_symbol, futures_symbol| {
                Self::is_spot_symbol_related_to_futures(margin_symbol, futures_symbol)
            },
        );
        info!(
            "Bitget futures symbols related to margin: {}",
            matched_futures.len()
        );
        print_matched_pairs("Futures", "Margin", &matched_pairs);
        Ok(matched_futures)
    }

    /// 获取 Bitget Margin 交易对（只返回与 Futures 有关联的）
    async fn get_margin_symbols_related_to_bitget_futures() -> Result<Vec<String>> {
        let margin_symbols = Self::get_symbols_from_bitget_api("MARGIN").await?;
        let futures_symbols = Self::get_symbol_for_bitget_futures().await?;

        // Bitget 的 margin 和 futures symbol 格式相同，都是 XXXUSDT
        let margin_symbols_related_to_futures: Vec<String> = margin_symbols
            .iter()
            .filter(|margin_symbol| {
                futures_symbols.iter().any(|futures_symbol| {
                    Self::is_spot_symbol_related_to_futures(margin_symbol, futures_symbol)
                })
            })
            .cloned()
            .collect();

        info!(
            "Bitget margin symbols related to futures: {}",
            margin_symbols_related_to_futures.len()
        );
        print_symbol_comparison(
            &futures_symbols,
            &margin_symbols,
            &margin_symbols_related_to_futures,
        );
        Ok(margin_symbols_related_to_futures)
    }

    /// 从 Gate HTTP API 获取 USDT 永续合约列表
    async fn get_symbol_for_gate_futures() -> Result<Vec<String>> {
        let url = "https://api.gateio.ws/api/v4/futures/usdt/contracts";
        info!("Fetching Gate futures symbols from: {}", url);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build HTTP client")?;
        let response = client
            .get(url)
            .send()
            .await
            .context("Failed to fetch Gate contracts")?;
        let body = response
            .text()
            .await
            .context("Failed to read Gate response body")?;
        let contracts: Vec<serde_json::Value> =
            serde_json::from_str(&body).context("Failed to parse Gate response JSON")?;
        let symbols: Vec<String> = contracts
            .iter()
            .filter(|c| c["status"].as_str() == Some("trading"))
            .filter_map(|c| c["name"].as_str())
            .filter(|s| s.to_uppercase().ends_with("_USDT"))
            .map(|s| s.to_uppercase())
            .collect();
        info!("Gate futures USDT symbol count: {}", symbols.len());
        Ok(symbols)
    }

    /// 获取 Gate Futures 交易对（只返回与 Spot 有关联的）
    async fn get_gate_futures_symbols_related_to_spot() -> Result<Vec<String>> {
        let futures_symbols = Self::get_symbol_for_gate_futures().await?;
        let spot_symbols = Self::get_spot_symbols_from_gate_api().await?;
        let (matched_futures, _, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &spot_symbols,
            |spot_symbol, futures_symbol| {
                Self::is_spot_symbol_related_to_futures(spot_symbol, futures_symbol)
            },
        );
        info!(
            "Gate futures symbols related to spot: {}",
            matched_futures.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_futures)
    }

    /// 从 Gate HTTP API 获取现货交易对列表
    async fn get_spot_symbols_from_gate_api() -> Result<Vec<String>> {
        let url = "https://api.gateio.ws/api/v4/spot/currency_pairs";
        info!("Fetching Gate spot symbols from: {}", url);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("Failed to build HTTP client")?;
        let response = client
            .get(url)
            .send()
            .await
            .context("Failed to fetch Gate currency_pairs")?;
        let body = response
            .text()
            .await
            .context("Failed to read Gate response body")?;
        let pairs: Vec<serde_json::Value> =
            serde_json::from_str(&body).context("Failed to parse Gate response JSON")?;
        let symbols: Vec<String> = pairs
            .iter()
            .filter(|p| p["trade_status"].as_str() == Some("tradable"))
            .filter_map(|p| p["id"].as_str())
            .filter(|s| s.to_uppercase().ends_with("_USDT"))
            .map(|s| s.to_uppercase())
            .collect();
        info!("Gate spot USDT symbol count: {}", symbols.len());
        Ok(symbols)
    }

    /// 获取 Gate 现货交易对（只返回与 Futures 有关联的）
    async fn get_spot_symbols_related_to_gate_futures() -> Result<Vec<String>> {
        let spot_symbols = Self::get_spot_symbols_from_gate_api().await?;
        let futures_symbols = Self::get_symbol_for_gate_futures().await?;
        // Gate 的 spot 和 futures symbol 格式相同，都是 XXX_USDT
        let spot_symbols_related_to_futures: Vec<String> = spot_symbols
            .iter()
            .filter(|spot| futures_symbols.contains(spot))
            .cloned()
            .collect();
        info!(
            "Gate spot symbols related to futures: {}",
            spot_symbols_related_to_futures.len()
        );
        print_symbol_comparison(
            &futures_symbols,
            &spot_symbols,
            &spot_symbols_related_to_futures,
        );
        Ok(spot_symbols_related_to_futures)
    }

    fn normalize_hyperliquid_internal_symbol(raw: &str) -> String {
        raw.to_uppercase().replace(['/', '-', '_'], "")
    }

    fn normalize_hyperliquid_perp_symbol(coin: &str) -> String {
        let normalized = Self::normalize_hyperliquid_internal_symbol(coin);
        if normalized.ends_with("USDC") {
            normalized
        } else {
            format!("{}USDC", normalized)
        }
    }

    async fn fetch_hyperliquid_info(payload: serde_json::Value) -> Result<serde_json::Value> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .context("Failed to build Hyperliquid HTTP client")?;

        let response = client
            .post("https://api.hyperliquid.xyz/info")
            .json(&payload)
            .send()
            .await
            .with_context(|| format!("Failed to request Hyperliquid info payload={payload}"))?;

        let status = response.status();
        if !status.is_success() {
            anyhow::bail!(
                "Hyperliquid info request failed: status={} payload={}",
                status,
                payload
            );
        }

        let body = response
            .text()
            .await
            .context("Failed to read Hyperliquid response body")?;

        serde_json::from_str(&body).context("Failed to parse Hyperliquid response JSON")
    }

    async fn get_symbol_for_hyperliquid_futures() -> Result<Vec<String>> {
        let meta = Self::fetch_hyperliquid_info(serde_json::json!({ "type": "meta" })).await?;
        let universe = meta
            .get("universe")
            .and_then(|value| value.as_array())
            .ok_or_else(|| anyhow::anyhow!("Hyperliquid meta missing universe"))?;

        let symbols: Vec<String> = universe
            .iter()
            .filter_map(|item| item.get("name").and_then(|value| value.as_str()))
            .map(Self::normalize_hyperliquid_perp_symbol)
            .collect();

        info!("Hyperliquid futures symbol count: {}", symbols.len());
        Ok(symbols)
    }

    async fn get_symbol_for_hyperliquid_spot() -> Result<Vec<String>> {
        let spot_meta =
            Self::fetch_hyperliquid_info(serde_json::json!({ "type": "spotMeta" })).await?;
        let universe = spot_meta
            .get("universe")
            .and_then(|value| value.as_array())
            .ok_or_else(|| anyhow::anyhow!("Hyperliquid spotMeta missing universe"))?;

        let symbols: Vec<String> = universe
            .iter()
            .filter_map(|item| item.get("name").and_then(|value| value.as_str()))
            .map(Self::normalize_hyperliquid_internal_symbol)
            .collect();

        info!("Hyperliquid spot symbol count: {}", symbols.len());
        Ok(symbols)
    }

    async fn get_hyperliquid_futures_symbols_related_to_spot() -> Result<Vec<String>> {
        let futures_symbols = Self::get_symbol_for_hyperliquid_futures().await?;
        let spot_symbols = Self::get_symbol_for_hyperliquid_spot().await?;
        let (matched_futures, _, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &spot_symbols,
            |spot_symbol, futures_symbol| {
                Self::normalize_hyperliquid_perp_symbol(spot_symbol)
                    == Self::normalize_hyperliquid_perp_symbol(futures_symbol)
            },
        );
        info!(
            "Hyperliquid futures symbols related to spot: {}",
            matched_futures.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_futures)
    }

    async fn get_hyperliquid_spot_symbols_related_to_futures() -> Result<Vec<String>> {
        let spot_symbols = Self::get_symbol_for_hyperliquid_spot().await?;
        let futures_symbols = Self::get_symbol_for_hyperliquid_futures().await?;
        let (_, matched_spots, matched_pairs) = Self::collect_matched_symbols(
            &futures_symbols,
            &spot_symbols,
            |spot_symbol, futures_symbol| {
                Self::normalize_hyperliquid_perp_symbol(spot_symbol)
                    == Self::normalize_hyperliquid_perp_symbol(futures_symbol)
            },
        );
        info!(
            "Hyperliquid spot symbols related to futures: {}",
            matched_spots.len()
        );
        print_matched_pairs("Futures", "Spot", &matched_pairs);
        Ok(matched_spots)
    }

    async fn fetch_symbols_uncached(venue: TradingVenue) -> Result<Vec<String>> {
        match venue {
            //币安u本位期货合约
            TradingVenue::BinanceFutures => {
                Self::get_futures_symbols_related_to_binance_spot().await
            }
            TradingVenue::BinanceCoinFutures => Self::get_binance_coin_futures_symbols().await,
            TradingVenue::BinanceMargin => {
                Self::get_spot_symbols_related_to_binance_futures().await
            }
            //OKEXu本位期货合约
            TradingVenue::OkexFutures => Self::get_swap_symbols_related_to_okex_spot().await,
            //OKEXu本位期货合约对应的现货
            TradingVenue::OkexMargin => Self::get_spot_symbols_related_to_okex_swap().await,
            //Bybitu本位期货合约
            TradingVenue::BybitFutures => Self::get_bybit_linear_symbols_related_to_spot().await,
            //Bybitu本位期货合约对应的现货
            TradingVenue::BybitMargin => Self::get_spot_symbols_related_to_bybit().await,
            //Bitget USDT永续合约
            TradingVenue::BitgetFutures => {
                Self::get_bitget_futures_symbols_related_to_margin().await
            }
            TradingVenue::BitgetCoinFutures => Self::get_symbol_for_bitget_coin_futures().await,
            //Bitget杠杆交易（与Futures关联的）
            TradingVenue::BitgetMargin => {
                Self::get_margin_symbols_related_to_bitget_futures().await
            }
            //Gate USDT永续合约
            TradingVenue::GateFutures => Self::get_gate_futures_symbols_related_to_spot().await,
            //Gate现货（与Futures关联的）
            TradingVenue::GateMargin => Self::get_spot_symbols_related_to_gate_futures().await,
            TradingVenue::HyperliquidFutures => {
                Self::get_hyperliquid_futures_symbols_related_to_spot().await
            }
            TradingVenue::HyperliquidMargin => {
                Self::get_hyperliquid_spot_symbols_related_to_futures().await
            }
            //Aster USDT永续合约
            TradingVenue::AsterFutures => Self::get_futures_symbols_related_to_aster_spot().await,
            //Aster现货（与 futures 关联）
            TradingVenue::AsterMargin => Self::get_spot_symbols_related_to_aster_futures().await,
            TradingVenue::CmeFutures
            | TradingVenue::CbotFutures
            | TradingVenue::NymexFutures
            | TradingVenue::ComexFutures => {
                anyhow::bail!("CQG market-data symbol discovery is not implemented");
            }
            order_common::domestic_venues!() => {
                anyhow::bail!("domestic futures symbols come from the native counter catalogue")
            }
        }
    }

    /// 通用退避重试：最多 3 次（2/4/8s）。
    /// 给所有 venue 的 REST 拉取兜底，瞬时 DNS/网络抖动不会立刻 fallback 到缓存。
    async fn with_retry<F, Fut, T>(label: &str, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        const BACKOFFS_SECS: [u64; 3] = [2, 4, 8];
        let mut last_err: Option<anyhow::Error> = None;
        for (attempt, backoff) in BACKOFFS_SECS.iter().enumerate() {
            match op().await {
                Ok(v) => return Ok(v),
                Err(err) => {
                    warn!(
                        "{} REST attempt {}/{} failed: {:#}",
                        label,
                        attempt + 1,
                        BACKOFFS_SECS.len(),
                        err
                    );
                    last_err = Some(err);
                    if attempt + 1 < BACKOFFS_SECS.len() {
                        tokio::time::sleep(Duration::from_secs(*backoff)).await;
                    }
                }
            }
        }
        Err(last_err.expect("retry loop must produce at least one error on failure"))
    }

    /// Complete USDT futures universe, without a spot/margin intersection.
    /// Keep this out of the normal venue cache, which stores the FR universe.
    pub async fn get_futures_bbo_symbols(&self) -> Result<Vec<String>> {
        match self.venue {
            TradingVenue::GateFutures => Self::get_symbol_for_gate_futures().await,
            TradingVenue::BitgetFutures => Self::get_symbol_for_bitget_futures().await,
            venue => anyhow::bail!("futures BBO universe unsupported for {venue:?}"),
        }
    }

    pub async fn get_symbols(&self) -> Result<Vec<String>> {
        let venue = self.venue;
        let label = format!("get_symbols[{:?}]", venue);
        let okex_tradfi = venue == TradingVenue::OkexFutures && self.data_types.okex_tradfi_perps;
        let fetch = || async move {
            let mut symbols = Self::fetch_symbols_uncached(venue).await?;
            if okex_tradfi {
                let related = symbols.len();
                for symbol in Self::get_symbol_for_okex_swap(true).await? {
                    if !symbols.contains(&symbol) {
                        symbols.push(symbol);
                    }
                }
                info!("OKEx TradFi perps added: {}", symbols.len() - related);
            }
            Ok(symbols)
        };
        match Self::with_retry(&label, fetch).await {
            Ok(symbols) if !symbols.is_empty() => {
                symbols_cache().lock().await.insert(venue, symbols.clone());
                Ok(symbols)
            }
            Ok(empty) => {
                // 交易所偶发返回空列表时也降级到上次缓存，避免重连误清订阅
                if let Some(cached) = symbols_cache().lock().await.get(&venue).cloned() {
                    warn!(
                        "get_symbols for {:?} returned empty list; falling back to cached {} symbols",
                        venue,
                        cached.len()
                    );
                    Ok(cached)
                } else {
                    Ok(empty)
                }
            }
            Err(err) => {
                if let Some(cached) = symbols_cache().lock().await.get(&venue).cloned() {
                    warn!(
                        "get_symbols for {:?} failed: {:#}; falling back to cached {} symbols",
                        venue,
                        err,
                        cached.len()
                    );
                    Ok(cached)
                } else {
                    Err(err)
                }
            }
        }
    }

    /// 等到拿到非空 symbol 列表为止：失败/空都按指数退避重试。
    /// 用于不能在启动期/重订阅期直接 panic/退出的路径。
    pub async fn wait_for_symbols(&self) -> Vec<String> {
        let venue = self.venue;
        let mut backoff = Duration::from_secs(2);
        let cap = Duration::from_secs(30);
        loop {
            match self.get_symbols().await {
                Ok(v) if !v.is_empty() => return v,
                Ok(_) => error!(
                    "wait_for_symbols[{:?}] returned empty; retry in {:?}",
                    venue, backoff
                ),
                Err(e) => error!(
                    "wait_for_symbols[{:?}] failed: {:#}; retry in {:?}",
                    venue, e, backoff
                ),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(cap);
        }
    }

    // 添加辅助函数来检查现货符号是否与期货符号匹配
    fn is_spot_symbol_related_to_futures(spot_symbol: &str, futures_symbol: &str) -> bool {
        // 直接匹配
        if spot_symbol == futures_symbol {
            return true;
        }

        // 处理杠杆合约的情况：1000XXXUSDT vs XXXUSDT
        if futures_symbol.starts_with("1000") && futures_symbol.to_lowercase().ends_with("usdt") {
            let base_symbol = &futures_symbol[4..]; // 去掉"1000"前缀
            if spot_symbol == base_symbol {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binance_symbol(
        symbol: &str,
        status: &str,
        quote_asset: &str,
        contract_type: Option<&str>,
    ) -> BinanceSymbolInfo {
        BinanceSymbolInfo {
            symbol: symbol.to_string(),
            status: status.to_string(),
            quote_asset: quote_asset.to_string(),
            contract_type: contract_type.map(str::to_string),
            is_spot_trading_allowed: None,
        }
    }

    #[test]
    fn okex_tradfi_swaps_are_selected_by_category() {
        let item = |id: &str, category: &str, state: &str| {
            serde_json::json!({"instId": id, "instCategory": category, "state": state,
                "ctType": "linear", "settleCcy": "USDT"})
        };
        let json = serde_json::json!({"data": [
            item("BTC-USDT-SWAP", "1", "live"),
            item("TSLA-USDT-SWAP", "3", "live"),
            item("XAU-USDT-SWAP", "4", "live"),
            item("OLD-USDT-SWAP", "3", "suspend"),
            {"instId": "ETH-USDT-SWAP", "state": "live", "ctType": "linear", "settleCcy": "USDT"},
        ]});
        assert_eq!(
            Config::okex_usdt_swaps(&json, true).unwrap(),
            ["TSLA-USDT-SWAP", "XAU-USDT-SWAP"]
        );
        assert_eq!(Config::okex_usdt_swaps(&json, false).unwrap().len(), 4);
    }

    #[test]
    fn filter_binance_usdt_trading_futures_symbols_matches_contract_type() {
        let symbols = vec![
            binance_symbol(
                "BTCUSDT",
                "TRADING",
                "USDT",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
            binance_symbol(
                "NVDAUSDT",
                "TRADING",
                "USDT",
                Some(BINANCE_CONTRACT_TRADIFI_PERPETUAL),
            ),
            binance_symbol(
                "AAPLUSDC",
                "TRADING",
                "USDC",
                Some(BINANCE_CONTRACT_TRADIFI_PERPETUAL),
            ),
            binance_symbol(
                "TSLAUSDT",
                "SETTLING",
                "USDT",
                Some(BINANCE_CONTRACT_TRADIFI_PERPETUAL),
            ),
            binance_symbol("ETHUSDT", "TRADING", "USDT", None),
        ];

        assert_eq!(
            Config::filter_binance_usdt_trading_futures_symbols(
                &symbols,
                BINANCE_CONTRACT_PERPETUAL
            ),
            vec!["BTCUSDT".to_string()]
        );
        assert_eq!(
            Config::filter_binance_usdt_trading_futures_symbols(
                &symbols,
                BINANCE_CONTRACT_TRADIFI_PERPETUAL
            ),
            vec!["NVDAUSDT".to_string()]
        );
    }

    #[test]
    fn extend_unique_symbols_appends_new_symbols_only() {
        let mut base = vec!["BTCUSDT".to_string(), "NVDAUSDT".to_string()];
        Config::extend_unique_symbols(
            &mut base,
            vec!["NVDAUSDT".to_string(), "TSLAUSDT".to_string()],
        );

        assert_eq!(
            base,
            vec![
                "BTCUSDT".to_string(),
                "NVDAUSDT".to_string(),
                "TSLAUSDT".to_string()
            ]
        );
    }

    #[test]
    fn usd_m_discovery_and_subscriptions_include_all_active_contracts_without_spot_pairs() {
        use crate::spread_pbs::{binance::BinanceAdapter, VenueAdapter};
        let symbols = vec![
            binance_symbol(
                "BTCUSDT",
                "TRADING",
                "USDT",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
            binance_symbol(
                "BTCUSDC",
                "TRADING",
                "USDC",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
            binance_symbol(
                "AAPLUSDC",
                "TRADING",
                "USDC",
                Some(BINANCE_CONTRACT_TRADIFI_PERPETUAL),
            ),
            binance_symbol(
                "ETHUSDC",
                "SETTLING",
                "USDC",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
            binance_symbol("ETHUSDT_261225", "TRADING", "USDT", Some("CURRENT_QUARTER")),
            binance_symbol("BTCUSDT_270326", "TRADING", "USDT", Some("NEXT_QUARTER")),
            binance_symbol(
                "BTCUSD1",
                "TRADING",
                "USD1",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
            binance_symbol("BTCU", "TRADING", "U", Some(BINANCE_CONTRACT_PERPETUAL)),
            binance_symbol("ETHBTC", "TRADING", "BTC", Some(BINANCE_CONTRACT_PERPETUAL)),
            binance_symbol(
                "BTCUSD_PERP",
                "TRADING",
                "USD",
                Some(BINANCE_CONTRACT_PERPETUAL),
            ),
        ];
        let selected = Config::filter_binance_usdm_trading_futures_symbols(&symbols);
        assert_eq!(
            selected,
            [
                "BTCUSDT",
                "BTCUSDC",
                "AAPLUSDC",
                "ETHUSDT_261225",
                "BTCUSDT_270326",
                "BTCUSD1",
                "BTCU",
                "ETHBTC",
                "BTCUSD_PERP"
            ]
        );
        let adapter = BinanceAdapter::new(TradingVenue::BinanceFutures);
        assert_eq!(
            adapter.build_subscribe(&selected)[0]["params"][1],
            "btcusdc@bookTicker"
        );
        assert_eq!(
            adapter.build_trade_subscribe(&selected)[0]["params"][1],
            "btcusdc@trade"
        );
        assert_eq!(
            adapter.build_incremental_subscribe(&selected)[0]["params"][1],
            "btcusdc@depth@0ms"
        );
        let bbo_subs = adapter.build_subscribe(&selected);
        let params: Vec<&str> = bbo_subs
            .iter()
            .flat_map(|msg| {
                msg["params"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p.as_str().unwrap())
            })
            .collect();
        for symbol in &selected {
            assert!(
                params.contains(&format!("{}@bookTicker", symbol.to_ascii_lowercase()).as_str())
            );
        }
    }

    #[test]
    fn filter_binance_coin_futures_keeps_only_active_perpetual_contracts() {
        use crate::spread_pbs::{binance::BinanceAdapter, VenueAdapter};
        let symbols = vec![
            binance_symbol("BTCUSD_PERP", "TRADING", "USD", Some("PERPETUAL")),
            binance_symbol("ETHUSD_260925", "TRADING", "USD", Some("CURRENT_QUARTER")),
            binance_symbol("BNBUSD_PERP", "SETTLING", "USD", Some("PERPETUAL")),
            binance_symbol("BTCUSDT", "TRADING", "USDT", Some("PERPETUAL")),
        ];
        assert_eq!(
            Config::filter_binance_coin_trading_futures_symbols(&symbols),
            vec!["BTCUSD_PERP".to_string()]
        );
        let selected = Config::filter_binance_coin_trading_futures_symbols(&symbols);
        let adapter = BinanceAdapter::new(TradingVenue::BinanceCoinFutures);
        assert_eq!(adapter.ws_url(), "wss://dstream.binance.com/ws");
        assert_eq!(
            adapter.build_subscribe(&selected)[0]["params"][0],
            "btcusd_perp@bookTicker"
        );
        assert_eq!(
            adapter.build_trade_subscribe(&selected)[0]["params"][0],
            "btcusd_perp@trade"
        );
        assert_eq!(
            adapter.build_incremental_subscribe(&selected)[0]["params"][0],
            "btcusd_perp@depth@100ms"
        );
    }
}
