use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::convert::TryFrom;

/// Canonical venue component for spread_pbs market-data IPC, including test/proxy roots.
pub fn market_data_pub_slug(venue_slug: &str) -> &str {
    match venue_slug {
        "binance-coin-futures" => "binance-futures",
        other => other,
    }
}

/// Trading venue across exchange and market type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ValueEnum)]
#[repr(u8)]
#[serde(rename_all = "snake_case")]
pub enum TradingVenue {
    BinanceMargin = 0,
    BinanceFutures = 1,
    OkexMargin = 2,
    OkexFutures = 3,
    BybitMargin = 4,
    BybitFutures = 5,
    BitgetMargin = 6,
    BitgetFutures = 7,
    GateMargin = 8,
    GateFutures = 9,
    AsterMargin = 10,
    AsterFutures = 11,
    HyperliquidMargin = 12,
    HyperliquidFutures = 13,
    /// Binance COIN-M delivery futures (`dapi`), including perpetual contracts.
    BinanceCoinFutures = 14,
    /// Bitget UTA coin-margined inverse futures (`COIN-FUTURES`).
    BitgetCoinFutures = 15,
    /// Domestic (China) futures exchanges; codes start at 64 so the crypto
    /// range can grow without renumbering.
    CffexFutures = 64,
    ShfeFutures = 65,
    IneFutures = 66,
    DceFutures = 67,
    CzceFutures = 68,
    GfexFutures = 69,
    /// US futures listing venues reached through CQG.
    CmeFutures = 80,
    CbotFutures = 81,
    NymexFutures = 82,
    ComexFutures = 83,
    /// SSE and SZSE stocks and funds in one account; symbols are `SSE:600000`.
    CnEquity = 90,
}

impl TradingVenue {
    pub fn trade_engine_exchange(&self) -> &'static str {
        match self {
            TradingVenue::BinanceMargin
            | TradingVenue::BinanceFutures
            | TradingVenue::BinanceCoinFutures => "binance",
            TradingVenue::OkexMargin | TradingVenue::OkexFutures => "okex",
            TradingVenue::BybitMargin | TradingVenue::BybitFutures => "bybit",
            TradingVenue::BitgetMargin
            | TradingVenue::BitgetFutures
            | TradingVenue::BitgetCoinFutures => "bitget",
            TradingVenue::GateMargin | TradingVenue::GateFutures => "gate",
            TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => "hyperliquid",
            TradingVenue::AsterMargin | TradingVenue::AsterFutures => "aster",
            TradingVenue::CffexFutures => "cffex",
            TradingVenue::ShfeFutures => "shfe",
            TradingVenue::IneFutures => "ine",
            TradingVenue::DceFutures => "dce",
            TradingVenue::CzceFutures => "czce",
            TradingVenue::GfexFutures => "gfex",
            TradingVenue::CmeFutures
            | TradingVenue::CbotFutures
            | TradingVenue::NymexFutures
            | TradingVenue::ComexFutures => "cqg",
            TradingVenue::CnEquity => "emt",
        }
    }

    pub fn data_pub_slug(&self) -> &'static str {
        match self {
            TradingVenue::BinanceMargin => "binance-margin",
            TradingVenue::BinanceFutures => "binance-futures",
            TradingVenue::BinanceCoinFutures => "binance-coin-futures",
            TradingVenue::OkexMargin => "okex-margin",
            TradingVenue::OkexFutures => "okex-futures",
            TradingVenue::BybitMargin => "bybit-margin",
            TradingVenue::BybitFutures => "bybit-futures",
            TradingVenue::BitgetMargin => "bitget-margin",
            TradingVenue::BitgetFutures => "bitget-futures",
            TradingVenue::BitgetCoinFutures => "bitget-coin-futures",
            TradingVenue::GateMargin => "gate-margin",
            TradingVenue::GateFutures => "gate-futures",
            TradingVenue::AsterMargin => "aster-margin",
            TradingVenue::AsterFutures => "aster-futures",
            TradingVenue::HyperliquidMargin => "hyperliquid-margin",
            TradingVenue::HyperliquidFutures => "hyperliquid-futures",
            TradingVenue::CffexFutures => "cffex-futures",
            TradingVenue::ShfeFutures => "shfe-futures",
            TradingVenue::IneFutures => "ine-futures",
            TradingVenue::DceFutures => "dce-futures",
            TradingVenue::CzceFutures => "czce-futures",
            TradingVenue::GfexFutures => "gfex-futures",
            TradingVenue::CmeFutures => "cme-futures",
            TradingVenue::CbotFutures => "cbot-futures",
            TradingVenue::NymexFutures => "nymex-futures",
            TradingVenue::ComexFutures => "comex-futures",
            TradingVenue::CnEquity => "cn-equity",
        }
    }

    pub fn describe_u8(value: u8) -> String {
        Self::from_u8(value)
            .map(|venue| format!("{:?}", venue))
            .unwrap_or_else(|| format!("Unknown({})", value))
    }

    /// Binance USD-M and COIN-M share the same public market-data services.
    pub fn market_data_pub_slug(&self) -> &'static str {
        market_data_pub_slug(self.data_pub_slug())
    }

    /// Recover the native market from an uppercase symbol on a combined Binance feed.
    /// Quantities remain in the source market's units (COIN-M contract counts).
    pub fn market_data_venue_for_symbol(self, symbol: &str) -> Self {
        match self {
            Self::BinanceFutures | Self::BinanceCoinFutures => {
                let delivery_root = symbol.len().checked_sub(6).and_then(|end| {
                    let date = symbol.get(end..)?;
                    date.bytes()
                        .all(|b| b.is_ascii_digit())
                        .then(|| symbol[..end].trim_end_matches('_'))
                });
                if symbol.ends_with("USD")
                    || symbol.ends_with("USD_PERP")
                    || symbol.ends_with("USDPERP")
                    || delivery_root.is_some_and(|root| root.ends_with("USD"))
                {
                    Self::BinanceCoinFutures
                } else {
                    Self::BinanceFutures
                }
            }
            _ => self,
        }
    }

    pub fn to_u8(self) -> u8 {
        self as u8
    }

    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(TradingVenue::BinanceMargin),
            1 => Some(TradingVenue::BinanceFutures),
            2 => Some(TradingVenue::OkexMargin),
            3 => Some(TradingVenue::OkexFutures),
            4 => Some(TradingVenue::BybitMargin),
            5 => Some(TradingVenue::BybitFutures),
            6 => Some(TradingVenue::BitgetMargin),
            7 => Some(TradingVenue::BitgetFutures),
            8 => Some(TradingVenue::GateMargin),
            9 => Some(TradingVenue::GateFutures),
            10 => Some(TradingVenue::AsterMargin),
            11 => Some(TradingVenue::AsterFutures),
            12 => Some(TradingVenue::HyperliquidMargin),
            13 => Some(TradingVenue::HyperliquidFutures),
            14 => Some(TradingVenue::BinanceCoinFutures),
            15 => Some(TradingVenue::BitgetCoinFutures),
            64 => Some(TradingVenue::CffexFutures),
            65 => Some(TradingVenue::ShfeFutures),
            66 => Some(TradingVenue::IneFutures),
            67 => Some(TradingVenue::DceFutures),
            68 => Some(TradingVenue::CzceFutures),
            69 => Some(TradingVenue::GfexFutures),
            80 => Some(TradingVenue::CmeFutures),
            81 => Some(TradingVenue::CbotFutures),
            82 => Some(TradingVenue::NymexFutures),
            83 => Some(TradingVenue::ComexFutures),
            90 => Some(TradingVenue::CnEquity),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            TradingVenue::BinanceMargin => "BinanceMargin",
            TradingVenue::BinanceFutures => "BinanceFutures",
            TradingVenue::BinanceCoinFutures => "BinanceCoinFutures",
            TradingVenue::OkexMargin => "OkexMargin",
            TradingVenue::OkexFutures => "OkexFutures",
            TradingVenue::BybitMargin => "BybitMargin",
            TradingVenue::BybitFutures => "BybitFutures",
            TradingVenue::BitgetMargin => "BitgetMargin",
            TradingVenue::BitgetFutures => "BitgetFutures",
            TradingVenue::BitgetCoinFutures => "BitgetCoinFutures",
            TradingVenue::GateMargin => "GateMargin",
            TradingVenue::GateFutures => "GateFutures",
            TradingVenue::AsterMargin => "AsterMargin",
            TradingVenue::AsterFutures => "AsterFutures",
            TradingVenue::HyperliquidMargin => "HyperliquidMargin",
            TradingVenue::HyperliquidFutures => "HyperliquidFutures",
            TradingVenue::CffexFutures => "CffexFutures",
            TradingVenue::ShfeFutures => "ShfeFutures",
            TradingVenue::IneFutures => "IneFutures",
            TradingVenue::DceFutures => "DceFutures",
            TradingVenue::CzceFutures => "CzceFutures",
            TradingVenue::GfexFutures => "GfexFutures",
            TradingVenue::CmeFutures => "CmeFutures",
            TradingVenue::CbotFutures => "CbotFutures",
            TradingVenue::NymexFutures => "NymexFutures",
            TradingVenue::ComexFutures => "ComexFutures",
            TradingVenue::CnEquity => "CnEquity",
        }
    }

    pub fn exchange_name(&self) -> &'static str {
        match self {
            TradingVenue::BinanceMargin
            | TradingVenue::BinanceFutures
            | TradingVenue::BinanceCoinFutures => "binance",
            TradingVenue::OkexFutures => "okex_futures",
            TradingVenue::OkexMargin => "okex_margin",
            TradingVenue::BybitMargin => "bybit_margin",
            TradingVenue::BybitFutures => "bybit_futures",
            TradingVenue::BitgetMargin => "bitget_margin",
            TradingVenue::BitgetFutures => "bitget_futures",
            TradingVenue::BitgetCoinFutures => "bitget_coin_futures",
            TradingVenue::GateMargin => "gate_margin",
            TradingVenue::GateFutures => "gate_futures",
            TradingVenue::AsterMargin => "aster_margin",
            TradingVenue::AsterFutures => "aster_futures",
            TradingVenue::HyperliquidMargin => "hyperliquid_margin",
            TradingVenue::HyperliquidFutures => "hyperliquid_futures",
            TradingVenue::CffexFutures => "cffex_futures",
            TradingVenue::ShfeFutures => "shfe_futures",
            TradingVenue::IneFutures => "ine_futures",
            TradingVenue::DceFutures => "dce_futures",
            TradingVenue::CzceFutures => "czce_futures",
            TradingVenue::GfexFutures => "gfex_futures",
            TradingVenue::CmeFutures => "cme_futures",
            TradingVenue::CbotFutures => "cbot_futures",
            TradingVenue::NymexFutures => "nymex_futures",
            TradingVenue::ComexFutures => "comex_futures",
            TradingVenue::CnEquity => "cn_equity",
        }
    }

    pub fn venue_type(&self) -> &'static str {
        match self {
            TradingVenue::BinanceMargin => "margin",
            TradingVenue::BinanceFutures => "futures",
            TradingVenue::BinanceCoinFutures => "futures",
            TradingVenue::OkexFutures => "futures",
            TradingVenue::OkexMargin => "margin",
            TradingVenue::BybitMargin => "margin",
            TradingVenue::BitgetMargin => "margin",
            TradingVenue::BybitFutures => "futures",
            TradingVenue::BitgetFutures => "futures",
            TradingVenue::BitgetCoinFutures => "futures",
            TradingVenue::GateMargin => "margin",
            TradingVenue::GateFutures => "futures",
            TradingVenue::AsterMargin => "margin",
            TradingVenue::AsterFutures => "futures",
            TradingVenue::HyperliquidMargin => "margin",
            TradingVenue::HyperliquidFutures => "futures",
            TradingVenue::CffexFutures
            | TradingVenue::ShfeFutures
            | TradingVenue::IneFutures
            | TradingVenue::DceFutures
            | TradingVenue::CzceFutures
            | TradingVenue::GfexFutures
            | TradingVenue::CmeFutures
            | TradingVenue::CbotFutures
            | TradingVenue::NymexFutures
            | TradingVenue::ComexFutures => "futures",
            TradingVenue::CnEquity => "equity",
        }
    }

    pub fn is_futures(&self) -> bool {
        matches!(
            self,
            TradingVenue::BinanceFutures
                | TradingVenue::BinanceCoinFutures
                | TradingVenue::OkexFutures
                | TradingVenue::BitgetFutures
                | TradingVenue::BitgetCoinFutures
                | TradingVenue::BybitFutures
                | TradingVenue::GateFutures
                | TradingVenue::AsterFutures
                | TradingVenue::HyperliquidFutures
                | TradingVenue::CffexFutures
                | TradingVenue::ShfeFutures
                | TradingVenue::IneFutures
                | TradingVenue::DceFutures
                | TradingVenue::CzceFutures
                | TradingVenue::GfexFutures
                | TradingVenue::CmeFutures
                | TradingVenue::CbotFutures
                | TradingVenue::NymexFutures
                | TradingVenue::ComexFutures
        )
    }

    /// Domestic (China) futures exchange venue.
    pub fn is_domestic(&self) -> bool {
        (64..=69).contains(&self.to_u8())
    }

    /// US futures listing venue served by CQG.
    pub fn is_cqg(&self) -> bool {
        (80..=83).contains(&self.to_u8())
    }

    pub fn is_inverse_futures(&self) -> bool {
        matches!(
            self,
            TradingVenue::BinanceCoinFutures | TradingVenue::BitgetCoinFutures
        )
    }

    pub fn is_spot(&self) -> bool {
        matches!(
            self,
            TradingVenue::BinanceMargin
                | TradingVenue::OkexMargin
                | TradingVenue::BitgetMargin
                | TradingVenue::BybitMargin
                | TradingVenue::GateMargin
                | TradingVenue::AsterMargin
                | TradingVenue::HyperliquidMargin
        )
    }

    pub fn supports_pre_trade_stack(&self) -> bool {
        self.is_cqg()
            || matches!(
                self,
                TradingVenue::BinanceMargin
                    | TradingVenue::BinanceFutures
                    | TradingVenue::BinanceCoinFutures
                    | TradingVenue::OkexMargin
                    | TradingVenue::OkexFutures
                    | TradingVenue::BybitMargin
                    | TradingVenue::BybitFutures
                    | TradingVenue::BitgetMargin
                    | TradingVenue::BitgetFutures
                    | TradingVenue::BitgetCoinFutures
                    | TradingVenue::GateMargin
                    | TradingVenue::GateFutures
                    | TradingVenue::HyperliquidMargin
                    | TradingVenue::HyperliquidFutures
            )
    }
}

impl TryFrom<u8> for TradingVenue {
    type Error = String;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value).ok_or_else(|| format!("Invalid TradingVenue value: {}", value))
    }
}

impl From<TradingVenue> for u8 {
    fn from(venue: TradingVenue) -> Self {
        venue.to_u8()
    }
}

/// 从交易对符号中提取 base asset 和 quote asset
pub fn extract_assets_from_symbol(symbol: &str) -> (String, String) {
    let symbol_upper = normalize_symbol_for_internal(symbol);
    let (base, quote) = extract_assets_from_internal_symbol(&symbol_upper);
    (base.to_string(), quote.to_string())
}

/// 从已经归一化的内部 symbol key 中借用提取 base/quote，避免正常路径分配。
pub fn extract_assets_from_internal_symbol(symbol_upper: &str) -> (&str, &str) {
    split_internal_symbol_assets(symbol_upper)
}

/// 规范化为 pre_trade 内部统一使用的 symbol key。
pub fn normalize_symbol_for_internal(symbol: &str) -> String {
    let mut out = String::with_capacity(symbol.len());
    for ch in symbol.trim().chars() {
        if matches!(ch, '-' | '_' | '/') {
            continue;
        }
        for upper in ch.to_uppercase() {
            out.push(upper);
        }
    }
    if out.ends_with("SWAP") {
        out.truncate(out.len().saturating_sub("SWAP".len()));
    }
    if out.ends_with("USDPERP") {
        out.truncate(out.len() - "PERP".len());
    }
    out
}

/// Restore Binance COIN-M symbols after internal normalization removes separators.
///
/// Examples: BTCUSD -> BTCUSD_PERP, ETHUSD260925 -> ETHUSD_260925.
pub fn binance_coin_futures_symbol(symbol: &str) -> String {
    let normalized = normalize_symbol_for_internal(symbol);
    if normalized.ends_with("USD") && normalized.len() > "USD".len() {
        return format!("{normalized}_PERP");
    }
    if normalized.len() > 6 {
        let split_at = normalized.len() - 6;
        if let (Some(prefix), Some(suffix)) =
            (normalized.get(..split_at), normalized.get(split_at..))
        {
            if suffix.bytes().all(|byte| byte.is_ascii_digit()) {
                return format!("{prefix}_{suffix}");
            }
        }
    }
    normalized
}

/// Restore Bitget COIN-FUTURES symbols after internal normalization removes separators.
///
/// Example: BTCUSDCM -> BTCUSD_CM.
pub fn bitget_coin_futures_symbol(symbol: &str) -> String {
    let normalized = normalize_symbol_for_internal(symbol);
    if let Some(root) = normalized.strip_suffix("CM") {
        if root.ends_with("USD") && root.len() > "USD".len() {
            return format!("{root}_CM");
        }
    }
    if let Some(base) = normalized.strip_suffix("USDT") {
        if !base.is_empty() {
            return format!("{base}USD_CM");
        }
    }
    if normalized.ends_with("USD") && normalized.len() > "USD".len() {
        return format!("{normalized}_CM");
    }
    normalized
}

/// 根据 venue 修正符号格式。
pub fn normalize_symbol_for_venue(symbol: &str, venue: TradingVenue) -> String {
    if venue.is_cqg() || venue == TradingVenue::CnEquity {
        return symbol.to_owned();
    }
    let symbol_upper = normalize_symbol_for_internal(symbol);

    match venue {
        TradingVenue::OkexMargin => {
            let (base, quote) = extract_assets_from_internal_symbol(&symbol_upper);
            format!("{}-{}", base, quote)
        }
        TradingVenue::OkexFutures => {
            let (base, quote) = extract_assets_from_internal_symbol(&symbol_upper);
            format!("{}-{}-SWAP", base, quote)
        }
        TradingVenue::BinanceCoinFutures => binance_coin_futures_symbol(&symbol_upper),
        TradingVenue::BitgetCoinFutures => bitget_coin_futures_symbol(&symbol_upper),
        TradingVenue::BinanceMargin | TradingVenue::BinanceFutures => symbol_upper,
        _ => symbol_upper,
    }
}

pub fn okex_inst_id_from_symbol(symbol: &str, venue: TradingVenue) -> Result<String, String> {
    let symbol_upper = symbol.to_uppercase();

    if symbol_upper.contains('-') {
        return match venue {
            TradingVenue::OkexMargin => Ok(symbol_upper.replace("-SWAP", "")),
            TradingVenue::OkexFutures => {
                if symbol_upper.ends_with("-SWAP") {
                    Ok(symbol_upper)
                } else {
                    Ok(format!("{symbol_upper}-SWAP"))
                }
            }
            _ => Err(format!("venue {:?} not okex", venue)),
        };
    }

    let (base, quote) = extract_assets_from_symbol(&symbol_upper);
    match venue {
        TradingVenue::OkexMargin => Ok(format!("{base}-{quote}")),
        TradingVenue::OkexFutures => Ok(format!("{base}-{quote}-SWAP")),
        _ => Err(format!("venue {:?} not okex", venue)),
    }
}

pub fn gate_currency_pair_from_symbol(symbol: &str) -> String {
    let mut upper = symbol.to_ascii_uppercase();
    if upper.contains("-SWAP") {
        upper = upper.replace("-SWAP", "");
    }
    if upper.contains('_') {
        return upper;
    }
    if upper.contains('-') {
        return upper.replace('-', "_");
    }
    let (base, quote) = extract_assets_from_symbol(&upper);
    format!("{base}_{quote}")
}

/// 生成 min-qty/filter 表使用的 symbol key。
pub fn min_qty_symbol_key(venue: TradingVenue, symbol: &str) -> String {
    match venue {
        TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
            symbol.to_uppercase().replace("-SWAP", "").replace('-', "")
        }
        TradingVenue::GateMargin | TradingVenue::GateFutures => {
            symbol.to_uppercase().replace(['_', '-'], "")
        }
        TradingVenue::BinanceCoinFutures => binance_coin_futures_symbol(symbol),
        TradingVenue::BitgetCoinFutures => bitget_coin_futures_symbol(symbol),
        venue if venue.is_cqg() || venue == TradingVenue::CnEquity => symbol.to_owned(),
        _ => symbol.to_uppercase(),
    }
}

/// Resolves the small, explicit set of Hyperliquid spot token aliases used by
/// HyperCore/UI to the corresponding perpetual base name.
///
/// This intentionally does not remove a leading `U` in general: names such as
/// `UPUMP`, `UMON`, `UNIT`, and `USDE` are distinct assets. If Hyperliquid lists
/// both the alias target and its wrapped name, the wrapped name is retained to
/// avoid collapsing two spot assets into one internal symbol.
#[derive(Debug, Clone)]
pub struct HyperliquidSpotBaseResolver {
    raw_bases: HashSet<String>,
}

impl HyperliquidSpotBaseResolver {
    pub fn new<I, S>(raw_bases: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            raw_bases: raw_bases
                .into_iter()
                .map(|base| base.as_ref().trim().to_ascii_uppercase())
                .collect(),
        }
    }

    pub fn canonical_base(&self, raw_base: &str) -> String {
        let normalized = raw_base.trim().to_ascii_uppercase();
        let Some(target) = hyperliquid_spot_alias_target(&normalized) else {
            return normalized;
        };
        if self.raw_bases.contains(target) {
            normalized
        } else {
            target.to_string()
        }
    }
}

fn hyperliquid_spot_alias_target(raw_base: &str) -> Option<&'static str> {
    match raw_base {
        "UBTC" => Some("BTC"),
        "UETH" => Some("ETH"),
        "USOL" => Some("SOL"),
        _ => None,
    }
}

fn split_internal_symbol_assets(symbol_upper: &str) -> (&str, &str) {
    const QUOTE_ASSETS: [&str; 7] = ["USDT", "USDC", "BUSD", "FDUSD", "BIDR", "TRY", "USD"];

    let contract_root = if let Some(root) = symbol_upper.strip_suffix("CM") {
        if root.ends_with("USD") && root.len() > "USD".len() {
            root
        } else {
            symbol_upper
        }
    } else if let Some(root) = symbol_upper.strip_suffix("PERP") {
        root
    } else if symbol_upper.len() > 6
        && symbol_upper
            .get(symbol_upper.len() - 6..)
            .is_some_and(|suffix| suffix.bytes().all(|byte| byte.is_ascii_digit()))
    {
        symbol_upper
            .get(..symbol_upper.len() - 6)
            .unwrap_or(symbol_upper)
    } else {
        symbol_upper
    };

    for quote in QUOTE_ASSETS {
        if contract_root.ends_with(quote) && contract_root.len() > quote.len() {
            let base = &contract_root[..contract_root.len() - quote.len()];
            return (base, quote);
        }
    }

    (symbol_upper, "USDT")
}

/// Pattern for every domestic (China) venue, futures and equities, for crypto-only tables
/// that domestic execution never reaches: `domestic_venues!() => ...`.
#[macro_export]
macro_rules! domestic_venues {
    () => {
        $crate::TradingVenue::CffexFutures
            | $crate::TradingVenue::ShfeFutures
            | $crate::TradingVenue::IneFutures
            | $crate::TradingVenue::DceFutures
            | $crate::TradingVenue::CzceFutures
            | $crate::TradingVenue::GfexFutures
            | $crate::TradingVenue::CnEquity
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combined_binance_market_data_retains_native_contract_identity() {
        for source in [
            TradingVenue::BinanceFutures,
            TradingVenue::BinanceCoinFutures,
        ] {
            assert_eq!(source.market_data_pub_slug(), "binance-futures");
            for symbol in ["BTCUSDT", "BTCUSDC", "BTCUSDT_261225"] {
                assert_eq!(
                    source.market_data_venue_for_symbol(symbol),
                    TradingVenue::BinanceFutures
                );
            }
            for symbol in [
                "BTCUSD",
                "BTCUSD_PERP",
                "BTCUSDPERP",
                "ETHUSD_261225",
                "ETHUSD261225",
            ] {
                assert_eq!(
                    source.market_data_venue_for_symbol(symbol),
                    TradingVenue::BinanceCoinFutures
                );
            }
        }
        assert_eq!(
            TradingVenue::BinanceCoinFutures.data_pub_slug(),
            "binance-coin-futures"
        );
        assert_eq!(
            TradingVenue::BitgetCoinFutures.market_data_pub_slug(),
            "bitget-coin-futures"
        );
        assert_eq!(
            TradingVenue::BinanceMargin.market_data_venue_for_symbol("BTCUSDC"),
            TradingVenue::BinanceMargin
        );
    }

    #[test]
    fn test_extract_assets_from_symbol() {
        assert_eq!(
            extract_assets_from_symbol("BTCUSDT"),
            ("BTC".to_string(), "USDT".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("ETHUSDC"),
            ("ETH".to_string(), "USDC".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("aptusdt"),
            ("APT".to_string(), "USDT".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("apt-usdt-swap"),
            ("APT".to_string(), "USDT".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("BTCUSD_PERP"),
            ("BTC".to_string(), "USD".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("ETHUSD_260925"),
            ("ETH".to_string(), "USD".to_string())
        );
        assert_eq!(
            extract_assets_from_symbol("BTCUSD_CM"),
            ("BTC".to_string(), "USD".to_string())
        );
    }

    #[test]
    fn test_normalize_symbol_for_internal() {
        assert_eq!(normalize_symbol_for_internal("APTUSDT"), "APTUSDT");
        assert_eq!(normalize_symbol_for_internal("APT-USDT"), "APTUSDT");
        assert_eq!(normalize_symbol_for_internal("APT_USDT"), "APTUSDT");
        assert_eq!(normalize_symbol_for_internal("APT-USDT-SWAP"), "APTUSDT");
        assert_eq!(normalize_symbol_for_internal("apt/usdt/swap"), "APTUSDT");
    }

    #[test]
    fn test_min_qty_symbol_key() {
        assert_eq!(
            min_qty_symbol_key(TradingVenue::OkexFutures, "APT-USDT-SWAP"),
            "APTUSDT"
        );
        assert_eq!(
            min_qty_symbol_key(TradingVenue::GateFutures, "APT_USDT"),
            "APTUSDT"
        );
        assert_eq!(
            min_qty_symbol_key(TradingVenue::BinanceFutures, "APTUSDT"),
            "APTUSDT"
        );
        assert_eq!(
            min_qty_symbol_key(TradingVenue::BinanceCoinFutures, "BTCUSDPERP"),
            "BTCUSD_PERP"
        );
        assert_eq!(
            min_qty_symbol_key(TradingVenue::BinanceCoinFutures, "ETHUSD260925"),
            "ETHUSD_260925"
        );
        assert_eq!(
            min_qty_symbol_key(TradingVenue::BitgetCoinFutures, "BTCUSDCM"),
            "BTCUSD_CM"
        );
    }

    #[test]
    fn hyperliquid_spot_aliases_are_explicit_and_collision_safe() {
        let resolver = HyperliquidSpotBaseResolver::new([
            "UBTC", "UETH", "USOL", "UPUMP", "UMON", "UNIT", "USDE",
        ]);
        assert_eq!(resolver.canonical_base("UBTC"), "BTC");
        assert_eq!(resolver.canonical_base("ueth"), "ETH");
        assert_eq!(resolver.canonical_base("USOL"), "SOL");
        assert_eq!(resolver.canonical_base("UPUMP"), "UPUMP");
        assert_eq!(resolver.canonical_base("UMON"), "UMON");
        assert_eq!(resolver.canonical_base("UNIT"), "UNIT");
        assert_eq!(resolver.canonical_base("USDE"), "USDE");

        let collision = HyperliquidSpotBaseResolver::new(["BTC", "UBTC"]);
        assert_eq!(collision.canonical_base("BTC"), "BTC");
        assert_eq!(collision.canonical_base("UBTC"), "UBTC");
    }

    #[test]
    fn test_normalize_symbol_for_binance_coin_futures() {
        assert_eq!(normalize_symbol_for_internal("btcUSD_perp"), "BTCUSD");
        assert_eq!(normalize_symbol_for_internal("BTCUSDPERP"), "BTCUSD");
        assert_eq!(normalize_symbol_for_internal("BTCUSDC"), "BTCUSDC");
        assert_eq!(normalize_symbol_for_internal("BTCUSDT"), "BTCUSDT");
        assert_eq!(
            normalize_symbol_for_venue("BTCUSD", TradingVenue::BinanceCoinFutures),
            "BTCUSD_PERP"
        );
        assert_eq!(
            normalize_symbol_for_venue("BTCUSD_PERP", TradingVenue::BinanceCoinFutures),
            "BTCUSD_PERP"
        );
        assert_eq!(
            normalize_symbol_for_venue("ETHUSD260925", TradingVenue::BinanceCoinFutures),
            "ETHUSD_260925"
        );
    }

    #[test]
    fn test_normalize_symbol_for_bitget_coin_futures() {
        assert_eq!(bitget_coin_futures_symbol("BTCUSDCM"), "BTCUSD_CM");
        assert_eq!(bitget_coin_futures_symbol("btc-usd_cm"), "BTCUSD_CM");
        assert_eq!(bitget_coin_futures_symbol("BTCUSDT"), "BTCUSD_CM");
        assert_eq!(
            normalize_symbol_for_venue("BTCUSD_CM", TradingVenue::BitgetCoinFutures),
            "BTCUSD_CM"
        );
    }

    #[test]
    fn test_normalize_symbol_for_okex_margin() {
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT-SWAP", TradingVenue::OkexMargin),
            "APT-USDT"
        );
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT", TradingVenue::OkexMargin),
            "APT-USDT"
        );
        assert_eq!(
            normalize_symbol_for_venue("APTUSDT", TradingVenue::OkexMargin),
            "APT-USDT"
        );
    }

    #[test]
    fn test_normalize_symbol_for_okex_futures() {
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT-SWAP", TradingVenue::OkexFutures),
            "APT-USDT-SWAP"
        );
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT", TradingVenue::OkexFutures),
            "APT-USDT-SWAP"
        );
        assert_eq!(
            normalize_symbol_for_venue("APTUSDT", TradingVenue::OkexFutures),
            "APT-USDT-SWAP"
        );
    }

    #[test]
    fn test_normalize_symbol_for_binance() {
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT-SWAP", TradingVenue::BinanceMargin),
            "APTUSDT"
        );
        assert_eq!(
            normalize_symbol_for_venue("APT-USDT", TradingVenue::BinanceMargin),
            "APTUSDT"
        );
        assert_eq!(
            normalize_symbol_for_venue("APTUSDT", TradingVenue::BinanceMargin),
            "APTUSDT"
        );
    }

    #[test]
    fn test_okex_inst_id_from_symbol() {
        assert_eq!(
            okex_inst_id_from_symbol("APTUSDT", TradingVenue::OkexMargin).unwrap(),
            "APT-USDT"
        );
        assert_eq!(
            okex_inst_id_from_symbol("APT-USDT", TradingVenue::OkexFutures).unwrap(),
            "APT-USDT-SWAP"
        );
        assert_eq!(
            okex_inst_id_from_symbol("APT-USDT-SWAP", TradingVenue::OkexFutures).unwrap(),
            "APT-USDT-SWAP"
        );
    }

    #[test]
    fn test_gate_currency_pair_from_symbol() {
        assert_eq!(gate_currency_pair_from_symbol("CCUSDT"), "CC_USDT");
        assert_eq!(gate_currency_pair_from_symbol("CC-USDT"), "CC_USDT");
        assert_eq!(gate_currency_pair_from_symbol("CC_USDT"), "CC_USDT");
        assert_eq!(gate_currency_pair_from_symbol("CC-USDT-SWAP"), "CC_USDT");
    }
}

#[cfg(test)]
mod cqg_tests {
    use super::*;

    #[test]
    fn cqg_venues_round_trip_and_preserve_symbols() {
        for (code, venue, name, slug, serde_name) in [
            (
                80,
                TradingVenue::CmeFutures,
                "CmeFutures",
                "cme-futures",
                "cme_futures",
            ),
            (
                81,
                TradingVenue::CbotFutures,
                "CbotFutures",
                "cbot-futures",
                "cbot_futures",
            ),
            (
                82,
                TradingVenue::NymexFutures,
                "NymexFutures",
                "nymex-futures",
                "nymex_futures",
            ),
            (
                83,
                TradingVenue::ComexFutures,
                "ComexFutures",
                "comex-futures",
                "comex_futures",
            ),
        ] {
            assert_eq!(TradingVenue::from_u8(code), Some(venue));
            assert_eq!(TradingVenue::try_from(code), Ok(venue));
            assert_eq!(venue.to_u8(), code);
            assert_eq!(venue.as_str(), name);
            assert_eq!(TradingVenue::describe_u8(code), name);
            assert_eq!(TradingVenue::from_str(slug, false), Ok(venue));
            assert_eq!(venue.data_pub_slug(), slug);
            assert_eq!(venue.market_data_pub_slug(), slug);
            assert_eq!(venue.exchange_name(), serde_name);
            assert_eq!(venue.trade_engine_exchange(), "cqg");
            assert_eq!(venue.venue_type(), "futures");
            assert!(venue.is_futures() && venue.is_cqg());
            assert!(
                !venue.is_spot() && !venue.is_inverse_futures() && venue.supports_pre_trade_stack()
            );
            assert_eq!(venue.market_data_venue_for_symbol("FOOUSD"), venue);
            assert_eq!(normalize_symbol_for_venue("eP-Z_26", venue), "eP-Z_26");
            assert_eq!(min_qty_symbol_key(venue, "eP-Z_26"), "eP-Z_26");
            let serialized = serde_json::to_string(&venue).unwrap();
            assert_eq!(serialized, format!("\"{serde_name}\""));
            assert_eq!(
                serde_json::from_str::<TradingVenue>(&serialized).unwrap(),
                venue
            );
        }
        for code in 0..=u8::MAX {
            if let Some(venue) = TradingVenue::from_u8(code) {
                assert_eq!(venue.is_domestic(), (64..=69).contains(&code));
            }
        }
    }
}
