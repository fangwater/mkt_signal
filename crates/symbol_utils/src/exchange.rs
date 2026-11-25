use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ValueEnum, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum Exchange {
    Binance = 1,
    Okex = 2,
    Bybit = 3,
    Bitget = 4,
    Gate = 5,
    Hyperliquid = 6,
    Aster = 7,
    Cqg = 8,
}

impl Exchange {
    pub fn as_str(&self) -> &str {
        match self {
            Exchange::Binance => "binance",
            Exchange::Okex => "okex",
            Exchange::Bybit => "bybit",
            Exchange::Bitget => "bitget",
            Exchange::Gate => "gate",
            Exchange::Hyperliquid => "hyperliquid",
            Exchange::Aster => "aster",
            Exchange::Cqg => "cqg",
        }
    }

    /// 从字符串解析 Exchange
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "binance" => Some(Exchange::Binance),
            "okex" => Some(Exchange::Okex),
            "bybit" => Some(Exchange::Bybit),
            "bitget" => Some(Exchange::Bitget),
            "gate" => Some(Exchange::Gate),
            "hyperliquid" => Some(Exchange::Hyperliquid),
            "aster" => Some(Exchange::Aster),
            "cqg" => Some(Exchange::Cqg),
            _ => None,
        }
    }

    /// 从 u8 转换为 Exchange
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Exchange::Binance),
            2 => Some(Exchange::Okex),
            3 => Some(Exchange::Bybit),
            4 => Some(Exchange::Bitget),
            5 => Some(Exchange::Gate),
            6 => Some(Exchange::Hyperliquid),
            7 => Some(Exchange::Aster),
            8 => Some(Exchange::Cqg),
            _ => None,
        }
    }

    /// 转换为 u8
    pub fn to_u8(self) -> u8 {
        self as u8
    }
}

impl Display for Exchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cqg_exchange_round_trips() {
        assert_eq!(Exchange::Cqg.as_str(), "cqg");
        assert_eq!(Exchange::from_str("cqg"), Some(Exchange::Cqg));
        assert_eq!(
            Exchange::from_u8(Exchange::Cqg.to_u8()),
            Some(Exchange::Cqg)
        );
        assert_eq!(serde_json::to_string(&Exchange::Cqg).unwrap(), "\"cqg\"");
        assert_eq!(
            serde_json::from_str::<Exchange>("\"cqg\"").unwrap(),
            Exchange::Cqg
        );
    }
}
