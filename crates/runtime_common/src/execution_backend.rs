use crate::exchange::Exchange;
use anyhow::{bail, Context, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecBackend {
    Native,
    Ltp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RapidXCashBusinessType {
    Spot,
    Margin,
}

impl RapidXCashBusinessType {
    pub fn resolve(value: &str) -> Result<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "" | "MARGIN" => Ok(Self::Margin),
            "SPOT" => Ok(Self::Spot),
            _ => bail!("invalid RapidX Binance cash business type; expected SPOT or MARGIN"),
        }
    }
}

pub fn rapidx_binance_cash_business_type() -> Result<RapidXCashBusinessType> {
    RapidXCashBusinessType::resolve(
        &std::env::var("RAPIDX_BINANCE_CASH_BUSINESS_TYPE").unwrap_or_default(),
    )
}

pub fn rapidx_exec_loan_disabled(exchange: Exchange) -> Result<bool> {
    let disabled = match std::env::var("RAPIDX_EXEC_DISABLE_LOAN") {
        Ok(value) => parse_rapidx_exec_disable_loan(value.trim())?,
        Err(std::env::VarError::NotPresent) => false,
        Err(err) => return Err(err).context("invalid RAPIDX_EXEC_DISABLE_LOAN"),
    };
    if disabled {
        anyhow::ensure!(
            exchange == Exchange::Binance,
            "RAPIDX_EXEC_DISABLE_LOAN requires RapidX Binance Exec"
        );
        anyhow::ensure!(
            rapidx_binance_cash_business_type()? == RapidXCashBusinessType::Spot,
            "RAPIDX_EXEC_DISABLE_LOAN requires RAPIDX_BINANCE_CASH_BUSINESS_TYPE=SPOT"
        );
    }
    Ok(disabled)
}

fn parse_rapidx_exec_disable_loan(value: &str) -> Result<bool> {
    match value {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => bail!("RAPIDX_EXEC_DISABLE_LOAN must be 0 or 1"),
    }
}

impl ExecBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Ltp => "ltp",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "native" | "exchange" | "direct" => Ok(Self::Native),
            "ltp" | "rapidx" | "liquidity" | "liquiditytech" => Ok(Self::Ltp),
            _ => bail!("invalid execution backend; expected native or rapidx"),
        }
    }

    pub fn resolve(exchange: Exchange, default: &str, mapping: &str) -> Result<Self> {
        let default = Self::parse(default)?;
        let mut wildcard = None;
        let mut specific = None;
        for entry in mapping.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (key, value) = entry
                .split_once('=')
                .context("backend map requires exchange=backend")?;
            let value = Self::parse(value)?;
            let key = key.trim().to_ascii_lowercase();
            if key == "*" {
                if wildcard.replace(value).is_some() {
                    bail!("duplicate wildcard backend mapping");
                }
            } else {
                if !matches!(
                    key.as_str(),
                    "binance" | "okex" | "bybit" | "bitget" | "gate" | "hyperliquid" | "cqg"
                ) {
                    bail!("unknown exchange in execution backend map");
                }
                if key == exchange.as_str() && specific.replace(value).is_some() {
                    bail!("duplicate exchange backend mapping");
                }
            }
        }
        let backend = specific.or(wildcard).unwrap_or(default);
        if !backend.supports_exchange(exchange) {
            bail!(
                "execution backend {} does not support {}",
                backend.as_str(),
                exchange
            );
        }
        Ok(backend)
    }

    pub fn for_exchange(exchange: Exchange) -> Result<Self> {
        Self::resolve(
            exchange,
            &std::env::var("TRADE_ENGINE_EXEC_BACKEND").unwrap_or_default(),
            &std::env::var("TRADE_ENGINE_EXEC_BACKEND_MAP").unwrap_or_default(),
        )
    }

    pub fn supports_exchange(self, exchange: Exchange) -> bool {
        match self {
            Self::Native => true,
            Self::Ltp => matches!(exchange, Exchange::Binance | Exchange::Okex),
        }
    }
}

pub fn rapidx_portfolio_id() -> Result<String> {
    let value = std::env::var("LTP_PORTFOLIO_ID")
        .context("LTP_PORTFOLIO_ID is required for RapidX account binding")?;
    validate_portfolio_id(&value)?;
    Ok(value)
}

pub fn validate_portfolio_id(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 64 || !value.bytes().all(|b| b.is_ascii_digit()) {
        bail!("RapidX portfolio ID must contain 1..64 ASCII digits");
    }
    Ok(())
}

pub fn account_stream_slug(exchange: Exchange) -> Result<String> {
    match ExecBackend::for_exchange(exchange)? {
        ExecBackend::Native => Ok(exchange.as_str().to_string()),
        ExecBackend::Ltp => Ok(format!(
            "rapidx_{}_{}",
            exchange.as_str(),
            rapidx_portfolio_id()?
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cqg_uses_native_backend() {
        assert!(ExecBackend::Native.supports_exchange(Exchange::Cqg));
        assert!(!ExecBackend::Ltp.supports_exchange(Exchange::Cqg));
        assert_eq!(
            ExecBackend::resolve(Exchange::Cqg, "ltp", "cqg=native").unwrap(),
            ExecBackend::Native
        );
        let ltp = ExecBackend::resolve(Exchange::Cqg, "native", "*=ltp").unwrap_err();
        assert_eq!(
            ltp.to_string(),
            "execution backend ltp does not support cqg"
        );
    }

    #[test]
    fn backend_configuration_fails_closed() {
        assert!(ExecBackend::resolve(Exchange::Binance, "typo", "").is_err());
        assert!(ExecBackend::resolve(Exchange::Binance, "native", "binance=typo").is_err());
        assert!(ExecBackend::resolve(Exchange::Gate, "rapidx", "").is_err());
        assert!(ExecBackend::resolve(Exchange::Binance, "native", "binnance=rapidx").is_err());
    }
    #[test]
    fn specific_source_precedes_wildcard_regardless_of_order() {
        for map in ["*=native,binance=rapidx", "binance=rapidx,*=native"] {
            assert_eq!(
                ExecBackend::resolve(Exchange::Binance, "native", map).unwrap(),
                ExecBackend::Ltp
            );
        }
        assert!(validate_portfolio_id("../account").is_err());
        assert!(validate_portfolio_id("").is_err());
        assert!(validate_portfolio_id("1702884522340000").is_ok());
    }

    #[test]
    fn rapidx_binance_cash_business_defaults_to_margin_and_validates() {
        assert_eq!(
            RapidXCashBusinessType::resolve("").unwrap(),
            RapidXCashBusinessType::Margin
        );
        assert_eq!(
            RapidXCashBusinessType::resolve("  ").unwrap(),
            RapidXCashBusinessType::Margin
        );
        assert_eq!(
            RapidXCashBusinessType::resolve("spot").unwrap(),
            RapidXCashBusinessType::Spot
        );
        assert_eq!(
            RapidXCashBusinessType::resolve("margin").unwrap(),
            RapidXCashBusinessType::Margin
        );
        assert!(RapidXCashBusinessType::resolve("perp").is_err());
    }

    #[test]
    fn rapidx_exec_disable_loan_requires_an_explicit_value() {
        assert!(!parse_rapidx_exec_disable_loan("0").unwrap());
        assert!(parse_rapidx_exec_disable_loan("1").unwrap());
        assert!(parse_rapidx_exec_disable_loan("").is_err());
        assert!(parse_rapidx_exec_disable_loan("disabled").is_err());
    }
}
