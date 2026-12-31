//! What both cross processes check before the hot thread is pinned.
use account_common::{
    binance_account_mode, bitget_auth::BitgetCredentials, bybit_auth::BybitCredentials,
    gate_auth::GateCredentials, init_binance_account_mode, okex_auth::OkexCredentials, ApiKey,
    BinanceAccountMode,
};
use anyhow::{bail, ensure, Context, Result};
use order_common::TradingVenue;
use runtime_common::{
    exchange::Exchange,
    execution_backend::{rapidx_portfolio_id, ExecBackend},
    mkt_cfg::{
        binance_um_ip_whitelist_mode_enabled, find_trade_engine_local_cfg_path,
        load_trade_engine_local_ip_config_from_toml_path, validate_binance_um_whitelist_ip_config,
        WsRouteConfig,
    },
    strategy_env::is_fair_cross,
};
use std::{env, net::IpAddr};
use trade_engine::ltp_ws::LtpCredentials;

pub struct Config {
    pub venues: Vec<TradingVenue>,
    pub ips: Vec<IpAddr>,
    #[allow(dead_code)] // engine only
    pub whitelist: Option<IpAddr>,
    #[allow(dead_code)] // engine only
    pub route: WsRouteConfig,
    /// Native Binance only; every other client reads its own variables.
    pub binance: Option<ApiKey>,
}

fn venue(exchange: &str) -> Result<TradingVenue> {
    Ok(match exchange {
        "binance" => TradingVenue::BinanceFutures,
        "bitget" => TradingVenue::BitgetFutures,
        "gate" => TradingVenue::GateFutures,
        "bybit" => TradingVenue::BybitFutures,
        "okex" => TradingVenue::OkexFutures,
        other => bail!("unsupported exchange {other}"),
    })
}

fn venues(exchanges: &[String]) -> Result<Vec<TradingVenue>> {
    let mut venues = Vec::with_capacity(exchanges.len());
    for exchange in exchanges {
        let venue = venue(exchange.trim())?;
        ensure!(!venues.contains(&venue), "{exchange} is listed twice");
        venues.push(venue);
    }
    ensure!(!venues.is_empty(), "no exchange given");
    Ok(venues)
}

pub fn exchange(venue: TradingVenue) -> Result<Exchange> {
    Exchange::from_str(venue.trade_engine_exchange()).context("unknown exchange")
}

pub fn is_rapidx(venue: TradingVenue) -> Result<bool> {
    Ok(ExecBackend::for_exchange(exchange(venue)?)? == ExecBackend::Ltp)
}

fn set(values: &[&str]) -> bool {
    values.iter().all(|value| !value.trim().is_empty())
}

impl Config {
    pub async fn load(exchanges: &[String]) -> Result<Self> {
        let namespace = env::var("IPC_NAMESPACE").unwrap_or_default();
        ensure!(
            !namespace.trim().is_empty() && !is_fair_cross(&namespace),
            "set an IPC_NAMESPACE of this environment's own"
        );
        // These select one venue for a whole process, which is wrong here.
        for key in [
            "OPEN_VENUE",
            "HEDGE_VENUE",
            "EXEC_VENUE",
            "EXEC_START_VENUE",
            "VENUE",
        ] {
            ensure!(
                env::var_os(key).is_none_or(|value| value.is_empty()),
                "unset {key}: the exchanges come from --exchanges"
            );
        }
        let venues = venues(exchanges)?;
        // The UTA account clients accept no other source for their IP.
        let path = find_trade_engine_local_cfg_path()?
            .context("trade_engine.toml not found in the working directory")?;
        let local = load_trade_engine_local_ip_config_from_toml_path(&path).await?;
        let source = path.display().to_string();
        let ips = local
            .local_ips
            .iter()
            .map(|ip| {
                ip.trim()
                    .parse()
                    .with_context(|| format!("invalid local IP {ip} in {source}"))
            })
            .collect::<Result<Vec<IpAddr>>>()?;
        ensure!(ips.len() >= 2, "{source} must list two source IPs");

        let mut binance = None;
        for venue in &venues {
            let name = venue.trade_engine_exchange();
            let complete = if is_rapidx(*venue)? {
                rapidx_portfolio_id()?;
                let key = LtpCredentials::from_env()?;
                set(&[&key.api_key, &key.secret_key])
            } else {
                match venue {
                    TradingVenue::BinanceFutures => {
                        ensure!(
                            matches!(
                                env::var("BINANCE_ACCOUNT_MODE").unwrap_or_default().trim(),
                                "STANDARD" | "UNIFIED"
                            ),
                            "BINANCE_ACCOUNT_MODE must be STANDARD or UNIFIED"
                        );
                        init_binance_account_mode("cross");
                        let read = |key: &str| {
                            env::var(key)
                                .map(|value| value.trim().to_owned())
                                .with_context(|| format!("{key} is not set"))
                        };
                        let account = ApiKey {
                            name: "cross".into(),
                            key: read("BINANCE_API_KEY")?,
                            secret: read("BINANCE_API_SECRET")?,
                        };
                        let complete = set(&[&account.key, &account.secret]);
                        binance = Some(account);
                        complete
                    }
                    TradingVenue::BitgetFutures => {
                        let key = BitgetCredentials::from_env()?;
                        set(&[&key.api_key, &key.secret_key, &key.passphrase])
                    }
                    TradingVenue::GateFutures => {
                        let key = GateCredentials::from_env()?;
                        set(&[&key.api_key, &key.secret_key])
                    }
                    TradingVenue::BybitFutures => {
                        let key = BybitCredentials::from_env()?;
                        set(&[&key.api_key, &key.secret_key])
                    }
                    TradingVenue::OkexFutures => {
                        let key = OkexCredentials::from_env()?;
                        set(&[&key.api_key, &key.secret_key, &key.passphrase])
                    }
                    _ => bail!("unsupported exchange {name}"),
                }
            };
            ensure!(complete, "empty {name} credentials");
        }

        let use_whitelist = binance.is_some() && binance_um_ip_whitelist_mode_enabled();
        validate_binance_um_whitelist_ip_config(
            &local.local_ips,
            local.binance_um_whitelist_ip.as_deref(),
            use_whitelist,
            &source,
            "cross",
        );
        let whitelist = match local.binance_um_whitelist_ip.as_deref() {
            Some(ip) if use_whitelist => Some(ip.trim().parse().context("whitelist IP")?),
            _ => None,
        };
        Ok(Self {
            venues,
            ips,
            whitelist,
            route: local.ws_route,
            binance,
        })
    }

    /// Native Binance UM accounts in STANDARD mode pay fees in BNB.
    #[allow(dead_code)] // engine only
    pub fn needs_fee_burn(&self) -> bool {
        self.binance.is_some() && binance_account_mode() == BinanceAccountMode::Standard
    }

    /// Logged by both processes; never contains a key.
    pub fn describe(&self) -> Result<String> {
        let mut out = String::new();
        for venue in &self.venues {
            let backend = if is_rapidx(*venue)? {
                "rapidx"
            } else {
                "native"
            };
            out += &format!("{}({backend}) ", venue.trade_engine_exchange());
        }
        Ok(format!(
            "{}IPs={:?} namespace={}",
            out,
            self.ips,
            env::var("IPC_NAMESPACE").unwrap_or_default()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_list_is_checked() {
        let list =
            |names: &[&str]| venues(&names.iter().map(|n| n.to_string()).collect::<Vec<_>>());
        assert_eq!(
            list(&["binance", " okex"]).unwrap(),
            [TradingVenue::BinanceFutures, TradingVenue::OkexFutures]
        );
        for bad in [&["gate", "gate"][..], &["okx"], &[]] {
            assert!(list(bad).is_err());
        }
    }
}
