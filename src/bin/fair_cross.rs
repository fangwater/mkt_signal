//! The default mode never starts exchange clients or reads account credentials.
mod binance_account_monitor;
mod bitget_account_monitor;
mod gate_account_monitor;
#[path = "fair_cross/paper.rs"]
mod paper;
mod rapidx_account_monitor;
#[path = "fair_cross/supervisor.rs"]
mod supervisor;

use account_common::{bitget_auth::BitgetCredentials, gate_auth::GateCredentials, ApiKey};
use anyhow::{ensure, Context, Result};
use clap::Parser;
use order_common::TradingVenue;
use runtime_common::{
    exchange::Exchange,
    execution_backend::{rapidx_portfolio_id, ExecBackend},
    mkt_cfg::{
        binance_um_ip_whitelist_mode_enabled,
        load_trade_engine_local_ip_config_preferring_trade_engine,
        validate_binance_um_whitelist_ip_config, WsRouteConfig,
    },
    strategy_env::valid_fair_cross_instance,
};
use std::{env, net::IpAddr, path::PathBuf, sync::Arc};
use tokio::signal::unix::{signal, SignalKind};
use tokio_util::sync::CancellationToken;
use trade_engine::TradeEngine;

#[derive(Parser)]
#[command(about = "Three-venue TradFi fair-value arbitrage. Offline by default.")]
struct Args {
    /// Connect account monitors and order-query engines. All trading requests are rejected.
    #[arg(long, conflicts_with = "replay")]
    observe: bool,
    /// Offline JSONL with already-visible quotes, fills and order status updates.
    #[arg(long)]
    replay: Option<PathBuf>,
    #[arg(long, requires = "replay", default_value = "XAUUSDT")]
    symbol: String,
    #[arg(long, requires = "replay", default_value_t = 10)]
    budget: u32,
}

struct Config {
    ips: Vec<IpAddr>,
    whitelist: Option<IpAddr>,
    route: WsRouteConfig,
    binance: Option<ApiKey>,
}

impl Config {
    async fn load() -> Result<Self> {
        let namespace =
            env::var("IPC_NAMESPACE").context("set a private fair_cross IPC_NAMESPACE")?;
        ensure!(
            valid_fair_cross_instance(&namespace),
            "invalid fair_cross IPC_NAMESPACE"
        );
        for key in [
            "OPEN_VENUE",
            "HEDGE_VENUE",
            "EXEC_VENUE",
            "EXEC_START_VENUE",
            "VENUE",
        ] {
            ensure!(
                env::var_os(key).is_none_or(|v| v.is_empty()),
                "unset {key} for fair_cross"
            );
        }
        let (local, source) = load_trade_engine_local_ip_config_preferring_trade_engine().await?;
        ensure!(
            local.local_ips.len() >= 2,
            "two account stream source IPs required"
        );
        let ips = local
            .local_ips
            .iter()
            .map(|ip| ip.trim().parse())
            .collect::<Result<Vec<IpAddr>, _>>()?;
        for exchange in [Exchange::Bitget, Exchange::Gate] {
            ensure!(
                ExecBackend::for_exchange(exchange)? == ExecBackend::Native,
                "unsupported small-venue backend"
            );
        }
        let bg = BitgetCredentials::from_env()?;
        let gate = GateCredentials::from_env()?;
        ensure!(
            !bg.api_key.is_empty() && !bg.secret_key.is_empty() && !bg.passphrase.is_empty(),
            "empty Bitget credentials"
        );
        ensure!(
            !gate.api_key.is_empty() && !gate.secret_key.is_empty(),
            "empty Gate credentials"
        );
        let binance = match ExecBackend::for_exchange(Exchange::Binance)? {
            ExecBackend::Ltp => {
                rapidx_portfolio_id()?;
                trade_engine::ltp_ws::LtpCredentials::from_env()?;
                None
            }
            ExecBackend::Native => {
                ensure!(
                    matches!(
                        env::var("BINANCE_ACCOUNT_MODE")?.trim(),
                        "STANDARD" | "UNIFIED"
                    ),
                    "invalid BINANCE_ACCOUNT_MODE"
                );
                account_common::init_binance_account_mode("fair_cross");
                let key = env::var("BINANCE_API_KEY")?.trim().to_owned();
                let secret = env::var("BINANCE_API_SECRET")?.trim().to_owned();
                ensure!(
                    !key.is_empty() && !secret.is_empty(),
                    "empty Binance credentials"
                );
                Some(ApiKey {
                    name: "fair_cross".to_owned(),
                    key,
                    secret,
                })
            }
        };
        let use_whitelist = binance.is_some() && binance_um_ip_whitelist_mode_enabled();
        validate_binance_um_whitelist_ip_config(
            &local.local_ips,
            local.binance_um_whitelist_ip.as_deref(),
            use_whitelist,
            &source,
            "fair_cross",
        );
        let whitelist = if use_whitelist {
            Some(
                local
                    .binance_um_whitelist_ip
                    .context("missing whitelist IP")?
                    .trim()
                    .parse()?,
            )
        } else {
            None
        };
        Ok(Self {
            ips,
            whitelist,
            route: local.ws_route,
            binance,
        })
    }

    async fn observe(&self, venue: TradingVenue, stop: CancellationToken) -> Result<()> {
        let name = venue.trade_engine_exchange().to_ascii_uppercase();
        runtime_common::affinity::maybe_pin_current_thread(
            None,
            &format!("FAIR_CROSS_{name}_CORE"),
        )?;
        let (keys, ip) = if venue == TradingVenue::BinanceFutures {
            (self.binance.iter().cloned().collect(), self.whitelist)
        } else {
            (Vec::new(), None)
        };
        let engine = TradeEngine::new(self.ips.clone(), keys, ip, self.route.clone());
        let rapidx = self.binance.is_none();
        let primary = self.ips[0];
        supervisor::pair(
            stop.clone(),
            Box::pin(engine.run_futures_observer(venue, stop)),
            move |rx| match venue {
                TradingVenue::BinanceFutures if rapidx => Box::pin(rapidx_account_monitor::run(
                    Exchange::Binance,
                    Some(primary.to_string()),
                    "data/rapidx_delivery".into(),
                    None,
                    false,
                    rx,
                )),
                TradingVenue::BinanceFutures => {
                    Box::pin(binance_account_monitor::run(rx, Some(venue)))
                }
                TradingVenue::BitgetFutures => {
                    Box::pin(bitget_account_monitor::run(rx, Some(venue)))
                }
                TradingVenue::GateFutures => Box::pin(gate_account_monitor::run(rx, true)),
                _ => unreachable!("fixed fair_cross venue set"),
            },
        )
        .await
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    if !args.observe {
        return paper::replay(args.replay, args.symbol, args.budget);
    }
    let _log = async_log::init_default("info")?;
    let config = Arc::new(Config::load().await?);
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    supervisor::supervise(
        move |venue, token| {
            let cfg = config.clone();
            async move { cfg.observe(venue, token).await }
        },
        async move {
            tokio::select! {_=term.recv()=>(),_=interrupt.recv()=>()}
            Ok(())
        },
    )
    .await
}
