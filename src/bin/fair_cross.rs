//! The default mode never starts exchange clients or reads account credentials.
use mkt_signal::fair_runtime::{audit, pricing};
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
    /// New directory for binary decision keys and immutable shadow snapshots.
    #[arg(long, requires = "run_id", conflicts_with = "observe")]
    audit_dir: Option<PathBuf>,
    /// Must identify one strategy instance and run, including restarts.
    #[arg(long,requires="audit_dir",value_parser=clap::value_parser!(u64).range(1..))]
    run_id: Option<u64>,
    /// Immutable parameter release number within the run.
    #[arg(long,requires="audit_dir",value_parser=clap::value_parser!(u32).range(1..))]
    revision: Option<u32>,
    /// Offline comparison only. Keep an old entry when only chasing the touch fails hedge economics.
    #[arg(long,requires="audit_dir",conflicts_with_all=["observe","ipc_seconds"])]
    retain_original: bool,
    /// Public market pricing only. Select a JSONL tape or existing local IPC publishers.
    #[arg(long, conflicts_with_all = ["observe", "replay"], requires = "price_source")]
    pricing: Option<PathBuf>,
    #[arg(long, group = "price_source", requires = "pricing")]
    events: Option<PathBuf>,
    /// Observe existing public IPC for this many seconds. No account clients.
    #[arg(long, group = "price_source", requires = "pricing", value_parser = clap::value_parser!(u64).range(1..=86400))]
    ipc_seconds: Option<u64>,
    /// Connect account monitors and order-query engines. All trading requests are rejected.
    #[arg(long, conflicts_with = "replay")]
    observe: bool,
    /// Offline JSONL with already-visible quotes, fills and order status updates.
    #[arg(long)]
    replay: Option<PathBuf>,
    #[arg(long, requires = "replay", default_value = "XAUUSDT")]
    symbol: String,
    /// Fixed-lot fixture only. Defaults to 10 when no risk plan is selected.
    #[arg(long, requires = "replay", conflicts_with = "sizing")]
    budget: Option<u32>,
    /// Replay timestamped snapshots and orders against a cold risk plan. No account clients.
    #[arg(long, requires = "replay")]
    sizing: Option<PathBuf>,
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

fn main() -> Result<()> {
    let args = Args::parse();
    let audit = args.audit_dir.clone().zip(args.run_id).map(|(path, run)| {
        (
            path,
            audit::Identity {
                run,
                policy: fair_cross::decision::Policy {
                    retain_original: args.retain_original,
                },
                revision: args.revision.unwrap_or(1),
            },
        )
    });
    if let Some(path) = args.pricing {
        return pricing::run(&path, args.events, args.ipc_seconds, audit);
    }
    if !args.observe {
        return paper::replay(
            args.replay,
            args.symbol,
            args.budget.unwrap_or(10),
            audit,
            args.sizing,
        );
    }
    observe()
}

#[tokio::main(flavor = "current_thread")]
async fn observe() -> Result<()> {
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

#[cfg(test)]
mod pricing_cli {
    use super::Args;
    use clap::Parser;
    #[test]
    fn price_source_is_required_and_cannot_start_account_monitor() {
        for opt in [
            vec!["--pricing", "c"],
            vec!["--audit-dir", "x"],
            vec!["--audit-dir", "x", "--run-id", "0"],
            vec!["--observe", "--audit-dir", "x", "--run-id", "1"],
            vec!["--revision", "1"],
            vec!["--events", "e"],
            vec!["--pricing", "c", "--ipc-seconds", "0"],
            vec!["--pricing", "c", "--events", "e", "--observe"],
            vec!["--pricing", "c", "--events", "e", "--replay", "r"],
            vec!["--pricing", "c", "--events", "e", "--ipc-seconds", "1"],
        ] {
            assert!(Args::try_parse_from(std::iter::once("fair_cross").chain(opt)).is_err());
        }
        assert!(
            Args::try_parse_from(["fair_cross", "--pricing", "c", "--ipc-seconds", "30"]).is_ok()
        );
        assert!(Args::try_parse_from(["fair_cross"]).is_ok());
    }
}
