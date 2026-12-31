//! Order execution for several futures venues on one pinned thread.
//!
//! The thread polls order IPC and exchange sockets without ever sleeping.
//! Logging, REST and DNS run on the CPUs the process was started with.
mod cross;

use anyhow::{Context, Result};
use clap::Parser;
use cross::{config::Config, supervisor::supervise};
use order_common::TradingVenue;
use runtime_common::hot_core;
use std::rc::Rc;
use tokio_util::sync::CancellationToken;
use trade_engine::{binance_fee_burn, config::RestConstants, order_latency, TradeEngine};

#[derive(Parser)]
#[command(about = "Trade engine for several exchanges on one core")]
struct Args {
    /// Exchanges to enable, comma separated: binance, okex, bitget, gate, bybit.
    #[arg(long, value_delimiter = ',', required = true)]
    exchanges: Vec<String>,
    /// CPU of the trading thread. Start the process on other CPUs.
    #[arg(long)]
    core: usize,
}

fn main() -> Result<()> {
    let args = Args::parse();
    // Before pinning, so that the logger thread stays off the trading CPU.
    let _log = async_log::init_default("info")?;
    cross::launch(args.core, |stop| async move {
        let config = Rc::new(Config::load(&args.exchanges).await?);
        log::info!(
            "cross_trade_engine core={} {}",
            args.core,
            config.describe()?
        );
        let meter = tokio::task::spawn_local(hot_core::spin(
            |passes| {
                cross::log_passes(passes);
                log_orders();
            },
            cross::REPORT_EVERY,
        ));
        supervise(config.venues.clone(), stop, move |venue, stop| {
            trade(config.clone(), venue, stop)
        })
        .await;
        meter.abort();
        log_orders();
        Ok(())
    })
}

async fn trade(config: Rc<Config>, venue: TradingVenue, stop: CancellationToken) -> Result<()> {
    let binance = venue == TradingVenue::BinanceFutures;
    if binance && config.needs_fee_burn() {
        tokio::select! {
            checked = enable_fee_burn(&config) => checked.context("Binance feeBurn check")?,
            _ = stop.cancelled() => return Ok(()),
        }
    }
    let (keys, whitelist) = if binance {
        (config.binance.iter().cloned().collect(), config.whitelist)
    } else {
        (Vec::new(), None)
    };
    TradeEngine::new(config.ips.clone(), keys, whitelist, config.route.clone())
        .run_cross(venue, stop)
        .await
}

async fn enable_fee_burn(config: &Config) -> Result<()> {
    let Some(account) = &config.binance else {
        return Ok(());
    };
    let url = std::env::var("BINANCE_FAPI_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
        .unwrap_or_else(|| {
            match config.whitelist {
                Some(_) => RestConstants::BINANCE_FAPI_MM_BASE_URL,
                None => RestConstants::BINANCE_FAPI_BASE_URL,
            }
            .to_string()
        });
    let ip = config.whitelist.or(config.ips.first().copied());
    binance_fee_burn::ensure_enabled(&account.key, &account.secret, &url, ip).await
}

/// `engine` is IPC receive to socket write, `total` starts at order creation.
fn log_orders() {
    for sent in order_latency::take() {
        log::info!(
            "{} orders={} engine p50={:.1}us p99={:.1}us max={:.1}us total p50={}us p99={}us max={}us",
            sent.exchange,
            sent.engine_ns.count(),
            cross::us(sent.engine_ns.quantile(0.5)),
            cross::us(sent.engine_ns.quantile(0.99)),
            cross::us(sent.engine_ns.max()),
            sent.total_us.quantile(0.5),
            sent.total_us.quantile(0.99),
            sent.total_us.max(),
        );
    }
}
