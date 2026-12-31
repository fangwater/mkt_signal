//! Private account streams of several futures venues on one pinned thread.
//!
//! Events go straight from the socket to IPC. Logging, REST and DNS run on the
//! CPUs the process was started with. Per-event logs are off; turn them on with
//! `RUST_LOG=info,account_event=info`.
mod binance_account_monitor;
mod bitget_account_monitor;
mod bybit_account_monitor;
mod cross;
mod gate_account_monitor;
mod okex_account_monitor;
mod rapidx_account_monitor;

use anyhow::{bail, Result};
use clap::{Parser, ValueEnum};
use cross::{
    config::{exchange, is_rapidx, Config},
    supervisor::supervise,
};
use order_common::TradingVenue;
use runtime_common::hot_core;
use std::rc::Rc;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(about = "Account monitor for several exchanges on one core")]
struct Args {
    /// Exchanges to enable, comma separated: binance, okex, bitget, gate, bybit.
    #[arg(long, value_delimiter = ',', required = true)]
    exchanges: Vec<String>,
    /// CPU of the event thread. Start the process on other CPUs.
    #[arg(long)]
    core: usize,
    /// `spin` never sleeps; `block` frees the CPU between events and wakes up slower.
    #[arg(long, value_enum, default_value = "spin")]
    poll: Poll,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Poll {
    Spin,
    Block,
}

fn main() -> Result<()> {
    let args = Args::parse();
    // Before pinning, so that the logger thread stays off the event CPU.
    let _log = async_log::init_default("info,account_event=off")?;
    cross::launch(args.core, |stop| async move {
        let config = Rc::new(Config::load(&args.exchanges).await?);
        log::info!(
            "cross_account_monitor core={} {}",
            args.core,
            config.describe()?
        );
        let meter = (args.poll == Poll::Spin).then(|| {
            tokio::task::spawn_local(hot_core::spin(cross::log_passes, cross::REPORT_EVERY))
        });
        supervise(config.venues.clone(), stop, move |venue, stop| {
            watch_account(config.clone(), venue, stop)
        })
        .await;
        if let Some(meter) = meter {
            meter.abort();
        }
        Ok(())
    })
}

async fn watch_account(
    config: Rc<Config>,
    venue: TradingVenue,
    stop: CancellationToken,
) -> Result<()> {
    let (tx, rx) = watch::channel(false);
    // Holds the sender for the monitor's own tasks, also when the monitor panics.
    tokio::task::spawn_local(async move {
        stop.cancelled().await;
        tx.send_replace(true);
        tx.closed().await;
    });
    if is_rapidx(venue)? {
        let ip = config.ips[0].to_string();
        return rapidx_account_monitor::run(exchange(venue)?, Some(ip), rx).await;
    }
    match venue {
        TradingVenue::BinanceFutures => binance_account_monitor::run(rx, Some(venue)).await,
        TradingVenue::BitgetFutures => bitget_account_monitor::run(rx, Some(venue)).await,
        TradingVenue::BybitFutures => bybit_account_monitor::run(rx, Some(venue)).await,
        TradingVenue::GateFutures => gate_account_monitor::run(rx, true).await,
        TradingVenue::OkexFutures => okex_account_monitor::run(rx, true).await,
        _ => bail!("no native monitor for {}", venue.data_pub_slug()),
    }
}
