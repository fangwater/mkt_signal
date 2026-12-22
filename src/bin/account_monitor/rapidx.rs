#[path = "../rapidx_account_monitor.rs"]
mod monitor;
use anyhow::Context;
use clap::Parser;
use runtime_common::exchange::Exchange;
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[arg(long, value_parser = ["binance", "okex"])]
    exchange: String,
    #[arg(long)]
    local_ip: Option<String>,
    #[arg(long, default_value = "data/rapidx_delivery")]
    delivery_dir: PathBuf,
    /// Import legacy facts without exchange access; rerun after stopping the old monitor to finalize its tail.
    #[arg(long)]
    import_legacy: Option<PathBuf>,
    #[arg(long, requires = "import_legacy")]
    dry_run: bool,
    #[arg(long)]
    core: Option<usize>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    runtime_common::strategy_env::ensure_standalone_env()?;
    env_logger::init();
    runtime_common::affinity::maybe_pin_current_thread(args.core, "ACCOUNT_MONITOR_CORE")?;
    let exchange = Exchange::from_str(&args.exchange).context("unsupported exchange")?;
    let (tx, stop) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    monitor::run(
        exchange,
        args.local_ip,
        args.delivery_dir,
        args.import_legacy,
        args.dry_run,
        stop,
    )
    .await
}
