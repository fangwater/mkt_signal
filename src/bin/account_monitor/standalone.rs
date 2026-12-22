use clap::Parser;
use tokio::sync::watch;

#[derive(Parser)]
struct Args {
    /// Bind the main runtime thread to a CPU core. Falls back to ACCOUNT_MONITOR_CORE.
    #[arg(long)]
    core: Option<usize>,
}

pub fn start(default_level: &str) -> anyhow::Result<watch::Receiver<bool>> {
    let args = Args::parse();
    runtime_common::strategy_env::ensure_standalone_env()?;
    runtime_common::affinity::maybe_pin_current_thread(args.core, "ACCOUNT_MONITOR_CORE")?;
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(default_level))
        .init();
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    Ok(rx)
}
