use account_monitor_common::cqg_account;
use anyhow::{Context, Result};
use clap::Parser;
use cqg::{config::Config, transport::RestartRequired};
use runtime_common::{affinity::maybe_pin_current_thread, exec_market};
use std::process::ExitCode;
use tokio::signal::unix::{signal, SignalKind};

#[derive(Parser)]
struct Args {
    /// Pin the monitor's current-thread runtime to this CPU.
    #[arg(long)]
    core: Option<usize>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    env_logger::init();
    match monitor(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            log::error!("{error:#}");
            ExitCode::from(if error.is::<RestartRequired>() { 75 } else { 1 })
        }
    }
}

async fn monitor(args: Args) -> Result<()> {
    maybe_pin_current_thread(args.core, "ACCOUNT_MONITOR_CORE")?;
    let venue = exec_market::configured_venue()?.context("missing CQG EXEC_VENUE")?;
    let config = Config::from_env(venue)?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    cqg_account::run(&config, async {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
    .await
}
