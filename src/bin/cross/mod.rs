//! Shared by `cross_trade_engine` and `cross_account_monitor`: several
//! exchanges in one process on one pinned thread.
pub mod config;
pub mod supervisor;

use anyhow::Result;
use runtime_common::hot_core::{self, Histogram};
use std::{future::Future, time::Duration};
use tokio::signal::unix::{signal, SignalKind};
use tokio_util::sync::CancellationToken;

pub const REPORT_EVERY: Duration = Duration::from_secs(30);

/// Pins this thread to `core` and runs `main` there until SIGTERM or Ctrl-C.
pub fn launch<F, R>(core: usize, main: F) -> Result<()>
where
    F: FnOnce(CancellationToken) -> R,
    R: Future<Output = Result<()>>,
{
    let runtime = hot_core::enter(core)?;
    let result = tokio::task::LocalSet::new().block_on(&runtime, async {
        let stop = CancellationToken::new();
        let end = stop.clone();
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        tokio::task::spawn_local(async move {
            tokio::select! { _ = term.recv() => {}, _ = interrupt.recv() => {} }
            log::info!("stop signal received");
            end.cancel();
        });
        main(stop).await
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

/// Pass times are how long new work can wait behind other work on this thread.
pub fn log_passes(passes: &Histogram) {
    log::info!(
        "hot thread passes={} p50={:.1}us p99={:.1}us p99.9={:.1}us max={:.1}us",
        passes.count(),
        us(passes.quantile(0.5)),
        us(passes.quantile(0.99)),
        us(passes.quantile(0.999)),
        us(passes.max()),
    );
}

pub fn us(ns: u64) -> f64 {
    ns as f64 / 1e3
}
