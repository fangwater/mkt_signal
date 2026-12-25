//! Keeps formatting and file writes off the market-data thread.
//!
//! The receive thread hands over whole statistics blocks by swapping pointers
//! and never waits: a full queue drops log output, not market data.

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::OnceLock;

type Job = Box<dyn FnOnce() + Send>;

pub static DROPPED: AtomicU64 = AtomicU64::new(0);
static QUEUE: OnceLock<SyncSender<Job>> = OnceLock::new();

/// Queue work for the logger thread; returns false when it had to be dropped.
pub fn defer(job: Job) -> bool {
    let sent = QUEUE.get().is_some_and(|q| q.try_send(job).is_ok());
    if !sent {
        DROPPED.fetch_add(1, Relaxed);
    }
    sent
}

/// `log` records from the shared WebSocket code: written by the logger thread.
struct Deferred;

impl Write for Deferred {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        let owned = line.to_vec();
        defer(Box::new(move || {
            let _ = std::io::stderr().write_all(&owned);
        }));
        Ok(line.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Call before pinning the main thread, so the logger keeps the housekeeping CPUs.
pub fn start() -> std::io::Result<()> {
    let (tx, rx): (_, Receiver<Job>) = sync_channel(1024);
    let _ = QUEUE.set(tx);
    std::thread::Builder::new()
        .name("tf_mkt_log".into())
        .spawn(move || rx.into_iter().for_each(|job| job()))?;
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .target(env_logger::Target::Pipe(Box::new(Deferred)))
        .init();
    Ok(())
}

/// Waits for everything queued so far; only for shutdown.
pub fn drain() {
    let (tx, rx) = sync_channel(1);
    if defer(Box::new(move || {
        let _ = tx.send(());
    })) {
        let _ = rx.recv_timeout(std::time::Duration::from_secs(2));
    }
}
