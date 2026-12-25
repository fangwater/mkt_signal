//! One pinned thread serving several exchanges.
//!
//! The hot thread only runs WebSocket and IPC work. REST calls (TLS, JSON) go
//! to a side thread, and DNS lookups to the runtime's blocking threads; both are
//! kept on the CPUs the process started with. Without [`enter`] every helper
//! here runs its work in place, so single-exchange binaries are unaffected.
use anyhow::{ensure, Context, Result};
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::JoinHandle;

static SIDE: OnceLock<Handle> = OnceLock::new();
static SIDE_CPUS: OnceLock<libc::cpu_set_t> = OnceLock::new();

fn affinity() -> Result<libc::cpu_set_t> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        let size = std::mem::size_of::<libc::cpu_set_t>();
        ensure!(
            libc::sched_getaffinity(0, size, &mut set) == 0,
            "sched_getaffinity failed: {}",
            std::io::Error::last_os_error()
        );
        Ok(set)
    }
}

/// Moves the calling thread off the hot CPU. Threads created after pinning
/// inherit the pinned mask, so every helper thread has to call this.
pub fn leave_hot_core() {
    if let Some(set) = SIDE_CPUS.get() {
        unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), set) };
    }
}

/// Starts the side thread, pins the caller to `core` and returns its runtime.
/// Start the logger first: it then keeps the original CPUs.
pub fn enter(core: usize) -> Result<Runtime> {
    let mut cpus = affinity()?;
    let others = unsafe {
        ensure!(
            core < libc::CPU_SETSIZE as usize && libc::CPU_ISSET(core, &cpus) || core_exists(core),
            "CPU {core} does not exist"
        );
        libc::CPU_CLR(core, &mut cpus);
        libc::CPU_COUNT(&cpus)
    };
    ensure!(
        others > 0,
        "start the process on housekeeping CPUs (taskset), not on hot CPU {core} alone"
    );
    ensure!(SIDE_CPUS.set(cpus).is_ok(), "hot core already entered");

    let side = Builder::new_current_thread()
        .enable_all()
        .on_thread_start(leave_hot_core)
        .build()?;
    let _ = SIDE.set(side.handle().clone());
    std::thread::Builder::new()
        .name("side-io".into())
        .spawn(move || {
            leave_hot_core();
            side.block_on(std::future::pending::<()>())
        })
        .context("start side thread")?;

    crate::affinity::pin_to_core(core)?;
    Ok(Builder::new_current_thread()
        .enable_all()
        .on_thread_start(leave_hot_core)
        .build()?)
}

fn core_exists(core: usize) -> bool {
    std::path::Path::new(&format!("/sys/devices/system/cpu/cpu{core}")).exists()
}

/// Spawns on the side thread when there is one.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match SIDE.get() {
        Some(side) => side.spawn(future),
        None => tokio::spawn(future),
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);
impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Awaits `future` on the side thread; dropping the caller cancels it.
pub async fn offload<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let Some(side) = SIDE.get() else {
        return future.await;
    };
    let mut task = AbortOnDrop(side.spawn(future));
    match (&mut task.0).await {
        Ok(output) => output,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => panic!("side task cancelled: {error}"),
    }
}

/// Fixed-size latency histogram, four buckets per doubling (about 19% wide).
#[derive(Clone)]
pub struct Histogram {
    buckets: [u32; 128],
    count: u64,
    max: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: [0; 128],
            count: 0,
            max: 0,
        }
    }
}

impl Histogram {
    #[inline]
    pub fn record(&mut self, value: u64) {
        let index = if value < 4 {
            value as usize
        } else {
            let top = 63 - value.leading_zeros() as usize;
            (top - 1) * 4 + ((value >> (top - 2)) & 3) as usize
        };
        self.buckets[index.min(127)] += 1;
        self.count += 1;
        self.max = self.max.max(value);
    }
    pub fn count(&self) -> u64 {
        self.count
    }
    pub fn max(&self) -> u64 {
        self.max
    }
    /// Upper edge of the bucket holding the quantile, capped at the maximum.
    pub fn quantile(&self, q: f64) -> u64 {
        let target = ((self.count as f64 * q).ceil() as u64).max(1);
        let mut seen = 0;
        for (index, n) in self.buckets.iter().enumerate() {
            seen += u64::from(*n);
            if seen >= target && *n > 0 {
                let edge = if index < 4 {
                    index as u64
                } else if index == self.buckets.len() - 1 {
                    // Also holds everything larger than its own range.
                    self.max
                } else {
                    let (top, part) = (index / 4 + 1, (index % 4) as u64);
                    ((5 + part) << (top - 2)) - 1
                };
                return edge.min(self.max);
            }
        }
        self.max
    }
}

/// Keeps the current-thread runtime from ever sleeping and measures how long
/// one pass over all ready work takes: the wait a new event can see.
pub async fn spin(mut report: impl FnMut(&Histogram), every: Duration) {
    let mut passes = Histogram::default();
    let mut last = Instant::now();
    let mut due = last + every;
    loop {
        // tokio polls sockets and timers between two yields.
        tokio::task::yield_now().await;
        let now = Instant::now();
        passes.record((now - last).as_nanos() as u64);
        if now >= due {
            report(&passes);
            passes = Histogram::default();
            due = now + every;
            // The report itself is not market or order work.
            last = Instant::now();
        } else {
            last = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_quantiles_stay_within_one_bucket() {
        let mut h = Histogram::default();
        for v in 1..=10_000u64 {
            h.record(v);
        }
        for (q, exact) in [(0.5, 5_000u64), (0.99, 9_900), (1.0, 10_000)] {
            let got = h.quantile(q);
            assert!(
                got >= exact && got <= exact + exact / 4,
                "{q}: {got} {exact}"
            );
        }
        assert_eq!(h.max(), 10_000);
        h.record(u64::MAX);
        assert_eq!(h.quantile(1.0), u64::MAX);
    }

    #[tokio::test]
    async fn without_a_hot_core_work_runs_in_place() {
        let id = std::thread::current().id();
        assert_eq!(offload(async { std::thread::current().id() }).await, id);
    }
}
