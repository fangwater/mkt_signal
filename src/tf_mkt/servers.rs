//! Picks the nearest of the servers behind one host name.
//!
//! Probing runs on its own thread on the housekeeping CPUs and reuses the TCP
//! connect probe of `remote_ip_pool`. The market-data thread only reads the ranking.

use std::net::IpAddr;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use trade_engine::remote_ip_pool::{ws_host_port, RemoteIpPool, RemoteIpPoolConfig};

pub const ROUND: Duration = Duration::from_secs(5);
/// A faster server must win by this much; servers of one zone differ by less.
const MIN_GAIN_US: i64 = 300;
/// Rounds in a row that must agree before a working connection is moved.
const AGREE: u32 = 3;

/// Reachable servers with their median connect time in microseconds, fastest first.
pub type Ranking = Vec<(IpAddr, i64)>;

static CPUS: OnceLock<libc::cpu_set_t> = OnceLock::new();

/// Call before the main thread is pinned: the probe thread keeps to these CPUs
/// instead of inheriting the market-data core.
pub fn remember_cpus() {
    // SAFETY: plain syscall filling a zeroed set of the size passed.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, size_of_val(&set), &mut set) == 0 {
            let _ = CPUS.set(set);
        }
    }
}

pub fn start(label: String, url: &str, source: IpAddr) -> anyhow::Result<watch::Receiver<Ranking>> {
    let (host, port) = ws_host_port(url).ok_or_else(|| anyhow::anyhow!("no host in {url}"))?;
    let (tx, rx) = watch::channel(Ranking::new());
    let config = RemoteIpPoolConfig {
        window: 24,
        discovery_interval: ROUND,
        health_interval: ROUND,
        // DNS answers with a rotating subset, so a name may be absent for a while.
        dns_age_out: Duration::from_secs(600),
        snapshot_log_interval: Duration::from_secs(600),
        ..RemoteIpPoolConfig::default()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    std::thread::Builder::new()
        .name("tf_mkt_probe".into())
        .spawn(move || {
            if let Some(set) = CPUS.get() {
                // SAFETY: applies a set obtained from the kernel to this thread only.
                unsafe { libc::sched_setaffinity(0, size_of_val(set), set) };
            }
            let pool = RemoteIpPool::new(label, host, port, Some(source), Vec::new(), config);
            let state = pool.state_handle();
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                tokio::task::spawn_local(pool.run(CancellationToken::new()));
                let mut ticker = tokio::time::interval(ROUND);
                loop {
                    ticker.tick().await;
                    let ranking = state.borrow().live_ranked();
                    if tx.send(ranking).is_err() {
                        return;
                    }
                }
            })
        })?;
    Ok(rx)
}

/// Decides when one connection should move. `twin` is the server of the other leg.
#[derive(Default)]
pub struct Chooser {
    agreed: u32,
}

impl Chooser {
    /// Call once per round. `settled` is false shortly after a move.
    pub fn next(
        &mut self,
        ranking: &[(IpAddr, i64)],
        current: Option<IpAddr>,
        twin: Option<IpAddr>,
        up: bool,
        settled: bool,
    ) -> Option<IpAddr> {
        let &(best, best_us) = ranking.iter().find(|(ip, _)| Some(*ip) != twin)?;
        let known = ranking.iter().find(|(ip, _)| Some(*ip) == current);
        // Down, or no longer answering probes: leave now unless this is the only server.
        let wanted = if !up || (known.is_none() && settled) {
            if Some(best) != current {
                self.agreed = AGREE;
            }
            Some(best) != current
        } else {
            let gain = known.is_some_and(|&(_, us)| us - best_us > MIN_GAIN_US);
            // Two legs on one server are one point of failure.
            settled && Some(best) != current && (gain || current == twin)
        };
        self.agreed = if wanted { self.agreed + 1 } else { 0 };
        if self.agreed < AGREE {
            return None;
        }
        self.agreed = 0;
        Some(best)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(n: u8) -> IpAddr {
        IpAddr::from([10, 0, 0, n])
    }

    #[test]
    fn moves_only_for_a_lasting_gain() {
        let ranking = [(ip(1), 400), (ip(2), 500), (ip(3), 1300)];
        let mut c = Chooser::default();
        let mut far = |settled| c.next(&ranking, Some(ip(3)), Some(ip(1)), true, settled);
        assert_eq!([far(true), far(true), far(true)], [None, None, Some(ip(2))]);
        assert_eq!([far(false), far(false), far(false)], [None; 3]);
        // Same zone: never worth a move, and one odd round resets the count.
        let mut c = Chooser::default();
        for _ in 0..9 {
            assert_eq!(c.next(&ranking, Some(ip(2)), None, true, true), None);
        }
        c.next(&ranking, Some(ip(3)), None, true, true);
        c.next(&ranking, Some(ip(3)), None, true, true);
        c.next(&ranking, Some(ip(1)), None, true, true);
        assert_eq!(c.next(&ranking, Some(ip(3)), None, true, true), None);
    }

    #[test]
    fn leaves_a_dead_server_at_once_and_keeps_the_legs_apart() {
        let ranking = [(ip(1), 400), (ip(2), 500)];
        let mut c = Chooser::default();
        assert_eq!(
            c.next(&ranking, Some(ip(9)), Some(ip(1)), false, false),
            Some(ip(2))
        );
        assert_eq!(c.next(&ranking, Some(ip(9)), None, true, true), Some(ip(1)));
        let shared = [(); 3].map(|_| c.next(&ranking, Some(ip(1)), Some(ip(1)), true, true));
        assert_eq!(shared, [None, None, Some(ip(2))]);
        // Nothing else to go to, or no ranking yet.
        assert_eq!(c.next(&ranking[..1], Some(ip(1)), None, false, true), None);
        assert_eq!(
            c.next(&ranking[..1], Some(ip(2)), Some(ip(1)), false, true),
            None
        );
        assert_eq!(c.next(&[], Some(ip(1)), None, false, true), None);
    }
}
