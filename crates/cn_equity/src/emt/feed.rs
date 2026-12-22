//! The `emt-l2` loop: forwards ticks and snapshots unchanged. Books are the
//! subscriber's business, see `local`.

use super::config::Config;
use super::local::{service, Channels, SNAP_BUFFER, TICK_BUFFER};
use super::native::Native;
use super::process;
use super::raw::{RawSnap, RawTick, RECORD_SSE_TICK};
use super::sequence::Continuity;
use anyhow::{ensure, Context, Result};
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use serde_json::{json, Value};
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const REPORT_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
struct Counts {
    ticks: u64,
    gaps: u64,
    missing: u64,
}
struct Feed {
    ticks: Publisher<ipc::Service, RawTick, ()>,
    snaps: Publisher<ipc::Service, RawSnap, ()>,
    channels: Channels,
    counts: Vec<Counts>,
    snap_count: u64,
    amount_mismatch: u64,
}
impl Feed {
    fn open(services: &str) -> Result<Self> {
        let node = NodeBuilder::new()
            .name(&NodeName::new("emt_l2")?)
            .create::<ipc::Service>()?;
        Ok(Self {
            ticks: service(&node, &format!("{services}/tick"), TICK_BUFFER)?
                .publisher_builder()
                .create()?,
            snaps: service(&node, &format!("{services}/snap"), SNAP_BUFFER)?
                .publisher_builder()
                .create()?,
            channels: Channels::default(),
            counts: vec![Counts::default(); 2 << 16],
            snap_count: 0,
            amount_mismatch: 0,
        })
    }
    fn tick(&mut self, raw: &RawTick) -> Result<()> {
        let counts = &mut self.counts[Channels::index(raw)];
        match self.channels.observe(raw) {
            Continuity::InOrder => {}
            Continuity::Gap { begin, end } => {
                counts.gaps += 1;
                counts.missing += end - begin + 1;
            }
            // The other line's copy.
            Continuity::Old => return Ok(()),
        }
        counts.ticks += 1;
        self.ticks.loan_uninit()?.write_payload(*raw).send()?;
        // Tells whether the SSE quantity unit is one share.
        if raw.record == RECORD_SSE_TICK && raw.tick_type == b'T' {
            let amount = u128::from(raw.price) * u128::from(raw.quantity);
            self.amount_mismatch += u64::from(amount != u128::from(raw.value) * 10);
        }
        Ok(())
    }
    fn snap(&mut self, raw: &RawSnap) -> Result<()> {
        self.snaps.loan_uninit()?.write_payload(*raw).send()?;
        self.snap_count += 1;
        Ok(())
    }
    fn report(&self, native: &Native) -> Value {
        let drops = native.drops();
        let used = self.counts.iter().enumerate().filter(|(_, c)| c.ticks > 0);
        let channels: Vec<_> = used
            .map(|(i, c)| {
                json!({"market": if i >> 16 == 0 { "SSE" } else { "SZSE" }, "channel": i & 0xffff,
                       "ticks": c.ticks, "gaps": c.gaps, "missing": c.missing})
            })
            .collect();
        json!({
            "type": "emt_l2_stats", "snaps": self.snap_count,
            "amount_mismatch": self.amount_mismatch,
            "dropped": {"sse_ticks": drops.sse_ticks, "szse_ticks": drops.szse_ticks,
                        "snaps": drops.snaps, "unknown_ticks": drops.unknown_ticks},
            "channels": channels,
        })
    }
}
fn credential(name: &str) -> Result<CString> {
    let value = std::env::var(name).with_context(|| format!("missing EMT variable {name}"))?;
    ensure!(!value.is_empty(), "empty EMT variable {name}");
    Ok(CString::new(value)?)
}

/// Logs in and publishes `<services>/tick` and `/snap` until
/// `duration` elapses or `stop` is set. Reports go to `output`.
pub fn run(
    config: &Config,
    services: &str,
    duration: Option<Duration>,
    stop: &AtomicBool,
    mut output: impl FnMut(Value),
) -> Result<()> {
    let user = credential(&config.user_env)?;
    let password = credential(&config.password_env)?;
    if let Some(parent) = config.log_file.parent() {
        std::fs::create_dir_all(parent).context("create EMT log directory")?;
    }
    let mut feed = Feed::open(services)?;
    let native = Native::new(config)?;
    output(json!({"type": "emt_l2_start", "sdk": native.version()?}));
    native.connect(config, &user, &password)?;
    if let Some(cpu) = config.business_cpu {
        process::pin(cpu)?;
    }
    let started = Instant::now();
    let mut reported = started;
    while !stop.load(Ordering::Relaxed) {
        let mut busy = false;
        for ticks in [&native.sse_ticks, &native.szse_ticks] {
            for raw in ticks.try_iter().take(64) {
                feed.tick(&raw)?;
                busy = true;
            }
        }
        if let Ok(raw) = native.snaps.try_recv() {
            feed.snap(&raw)?;
            busy = true;
        }
        if busy {
            continue;
        }
        // Housekeeping only when there is nothing to forward.
        let now = Instant::now();
        if now - reported >= REPORT_INTERVAL {
            reported = now;
            output(feed.report(&native));
        }
        if duration.is_some_and(|limit| now - started >= limit) {
            break;
        }
        process::idle(config.business_cpu.is_some());
    }
    output(feed.report(&native));
    Ok(())
}
