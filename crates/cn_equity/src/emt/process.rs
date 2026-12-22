//! What the EMT processes share: core binding, stop signals and arguments.

use anyhow::{bail, ensure, Context, Result};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Release);
}
/// A flag that SIGINT and SIGTERM set.
pub fn stop_flag() -> &'static AtomicBool {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::signal(libc::SIGINT, stop as *const () as libc::sighandler_t);
        libc::signal(libc::SIGTERM, stop as *const () as libc::sighandler_t);
    }
    &STOP
}
pub fn namespace() -> Result<String> {
    let name = std::env::var("IPC_NAMESPACE").context("IPC_NAMESPACE is not set")?;
    ensure!(!name.is_empty(), "IPC_NAMESPACE is empty");
    Ok(name)
}
/// `--config PATH` and at most one of `modes`. `None` when help was printed.
pub fn arguments(help: &str, modes: &[&'static str]) -> Result<Option<(PathBuf, &'static str)>> {
    let mut args = std::env::args().skip(1);
    let (mut path, mut mode) = (None, "");
    while let Some(arg) = args.next() {
        if arg == "--config" {
            path = Some(args.next().context("--config requires a value")?.into());
        } else if let Some(known) = modes.iter().find(|known| **known == arg) {
            ensure!(mode.is_empty(), "use only one of {}", modes.join(", "));
            mode = known;
        } else if arg == "--help" || arg == "-h" {
            println!("{help}");
            return Ok(None);
        } else {
            bail!("unknown option {arg}; use --help");
        }
    }
    Ok(Some((path.context("--config required")?, mode)))
}

/// Binds the calling thread. Call it after the SDK threads exist, which would
/// otherwise inherit the mask.
#[cfg(target_os = "linux")]
pub fn pin(cpu: usize) -> Result<()> {
    ensure!(cpu < libc::CPU_SETSIZE as usize, "invalid CPU {cpu}");
    let result = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set)
    };
    ensure!(
        result == 0,
        "bind thread to CPU {cpu}: {}",
        std::io::Error::last_os_error()
    );
    Ok(())
}
#[cfg(not(target_os = "linux"))]
pub fn pin(_: usize) -> Result<()> {
    ensure!(false, "EMT requires Linux");
    Ok(())
}
/// A pinned thread owns its core and spins; any other sleeps.
pub fn idle(pinned: bool) {
    if pinned {
        std::hint::spin_loop();
    } else {
        std::thread::sleep(Duration::from_micros(50));
    }
}
