use anyhow::Result;
use cn_equity::emt::{engine_config::MonitorConfig, process};

const HELP: &str = "emt_account_monitor --config PATH [--connect]
Validates the configuration only, unless --connect is given.
--connect logs in to the EMT counter, read-only, and publishes the account's
orders, trades, funds and positions on iceoryx2 under IPC_NAMESPACE.";

fn main() {
    if let Err(error) = run() {
        eprintln!("emt_account_monitor: {error:#}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    let Some((path, mode)) = process::arguments(HELP, &["--connect"])? else {
        return Ok(());
    };
    let config = MonitorConfig::load(&path)?;
    if mode.is_empty() {
        println!("emt_account_monitor configuration valid; no SDK loaded, no connection");
        return Ok(());
    }
    watch(config)
}
#[cfg(feature = "emt-sdk")]
fn watch(config: MonitorConfig) -> Result<()> {
    let (namespace, stop) = (process::namespace()?, process::stop_flag());
    cn_equity::emt::monitor::run(&config, &namespace, stop, |line| {
        eprintln!("emt_account_monitor: {line}")
    })
}
#[cfg(not(feature = "emt-sdk"))]
fn watch(_: MonitorConfig) -> Result<()> {
    anyhow::bail!("build with --features emt-sdk and EMT_SDK_DIR set to the official headers")
}
