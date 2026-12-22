use anyhow::Result;
use cn_equity::emt::{engine_config::EngineConfig, process};

const HELP: &str = "emt_engine --config PATH [--connect | --execute]
Validates the configuration only, unless --connect or --execute is given.
--connect logs in to the EMT counter, publishes the account's orders, trades,
funds and positions on iceoryx2 under IPC_NAMESPACE, and serves queries. Orders
and cancels are refused.
--execute does the same and passes on orders and cancels. It checks nothing;
that is the task of pre_trade.";

fn main() {
    if let Err(error) = run() {
        eprintln!("emt_engine: {error:#}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    let modes = ["--connect", "--execute"];
    let Some((path, mode)) = process::arguments(HELP, &modes)? else {
        return Ok(());
    };
    let config = EngineConfig::load(&path)?;
    if mode.is_empty() {
        println!("emt_engine configuration valid; no SDK loaded, no connection");
        return Ok(());
    }
    serve(config, mode == "--execute")
}
#[cfg(feature = "emt-sdk")]
fn serve(config: EngineConfig, execute: bool) -> Result<()> {
    let (namespace, stop) = (process::namespace()?, process::stop_flag());
    cn_equity::emt::engine::run(&config, &namespace, execute, stop, |line| {
        eprintln!("emt_engine: {line}")
    })
}
#[cfg(not(feature = "emt-sdk"))]
fn serve(_: EngineConfig, _: bool) -> Result<()> {
    anyhow::bail!("build with --features emt-sdk and EMT_SDK_DIR set to the official headers")
}
