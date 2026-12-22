use anyhow::{bail, ensure, Context, Result};
use cn_equity::emt::config::Config;
use std::path::PathBuf;

const HELP: &str = "emt-l2 --config PATH [--connect] [--duration-seconds N]
Validates the configuration only, unless --connect is given.
--connect logs in to the EMT L2 gateway, publishes dat_pbs/emt/tick and snap
on iceoryx2 and prints JSON statistics. It places no orders.";

fn main() {
    if let Err(error) = run() {
        eprintln!("emt-l2: {error:#}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (mut path, mut connect, mut seconds) = (None, false, None);
    while let Some(arg) = args.next() {
        let mut value = || {
            args.next()
                .with_context(|| format!("{arg} requires a value"))
        };
        match arg.as_str() {
            "--config" => path = Some(PathBuf::from(value()?)),
            "--connect" => connect = true,
            "--duration-seconds" => {
                let limit: u64 = value()?.parse().context("invalid duration")?;
                ensure!(limit > 0, "duration must be positive");
                seconds = Some(limit);
            }
            "--help" | "-h" => {
                println!("{HELP}");
                return Ok(());
            }
            _ => bail!("unknown option {arg}; use --help"),
        }
    }
    let config = Config::load(&path.context("--config required")?)?;
    if !connect {
        println!(
            "EMT L2 configuration valid; {} channels; no SDK loaded, no connection",
            config.channels.len()
        );
        return Ok(());
    }
    receive(config, seconds)
}
#[cfg(feature = "emt-sdk")]
fn receive(config: Config, seconds: Option<u64>) -> Result<()> {
    cn_equity::emt::feed::run(
        &config,
        cn_equity::emt::local::SERVICES,
        seconds.map(std::time::Duration::from_secs),
        cn_equity::emt::process::stop_flag(),
        |line| println!("{line}"),
    )
}
#[cfg(not(feature = "emt-sdk"))]
fn receive(_: Config, _: Option<u64>) -> Result<()> {
    bail!("build with --features emt-sdk and EMT_SDK_DIR set to the official headers")
}
