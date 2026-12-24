use anyhow::{bail, ensure, Context, Result};
use cn_equity::tonglian::{config::Config, feed, verify};
use std::path::PathBuf;
use std::time::Duration;

const HELP: &str = "tonglian-l2 --config PATH [--connect] [--duration-seconds N]
tonglian-l2 --config PATH --verify DIR
Validates the configuration only, unless --connect or --verify is given.
--connect receives SSE/SZSE ticks from the company feeder, publishes ten-level
books on iceoryx2 and prints JSON statistics. Run one process per trading day,
started before 9:15.
--verify rebuilds the books of an archived day, DIR/YYYYMMDD/mdl_*.csv, and
compares them with the exchange's own snapshots.";

fn main() {
    if let Err(error) = run() {
        eprintln!("tonglian-l2: {error:#}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (mut path, mut connect, mut seconds, mut archive) = (None, false, None, None);
    while let Some(arg) = args.next() {
        let mut value = || {
            args.next()
                .with_context(|| format!("{arg} requires a value"))
        };
        match arg.as_str() {
            "--config" => path = Some(PathBuf::from(value()?)),
            "--connect" => connect = true,
            "--verify" => archive = Some(PathBuf::from(value()?)),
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
    ensure!(!connect || archive.is_none(), "use --connect or --verify");
    if let Some(archive) = archive {
        return verify::run(&archive, &config.tracked()?, |line| println!("{line}"));
    }
    if !connect {
        println!("Tonglian L2 configuration valid; no connection");
        return Ok(());
    }
    feed::run(
        &config,
        seconds.map(Duration::from_secs),
        cn_equity::emt::process::stop_flag(),
        |line| println!("{line}"),
    )
}
