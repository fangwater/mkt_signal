use anyhow::Result;
use clap::Parser;
use order_common::TradingVenue;
use runtime_common::{affinity::maybe_pin_current_thread, exec_market::parse_venue};

#[derive(Parser)]
#[command(
    about = "Publish per-contract 15-second strict-crossing CDFs from BBO and closed candles"
)]
struct Args {
    /// Native futures market, e.g. binance-futures, binance-coin-futures or okex-futures.
    #[arg(long, value_parser = parse_venue)]
    venue: TradingVenue,
    #[arg(long)]
    core: Option<usize>,
}

fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    maybe_pin_current_thread(args.core, "PACED_CDF_CORE")?;
    mkt_signal::paced_cdf::run(args.venue)
}
