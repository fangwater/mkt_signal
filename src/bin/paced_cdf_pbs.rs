use anyhow::{bail, Result};
use clap::Parser;
use iceoryx2::prelude::{ipc, NodeBuilder};
use mkt_signal::paced_cdf::{
    connect,
    message::{decode, Frame},
};
use order_common::{Side, TradingVenue};
use runtime_common::{affinity::maybe_pin_current_thread, exec_market::parse_venue};
use std::time::{Duration, Instant};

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
    /// Read one live, current-slot curve for this normalized symbol and exit.
    #[arg(long)]
    sample: Option<String>,
}

fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    maybe_pin_current_thread(args.core, "PACED_CDF_CORE")?;
    if let Some(symbol) = args.sample {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let client = connect(&node, args.venue)?;
        let start = Instant::now();
        let mut next_request = start;
        while start.elapsed() < Duration::from_secs(20) {
            if Instant::now() >= next_request {
                client.request(&symbol)?;
                next_request = Instant::now() + Duration::from_secs(1);
            }
            while let Some(sample) = client.updates.receive()? {
                let now = runtime_common::time_util::get_timestamp_us();
                match decode(sample.payload(), args.venue)? {
                    Frame::NoSamples(key, end_us)
                        if key == symbol && (0..15_000_000).contains(&(now - end_us)) =>
                    {
                        println!("{} {key} end_us={end_us} n=0", args.venue.data_pub_slug());
                        return Ok(());
                    }
                    Frame::Curve(key, curve)
                        if key == symbol && (0..15_000_000).contains(&(now - curve.end_us)) =>
                    {
                        println!(
                            "{} {key} end_us={} n={} buy_l1={} sell_l1={}",
                            args.venue.data_pub_slug(),
                            curve.end_us,
                            curve.sample_count(),
                            curve.cross_probabilities(Side::Buy, 0.0, 1.0).1,
                            curve.cross_probabilities(Side::Sell, 0.0, 1.0).1
                        );
                        return Ok(());
                    }
                    _ => {}
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        bail!("no current 15-second CDF for {symbol}");
    }
    mkt_signal::paced_cdf::run(args.venue)
}
