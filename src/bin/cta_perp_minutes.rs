//! Rebuild Perp one-minute rows from Tardis trades and incremental L2 with the
//! same aggregator that processes live data. Writes CSV; publishes nothing.
use anyhow::{ensure, Context, Result};
use chrono::{Duration, NaiveDate};
use clap::Parser;
use mkt_signal::{
    common::amount_threshold::AmountThreshold,
    cta_perp::symbol::bars::Minute,
    factor_pub::{
        tardis_input::{ReplayEvent, ReplayInput},
        trade_flow_feature_pub::local_baseline::LocalBaselineAggregator,
    },
};
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    source_root: PathBuf,
    #[arg(long)]
    symbol: String,
    /// First and last UTC day, inclusive.
    #[arg(long)]
    start: NaiveDate,
    #[arg(long)]
    end: NaiveDate,
    #[arg(long)]
    medium_threshold: f64,
    #[arg(long)]
    large_threshold: f64,
    /// Stop after this many hours; for quick comparisons.
    #[arg(long)]
    hours: Option<i64>,
    /// Merge Tardis snapshots into the held book instead of restarting it.
    #[arg(long)]
    merge_book_snapshots: bool,
    #[arg(long)]
    output: PathBuf,
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.start <= args.end, "start is after end");
    ensure!(!args.output.exists(), "output already exists");
    let threshold = AmountThreshold {
        medium_notional_threshold: args.medium_threshold,
        large_notional_threshold: args.large_threshold,
    };
    ensure!(threshold.is_online(), "invalid order-size thresholds");
    let files = |kind: &str| -> Result<Vec<PathBuf>> {
        args.start
            .iter_days()
            .take_while(|day| *day <= args.end)
            .map(|day| {
                let path = args.source_root.join(format!(
                    "binance_usd_{}/{kind}/binance-futures_{kind}_{day}_{}.csv.gz",
                    args.symbol.to_lowercase(),
                    args.symbol
                ));
                ensure!(path.is_file(), "missing {}", path.display());
                Ok(path)
            })
            .collect()
    };
    let mut input = ReplayInput::from_files(
        files("trades")?,
        files("incremental_book_L2")?,
        &args.symbol,
    )?;
    let midnight = |day: NaiveDate| {
        day.and_hms_opt(0, 0, 0)
            .map(|t| t.and_utc().timestamp_millis())
            .context("invalid day")
    };
    let start_ms = midnight(args.start)?;
    let mut end_ms = midnight(args.end + Duration::days(1))?;
    if let Some(hours) = args.hours {
        end_ms = end_ms.min(start_ms + hours * 3_600_000);
    }

    let mut aggregator = LocalBaselineAggregator::new();
    aggregator.enable_full_depth();
    if !args.merge_book_snapshots {
        aggregator.replace_book_on_snapshot();
    }
    let mut out = BufWriter::new(File::create_new(&args.output)?);
    writeln!(out, "{}", Minute::columns().join(","))?;
    let mut rows = 0;
    let mut drain = |aggregator: &mut LocalBaselineAggregator| -> Result<()> {
        aggregator.drain_ten_second_bars();
        for bar in aggregator.drain_sixty_second_bars() {
            let values: Vec<String> = Minute::from_baseline(&bar)
                .values()
                .iter()
                .map(f64::to_string)
                .collect();
            writeln!(out, "{}", values.join(","))?;
            rows += 1;
        }
        Ok(())
    };
    while let Some(event) = input.next_event()? {
        let timestamp = event.timestamp_us();
        if timestamp >= end_ms * 1000 {
            break;
        }
        match event {
            ReplayEvent::Trade(t) => {
                aggregator.on_trade_with_threshold(
                    timestamp,
                    t.side == 'B',
                    t.price,
                    t.amount,
                    threshold,
                );
            }
            ReplayEvent::Book(b) => {
                aggregator.on_book(timestamp, b.is_snapshot, &b.bids, &b.asks);
            }
        }
        drain(&mut aggregator)?;
    }
    aggregator.flush_until_ms(end_ms);
    drain(&mut aggregator)?;
    out.flush()?;
    println!("{} rows={rows}", args.symbol);
    Ok(())
}
