//! Sample the existing local feeds to weight Binance USD-M websocket shards.
use anyhow::{ensure, Result};
use clap::Parser;
use iceoryx2::prelude::*;
use mkt_parsers::msg::mkt_msg::KlineMsg;
use mkt_signal::spread_pbs::zmq_forward::decode_bbo_meta;
use std::{
    collections::BTreeMap,
    io::{self, Write},
    time::{Duration, Instant},
};

#[derive(Parser)]
struct Args {
    /// Sample complete candle periods on the production IPC feeds.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=5760))]
    periods: u32,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let subscribe = |name: &str| -> Result<_> {
        Ok(node
            .service_builder(&ServiceName::new(name)?)
            .publish_subscribe::<[u8; 128]>()
            .open()?
            .subscriber_builder()
            .buffer_size(8192)
            .create()?)
    };
    let book = subscribe("spread_pbs/binance-futures/ask_bid_spread")?;
    let candles = subscribe("dat_pbs/binance-futures/kline_15s")?;
    let now = runtime_common::time_util::get_timestamp_us();
    let start = (now / 15_000_000 + 1) * 15_000_000;
    let end = start + i64::from(args.periods) * 15_000_000;
    // Allow one extra slot for candles published after the last trade in the window.
    let deadline = Instant::now() + Duration::from_micros((end - now + 15_000_000) as u64);
    let mut counts = BTreeMap::<String, (u64, u64)>::new();
    while Instant::now() < deadline {
        for _ in 0..8192 {
            let Some(packet) = book.receive()? else { break };
            let meta = decode_bbo_meta(packet.payload())?;
            if (start..end).contains(&meta.event_ts_us) {
                if let Some(entry) = counts.get_mut(meta.symbol) {
                    entry.0 += 1;
                } else {
                    counts.insert(meta.symbol.to_owned(), (1, 0));
                }
            }
        }
        for _ in 0..8192 {
            let Some(packet) = candles.receive()? else {
                break;
            };
            let candle = KlineMsg::from_bytes(packet.payload())?;
            if (start / 1000..end / 1000).contains(&candle.timestamp) {
                counts.entry(candle.symbol).or_default().1 += candle.count;
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    ensure!(counts.values().any(|v| v.0 > 0), "no quotes observed");
    ensure!(counts.values().any(|v| v.1 > 0), "no trades observed");
    let mut out = io::BufWriter::new(io::stdout().lock());
    for (symbol, (quotes, trades)) in counts {
        writeln!(out, "{symbol}\t{quotes}\t{trades}")?;
    }
    out.flush()?;
    Ok(())
}
