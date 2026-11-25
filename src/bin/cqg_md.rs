use anyhow::{ensure, Context, Result};
use clap::Parser;
use cqg::{
    config::ConnectionConfig,
    contract::{ContractKey, ExchangeListing, ExchangeMap},
    market_data::{self, FeedConfig, SubscriptionSpec},
    proto::market_data_2::market_data_subscription::{DomType, Level},
    transport::RestartRequired,
};
use mkt_signal::cqg_md::CqgPublisher;
use serde::Deserialize;
use std::{path::PathBuf, process::ExitCode, time::Duration};
use symbol_utils::TradingVenue;
use tokio::signal::unix::{signal, SignalKind};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "config/cqg_md.toml")]
    config: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    stale_after_ms: u64,
    exchanges: Vec<Listing>,
    contracts: Vec<Contract>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    venue: TradingVenue,
    exchange_id: i32,
    abbreviation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contract {
    key: String,
    level: DataLevel,
    #[serde(default)]
    implied: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum DataLevel {
    L1,
    L2,
}

impl Settings {
    fn into_feed(self) -> Result<FeedConfig> {
        let exchanges =
            ExchangeMap::new(self.exchanges.into_iter().map(|listing| ExchangeListing {
                venue: listing.venue,
                exchange_id: listing.exchange_id,
                abbreviation: listing.abbreviation,
            }))?;
        ensure!(self.stale_after_ms > 0, "stale_after_ms must be positive");
        let subscriptions = self
            .contracts
            .into_iter()
            .map(|contract| {
                let key: ContractKey = contract.key.parse()?;
                ensure!(
                    exchanges.contains_venue(key.venue()),
                    "missing listing exchange for {key}"
                );
                let (level, dom) = match contract.level {
                    DataLevel::L1 => {
                        ensure!(!contract.implied, "implied DOM requires L2 for {key}");
                        (Level::TradesBbaVolumes, None)
                    }
                    DataLevel::L2 => (
                        Level::TradesBbaDom,
                        Some(if contract.implied {
                            DomType::ImpliedAndCombined
                        } else {
                            DomType::Combined
                        }),
                    ),
                };
                Ok(SubscriptionSpec { key, level, dom })
            })
            .collect::<Result<_>>()?;
        Ok(FeedConfig {
            exchanges,
            subscriptions,
            stale_after: Duration::from_millis(self.stale_after_ms),
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    env_logger::init();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            log::error!("{error:#}");
            ExitCode::from(if error.is::<RestartRequired>() { 75 } else { 1 })
        }
    }
}

async fn run(args: Args) -> Result<()> {
    let config = std::fs::read_to_string(&args.config)
        .with_context(|| format!("read CQG market data config {}", args.config.display()))?;
    let feed = toml::from_str::<Settings>(&config)?.into_feed()?;
    let connection = ConnectionConfig::from_env()?;
    let mut publisher = CqgPublisher::new(&feed.subscriptions)?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    market_data::run(
        &feed,
        &connection.url,
        &connection.logon,
        |update| publisher.publish(update),
        async {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        },
    )
    .await
}
