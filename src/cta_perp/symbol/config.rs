//! Deployment files of the Perp S41 and Top6 strategies. The combination
//! method is fixed (v4); operators edit only the Redis values in `params`.
use super::{FactorBook, HISTORY_DAYS};
use anyhow::{ensure, Context, Result};
use period_pbs::kafka::KafkaConsumerConfig;
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub book: PathBuf,
    pub history_dir: PathBuf,
    pub strategy_name: String,
    #[serde(default = "default_history_days")]
    pub(super) history_days: usize,
    /// Merge book snapshots into the held levels. By default a snapshot
    /// restarts the book, like the lgq research data.
    #[serde(default)]
    pub(super) merge_book_snapshots: bool,
    pub(super) kafka: KafkaConsumerConfig,
}

fn default_history_days() -> usize {
    HISTORY_DAYS
}

/// A deployment's stable publisher identity determines its baseline and scope.
/// The two S41 deployments share one factor definition, never mutable state.
#[derive(Clone, Copy)]
pub struct Profile {
    pub environment: &'static str,
    pub label: &'static str,
    pub source: &'static str,
    pub port: u16,
    pub strategy: &'static str,
    pub book: &'static str,
    pub symbols: &'static [&'static str],
    pub history_days: usize,
}

const S41: &str = include_str!("../../../config/cta_perp/s41_symbol_deploy.json");
pub const PROFILES: [Profile; 3] = [
    Profile {
        environment: "cta-perp-s41",
        label: "Perp S41",
        source: "binance_exec_rx01",
        port: 19227,
        strategy: "cta-perp-s41-bn-pos",
        book: S41,
        symbols: &[],
        history_days: 176,
    },
    Profile {
        environment: "cta-top6",
        label: "Perp Top6",
        source: "binance_exec_lgq_rx02_27",
        port: 19226,
        strategy: "cta-top6-bn-pos",
        book: include_str!("../../../config/cta_perp/top6_symbol_deploy.json"),
        symbols: &[],
        history_days: HISTORY_DAYS,
    },
    Profile {
        environment: "cta-perp-s41-btc-eth-sol-bnb",
        label: "Perp S41 · BTC/ETH/SOL/BNB",
        source: "binance_exec_rx03",
        port: 19228,
        strategy: "cta-perp-s41-btc-eth-sol-bnb-bn-pos",
        book: S41,
        symbols: &["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"],
        history_days: 176,
    },
];

impl Config {
    pub fn profile(&self) -> Result<Profile> {
        PROFILES
            .into_iter()
            .find(|p| p.strategy == self.strategy_name)
            .context("unknown Perp publisher")
    }

    pub fn load_book(&self) -> Result<FactorBook> {
        let profile = self.profile()?;
        let mut book = FactorBook::parse(&fs::read_to_string(&self.book)?)?;
        ensure!(
            book == FactorBook::parse(profile.book)?,
            "Perp baseline does not match the release"
        );
        if !profile.symbols.is_empty() {
            book.symbols
                .retain(|s, _| profile.symbols.contains(&s.as_str()));
            ensure!(
                book.symbols.len() == profile.symbols.len(),
                "missing Perp symbols"
            );
        }
        Ok(book)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self =
            toml::from_str(&fs::read_to_string(path)?).context("parse Perp config")?;
        let parent = path.parent().unwrap_or(Path::new("."));
        config.book = parent.join(&config.book);
        config.history_dir = parent.join(&config.history_dir);
        let profile = config.profile()?;
        ensure!(
            (profile.history_days..=365).contains(&config.history_days),
            "invalid history_days"
        );
        ensure!(
            config.kafka.group_id == profile.environment
                && config.kafka.client_id == profile.environment,
            "Perp Kafka identity mismatch"
        );
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profiles_have_isolated_state_and_accept_no_algorithm_setting() {
        let mut paths = std::collections::BTreeSet::new();
        for (profile, (symbols, factors)) in
            PROFILES.into_iter().zip([(18, 220), (6, 117), (4, 149)])
        {
            let path = Path::new("config/cta_perp")
                .join(format!("{}.toml", profile.environment.replace('-', "_")));
            let cfg = Config::load(&path).unwrap();
            assert_eq!(cfg.strategy_name, profile.strategy);
            assert_eq!(cfg.history_days, profile.history_days);
            assert!(paths.insert(cfg.history_dir.clone()));
            let book = cfg.load_book().unwrap();
            assert_eq!(book.symbols.len(), symbols);
            assert_eq!(
                book.symbols.values().map(|r| r.count).sum::<usize>(),
                factors
            );
            let dir = tempfile::tempdir().unwrap();
            let edited = dir.path().join("c.toml");
            let text = fs::read_to_string(&path).unwrap();
            fs::write(&edited, format!("algorithm = \"v0\"\n{text}")).unwrap();
            assert!(Config::load(&edited).is_err());
        }
    }
}
