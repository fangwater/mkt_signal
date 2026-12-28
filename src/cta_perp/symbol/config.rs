//! Perp profiles share the original CTA rule and signal schema. Only the
//! manifest supplies the mapping from a rule name to its raw feature.
use super::{FactorBook, HISTORY_DAYS};
use crate::cta_factor_calc::config::{Combination, FactorRule, Interval, Market, SignalParameters};
use crate::cta_perp::config::{CtaPerpConfig, FactorNqRule, PositionAlgorithm};
use anyhow::{ensure, Context, Result};
use period_pbs::kafka::KafkaConsumerConfig;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

pub const INTERVALS: [Interval; 3] = [
    Interval::FiveMinutes,
    Interval::FifteenMinutes,
    Interval::Hour,
];

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub book: PathBuf,
    pub history_dir: PathBuf,
    pub strategy_name: String,
    #[serde(default = "default_history_days")]
    pub(super) history_days: usize,
    pub signals: BTreeMap<Interval, SignalParameters>,
    /// Only edited frequencies need a rule list in addition to the original book.
    #[serde(default)]
    pub factor_rules: BTreeMap<Interval, Vec<FactorRule>>,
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

    pub fn base_book(&self) -> Result<FactorBook> {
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

    pub(super) fn load(path: &Path) -> Result<Self> {
        Self::parse(path, &fs::read_to_string(path)?)
    }

    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        let mut config: Self = toml::from_str(text).context("parse Perp config")?;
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
        ensure!(
            config.signals.keys().copied().eq(INTERVALS)
                && config.factor_rules.keys().all(|i| INTERVALS.contains(i)),
            "Perp requires the 5min, 15min and 1h signals"
        );
        Ok(config)
    }

    pub fn combinations(&self, book: &FactorBook) -> Result<BTreeMap<String, Combination>> {
        let profile = self.profile()?;
        let group = profile.environment[4..].replace('-', "_");
        let mut output = BTreeMap::new();
        for (&interval, signal) in &self.signals {
            let name = format!("{group}_binance-futures_{}", interval.name());
            let combination = Combination {
                name: name.clone(),
                strategy_group: group.clone(),
                symbol_group: None,
                venue: Market::BinanceFutures,
                interval,
                reference_venue: None,
                factor_rules: self
                    .factor_rules
                    .get(&interval)
                    .cloned()
                    .unwrap_or_else(|| book.rules(interval)),
                parameters: BTreeMap::new(),
                signal: Some(signal.clone()),
            };
            book.position_config(&combination)?;
            output.insert(name, combination);
        }
        Ok(output)
    }

    pub fn replace(&mut self, book: &FactorBook, edited: Combination) -> Result<()> {
        let mut previous = self
            .combinations(book)?
            .remove(&edited.name)
            .context("未知频段配置")?;
        previous.factor_rules.clone_from(&edited.factor_rules);
        previous.signal.clone_from(&edited.signal);
        ensure!(previous == edited, "不可修改本策略的品种范围、频率或市场");
        book.position_config(&edited)?;
        let i = edited.interval;
        self.signals
            .insert(i, edited.signal.context("缺少信号配置")?);
        if edited.factor_rules == book.rules(i) {
            self.factor_rules.remove(&i);
        } else {
            self.factor_rules.insert(i, edited.factor_rules);
        }
        Ok(())
    }
}

impl FactorBook {
    fn rules(&self, interval: Interval) -> Vec<FactorRule> {
        let mut rows = Vec::new();
        for (symbol, rules) in &self.symbols {
            for r in rules
                .factors
                .iter()
                .filter(|r| r.frequency.interval() == interval)
            {
                rows.push(FactorRule {
                    symbol: symbol.clone(),
                    nq: r.nq.clone().unwrap_or_else(|| "关闭".into()),
                    weight: f64::from(r.sign),
                    factor: r.name.clone(),
                    venue: None,
                    interval: None,
                    reference_venue: None,
                });
            }
        }
        rows
    }

    /// The legacy baseline evaluator cannot resolve depth-book feature IDs.
    /// Validate them against the scoped book, then use the same v0 controls.
    pub(crate) fn position_config(&self, combination: &Combination) -> Result<CtaPerpConfig> {
        let signal = combination.signal.as_ref().context("缺少策略参数")?;
        ensure!(
            signal.position_algorithm == PositionAlgorithm::V0
                && signal.spread.is_none()
                && signal
                    .symbol_overrides
                    .keys()
                    .all(|s| self.symbols.contains_key(s)),
            "只支持当前策略范围内的逐因子开平仓"
        );
        let mut rules = Vec::new();
        for row in &combination.factor_rules {
            ensure!(
                row.venue.is_none()
                    && row.interval.is_none()
                    && row.reference_venue.is_none()
                    && row.weight.abs() == 1.0,
                "只接受标的、nq、符号（1 或 -1）和因子"
            );
            let source = self.symbols.get(&row.symbol).context("标的不属于该策略")?;
            ensure!(source.factors.iter().any(|r| r.frequency.interval()==combination.interval && r.name==row.factor),
                "因子不属于所选品种和频段");
            rules.push(FactorNqRule {
                symbol: row.symbol.clone(),
                nq: row.nq.clone(),
                sign: row.weight as i8,
                factor: row.factor.clone(),
            });
        }
        let config = signal.position_config(combination.interval, rules);
        config.validate_position_rules()?;
        Ok(config)
    }
}
