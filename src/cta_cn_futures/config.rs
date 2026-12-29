use crate::cta_factor_calc::config::Interval;
use crate::cta_perp::config::{CombinationConfig, EntryConfig, ExecutionConfig, PositionAlgorithm};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddrV4,
    path::{Path, PathBuf},
};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub name: String,
    pub exchange: String,
    pub symbol: String,
    pub interval: String,
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    /// Lots held per v1/v2 direction (v0 ledgers keep their persisted multiplier).
    /// At least the exchange's minimum opening order (GFEX LC: 2 lots since
    /// 2026-09-22) so every opening is valid.
    #[serde(default = "one_lot")]
    pub lots_per_rule: i32,
    #[serde(default)]
    pub position_algorithm: PositionAlgorithm,
    pub dominant_url: String,
    pub history_grpc: String,
    pub history_days: i64,
    pub redis_endpoint: SocketAddrV4,
    pub data_directory: PathBuf,
    pub bind: String,
    pub entry: EntryConfig,
    pub exits: ExecutionConfig,
    /// v2 thresholds on the mean factor position; unused by v0/v1.
    #[serde(default, skip_serializing_if = "CombinationConfig::is_default")]
    pub combination: CombinationConfig,
    pub rules: Vec<Rule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<PublicationConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub frequencies: BTreeMap<String, FrequencyConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub day: Option<super::momentum::DayConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_products: Vec<PathBuf>,
    /// How the product's frequencies form its one position (v3 by default).
    #[serde(default, skip_serializing_if = "Aggregate::is_default")]
    pub aggregate: Aggregate,
    /// Primary only: per-sector defaults of the product combination and lots,
    /// keyed by [`super::sectors::NAMES`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sectors: BTreeMap<String, super::sectors::Sector>,
    /// Factors a local process computes, voted on like 1-minute rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_votes: Option<super::option_votes::Settings>,
    #[serde(skip)]
    product_runtime: Option<ProductRuntime>,
    /// Runtime roster membership (`publication.products` of the group): a
    /// product off the roster trades nothing and every target is zero.
    #[serde(skip, default = "enabled_by_default")]
    active: bool,
}

/// The product position. `v3` averages every trading frequency's per-factor
/// positions, sampled on every 1-minute close, and holds one position
/// of `lots` with the combination thresholds; `per_frequency` publishes each
/// frequency on its own (the earlier behaviour).
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Aggregate {
    #[serde(default)]
    pub algorithm: AggregateAlgorithm,
    /// Lots of the product position; absent takes the largest lots the
    /// product's frequencies configure (2 where the venue's minimum opening
    /// order is 2, e.g. AP and LC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lots: Option<i32>,
    #[serde(default, skip_serializing_if = "CombinationConfig::is_default")]
    pub combination: CombinationConfig,
}
impl Aggregate {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AggregateAlgorithm {
    #[default]
    V3,
    PerFrequency,
    /// The same mean as `v3` held directly: `round(mean * lots)` lots (halves
    /// away from zero), without the combination thresholds.
    Mean,
}

#[derive(Clone)]
struct ProductRuntime {
    state_directory: PathBuf,
    token_directory: PathBuf,
    publication: Option<PublicationConfig>,
    /// The primary's settings for this product's sector.
    sector: Option<super::sectors::Sector>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FrequencyConfig {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) lots_per_rule: Option<i32>,
    #[serde(default)]
    pub position_algorithm: PositionAlgorithm,
    pub entry: EntryConfig,
    pub exits: ExecutionConfig,
    #[serde(default, skip_serializing_if = "CombinationConfig::is_default")]
    pub combination: CombinationConfig,
    pub rules: Vec<Rule>,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationConfig {
    pub enabled: bool,
    pub manager_url: String,
    pub source_id: String,
    pub token_env: String,
    #[serde(default)]
    pub include_trading_day: bool,
    pub per_factor_intervals: BTreeSet<String>,
    /// Superseded: every bound member without a local engine now targets zero.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retire_hourly_factor_members: bool,
    /// Trading roster. A configured product missing from it keeps publishing,
    /// with every target at zero; absent means every configured product trades.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub products: Option<BTreeSet<String>>,
    /// Manager account login (`KEY=value` lines with CN_FUTURES_ADMIN_USERNAME
    /// and CN_FUTURES_ADMIN_PASSWORD) used to bind this instance's strategy
    /// groups and members automatically; absent disables automatic binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager_login: Option<PathBuf>,
}

impl PublicationConfig {
    pub fn trades(&self, product: &str) -> bool {
        self.products
            .as_ref()
            .is_none_or(|products| products.contains(product))
    }
}

/// Hourly history a product added at runtime loads.
const NEW_PRODUCT_HISTORY_DAYS: i64 = 240;

fn one_lot() -> i32 {
    1
}
fn enabled_by_default() -> bool {
    true
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub symbol: String,
    pub factor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub sign: i8,
    #[serde(rename = "NQ")]
    pub nq: String,
    /// New-library rules: the raw factor's rolling-mean window in bars
    /// before the z-score; absent (or 1) uses the raw value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smoothing: Option<usize>,
}
impl Rule {
    pub fn key(&self) -> &str {
        self.id.as_deref().unwrap_or(&self.factor)
    }

    pub fn smoothing(&self) -> usize {
        self.smoothing.unwrap_or(1)
    }

    /// The new-library factor of an intraday rule; `None` for cn_features.
    pub fn new_factor(&self) -> Option<super::newlib::Factor> {
        super::newlib::Factor::intraday(&self.factor)
    }

    pub fn formula_name(&self) -> String {
        format!("cn_features_{}", self.factor.to_ascii_lowercase())
    }

    pub fn gates(&self) -> Result<Option<(f64, f64)>> {
        if matches!(self.nq.as_str(), "关" | "关闭") {
            return Ok(None);
        }
        let (a, b) = self.nq.split_once('/').unwrap_or((&self.nq, &self.nq));
        let (a, b) = (a.parse::<f64>()?, b.parse::<f64>()?);
        ensure!(
            a.is_finite() && b.is_finite() && (0.0..=1.0).contains(&a) && (0.0..=1.0).contains(&b),
            "invalid NQ gates"
        );
        Ok(Some((a, b)))
    }
}
impl Config {
    /// The cn_features formulas of the rules (new-library rules excluded).
    pub fn factor_names(&self) -> Vec<String> {
        self.rules
            .iter()
            .filter(|rule| rule.new_factor().is_none())
            .map(Rule::formula_name)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn trades_day(&self) -> bool {
        self.active && self.day.as_ref().is_some_and(|day| day.enabled)
    }

    /// The Manager strategy group: `cn-futures-time-series-NN` names the group
    /// itself (2026-12-17); the earlier `cta-cn_futures-NN[-<interval>]` maps
    /// to `cn-futures-NN`. Additional products append `-<product>`.
    pub fn strategy_group(&self) -> Result<String> {
        let instance_ok = |instance: &str| {
            instance.len() == 2 && instance.bytes().all(|b| b.is_ascii_digit()) && instance != "00"
        };
        let mut group = if let Some(tail) = self.name.strip_prefix("cn-futures-time-series-") {
            // A minute frequency's configuration appends its own interval.
            let (instance, frequency) = tail
                .split_once('-')
                .map_or((tail, None), |(id, f)| (id, Some(f)));
            ensure!(
                instance_ok(instance) && frequency.is_none_or(|f| f == self.interval),
                "time-series CTA requires instance 01..99 and its own frequency suffix"
            );
            format!("cn-futures-time-series-{instance}")
        } else {
            let tail = self.name.strip_prefix("cta-cn_futures-").context(
                "native CTA name must be cn-futures-time-series-NN (or the earlier cta-cn_futures-NN)",
            )?;
            let (instance, frequency) = tail
                .split_once('-')
                .map_or((tail, None), |(id, f)| (id, Some(f)));
            ensure!(
                instance_ok(instance) && frequency.is_none_or(|f| f == self.interval),
                "native CTA requires instance 01..99 and its own frequency suffix"
            );
            format!("cn-futures-{instance}")
        };
        if self.is_additional_product() {
            group.push('-');
            group.push_str(&self.symbol.to_ascii_lowercase());
        }
        Ok(group)
    }
    /// Panel path relative to the instance root: empty for the primary product.
    pub fn panel_path(&self) -> String {
        if self.is_additional_product() {
            format!("products/{}/", self.symbol.to_ascii_lowercase())
        } else {
            String::new()
        }
    }
    pub fn summarizes(&self) -> bool {
        self.aggregate.algorithm != AggregateAlgorithm::PerFrequency
    }
    /// The sector defaults this product inherits from the primary.
    pub fn sector(&self) -> Option<&super::sectors::Sector> {
        match &self.product_runtime {
            Some(product) => product.sector.as_ref(),
            None => super::sectors::of(&self.symbol).and_then(|name| self.sectors.get(name)),
        }
    }
    /// v3 thresholds: the product's own when set, else its sector's.
    pub fn product_combination(&self) -> CombinationConfig {
        if !self.aggregate.combination.is_default() {
            return self.aggregate.combination.clone();
        }
        self.sector()
            .and_then(|sector| sector.combination.clone())
            .unwrap_or_default()
    }
    /// Lots of the v3 product position: the product's own, else its
    /// sector's, else the largest its frequencies configure, raised to the
    /// exchange minimum opening order.
    pub fn product_lots(&self) -> i32 {
        self.aggregate
            .lots
            .or(self.sector().and_then(|sector| sector.lots))
            .unwrap_or_else(|| {
                self.frequencies
                    .values()
                    .filter_map(|frequency| frequency.lots_per_rule)
                    .chain([
                        self.lots_per_rule,
                        super::order_limits::minimum_open(&self.symbol),
                    ])
                    .max()
                    .unwrap_or(1)
            })
    }
    /// Whether this frequency may hold a position: enabled and on the roster.
    pub fn trading(&self) -> bool {
        self.enabled && self.active
    }
    pub fn active(&self) -> bool {
        self.active
    }
    pub fn set_active(&mut self, active: bool) {
        self.active = active;
    }
    pub fn is_additional_product(&self) -> bool {
        self.product_runtime.is_some()
    }
    /// A new product of this (primary) instance: the primary's runtime
    /// settings, no factors, every frequency off and off the roster.
    pub fn new_product(&self, symbol: &str) -> Result<Config> {
        ensure!(
            !self.is_additional_product(),
            "new products derive from the primary configuration"
        );
        let exchange = match cn_futures_core::segments::exchange_of(symbol) {
            Some("xsge") => "SHFE",
            Some("xsie") => "INE",
            Some("xdce") => "DCE",
            Some("xzce") => "CZCE",
            Some("xgfe") => "GFEX",
            Some("ccfx") => "CFFEX",
            _ => anyhow::bail!("{symbol} is not a known domestic futures product"),
        };
        let mut cfg = self.clone();
        cfg.symbol = symbol.to_owned();
        cfg.exchange = exchange.to_owned();
        cfg.enabled = false;
        cfg.rules.clear();
        cfg.frequencies.clear();
        cfg.day = None;
        cfg.option_votes = None;
        cfg.additional_products.clear();
        cfg.sectors.clear();
        cfg.publication = None;
        cfg.data_directory = self.data_directory.join("products").join(symbol);
        // Long hourly windows (240 bars of the new library) warm up in time.
        cfg.history_days = cfg.history_days.max(NEW_PRODUCT_HISTORY_DAYS);
        cfg.attach_to(self);
        cfg.set_active(false);
        cfg.validate()?;
        Ok(cfg)
    }
    /// File name of a product configuration next to the primary's, e.g.
    /// `cta_cn_futures_01_rb.json`.
    pub fn product_file_name(&self, symbol: &str) -> String {
        format!(
            "{}_{}.json",
            self.name.replace('-', "_"),
            symbol.to_ascii_lowercase()
        )
    }
    pub fn attach_to(&mut self, primary: &Config) {
        let publication = primary.publication.clone().map(|mut settings| {
            settings.token_env.push('_');
            settings.token_env.push_str(&self.symbol);
            settings
        });
        self.product_runtime = Some(ProductRuntime {
            state_directory: primary.data_directory.join("products").join(&self.symbol),
            token_directory: primary.token_directory(),
            publication,
            sector: super::sectors::of(&self.symbol)
                .and_then(|name| primary.sectors.get(name))
                .cloned(),
        });
    }
    pub fn state_directory(&self) -> &Path {
        self.product_runtime
            .as_ref()
            .map_or(self.data_directory.as_path(), |product| {
                product.state_directory.as_path()
            })
    }
    /// Publish tokens minted by automatic binding, one private file per token
    /// environment name; shared by every product of the instance.
    pub fn token_directory(&self) -> PathBuf {
        self.product_runtime.as_ref().map_or_else(
            || self.data_directory.join("manager-tokens"),
            |product| product.token_directory.clone(),
        )
    }
    pub fn publication_settings(&self) -> Option<&PublicationConfig> {
        if let Some(product) = &self.product_runtime {
            product.publication.as_ref()
        } else {
            self.publication.as_ref()
        }
    }
    pub fn exchange_codes(
        &self,
    ) -> Result<(
        cn_futures_core::session::Exchange,
        cn_market_proto::Exchange,
    )> {
        use cn_futures_core::session::Exchange as Core;
        use cn_market_proto::Exchange as Grpc;
        match (
            self.exchange.as_str(),
            cn_futures_core::segments::exchange_of(&self.symbol),
        ) {
            ("CFFEX", Some("ccfx")) => Ok((Core::Ccfx, Grpc::Cffex)),
            ("SHFE", Some("xsge")) => Ok((Core::Xsge, Grpc::Shfe)),
            ("INE", Some("xsie")) => Ok((Core::Xsie, Grpc::Ine)),
            ("CZCE", Some("xzce")) => Ok((Core::Xzce, Grpc::Czce)),
            ("DCE", Some("xdce")) => Ok((Core::Xdce, Grpc::Dce)),
            ("GFEX", Some("xgfe")) => Ok((Core::Xgfe, Grpc::Gfex)),
            _ => anyhow::bail!(
                "unsupported native CTA market {}/{}",
                self.exchange,
                self.symbol
            ),
        }
    }
    pub fn native_prefix(&self) -> String {
        if matches!(self.exchange.as_str(), "CFFEX" | "CZCE") {
            self.symbol.clone()
        } else {
            self.symbol.to_ascii_lowercase()
        }
    }
    pub fn interval_kind(&self) -> Result<Interval> {
        match self.interval.as_str() {
            "1min" => Ok(Interval::Minute),
            "5min" => Ok(Interval::FiveMinutes),
            "15min" => Ok(Interval::FifteenMinutes),
            "1h" => Ok(Interval::Hour),
            _ => anyhow::bail!("unsupported native CTA interval {}", self.interval),
        }
    }
    pub fn load(path: &Path) -> Result<Self> {
        let cfg: Self =
            serde_json::from_slice(&std::fs::read(path).context("read CN CTA config")?)?;
        ensure!(
            cfg.interval == "1h",
            "the root strategy and its existing ledger must remain 1h"
        );
        cfg.validate()?;
        Ok(cfg)
    }
    pub fn for_interval(&self, interval: Interval) -> Self {
        let mut cfg = self.clone();
        cfg.frequencies.clear();
        cfg.day = None;
        cfg.option_votes = None;
        cfg.additional_products.clear();
        if interval == Interval::Hour {
            return cfg;
        }
        let settings = self
            .frequencies
            .get(interval.name())
            .cloned()
            .unwrap_or_else(|| FrequencyConfig {
                enabled: false,
                lots_per_rule: None,
                position_algorithm: self.position_algorithm,
                entry: self.entry.clone(),
                exits: self.exits.clone(),
                combination: self.combination.clone(),
                rules: Vec::new(),
            });
        cfg.name = format!("{}-{}", self.name, interval.name());
        cfg.interval = interval.name().into();
        cfg.enabled = settings.enabled;
        cfg.lots_per_rule = settings.lots_per_rule.unwrap_or(self.lots_per_rule);
        cfg.position_algorithm = settings.position_algorithm;
        cfg.entry = settings.entry;
        cfg.exits = settings.exits;
        cfg.combination = settings.combination;
        cfg.rules = settings.rules;
        cfg
    }
    pub fn validate(&self) -> Result<()> {
        let cfg = self;
        cfg.strategy_group()?;
        if let Some(day) = &cfg.day {
            ensure!(
                cfg.interval == "1h" && day.factor.is_none_or(|f| f.supports(&cfg.symbol)),
                "invalid day factor for {}",
                cfg.symbol
            );
            ensure!(
                day.factor.is_some() || !day.rules.is_empty(),
                "day needs its momentum factor or rules"
            );
            super::day_rules::validate(&cfg.symbol, &day.rules)?;
            ensure!(
                !day.enabled || cfg.summarizes(),
                "day requires v3 aggregation"
            );
        }
        if let Some(votes) = &cfg.option_votes {
            votes.validate()?;
            ensure!(cfg.summarizes(), "option votes require product aggregation");
        }
        cn_futures_pbs::config::Redis {
            endpoint: cfg.redis_endpoint,
        }
        .validate()?;
        if let Some(publication) = cfg.publication_settings() {
            let url = reqwest::Url::parse(&publication.manager_url)
                .context("invalid native Manager URL")?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "Manager URL must be HTTP(S) without credentials/query/fragment"
            );
            ensure!(
                !publication.source_id.is_empty()
                    && publication
                        .source_id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
                "invalid native publication source_id"
            );
            ensure!(
                !publication.token_env.is_empty()
                    && publication
                        .token_env
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "invalid native publication token environment name"
            );
            ensure!(
                publication.per_factor_intervals.is_empty(),
                "one-lot targets require one aggregate Manager member per frequency; migrate old per-factor members first"
            );
        }

        cfg.exchange_codes()?;
        ensure!(
            cfg.symbol.bytes().all(|b| b.is_ascii_uppercase()),
            "expected upper-case product"
        );
        cfg.interval_kind()?;
        ensure!(
            (1..=100).contains(&cfg.lots_per_rule)
                && cfg
                    .frequencies
                    .values()
                    .all(|f| f.lots_per_rule.is_none_or(|lots| (1..=100).contains(&lots))),
            "lots_per_rule must be 1..100"
        );
        ensure!(
            (60..=730).contains(&cfg.history_days),
            "history_days must be 60..730"
        );
        ensure!(
            cfg.rules.len() <= 128 && (!cfg.enabled || !cfg.rules.is_empty()),
            "enabled frequency requires 1..128 factor rules"
        );
        let mut seen = std::collections::BTreeSet::new();
        for rule in &cfg.rules {
            ensure!(
                rule.symbol == cfg.symbol,
                "rule {} is for {}, not {}",
                rule.key(),
                rule.symbol,
                cfg.symbol
            );
            ensure!(
                matches!(rule.sign, -1 | 1),
                "rule {} has sign {}; use -1 or 1",
                rule.key(),
                rule.sign
            );
            ensure!(
                rule.id.as_ref().is_none_or(|id| !id.is_empty()
                    && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')),
                "invalid factor rule ID"
            );
            ensure!(
                seen.insert(rule.key().to_ascii_lowercase()),
                "duplicate factor rule ID"
            );
            rule.gates()
                .with_context(|| format!("rule {} has invalid NQ {:?}", rule.key(), rule.nq))?;
            if let Some(factor) = rule.new_factor() {
                ensure!(
                    matches!(cfg.interval.as_str(), "1h" | "1min")
                        && cfg.position_algorithm == PositionAlgorithm::V2,
                    "new-library factor {} needs the 1h or 1min frequency with v2",
                    rule.factor
                );
                let days = if cfg.interval == "1h" {
                    factor.hourly_history_days()
                } else {
                    factor.minute_history_days()
                };
                ensure!(
                    cfg.history_days >= days,
                    "new-library factor {} needs history_days >= {days} (the product has {})",
                    rule.factor,
                    cfg.history_days
                );
                ensure!(
                    (1..=240).contains(&rule.smoothing()),
                    "rule {} smoothing must be 1..240 bars",
                    rule.key()
                );
            } else {
                ensure!(
                    rule.smoothing.is_none(),
                    "rule {} smoothing applies to new-library factors only",
                    rule.key()
                );
            }
        }
        let names = cfg.factor_names();
        if !names.is_empty() {
            crate::factor_pub::cn_features::FuturesFactorPlan::from_factor_names(names)?;
        }
        for key in cfg.frequencies.keys() {
            ensure!(
                matches!(key.as_str(), "1min" | "5min" | "15min"),
                "invalid additional frequency"
            );
        }
        for interval in [
            Interval::Minute,
            Interval::FiveMinutes,
            Interval::FifteenMinutes,
        ] {
            if cfg.frequencies.contains_key(interval.name()) {
                cfg.for_interval(interval).validate()?;
            }
        }
        let min_factor = cfg.position_algorithm.decision_value(0.0);
        ensure!(
            cfg.entry.factor_long_quantile > cfg.entry.factor_short_quantile,
            "invalid factor entry thresholds"
        );
        if cfg.position_algorithm == PositionAlgorithm::V1 {
            ensure!(
                cfg.exits.factor_exit_quantile_long < cfg.entry.factor_long_quantile
                    && cfg.exits.factor_exit_quantile_short > cfg.entry.factor_short_quantile,
                "v1 exit thresholds must lie inside their corresponding entry thresholds"
            );
        }
        cfg.combination.validate()?;
        cfg.aggregate.combination.validate()?;
        ensure!(
            cfg.sectors.is_empty() || !cfg.is_additional_product(),
            "sector settings belong to the primary configuration"
        );
        for (name, sector) in &cfg.sectors {
            ensure!(
                super::sectors::NAMES.contains(&name.as_str()),
                "unknown sector {name}"
            );
            if let Some(combination) = &sector.combination {
                combination
                    .validate()
                    .with_context(|| format!("sector {name} thresholds"))?;
            }
            ensure!(
                sector.lots.is_none_or(|lots| (1..=100).contains(&lots)),
                "sector {name} lots must be 1..100"
            );
        }
        cfg.product_combination().validate()?;
        ensure!(
            (1..=100).contains(&cfg.product_lots()),
            "product lots must be 1..100"
        );
        let minimum = super::order_limits::minimum_open(&cfg.symbol);
        ensure!(
            !cfg.summarizes() || cfg.product_lots() >= minimum,
            "product lots {} are below the exchange minimum opening order of {minimum} lots for {}",
            cfg.product_lots(),
            cfg.symbol
        );
        ensure!(
            cfg.summarizes()
                || cfg
                    .frequencies
                    .values()
                    .filter_map(|frequency| frequency.lots_per_rule)
                    .chain([cfg.lots_per_rule])
                    .all(|lots| lots >= minimum),
            "lots_per_rule is below the exchange minimum opening order of {minimum} lots for {}",
            cfg.symbol
        );
        ensure!(
            [
                cfg.entry.factor_long_quantile,
                cfg.entry.factor_short_quantile,
                cfg.exits.factor_exit_quantile_long,
                cfg.exits.factor_exit_quantile_short,
            ]
            .iter()
            .all(|v| (min_factor..=1.0).contains(v)),
            "factor thresholds must be in {min_factor}..1"
        );
        ensure!(
            [cfg.entry.nq_long_quantile, cfg.entry.nq_short_quantile]
                .iter()
                .all(|v| (0.0..=1.0).contains(v)),
            "NQ quantiles must be in 0..1"
        );
        let bind = cfg
            .bind
            .parse::<std::net::SocketAddr>()
            .context("invalid position HTTP bind")?;
        ensure!(
            bind.ip().is_loopback(),
            "position HTTP must listen on loopback"
        );
        Ok(())
    }
}
