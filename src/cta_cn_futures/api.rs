//! The control API of one CTA instance (used by the page and by scripts): whole-configuration
//! overwrite, per-product factors, the trading roster and on-demand recompute.
//!
//! Every write overwrites (no revision). A request is validated as a whole and
//! rejected with every violation before anything is written; after that each
//! product applies independently and reports its own outcome. Anything without
//! a signal — a product off the roster, a disabled or removed frequency — is
//! held flat, so its old position is closed by a zero target.
use super::{
    config::{Config, FrequencyConfig, Rule},
    engine::{Engine, Recompute},
    extras::{Extras, INTERVALS},
    momentum::DayConfig,
    panel,
};
use crate::{
    common::parameter_audit,
    cta_factor_calc::config::Interval,
    cta_perp::config::{CombinationConfig, EntryConfig, ExecutionConfig, PositionAlgorithm},
};
use anyhow::{ensure, Context, Result};
use axum::{
    extract::{DefaultBodyLimit, Path as UrlPath, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

const FREQUENCIES: [&str; 4] = ["1h", "1min", "5min", "15min"];

/// Work for one product worker, applied between its bars.
pub(super) enum Command {
    Apply(Box<Apply>),
    Recompute(RecomputeOrder),
    /// Manager bound something for this product: send its positions again.
    Republish,
}
pub(super) struct Apply {
    /// The complete stored configuration of the product (the primary's
    /// carries the roster); `active` is its roster membership.
    pub config: Config,
    pub active: bool,
    pub recompute: bool,
    pub source_ip: Option<String>,
    pub reply: oneshot::Sender<Value>,
}
pub(super) struct RecomputeOrder {
    pub frequencies: Option<BTreeSet<String>>,
    pub reply: oneshot::Sender<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct RuleSpec {
    pub factor: String,
    pub sign: i8,
    #[serde(rename = "NQ")]
    pub nq: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// New-library rules: rolling-mean window of the raw factor in bars.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smoothing: Option<usize>,
}
/// One frequency's factor configuration; omitted settings keep their value.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct FrequencySpec {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lots_per_rule: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_algorithm: Option<PositionAlgorithm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exits: Option<ExecutionConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combination: Option<CombinationConfig>,
    pub rules: Vec<RuleSpec>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProductSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    pub enabled: bool,
    /// How the frequencies form the product position (v3 when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<super::config::Aggregate>,
    /// `null` (or omission, in a whole-configuration write) removes a frequency.
    pub frequencies: BTreeMap<String, Option<FrequencySpec>>,
}
fn recompute_by_default() -> bool {
    true
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConfigRequest {
    pub products: BTreeMap<String, ProductSpec>,
    #[serde(default = "recompute_by_default")]
    pub recompute: bool,
    #[serde(default)]
    pub dry_run: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FactorsRequest {
    pub frequencies: BTreeMap<String, Option<FrequencySpec>>,
    /// Replaces the product combination when present.
    #[serde(default)]
    pub aggregate: Option<super::config::Aggregate>,
    #[serde(default = "recompute_by_default")]
    pub recompute: bool,
    #[serde(default)]
    pub dry_run: bool,
}
/// Product lots only; every other setting of each product is kept.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LotsRequest {
    pub products: BTreeMap<String, i32>,
    #[serde(default)]
    pub dry_run: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SwitchRequest {
    pub products: BTreeMap<String, bool>,
    #[serde(default = "recompute_by_default")]
    pub recompute: bool,
    #[serde(default)]
    pub dry_run: bool,
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RecomputeRequest {
    #[serde(default)]
    pub products: Option<BTreeSet<String>>,
    #[serde(default)]
    pub frequencies: Option<BTreeSet<String>>,
}

#[derive(Debug, Serialize, PartialEq)]
pub(super) struct Violation {
    pub product: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frequency: Option<String>,
    pub reason: String,
}
fn violation(product: &str, frequency: Option<&str>, reason: impl Into<String>) -> Violation {
    Violation {
        product: product.into(),
        frequency: frequency.map(str::to_owned),
        reason: reason.into(),
    }
}

/// Content digest of a stored configuration (runtime state excluded).
fn digest(cfg: &Config) -> Option<String> {
    use sha2::{Digest, Sha256};
    serde_json::to_vec(cfg)
        .ok()
        .map(|bytes| hex::encode(Sha256::digest(bytes)))
}
fn interval_of(name: &str) -> Option<Interval> {
    match name {
        "1h" => Some(Interval::Hour),
        "1min" => Some(Interval::Minute),
        "5min" => Some(Interval::FiveMinutes),
        "15min" => Some(Interval::FifteenMinutes),
        _ => None,
    }
}

fn spec_of(cfg: &Config) -> FrequencySpec {
    FrequencySpec {
        enabled: cfg.enabled,
        lots_per_rule: Some(cfg.lots_per_rule),
        position_algorithm: Some(cfg.position_algorithm),
        entry: Some(cfg.entry.clone()),
        exits: Some(cfg.exits.clone()),
        combination: Some(cfg.combination.clone()),
        rules: cfg
            .rules
            .iter()
            .map(|rule| RuleSpec {
                factor: rule.factor.clone(),
                sign: rule.sign,
                nq: rule.nq.clone(),
                id: rule.id.clone(),
                smoothing: rule.smoothing,
            })
            .collect(),
    }
}
/// The day frequency in request form: the momentum vote (if any) as a rule
/// with sign 1 and NQ off, then the new-library rules.
fn day_spec(day: Option<&DayConfig>) -> FrequencySpec {
    let momentum = day.and_then(|d| d.factor).map(|factor| RuleSpec {
        factor: json!(factor).as_str().expect("day factor name").to_owned(),
        sign: 1,
        nq: "关闭".into(),
        id: None,
        smoothing: None,
    });
    let rules = day.into_iter().flat_map(|d| &d.rules).map(|rule| RuleSpec {
        factor: rule.factor.clone(),
        sign: rule.sign,
        nq: rule.nq.clone(),
        id: rule.id.clone(),
        smoothing: rule.smoothing,
    });
    FrequencySpec {
        enabled: day.is_some_and(|d| d.enabled),
        lots_per_rule: None,
        position_algorithm: None,
        entry: None,
        exits: None,
        combination: None,
        rules: momentum.into_iter().chain(rules).collect(),
    }
}

fn parse_day(spec: &FrequencySpec, symbol: &str) -> Result<DayConfig> {
    ensure!(
        spec.lots_per_rule.is_none()
            && spec.position_algorithm.is_none()
            && spec.entry.is_none()
            && spec.exits.is_none()
            && spec.combination.is_none(),
        "day uses the product's v3 thresholds and lots"
    );
    let mut factor = None;
    let mut rules = Vec::new();
    for rule in &spec.rules {
        if let Ok(momentum) = serde_json::from_value::<super::momentum::Factor>(json!(rule.factor))
        {
            ensure!(factor.is_none(), "day takes at most one momentum factor");
            ensure!(
                rule.sign == 1 && matches!(rule.nq.as_str(), "关" | "关闭") && rule.id.is_none(),
                "the momentum day factor requires sign=1, NQ off and no id"
            );
            ensure!(momentum.supports(symbol), "invalid day factor for {symbol}");
            factor = Some(momentum);
        } else {
            rules.push(Rule {
                symbol: symbol.to_owned(),
                factor: rule.factor.clone(),
                id: rule.id.clone(),
                sign: rule.sign,
                nq: rule.nq.clone(),
                smoothing: rule.smoothing,
            });
        }
    }
    ensure!(
        factor.is_some() || !rules.is_empty(),
        "day requires its momentum factor or new-library rules"
    );
    super::day_rules::validate(symbol, &rules)?;
    Ok(DayConfig {
        enabled: spec.enabled,
        factor,
        rules,
    })
}

/// The stored configuration of one product, in request form.
pub(super) fn product_spec(cfg: &Config, active: bool) -> ProductSpec {
    let mut frequencies = BTreeMap::new();
    if cfg.day.is_some() {
        frequencies.insert("day".to_owned(), Some(day_spec(cfg.day.as_ref())));
    }
    if cfg.enabled || !cfg.rules.is_empty() {
        frequencies.insert("1h".to_owned(), Some(spec_of(cfg)));
    }
    for name in cfg.frequencies.keys() {
        if let Some(interval) = interval_of(name) {
            frequencies.insert(name.clone(), Some(spec_of(&cfg.for_interval(interval))));
        }
    }
    ProductSpec {
        exchange: Some(cfg.exchange.clone()),
        enabled: active,
        aggregate: (!cfg.aggregate.is_default()).then(|| cfg.aggregate.clone()),
        frequencies,
    }
}

/// Builds the next stored configuration of a product. With `whole`, every
/// frequency the request omits is removed (no signal, so a zero target).
pub(super) fn build(
    base: &Config,
    frequencies: &BTreeMap<String, Option<FrequencySpec>>,
    whole: bool,
) -> std::result::Result<Config, Vec<Violation>> {
    let product = base.symbol.as_str();
    let mut errors = Vec::new();
    let mut next = base.clone();
    if whole {
        next.frequencies.clear();
        next.day = None;
        if !frequencies.contains_key("1h") {
            next.enabled = false;
            next.rules.clear();
        }
    }
    for (name, spec) in frequencies {
        if name == "day" {
            match spec.as_ref().map(|s| parse_day(s, product)).transpose() {
                Ok(day) => next.day = day,
                Err(e) => errors.push(violation(product, Some(name), format!("{e:#}"))),
            }
            continue;
        }
        let Some(interval) = interval_of(name) else {
            errors.push(violation(
                product,
                Some(name),
                format!("unsupported frequency; use day or one of {FREQUENCIES:?}"),
            ));
            continue;
        };
        let rules = |spec: &FrequencySpec| -> Vec<Rule> {
            spec.rules
                .iter()
                .map(|rule| Rule {
                    symbol: base.symbol.clone(),
                    factor: rule.factor.clone(),
                    id: rule.id.clone(),
                    sign: rule.sign,
                    nq: rule.nq.clone(),
                    smoothing: rule.smoothing,
                })
                .collect()
        };
        let current = base.for_interval(interval);
        match (interval, spec) {
            (Interval::Hour, None) => {
                next.enabled = false;
                next.rules.clear();
            }
            (Interval::Hour, Some(spec)) => {
                next.enabled = spec.enabled;
                next.lots_per_rule = spec.lots_per_rule.unwrap_or(current.lots_per_rule);
                next.position_algorithm = spec
                    .position_algorithm
                    .unwrap_or(current.position_algorithm);
                next.entry = spec.entry.clone().unwrap_or(current.entry);
                next.exits = spec.exits.clone().unwrap_or(current.exits);
                next.combination = spec.combination.clone().unwrap_or(current.combination);
                next.rules = rules(spec);
            }
            (_, None) => {
                next.frequencies.remove(name);
            }
            (_, Some(spec)) => {
                let kept_lots = base
                    .frequencies
                    .get(name)
                    .and_then(|frequency| frequency.lots_per_rule);
                next.frequencies.insert(
                    name.clone(),
                    FrequencyConfig {
                        enabled: spec.enabled,
                        lots_per_rule: spec.lots_per_rule.or(kept_lots),
                        position_algorithm: spec
                            .position_algorithm
                            .unwrap_or(current.position_algorithm),
                        entry: spec.entry.clone().unwrap_or(current.entry),
                        exits: spec.exits.clone().unwrap_or(current.exits),
                        combination: spec.combination.clone().unwrap_or(current.combination),
                        rules: rules(spec),
                    },
                );
            }
        }
    }
    // Report each frequency on its own so every mistake is listed at once.
    let mut frequency_errors = false;
    for name in FREQUENCIES {
        let interval = interval_of(name).expect("known frequency");
        if let Err(error) = next.for_interval(interval).validate() {
            frequency_errors = true;
            errors.push(violation(product, Some(name), format!("{error:#}")));
        }
    }
    if !frequency_errors {
        if let Err(error) = next.validate() {
            errors.push(violation(product, None, format!("{error:#}")));
        }
    }
    if errors.is_empty() {
        Ok(next)
    } else {
        Err(errors)
    }
}

/// What every product of the instance should become.
#[derive(Default)]
struct Plan {
    configs: BTreeMap<String, Config>,
    /// Products new to the instance, started without a restart.
    created: BTreeMap<String, Config>,
    roster: BTreeSet<String>,
    recompute: BTreeSet<String>,
}
/// Asks the process to start a new product's worker.
pub(super) struct Spawn {
    pub path: std::path::PathBuf,
    pub config: Config,
    pub reply: oneshot::Sender<std::result::Result<(), String>>,
}

#[derive(Clone)]
pub(super) struct Handle {
    pub tx: mpsc::Sender<Command>,
    /// The worker's stored configuration, refreshed after every save.
    pub stored: Arc<RwLock<Config>>,
}
#[derive(Clone)]
pub(super) struct Group {
    pub access_digest: [u8; 32],
    pub primary: String,
    pub products: Arc<RwLock<BTreeMap<String, Handle>>>,
    /// Each product's live state report (read for the notional estimate).
    pub reports: super::Reports,
    pub writes: Arc<tokio::sync::Mutex<()>>,
    /// Automatic Manager binding; `None` without a Manager login.
    pub binder: Option<Arc<tokio::sync::Mutex<super::binding::Binder>>>,
    /// Starts new products; `None` where products cannot be added.
    pub spawner: Option<mpsc::Sender<Spawn>>,
    /// Where product configuration files live (next to the primary's).
    pub config_directory: std::path::PathBuf,
}

type Failure = (StatusCode, Json<Value>);
type ApiResult = std::result::Result<Json<Value>, Failure>;
fn rejected(violations: Vec<Violation>) -> Failure {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":"invalid request; nothing was changed","violations":violations})),
    )
}

impl Group {
    /// Brings Manager in line with the stored configurations and asks every
    /// product whose binding changed to publish again.
    pub(super) async fn bind(&self) -> Option<Value> {
        let binder = self.binder.as_ref()?;
        let wanted = super::binding::wanted(&self.stored());
        let outcome = binder.lock().await.sync(&wanted).await;
        for symbol in &outcome.rebound {
            if let Some(handle) = self.handles().get(symbol) {
                let _ = handle.tx.send(Command::Republish).await;
            }
        }
        Some(outcome.status)
    }
    fn handles(&self) -> BTreeMap<String, Handle> {
        self.products
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    fn stored(&self) -> BTreeMap<String, Config> {
        self.handles()
            .iter()
            .map(|(symbol, handle)| {
                (
                    symbol.clone(),
                    handle
                        .stored
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone(),
                )
            })
            .collect()
    }
    fn roster(&self, stored: &BTreeMap<String, Config>) -> BTreeSet<String> {
        stored
            .values()
            .filter(|cfg| cfg.active())
            .map(|cfg| cfg.symbol.clone())
            .collect()
    }
    /// Products in navigation order (primary first) with roster state.
    fn index(&self) -> Value {
        let stored = self.stored();
        let mut products: Vec<_> = stored.values().collect();
        products.sort_by_key(|cfg| (cfg.symbol != self.primary, cfg.symbol.clone()));
        json!({
            "name": stored[&self.primary].name,
            "sector_order": super::sectors::NAMES.iter().chain([&super::sectors::OTHER]).collect::<Vec<_>>(),
            "sectors": stored[&self.primary].sectors,
            "valuation_lots": {"label": "品种手数", "max_per_lot": 1, "min": 1, "max": 100,
                "write": "products/lots"},
            "products": products.iter().map(|cfg| {
                let mut item = json!({
                    "exchange": cfg.exchange, "symbol": cfg.symbol,
                    "sector": super::sectors::label(&cfg.symbol),
                    "path": cfg.panel_path(), "enabled": cfg.active(),
                });
                item["valuation"] = self.valuation(cfg);
                item
            }).collect::<Vec<_>>(),
        })
    }
    /// The most a product can hold: its lots in the held (else dominant)
    /// contract at the latest minute close; `max_notional` is null until a
    /// price and multiplier are known.
    fn valuation(&self, cfg: &Config) -> Value {
        let report = self
            .reports
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&cfg.symbol)
            .map(|report| report.read().unwrap_or_else(|p| p.into_inner()).clone())
            .unwrap_or_default();
        let live = &report["valuation"];
        let contract = report["summary"]["contract"]
            .as_str()
            .filter(|held| !held.is_empty())
            .or_else(|| live["contract"].as_str());
        let lots = cfg.product_lots();
        let max_notional = live["price"]
            .as_f64()
            .zip(live["multiplier"].as_f64())
            .map(|(price, multiplier)| f64::from(lots) * price * multiplier);
        json!({"lots": lots, "max_lots": lots,
            "min_lots": super::order_limits::minimum_open(&cfg.symbol),
            "contract": contract, "price": live["price"],
            "price_ms": live["price_ms"], "multiplier": live["multiplier"],
            "max_notional": max_notional})
    }
    /// One product for the page: every frequency resolved (an unconfigured one
    /// shows the defaults it would start from) plus the fixed windows.
    fn detail(&self, symbol: &str) -> Option<Value> {
        let cfg = self.stored().remove(symbol)?;
        let configured = product_spec(&cfg, cfg.active());
        let mut frequencies: BTreeMap<_, _> = FREQUENCIES
            .iter()
            .map(|name| {
                let interval = interval_of(name).expect("known frequency");
                (*name, spec_of(&cfg.for_interval(interval)))
            })
            .collect();
        frequencies.insert("day", day_spec(cfg.day.as_ref()));
        Some(json!({
            "name": cfg.name, "exchange": cfg.exchange, "symbol": cfg.symbol,
            "enabled": cfg.active(), "strategy_group": cfg.strategy_group().ok(),
            "path": cfg.panel_path(),
            "configured": configured.frequencies.keys().collect::<Vec<_>>(),
            "frequencies": frequencies,
            "aggregate": cfg.aggregate,
            "option_votes": cfg.option_votes,
            "sector": super::sectors::of(&cfg.symbol),
            "sector_settings": cfg.sector(),
            "product_combination": cfg.product_combination(),
            "product_lots": cfg.product_lots(),
            "window_parameters": panel::window_parameters(),
        }))
    }
    fn configuration(&self) -> Value {
        let stored = self.stored();
        let products: BTreeMap<_, _> = stored
            .iter()
            .map(|(symbol, cfg)| (symbol.clone(), product_spec(cfg, cfg.active())))
            .collect();
        json!({ "products": products })
    }
    fn check_products<'a>(
        &self,
        products: impl Iterator<Item = &'a String>,
        violations: &mut Vec<Violation>,
    ) {
        self.check_known(products, violations, false);
    }
    /// With `allow_new`, an unconfigured product passes here and is checked
    /// by `template` instead.
    fn check_known<'a>(
        &self,
        products: impl Iterator<Item = &'a String>,
        violations: &mut Vec<Violation>,
        allow_new: bool,
    ) {
        let known = self.handles();
        for product in products {
            if product.is_empty() || !product.bytes().all(|b| b.is_ascii_uppercase()) {
                violations.push(violation(
                    product,
                    None,
                    "product must be upper-case letters",
                ));
            } else if !known.contains_key(product) && !(allow_new && self.spawner.is_some()) {
                violations.push(violation(
                    product,
                    None,
                    "product is not configured in this instance",
                ));
            }
        }
    }
    /// The starting configuration of a product new to the instance, once the
    /// product is known and the dominant-contract service serves it (a worker
    /// that cannot load its dominant contract would stop the process).
    async fn template(
        &self,
        stored: &BTreeMap<String, Config>,
        symbol: &str,
        violations: &mut Vec<Violation>,
    ) -> Option<Config> {
        let cfg = match stored[&self.primary].new_product(symbol) {
            Ok(cfg) => cfg,
            Err(error) => {
                violations.push(violation(symbol, None, format!("{error:#}")));
                return None;
            }
        };
        if let Err(error) = super::history::dominant(&cfg).await {
            violations.push(violation(
                symbol,
                None,
                format!("dominant contract unavailable: {error:#}"),
            ));
            return None;
        }
        Some(cfg)
    }
    /// Writes each new product's file and lists it in the primary's
    /// configuration; returns the written paths (and any file they replaced).
    fn write_created(
        &self,
        primary: &mut Config,
        created: &BTreeMap<String, Config>,
        results: &mut BTreeMap<String, Value>,
    ) -> Vec<(String, std::path::PathBuf, Option<std::path::PathBuf>)> {
        let mut written = Vec::new();
        for (symbol, cfg) in created {
            let file = primary.product_file_name(symbol);
            let path = self.config_directory.join(&file);
            let replaced = path.exists().then(|| {
                let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
                path.with_file_name(format!("{file}.replaced-{stamp}"))
            });
            let result = (|| -> Result<()> {
                if let Some(old) = &replaced {
                    std::fs::rename(&path, old)?;
                }
                super::atomic(&path, cfg)
            })();
            match result {
                Ok(()) => {
                    let entry = std::path::PathBuf::from(&file);
                    if !primary.additional_products.contains(&entry) {
                        primary.additional_products.push(entry);
                    }
                    written.push((symbol.clone(), path, replaced));
                }
                Err(error) => {
                    results.insert(
                        symbol.clone(),
                        json!({"error":format!("product file not written: {error:#}")}),
                    );
                }
            }
        }
        written
    }
    /// Sends every changed product its next configuration; the primary goes
    /// first because its file carries the roster and the product list.
    async fn commit(&self, plan: Plan, source_ip: Option<String>) -> Value {
        let stored = self.stored();
        let current_roster = self.roster(&stored);
        let mut configs = plan.configs;
        let mut results = BTreeMap::new();
        let written = if plan.created.is_empty() {
            Vec::new()
        } else {
            let primary = configs
                .entry(self.primary.clone())
                .or_insert_with(|| stored[&self.primary].clone());
            self.write_created(primary, &plan.created, &mut results)
        };
        let roster_changed = current_roster != plan.roster;
        if roster_changed {
            let primary = configs
                .entry(self.primary.clone())
                .or_insert_with(|| stored[&self.primary].clone());
            if let Some(publication) = primary.publication.as_mut() {
                publication.products = Some(plan.roster.clone());
            }
        }
        let mut order: Vec<String> = Vec::new();
        for (symbol, cfg) in &stored {
            let active = plan.roster.contains(symbol);
            let changed = configs
                .get(symbol)
                .is_some_and(|next| digest(next) != digest(cfg));
            if changed || active != cfg.active() || plan.recompute.contains(symbol) {
                order.push(symbol.clone());
            }
        }
        order.sort_by_key(|symbol| *symbol != self.primary);
        let mut roster_error = None;
        let primary_file_changes = roster_changed || !written.is_empty();
        for symbol in order {
            // The roster lives in the primary's file: if it was not saved, no
            // other product may act on it (a restart would undo the change).
            if let Some(error) = &roster_error {
                results.insert(
                    symbol,
                    json!({"error":format!("not applied: the roster could not be saved ({error})")}),
                );
                continue;
            }
            let Some(handle) = self.handles().remove(&symbol) else {
                continue;
            };
            let (reply, receive) = oneshot::channel();
            let command = Command::Apply(Box::new(Apply {
                config: configs
                    .remove(&symbol)
                    .unwrap_or_else(|| stored[&symbol].clone()),
                active: plan.roster.contains(&symbol),
                recompute: plan.recompute.contains(&symbol),
                source_ip: source_ip.clone(),
                reply,
            }));
            let result = deliver(&handle, command, receive).await;
            if primary_file_changes && symbol == self.primary {
                roster_error = result.get("error").cloned();
            }
            results.insert(symbol, result);
        }
        for (symbol, path, replaced) in written {
            let started = match (&roster_error, &self.spawner) {
                (Some(error), _) => Err(format!(
                    "the instance configuration could not be saved ({error})"
                )),
                (None, None) => Err("this instance cannot add products".to_owned()),
                (None, Some(spawner)) => {
                    let mut config = plan.created[&symbol].clone();
                    config.set_active(plan.roster.contains(&symbol));
                    let (reply, receive) = oneshot::channel();
                    let order = Spawn {
                        path: path.clone(),
                        config,
                        reply,
                    };
                    match spawner.send(order).await {
                        Ok(()) => receive
                            .await
                            .unwrap_or_else(|_| Err("product start result lost".to_owned())),
                        Err(_) => Err("product start unavailable".to_owned()),
                    }
                }
            };
            let value = match started {
                Ok(()) => json!({"created":true,"enabled":plan.roster.contains(&symbol),
                    "file":path.display().to_string(),
                    "state":"warming: loading history, then it decides like any product"}),
                Err(error) => {
                    // Not listed by the primary: the file goes back as it was.
                    if roster_error.is_some() {
                        let _ = std::fs::remove_file(&path);
                        if let Some(old) = replaced {
                            let _ = std::fs::rename(old, &path);
                        }
                    }
                    json!({ "error": format!("not created: {error}") })
                }
            };
            results.insert(symbol, value);
        }
        let mut response = json!({ "products": results });
        if let Some(status) = self.bind().await {
            response["manager"] = status;
        }
        response
    }
}

async fn deliver(handle: &Handle, command: Command, receive: oneshot::Receiver<Value>) -> Value {
    if handle.tx.send(command).await.is_err() {
        return json!({"error":"product worker stopped"});
    }
    match tokio::time::timeout(Duration::from_secs(120), receive).await {
        Ok(Ok(value)) => value,
        _ => json!({"error":"product result unavailable; read /api/config before retrying"}),
    }
}

fn admit(group: &Group, headers: &HeaderMap) -> std::result::Result<Option<String>, Failure> {
    panel::check_token(&group.access_digest, headers)?;
    admit_open(headers)
}
/// Product lots need no credential (user decision, 2026-12-17); another
/// site still cannot write through a visitor's browser.
fn admit_open(headers: &HeaderMap) -> std::result::Result<Option<String>, Failure> {
    panel::same_origin(headers)
        .map_err(|e| (StatusCode::FORBIDDEN, Json(json!({"error":e.to_string()}))))?;
    Ok(headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned))
}

async fn read(State(group): State<Group>) -> Json<Value> {
    Json(group.configuration())
}
async fn index(State(group): State<Group>) -> Json<Value> {
    Json(group.index())
}
async fn product(State(group): State<Group>, UrlPath(symbol): UrlPath<String>) -> ApiResult {
    let symbol = symbol.to_ascii_uppercase();
    group.detail(&symbol).map(Json).ok_or_else(|| {
        rejected(vec![violation(
            &symbol,
            None,
            "product is not configured in this instance",
        )])
    })
}
async fn manager(State(group): State<Group>) -> Json<Value> {
    Json(match &group.binder {
        Some(binder) => binder.lock().await.status(),
        None => json!({"state":"disabled","reason":"no publication.manager_login configured"}),
    })
}
async fn manager_sync(State(group): State<Group>, headers: HeaderMap) -> ApiResult {
    admit(&group, &headers)?;
    Ok(Json(group.bind().await.unwrap_or_else(
        || json!({"state":"disabled","reason":"no publication.manager_login configured"}),
    )))
}
/// Keeps Manager bound in the background: every five minutes, or 30 s after
/// a failure.
pub(super) async fn keep_bound(group: Group) {
    loop {
        let ok = group
            .bind()
            .await
            .is_some_and(|status| status["state"] == "ok");
        tokio::time::sleep(Duration::from_secs(if ok { 300 } else { 30 })).await;
    }
}
fn validated() -> Json<Value> {
    Json(json!({"dry_run": true, "valid": true}))
}

async fn replace(
    State(group): State<Group>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    let ip = admit(&group, &headers)?;
    let request: ConfigRequest = parse(&body, "POST /api/config")?;
    let _write = group.writes.lock().await;
    let stored = group.stored();
    let mut violations = Vec::new();
    group.check_known(request.products.keys(), &mut violations, true);
    let mut configs = BTreeMap::new();
    let mut created = BTreeMap::new();
    for (symbol, spec) in &request.products {
        if !violations.iter().all(|v| v.product != *symbol) {
            continue;
        }
        let fresh;
        let base = match stored.get(symbol) {
            Some(base) => base,
            None => match group.template(&stored, symbol, &mut violations).await {
                Some(template) => {
                    fresh = template;
                    &fresh
                }
                None => continue,
            },
        };
        if spec.exchange.as_ref().is_some_and(|e| *e != base.exchange) {
            violations.push(violation(
                symbol,
                None,
                format!("{symbol} trades on {}", base.exchange),
            ));
        }
        let built = build(base, &spec.frequencies, true).and_then(|mut next| {
            next.aggregate = spec.aggregate.clone().unwrap_or_default();
            next.validate()
                .map(|()| next)
                .map_err(|error| vec![violation(symbol, None, format!("{error:#}"))])
        });
        match built {
            Ok(next) if stored.contains_key(symbol) => {
                configs.insert(symbol.clone(), next);
            }
            Ok(next) => {
                created.insert(symbol.clone(), next);
            }
            Err(errors) => violations.extend(errors),
        }
    }
    if stored[&group.primary].publication.is_none() {
        violations.push(violation(
            &group.primary,
            None,
            "the instance has no publication settings to hold its roster",
        ));
    }
    if !violations.is_empty() {
        return Err(rejected(violations));
    }
    if request.dry_run {
        return Ok(validated());
    }
    let roster: BTreeSet<_> = request
        .products
        .iter()
        .filter(|(_, spec)| spec.enabled)
        .map(|(symbol, _)| symbol.clone())
        .collect();
    let recompute = if request.recompute {
        roster.clone()
    } else {
        BTreeSet::new()
    };
    Ok(Json(
        group
            .commit(
                Plan {
                    configs,
                    created,
                    roster,
                    recompute,
                },
                ip,
            )
            .await,
    ))
}

async fn factors(
    State(group): State<Group>,
    UrlPath(symbol): UrlPath<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    let ip = admit(&group, &headers)?;
    let request: FactorsRequest = parse(&body, "POST /api/products/:symbol/factors")?;
    let symbol = symbol.to_ascii_uppercase();
    let _write = group.writes.lock().await;
    let stored = group.stored();
    let mut violations = Vec::new();
    group.check_known(std::iter::once(&symbol), &mut violations, true);
    // A new product is created off the roster: switch it on to trade.
    let template = if violations.is_empty() && !stored.contains_key(&symbol) {
        group.template(&stored, &symbol, &mut violations).await
    } else {
        None
    };
    if !violations.is_empty() {
        return Err(rejected(violations));
    }
    let base = template.as_ref().unwrap_or_else(|| &stored[&symbol]);
    let mut next = build(base, &request.frequencies, false).map_err(rejected)?;
    if let Some(aggregate) = &request.aggregate {
        next.aggregate = aggregate.clone();
        next.validate()
            .map_err(|error| rejected(vec![violation(&symbol, None, format!("{error:#}"))]))?;
    }
    if request.dry_run {
        return Ok(validated());
    }
    let roster = group.roster(&stored);
    let recompute = if request.recompute && roster.contains(&symbol) {
        BTreeSet::from([symbol.clone()])
    } else {
        BTreeSet::new()
    };
    Ok(Json(
        group
            .commit(
                if template.is_some() {
                    Plan {
                        created: BTreeMap::from([(symbol, next)]),
                        roster,
                        ..Plan::default()
                    }
                } else {
                    Plan {
                        configs: BTreeMap::from([(symbol, next)]),
                        roster,
                        recompute,
                        ..Plan::default()
                    }
                },
                ip,
            )
            .await,
    ))
}

/// Sets `aggregate.lots` of the listed products in one write. A v3 product
/// republishes its target at once with the new lots.
async fn lots(
    State(group): State<Group>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    let ip = admit_open(&headers)?;
    let request: LotsRequest = parse(&body, "POST /api/products/lots")?;
    let _write = group.writes.lock().await;
    let stored = group.stored();
    let mut violations = Vec::new();
    if request.products.is_empty() {
        violations.push(violation("", None, "no products listed"));
    }
    let mut configs = BTreeMap::new();
    for (symbol, &lots) in &request.products {
        let symbol = symbol.to_ascii_uppercase();
        let Some(cfg) = stored.get(&symbol) else {
            violations.push(violation(
                &symbol,
                None,
                "product is not configured in this instance",
            ));
            continue;
        };
        let mut next = cfg.clone();
        next.aggregate.lots = Some(lots);
        match next.validate() {
            Ok(()) => {
                configs.insert(symbol, next);
            }
            Err(error) => violations.push(violation(&symbol, None, format!("{error:#}"))),
        }
    }
    if !violations.is_empty() {
        return Err(rejected(violations));
    }
    if request.dry_run {
        return Ok(validated());
    }
    let roster = group.roster(&stored);
    Ok(Json(
        group
            .commit(
                Plan {
                    configs,
                    roster,
                    ..Plan::default()
                },
                ip,
            )
            .await,
    ))
}
async fn switch(
    State(group): State<Group>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    let ip = admit(&group, &headers)?;
    let request: SwitchRequest = parse(&body, "POST /api/products/switch")?;
    let _write = group.writes.lock().await;
    let stored = group.stored();
    let mut violations = Vec::new();
    group.check_products(request.products.keys(), &mut violations);
    if !violations.is_empty() {
        return Err(rejected(violations));
    }
    if request.dry_run {
        return Ok(validated());
    }
    let mut roster = group.roster(&stored);
    let mut recompute = BTreeSet::new();
    for (symbol, &enabled) in &request.products {
        if enabled {
            roster.insert(symbol.clone());
            if request.recompute {
                recompute.insert(symbol.clone());
            }
        } else {
            roster.remove(symbol);
        }
    }
    Ok(Json(
        group
            .commit(
                Plan {
                    roster,
                    recompute,
                    ..Plan::default()
                },
                ip,
            )
            .await,
    ))
}

async fn recompute(
    State(group): State<Group>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    admit(&group, &headers)?;
    // An empty body recomputes every product.
    let request: RecomputeRequest = if body.iter().all(u8::is_ascii_whitespace) {
        RecomputeRequest::default()
    } else {
        parse(&body, "POST /api/recompute")?
    };
    let mut violations = Vec::new();
    if let Some(products) = &request.products {
        group.check_products(products.iter(), &mut violations);
    }
    for name in request.frequencies.iter().flatten() {
        if name != "day" && interval_of(name).is_none() {
            violations.push(violation("*", Some(name), "unsupported frequency"));
        }
    }
    if !violations.is_empty() {
        return Err(rejected(violations));
    }
    let _write = group.writes.lock().await;
    let mut results = BTreeMap::new();
    for (symbol, handle) in &group.handles() {
        if request
            .products
            .as_ref()
            .is_some_and(|products| !products.contains(symbol))
        {
            continue;
        }
        let (reply, receive) = oneshot::channel();
        let command = Command::Recompute(RecomputeOrder {
            frequencies: request.frequencies.clone(),
            reply,
        });
        results.insert(symbol.clone(), deliver(handle, command, receive).await);
    }
    Ok(Json(json!({ "products": results })))
}

/// Every endpoint with its method, purpose and a well-formed example; served
/// at `GET /api` and attached to every malformed request's reply.
fn endpoints() -> Value {
    let hour = json!({"enabled":true,"lots_per_rule":1,"position_algorithm":"v2",
        "rules":[{"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"},
                 {"factor":"baseline_075","sign":1,"NQ":"0.50/0.50","id":"baseline_075_breakout"}]});
    json!({
        "GET /api": {"purpose":"this endpoint list"},
        "GET /api/config": {"purpose":"whole configuration, in the form POST /api/config takes"},
        "POST /api/config": {"purpose":"overwrite the whole configuration; omitted products go off the roster, omitted frequencies are removed, a product new to the instance is created",
            "body":{"products":{"RB":{"enabled":true,"aggregate":{"algorithm":"v3","lots":1},
                "frequencies":{"1h":hour}}},"recompute":true,"dry_run":false}},
        "GET /api/products": {"purpose":"products with their roster state and page paths"},
        "GET /api/products/:symbol": {"purpose":"one product: every frequency resolved, product combination, fixed windows"},
        "POST /api/products/:symbol/factors": {"purpose":"overwrite the listed frequencies (null removes one) and optionally the product combination; an unknown product is created off the roster",
            "body":{"frequencies":{"1h":hour,"5min":null},"aggregate":{"algorithm":"v3","lots":2,
                "combination":{"open_long":0.5,"open_short":-0.5,"close_long":-0.2,"close_short":0.2}},
                "recompute":true,"dry_run":false}},
        "POST /api/products/lots": {"purpose":"set the product lots (aggregate.lots) of the listed products, keeping every other setting; no token needed",
            "body":{"products":{"A":2,"SI":12},"dry_run":false}},
        "POST /api/products/switch": {"purpose":"take products on (true) or off (false) the roster; off flattens to zero",
            "body":{"products":{"FU":false,"V":true},"recompute":true,"dry_run":false}},
        "POST /api/recompute": {"purpose":"re-decide the newest closed bar now; an empty body means every product and frequency",
            "body":{"products":["RB"],"frequencies":["1h","5min"]}},
        "GET /api/manager": {"purpose":"automatic Manager binding status"},
        "POST /api/manager/sync": {"purpose":"bind Manager now (no body)"},
        "authorization": "every POST except /api/products/lots needs Authorization: Bearer <contents of data/config-access-token>",
    })
}
fn usage(endpoint: &str) -> Value {
    endpoints()
        .get(endpoint)
        .cloned()
        .unwrap_or_else(|| json!({}))
}
/// Decodes a request body, or answers 400 with the decoder's reason (field,
/// line and column) and a well-formed example for the endpoint.
fn parse<T: serde::de::DeserializeOwned>(
    body: &[u8],
    endpoint: &str,
) -> std::result::Result<T, Failure> {
    serde_json::from_slice(body).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(
                json!({"error":"malformed request body; nothing was changed",
                "detail":error.to_string(),"endpoint":endpoint,"expected":usage(endpoint)}),
            ),
        )
    })
}
fn method_not_allowed(endpoint: &'static str) -> impl Fn() -> std::future::Ready<Failure> + Clone {
    move || {
        std::future::ready((
            StatusCode::METHOD_NOT_ALLOWED,
            Json(
                json!({"error":format!("use {endpoint}"),"endpoint":endpoint,"expected":usage(endpoint)}),
            ),
        ))
    }
}
async fn unknown(uri: axum::http::Uri) -> Failure {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error":format!("no endpoint {}", uri.path()),"endpoints":endpoints()})),
    )
}

pub(super) fn router(group: Group) -> Router {
    Router::new()
        .route("/api", get(|| async { Json(endpoints()) }))
        .route(
            "/api/config",
            get(read)
                .post(replace)
                .fallback(method_not_allowed("POST /api/config")),
        )
        .route(
            "/api/products",
            get(index).fallback(method_not_allowed("GET /api/products")),
        )
        .route(
            "/api/products/:symbol",
            get(product).fallback(method_not_allowed("GET /api/products/:symbol")),
        )
        .route(
            "/api/products/:symbol/factors",
            post(factors).fallback(method_not_allowed("POST /api/products/:symbol/factors")),
        )
        .route(
            "/api/products/lots",
            post(lots).fallback(method_not_allowed("POST /api/products/lots")),
        )
        .route(
            "/api/products/switch",
            post(switch).fallback(method_not_allowed("POST /api/products/switch")),
        )
        .route(
            "/api/recompute",
            post(recompute).fallback(method_not_allowed("POST /api/recompute")),
        )
        .route(
            "/api/manager",
            get(manager).fallback(method_not_allowed("GET /api/manager")),
        )
        .route(
            "/api/manager/sync",
            post(manager_sync).fallback(method_not_allowed("POST /api/manager/sync")),
        )
        .route("/api/*rest", axum::routing::any(unknown))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(group)
}

/// Applies a validated configuration and roster membership to a running
/// product. Factor state is rebuilt only for frequencies whose settings
/// changed; positions move only through `settle`/`recompute` afterwards.
/// An additional product's roster membership follows the already written
/// roster even when its own configuration cannot be applied.
#[allow(clippy::too_many_arguments)]
pub(super) fn apply(
    next: Config,
    active: bool,
    source_ip: Option<String>,
    path: &Path,
    cfg: &mut Config,
    engine: &mut Engine,
    extras: &mut Extras,
    audit_root: &Path,
) -> Result<()> {
    let result = configure(
        next, active, source_ip, path, cfg, engine, extras, audit_root,
    );
    // An additional product follows the roster the primary already saved; the
    // primary's own membership changes only with its file.
    if result.is_ok() || cfg.is_additional_product() {
        cfg.set_active(active);
        if !active {
            extras.day.reset();
        }
        engine.set_active(active);
        extras.set_active(active);
    }
    result
}
#[allow(clippy::too_many_arguments)]
fn configure(
    mut next: Config,
    active: bool,
    source_ip: Option<String>,
    path: &Path,
    cfg: &mut Config,
    engine: &mut Engine,
    extras: &mut Extras,
    audit_root: &Path,
) -> Result<()> {
    next.set_active(active);
    next.validate()?;
    ensure!(
        (
            next.name.as_str(),
            next.symbol.as_str(),
            next.exchange.as_str()
        ) == (
            cfg.name.as_str(),
            cfg.symbol.as_str(),
            cfg.exchange.as_str()
        ),
        "product identity cannot change"
    );
    let same = |a: &Config, b: &Config| digest(a) == digest(b);
    // What a frequency's factor engine depends on: the roster (held by the
    // primary) and the product combination do not rebuild any engine.
    let engine_view = |c: &Config, interval: Interval| {
        let mut view = c.for_interval(interval);
        view.publication = None;
        view.aggregate = Default::default();
        view
    };
    let hourly = if same(
        &engine_view(&next, Interval::Hour),
        &engine_view(cfg, Interval::Hour),
    ) {
        None
    } else {
        Some(engine.reconfigure(&next)?)
    };
    let mut minutes = Vec::new();
    for interval in INTERVALS {
        let wanted = next.for_interval(interval);
        if !same(&engine_view(&next, interval), &engine_view(cfg, interval)) {
            let replacement = extras.prepare(interval, &wanted)?;
            minutes.push((interval, wanted, replacement));
        }
    }
    if !same(&next, cfg) {
        let metadata = parameter_audit::Metadata {
            family: "cta_prep".into(),
            environment: next.name.clone(),
            source: "api".into(),
            actor: None,
            source_ip,
            session_id: None,
            request_path: Some("/api".into()),
        };
        let key = format!("{}/{}", next.name, next.symbol);
        parameter_audit::apply(
            audit_root,
            metadata,
            "cta",
            || {
                Ok(BTreeMap::from([(
                    key.clone(),
                    serde_json::to_value(product_spec(&Config::load(path)?, cfg.active()))?,
                )]))
            },
            || parameter_audit::atomic(path, &next),
        )
        .context("write product configuration")?;
    }
    if let Some(replacement) = hourly {
        *engine = replacement;
    }
    for (interval, wanted, replacement) in minutes {
        extras.apply(interval, wanted, replacement)?;
    }
    if cfg.day != next.day || !next.trades_day() {
        extras.day.reset();
    }
    extras.summary_mut().configure(&next);
    *cfg = next;
    Ok(())
}

/// Re-decides the newest closed bar of the selected frequencies now.
pub(super) fn recompute_now(
    engine: &mut Engine,
    extras: &mut Extras,
    trading_day: u32,
    frequencies: Option<&BTreeSet<String>>,
) -> BTreeMap<String, Value> {
    let selected = |name: &str| frequencies.is_none_or(|set| set.contains(name));
    let mut results = BTreeMap::new();
    let outcome = |result: std::result::Result<Recompute, String>| match result {
        Ok(result) => json!(result),
        Err(error) => json!({ "error": error }),
    };
    if selected("1h") {
        results.insert(
            "1h".to_owned(),
            outcome(
                engine
                    .recompute(trading_day)
                    .map_err(|error| format!("{error:#}")),
            ),
        );
    }
    for (name, result) in extras.recompute(trading_day, selected) {
        results.insert(name.to_owned(), outcome(result));
    }
    results
}

/// Per-frequency view of a product after a change.
pub(super) fn view(
    cfg: &Config,
    engine: &Engine,
    extras: &Extras,
    outcomes: &BTreeMap<String, Value>,
) -> Value {
    // Each frequency's own target (what it would hold alone); under v3 the
    // product position below is what is published.
    let mut positions = engine.publication_positions().unwrap_or_default();
    positions.extend(extras.publication_positions().unwrap_or_default());
    let group = cfg.strategy_group().unwrap_or_default();
    let mut frequencies = BTreeMap::new();
    for name in FREQUENCIES {
        let interval = interval_of(name).expect("known frequency");
        let frequency = cfg.for_interval(interval);
        let target = positions
            .get(&format!("{group}-{name}"))
            .map(|position| json!(position.targets));
        if !frequency.enabled && frequency.rules.is_empty() && target.is_none() {
            continue;
        }
        let trading = if interval == Interval::Hour {
            engine.trading()
        } else {
            extras.trading(interval)
        };
        frequencies.insert(
            name,
            json!({"enabled":frequency.enabled,"trading":trading,
                "result":outcomes.get(name).cloned().unwrap_or(json!("unchanged")),
                "target":target.unwrap_or(json!({}))}),
        );
    }
    if cfg.day.is_some() {
        let mut day = extras.day.view(cfg, false);
        day["result"] = outcomes.get("day").cloned().unwrap_or(json!("unchanged"));
        frequencies.insert("day", day);
    }
    let mut view = json!({"enabled":cfg.active(),"strategy_group":group,"frequencies":frequencies});
    if extras.summary().enabled() {
        view["summary"] = extras.summary().view();
    }
    view
}
