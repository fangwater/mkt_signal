mod cohort;
use super::paced_journal::{Journal, PacedJournal};
use crate::pre_trade::exec_algorithm_switch::{
    active_names_key, load_switches, switch_key, ExecAlgorithmSwitch, ExecFamily, ExecSwitchState,
};
use crate::pre_trade::exec_position_ledger::{
    bnb_reserve_position_matches, current_family_positions, family_account_qty,
    other_family_positions, outgoing_switch_symbols, ExecPositionLedger, BNB_RESERVE_STRATEGY,
    BNB_RESERVE_SYMBOL,
};
use crate::pre_trade::{exec_paced_cdf, PersistChannel};
use crate::strategy::batch_exec_strategy::{
    BatchExecConfig, BatchExecConfigOverride, BatchExecStrategy, BatchExecTarget,
    BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
};
use crate::strategy::pov::ExecAlgorithm;
use crate::strategy::StrategyManager;
use account_common::BinanceAccountMode;
use anyhow::{Context, Result};
use log::{debug, info, warn};
use order_common::TradingVenue;
use runtime_common::redis_client::{RedisClient, RedisSettings};
use runtime_common::symbol_util::normalize_symbol_for_internal;
use runtime_common::time_util::get_timestamp_us;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;
use trade_signal::MktChannel;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchExecRedisValue {
    #[serde(flatten)]
    pub config: BatchExecConfig,
    pub targets: BTreeMap<String, BatchExecTarget>,
    #[serde(default)]
    pub symbol_overrides: BTreeMap<String, BatchExecConfigOverride>,
    #[serde(default)]
    pub updated_at_us: Option<i64>,
}

#[derive(Debug)]
pub(crate) struct UnsupportedCqgAlgorithm;

impl std::fmt::Display for UnsupportedCqgAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CQG supports only Batch/taker")
    }
}

impl std::error::Error for UnsupportedCqgAlgorithm {}

impl BatchExecRedisValue {
    /// Manager's public target identity is qualified by its actual listing.
    /// The Redis value under that listing owns the native symbol portion.
    pub fn cqg_scoped_target(
        venue: TradingVenue,
        market: &str,
        contracts: i64,
        is_known: impl FnOnce(&str) -> bool,
    ) -> Result<(String, i64)> {
        let key: cqg::contract::ContractKey = market.parse()?;
        anyhow::ensure!(
            key.venue() == venue,
            "CQG target belongs to a different listing"
        );
        anyhow::ensure!(is_known(key.symbol()), "unknown CQG target contract");
        anyhow::ensure!(
            contracts.unsigned_abs() <= super::exec_position_ledger::MAX_LOTS as u64,
            "CQG target exceeds exact whole-contract range"
        );
        Ok((key.symbol().to_owned(), contracts))
    }

    pub(crate) fn cqg_redis_document(
        mut input: serde_json::Value,
    ) -> Result<(Self, serde_json::Map<String, serde_json::Value>)> {
        let document = input
            .as_object_mut()
            .context("CQG BatchExec value must be an object")?;
        let selects_non_batch = |row: &serde_json::Value| {
            row.get("algorithm")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|name| name != "batch")
        };
        if document
            .get("algorithm")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|name| name != "batch")
            || document
                .get("symbol_overrides")
                .and_then(serde_json::Value::as_object)
                .is_some_and(|overrides| overrides.values().any(selects_non_batch))
        {
            return Err(UnsupportedCqgAlgorithm.into());
        }
        let targets = document
            .remove("targets")
            .context("missing CQG BatchExec targets")?;
        let serde_json::Value::Object(targets) = targets else {
            anyhow::bail!("CQG BatchExec targets must be an object");
        };
        let mut value = serde_json::to_value(BatchExecConfig::default())?;
        value
            .as_object_mut()
            .context("invalid Batch defaults")?
            .append(document);
        value["targets"] = serde_json::json!({});
        let payload: Self =
            serde_json::from_value(value).context("invalid CQG BatchExec document")?;
        anyhow::ensure!(
            payload.symbol_overrides.is_empty(),
            "configure CQG contract risk in cqg_batch.toml"
        );
        anyhow::ensure!(
            payload.updated_at_us.is_none_or(|ts| ts > 0),
            "invalid CQG target update time"
        );
        Ok((payload, targets))
    }

    pub(crate) fn whole_units(value: serde_json::Value) -> Result<i64> {
        use super::exec_position_ledger::MAX_LOTS;
        let qty = if let Some(row) = value.as_object() {
            let _: BatchExecTarget = serde_json::from_value(value.clone())?;
            row.get("qty").and_then(serde_json::Value::as_i64)
        } else {
            value.as_i64()
        }
        .filter(|qty| qty.unsigned_abs() <= MAX_LOTS as u64)
        .context("qty must be a signed JSON integer within the exact whole-unit range")?;
        Ok(qty)
    }

    fn into_runtime(mut self, venue: TradingVenue) -> Result<Self> {
        self.validate()?;
        let targets = self.normalized_targets()?;
        let overrides = self.normalized_symbol_overrides()?;
        if venue.is_spot() {
            for symbol in targets.keys().chain(overrides.keys()) {
                anyhow::ensure!(
                    !symbol.ends_with("USDT")
                        && !symbol.ends_with("USDC")
                        && !symbol.ends_with("USD"),
                    "cash target must use a bare asset: {symbol}"
                );
            }
            self.targets = targets
                .into_iter()
                .map(|(symbol, value)| {
                    (
                        runtime_common::exec_market::runtime_symbol(venue, &symbol),
                        value,
                    )
                })
                .collect();
            self.symbol_overrides = overrides
                .into_iter()
                .map(|(symbol, value)| {
                    (
                        runtime_common::exec_market::runtime_symbol(venue, &symbol),
                        value,
                    )
                })
                .collect();
        }
        Ok(self)
    }

    fn validate(&self) -> Result<()> {
        self.config.validate().map_err(anyhow::Error::msg)?;
        if self.updated_at_us.is_some_and(|timestamp| timestamp <= 0) {
            anyhow::bail!("updated_at_us must be positive when present");
        }
        for (symbol, target) in &self.targets {
            super::symbol_util::validate_exec_perpetual_symbol(symbol)
                .map_err(anyhow::Error::msg)?;
            if normalize_symbol_for_internal(symbol).is_empty() {
                anyhow::bail!("target symbol must not be empty");
            }
            if !target.qty.is_finite() {
                anyhow::bail!("target_qty must be finite: symbol={symbol}");
            }
        }
        self.normalized_symbol_overrides()?;
        Ok(())
    }

    fn normalized_targets(&self) -> Result<BTreeMap<String, BatchExecTarget>> {
        let mut normalized = BTreeMap::new();
        for (raw_symbol, target) in &self.targets {
            let symbol = normalize_symbol_for_internal(raw_symbol);
            if normalized.insert(symbol.clone(), *target).is_some() {
                anyhow::bail!(
                    "duplicate normalized target symbol: raw_symbol={raw_symbol} normalized={symbol}"
                );
            }
        }
        Ok(normalized)
    }

    fn normalized_symbol_overrides(&self) -> Result<BTreeMap<String, BatchExecConfigOverride>> {
        let mut normalized = BTreeMap::new();
        for (raw_symbol, override_config) in &self.symbol_overrides {
            super::symbol_util::validate_exec_perpetual_symbol(raw_symbol)
                .map_err(anyhow::Error::msg)?;
            let symbol = normalize_symbol_for_internal(raw_symbol);
            if symbol.is_empty() {
                anyhow::bail!("symbol override must not be empty");
            }
            if override_config.is_empty() {
                anyhow::bail!("symbol override must replace at least one parameter: {raw_symbol}");
            }
            override_config
                .validate(&self.config)
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("invalid BatchExec symbol override: {raw_symbol}"))?;
            if normalized
                .insert(symbol.clone(), override_config.clone())
                .is_some()
            {
                anyhow::bail!(
                    "duplicate normalized symbol override: raw_symbol={raw_symbol} normalized={symbol}"
                );
            }
        }
        Ok(normalized)
    }
}

struct LoadedConfig {
    name: String,
    key: String,
    payload: BatchExecRedisValue,
    targets: BTreeMap<String, BatchExecTarget>,
    overrides: BTreeMap<String, BatchExecConfigOverride>,
}

fn defer_unsubscribed_paced(
    loaded: &mut Vec<LoadedConfig>,
    waiting: &mut BTreeSet<String>,
    subscribed: impl FnOnce() -> bool,
) {
    let ready = std::cell::LazyCell::new(subscribed);
    loaded.retain(|row| {
        let needs_cdf = row.payload.config.algorithm == ExecAlgorithm::PacedTwap
            || row
                .overrides
                .values()
                .any(|cfg| cfg.algorithm == Some(ExecAlgorithm::PacedTwap));
        if needs_cdf && !*ready {
            waiting.insert(row.name.clone());
            return false;
        }
        true
    });
}

// A deferred owner keeps its persisted balance even before it has a live strategy.
fn reserve_unrepresented_positions(
    reserved: &mut BTreeMap<String, f64>,
    ledger: &ExecPositionLedger,
    venue: TradingVenue,
    manager: &StrategyManager,
    waiting: &BTreeSet<String>,
) {
    for name in waiting
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME))
    {
        let Some(positions) = ledger.positions.get(name) else {
            continue;
        };
        for symbol in positions.keys() {
            // Reserve accounting already combines this balance and its legacy close dust.
            if symbol == BNB_RESERVE_SYMBOL && ledger.has_bnb_reserve(venue) {
                continue;
            }
            if manager
                .find_batch_exec_strategy_id_for_normalized_symbol(name, symbol, venue)
                .is_some()
            {
                continue;
            }
            if let Some(qty) = ledger.get_for_venue(venue, name, symbol) {
                *reserved.entry(symbol.clone()).or_default() += qty;
            }
        }
    }
}

fn valid_reserve_target(target: BatchExecTarget) -> bool {
    !target.clear && target.qty <= 0.0 && target.signal == 0
}

pub struct BatchExecConfigReloader {
    journal: Journal,
    cohorts: cohort::Cohorts,
    paced_deferred: BTreeSet<String>,
    paced_retry_at: Option<i64>,
    client: RedisClient,
    venue: TradingVenue,
    binance_account_mode: Option<BinanceAccountMode>,
    leverage_init: BatchExecLeverageInitState,
    leverage_confirmed_symbols: BTreeSet<String>,
    leverage_retry_after: BTreeMap<String, std::time::Instant>,
    leverage_blocked_symbols: BTreeSet<String>,
    snapshots: BTreeMap<String, BatchExecRedisValue>,
    waiting_for_cdf: BTreeSet<String>,
    position_ledger: Option<BatchExecPositionLedger>,
    preserves_bnb_reserve: bool,
    pending_removals: BTreeSet<String>,
    pending_ledger_removals: BTreeSet<String>,
    removal_configs: BTreeMap<String, BatchExecConfig>,
    close_configs: BTreeMap<String, BatchExecConfig>,
    switching_out_symbols: BTreeSet<String>,
    new_target_settle_until_us: BTreeMap<String, i64>,
}

pub(crate) const STRATEGY_NAMES_KEY: &str = "batch_exec:strategy_names";
const REMOVED_STRATEGY_NAMES_KEY: &str = "batch_exec:removed_strategy_names";
pub(crate) const POSITION_LEDGER_KEY: &str = "batch_exec_state:position_allocations";
const LEVERAGE_INIT_KEY: &str = "batch_exec_state:leverage_initialized";
const LEVERAGE_INIT_VERSION: u32 = 1;
const POSITION_ALLOCATION_EPS: f64 = 1e-10;
const NEW_TARGET_SETTLE_US: i64 = 5_000_000;
const INTERNAL_CROSS_MAX_QUOTE_AGE_US: i64 = 5_000_000;
const LEVERAGE_INIT_REQUEST_SPACING: Duration = Duration::from_millis(75);
const LEVERAGE_INIT_RETRY_INTERVAL: Duration = Duration::from_secs(60);

fn reserve_leverage_attempt(
    retry_after: &mut BTreeMap<String, std::time::Instant>,
    symbol: &str,
    now: std::time::Instant,
) -> bool {
    if retry_after.get(symbol).is_some_and(|next| now < *next) {
        return false;
    }
    retry_after.insert(symbol.to_string(), now + LEVERAGE_INIT_RETRY_INTERVAL);
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchExecLeverageInitState {
    version: u32,
    leverage: u8,
    symbols: BTreeSet<String>,
    #[serde(default)]
    scope: BatchExecLeverageInitScope,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchExecLeverageInitScope {
    venue: String,
    backend: String,
    rapidx_portfolio_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    binance_um_leverage_overrides: BTreeMap<String, u8>,
}

impl BatchExecLeverageInitState {
    fn empty() -> Self {
        Self {
            version: LEVERAGE_INIT_VERSION,
            leverage: crate::pre_trade::leverage_guard::BATCH_EXEC_DEFAULT_LEVERAGE,
            symbols: BTreeSet::new(),
            scope: BatchExecLeverageInitScope::default(),
        }
    }

    fn validate(&self) -> Result<()> {
        if self.version != LEVERAGE_INIT_VERSION {
            anyhow::bail!(
                "unsupported BatchExec leverage-init version: expected={} actual={}",
                LEVERAGE_INIT_VERSION,
                self.version
            );
        }
        if self.leverage != self.scope.default_leverage() {
            anyhow::bail!(
                "BatchExec leverage-init target mismatch: expected={} actual={}",
                self.scope.default_leverage(),
                self.leverage
            );
        }
        for symbol in &self.symbols {
            if symbol.is_empty() || normalize_symbol_for_internal(symbol) != *symbol {
                anyhow::bail!("BatchExec leverage-init symbol is not normalized: {symbol}");
            }
        }
        Ok(())
    }

    fn with_scope(mut self, scope: BatchExecLeverageInitScope) -> Self {
        let leverage = scope.default_leverage();
        if self.scope != scope || self.leverage != leverage {
            self.symbols.clear();
        }
        self.leverage = leverage;
        self.scope = scope;
        self
    }

    fn confirmed_on_startup(&self) -> BTreeSet<String> {
        if self.scope.rapidx_portfolio_id.is_some()
            || matches!(
                self.scope.venue.as_str(),
                "bybit-futures" | "bitget-futures" | "okex-futures"
            )
        {
            BTreeSet::new()
        } else {
            self.symbols.clone()
        }
    }
}

impl BatchExecLeverageInitScope {
    fn symbol_leverage(&self, symbol: &str) -> u8 {
        self.binance_um_leverage_overrides
            .get(symbol)
            .copied()
            .unwrap_or_else(|| self.default_leverage())
    }

    fn default_leverage(&self) -> u8 {
        if self.backend == runtime_common::execution_backend::ExecBackend::Ltp.as_str() {
            crate::pre_trade::leverage_guard::RAPIDX_EXEC_DEFAULT_LEVERAGE
        } else {
            crate::pre_trade::leverage_guard::BATCH_EXEC_DEFAULT_LEVERAGE
        }
    }

    fn current(venue: TradingVenue) -> Result<Self> {
        let exchange = match venue {
            TradingVenue::BinanceFutures
            | TradingVenue::BinanceCoinFutures
            | TradingVenue::BinanceMargin => runtime_common::exchange::Exchange::Binance,
            TradingVenue::OkexFutures | TradingVenue::OkexMargin => {
                runtime_common::exchange::Exchange::Okex
            }
            TradingVenue::BybitFutures => runtime_common::exchange::Exchange::Bybit,
            TradingVenue::BitgetFutures => runtime_common::exchange::Exchange::Bitget,
            other => anyhow::bail!(
                "unsupported BatchExec futures venue for leverage-init scope: {other:?}"
            ),
        };
        let backend = runtime_common::execution_backend::ExecBackend::for_exchange(exchange)?;
        let rapidx_portfolio_id = if backend == runtime_common::execution_backend::ExecBackend::Ltp
        {
            Some(runtime_common::execution_backend::rapidx_portfolio_id()?)
        } else {
            None
        };
        Ok(Self {
            venue: venue.data_pub_slug().to_string(),
            backend: backend.as_str().to_string(),
            rapidx_portfolio_id,
            binance_um_leverage_overrides:
                crate::pre_trade::leverage_guard::binance_um_leverage_overrides(venue, backend)?,
        })
    }
}

type BatchExecPositionLedger = ExecPositionLedger;

#[derive(Debug, Clone)]
struct PositionAllocationCandidate {
    strategy_id: i32,
    strategy_name: String,
    symbol: String,
    has_target: bool,
    target_qty: f64,
    position_qty: f64,
    missing_position: bool,
    has_virtual_position: bool,
    allocation_ready: bool,
    paced: bool,
    reserved: f64,
    execution_in_flight: bool,
    reconciliation_settled: bool,
    reconciliation_ready: bool,
}

fn validate_strategy_name(name: &str) -> Result<()> {
    if matches!(name, "strategy_names" | "removed_strategy_names") {
        anyhow::bail!("strategy_name is reserved: {name}");
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        anyhow::bail!("strategy_name must not be empty");
    };
    if !first.is_ascii_alphanumeric()
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
    {
        anyhow::bail!("strategy_name must match [A-Za-z0-9][A-Za-z0-9._-]*: {name}");
    }
    Ok(())
}

pub(crate) fn validate_config_strategy_name(name: &str) -> Result<()> {
    validate_strategy_name(name)?;
    if name == BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME {
        anyhow::bail!("strategy_name is reserved: {name}");
    }
    Ok(())
}

fn distribute_position_difference_to_target_gaps(
    candidates: &mut [PositionAllocationCandidate],
    difference: f64,
    missing_only: bool,
) -> f64 {
    if difference.abs() <= POSITION_ALLOCATION_EPS {
        return 0.0;
    }
    let direction = difference.signum();
    let gaps: Vec<(usize, f64)> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| candidate.strategy_name != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME)
        .filter(|(_, candidate)| !missing_only || candidate.missing_position)
        .filter_map(|(index, candidate)| {
            let gap = candidate.target_qty - candidate.position_qty;
            (gap.abs() > POSITION_ALLOCATION_EPS && gap.signum() == direction)
                .then_some((index, gap.abs()))
        })
        .collect();
    let capacity: f64 = gaps.iter().map(|(_, gap)| *gap).sum();
    if capacity <= POSITION_ALLOCATION_EPS {
        return difference;
    }

    let amount = difference.abs().min(capacity);
    let mut allocated = 0.0;
    for (offset, (index, gap)) in gaps.iter().enumerate() {
        let share = if offset + 1 == gaps.len() {
            amount - allocated
        } else {
            (amount * *gap / capacity).min(amount - allocated)
        };
        candidates[*index].position_qty += direction * share;
        allocated += share;
    }
    difference - direction * allocated
}

fn distribute_initial_position_beyond_targets(
    candidates: &mut [PositionAllocationCandidate],
    difference: f64,
) -> f64 {
    if difference.abs() <= POSITION_ALLOCATION_EPS {
        return 0.0;
    }
    let eligible = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            candidate.strategy_name != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
                && candidate.has_target
                && candidate.target_qty.abs() > POSITION_ALLOCATION_EPS
        })
        .map(|(index, candidate)| (index, candidate.target_qty))
        .collect::<Vec<_>>();
    let matching = eligible
        .iter()
        .copied()
        .filter(|(_, target_qty)| target_qty.signum() == difference.signum())
        .collect::<Vec<_>>();
    let selected = if matching.is_empty() {
        &eligible
    } else {
        &matching
    };
    let total_weight = selected
        .iter()
        .map(|(_, target_qty)| target_qty.abs())
        .sum::<f64>();
    if total_weight <= POSITION_ALLOCATION_EPS {
        return difference;
    }

    let mut distributed = 0.0;
    for (offset, (index, target_qty)) in selected.iter().enumerate() {
        let share = if offset + 1 == selected.len() {
            difference - distributed
        } else {
            difference * target_qty.abs() / total_weight
        };
        candidates[*index].position_qty += share;
        distributed += share;
    }
    0.0
}

fn allocate_account_position(
    candidates: &mut [PositionAllocationCandidate],
    account_position_qty: f64,
    initialize_empty_ledger: bool,
) -> f64 {
    if candidates.is_empty() {
        return account_position_qty;
    }
    let allocated_qty: f64 = candidates
        .iter()
        .map(|candidate| candidate.position_qty)
        .sum();
    let mut difference = account_position_qty - allocated_qty;
    // Keep existing allocations stable. On a fresh ledger, assign factual excess to strategies
    // with a target before treating it as an account-level close position.
    difference = distribute_position_difference_to_target_gaps(candidates, difference, true);
    difference = distribute_position_difference_to_target_gaps(candidates, difference, false);
    if initialize_empty_ledger {
        distribute_initial_position_beyond_targets(candidates, difference)
    } else {
        difference
    }
}

fn recover_lot_allocations(
    candidates: &mut [PositionAllocationCandidate],
    account_qty: f64,
    base_step: f64,
) -> bool {
    if candidates.is_empty()
        || !account_qty.is_finite()
        || !base_step.is_finite()
        || base_step <= 0.0
    {
        return false;
    }
    // Old f32 position snapshots can leave a one-lot close split into a nearly
    // full lot and microscopic SYSTEM_POSITION_CLOSE dust. Repair only when
    // every allocation is already near a legal lot and their rounded sum
    // exactly matches the factual account position. Fractional strategy
    // inventory from internal crosses must remain untouched.
    let scale = candidates.iter().map(|c| c.position_qty.abs()).sum::<f64>();
    let tolerance = (scale * f64::from(f32::EPSILON) * 4.0)
        .max(base_step * 1e-6)
        .min(base_step * 1e-3);
    let rounded: Vec<f64> = candidates
        .iter()
        .map(|c| (c.position_qty / base_step).round() * base_step)
        .collect();
    if candidates
        .iter()
        .zip(&rounded)
        .any(|(c, qty)| !qty.is_finite() || (c.position_qty - qty).abs() > tolerance)
        || (rounded.iter().sum::<f64>() - account_qty).abs() > POSITION_ALLOCATION_EPS
    {
        return false;
    }
    let changed = candidates
        .iter()
        .zip(&rounded)
        .any(|(c, qty)| (c.position_qty - qty).abs() > POSITION_ALLOCATION_EPS);
    if changed {
        for (candidate, qty) in candidates.iter_mut().zip(rounded) {
            candidate.position_qty = qty;
        }
    }
    changed
}

fn allocations_to_pause_for_new_targets(
    groups: &BTreeMap<String, Vec<PositionAllocationCandidate>>,
    settling_symbols: &BTreeSet<String>,
) -> BTreeSet<i32> {
    groups
        .iter()
        .filter(|(symbol, group)| {
            group
                .iter()
                .any(|candidate| candidate.has_target && !candidate.allocation_ready)
                && (settling_symbols.contains(*symbol)
                    || group.iter().any(|candidate| {
                        candidate.execution_in_flight
                            || (candidate.has_virtual_position && !candidate.reconciliation_settled)
                    }))
        })
        .flat_map(|(_, group)| group.iter().filter(|candidate| candidate.allocation_ready))
        .map(|candidate| candidate.strategy_id)
        .collect()
}

fn assign_residual_to_position_close(
    candidates: &mut [PositionAllocationCandidate],
    residual: f64,
) -> bool {
    if residual.abs() <= POSITION_ALLOCATION_EPS {
        return true;
    }
    let Some(close) = candidates
        .iter_mut()
        .find(|candidate| candidate.strategy_name == BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME)
    else {
        return false;
    };
    close.position_qty += residual;
    true
}

fn reconcile_untradable_position(
    candidates: &mut [PositionAllocationCandidate],
    account_position_qty: f64,
) {
    if account_position_qty.abs() <= POSITION_ALLOCATION_EPS {
        for candidate in candidates {
            candidate.position_qty = 0.0;
        }
        return;
    }

    let direction = account_position_qty.signum();
    let mut weights = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            candidate.strategy_name != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
                && candidate.position_qty.signum() == direction
                && candidate.position_qty.abs() > POSITION_ALLOCATION_EPS
        })
        .map(|(index, candidate)| (index, candidate.position_qty.abs()))
        .collect::<Vec<_>>();
    if weights.is_empty() {
        weights = candidates
            .iter()
            .enumerate()
            .filter(|(_, candidate)| {
                candidate.strategy_name != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
                    && candidate.target_qty.signum() == direction
                    && candidate.target_qty.abs() > POSITION_ALLOCATION_EPS
            })
            .map(|(index, candidate)| (index, candidate.target_qty.abs()))
            .collect();
    }

    for candidate in candidates.iter_mut() {
        candidate.position_qty = 0.0;
    }
    let total_weight = weights.iter().map(|(_, weight)| *weight).sum::<f64>();
    if total_weight <= POSITION_ALLOCATION_EPS {
        let fallback_index = candidates
            .iter()
            .position(|candidate| {
                candidate.strategy_name != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
            })
            .unwrap_or(0);
        if let Some(candidate) = candidates.get_mut(fallback_index) {
            candidate.position_qty = account_position_qty;
        }
        return;
    }

    let mut allocated = 0.0;
    for (offset, (index, weight)) in weights.iter().enumerate() {
        let qty = if offset + 1 == weights.len() {
            account_position_qty - allocated
        } else {
            account_position_qty * *weight / total_weight
        };
        candidates[*index].position_qty = qty;
        allocated += qty;
    }
}

/// Splits `cross_qty` across `side` proportionally to each member's unexecuted
/// gap. The last member absorbs the rounding remainder so the legs sum exactly
/// to `cross_qty`.
fn proportional_cross_legs(side: &[(i32, f64)], cross_qty: f64) -> Vec<(i32, f64)> {
    let total: f64 = side.iter().map(|(_, qty)| qty).sum();
    if cross_qty <= POSITION_ALLOCATION_EPS || total <= POSITION_ALLOCATION_EPS {
        return Vec::new();
    }
    let mut legs = Vec::with_capacity(side.len());
    let mut allocated = 0.0;
    for (index, (strategy_id, qty)) in side.iter().enumerate() {
        let leg = if index + 1 == side.len() {
            cross_qty - allocated
        } else {
            *qty * cross_qty / total
        };
        if leg > POSITION_ALLOCATION_EPS {
            legs.push((*strategy_id, leg));
            allocated += leg;
        }
    }
    legs
}

/// Plans signed internal-cross legs for one symbol group: positive legs buy
/// into a long gap, negative legs sell into a short gap. Only strategies with
/// a live target and an applied ledger position participate, and the matched
/// amount is the smaller of the two opposite unexecuted totals.
fn plan_internal_cross_legs(group: &[PositionAllocationCandidate]) -> Vec<(i32, f64)> {
    let mut buy_side = Vec::new();
    let mut sell_side = Vec::new();
    for candidate in group {
        if !candidate.has_target || !candidate.allocation_ready || !candidate.has_virtual_position {
            continue;
        }
        let unexecuted = candidate.target_qty - candidate.position_qty;
        if unexecuted > POSITION_ALLOCATION_EPS {
            buy_side.push((candidate.strategy_id, unexecuted));
        } else if unexecuted < -POSITION_ALLOCATION_EPS {
            sell_side.push((candidate.strategy_id, -unexecuted));
        }
    }
    let total_buy: f64 = buy_side.iter().map(|(_, qty)| qty).sum();
    let total_sell: f64 = sell_side.iter().map(|(_, qty)| qty).sum();
    let cross_qty = total_buy.min(total_sell);
    if cross_qty <= POSITION_ALLOCATION_EPS {
        return Vec::new();
    }
    let mut legs = proportional_cross_legs(&buy_side, cross_qty);
    legs.extend(
        proportional_cross_legs(&sell_side, cross_qty)
            .into_iter()
            .map(|(strategy_id, qty)| (strategy_id, -qty)),
    );
    legs
}

// Do not cross through live reservations. Keep the full proportional plan;
// cancel just the overlapping hand(s), then recompute from actual fills.
fn paced_cross_conflicts(
    group: &[PositionAllocationCandidate],
    legs: &[(i32, f64)],
) -> Vec<(i32, f64)> {
    // Even without a new matching leg, a reversal cannot overtake old
    // opposite orders from a previous generation.
    group
        .iter()
        .filter_map(|c| {
            if !c.has_target || c.reserved.abs() <= POSITION_ALLOCATION_EPS {
                return None;
            }
            let crossed = legs
                .iter()
                .find(|(id, _)| *id == c.strategy_id)
                .map_or(0., |(_, q)| *q);
            let after = c.target_qty - c.position_qty - crossed;
            let excess = c.reserved.abs() - (after * c.reserved.signum()).max(0.);
            (excess > POSITION_ALLOCATION_EPS).then_some((c.strategy_id, excess))
        })
        .collect()
}

fn select_requested_removals(
    removal_requests: &BTreeSet<String>,
    snapshot_names: &BTreeSet<String>,
    ledger_names: &BTreeSet<String>,
    manager_names: &BTreeSet<String>,
) -> BTreeSet<String> {
    removal_requests
        .iter()
        .filter(|name| {
            snapshot_names.contains(*name)
                || ledger_names.contains(*name)
                || manager_names.contains(*name)
        })
        .cloned()
        .collect()
}

fn nonzero_unmanaged_ledger_names(
    positions: &BTreeMap<String, BTreeMap<String, f64>>,
    active_names: &BTreeSet<String>,
    removal_requests: &BTreeSet<String>,
    manager_names: &BTreeSet<String>,
) -> BTreeSet<String> {
    positions
        .iter()
        .filter(|(strategy_name, strategy_positions)| {
            strategy_name.as_str() != BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
                && !active_names.contains(*strategy_name)
                && !removal_requests.contains(*strategy_name)
                && !manager_names.contains(*strategy_name)
                && strategy_positions
                    .values()
                    .any(|position_qty| position_qty.abs() > POSITION_ALLOCATION_EPS)
        })
        .map(|(strategy_name, _)| strategy_name.clone())
        .collect()
}

impl BatchExecConfigReloader {
    pub async fn connect(
        redis: RedisSettings,
        venue: TradingVenue,
        binance_account_mode: Option<BinanceAccountMode>,
    ) -> Result<Self> {
        crate::pre_trade::leverage_guard::binance_fallback::spawn(
            redis.clone(),
            venue,
            binance_account_mode,
        )?;
        let journal = PacedJournal::open(&format!(
            "{}:{}:{}:{}:{}",
            venue.data_pub_slug(),
            redis.host,
            redis.port,
            redis.db,
            redis.prefix.as_deref().unwrap_or_default()
        ))?;
        let mut client = RedisClient::connect(redis).await?;
        let loaded_leverage_init = client
            .get_json::<BatchExecLeverageInitState>(LEVERAGE_INIT_KEY)
            .await
            .with_context(|| format!("load Redis key {LEVERAGE_INIT_KEY}"))?
            .unwrap_or_else(BatchExecLeverageInitState::empty);
        let scope = BatchExecLeverageInitScope::current(venue)?;
        let leverage_init = loaded_leverage_init.with_scope(scope);
        leverage_init
            .validate()
            .with_context(|| format!("invalid BatchExec leverage-init key={LEVERAGE_INIT_KEY}"))?;
        info!(
            "BatchExec leverage-init audit loaded: venue={} backend={} leverage={} initialized_symbols={}; RapidX symbols require process-start confirmation",
            leverage_init.scope.venue,
            leverage_init.scope.backend,
            leverage_init.leverage,
            leverage_init.symbols.len()
        );
        let leverage_confirmed_symbols = leverage_init.confirmed_on_startup();
        Ok(Self {
            journal,
            cohorts: cohort::Cohorts::from_env()?,
            paced_deferred: BTreeSet::new(),
            paced_retry_at: None,
            client,
            venue,
            binance_account_mode,
            leverage_init,
            leverage_confirmed_symbols,
            leverage_retry_after: BTreeMap::new(),
            leverage_blocked_symbols: BTreeSet::new(),
            snapshots: BTreeMap::new(),
            waiting_for_cdf: BTreeSet::new(),
            position_ledger: None,
            preserves_bnb_reserve: false,
            pending_removals: BTreeSet::new(),
            pending_ledger_removals: BTreeSet::new(),
            removal_configs: BTreeMap::new(),
            close_configs: BTreeMap::new(),
            switching_out_symbols: BTreeSet::new(),
            new_target_settle_until_us: BTreeMap::new(),
        })
    }

    pub(crate) fn redis_key(strategy_name: &str) -> String {
        format!("batch_exec:{strategy_name}")
    }

    pub fn preserves_bnb_reserve(&self) -> bool {
        self.preserves_bnb_reserve
    }

    fn close_config_for_symbol(&self, symbol: &str) -> BatchExecConfig {
        self.close_configs
            .get(symbol)
            .cloned()
            .or_else(|| {
                self.snapshots.values().find_map(|payload| {
                    payload
                        .targets
                        .keys()
                        .any(|candidate| normalize_symbol_for_internal(candidate) == symbol)
                        .then(|| payload.config.clone())
                })
            })
            .or_else(|| {
                self.snapshots
                    .values()
                    .next()
                    .map(|payload| payload.config.clone())
            })
            .unwrap_or_default()
    }

    async fn load_position_ledger(&mut self) -> Result<()> {
        if self.position_ledger.is_some() {
            return Ok(());
        }
        let mut ledger = self
            .client
            .get_json::<BatchExecPositionLedger>(POSITION_LEDGER_KEY)
            .await
            .with_context(|| format!("load Redis key {POSITION_LEDGER_KEY}"))?
            .unwrap_or_else(BatchExecPositionLedger::empty);
        ledger.validate().with_context(|| {
            format!("invalid BatchExec position ledger key={POSITION_LEDGER_KEY}")
        })?;
        self.journal.borrow().recover(self.venue, &mut ledger)?;
        if !ledger.paced_fills.is_empty() {
            self.client.set_json(POSITION_LEDGER_KEY, &ledger).await?;
            self.journal.borrow_mut().retire(&ledger.paced_fills)?;
            // A fresh process may reuse the transport's numeric order id.
            // Remove old cursors only after terminal files were durably retired.
            ledger.paced_fills.clear();
            self.client.set_json(POSITION_LEDGER_KEY, &ledger).await?;
        }
        self.preserves_bnb_reserve = ledger.has_bnb_reserve(self.venue);
        if self.preserves_bnb_reserve {
            ledger.validate_bnb_reserve_ownership(ExecFamily::BatchExec)?;
            info!(
                "BatchExec protecting reserved BNBUSDC: ledger_qty={:?} close_dust={:.10}",
                ledger.get(BNB_RESERVE_STRATEGY, BNB_RESERVE_SYMBOL),
                ledger.bnb_reserve_close_dust()
            );
        }
        info!(
            "BatchExec position ledger loaded: strategies={} updated_at_us={}",
            ledger.positions.len(),
            ledger.updated_at_us
        );
        self.position_ledger = Some(ledger);
        Ok(())
    }

    fn begin_requested_switches(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        venue: TradingVenue,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
    ) {
        let requested = switches
            .iter()
            .filter(|(_, switch)| {
                switch.from_family == ExecFamily::BatchExec
                    && switch.state == ExecSwitchState::Requested
            })
            .map(|(name, _)| name.as_str())
            .collect::<BTreeSet<_>>();
        if requested.is_empty() {
            return;
        }
        let strategy_ids = {
            let manager = strategy_mgr.borrow();
            manager
                .iter_ids()
                .copied()
                .filter(|strategy_id| {
                    manager.get(*strategy_id).is_some_and(|strategy| {
                        strategy
                            .as_any()
                            .downcast_ref::<BatchExecStrategy>()
                            .is_some_and(|exec| {
                                exec.exec_venue() == venue
                                    && requested.contains(exec.strategy_name())
                            })
                    })
                })
                .collect::<Vec<_>>()
        };
        let mut manager = strategy_mgr.borrow_mut();
        for strategy_id in strategy_ids {
            if let Some(mut strategy) = manager.take(strategy_id) {
                if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                    exec.begin_position_reallocation();
                }
                manager.insert(strategy);
            }
        }
    }

    fn requested_switch_symbols(
        &self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
    ) -> BTreeSet<String> {
        let manager = strategy_mgr.borrow();
        let live = manager.iter_ids().copied().filter_map(|strategy_id| {
            manager
                .get(strategy_id)?
                .as_any()
                .downcast_ref::<BatchExecStrategy>()
                .filter(|exec| exec.exec_venue() == self.venue)
                .map(|exec| {
                    (
                        exec.strategy_name().to_string(),
                        exec.exec_symbol().to_string(),
                    )
                })
        });
        outgoing_switch_symbols(
            ExecFamily::BatchExec,
            self.position_ledger.as_ref(),
            live,
            switches,
        )
    }

    async fn import_ready_switches(
        &mut self,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
    ) -> Result<BTreeMap<String, BTreeMap<String, f64>>> {
        let incoming = switches
            .iter()
            .filter(|(_, switch)| {
                switch.to_family == ExecFamily::BatchExec && switch.state == ExecSwitchState::Ready
            })
            .map(|(name, switch)| Ok((name.clone(), switch.valued_positions(self.venue)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        if incoming.is_empty() {
            return Ok(incoming);
        }
        let ledger = self
            .position_ledger
            .as_mut()
            .context("BatchExec position ledger was not loaded")?;
        let mut changed = false;
        for (strategy_name, positions) in &incoming {
            for (symbol, qty) in positions {
                if self.preserves_bnb_reserve && symbol == BNB_RESERVE_SYMBOL {
                    continue;
                }
                if ledger.get_for_venue(self.venue, strategy_name, symbol) != Some(*qty) {
                    ledger.set_for_venue(self.venue, strategy_name, symbol, *qty)?;
                    changed = true;
                }
            }
        }
        if changed {
            ledger.updated_at_us = get_timestamp_us();
            self.client
                .set_json(POSITION_LEDGER_KEY, ledger)
                .await
                .with_context(|| {
                    format!("import Exec switch into Redis key {POSITION_LEDGER_KEY}")
                })?;
        }
        Ok(incoming)
    }

    async fn cleanup_activated_switches(
        &mut self,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
    ) -> Result<usize> {
        let completed = switches
            .iter()
            .filter(|(_, switch)| {
                switch.from_family == ExecFamily::BatchExec
                    && switch.state == ExecSwitchState::Activated
            })
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        let mut cleaned = 0usize;
        for strategy_name in completed {
            let mut next_ledger = self
                .position_ledger
                .clone()
                .unwrap_or_else(BatchExecPositionLedger::empty);
            next_ledger.remove_strategy(&strategy_name);
            next_ledger.updated_at_us = get_timestamp_us();
            let mut completed_switch = switches[&strategy_name].clone();
            completed_switch.state = ExecSwitchState::Completed;
            completed_switch.updated_at_us = next_ledger.updated_at_us;
            let writes = vec![
                (
                    POSITION_LEDGER_KEY.to_string(),
                    serde_json::to_string(&next_ledger)?,
                ),
                (
                    switch_key(&strategy_name),
                    serde_json::to_string(&completed_switch)?,
                ),
            ];
            self.client
                .atomic_write(&writes, &[Self::redis_key(&strategy_name)])
                .await
                .with_context(|| {
                    format!("finish BatchExec algorithm switch: strategy_name={strategy_name}")
                })?;
            self.position_ledger = Some(next_ledger);
            self.snapshots.remove(&strategy_name);
            cleaned += 1;
            info!("BatchExec algorithm switch cleanup complete: strategy_name={strategy_name}");
        }
        Ok(cleaned)
    }

    async fn initialize_target_leverages(
        &mut self,
        required_symbols: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        // Cash positions have no contract leverage to initialize.
        if self.venue.is_spot() {
            return BTreeSet::new();
        }
        let mut blocked = BTreeSet::new();
        let mut newly_initialized = BTreeSet::new();
        for (index, symbol) in required_symbols.iter().enumerate() {
            if self.leverage_confirmed_symbols.contains(symbol) {
                continue;
            }
            // Reload notifications may arrive many times per second. Failed
            // activation remains blocked without repeating exchange requests.
            if !reserve_leverage_attempt(
                &mut self.leverage_retry_after,
                symbol,
                std::time::Instant::now(),
            ) {
                blocked.insert(symbol.clone());
                continue;
            }
            match crate::pre_trade::leverage_guard::set_batch_exec_default_leverage(
                self.venue,
                symbol,
                self.binance_account_mode,
            )
            .await
            {
                Ok(crate::pre_trade::leverage_guard::LeverageInitOutcome::Set) => {
                    info!(
                        "BatchExec default leverage set: symbol={} venue={:?} leverage={}",
                        symbol,
                        self.venue,
                        self.leverage_init.scope.symbol_leverage(symbol)
                    );
                    newly_initialized.insert(symbol.clone());
                    self.leverage_confirmed_symbols.insert(symbol.clone());
                }
                Ok(crate::pre_trade::leverage_guard::LeverageInitOutcome::Fallback(actual)) => {
                    warn!(
                        "Exec leverage fallback initialized: symbol={} leverage={} preferred=5",
                        symbol, actual
                    );
                    newly_initialized.insert(symbol.clone());
                    self.leverage_confirmed_symbols.insert(symbol.clone());
                }
                Ok(crate::pre_trade::leverage_guard::LeverageInitOutcome::PortfolioMargin) => {
                    // Applicable account checks passed, but no fixed leverage
                    // was set. Cache only for this run; do not persist a 5x marker.
                    self.leverage_confirmed_symbols.insert(symbol.clone());
                }
                Err(err) => {
                    warn!(
                        "BatchExec symbol activation blocked by leverage initialization: symbol={} venue={:?} leverage={} err={:#}",
                        symbol, self.venue, self.leverage_init.scope.symbol_leverage(symbol), err
                    );
                    blocked.insert(symbol.clone());
                }
            }
            if self.leverage_init.scope.rapidx_portfolio_id.is_some()
                && index + 1 < required_symbols.len()
            {
                tokio::time::sleep(LEVERAGE_INIT_REQUEST_SPACING).await;
            }
        }

        if !newly_initialized.is_empty() {
            self.leverage_init
                .symbols
                .extend(newly_initialized.iter().cloned());
            if let Err(err) = self
                .client
                .set_json(LEVERAGE_INIT_KEY, &self.leverage_init)
                .await
            {
                for symbol in &newly_initialized {
                    self.leverage_init.symbols.remove(symbol);
                    self.leverage_confirmed_symbols.remove(symbol);
                    blocked.insert(symbol.clone());
                }
                warn!(
                    "BatchExec leverage-init marker save failed; affected symbols remain blocked: key={} symbols={:?} err={:#}",
                    LEVERAGE_INIT_KEY, newly_initialized, err
                );
            } else {
                info!(
                    "BatchExec leverage-init marker saved: key={} leverage={} new_symbols={:?} total_symbols={}",
                    LEVERAGE_INIT_KEY,
                    self.leverage_init.leverage,
                    newly_initialized,
                    self.leverage_init.symbols.len()
                );
            }
        }
        blocked
    }

    async fn queue_removed_strategies(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        removal_requests: &BTreeSet<String>,
    ) -> Result<()> {
        let manager_names = {
            let manager = strategy_mgr.borrow();
            manager
                .iter_ids()
                .filter_map(|strategy_id| {
                    manager
                        .get(*strategy_id)?
                        .as_any()
                        .downcast_ref::<BatchExecStrategy>()
                        .filter(|exec| exec.exec_venue() == self.venue)
                        .map(|exec| exec.strategy_name().to_string())
                })
                .collect::<BTreeSet<_>>()
        };
        let snapshot_names = self.snapshots.keys().cloned().collect::<BTreeSet<_>>();
        let ledger_names = self
            .position_ledger
            .as_ref()
            .map(|ledger| ledger.positions.keys().cloned().collect::<BTreeSet<_>>())
            .unwrap_or_default();
        let removed_names = select_requested_removals(
            removal_requests,
            &snapshot_names,
            &ledger_names,
            &manager_names,
        );

        let newly_removed = removed_names
            .into_iter()
            .filter(|name| self.pending_removals.insert(name.clone()))
            .collect::<Vec<_>>();
        if !newly_removed.is_empty() {
            Self::begin_removal_reallocation(strategy_mgr, self.venue);
        }
        for strategy_name in newly_removed {
            let payload = match self.snapshots.get(&strategy_name).cloned() {
                Some(payload) => Some(payload),
                None => {
                    let key = Self::redis_key(&strategy_name);
                    self.client
                        .get_json::<BatchExecRedisValue>(&key)
                        .await
                        .with_context(|| format!("load removed BatchExec config key={key}"))?
                }
            };
            if let Some(payload) = payload {
                payload.validate().with_context(|| {
                    format!("invalid removed BatchExec config strategy_name={strategy_name}")
                })?;
                self.removal_configs
                    .insert(strategy_name.clone(), payload.config);
            }
            info!(
                "BatchExec strategy removal queued: strategy_name={}",
                strategy_name
            );
        }
        Ok(())
    }

    fn unmanaged_nonzero_ledger_names(
        &self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        active_names: &BTreeSet<String>,
        removal_requests: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let Some(ledger) = self.position_ledger.as_ref() else {
            return BTreeSet::new();
        };
        let manager_names = {
            let manager = strategy_mgr.borrow();
            manager
                .iter_ids()
                .filter_map(|strategy_id| {
                    manager
                        .get(*strategy_id)?
                        .as_any()
                        .downcast_ref::<BatchExecStrategy>()
                        .filter(|exec| exec.exec_venue() == self.venue)
                        .map(|exec| exec.strategy_name().to_string())
                })
                .collect::<BTreeSet<_>>()
        };
        nonzero_unmanaged_ledger_names(
            &ledger.positions,
            active_names,
            removal_requests,
            &manager_names,
        )
    }

    fn begin_removal_reallocation(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        venue: TradingVenue,
    ) -> usize {
        let strategy_ids = {
            let manager = strategy_mgr.borrow();
            manager
                .iter_ids()
                .copied()
                .filter(|strategy_id| {
                    manager.get(*strategy_id).is_some_and(|strategy| {
                        strategy
                            .as_any()
                            .downcast_ref::<BatchExecStrategy>()
                            .is_some_and(|exec| exec.exec_venue() == venue)
                    })
                })
                .collect::<Vec<_>>()
        };
        let mut paused = 0usize;
        let mut manager = strategy_mgr.borrow_mut();
        for strategy_id in strategy_ids {
            let Some(mut strategy) = manager.take(strategy_id) else {
                continue;
            };
            if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                exec.begin_position_reallocation();
                paused += 1;
            }
            manager.insert(strategy);
        }
        paused
    }

    fn all_batch_exec_reconciliation_settled(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        venue: TradingVenue,
        now_ts: i64,
    ) -> bool {
        let manager = strategy_mgr.borrow();
        let settled = manager.iter_ids().copied().all(|strategy_id| {
            manager.get(strategy_id).is_none_or(|strategy| {
                strategy
                    .as_any()
                    .downcast_ref::<BatchExecStrategy>()
                    .is_none_or(|exec| {
                        exec.exec_venue() != venue || exec.position_reconciliation_settled(now_ts)
                    })
            })
        });
        settled
    }

    fn pending_removal_symbols(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
    ) -> BTreeSet<String> {
        let mut symbols = BTreeSet::new();
        if let Some(ledger) = self.position_ledger.as_ref() {
            for strategy_name in &self.pending_removals {
                let Some(positions) = ledger.positions.get(strategy_name) else {
                    continue;
                };
                for (symbol, position_qty) in positions {
                    if position_qty.abs() > POSITION_ALLOCATION_EPS {
                        symbols.insert(symbol.clone());
                        if let Some(config) = self.removal_configs.get(strategy_name) {
                            self.close_configs
                                .entry(symbol.clone())
                                .or_insert_with(|| config.clone());
                        }
                    }
                }
            }
        }
        let manager = strategy_mgr.borrow();
        for strategy_id in manager.iter_ids().copied() {
            let Some(strategy) = manager.get(strategy_id) else {
                continue;
            };
            let Some(exec) = strategy.as_any().downcast_ref::<BatchExecStrategy>() else {
                continue;
            };
            if self.pending_removals.contains(exec.strategy_name())
                && exec
                    .virtual_position_qty()
                    .is_some_and(|qty| qty.abs() > POSITION_ALLOCATION_EPS)
            {
                let symbol = exec.exec_symbol().to_string();
                symbols.insert(symbol.clone());
                if let Some(config) = self.removal_configs.get(exec.strategy_name()) {
                    self.close_configs
                        .entry(symbol)
                        .or_insert_with(|| config.clone());
                }
            }
        }
        symbols
    }

    fn remove_pending_strategies(&mut self, strategy_mgr: &Rc<RefCell<StrategyManager>>) -> usize {
        let strategy_ids = {
            let manager = strategy_mgr.borrow();
            manager
                .iter_ids()
                .copied()
                .filter(|strategy_id| {
                    manager.get(*strategy_id).is_some_and(|strategy| {
                        strategy
                            .as_any()
                            .downcast_ref::<BatchExecStrategy>()
                            .is_some_and(|exec| {
                                self.pending_removals.contains(exec.strategy_name())
                            })
                    })
                })
                .collect::<Vec<_>>()
        };
        let mut manager = strategy_mgr.borrow_mut();
        let mut removed = 0usize;
        for strategy_id in strategy_ids {
            if manager.remove(strategy_id).is_some() {
                removed += 1;
            }
        }
        for strategy_name in std::mem::take(&mut self.pending_removals) {
            self.pending_ledger_removals.insert(strategy_name.clone());
            self.snapshots.remove(&strategy_name);
            self.removal_configs.remove(&strategy_name);
            info!(
                "BatchExec strategy removed from memory; position pending reallocation: strategy_name={}",
                strategy_name
            );
        }
        removed
    }

    fn ensure_position_close_strategies(
        &self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        symbols: &BTreeSet<String>,
    ) -> usize {
        let mut applied = 0usize;
        let cdf_ready = std::cell::LazyCell::new(|| exec_paced_cdf::subscribed(self.venue));
        for symbol in symbols {
            if self.preserves_bnb_reserve && symbol == BNB_RESERVE_SYMBOL {
                continue;
            }
            let config = self.close_config_for_symbol(symbol);
            if config.algorithm == ExecAlgorithm::PacedTwap && !*cdf_ready {
                continue;
            }
            let strategy_id = strategy_mgr
                .borrow_mut()
                .ensure_batch_exec_strategy_for_normalized_symbol(
                    BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
                    symbol,
                    self.venue,
                    config,
                );
            let strategy = { strategy_mgr.borrow_mut().take(strategy_id) };
            if let Some(mut strategy) = strategy {
                if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                    if exec.target_qty() != Some(0.0) {
                        exec.update_target(
                            BatchExecTarget::ZERO,
                            get_timestamp_us(),
                            b"batch_exec:system_position_close".to_vec(),
                        );
                        applied += 1;
                    }
                }
                strategy_mgr.borrow_mut().insert(strategy);
            }
        }
        applied
    }

    fn persisted_position_close_symbols(&self) -> BTreeSet<String> {
        self.position_ledger
            .as_ref()
            .and_then(|ledger| {
                ledger
                    .positions
                    .get(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME)
            })
            .into_iter()
            .flat_map(|positions| positions.iter())
            .filter(|&(_symbol, position_qty)| position_qty.abs() > POSITION_ALLOCATION_EPS)
            .map(|(symbol, _position_qty)| symbol.clone())
            .collect()
    }

    fn collect_position_candidates(
        &self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        now_ts: i64,
    ) -> Vec<PositionAllocationCandidate> {
        let Some(ledger) = self.position_ledger.as_ref() else {
            return Vec::new();
        };
        let manager = strategy_mgr.borrow();
        let mut candidates = Vec::new();
        for strategy_id in manager.iter_ids().copied() {
            let Some(strategy) = manager.get(strategy_id) else {
                continue;
            };
            let Some(exec) = strategy.as_any().downcast_ref::<BatchExecStrategy>() else {
                continue;
            };
            if exec.exec_venue() != self.venue {
                continue;
            }
            if self.venue.is_inverse_futures()
                && crate::pre_trade::monitor_channel::MonitorChannel::instance()
                    .inverse_position_mark_price(self.venue, exec.exec_symbol())
                    .is_none()
            {
                continue;
            }
            let virtual_position = exec.virtual_position_qty();
            let persisted_position =
                ledger.get_for_venue(self.venue, exec.strategy_name(), exec.exec_symbol());
            candidates.push(PositionAllocationCandidate {
                strategy_id,
                strategy_name: exec.strategy_name().to_string(),
                symbol: exec.exec_symbol().to_string(),
                has_target: exec.target_qty().is_some(),
                target_qty: exec.target_qty().unwrap_or(0.0),
                position_qty: virtual_position.or(persisted_position).unwrap_or(0.0),
                missing_position: virtual_position.is_none() && persisted_position.is_none(),
                has_virtual_position: virtual_position.is_some(),
                allocation_ready: exec.position_allocation_ready(),
                paced: exec.is_paced(),
                reserved: exec.paced_reserved(),
                execution_in_flight: exec.has_execution_in_flight(),
                reconciliation_settled: exec.position_reconciliation_settled(now_ts),
                reconciliation_ready: exec.position_reconciliation_ready(now_ts),
            });
        }
        candidates.sort_by(|lhs, rhs| {
            (&lhs.symbol, &lhs.strategy_name).cmp(&(&rhs.symbol, &rhs.strategy_name))
        });
        candidates
    }

    /// Crosses opposite unexecuted target gaps inside each symbol group. Every
    /// leg books a synthetic internal fill at the current mid so the sum of
    /// per-strategy ledger positions stays equal to the shared account
    /// position. For paced groups reserve live (including cancel-pending)
    /// lots until the exchange confirms they are no longer executable.
    fn net_opposite_unexecuted_targets(
        &self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        now_ts: i64,
        deferred: &mut BTreeSet<String>,
    ) -> usize {
        let candidates = self.collect_position_candidates(strategy_mgr, now_ts);
        let mut groups = BTreeMap::<String, Vec<PositionAllocationCandidate>>::new();
        for candidate in candidates {
            groups
                .entry(candidate.symbol.clone())
                .or_default()
                .push(candidate);
        }
        groups.retain(|symbol, _| !self.switching_out_symbols.contains(symbol));
        let monitor = crate::pre_trade::monitor_channel::MonitorChannel::instance();
        let mut applied = 0usize;
        let mut last_publish_ts_us = 0i64;
        for (symbol, group) in groups {
            if self.cohorts.waiting(&symbol) {
                continue;
            }
            let paced = group.iter().any(|c| c.paced);
            if paced && group.iter().any(|c| c.has_target && !c.allocation_ready) {
                deferred.insert(symbol);
                continue;
            }
            let legs = plan_internal_cross_legs(&group);
            let conflicts = paced_cross_conflicts(&group, &legs);
            if !conflicts.is_empty() {
                for (id, qty) in conflicts {
                    let source = strategy_mgr.borrow_mut().take(id);
                    if let Some(mut strategy) = source {
                        if let Some(p) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                            p.cancel_paced_reservations(qty);
                        }
                        strategy_mgr.borrow_mut().insert(strategy);
                    }
                }
                deferred.insert(symbol);
                continue;
            }
            if legs.is_empty() {
                continue;
            }
            let symbol_not_tradable = monitor
                .try_venue_min_qty_table(self.venue)
                .is_some_and(|table| table.snapshot_loaded() && !table.is_tradable_symbol(&symbol));
            if symbol_not_tradable {
                continue;
            }
            let quote = MktChannel::is_initialized()
                .then(|| MktChannel::instance().get_quote(&symbol, self.venue))
                .flatten();
            let Some(quote) = quote else {
                warn!("BatchExec internal cross skipped: symbol={symbol} no quote");
                if paced {
                    deferred.insert(symbol);
                } else {
                    Self::defer_internal_cross(strategy_mgr, &group);
                }
                continue;
            };
            if !quote.is_valid()
                || quote.ts <= 0
                || quote.ts > now_ts
                || quote.ask <= quote.bid
                || now_ts.saturating_sub(quote.ts) > INTERNAL_CROSS_MAX_QUOTE_AGE_US
            {
                warn!(
                    "BatchExec internal cross skipped: symbol={symbol} invalid_or_stale_quote bid={} ask={} quote_ts={}",
                    quote.bid, quote.ask, quote.ts
                );
                if paced {
                    deferred.insert(symbol);
                } else {
                    Self::defer_internal_cross(strategy_mgr, &group);
                }
                continue;
            }
            let preflight = {
                let manager = strategy_mgr.borrow();
                legs.iter().try_for_each(|(strategy_id, signed_qty)| {
                    manager
                        .get(*strategy_id)
                        .and_then(|strategy| strategy.as_any().downcast_ref::<BatchExecStrategy>())
                        .ok_or_else(|| {
                            format!("strategy {strategy_id} missing during internal cross")
                        })?
                        .can_apply_internal_cross_fill(*signed_qty, &quote)
                })
            };
            if let Err(err) = preflight {
                warn!("BatchExec internal cross deferred: symbol={symbol} err={err}");
                if paced {
                    deferred.insert(symbol);
                } else {
                    Self::defer_internal_cross(strategy_mgr, &group);
                }
                continue;
            }
            info!(
                "BatchExec internal cross planned: symbol={} legs={:?}",
                symbol, legs
            );
            for (strategy_id, signed_qty) in legs {
                let Some(mut strategy) = strategy_mgr.borrow_mut().take(strategy_id) else {
                    continue;
                };
                let result = strategy
                    .as_any_mut()
                    .downcast_mut::<BatchExecStrategy>()
                    .ok_or_else(|| "strategy is not BatchExec during internal cross".to_string())
                    .and_then(|exec| exec.apply_internal_cross_fill(signed_qty, &quote, now_ts));
                strategy_mgr.borrow_mut().insert(strategy);
                match result {
                    Ok(record) => {
                        // Persist keys derive from publish-time timestamps; keep
                        // consecutive records strictly ordered.
                        while get_timestamp_us() <= last_publish_ts_us {
                            std::hint::spin_loop();
                        }
                        PersistChannel::with(|channel| {
                            channel.publish_uniform_order(&record)
                        });
                        last_publish_ts_us = get_timestamp_us();
                        applied += 1;
                    }
                    Err(err) => warn!(
                        "BatchExec internal cross leg skipped: symbol={} strategy_id={} signed_qty={:.8} err={}",
                        symbol, strategy_id, signed_qty, err
                    ),
                }
            }
        }
        applied
    }

    fn defer_internal_cross(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        group: &[PositionAllocationCandidate],
    ) {
        let mut manager = strategy_mgr.borrow_mut();
        for candidate in group {
            let Some(mut strategy) = manager.take(candidate.strategy_id) else {
                continue;
            };
            if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                exec.begin_position_reallocation();
            }
            manager.insert(strategy);
        }
    }

    fn suspend_position_allocations(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        strategy_ids: &BTreeSet<i32>,
    ) -> Result<()> {
        let mut manager = strategy_mgr.borrow_mut();
        for strategy_id in strategy_ids {
            let Some(mut strategy) = manager.take(*strategy_id) else {
                anyhow::bail!(
                    "BatchExec strategy disappeared while suspending position allocation: strategy_id={strategy_id}"
                );
            };
            let result = strategy
                .as_any_mut()
                .downcast_mut::<BatchExecStrategy>()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "strategy is not BatchExec while suspending position allocation: strategy_id={strategy_id}"
                    )
                })
                .and_then(|exec| {
                    exec.suspend_position_allocation()
                        .map_err(anyhow::Error::msg)
                });
            manager.insert(strategy);
            result?;
        }
        Ok(())
    }

    fn pause_position_allocations(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        strategy_ids: &BTreeSet<i32>,
    ) -> Result<()> {
        let mut manager = strategy_mgr.borrow_mut();
        for strategy_id in strategy_ids {
            let Some(mut strategy) = manager.take(*strategy_id) else {
                anyhow::bail!(
                    "BatchExec strategy disappeared while pausing position allocation: strategy_id={strategy_id}"
                );
            };
            let result = strategy
                .as_any_mut()
                .downcast_mut::<BatchExecStrategy>()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "strategy is not BatchExec while pausing position allocation: strategy_id={strategy_id}"
                    )
                })
                .map(|exec| exec.pause_position_allocation());
            manager.insert(strategy);
            result?;
        }
        Ok(())
    }

    fn apply_position_allocations(
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        plans: &[PositionAllocationCandidate],
        now_ts: i64,
    ) -> Result<usize> {
        let mut manager = strategy_mgr.borrow_mut();
        let mut applied = 0usize;
        for plan in plans {
            let Some(mut strategy) = manager.take(plan.strategy_id) else {
                anyhow::bail!(
                    "BatchExec strategy disappeared while applying position allocation: strategy_id={}",
                    plan.strategy_id
                );
            };
            let result = strategy
                .as_any_mut()
                .downcast_mut::<BatchExecStrategy>()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "strategy is not BatchExec while applying position allocation: strategy_id={}",
                        plan.strategy_id
                    )
                })
                .and_then(|exec| {
                    exec.apply_position_allocation(plan.position_qty, now_ts)
                        .map_err(anyhow::Error::msg)
                });
            manager.insert(strategy);
            result?;
            applied += 1;
        }
        Ok(applied)
    }

    async fn reconcile_position_allocations(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
        bnb_reserve_has_target: bool,
    ) -> Result<usize> {
        self.load_position_ledger().await?;
        if !crate::pre_trade::monitor_channel::MonitorChannel::instance()
            .exec_position_snapshot_ready_for_venue(self.venue)
        {
            return Ok(0);
        }

        let now_ts = get_timestamp_us();
        let other_positions = other_family_positions(
            &mut self.client,
            strategy_mgr,
            self.venue,
            ExecFamily::BatchExec,
            switches,
        )
        .await?;
        let reserved_positions = || {
            let mut reserved = other_positions.clone();
            if let Some(ledger) = &self.position_ledger {
                reserve_unrepresented_positions(
                    &mut reserved,
                    ledger,
                    self.venue,
                    &strategy_mgr.borrow(),
                    &self.waiting_for_cdf,
                );
            }
            reserved
        };
        let mut reserved = reserved_positions();
        let internal_cross_legs = self.net_opposite_unexecuted_targets(
            strategy_mgr,
            get_timestamp_us(),
            &mut BTreeSet::new(),
        );
        if internal_cross_legs > 0 {
            info!("BatchExec internal cross applied: legs={internal_cross_legs}");
        }
        let monitor = crate::pre_trade::monitor_channel::MonitorChannel::instance();
        self.new_target_settle_until_us
            .retain(|_, until| now_ts < *until);
        let settling_symbols = self
            .new_target_settle_until_us
            .keys()
            .chain(self.cohorts.waiting_symbols())
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut candidates = self.collect_position_candidates(strategy_mgr, now_ts);
        let mut groups = BTreeMap::<String, Vec<PositionAllocationCandidate>>::new();
        for candidate in &candidates {
            groups
                .entry(candidate.symbol.clone())
                .or_default()
                .push(candidate.clone());
        }
        groups.retain(|symbol, _| !self.switching_out_symbols.contains(symbol));

        let pause_ids = allocations_to_pause_for_new_targets(&groups, &settling_symbols);
        if !pause_ids.is_empty() {
            let mut manager = strategy_mgr.borrow_mut();
            for strategy_id in &pause_ids {
                let Some(mut strategy) = manager.take(*strategy_id) else {
                    continue;
                };
                if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                    exec.begin_position_reallocation();
                }
                manager.insert(strategy);
            }
            info!(
                "BatchExec paused active allocations while new strategy waits for order settlement: strategies={}",
                pause_ids.len()
            );
        }

        let mut missing_close_symbols = BTreeSet::new();
        for (symbol, group) in &groups {
            if settling_symbols.contains(symbol)
                || (self.preserves_bnb_reserve && symbol == BNB_RESERVE_SYMBOL)
            {
                continue;
            }
            let symbol_not_tradable = monitor
                .try_venue_min_qty_table(self.venue)
                .is_some_and(|table| table.snapshot_loaded() && !table.is_tradable_symbol(symbol));
            if symbol_not_tradable {
                continue;
            }
            if group
                .iter()
                .any(|candidate| candidate.strategy_name == BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME)
            {
                continue;
            }
            let account_position_qty = family_account_qty(
                monitor.get_position_qty(symbol, self.venue),
                &reserved,
                symbol,
            );
            let allocated_qty: f64 = group.iter().map(|candidate| candidate.position_qty).sum();
            let difference = account_position_qty - allocated_qty;
            let needs_initialization = group.iter().any(|candidate| !candidate.allocation_ready);
            let can_initialize = !group.iter().any(|candidate| candidate.execution_in_flight)
                && !group.iter().any(|candidate| {
                    candidate.has_virtual_position && !candidate.reconciliation_settled
                });
            let can_reconcile = group.iter().all(|candidate| candidate.reconciliation_ready);
            if (needs_initialization && !can_initialize)
                || (!needs_initialization
                    && (difference.abs() <= POSITION_ALLOCATION_EPS || !can_reconcile))
            {
                continue;
            }
            let mut proposed = group.clone();
            let residual = allocate_account_position(
                &mut proposed,
                account_position_qty,
                group.iter().all(|candidate| candidate.missing_position),
            );
            if residual.abs() > POSITION_ALLOCATION_EPS {
                missing_close_symbols.insert(symbol.clone());
            }
        }
        if !missing_close_symbols.is_empty() {
            self.ensure_position_close_strategies(strategy_mgr, &missing_close_symbols);
            reserved = reserved_positions();
            candidates = self.collect_position_candidates(strategy_mgr, now_ts);
            groups.clear();
            for candidate in &candidates {
                groups
                    .entry(candidate.symbol.clone())
                    .or_default()
                    .push(candidate.clone());
            }
            groups.retain(|symbol, _| !self.switching_out_symbols.contains(symbol));
        }

        let mut plans = Vec::new();
        for (symbol, mut group) in groups {
            if settling_symbols.contains(&symbol) {
                continue;
            }
            let account_position_qty = family_account_qty(
                monitor.get_position_qty(&symbol, self.venue),
                &reserved,
                &symbol,
            );
            if self.preserves_bnb_reserve && symbol == BNB_RESERVE_SYMBOL {
                // The reserve is the only executable owner. Keep the legacy
                // close dust in the ledger and never generate a residual order.
                if let [reserve] = group.as_slice() {
                    let owned_qty = reserve.position_qty
                        + self
                            .position_ledger
                            .as_ref()
                            .map_or(0.0, |ledger| ledger.bnb_reserve_close_dust());
                    if bnb_reserve_has_target
                        && reserve.strategy_name == BNB_RESERVE_STRATEGY
                        && reserve.reconciliation_settled
                        && !reserve.missing_position
                        && !reserve.allocation_ready
                        && bnb_reserve_position_matches(account_position_qty, owned_qty)
                    {
                        plans.extend(group);
                    }
                }
                continue;
            }
            let needs_initialization = group.iter().any(|candidate| !candidate.allocation_ready);
            let can_initialize = !group.iter().any(|candidate| candidate.execution_in_flight)
                && !group.iter().any(|candidate| {
                    candidate.has_virtual_position && !candidate.reconciliation_settled
                });
            let can_reconcile = group.iter().all(|candidate| candidate.reconciliation_ready);
            let precision_repaired = !needs_initialization
                && can_reconcile
                && !self.venue.is_inverse_futures()
                && monitor
                    .try_venue_min_qty_table(self.venue)
                    .is_some_and(|table| {
                        let key =
                            runtime_common::symbol_util::min_qty_symbol_key(self.venue, &symbol);
                        let step = table.step_size(&key).unwrap_or(0.0)
                            * table.contract_multiplier_opt(&key).unwrap_or(1.0);
                        recover_lot_allocations(&mut group, account_position_qty, step)
                    });
            let allocated_qty: f64 = group.iter().map(|candidate| candidate.position_qty).sum();
            let difference = account_position_qty - allocated_qty;
            let symbol_not_tradable = monitor
                .try_venue_min_qty_table(self.venue)
                .is_some_and(|table| table.snapshot_loaded() && !table.is_tradable_symbol(&symbol));
            let untradable_allocations_need_reconciliation = symbol_not_tradable
                && group
                    .iter()
                    .any(|candidate| candidate.position_qty.abs() > POSITION_ALLOCATION_EPS);

            if needs_initialization {
                if !can_initialize {
                    continue;
                }
            } else if (!untradable_allocations_need_reconciliation
                && !precision_repaired
                && difference.abs() <= POSITION_ALLOCATION_EPS)
                || !can_reconcile
            {
                continue;
            }

            if symbol_not_tradable {
                reconcile_untradable_position(&mut group, account_position_qty);
                info!(
                    "BatchExec untradable-symbol position reconciliation planned: symbol={} account_position_qty={:.8} previous_allocated_qty={:.8} strategies={}",
                    symbol,
                    account_position_qty,
                    allocated_qty,
                    group.len()
                );
                plans.extend(group);
                continue;
            }

            let initialize_empty_ledger = group.iter().all(|candidate| candidate.missing_position);
            let residual = allocate_account_position(
                &mut group,
                account_position_qty,
                initialize_empty_ledger,
            );
            if !assign_residual_to_position_close(&mut group, residual) {
                warn!(
                    "BatchExec position allocation deferred without close strategy: symbol={} residual_qty={:.8}",
                    symbol, residual
                );
                continue;
            }
            let corrected_total: f64 = group.iter().map(|candidate| candidate.position_qty).sum();
            if let Some(close) = group.iter_mut().find(|candidate| {
                candidate.strategy_name == BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME
            }) {
                close.position_qty += account_position_qty - corrected_total;
            }
            info!(
                "BatchExec aggregate position allocation planned: symbol={} account_position_qty={:.8} previous_allocated_qty={:.8} strategies={} close_residual_qty={:.8}",
                symbol,
                account_position_qty,
                allocated_qty,
                group.len(),
                residual
            );
            plans.extend(group);
        }

        let mut next_ledger = self
            .position_ledger
            .clone()
            .unwrap_or_else(BatchExecPositionLedger::empty);
        for strategy_name in &self.pending_ledger_removals {
            next_ledger.remove_strategy(strategy_name);
        }
        let mut represented = BTreeSet::new();
        for candidate in &candidates {
            if (settling_symbols.contains(&candidate.symbol) && !candidate.paced)
                || candidate.missing_position
            {
                continue;
            }
            if candidate.has_virtual_position {
                represented.insert((candidate.strategy_name.as_str(), candidate.symbol.as_str()));
            }
            next_ledger.set_for_venue(
                self.venue,
                &candidate.strategy_name,
                &candidate.symbol,
                candidate.position_qty,
            )?;
        }
        next_ledger.paced_fills = self
            .journal
            .borrow()
            .checkpoint_for(&represented, &next_ledger.paced_fills);
        for plan in &plans {
            next_ledger.set_for_venue(
                self.venue,
                &plan.strategy_name,
                &plan.symbol,
                plan.position_qty,
            )?;
        }

        if !plans.is_empty() {
            let strategy_ids = plans
                .iter()
                .map(|plan| plan.strategy_id)
                .collect::<BTreeSet<_>>();
            Self::suspend_position_allocations(strategy_mgr, &strategy_ids)?;
        }

        // A changed allocation is durable before any suspended strategy can submit again.
        let positions_changed = self.position_ledger.as_ref().is_none_or(|current| {
            current.positions != next_ledger.positions
                || current.paced_fills != next_ledger.paced_fills
                || current.inverse_notionals != next_ledger.inverse_notionals
        });
        if positions_changed {
            next_ledger.updated_at_us = now_ts;
            let save_result = self
                .client
                .set_json(POSITION_LEDGER_KEY, &next_ledger)
                .await;
            if let Err(err) = save_result {
                let strategy_ids = candidates
                    .iter()
                    .map(|candidate| candidate.strategy_id)
                    .collect::<BTreeSet<_>>();
                if let Err(pause_err) =
                    Self::pause_position_allocations(strategy_mgr, &strategy_ids)
                {
                    warn!(
                        "BatchExec failed to pause after position ledger save error: {pause_err:#}"
                    );
                }
                return Err(err).with_context(|| format!("save Redis key {POSITION_LEDGER_KEY}"));
            }
            self.position_ledger = Some(next_ledger);
        }
        if let Some(saved) = &self.position_ledger {
            self.journal.borrow_mut().retire(&saved.paced_fills)?;
        }

        self.pending_ledger_removals.clear();

        let applied = Self::apply_position_allocations(strategy_mgr, &plans, now_ts)?;
        // Strategies whose allocation was just applied become cross-eligible in
        // this same pass, so a freshly activated opposite target still nets
        // before its first batch can submit.
        let mut deferred = BTreeSet::new();
        let post_apply_cross_legs =
            self.net_opposite_unexecuted_targets(strategy_mgr, get_timestamp_us(), &mut deferred);
        self.paced_deferred = deferred;
        if post_apply_cross_legs > 0 {
            // A newly allocated owner can join a pooled child on the next clock.
            // Anchor the just-crossed positions and all lot cursors atomically first.
            if candidates.iter().any(|c| c.paced) {
                self.checkpoint_paced(strategy_mgr).await?;
            }
            info!(
                "BatchExec internal cross applied after allocation: legs={post_apply_cross_legs}"
            );
        }
        Ok(applied)
    }

    async fn checkpoint_paced(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
    ) -> Result<()> {
        let current = self.collect_position_candidates(strategy_mgr, get_timestamp_us());
        let mut ledger = self
            .position_ledger
            .clone()
            .context("missing paced allocation anchor")?;
        let mut represented = BTreeSet::new();
        for c in current.iter().filter(|c| c.has_virtual_position) {
            ledger.set_for_venue(self.venue, &c.strategy_name, &c.symbol, c.position_qty)?;
            represented.insert((c.strategy_name.as_str(), c.symbol.as_str()));
        }
        ledger.paced_fills = self
            .journal
            .borrow()
            .checkpoint_for(&represented, &ledger.paced_fills);
        ledger.updated_at_us = get_timestamp_us();
        self.client.set_json(POSITION_LEDGER_KEY, &ledger).await?;
        self.position_ledger = Some(ledger);
        if let Some(saved) = &self.position_ledger {
            self.journal.borrow_mut().retire(&saved.paced_fills)?;
        }
        Ok(())
    }

    async fn advance_requested_switches(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
    ) -> Result<usize> {
        if !crate::pre_trade::monitor_channel::MonitorChannel::instance()
            .exec_position_snapshot_ready_for_venue(self.venue)
        {
            return Ok(0);
        }
        let other_positions = other_family_positions(
            &mut self.client,
            strategy_mgr,
            self.venue,
            ExecFamily::BatchExec,
            switches,
        )
        .await?;
        let requested = switches
            .iter()
            .filter(|(_, switch)| {
                switch.from_family == ExecFamily::BatchExec
                    && switch.state == ExecSwitchState::Requested
            })
            .map(|(name, switch)| (name.clone(), switch.clone()))
            .collect::<Vec<_>>();
        let mut advanced = 0usize;
        for (strategy_name, mut switch) in requested {
            let mut positions = self
                .position_ledger
                .as_ref()
                .and_then(|ledger| ledger.positions.get(&strategy_name))
                .cloned()
                .unwrap_or_default();
            let strategy_ids = {
                let manager = strategy_mgr.borrow();
                manager
                    .iter_ids()
                    .copied()
                    .filter(|strategy_id| {
                        manager.get(*strategy_id).is_some_and(|strategy| {
                            strategy
                                .as_any()
                                .downcast_ref::<BatchExecStrategy>()
                                .is_some_and(|exec| {
                                    exec.exec_venue() == self.venue
                                        && exec.strategy_name() == strategy_name
                                })
                        })
                    })
                    .collect::<Vec<_>>()
            };
            let mut runtime_symbols = BTreeSet::new();
            let mut settled = !strategy_ids.is_empty()
                || positions
                    .values()
                    .all(|qty| qty.abs() <= POSITION_ALLOCATION_EPS);
            {
                let mut manager = strategy_mgr.borrow_mut();
                for strategy_id in &strategy_ids {
                    let Some(mut strategy) = manager.take(*strategy_id) else {
                        settled = false;
                        continue;
                    };
                    if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                        exec.begin_position_reallocation();
                        runtime_symbols.insert(exec.exec_symbol().to_string());
                        match exec.virtual_position_qty() {
                            Some(qty)
                                if exec.position_reconciliation_settled(get_timestamp_us()) =>
                            {
                                positions.insert(exec.exec_symbol().to_string(), qty);
                            }
                            _ => settled = false,
                        }
                    }
                    manager.insert(strategy);
                }
            }
            if positions.iter().any(|(symbol, qty)| {
                qty.abs() > POSITION_ALLOCATION_EPS && !runtime_symbols.contains(symbol)
            }) {
                settled = false;
            }
            if settled {
                let monitor = crate::pre_trade::monitor_channel::MonitorChannel::instance();
                let ledger = self
                    .position_ledger
                    .as_ref()
                    .context("BatchExec position ledger was not loaded")?;
                let own_positions = current_family_positions(
                    ledger,
                    strategy_mgr,
                    self.venue,
                    ExecFamily::BatchExec,
                    switches,
                );
                for symbol in positions.keys() {
                    let allocated = own_positions.get(symbol).copied().unwrap_or(0.0)
                        + other_positions.get(symbol).copied().unwrap_or(0.0);
                    let account = monitor.get_position_qty(symbol, self.venue);
                    if (allocated - account).abs() > POSITION_ALLOCATION_EPS {
                        warn!(
                            "BatchExec algorithm switch waits for aggregate position reconciliation: strategy_name={} symbol={} allocated_qty={:.8} account_qty={:.8}",
                            strategy_name, symbol, allocated, account
                        );
                        settled = false;
                    }
                }
            }
            if !settled {
                continue;
            }

            switch.state = ExecSwitchState::Ready;
            switch.updated_at_us = get_timestamp_us().max(switch.requested_at_us);
            switch.positions = positions;
            switch.capture_inverse_positions(self.venue)?;
            switch.validate(&strategy_name)?;
            let source_names_key = active_names_key(switch.from_family);
            let destination_names_key = active_names_key(switch.to_family);
            self.client
                .atomic_move_json_index_member(
                    &source_names_key,
                    &destination_names_key,
                    &strategy_name,
                    &switch_key(&strategy_name),
                    &serde_json::to_string(&switch)?,
                )
                .await
                .with_context(|| {
                    format!("publish ready Exec algorithm switch: strategy_name={strategy_name}")
                })?;
            {
                let mut manager = strategy_mgr.borrow_mut();
                for strategy_id in strategy_ids {
                    manager.remove(strategy_id);
                }
            }
            self.snapshots.remove(&strategy_name);
            advanced += 1;
            info!(
                "BatchExec algorithm switch ready after cancel reconciliation: strategy_name={} destination={} positions={:?}",
                strategy_name,
                switch.to_family.namespace(),
                switch.positions
            );
        }
        Ok(advanced)
    }

    async fn activate_ready_switches(
        &mut self,
        strategy_mgr: &Rc<RefCell<StrategyManager>>,
        switches: &BTreeMap<String, ExecAlgorithmSwitch>,
        active_names: &BTreeSet<String>,
    ) -> Result<usize> {
        let mut activated = 0usize;
        for (strategy_name, current) in switches {
            if current.to_family != ExecFamily::BatchExec
                || current.state != ExecSwitchState::Ready
                || !active_names.contains(strategy_name)
                || self.waiting_for_cdf.contains(strategy_name)
                || !self.snapshots.contains_key(strategy_name)
            {
                continue;
            }
            let ready = {
                let manager = strategy_mgr.borrow();
                current.positions.iter().all(|(symbol, expected)| {
                    manager.iter_ids().copied().any(|strategy_id| {
                        manager.get(strategy_id).is_some_and(|strategy| {
                            strategy
                                .as_any()
                                .downcast_ref::<BatchExecStrategy>()
                                .is_some_and(|exec| {
                                    exec.exec_venue() == self.venue
                                        && exec.strategy_name() == strategy_name
                                        && exec.exec_symbol() == symbol
                                        && exec.position_allocation_ready()
                                        && exec.virtual_position_qty().is_some_and(|qty| {
                                            (qty - expected).abs() <= POSITION_ALLOCATION_EPS
                                        })
                                })
                        })
                    })
                })
            };
            if !ready {
                continue;
            }
            let mut next = current.clone();
            next.state = ExecSwitchState::Activated;
            next.updated_at_us = get_timestamp_us().max(next.requested_at_us);
            self.client
                .set_json(&switch_key(strategy_name), &next)
                .await
                .with_context(|| {
                    format!("activate BatchExec algorithm switch: strategy_name={strategy_name}")
                })?;
            activated += 1;
            info!(
                "BatchExec algorithm switch activated: strategy_name={} source={}",
                strategy_name,
                next.from_family.namespace()
            );
        }
        Ok(activated)
    }

    pub async fn reload(&mut self, strategy_mgr: &Rc<RefCell<StrategyManager>>) -> Result<usize> {
        self.load_position_ledger().await?;
        let mut applied = 0usize;
        let switches = load_switches(&mut self.client).await?;
        if self.preserves_bnb_reserve {
            anyhow::ensure!(
                switches
                    .get(BNB_RESERVE_STRATEGY)
                    .is_none_or(|switch| switch.state == ExecSwitchState::Completed),
                "cannot switch execution family for the protected BNB reserve"
            );
        }
        self.switching_out_symbols = self.requested_switch_symbols(strategy_mgr, &switches);
        Self::begin_requested_switches(strategy_mgr, self.venue, &switches);
        let incoming_positions = self.import_ready_switches(&switches).await?;
        applied += self.cleanup_activated_switches(&switches).await?;
        let strategy_names = self
            .client
            .get_json::<Vec<String>>(STRATEGY_NAMES_KEY)
            .await
            .with_context(|| format!("load Redis key {STRATEGY_NAMES_KEY}"))?
            .unwrap_or_default();
        let removed_strategy_names = self
            .client
            .get_json::<Vec<String>>(REMOVED_STRATEGY_NAMES_KEY)
            .await
            .with_context(|| format!("load Redis key {REMOVED_STRATEGY_NAMES_KEY}"))?
            .unwrap_or_default();
        let mut removal_requests = BTreeSet::new();
        for name in removed_strategy_names {
            validate_config_strategy_name(&name)?;
            if !removal_requests.insert(name.clone()) {
                anyhow::bail!("duplicate strategy_name in {REMOVED_STRATEGY_NAMES_KEY}: {name}");
            }
        }
        if self.preserves_bnb_reserve && removal_requests.remove(BNB_RESERVE_STRATEGY) {
            warn!("BatchExec ignored removal request for the protected BNB reserve");
        }
        let mut active_names = BTreeSet::new();
        for name in strategy_names {
            validate_config_strategy_name(&name)?;
            if !active_names.insert(name.clone()) {
                anyhow::bail!("duplicate strategy_name in {STRATEGY_NAMES_KEY}: {name}");
            }
        }
        for strategy_name in active_names
            .intersection(&removal_requests)
            .cloned()
            .collect::<Vec<_>>()
        {
            warn!(
                "BatchExec explicit removal overrides active index: strategy_name={}",
                strategy_name
            );
            active_names.remove(&strategy_name);
        }

        let mut loaded = Vec::new();
        let mut bnb_reserve_has_target = false;
        for strategy_name in active_names.iter().cloned() {
            let key = Self::redis_key(&strategy_name);
            let payload = self
                .client
                .get_json::<BatchExecRedisValue>(&key)
                .await
                .with_context(|| format!("load Redis key {key}"))?;
            let payload = match payload {
                Some(payload) => payload
                    .into_runtime(self.venue)
                    .with_context(|| format!("invalid Exec target market key={key}"))?,
                None => {
                    warn!("BatchExec Redis key missing: {}", key);
                    if self.preserves_bnb_reserve && strategy_name == BNB_RESERVE_STRATEGY {
                        continue;
                    }
                    self.snapshots
                        .get(&strategy_name)
                        .cloned()
                        .ok_or_else(|| anyhow::anyhow!("indexed BatchExec config missing: {key}"))?
                }
            };
            payload
                .validate()
                .with_context(|| format!("invalid BatchExec config key={key}"))?;
            if payload.config.algorithm == crate::strategy::pov::ExecAlgorithm::Grid
                || payload
                    .symbol_overrides
                    .values()
                    .any(|value| value.algorithm == Some(crate::strategy::pov::ExecAlgorithm::Grid))
            {
                let exchange = runtime_common::exchange::Exchange::from_str(
                    self.venue.trade_engine_exchange(),
                )
                .context("invalid grid exchange")?;
                crate::strategy::grid_exec::validate_grid_account(
                    self.venue,
                    runtime_common::execution_backend::ExecBackend::for_exchange(exchange)?,
                    self.binance_account_mode,
                )
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("unsupported grid account key={key}"))?;
            }
            let mut normalized_targets = payload
                .normalized_targets()
                .with_context(|| format!("invalid BatchExec targets key={key}"))?;
            let explicit_bnb_target = normalized_targets.get(BNB_RESERVE_SYMBOL).copied();
            if let Some(positions) = self
                .position_ledger
                .as_ref()
                .and_then(|ledger| ledger.positions.get(&strategy_name))
            {
                for symbol in positions.keys() {
                    normalized_targets
                        .entry(symbol.clone())
                        .or_insert(BatchExecTarget::ZERO);
                }
            }
            if let Some(positions) = incoming_positions.get(&strategy_name) {
                for symbol in positions.keys() {
                    normalized_targets
                        .entry(symbol.clone())
                        .or_insert(BatchExecTarget::ZERO);
                }
            }
            if self.preserves_bnb_reserve {
                if strategy_name == BNB_RESERVE_STRATEGY {
                    bnb_reserve_has_target = explicit_bnb_target.is_some_and(valid_reserve_target);
                    if explicit_bnb_target.is_some() && !bnb_reserve_has_target {
                        warn!("BatchExec ignored invalid target for the protected BNB reserve");
                    }
                }
                if strategy_name != BNB_RESERVE_STRATEGY || !bnb_reserve_has_target {
                    normalized_targets.remove(BNB_RESERVE_SYMBOL);
                }
            }
            let normalized_symbol_overrides = payload
                .normalized_symbol_overrides()
                .with_context(|| format!("invalid BatchExec symbol overrides key={key}"))?;
            for symbol in normalized_targets
                .keys()
                .chain(normalized_symbol_overrides.keys())
            {
                runtime_common::exec_market::validate_symbol(self.venue, symbol)
                    .with_context(|| format!("invalid BatchExec market key={key}"))?;
            }
            loaded.push(LoadedConfig {
                name: strategy_name,
                key,
                payload,
                targets: normalized_targets,
                overrides: normalized_symbol_overrides,
            });
        }

        let mut waiting = BTreeSet::new();
        defer_unsubscribed_paced(&mut loaded, &mut waiting, || {
            exec_paced_cdf::subscribed(self.venue)
        });
        let required_leverage_symbols = loaded
            .iter()
            .flat_map(|row| row.targets.iter())
            .filter(|(_, target)| target.qty.abs() > POSITION_ALLOCATION_EPS)
            .map(|(symbol, _)| symbol.clone())
            .collect::<BTreeSet<_>>();
        let leverage_retry_symbols = self.leverage_blocked_symbols.clone();
        self.leverage_blocked_symbols = self
            .initialize_target_leverages(&required_leverage_symbols)
            .await;

        self.queue_removed_strategies(strategy_mgr, &removal_requests)
            .await?;

        // Leverage and removal I/O can yield. Do not install a new config against a
        // disconnected writer, or admit rows skipped by the leverage preflight.
        defer_unsubscribed_paced(&mut loaded, &mut waiting, || {
            exec_paced_cdf::subscribed(self.venue)
        });
        for name in waiting.difference(&self.waiting_for_cdf) {
            warn!("BatchExec config deferred: key={} venue={} paced_twap requires an active paced_cdf_pbs subscription",
                Self::redis_key(name), self.venue.data_pub_slug());
        }
        for name in self.waiting_for_cdf.difference(&waiting) {
            info!(
                "BatchExec config no longer deferred for paced_cdf_pbs: key={} venue={}",
                Self::redis_key(name),
                self.venue.data_pub_slug()
            );
        }
        let previously_deferred = std::mem::replace(&mut self.waiting_for_cdf, waiting);
        if self.preserves_bnb_reserve && self.waiting_for_cdf.contains(BNB_RESERVE_STRATEGY) {
            bnb_reserve_has_target = self
                .snapshots
                .get(BNB_RESERVE_STRATEGY)
                .map(BatchExecRedisValue::normalized_targets)
                .transpose()?
                .and_then(|targets| targets.get(BNB_RESERVE_SYMBOL).copied())
                .is_some_and(valid_reserve_target);
        }
        if self.preserves_bnb_reserve && !bnb_reserve_has_target {
            let mut manager = strategy_mgr.borrow_mut();
            if let Some(strategy_id) = manager.find_batch_exec_strategy_id_for_normalized_symbol(
                BNB_RESERVE_STRATEGY,
                BNB_RESERVE_SYMBOL,
                self.venue,
            ) {
                if let Some(mut strategy) = manager.take(strategy_id) {
                    if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                        exec.begin_position_reallocation();
                    }
                    manager.insert(strategy);
                }
            }
        }

        self.cohorts
            .refresh(&loaded, &self.snapshots, get_timestamp_us());
        for LoadedConfig {
            name: strategy_name,
            key,
            payload,
            targets,
            overrides: symbol_overrides,
        } in loaded
        {
            if self.pending_removals.contains(&strategy_name) {
                continue;
            }
            let previous = self.snapshots.get(&strategy_name);
            let config_changed = previous.is_none_or(|old| {
                old.config != payload.config || old.symbol_overrides != payload.symbol_overrides
            });
            let previous_targets = previous
                .map(BatchExecRedisValue::normalized_targets)
                .transpose()?
                .unwrap_or_default();
            let mut symbols = BTreeSet::new();
            symbols.extend(targets.keys().cloned());
            symbols.extend(previous_targets.keys().cloned());
            if self.preserves_bnb_reserve
                && (strategy_name != BNB_RESERVE_STRATEGY || !bnb_reserve_has_target)
            {
                symbols.remove(BNB_RESERVE_SYMBOL);
            }

            for symbol in symbols {
                self.close_configs
                    .entry(symbol.clone())
                    .or_insert_with(|| payload.config.clone());
                let target = targets
                    .get(&symbol)
                    .copied()
                    .unwrap_or(BatchExecTarget::ZERO);
                let old_target = previous_targets.get(&symbol).copied();
                if old_target.is_none()
                    && symbol_overrides
                        .get(&symbol)
                        .and_then(|o| o.algorithm)
                        .unwrap_or(payload.config.algorithm)
                        != ExecAlgorithm::PacedTwap
                    && target.qty.abs() > POSITION_ALLOCATION_EPS
                    && self
                        .position_ledger
                        .as_ref()
                        .and_then(|ledger| {
                            ledger.get_for_venue(self.venue, &strategy_name, &symbol)
                        })
                        .is_none()
                {
                    let until = get_timestamp_us().saturating_add(NEW_TARGET_SETTLE_US);
                    self.new_target_settle_until_us
                        .insert(symbol.clone(), until);
                    info!(
                        "BatchExec waiting for initial target set: symbol={} strategy_name={} settle_ms={}",
                        symbol,
                        strategy_name,
                        NEW_TARGET_SETTLE_US / 1_000
                    );
                }
                let target_changed =
                    old_target != Some(target) || leverage_retry_symbols.contains(&symbol);
                let effective_config = symbol_overrides
                    .get(&symbol)
                    .map(|override_config| override_config.apply_to(&payload.config))
                    .unwrap_or_else(|| payload.config.clone());

                if target.qty.abs() > POSITION_ALLOCATION_EPS
                    && self.leverage_blocked_symbols.contains(&symbol)
                {
                    continue;
                }

                // Evaluate before the new duration replaces the installed one.
                let paced_restart = {
                    let mut mgr = strategy_mgr.borrow_mut();
                    mgr.find_batch_exec_strategy_id_for_normalized_symbol(
                        &strategy_name,
                        &symbol,
                        self.venue,
                    )
                    .and_then(|id| mgr.batch_mut(id))
                    .is_some_and(|exec| exec.paced_clock_restarts(&effective_config))
                };
                let strategy_id = strategy_mgr
                    .borrow_mut()
                    .ensure_batch_exec_strategy_for_normalized_symbol(
                        &strategy_name,
                        &symbol,
                        self.venue,
                        effective_config,
                    );
                let strategy = { strategy_mgr.borrow_mut().take(strategy_id) };
                if let Some(mut strategy) = strategy {
                    if let Some(exec) = strategy.as_any_mut().downcast_mut::<BatchExecStrategy>() {
                        exec.set_source_updated_at_us(payload.updated_at_us.unwrap_or(0));
                        // A leverage-blocked target may be in the old Redis snapshot but
                        // never have reached the strategy before its subscription went down.
                        // An omitted symbol's implicit zero is not a new
                        // generation on every settlement/notification reload.
                        let same_implicit_zero = exec.is_paced()
                            && old_target.is_none()
                            && target == BatchExecTarget::ZERO
                            && exec.current_target() == Some(target);
                        if (target_changed && !same_implicit_zero)
                            || paced_restart
                            || (previously_deferred.contains(&strategy_name)
                                && exec.current_target() != Some(target))
                        {
                            exec.update_target(target, get_timestamp_us(), key.as_bytes().to_vec());
                            applied += 1;
                        }
                        let switching_out = switches.get(&strategy_name).is_some_and(|switch| {
                            switch.from_family == ExecFamily::BatchExec
                                && switch.state == ExecSwitchState::Requested
                        });
                        if switching_out {
                            if exec.virtual_position_qty().is_none() {
                                if let Some(position_qty) =
                                    self.position_ledger.as_ref().and_then(|ledger| {
                                        ledger.get_for_venue(self.venue, &strategy_name, &symbol)
                                    })
                                {
                                    exec.apply_position_allocation(
                                        position_qty,
                                        get_timestamp_us(),
                                    )
                                    .map_err(anyhow::Error::msg)?;
                                }
                            }
                            exec.begin_position_reallocation();
                        }
                    }
                    strategy_mgr.borrow_mut().insert(strategy);
                }
            }

            if config_changed || previous_targets != targets {
                log::log!(
                    if config_changed { log::Level::Info } else { log::Level::Debug },
                    "BatchExec Redis applied: strategy_name={} config_changed={} targets={} symbol_overrides={}",
                    strategy_name,
                    config_changed,
                    payload.targets.len(),
                    payload.symbol_overrides.len()
                );
            }
            self.snapshots.insert(strategy_name, payload);
        }

        self.paced_gates(strategy_mgr, true);
        self.switching_out_symbols = self.requested_switch_symbols(strategy_mgr, &switches);

        let mut ledger_exemptions = removal_requests.clone();
        if self.preserves_bnb_reserve {
            ledger_exemptions.insert(BNB_RESERVE_STRATEGY.to_string());
        }
        ledger_exemptions.extend(
            switches
                .iter()
                .filter(|(_, switch)| switch.from_family == ExecFamily::BatchExec)
                .map(|(name, _)| name.clone()),
        );
        let unmanaged_ledger_names =
            self.unmanaged_nonzero_ledger_names(strategy_mgr, &active_names, &ledger_exemptions);
        if !unmanaged_ledger_names.is_empty() {
            anyhow::bail!(
                "BatchExec position ledger contains non-zero strategies without an explicit removal request: {}; use DELETE /api/strategy?name=<strategy_name>",
                unmanaged_ledger_names
                    .into_iter()
                    .collect::<Vec<_>>()
                    .join(",")
            );
        }

        if !self.pending_removals.is_empty() {
            Self::begin_removal_reallocation(strategy_mgr, self.venue);
            let now_ts = get_timestamp_us();
            if crate::pre_trade::monitor_channel::MonitorChannel::instance()
                .exec_position_snapshot_ready_for_venue(self.venue)
                && Self::all_batch_exec_reconciliation_settled(strategy_mgr, self.venue, now_ts)
            {
                // Removal transfers the residual to the system owner. Never
                // discard a frozen leg before its terminal cursor is durable.
                if self.journal.borrow().pending() {
                    self.checkpoint_paced(strategy_mgr).await?;
                    anyhow::ensure!(
                        !self.journal.borrow().pending(),
                        "unsettled paced ownership blocks strategy removal"
                    );
                }
                let close_symbols = self.pending_removal_symbols(strategy_mgr);
                // Materialize the receiving owner before retiring the old ledger owner.
                applied += self.ensure_position_close_strategies(strategy_mgr, &close_symbols);
                if close_symbols.iter().all(|symbol| {
                    if self.preserves_bnb_reserve && symbol == BNB_RESERVE_SYMBOL {
                        return true;
                    }
                    strategy_mgr
                        .borrow()
                        .find_batch_exec_strategy_id_for_normalized_symbol(
                            BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
                            symbol,
                            self.venue,
                        )
                        .is_some()
                }) {
                    applied += self.remove_pending_strategies(strategy_mgr);
                }
            }
            if !self.pending_removals.is_empty() {
                return Ok(applied);
            }
        }

        let persisted_close_symbols = self.persisted_position_close_symbols();
        applied += self.ensure_position_close_strategies(strategy_mgr, &persisted_close_symbols);

        applied += self
            .reconcile_position_allocations(strategy_mgr, &switches, bnb_reserve_has_target)
            .await?;
        self.paced_gates(strategy_mgr, false);
        applied += self
            .advance_requested_switches(strategy_mgr, &switches)
            .await?;
        applied += self
            .activate_ready_switches(strategy_mgr, &switches, &active_names)
            .await?;
        Ok(applied)
    }

    pub fn spawn(
        mut self,
        strategy_mgr: Rc<RefCell<StrategyManager>>,
        interval: Duration,
        position_lock: Rc<tokio::sync::Mutex<()>>,
    ) {
        let mut notify =
            crate::pre_trade::batch_exec_reload_notify::BatchExecReloadNotify::try_open();
        tokio::task::spawn_local(async move {
            let mut timer = tokio::time::interval(interval);
            let terminal = self.journal.borrow().terminal.clone();
            timer.tick().await;
            loop {
                if self
                    .next_settlement()
                    .is_some_and(|until| get_timestamp_us() >= until)
                {
                    let _guard = position_lock.lock().await;
                    if let Err(err) = self.reload(&strategy_mgr).await {
                        warn!("BatchExec Redis reload failed after target settlement: {err:#}");
                        drop(_guard);
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    } else {
                        crate::pre_trade::exec_position_ledger::cross_family_unexecuted_targets(
                            &strategy_mgr,
                            self.venue,
                        );
                    }
                    continue;
                }
                if let Some(wakeup) = notify.as_ref().and_then(|channel| channel.drain()) {
                    debug!(
                        "BatchExec reload notify received: strategy_name={} updated_at_us={}",
                        wakeup.strategy_name, wakeup.updated_at_us
                    );
                    let _guard = position_lock.lock().await;
                    if let Err(err) = self.reload(&strategy_mgr).await {
                        warn!("BatchExec Redis reload failed after notify: {err:#}");
                    } else {
                        crate::pre_trade::exec_position_ledger::cross_family_unexecuted_targets(
                            &strategy_mgr,
                            self.venue,
                        );
                    }
                    continue;
                }
                if notify.is_some() {
                    tokio::select! {
                        _ = timer.tick() => {
                            let _guard = position_lock.lock().await;
                            if let Err(err) = self.reload(&strategy_mgr).await {
                                warn!("BatchExec Redis reload failed: {err:#}");
                            } else {
                                crate::pre_trade::exec_position_ledger::cross_family_unexecuted_targets(
                                    &strategy_mgr,
                                    self.venue,
                                );
                            }
                        }
                        _ = terminal.notified(), if !self.paced_deferred.is_empty()=> {self.paced_retry_at=Some(0);}
                        _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                    }
                } else {
                    if let Some(until) = self.next_settlement() {
                        let wait_us = until.saturating_sub(get_timestamp_us()).max(1) as u64;
                        tokio::select! {
                            _ = timer.tick() => {}
                            _ = terminal.notified(), if !self.paced_deferred.is_empty()=> {}
                            _ = tokio::time::sleep(Duration::from_micros(wait_us)) => {}
                        }
                    } else {
                        timer.tick().await;
                    }
                    let _guard = position_lock.lock().await;
                    if let Err(err) = self.reload(&strategy_mgr).await {
                        warn!("BatchExec Redis reload failed: {err:#}");
                    } else {
                        crate::pre_trade::exec_position_ledger::cross_family_unexecuted_targets(
                            &strategy_mgr,
                            self.venue,
                        );
                    }
                    notify =
                        crate::pre_trade::batch_exec_reload_notify::BatchExecReloadNotify::try_open(
                        );
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_redis_documents_defer_paced_default_and_overrides_until_admission() {
        let rows = || {
            [
                ("mixed", "batch", true),
                ("plain", "batch", false),
                ("paced", "paced_twap", false),
            ]
            .into_iter()
            .map(|(name, algorithm, override_paced)| {
                let mut json = serde_json::to_value(BatchExecConfig::default()).unwrap();
                json["algorithm"] = algorithm.into();
                json["targets"] = serde_json::json!({"BTCUSDT": 1.0, "ETHUSDT": 2.0});
                if override_paced {
                    json["symbol_overrides"] =
                        serde_json::json!({"BTCUSDT": {"algorithm": "paced_twap"}});
                }
                let payload = serde_json::from_value::<BatchExecRedisValue>(json)
                    .unwrap()
                    .into_runtime(TradingVenue::BinanceFutures)
                    .unwrap();
                LoadedConfig {
                    name: name.into(),
                    key: BatchExecConfigReloader::redis_key(name),
                    targets: payload.normalized_targets().unwrap(),
                    overrides: payload.normalized_symbol_overrides().unwrap(),
                    payload,
                }
            })
            .collect::<Vec<_>>()
        };
        let mut waiting = BTreeSet::new();
        let mut cold = rows();
        defer_unsubscribed_paced(&mut cold, &mut waiting, || false);
        assert_eq!(
            cold.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            ["plain"]
        );
        assert_eq!(
            waiting,
            BTreeSet::from(["mixed".to_string(), "paced".to_string()])
        );
        defer_unsubscribed_paced(&mut cold, &mut waiting, || panic!("no paced document left"));
        // Fresh reload accepts the latest document. Loss during preflight still blocks commit.
        let mut retry = rows();
        waiting.clear();
        defer_unsubscribed_paced(&mut retry, &mut waiting, || true);
        assert_eq!(retry.len(), 3);
        assert!(waiting.is_empty());
        defer_unsubscribed_paced(&mut retry, &mut waiting, || false);
        assert_eq!(retry.len(), 1);
    }

    #[test]
    fn deferred_cold_owner_keeps_its_signed_balance_out_of_other_strategies_allocations() {
        let venue = TradingVenue::BinanceFutures;
        let mut ledger = ExecPositionLedger::empty();
        ledger.set("waiting", "BTCUSDT", -2.0);
        ledger.set("running", "BTCUSDT", 5.0);
        ledger.set(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME, "BTCUSDT", 0.5);
        let other_family = BTreeMap::from([("BTCUSDT".to_string(), 1.0)]);
        let waiting = BTreeSet::from(["waiting".into()]);
        let mut manager = StrategyManager::new();
        let mut reserved = other_family.clone();
        reserve_unrepresented_positions(&mut reserved, &ledger, venue, &manager, &waiting);
        assert_eq!(family_account_qty(4.5, &reserved, "BTCUSDT"), 5.0);
        manager.ensure_batch_exec_strategy("waiting", "BTCUSDT", venue, BatchExecConfig::default());
        let mut reserved = other_family;
        reserve_unrepresented_positions(&mut reserved, &ledger, venue, &manager, &waiting);
        assert_eq!(family_account_qty(4.5, &reserved, "BTCUSDT"), 3.0);
        ledger.set(BNB_RESERVE_STRATEGY, BNB_RESERVE_SYMBOL, -2.0);
        ledger.set(
            BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
            BNB_RESERVE_SYMBOL,
            0.0001,
        );
        reserve_unrepresented_positions(&mut reserved, &ledger, venue, &manager, &waiting);
        assert!(!reserved.contains_key(BNB_RESERVE_SYMBOL));
    }

    #[test]
    fn failed_leverage_activation_retries_at_most_once_per_minute_per_symbol() {
        let mut schedule = BTreeMap::new();
        let now = std::time::Instant::now();
        assert!(reserve_leverage_attempt(&mut schedule, "BNBUSDC", now));
        for seconds in 0..60 {
            assert!(!reserve_leverage_attempt(
                &mut schedule,
                "BNBUSDC",
                now + Duration::from_secs(seconds)
            ));
        }
        assert!(reserve_leverage_attempt(&mut schedule, "BTCUSDT", now));
        assert!(reserve_leverage_attempt(
            &mut schedule,
            "BNBUSDC",
            now + Duration::from_secs(60)
        ));
        assert!(!reserve_leverage_attempt(
            &mut schedule,
            "BNBUSDC",
            now + Duration::from_secs(61)
        ));
    }

    fn allocation_candidate(
        strategy_id: i32,
        strategy_name: &str,
        target_qty: f64,
        position_qty: f64,
        missing_position: bool,
    ) -> PositionAllocationCandidate {
        PositionAllocationCandidate {
            strategy_id,
            strategy_name: strategy_name.to_string(),
            symbol: "BTCUSDT".to_string(),
            has_target: true,
            target_qty,
            position_qty,
            missing_position,
            has_virtual_position: !missing_position,
            allocation_ready: !missing_position,
            paced: false,
            reserved: 0.,
            execution_in_flight: false,
            reconciliation_settled: true,
            reconciliation_ready: !missing_position,
        }
    }

    #[test]
    fn repairs_split_close_lot_only_when_factual_account_total_matches() {
        let mut group = vec![
            allocation_candidate(1, "factor", 0.0, -0.09999997615814205, false),
            allocation_candidate(
                2,
                BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
                0.0,
                -2.5331974073949937e-8,
                false,
            ),
        ];
        assert!(recover_lot_allocations(&mut group, -0.1, 0.1));
        assert_eq!(group[0].position_qty, -0.1);
        assert_eq!(group[1].position_qty, 0.0);
        assert!(!recover_lot_allocations(&mut group, -0.1, 0.1));
        group[0].position_qty = -0.09999997615814205;
        let original = group.clone();
        assert!(!recover_lot_allocations(&mut group, -0.2, 0.1));
        assert_eq!(group[0].position_qty, original[0].position_qty);
        // Opposing, genuinely fractional virtual legs cannot be rounded away.
        let mut crossed = vec![
            allocation_candidate(1, "long", 0.5, 0.58418458, false),
            allocation_candidate(2, "short", -0.5, -0.68418458, false),
        ];
        assert!(!recover_lot_allocations(&mut crossed, -0.1, 0.1));
        assert_eq!(crossed[0].position_qty, 0.58418458);
        assert_eq!(crossed[1].position_qty, -0.68418458);
    }

    #[test]
    fn cash_targets_materialize_without_merging_with_perpetuals() {
        let value = BatchExecRedisValue {
            config: Default::default(),
            targets: serde_json::from_value(
                serde_json::json!({"BTC":{"qty":1.0,"signal":1},"ETH":{"qty":"clear"}}),
            )
            .unwrap(),
            symbol_overrides: BTreeMap::new(),
            updated_at_us: Some(1),
        };
        let runtime = value
            .clone()
            .into_runtime(TradingVenue::BinanceMargin)
            .unwrap();
        assert_eq!(runtime.targets["BTCUSDT"].qty, 1.0);
        assert_eq!(runtime.targets["BTCUSDT"].signal, 1);
        assert!(runtime.targets["ETHUSDT"].clear);
        assert_eq!(runtime.updated_at_us, Some(1));
        let mut duplicate = value.clone();
        duplicate
            .targets
            .insert("btc".into(), duplicate.targets["BTC"]);
        assert!(duplicate.into_runtime(TradingVenue::BinanceMargin).is_err());
        let mut quoted = value;
        quoted
            .targets
            .insert("BTCUSDT".into(), quoted.targets["BTC"]);
        assert!(quoted.into_runtime(TradingVenue::BinanceMargin).is_err());
    }

    #[test]
    fn redis_value_contains_config_and_targets() {
        let value: BatchExecRedisValue = serde_json::from_str(
            r#"{
                "single_order_usdt": 100.0,
                "orders_per_batch": 3,
                "maker_price_anchor": "own_best",
                "tick_spacing": 2,
                "batch_interval_ms": 500,
                "maker_timeout_ms": 1000,
                "max_maker_requotes": 2,
                "target_tolerance_usdt": 10.0,
                "targets": {"BTCUSDT": 0.02}
            }"#,
        )
        .unwrap();
        value.validate().unwrap();
        assert_eq!(
            value.targets.get("BTCUSDT"),
            Some(&BatchExecTarget {
                clear: false,
                qty: 0.02,
                signal: 0
            })
        );
        assert_eq!(value.config.orders_per_batch, 3);
        assert_eq!(value.config.max_batch, 20);
        assert_eq!(value.updated_at_us, None);
    }

    #[test]
    fn perpetual_targets_keep_quote_suffixes_and_reject_delivery() {
        let mut value = BatchExecRedisValue {
            config: BatchExecConfig::default(),
            targets: serde_json::from_value(
                serde_json::json!({"BTCUSD": 0.01, "BTCUSDC": 0.02, "BTCUSDT": 0.03}),
            )
            .unwrap(),
            symbol_overrides: BTreeMap::new(),
            updated_at_us: None,
        };
        value.validate().unwrap();
        assert_eq!(value.normalized_targets().unwrap()["BTCUSD"].qty, 0.01);
        value.targets.insert(
            "BTCUSD_261225".into(),
            BatchExecTarget {
                clear: false,
                qty: 0.01,
                signal: 0,
            },
        );
        assert!(value.validate().is_err());
    }

    #[test]
    fn redis_value_accepts_target_objects_and_omitted_signal() {
        let value: BatchExecRedisValue = serde_json::from_str(
            r#"{
                "single_order_usdt": 100.0,
                "orders_per_batch": 3,
                "maker_price_anchor": "own_best",
                "tick_spacing": 2,
                "batch_interval_ms": 500,
                "maker_timeout_ms": 1000,
                "max_maker_requotes": 2,
                "target_tolerance_usdt": 10.0,
                "targets": {
                    "BTCUSDT": {"qty": 0.03, "signal": -1},
                    "ETHUSDT": {"qty": -0.5}
                }
            }"#,
        )
        .unwrap();
        value.validate().unwrap();
        assert_eq!(
            value.targets.get("BTCUSDT"),
            Some(&BatchExecTarget {
                clear: false,
                qty: 0.03,
                signal: -1
            })
        );
        assert_eq!(
            value.targets.get("ETHUSDT"),
            Some(&BatchExecTarget {
                clear: false,
                qty: -0.5,
                signal: 0
            })
        );
    }

    #[test]
    fn redis_value_rejects_unknown_target_signal() {
        let err = serde_json::from_str::<BatchExecRedisValue>(
            r#"{
                "single_order_usdt": 100.0,
                "orders_per_batch": 3,
                "maker_price_anchor": "own_best",
                "tick_spacing": 2,
                "batch_interval_ms": 500,
                "maker_timeout_ms": 1000,
                "max_maker_requotes": 2,
                "target_tolerance_usdt": 10.0,
                "targets": {"BTCUSDT": {"qty": 0.03, "signal": 3}}
            }"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("signal must be one of"));
    }

    #[test]
    fn redis_value_accepts_and_validates_source_update_time() {
        let mut value: BatchExecRedisValue = serde_json::from_str(
            r#"{
                "single_order_usdt": 100.0,
                "orders_per_batch": 3,
                "maker_price_anchor": "own_best",
                "tick_spacing": 2,
                "batch_interval_ms": 500,
                "maker_timeout_ms": 1000,
                "max_maker_requotes": 2,
                "target_tolerance_usdt": 10.0,
                "targets": {"BTCUSDT": 0.02},
                "updated_at_us": 1700000000000001
            }"#,
        )
        .unwrap();
        value.validate().unwrap();
        assert_eq!(value.updated_at_us, Some(1_700_000_000_000_001));

        value.updated_at_us = Some(0);
        assert!(value.validate().is_err());
    }

    #[test]
    fn fresh_opposing_strategies_allocate_account_position_by_direction() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_long", 1.0, 0.0, true),
            allocation_candidate(2, "cta_short", -0.4, 0.0, true),
        ];

        allocate_account_position(&mut candidates, 0.6, false);

        assert!((candidates[0].position_qty - 0.6).abs() < POSITION_ALLOCATION_EPS);
        assert!(candidates[1].position_qty.abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn restart_difference_is_assigned_to_matching_target_gap() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_long", 1.0, 0.7, false),
            allocation_candidate(2, "cta_short", -0.4, -0.4, false),
        ];

        allocate_account_position(&mut candidates, 0.6, false);

        assert!((candidates[0].position_qty - 1.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty + 0.4).abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn persisted_opposing_allocations_survive_zero_net_restart() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_long", 1.0, 1.0, false),
            allocation_candidate(2, "cta_short", -1.0, -1.0, false),
        ];

        allocate_account_position(&mut candidates, 0.0, false);

        assert!((candidates[0].position_qty - 1.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty + 1.0).abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn untradable_symbol_clears_offsetting_allocations_when_exchange_position_is_zero() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_long", 0.0, 43_407.0, false),
            allocation_candidate(
                2,
                BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
                0.0,
                -43_407.0,
                false,
            ),
        ];

        reconcile_untradable_position(&mut candidates, 0.0);

        assert!(candidates
            .iter()
            .all(|candidate| candidate.position_qty.abs() < POSITION_ALLOCATION_EPS));
    }

    #[test]
    fn untradable_symbol_preserves_remaining_exchange_position_proportionally() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_a", 2.0, 2.0, false),
            allocation_candidate(2, "cta_b", 1.0, 1.0, false),
            allocation_candidate(3, BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME, 0.0, -1.0, false),
        ];

        reconcile_untradable_position(&mut candidates, 1.5);

        assert!((candidates[0].position_qty - 1.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty - 0.5).abs() < POSITION_ALLOCATION_EPS);
        assert!(candidates[2].position_qty.abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn untradable_symbol_preserves_nonzero_account_position_with_only_close_strategy() {
        let mut candidates = vec![allocation_candidate(
            1,
            BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME,
            0.0,
            2.0,
            false,
        )];

        reconcile_untradable_position(&mut candidates, 1.25);

        assert!((candidates[0].position_qty - 1.25).abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn same_direction_allocation_is_proportional_to_target_gap() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_a", 1.0, 0.0, true),
            allocation_candidate(2, "cta_b", 3.0, 0.0, true),
        ];

        allocate_account_position(&mut candidates, 2.0, false);

        assert!((candidates[0].position_qty - 0.5).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty - 1.5).abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn sequential_new_target_pauses_existing_execution_until_reallocation() {
        let mut existing = allocation_candidate(1, "cta_first", 0.6, 1.0, false);
        existing.execution_in_flight = true;
        existing.reconciliation_settled = false;
        let incoming = allocation_candidate(2, "cta_second", 0.7, 0.0, true);
        let groups = BTreeMap::from([("BTCUSDT".to_string(), vec![existing, incoming])]);

        assert_eq!(
            allocations_to_pause_for_new_targets(&groups, &BTreeSet::new()),
            BTreeSet::from([1])
        );
        assert_eq!(
            allocations_to_pause_for_new_targets(&groups, &BTreeSet::from(["BTCUSDT".to_string()])),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn sequential_position_allocation_and_cross_leave_only_account_net_gap() {
        let mut group = vec![
            allocation_candidate(1, "cta_first", 0.576, 0.99, false),
            allocation_candidate(2, "cta_second", 0.692, 0.0, true),
        ];
        let account_qty = 0.962;
        let residual = allocate_account_position(&mut group, account_qty, false);
        assert!(residual.abs() < POSITION_ALLOCATION_EPS);
        assert!(
            (group
                .iter()
                .map(|candidate| candidate.position_qty)
                .sum::<f64>()
                - account_qty)
                .abs()
                < POSITION_ALLOCATION_EPS
        );
        group[1].allocation_ready = true;
        group[1].has_virtual_position = true;

        let legs = plan_internal_cross_legs(&group);
        assert_eq!(legs.len(), 2);
        assert!(legs.iter().map(|(_, qty)| qty).sum::<f64>().abs() < POSITION_ALLOCATION_EPS);
        for (strategy_id, signed_qty) in legs {
            group
                .iter_mut()
                .find(|candidate| candidate.strategy_id == strategy_id)
                .unwrap()
                .position_qty += signed_qty;
        }

        let remaining = group
            .iter()
            .map(|candidate| candidate.target_qty - candidate.position_qty)
            .collect::<Vec<_>>();
        assert!(remaining.iter().all(|gap| *gap >= -POSITION_ALLOCATION_EPS));
        assert!(
            (remaining.iter().sum::<f64>() - (0.576 + 0.692 - account_qty)).abs()
                < POSITION_ALLOCATION_EPS
        );
        assert!(
            (group
                .iter()
                .map(|candidate| candidate.position_qty)
                .sum::<f64>()
                - account_qty)
                .abs()
                < POSITION_ALLOCATION_EPS
        );
    }

    #[test]
    fn fresh_ledger_allocates_excess_by_same_direction_target_weight() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_a", -1.0, 0.0, true),
            allocation_candidate(2, "cta_b", -3.0, 0.0, true),
            allocation_candidate(3, "cta_long", 2.0, 0.0, true),
        ];

        let residual = allocate_account_position(&mut candidates, -8.0, true);

        assert!(residual.abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[0].position_qty + 2.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty + 6.0).abs() < POSITION_ALLOCATION_EPS);
        assert!(candidates[2].position_qty.abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn fresh_ledger_assigns_opposite_position_to_its_only_active_strategy() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_reverse", -1.0, 0.0, true),
            allocation_candidate(2, BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME, 0.0, 0.0, true),
        ];

        let residual = allocate_account_position(&mut candidates, 2.0, true);

        assert!(residual.abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[0].position_qty - 2.0).abs() < POSITION_ALLOCATION_EPS);
        assert!(candidates[1].position_qty.abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn fresh_ledger_returns_position_without_active_target_for_system_close() {
        let mut candidates = vec![allocation_candidate(1, "cta_stopped", 0.0, 0.0, true)];

        let residual = allocate_account_position(&mut candidates, 2.0, true);

        assert!((residual - 2.0).abs() < POSITION_ALLOCATION_EPS);
        assert!(candidates[0].position_qty.abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn unmatched_position_is_returned_for_system_close() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_a", -1.0, 0.0, true),
            allocation_candidate(2, "cta_b", -2.0, 0.0, true),
        ];

        let residual = allocate_account_position(&mut candidates, -5.0, false);

        assert!((candidates[0].position_qty + 1.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty + 2.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((residual + 2.0).abs() < POSITION_ALLOCATION_EPS);
    }

    #[test]
    fn system_close_receives_only_unmatched_residual() {
        let mut candidates = vec![
            allocation_candidate(1, "cta_a", -1.0, 0.0, true),
            allocation_candidate(2, BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME, 0.0, 0.0, true),
        ];

        let residual = allocate_account_position(&mut candidates, -3.0, false);
        assert!(assign_residual_to_position_close(&mut candidates, residual));

        assert!((candidates[0].position_qty + 1.0).abs() < POSITION_ALLOCATION_EPS);
        assert!((candidates[1].position_qty + 2.0).abs() < POSITION_ALLOCATION_EPS);
        assert!(
            (candidates
                .iter()
                .map(|candidate| candidate.position_qty)
                .sum::<f64>()
                + 3.0)
                .abs()
                < POSITION_ALLOCATION_EPS
        );
    }

    #[test]
    fn binance_um_leverage_overrides_invalidate_saved_confirmations() {
        let scope = BatchExecLeverageInitScope {
            venue: "binance-futures".into(),
            backend: "native".into(),
            rapidx_portfolio_id: None,
            binance_um_leverage_overrides: BTreeMap::new(),
        };
        let mut previous = BatchExecLeverageInitState::empty().with_scope(scope.clone());
        previous.symbols.insert("哈基米USDT".into());
        let mut lowered = scope.clone();
        lowered
            .binance_um_leverage_overrides
            .insert("哈基米USDT".into(), 3);
        let mut next = previous.with_scope(lowered.clone());
        assert!(next.symbols.is_empty());
        assert_eq!(next.scope.symbol_leverage("哈基米USDT"), 3);
        assert_eq!(next.scope.symbol_leverage("BTCUSDT"), 5);
        next.symbols.insert("哈基米USDT".into());
        let stored = serde_json::to_vec(&next).unwrap();
        let restored: BatchExecLeverageInitState = serde_json::from_slice(&stored).unwrap();
        assert_eq!(restored.scope, lowered);
        assert_eq!(restored.clone().with_scope(lowered).symbols, next.symbols);
        assert!(restored.with_scope(scope).symbols.is_empty());
    }

    #[test]
    fn rapidx_default_leverage_change_invalidates_previous_confirmations() {
        let scope = BatchExecLeverageInitScope {
            venue: "binance-futures".into(),
            backend: "ltp".into(),
            rapidx_portfolio_id: Some("portfolio".into()),
            binance_um_leverage_overrides: BTreeMap::new(),
        };
        let mut state = BatchExecLeverageInitState::empty();
        state.scope = scope.clone();
        state.symbols.insert("BANDUSDT".into());
        assert!(state.validate().is_err()); // Previous 5x target.
        let refreshed = state.with_scope(scope);
        refreshed.validate().unwrap();
        assert_eq!(refreshed.leverage, 4);
        assert!(refreshed.symbols.is_empty());
        assert!(refreshed.confirmed_on_startup().is_empty());
        let native = refreshed.with_scope(BatchExecLeverageInitScope {
            venue: "binance-futures".into(),
            backend: "native".into(),
            rapidx_portfolio_id: None,
            binance_um_leverage_overrides: BTreeMap::new(),
        });
        assert_eq!(native.leverage, 5);
        native.validate().unwrap();
    }

    #[test]
    fn validates_strategy_name_for_redis_keys() {
        validate_strategy_name("cta.alpha_01").unwrap();
        assert!(validate_strategy_name("").is_err());
        assert!(validate_strategy_name("cta:alpha").is_err());
        assert!(validate_strategy_name("removed_strategy_names").is_err());
        validate_strategy_name(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME).unwrap();
        assert!(validate_config_strategy_name(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME).is_err());
    }

    #[test]
    fn symbol_override_is_normalized_and_applied_to_global_config() {
        let value: BatchExecRedisValue = serde_json::from_str(
            r#"{
                "single_order_usdt": 100.0,
                "orders_per_batch": 3,
                "max_batch": 20,
                "maker_price_anchor": "own_best",
                "tick_spacing": 2,
                "batch_interval_ms": 500,
                "maker_timeout_ms": 1000,
                "max_maker_requotes": 2,
                "target_tolerance_usdt": 10.0,
                "targets": {"BTCUSDT": {"qty": 0.02, "signal": 0}},
                "symbol_overrides": {
                    "btcusdt": {"single_order_usdt": 250.0, "orders_per_batch": 5}
                }
            }"#,
        )
        .unwrap();
        value.validate().unwrap();
        let overrides = value.normalized_symbol_overrides().unwrap();
        let effective = overrides["BTCUSDT"].apply_to(&value.config);
        assert_eq!(effective.single_order_usdt, 250.0);
        assert_eq!(effective.orders_per_batch, 5);
        assert_eq!(effective.max_batch, value.config.max_batch);
    }

    #[test]
    fn only_explicit_removal_requests_select_runtime_state() {
        let removal_requests = BTreeSet::from(["cta_removed".to_string()]);
        let snapshot_names = BTreeSet::from([
            "cta_removed".to_string(),
            "cta_stopped_but_not_removed".to_string(),
        ]);

        assert_eq!(
            select_requested_removals(
                &removal_requests,
                &snapshot_names,
                &BTreeSet::new(),
                &BTreeSet::new(),
            ),
            removal_requests
        );
    }

    #[test]
    fn unmanaged_nonzero_ledger_requires_explicit_removal() {
        let positions = BTreeMap::from([
            (
                "cta_orphan".to_string(),
                BTreeMap::from([("BTCUSDT".to_string(), 0.5)]),
            ),
            (
                "cta_zero".to_string(),
                BTreeMap::from([("ETHUSDT".to_string(), 0.0)]),
            ),
        ]);

        assert_eq!(
            nonzero_unmanaged_ledger_names(
                &positions,
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
            ),
            BTreeSet::from(["cta_orphan".to_string()])
        );
        assert!(nonzero_unmanaged_ledger_names(
            &positions,
            &BTreeSet::new(),
            &BTreeSet::from(["cta_orphan".to_string()]),
            &BTreeSet::new(),
        )
        .is_empty());
    }

    #[test]
    fn okx_and_rapidx_audit_markers_require_confirmation_after_restart() {
        let mut state = BatchExecLeverageInitState::empty();
        state.symbols.insert("BTCUSDT".into());
        state.scope = BatchExecLeverageInitScope {
            venue: "binance-futures".into(),
            backend: "native".into(),
            rapidx_portfolio_id: None,
            binance_um_leverage_overrides: BTreeMap::new(),
        };
        assert_eq!(state.confirmed_on_startup(), state.symbols);
        state.scope.venue = "okex-futures".into();
        assert!(state.confirmed_on_startup().is_empty());
        state.scope.backend = "ltp".into();
        state.scope.rapidx_portfolio_id = Some("123".into());
        assert!(state.confirmed_on_startup().is_empty());
        let mut other = state.scope.clone();
        other.rapidx_portfolio_id = Some("456".into());
        assert_ne!(state.scope, other);
        let bytes = serde_json::to_vec(&state).unwrap();
        let recovered: BatchExecLeverageInitState = serde_json::from_slice(&bytes).unwrap();
        assert!(recovered.confirmed_on_startup().is_empty());
        assert_eq!(recovered.symbols, state.symbols);
    }

    #[test]
    fn leverage_init_state_requires_current_version_and_default_leverage() {
        let mut state = BatchExecLeverageInitState::empty();
        state.symbols.insert("BTCUSDT".to_string());
        state.validate().unwrap();

        state.version += 1;
        assert!(state.validate().is_err());
        state.version = LEVERAGE_INIT_VERSION;
        state.leverage += 1;
        assert!(state.validate().is_err());
    }

    #[test]
    fn leverage_init_state_rejects_non_normalized_symbols() {
        let mut state = BatchExecLeverageInitState::empty();
        state.symbols.insert("btc-usdt".to_string());
        assert!(state.validate().is_err());
    }

    #[test]
    fn paced_cross_waits_only_for_overlapping_reservations_and_replans_late_fills() {
        let mut buyers = allocation_candidate(1, "a", 10., 0., false);
        buyers.paced = true;
        buyers.reserved = 7.;
        let mut group = vec![buyers, allocation_candidate(2, "b", -5., 0., false)];
        let legs = plan_internal_cross_legs(&group);
        assert_eq!(paced_cross_conflicts(&group, &legs), vec![(1, 2.)]);
        group[0].position_qty = 6.;
        group[0].reserved = 0.;
        let legs = plan_internal_cross_legs(&group);
        assert!(paced_cross_conflicts(&group, &legs).is_empty());
        assert_eq!(legs, [(1, 4.), (2, -4.)]);
        group[0].position_qty = 0.;
        group[0].reserved = 5.;
        assert!(paced_cross_conflicts(&group, &plan_internal_cross_legs(&group)).is_empty());
    }

    #[test]
    fn internal_cross_pairs_opposite_unexecuted_gaps() {
        // A bought 0.6 of a +1 target (0.4 still to execute); B targets -1.
        let group = vec![
            allocation_candidate(1, "cta_a", 1.0, 0.6, false),
            allocation_candidate(2, "cta_b", -1.0, 0.0, false),
        ];
        let legs = plan_internal_cross_legs(&group);
        assert_eq!(legs.len(), 2);
        let a_leg = legs.iter().find(|(id, _)| *id == 1).unwrap().1;
        let b_leg = legs.iter().find(|(id, _)| *id == 2).unwrap().1;
        assert!((a_leg - 0.4).abs() < 1e-9);
        assert!((b_leg + 0.4).abs() < 1e-9);
        assert!(legs.iter().map(|(_, qty)| qty).sum::<f64>().abs() < 1e-9);
    }

    #[test]
    fn internal_cross_ignores_same_direction_gaps() {
        let group = vec![
            allocation_candidate(1, "cta_a", 1.0, 0.0, false),
            allocation_candidate(2, "cta_b", 2.0, 0.5, false),
        ];
        assert!(plan_internal_cross_legs(&group).is_empty());
    }

    #[test]
    fn internal_cross_distributes_minor_side_proportionally() {
        // Buy gaps total +1.0 (0.6 + 0.4); sell gap is -0.5.
        let group = vec![
            allocation_candidate(1, "cta_a", 1.0, 0.4, false),
            allocation_candidate(2, "cta_b", 1.0, 0.6, false),
            allocation_candidate(3, "cta_c", -0.5, 0.0, false),
        ];
        let legs = plan_internal_cross_legs(&group);
        assert_eq!(legs.len(), 3);
        let a_leg = legs.iter().find(|(id, _)| *id == 1).unwrap().1;
        let b_leg = legs.iter().find(|(id, _)| *id == 2).unwrap().1;
        let c_leg = legs.iter().find(|(id, _)| *id == 3).unwrap().1;
        assert!((a_leg - 0.3).abs() < 1e-9);
        assert!((b_leg - 0.2).abs() < 1e-9);
        assert!((c_leg + 0.5).abs() < 1e-9);
        assert!(legs.iter().map(|(_, qty)| qty).sum::<f64>().abs() < 1e-9);
    }

    #[test]
    fn internal_cross_skips_candidates_without_target_or_allocation() {
        let mut no_target = allocation_candidate(1, "cta_a", 0.0, -1.0, false);
        no_target.has_target = false;
        let group = vec![no_target, allocation_candidate(2, "cta_b", 1.0, 0.0, false)];
        assert!(plan_internal_cross_legs(&group).is_empty());

        let group = vec![
            allocation_candidate(1, "cta_a", -1.0, 0.0, true),
            allocation_candidate(2, "cta_b", 1.0, 0.0, false),
        ];
        assert!(plan_internal_cross_legs(&group).is_empty());
    }

    #[test]
    fn internal_cross_plan_is_idempotent_after_legs_apply() {
        let mut group = vec![
            allocation_candidate(1, "cta_a", 1.0, 0.6, false),
            allocation_candidate(2, "cta_b", -1.0, 0.0, false),
        ];
        for (strategy_id, signed_qty) in plan_internal_cross_legs(&group) {
            let candidate = group
                .iter_mut()
                .find(|candidate| candidate.strategy_id == strategy_id)
                .unwrap();
            candidate.position_qty += signed_qty;
        }
        assert!(plan_internal_cross_legs(&group).is_empty());
    }
}
