//! The v3 product position: one position per product, formed from every
//! trading frequency's per-factor positions (each factor still decides on its
//! own frequency's bars), evaluated on every 1-minute close and whenever a
//! frequency decides. The equal-weight mean goes through the combination
//! thresholds; the direction is held with the product's lots.
//!
//! Re-evaluating with unchanged factor positions changes nothing (the
//! thresholds are idempotent), so the ledger, and the published target, move
//! only when the direction or the contract does.
//!
//! With the `mean` algorithm the mean is held directly, as `round(mean * lots)`
//! lots; the ledger then keeps the held size in `lots_per_rule`.
use super::{
    atomic,
    config::{AggregateAlgorithm, Config},
    engine::{Engine, Ledger},
    extras::Extras,
    publication::{StrategyPosition, Targets},
};
use crate::cta_perp::config::{CombinationConfig, PositionAlgorithm};
use anyhow::Result;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf};

pub struct Summary {
    enabled: bool,
    algorithm: AggregateAlgorithm,
    group: String,
    exchange: String,
    lots: i32,
    combination: CombinationConfig,
    directory: PathBuf,
    pub ledger: Ledger,
    /// The ledger as last written; `None` before the first write.
    saved: Option<Ledger>,
}

/// Equal-weight mean of every trading frequency's per-factor positions;
/// `None` when nothing trades.
pub fn mean(engine: &Engine, extras: &Extras) -> Option<f64> {
    let positions: Vec<i8> = engine
        .factor_positions()
        .into_iter()
        .chain(extras.factor_positions())
        .chain(extras.option_positions())
        .collect();
    let mut sum = positions.iter().map(|&p| f64::from(p)).sum::<f64>();
    let mut count = positions.len();
    if let Some(momentum) = extras.day.position() {
        sum += momentum;
        count += 1;
    }
    for position in extras.day.rule_positions() {
        sum += f64::from(position);
        count += 1;
    }
    (count > 0).then(|| sum / count as f64)
}

impl Summary {
    pub fn new(cfg: &Config) -> Result<Self> {
        let directory = cfg.state_directory().to_path_buf();
        let file = directory.join("positions_summary.json");
        let saved: Option<Ledger> = if file.exists() {
            Some(serde_json::from_slice(&std::fs::read(&file)?)?)
        } else {
            None
        };
        let mut summary = Self {
            enabled: false,
            algorithm: AggregateAlgorithm::default(),
            group: cfg.strategy_group()?,
            exchange: cfg.exchange.clone(),
            lots: 1,
            combination: CombinationConfig::default(),
            directory,
            ledger: saved.clone().unwrap_or_else(|| Ledger {
                position_algorithm: PositionAlgorithm::V2,
                target_direction: Some(0),
                ..Ledger::default()
            }),
            saved,
        };
        summary.configure(cfg);
        Ok(summary)
    }
    pub fn configure(&mut self, cfg: &Config) {
        self.enabled = cfg.summarizes();
        self.algorithm = cfg.aggregate.algorithm;
        self.lots = cfg.product_lots();
        self.combination = cfg.product_combination();
    }
    pub fn enabled(&self) -> bool {
        self.enabled
    }
    /// Whether the product position has ever been formed (or migrated).
    pub fn started(&self) -> bool {
        self.saved.is_some()
    }
    pub fn member(&self) -> String {
        format!("{}-summary", self.group)
    }
    pub fn direction(&self) -> i8 {
        self.ledger.target_direction.unwrap_or(0)
    }
    /// The first v3 position continues what the frequencies hold (the sign of
    /// their summed directions), so switching to v3 trades nothing by itself
    /// beyond the change of lots.
    pub fn seed(&mut self, direction: i8, contract: &str, now_ms: i64) {
        self.ledger.target_direction = Some(direction.signum());
        self.ledger.contract = contract.to_owned();
        self.ledger.last_decision_ms = now_ms;
    }
    /// Evaluates the product direction; returns whether the position moved.
    pub fn decide(&mut self, mean: Option<f64>, contract: &str, now_ms: i64) -> bool {
        let current = self.direction();
        let mut next = self.ledger.clone();
        let direction = if self.algorithm == AggregateAlgorithm::Mean {
            // Halves round away from zero.
            let lots = (mean.unwrap_or(0.) * f64::from(self.lots)).round() as i32;
            next.lots_per_rule = lots.abs().max(1);
            lots.signum() as i8
        } else {
            next.lots_per_rule = 1;
            mean.map_or(0, |mean| self.combination.next_direction(current, mean))
        };
        if !contract.is_empty() && next.contract != contract {
            if !next.contract.is_empty() && !next.retired_contracts.contains(&next.contract) {
                next.retired_contracts.push(next.contract.clone());
            }
            next.contract = contract.to_owned();
        }
        // A contract held again is no longer a rolled-out one.
        next.retired_contracts
            .retain(|retired| retired != &next.contract);
        next.target_direction = Some(direction);
        if next == self.ledger {
            return false;
        }
        next.last_decision_ms = now_ms;
        self.ledger = next;
        true
    }
    /// Zero when nothing trades; returns the replaced ledger if it held lots.
    pub fn flatten(&mut self, now_ms: i64) -> Option<Ledger> {
        if self.direction() == 0 {
            return None;
        }
        let before = self.ledger.clone();
        self.ledger.target_direction = Some(0);
        self.ledger.last_decision_ms = now_ms;
        Some(before)
    }
    pub fn target_lots(&self) -> i64 {
        let lots = match self.algorithm {
            AggregateAlgorithm::Mean => self.ledger.lots_per_rule,
            _ => self.lots,
        };
        i64::from(self.direction()) * i64::from(lots)
    }
    pub fn positions(&self) -> BTreeMap<String, StrategyPosition> {
        if self.ledger.contract.is_empty() && self.ledger.retired_contracts.is_empty() {
            return BTreeMap::new();
        }
        let mut targets = Targets::new();
        for contract in &self.ledger.retired_contracts {
            targets.insert(format!("{}:{contract}", self.exchange), 0);
        }
        if !self.ledger.contract.is_empty() {
            targets.insert(
                format!("{}:{}", self.exchange, self.ledger.contract),
                self.target_lots(),
            );
        }
        BTreeMap::from([(
            self.member(),
            StrategyPosition {
                decision_ms: self.ledger.last_decision_ms,
                targets,
            },
        )])
    }
    /// Writes the ledger when it changed since the last write.
    pub fn persist(&mut self) -> Result<()> {
        if self.saved.as_ref() == Some(&self.ledger) {
            return Ok(());
        }
        atomic(&self.directory.join("positions_summary.json"), &self.ledger)?;
        atomic(&self.directory.join("targets_summary.json"), &self.view())?;
        self.saved = Some(self.ledger.clone());
        Ok(())
    }
    pub fn view(&self) -> Value {
        json!({"algorithm": self.algorithm,
            "member": self.member(), "lots": self.lots, "direction": self.direction(),
            "target_lots": self.target_lots(), "contract": self.ledger.contract,
            "decision_ms": self.ledger.last_decision_ms,
            "combination": self.combination})
    }
}
