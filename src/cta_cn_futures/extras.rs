//! Independent minute-frequency factor states and factual target ledgers.
use super::{
    atomic,
    config::Config,
    engine::{Bars, Engine, Ledger, Recompute},
    history::Dominant,
    live::Context,
};
use crate::cta_factor_calc::config::Interval;
use anyhow::{ensure, Result};
use cn_market_proto::MinuteBar;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const INTERVALS: [Interval; 3] = [
    Interval::Minute,
    Interval::FiveMinutes,
    Interval::FifteenMinutes,
];

struct Slot {
    config: Config,
    engine: Engine,
    bars: Bars,
    saved_decision_ms: i64,
    error: Option<String>,
}
pub struct Extras {
    slots: BTreeMap<Interval, Slot>,
    /// The v3 product position, formed from every frequency's factors.
    summary: super::summary::Summary,
    pub day: super::momentum::Daily,
    pub option: super::option_votes::Votes,
}
impl Extras {
    pub(super) fn discard_partial_bars(&mut self) {
        for (&interval, slot) in &mut self.slots {
            slot.bars = Bars::new(interval);
        }
    }

    /// Same once-only catch-up as the hourly engine, per healthy frequency.
    pub(super) fn catch_up(&mut self, trading_day: u32) -> Result<Vec<(&'static str, i64)>> {
        let mut decided = Vec::new();
        for (interval, slot) in &mut self.slots {
            if slot.error.is_none() {
                if let Some(end_ms) = slot.engine.catch_up(trading_day)? {
                    decided.push((interval.name(), end_ms));
                }
            }
        }
        Ok(decided)
    }
    pub(super) fn set_active(&mut self, active: bool) {
        for slot in self.slots.values_mut() {
            slot.config.set_active(active);
            slot.engine.set_active(active);
        }
    }
    /// Zeroes every frequency that no longer trades; returns the replaced ledgers.
    pub(super) fn flatten_idle(&mut self) -> Vec<(&'static str, Ledger)> {
        let mut flattened = Vec::new();
        for (interval, slot) in &mut self.slots {
            if let Some(before) = slot.engine.flatten_if_idle() {
                slot.saved_decision_ms = i64::MIN;
                flattened.push((interval.name(), before));
            }
        }
        flattened
    }
    /// Re-decides the newest closed bar of each selected frequency now.
    pub(super) fn recompute(
        &mut self,
        trading_day: u32,
        selected: impl Fn(&str) -> bool,
    ) -> BTreeMap<&'static str, Result<Recompute, String>> {
        let mut results = BTreeMap::new();
        for (interval, slot) in &mut self.slots {
            if !selected(interval.name()) {
                continue;
            }
            let result = if !slot.config.trading() {
                Ok(Recompute::Disabled)
            } else if let Some(error) = &slot.error {
                Err(format!("frequency data needs repair: {error}"))
            } else {
                slot.engine
                    .recompute(trading_day)
                    .map_err(|error| format!("{error:#}"))
            };
            if matches!(result, Ok(Recompute::Recomputed)) {
                slot.saved_decision_ms = i64::MIN;
            }
            results.insert(interval.name(), result);
        }
        results
    }
    pub(super) fn trading(&self, interval: Interval) -> bool {
        self.slots
            .get(&interval)
            .is_some_and(|slot| slot.config.trading())
    }
    pub(super) fn last_live_decision(&self) -> Option<(i64, u32)> {
        self.slots
            .values()
            .filter_map(|slot| {
                Some((
                    slot.engine.ledger.last_decision_ms,
                    slot.engine.last_decision_day?,
                ))
            })
            .max_by_key(|&(at, _)| at)
    }

    pub fn publication_positions(
        &self,
    ) -> Result<BTreeMap<String, super::publication::StrategyPosition>> {
        let mut result = BTreeMap::new();
        for slot in self.slots.values() {
            for (name, position) in slot.engine.publication_positions()? {
                ensure!(
                    result.insert(name, position).is_none(),
                    "duplicate native frequency publication identity"
                );
            }
        }
        Ok(result)
    }
    pub fn ledgers(&self) -> BTreeMap<Interval, Ledger> {
        self.slots
            .iter()
            .map(|(interval, slot)| (*interval, slot.engine.ledger.clone()))
            .collect()
    }
    pub fn new(root: &Config) -> Result<Self> {
        let mut slots = BTreeMap::new();
        for interval in INTERVALS {
            let config = root.for_interval(interval);
            let ledger = super::ledger(&config)?;
            let saved_decision_ms = ledger.last_decision_ms;
            slots.insert(
                interval,
                Slot {
                    engine: Engine::new(&config, ledger)?,
                    bars: Bars::new(interval),
                    config,
                    saved_decision_ms,
                    error: None,
                },
            );
        }
        Ok(Self {
            slots,
            summary: super::summary::Summary::new(root)?,
            day: Default::default(),
            option: super::option_votes::Votes::new(
                root.option_votes.as_ref(),
                root.state_directory(),
            )?,
        })
    }
    pub fn summary(&self) -> &super::summary::Summary {
        &self.summary
    }
    pub fn summary_mut(&mut self) -> &mut super::summary::Summary {
        &mut self.summary
    }
    /// Per-factor positions of every trading minute frequency.
    pub fn factor_positions(&self) -> Vec<i8> {
        self.slots
            .values()
            .flat_map(|slot| slot.engine.factor_positions())
            .collect()
    }
    /// Votes on the option factors, counted while the 1-minute rules trade.
    pub fn option_positions(&self) -> Vec<i8> {
        if self.trading(Interval::Minute) {
            self.option.positions()
        } else {
            Vec::new()
        }
    }
    /// Whether the option factors count but have never been received.
    pub fn option_missing(&self) -> bool {
        self.trading(Interval::Minute) && self.option.missing()
    }
    /// (decision time, contract) of each trading minute frequency.
    pub fn decided_contracts(&self) -> Vec<(i64, String)> {
        self.slots
            .values()
            .filter(|slot| slot.config.trading())
            .filter_map(|slot| slot.engine.decided_contract())
            .map(|(at, contract)| (at, contract.to_owned()))
            .collect()
    }
    /// Directions and contracts the trading minute frequencies hold.
    pub fn held_directions(&self) -> Vec<(i8, String)> {
        self.slots
            .values()
            .filter_map(|slot| slot.engine.held_direction())
            .map(|(direction, contract)| (direction, contract.to_owned()))
            .collect()
    }
    pub fn push(
        &mut self,
        row: MinuteBar,
        multiple: f64,
        main: &Dominant,
        context: &Context,
        live_after_ms: Option<i64>,
        fresh: bool,
    ) -> Result<()> {
        self.push_with_basis(row, multiple, main, context, live_after_ms, fresh, false)
    }
    pub(super) fn push_hfq(
        &mut self,
        row: MinuteBar,
        multiple: f64,
        main: &Dominant,
        context: &Context,
    ) -> Result<()> {
        self.push_with_basis(row, multiple, main, context, None, false, true)
    }
    #[allow(clippy::too_many_arguments)]
    fn push_with_basis(
        &mut self,
        row: MinuteBar,
        multiple: f64,
        main: &Dominant,
        context: &Context,
        live_after_ms: Option<i64>,
        fresh: bool,
        hfq: bool,
    ) -> Result<()> {
        for (interval, slot) in &mut self.slots {
            if slot.error.is_some() {
                continue;
            }
            let result = (|| -> Result<()> {
                let mut closed = if hfq {
                    slot.bars.push_hfq(row.clone(), multiple)?
                } else {
                    slot.bars.push(row.clone(), multiple)?
                };
                if slot
                    .bars
                    .last_minute_ms()
                    .is_some_and(|last| context.ends_after(last))
                {
                    if let Some(bar) = slot.bars.finish(multiple)? {
                        closed.push(bar);
                    }
                }
                for bar in closed {
                    let now = chrono::Utc::now().timestamp_millis();
                    let live = live_after_ms.is_some_and(|cutoff| {
                        fresh
                            && bar.end_ms > cutoff
                            && bar.end_ms <= now + super::live::SEAL_LEAD_MS
                            && now - bar.end_ms <= 120_000
                    });
                    slot.engine.observe(&bar, &main.contract, multiple, live)?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                let message = format!("{error:#}");
                eprintln!(
                    "{} frequency paused; factual target retained: {}",
                    interval.name(),
                    message
                );
                slot.error = Some(message);
            }
        }
        Ok(())
    }
    pub fn check_enabled_ready(&self) -> Result<()> {
        for (interval, slot) in &self.slots {
            if !slot.config.trading() {
                continue;
            }
            ensure!(
                slot.error.is_none(),
                "{} frequency input: {}",
                interval.name(),
                slot.error.as_deref().unwrap_or("")
            );
            ensure!(
                slot.engine.ready(),
                "{} warm-up incomplete: {}/{} rules",
                interval.name(),
                slot.engine.latest.iter().filter(|r| r.ready).count(),
                slot.config.rules.len()
            );
        }
        Ok(())
    }
    pub fn prepare(&self, interval: Interval, next: &Config) -> Result<Engine> {
        let slot = self
            .slots
            .get(&interval)
            .ok_or_else(|| anyhow::anyhow!("unknown minute frequency"))?;
        ensure!(
            !next.trading() || slot.error.is_none(),
            "frequency data needs repair before configuration: {}",
            slot.error.as_deref().unwrap_or("")
        );
        let replacement = slot.engine.reconfigure(next)?;
        ensure!(
            replacement.ledger == slot.engine.ledger,
            "frequency change modified factual positions"
        );
        Ok(replacement)
    }
    pub fn apply(&mut self, interval: Interval, config: Config, engine: Engine) -> Result<()> {
        let slot = self
            .slots
            .get_mut(&interval)
            .ok_or_else(|| anyhow::anyhow!("unknown minute frequency"))?;
        slot.config = config;
        slot.engine = engine;
        Ok(())
    }
    pub fn persist(&mut self) -> Result<()> {
        self.summary.persist()?;
        for (interval, slot) in &mut self.slots {
            if slot.saved_decision_ms != slot.engine.ledger.last_decision_ms {
                atomic(
                    &slot
                        .config
                        .state_directory()
                        .join(format!("positions_{}.json", interval.name())),
                    &slot.engine.ledger,
                )?;
                atomic(
                    &slot
                        .config
                        .state_directory()
                        .join(format!("targets_{}.json", interval.name())),
                    &slot.engine.targets(),
                )?;
                slot.saved_decision_ms = slot.engine.ledger.last_decision_ms;
            }
        }
        Ok(())
    }
    pub fn views(&self, live_ready: bool) -> Value {
        let mut views: Value = self.slots.iter().map(|(interval, slot)| (interval.name(), json!({
            "enabled":slot.config.enabled, "trading":slot.config.trading(), "factor_ready":slot.error.is_none() && slot.engine.ready(),
            "live_ready":live_ready && slot.error.is_none() && slot.engine.ready(), "last_bar_end_ms":slot.engine.last_end_ms,
            "error":slot.error,
            "rules":slot.engine.latest, "positions":slot.engine.targets(),
        }))).collect();
        if self.option.configured() {
            let minute = &mut views[Interval::Minute.name()];
            // Empty until the warm-up has scored the product's own rules.
            if let Some(rules) = minute["rules"].as_array_mut().filter(|r| !r.is_empty()) {
                rules.extend(self.option.rules());
            }
            minute["option_votes"] = self.option.view();
        }
        views
    }
}
