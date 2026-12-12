//! Account/venue-local manifest for a pooled order. The manifest precedes dispatch;
//! its terminal receipt survives until Redis contains both the positions and the
//! exact cumulative lot cursor. A restart never re-resolves ownership from targets.
use super::exec_position_ledger::ExecPositionLedger;
use anyhow::{ensure, Context, Result};
use order_common::TradingVenue;
use persist_common::paced::Partition;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::PathBuf,
    rc::Rc,
};

pub(crate) type Journal = Rc<RefCell<PacedJournal>>;
#[derive(Serialize, Deserialize)]
struct Receipt {
    scope: String,
    id: i64,
    symbol: String,
    plan: Partition,
    // Base units per lot for linear, signed face value per lot for inverse.
    signed_unit: f64,
    final_lots: Option<i64>,
}

pub(crate) struct PacedJournal {
    scope: String,
    dir: PathBuf,
    entries: BTreeMap<i64, (Receipt, i64)>,
    pub(crate) failed: bool,
    pub(crate) terminal: Rc<tokio::sync::Notify>,
}
impl PacedJournal {
    pub(super) fn open(scope: &str) -> Result<Journal> {
        Self::load(
            scope,
            PathBuf::from("data/paced_orders").join(hex::encode(Sha256::digest(scope.as_bytes()))),
        )
    }
    fn load(scope: &str, dir: PathBuf) -> Result<Journal> {
        let mut journal = Self {
            scope: scope.to_owned(),
            dir,
            entries: BTreeMap::new(),
            failed: false,
            terminal: Rc::new(tokio::sync::Notify::new()),
        };
        if journal.dir.try_exists()? {
            for entry in fs::read_dir(&journal.dir)? {
                let path = entry?.path();
                if path.extension().is_none_or(|x| x != "json") {
                    continue;
                }
                let receipt: Receipt = serde_json::from_slice(&fs::read(&path)?)?;
                receipt.plan.validate()?;
                ensure!(
                    receipt.scope == scope
                        && path == journal.path(receipt.id)
                        && receipt.signed_unit.is_finite()
                        && receipt.signed_unit != 0.,
                    "invalid paced manifest {path:?}"
                );
                let lots = receipt.final_lots.with_context(||format!("unresolved shared order {} {}: reconcile exchange evidence and frozen partition in {path:?} before restart",receipt.id,receipt.symbol))?;
                ensure!(
                    (0..=receipt.plan.total()).contains(&lots),
                    "invalid paced terminal {path:?}"
                );
                journal.entries.insert(receipt.id, (receipt, lots));
            }
        }
        Ok(Rc::new(RefCell::new(journal)))
    }
    fn path(&self, id: i64) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }
    fn persist(&self, receipt: &Receipt) -> Result<()> {
        let path = self.path(receipt.id);
        if !self.dir.try_exists()? {
            fs::create_dir_all(&self.dir)?;
            for parent in self.dir.ancestors().skip(1).take(2) {
                File::open(parent)?.sync_all()?;
            }
        }
        let temp = path.with_extension("pending");
        let mut file = File::create(&temp)?;
        file.write_all(&serde_json::to_vec(receipt)?)?;
        file.sync_all()?;
        fs::rename(temp, path)?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
    pub(crate) fn prepare(
        &mut self,
        id: i64,
        symbol: &str,
        plan: Partition,
        signed_unit: f64,
    ) -> Result<()> {
        ensure!(
            !self.failed
                && !self.entries.contains_key(&id)
                && !self.path(id).try_exists()?
                && signed_unit.is_finite()
                && signed_unit != 0.,
            "invalid or duplicate paced manifest"
        );
        plan.validate()?;
        let receipt = Receipt {
            scope: self.scope.clone(),
            id,
            symbol: symbol.into(),
            plan,
            signed_unit,
            final_lots: None,
        };
        self.persist(&receipt)?;
        self.entries.insert(id, (receipt, 0));
        Ok(())
    }
    pub(crate) fn progress(&mut self, id: i64, lots: i64) {
        if let Some((_, current)) = self.entries.get_mut(&id) {
            *current = lots;
        }
    }
    pub(crate) fn finish(&mut self, id: i64) {
        let Some((receipt, lots)) = self.entries.get_mut(&id) else {
            return;
        };
        receipt.final_lots = Some(*lots);
        if let Err(e) = self.persist(&self.entries[&id].0) {
            self.failed = true;
            log::error!("paced terminal journal failed id={id}: {e:#}");
        }
    }
    pub(super) fn recover(
        &self,
        venue: TradingVenue,
        ledger: &mut ExecPositionLedger,
    ) -> Result<()> {
        for (id, (receipt, total)) in &self.entries {
            let saved = ledger.paced_fills.get(id).copied().unwrap_or_default();
            ensure!(
                (0..=*total).contains(&saved),
                "paced cursor conflict order={id}"
            );
            let plan = &receipt.plan;
            for ((leg, old), new) in plan
                .0
                .iter()
                .zip(plan.cumulative(saved))
                .zip(plan.cumulative(*total))
            {
                if new == old {
                    continue;
                }
                let name = leg.0.strip_prefix("batch_exec:").context("missing owner")?;
                let symbol = &receipt.symbol;
                let delta = (new - old) as f64 * receipt.signed_unit;
                if venue.is_inverse_futures() {
                    let qty = ledger
                        .inverse_notionals
                        .get_mut(name)
                        .and_then(|p| p.get_mut(symbol))
                        .context("missing inverse paced allocation anchor")?;
                    *qty += delta;
                } else {
                    let position = ledger
                        .get(name, symbol)
                        .context("missing paced allocation anchor")?;
                    ledger.set(name, symbol, position + delta);
                }
            }
            ledger.paced_fills.insert(*id, *total);
        }
        ledger.validate()
    }
    pub(super) fn pending(&self) -> bool {
        !self.entries.is_empty()
    }
    pub(super) fn checkpoint_for(
        &self,
        represented: &std::collections::BTreeSet<(&str, &str)>,
        previous: &BTreeMap<i64, i64>,
    ) -> BTreeMap<i64, i64> {
        self.entries
            .iter()
            .filter_map(|(id, (receipt, lots))| {
                if receipt.plan.0.iter().all(|l| {
                    represented.contains(&(
                        l.0.trim_start_matches("batch_exec:"),
                        receipt.symbol.as_str(),
                    ))
                }) {
                    Some((*id, *lots))
                } else {
                    previous.get(id).map(|&n| (*id, n))
                }
            })
            .collect()
    }
    pub(super) fn retire(&mut self, saved: &BTreeMap<i64, i64>) -> Result<()> {
        if self.failed {
            return Ok(());
        }
        let mut removed = Vec::new();
        for (&id, &lots) in saved {
            if self
                .entries
                .get(&id)
                .is_some_and(|(r, _)| r.final_lots == Some(lots))
            {
                // A prior delete may have succeeded before a later unlink or
                // directory fsync failed. Redis already holds this exact cursor.
                match fs::remove_file(self.path(id)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                removed.push(id);
            }
        }
        if !removed.is_empty() {
            File::open(&self.dir)?.sync_all()?;
            for id in removed {
                self.entries.remove(&id);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use persist_common::paced::Leg;
    #[test]
    fn paced_restart_replays_only_unsaved_lots_and_refuses_ambiguous_orders() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "paced-recovery-test-{}-{}",
                std::process::id(),
                runtime_common::time_util::get_timestamp_us()
            ));
        let journal = PacedJournal::load("source01", dir.clone()).unwrap();
        let plan = Partition(vec![
            Leg("batch_exec:a".into(), 100, 20, 0),
            Leg("batch_exec:b".into(), 106, 10, 0),
        ]);
        journal
            .borrow_mut()
            .prepare(77, "ETHUSDT", plan, -0.01)
            .unwrap();
        assert!(PacedJournal::load("source01", dir.clone()).is_err());
        journal.borrow_mut().progress(77, 12);
        let mut ledger = ExecPositionLedger::empty();
        ledger.set("a", "ETHUSDT", -0.08);
        ledger.set("b", "ETHUSDT", -0.04);
        ledger.paced_fills = journal.borrow().checkpoint_for(
            &[("a", "ETHUSDT"), ("b", "ETHUSDT")].into(),
            &ledger.paced_fills,
        );
        assert_eq!(ledger.paced_fills[&77], 12);
        journal.borrow_mut().progress(77, 21);
        journal.borrow_mut().finish(77);
        journal.borrow_mut().retire(&ledger.paced_fills).unwrap();
        drop(journal);
        assert!(PacedJournal::load("other-account", dir.clone()).is_err());
        let recovered = PacedJournal::load("source01", dir.clone()).unwrap();
        for _ in 0..2 {
            recovered
                .borrow()
                .recover(TradingVenue::BinanceFutures, &mut ledger)
                .unwrap();
            assert_eq!(ledger.paced_fills[&77], 21);
            assert!((ledger.get("a", "ETHUSDT").unwrap() + 0.14).abs() < 1e-12);
            assert!((ledger.get("b", "ETHUSDT").unwrap() + 0.07).abs() < 1e-12);
        }
        recovered.borrow_mut().retire(&ledger.paced_fills).unwrap();
        assert!(PacedJournal::load("source01", dir.clone())
            .unwrap()
            .borrow()
            .entries
            .is_empty());
        fs::remove_dir(dir).unwrap();
    }
}
