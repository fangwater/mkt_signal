//! One Manager identity with independent CTA position tables per frequency.
//! Only final, signed quantities are added across frequencies.
use super::*;
use crate::cta_factor_calc::config::{Interval, Market};
use crate::cta_perp::symbol::{
    config::{Config as PerpConfig, INTERVALS},
    FactorBook,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PerpPositions {
    strategy: String,
    tables: BTreeMap<Interval, Table>,
}

impl PerpPositions {
    pub fn load(cfg: &PerpConfig, book: &FactorBook, now_ms: i64) -> Result<Self> {
        let path = cfg.history_dir.join("positions.json");
        let mut positions = match fs::read(&path) {
            Ok(bytes) => {
                let saved: Self =
                    serde_json::from_slice(&bytes).context("read Perp factor ledger")?;
                ensure!(
                    saved.strategy == cfg.strategy_name
                        && saved.tables.keys().copied().eq(INTERVALS),
                    "Perp ledger identity or interval mismatch"
                );
                for (interval, table) in &saved.tables {
                    ensure!(
                        table.combination.interval == *interval
                            && matches!(table.ledger, Ledger::Prep(_))
                            && !table.retired
                            && !table.retiring,
                        "unexpected Perp position table"
                    );
                    table.validate_rows()?;
                    book.position_config(&table.combination)?;
                }
                saved
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // A net quantity cannot identify its owning factor. Never
                // assign the previous publisher's inventory to a new rule.
                ensure!(!cfg.history_dir.join("holdings.json").try_exists()?,
                    "existing symbol ledger must be reconciled before switching to factor positions");
                Self {
                    strategy: cfg.strategy_name.clone(),
                    tables: BTreeMap::new(),
                }
            }
            Err(e) => return Err(e.into()),
        };
        positions.configure(cfg, book, now_ms)?;
        positions.start_live(now_ms);
        positions.totals(book)?;
        Ok(positions)
    }

    pub fn start_live(&mut self, now_ms: i64) {
        for table in self.tables.values_mut() {
            table.live_after_ms = now_ms;
        }
    }

    pub fn configure(&mut self, cfg: &PerpConfig, book: &FactorBook, now_ms: i64) -> Result<()> {
        ensure!(cfg.strategy_name == self.strategy, "Perp publisher changed");
        let combinations = cfg.combinations(book)?;
        for doc in combinations.into_values() {
            let t = self
                .tables
                .entry(doc.interval)
                .or_insert_with(|| Table::new(doc.clone(), now_ms * 1000));
            ensure!(
                t.strategy_name == doc.manager_strategy_name() && t.combination.name == doc.name,
                "wrong Perp table identity"
            );
            if t.combination != doc {
                let controls = book.position_config(&doc)?;
                t.combination = doc;
                t.live_after_ms = now_ms;
                t.dirty = true;
                if t.enabled() {
                    t.apply_scope(&controls, &controls.rule_table());
                }
            }
        }
        Ok(())
    }

    pub fn observe(
        &mut self,
        book: &FactorBook,
        points: &BTreeMap<String, FactorPoint>,
        now_us: i64,
        quote: &impl Fn(&str, TradingVenue) -> Option<Quote>,
    ) -> Result<()> {
        for table in self.tables.values_mut().filter(|t| t.enabled()) {
            let controls = book.position_config(&table.combination)?;
            table.observe_inputs(
                &controls,
                Market::BinanceFutures,
                controls.rule_table(),
                points,
                &BTreeMap::new(),
                now_us,
                quote,
            )?;
        }
        Ok(())
    }

    pub fn save(&mut self, root: &Path, now_us: i64) -> Result<()> {
        if !self.tables.values().any(|t| t.dirty) {
            return Ok(());
        }
        for t in self.tables.values_mut().filter(|t| t.dirty) {
            t.validate_rows()?;
            t.updated_ts_us = now_us;
        }
        atomic_json(&root.join("positions.json"), self)?;
        for t in self.tables.values_mut() {
            t.dirty = false;
        }
        Ok(())
    }

    pub fn totals(&self, book: &FactorBook) -> Result<BTreeMap<String, f64>> {
        let mut totals = book
            .symbols
            .keys()
            .map(|s| (s.clone(), 0.0))
            .collect::<BTreeMap<_, _>>();
        for table in self.tables.values() {
            let Ledger::Prep(rows) = &table.ledger else {
                anyhow::bail!("unexpected spread table")
            };
            for positions in rows.values() {
                for (symbol, p) in positions {
                    ensure!(
                        book.symbols.contains_key(symbol),
                        "out-of-scope Perp symbol"
                    );
                    add_target_quantity(&mut totals, symbol, p.qty)?;
                }
            }
        }
        Ok(totals)
    }

    pub fn observations(&self) -> Value {
        json!(self
            .tables
            .iter()
            .map(|(i, t)| (i, &t.observations))
            .collect::<BTreeMap<_, _>>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cta_factor_calc::engine::Field;
    use crate::cta_perp::symbol::config::PROFILES;
    use tempfile::{tempdir, TempDir};

    const M5: Interval = Interval::FiveMinutes;
    const H1: Interval = Interval::Hour;
    const START: i64 = 1_800_000_000_000;

    fn fixture() -> (TempDir, PerpConfig, FactorBook) {
        let dir = tempdir().unwrap();
        let path = Path::new("config/cta_perp/cta_perp_s41.toml");
        let mut cfg = PerpConfig::parse(path, &fs::read_to_string(path).unwrap()).unwrap();
        cfg.history_dir = dir.path().to_owned();
        let book = cfg.base_book().unwrap();
        for mut doc in cfg.combinations(&book).unwrap().into_values() {
            doc.factor_rules.retain(|r| r.symbol == "BTCUSDT");
            doc.factor_rules.truncate(2);
            doc.factor_rules[0].weight = 1.0;
            doc.factor_rules[1].weight = -1.0;
            cfg.replace(&book, doc).unwrap();
        }
        (dir, cfg, book)
    }

    fn tick(
        p: &mut PerpPositions,
        book: &FactorBook,
        i: Interval,
        ts: i64,
        ranks: &[f64],
        price: f64,
    ) {
        let points = p.tables[&i]
            .combination
            .factor_rules
            .iter()
            .zip(ranks)
            .map(|(r, &q)| {
                let id = format!(
                    "binance-futures-btcusdt-{}-{}",
                    i.name(),
                    r.factor.to_ascii_lowercase()
                );
                let f = Field {
                    value: Some(1.0),
                    quantile: Some(q),
                    ready: true,
                    ..Field::default()
                };
                (
                    id.clone(),
                    FactorPoint {
                        factor_id: id,
                        ts_ms: ts,
                        fields: BTreeMap::from([("value".into(), f)]),
                    },
                )
            })
            .collect();
        let now_us = ts * 1000 + 10;
        p.observe(book, &points, now_us, &|_, _| {
            Some(Quote {
                ask: price,
                bid: price - 1.0,
                ts: now_us,
                ..Quote::default()
            })
        })
        .unwrap();
    }

    #[test]
    fn every_profile_uses_scoped_v0_entries_with_nq_off() {
        for (profile, counts) in
            PROFILES
                .into_iter()
                .zip([[68, 63, 89], [39, 44, 34], [53, 52, 44]])
        {
            let path = Path::new("config/cta_perp")
                .join(format!("{}.toml", profile.environment.replace('-', "_")));
            let cfg = PerpConfig::parse(&path, &fs::read_to_string(&path).unwrap()).unwrap();
            let book = cfg.base_book().unwrap();
            let docs = cfg.combinations(&book).unwrap();
            for (i, n) in INTERVALS.into_iter().zip(counts) {
                let d = docs.values().find(|d| d.interval == i).unwrap();
                let c = book.position_config(d).unwrap();
                assert_eq!(c.factor_rules.len(), n);
                assert!(c.factor_rules.iter().all(|r| r.nq == "关闭"));
                assert_eq!(c.enabled, profile.environment != "cta-top6");
                assert_eq!(c.max_pos_u, 100.0);
                assert_eq!(c.position_algorithm, PositionAlgorithm::V0);
                assert_eq!(
                    (
                        c.entry.factor_long_quantile,
                        c.entry.factor_short_quantile,
                        c.execution.factor_exit_quantile_long,
                        c.execution.factor_exit_quantile_short
                    ),
                    (0.9, 0.1, 0.3, 0.7)
                );
            }
        }
    }

    #[test]
    fn fixed_entry_sizes_survive_changes_restarts_and_independent_exits() {
        let (dir, mut cfg, book) = fixture();
        let mut p = PerpPositions::load(&cfg, &book, START).unwrap();
        let qty = |p: &PerpPositions| p.totals(&book).unwrap()["BTCUSDT"];
        let step = M5.millis();
        tick(&mut p, &book, M5, START, &[0.99, 0.01], 100.0);
        assert_eq!(qty(&p), 0.0, "warm-up must not open positions");
        tick(&mut p, &book, M5, START + step, &[0.9, 0.1], 100.0);
        assert_eq!(qty(&p), 0.0, "ties do not enter");
        tick(&mut p, &book, M5, START + 2 * step, &[0.98, 0.02], 100.0);
        assert_eq!(qty(&p), 2.0, "both rules open and add, no averaging");
        tick(&mut p, &book, M5, START + 2 * step, &[0.01, 0.99], 60.0);
        assert_eq!(qty(&p), 2.0, "duplicate bar cannot reopen or exit");
        cfg.signals.get_mut(&M5).unwrap().max_pos_u = 300.0;
        p.configure(&cfg, &book, START + 2 * step + 10).unwrap();
        tick(&mut p, &book, M5, START + 3 * step, &[0.95, 0.05], 200.0);
        assert_eq!(
            qty(&p),
            2.0,
            "a price or limit edit does not resize inventory"
        );
        p.save(dir.path(), (START + 3 * step) * 1000).unwrap();
        let mut p = PerpPositions::load(&cfg, &book, START + 3 * step + 1).unwrap();
        assert_eq!(qty(&p), 2.0);
        tick(&mut p, &book, M5, START + 4 * step, &[0.1, 0.01], 150.0);
        assert_eq!(qty(&p), 1.0);
        tick(&mut p, &book, M5, START + 5 * step, &[0.99, 0.01], 150.0);
        assert_eq!(qty(&p), 3.0, "only new rule uses 300");
        tick(&mut p, &book, H1, START + H1.millis(), &[0.01], 101.0);
        assert_eq!(qty(&p), 2.0, "hourly short sells at bid");
        tick(&mut p, &book, H1, START + 2 * H1.millis(), &[0.99], 50.0);
        assert_eq!(qty(&p), 5.0, "hourly reversal at ask");
        cfg.factor_rules.get_mut(&M5).unwrap().remove(0);
        p.configure(&cfg, &book, START + 2 * H1.millis() + 1)
            .unwrap();
        assert_eq!(
            qty(&p),
            3.0,
            "removing one rule preserves every other entry"
        );
    }

    #[test]
    fn disabled_frequency_is_frozen_and_nq_only_gates_its_own_entry() {
        let (_dir, mut cfg, book) = fixture();
        cfg.factor_rules.get_mut(&M5).unwrap()[0].nq = "0.50".into();
        let mut p = PerpPositions::load(&cfg, &book, START).unwrap();
        tick(&mut p, &book, M5, START + M5.millis(), &[0.99, 0.01], 100.0);
        assert_eq!(p.totals(&book).unwrap()["BTCUSDT"], 1.0);
        cfg.signals.get_mut(&M5).unwrap().enabled = false;
        p.configure(&cfg, &book, START + M5.millis() + 10).unwrap();
        tick(
            &mut p,
            &book,
            M5,
            START + 2 * M5.millis(),
            &[0.01, 0.99],
            100.0,
        );
        assert_eq!(p.totals(&book).unwrap()["BTCUSDT"], 1.0);
        cfg.signals.get_mut(&M5).unwrap().enabled = true;
        p.configure(&cfg, &book, START + 3 * M5.millis()).unwrap();
        tick(
            &mut p,
            &book,
            M5,
            START + 4 * M5.millis(),
            &[0.01, 0.99],
            100.0,
        );
        assert_eq!(p.totals(&book).unwrap()["BTCUSDT"], 0.0);
    }

    #[test]
    fn never_assigns_an_unowned_or_another_profiles_inventory() {
        let (dir, mut cfg, book) = fixture();
        let mut p = PerpPositions::load(&cfg, &book, START).unwrap();
        fs::write(dir.path().join("holdings.json"), r#"{"qty":{"BTCUSDT":1}}"#).unwrap();
        assert!(PerpPositions::load(&cfg, &book, START).is_err());
        p.save(dir.path(), START * 1000).unwrap();
        cfg.strategy_name = PROFILES[2].strategy.into();
        assert!(PerpPositions::load(&cfg, &book, START).is_err());
    }
}
