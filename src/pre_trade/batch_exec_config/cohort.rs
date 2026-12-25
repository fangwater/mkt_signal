//! Per-venue, per-contract collection. Only the reloader owns this state. No
//! sleeps on the order path, and no debounce extension on repeated publishes.
use super::*;
use std::collections::VecDeque;
const MINUTE: i64 = 60_000_000;

#[derive(Default)]
pub(super) struct Cohorts {
    roster: BTreeSet<String>,
    rounds: BTreeMap<String, Round>,
    // First actual push per strategy this minute, not the last Redis read.
    published: BTreeMap<String, i64>,
}
#[derive(Default)]
struct Round {
    minute: Option<i64>,
    arrived: BTreeSet<String>,
    first: i64,
    until: Option<i64>,
    spans: VecDeque<i64>,
    measured: bool,
}
impl Round {
    fn observe(
        &mut self,
        now: i64,
        names: BTreeSet<String>,
        expected: &BTreeSet<String>,
        observed_spread: i64,
        urgent: bool,
        explicit: bool,
    ) {
        let minute = now / MINUTE;
        if self.minute.is_some_and(|m| minute < m) {
            return;
        }
        if self.minute != Some(minute) {
            self.minute = Some(minute);
            self.arrived.clear();
            self.first = now;
            self.measured = false;
            let boundary = minute.saturating_add(1).saturating_mul(MINUTE);
            // Cold: buy one normal release opportunity, aligned to the grid.
            // Warm: allow the observed p90 first-to-last spread plus jitter.
            let slot = crate::strategy::batch_exec_strategy::PACED_SLOT_US;
            let mut history: Vec<_> = self.spans.iter().copied().collect();
            history.sort_unstable();
            let grid = (now / slot + 1) * slot;
            let estimate = if explicit && history.is_empty() {
                boundary
            } else if history.is_empty() {
                grid + slot
            } else {
                let spread = history[(history.len() * 9).div_ceil(10) - 1];
                grid.max(now.saturating_add(spread.saturating_add(spread / 2)))
            };
            self.until = Some(boundary.min(estimate));
        }
        self.arrived.extend(names);
        let full = expected.is_subset(&self.arrived);
        if full && !self.measured && expected.len() > 1 && !urgent {
            self.measured = true;
            self.spans
                .push_back((now - self.first).max(observed_spread).clamp(0, MINUTE));
            if self.spans.len() > 32 {
                self.spans.pop_front();
            }
        }
        self.until = self.until.filter(|&t| !urgent && !full && t > now);
    }
    fn shorten(&mut self, now: i64, end: i64) {
        self.until = self.until.map(|t| t.min(end)).filter(|&t| t > now);
    }
}
impl Cohorts {
    pub(super) fn from_env() -> Result<Self> {
        let mut result = Self::default();
        if let Ok(names) = std::env::var("EXEC_PACED_COHORT") {
            for name in names.split(',').map(str::trim) {
                validate_config_strategy_name(name)?;
                anyhow::ensure!(
                    result.roster.insert(name.to_owned()),
                    "duplicate EXEC_PACED_COHORT member"
                );
            }
        }
        Ok(result)
    }
    pub(super) fn next(&self) -> Option<i64> {
        self.rounds.values().filter_map(|r| r.until).min()
    }
    pub(super) fn waiting_symbols(&self) -> impl Iterator<Item = &String> {
        self.rounds
            .iter()
            .filter_map(|(symbol, r)| r.until.map(|_| symbol))
    }
    pub(super) fn waiting(&self, symbol: &str) -> bool {
        self.rounds.get(symbol).is_some_and(|r| r.until.is_some())
    }
    pub(super) fn refresh(
        &mut self,
        loaded: &[LoadedConfig],
        previous: &BTreeMap<String, BatchExecRedisValue>,
        now: i64,
    ) {
        let mut members: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut arrivals: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut urgent = BTreeSet::new();
        self.published.retain(|_, ts| *ts / MINUTE == now / MINUTE);
        for row in loaded {
            let old = previous.get(&row.name);
            let changed = old.is_none_or(|v| {
                v.targets != row.payload.targets
                    || (v.updated_at_us != row.payload.updated_at_us
                        && ((v.config == row.payload.config
                            && v.symbol_overrides == row.payload.symbol_overrides)
                            // A new Paced duration restarts unfinished parents.
                            || (row.payload.config.algorithm == ExecAlgorithm::PacedTwap
                                && (v.config.algorithm != ExecAlgorithm::PacedTwap
                                    || v.config.twap_minutes
                                        != row.payload.config.twap_minutes))))
            });
            let ts = row.payload.updated_at_us.unwrap_or(now);
            // Redis is a latest-value index: rereading a row isn't an arrival.
            let recent = changed && ts / MINUTE == now / MINUTE;
            if recent {
                self.published
                    .entry(row.name.clone())
                    .or_insert(ts.min(now));
            }
            let cleared = row.payload.targets.values().all(|t| t.qty == 0.);
            for (symbol, target) in &row.targets {
                let algo = row
                    .overrides
                    .get(symbol)
                    .and_then(|v| v.algorithm)
                    .unwrap_or(row.payload.config.algorithm);
                if recent && (target.uses_taker_only() || target.clear || cleared) {
                    urgent.insert(symbol.clone());
                }
                if algo != ExecAlgorithm::PacedTwap || (!recent && cleared) {
                    continue;
                }
                members
                    .entry(symbol.clone())
                    .or_default()
                    .insert(row.name.clone());
                if recent {
                    arrivals
                        .entry(symbol.clone())
                        .or_default()
                        .insert(row.name.clone());
                }
            }
        }
        self.rounds.retain(|s, _| members.contains_key(s));
        for (symbol, mut expected) in members {
            let explicit = !self.roster.is_disjoint(&expected);
            if explicit {
                expected.extend(self.roster.iter().cloned());
            }
            let round = self.rounds.entry(symbol.clone()).or_default();
            let mut names = arrivals.remove(&symbol).unwrap_or_default();
            if names.is_empty() && round.until.is_none() {
                continue;
            }
            if names.is_empty() && round.minute != Some(now / MINUTE) {
                round.until = None;
                continue;
            }
            names.extend(
                expected
                    .iter()
                    .filter(|n| self.published.contains_key(*n))
                    .cloned(),
            );
            let before = round.until;
            // Coalesced notifications can expose several different push times
            // on one reload. Teach the next round their actual spread too.
            let times = names.iter().filter_map(|n| self.published.get(n).copied());
            let spread = times.clone().max().unwrap_or(now) - times.min().unwrap_or(now);
            round.observe(
                now,
                names,
                &expected,
                spread,
                urgent.contains(&symbol),
                explicit,
            );
            if before != round.until {
                info!(
                    "Paced cohort symbol={symbol} arrived={} expected={} waiting_until_us={:?}",
                    round.arrived.len(),
                    expected.len(),
                    round.until
                );
            }
        }
    }
}

impl BatchExecConfigReloader {
    // Freeze submissions before the first await after installing new targets.
    // Reopen only after allocation and the last cross check, not on a strategy timer.
    pub(super) fn paced_gates(&mut self, registry: &Rc<RefCell<StrategyManager>>, preparing: bool) {
        let now = get_timestamp_us();
        let mut mgr = registry.borrow_mut();
        let ids: Vec<_> = mgr.iter_ids().copied().collect();
        if preparing {
            for &id in &ids {
                let Some(p) = mgr.batch_mut(id) else {
                    continue;
                };
                if p.exec_venue() != self.venue {
                    continue;
                }
                if let Some(end) = p.paced_wait_limit() {
                    if let Some(round) = self.cohorts.rounds.get_mut(p.exec_symbol()) {
                        round.shorten(now, end);
                    }
                }
            }
        }
        for id in ids {
            let Some(p) = mgr.batch_mut(id) else {
                continue;
            };
            if p.exec_venue() != self.venue || !p.is_paced() {
                continue;
            }
            let held = preparing
                || self.cohorts.waiting(p.exec_symbol())
                || self.paced_deferred.contains(p.exec_symbol());
            p.set_paced_gate(self.journal.clone(), held);
        }
        // This is only a quote/reconciliation watchdog. Order terminals and
        // fresh target notifications wake immediately; it is not a collection delay.
        self.paced_retry_at =
            (!preparing && !self.paced_deferred.is_empty()).then_some(now.saturating_add(250_000));
    }
    pub(super) fn next_settlement(&self) -> Option<i64> {
        self.new_target_settle_until_us
            .values()
            .copied()
            .chain(self.cohorts.next())
            .chain(self.paced_retry_at)
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn names(s: &str) -> BTreeSet<String> {
        s.chars().map(|c| c.to_string()).collect()
    }
    #[test]
    fn paced_arrival_interrupts_window_and_duplicate_never_extends_it() {
        let mut r = Round::default();
        let mut observe = |now, n| {
            r.observe(now, names(n), &names("abc"), 0, false, false);
            r.until
        };
        let first = observe(8_000_000, "a").unwrap();
        assert_eq!(observe(10_100_000, "a"), Some(first));
        assert_eq!(observe(11_000_000, "b"), Some(first));
        assert_eq!(observe(12_000_000, "c"), None);
        assert_eq!(observe(13_000_000, "a"), None);
        assert_eq!(r.spans[0], 4_000_000);
        r.observe(68_000_000, names("a"), &names("abc"), 0, false, false);
        assert_eq!(r.until, Some(74_000_000));
        r.observe(69_000_000, names("a"), &names("abc"), 0, true, false);
        assert!(r.until.is_none());
    }
    #[test]
    fn paced_missing_member_cannot_roll_over_minute_or_deadline() {
        let mut r = Round::default();
        r.observe(59_000_000, names("a"), &names("ab"), 0, false, false);
        assert_eq!(r.until, Some(MINUTE));
        r.observe(61_000_000, names("a"), &names("ab"), 0, false, true);
        r.shorten(61_000_000, 63_000_000);
        assert_eq!(r.until, Some(63_000_000));
        r.observe(63_000_000, names("a"), &names("ab"), 0, false, true);
        assert_eq!(r.until, None);
    }
    fn row(name: &str, qty: f64, signal: i32, ts: i64) -> LoadedConfig {
        let targets = BTreeMap::from([(
            "ETHUSDT".to_owned(),
            BatchExecTarget::new(qty, signal).unwrap(),
        )]);
        LoadedConfig {
            name: name.into(),
            key: format!("batch_exec:{name}"),
            payload: BatchExecRedisValue {
                config: BatchExecConfig {
                    algorithm: ExecAlgorithm::PacedTwap,
                    ..Default::default()
                },
                targets: targets.clone(),
                symbol_overrides: BTreeMap::new(),
                updated_at_us: Some(ts),
            },
            targets,
            overrides: BTreeMap::new(),
        }
    }
    #[test]
    fn paced_reload_counts_unchanged_republication_not_stale_rows_and_breaks_for_stops() {
        let mut c = Cohorts::default();
        let mut rows = [row("a", 10., 0, 1), row("b", -5., 0, 2)];
        let snapshot = |rows: &[LoadedConfig]| {
            rows.iter()
                .map(|r| (r.name.clone(), r.payload.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        let mut prev = snapshot(&rows);
        rows[0] = row("a", 20., 0, 61_000_000);
        c.refresh(&rows, &prev, 61_000_000);
        let until = c.next().unwrap();
        prev = snapshot(&rows);
        c.refresh(&rows, &prev, 62_000_000);
        assert_eq!(c.next(), Some(until));
        rows[1] = row("b", -5., 0, 64_000_000);
        c.refresh(&rows, &prev, 64_000_000);
        assert!(!c.waiting("ETHUSDT"));
        assert_eq!(c.rounds["ETHUSDT"].spans[0], 3_000_000);
        for (minute, qty, signal) in [(2, 0., 0), (3, -20., -1)] {
            prev = snapshot(&rows);
            let t = minute * MINUTE + 1_000_000;
            rows[0] = row("a", 30., 0, t);
            c.refresh(&rows, &prev, t);
            assert!(c.waiting("ETHUSDT"));
            prev = snapshot(&rows);
            rows[0] = row("a", qty, signal, t + 1000);
            c.refresh(&rows, &prev, t + 1000);
            assert!(!c.waiting("ETHUSDT"));
        }
    }
    #[test]
    fn paced_duration_switch_with_an_unchanged_target_counts_as_an_arrival() {
        let mut c = Cohorts::default();
        let mut rows = [row("a", 10., 0, 1), row("b", -5., 0, 2)];
        let prev: BTreeMap<_, _> = rows
            .iter()
            .map(|r| (r.name.clone(), r.payload.clone()))
            .collect();
        rows[0] = row("a", 10., 0, 61_000_000);
        rows[0].payload.config.single_order_usdt += 1.;
        c.refresh(&rows, &prev, 61_000_000);
        assert!(!c.waiting("ETHUSDT"));
        rows[0].payload.config.twap_minutes = 37;
        c.refresh(&rows, &prev, 61_000_000);
        assert!(c.waiting("ETHUSDT"));
    }
    #[test]
    fn paced_explicit_cohort_waits_for_a_first_ever_peer_and_learns_coalesced_spread() {
        let mut c = Cohorts {
            roster: names("ab"),
            ..Default::default()
        };
        let a = row("a", 2., 0, 61_000_000);
        c.refresh(std::slice::from_ref(&a), &BTreeMap::new(), 61_000_000);
        assert_eq!(c.next(), Some(120_000_000));
        let mut coalesced = Cohorts::default();
        coalesced.refresh(
            &[a, row("b", -1., 0, 65_000_000)],
            &BTreeMap::new(),
            66_000_000,
        );
        assert_eq!(coalesced.next(), None);
        assert_eq!(coalesced.rounds["ETHUSDT"].spans[0], 4_000_000);
    }
}
