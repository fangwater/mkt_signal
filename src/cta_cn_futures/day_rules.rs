//! New-library factor rules of the day frequency. Each rule holds its own
//! +1 / 0 / -1 position, decided on the daily HFQ bar of
//! `baseline_data_1day_hfq` after that day's close and applied from the next
//! trading day; in v3 every rule is one vote of the product position.
//!
//! The positions are a pure function of the daily files: every rule replays
//! the whole stored history from flat (direction, 120-bar clipped z-score,
//! 48-bar inclusive quantile, close NQ on the same bar, hysteresis), so no
//! ledger is kept.
use super::{
    config::Rule,
    momentum::Cutoff,
    newlib::{CloseNq, Factor, Input, Level, Ranks, Series, Thresholds},
};
use crate::cta_factor_calc::{config::Interval, engine::Transform};
use anyhow::{ensure, Context, Result};
use polars::prelude::{DataType, ParquetReader, SerReader};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    io::BufReader,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

const SCALARS: [&str; 31] = [
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "count",
    "buy_count",
    "sell_count",
    "buy_amount",
    "sell_amount",
    "buy_volume",
    "sell_volume",
    "large_order",
    "medium_order",
    "small_order",
    "large_buy",
    "large_sell",
    "medium_buy",
    "medium_sell",
    "small_buy",
    "small_sell",
    "net_buy_large",
    "net_buy_medium",
    "net_buy_small",
    "avg_amount",
    "vwap",
    "buy_vwap",
    "sell_vwap",
    "twap",
    "mid_price",
];

fn product_dir(symbol: &str) -> Result<PathBuf> {
    let venue = cn_futures_core::segments::exchange_of(symbol)
        .with_context(|| format!("no daily venue for {symbol}"))?;
    let root = std::env::var_os("CTA_DAY_HFQ_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1day_hfq")
        });
    Ok(root.join(venue).join(symbol))
}

fn column_names() -> Vec<String> {
    let mut names: Vec<String> = SCALARS.iter().map(|s| (*s).to_owned()).collect();
    for side in ["bid", "ask"] {
        for level in 0..5 {
            names.push(format!("{side}{level}p"));
            names.push(format!("{side}{level}v"));
        }
    }
    names
}

pub(super) fn read_bar(path: &std::path::Path) -> Result<Input> {
    let mut rows = read_rows(path)?;
    ensure!(rows.len() == 1, "daily bar must have one row");
    Ok(rows.remove(0).1)
}

/// Every bar of one HFQ bar file (daily or hourly) with its start time in seconds.
pub(super) fn read_rows(path: &std::path::Path) -> Result<Vec<(i64, Input)>> {
    let mut names = column_names();
    names.push("ts".to_owned());
    let frame = ParquetReader::new(BufReader::new(fs::File::open(path)?))
        .with_columns(Some(names.clone()))
        .finish()?;
    let mut columns = BTreeMap::new();
    for name in &names {
        let column = frame.column(name)?.cast(&DataType::Float64)?;
        let values: Vec<f64> = column
            .f64()?
            .into_iter()
            .map(|v| v.unwrap_or(f64::NAN))
            .collect();
        columns.insert(name.as_str(), values);
    }
    (0..frame.height())
        .map(|row| {
            let v = |name: &str| columns[name][row];
            let time = v("ts") as i64;
            Ok((time, Input { time, ..bar_of(&v) }))
        })
        .collect()
}

fn bar_of(v: &dyn Fn(&str) -> f64) -> Input {
    let side = |side: &str| -> [Level; 5] {
        std::array::from_fn(|level| Level {
            price: v(&format!("{side}{level}p")),
            qty: v(&format!("{side}{level}v")),
        })
    };
    Input {
        time: 0,
        open: v("open"),
        high: v("high"),
        low: v("low"),
        close: v("close"),
        volume: v("volume"),
        amount: v("amount"),
        count: v("count"),
        buy_count: v("buy_count"),
        sell_count: v("sell_count"),
        buy_amount: v("buy_amount"),
        sell_amount: v("sell_amount"),
        buy_volume: v("buy_volume"),
        sell_volume: v("sell_volume"),
        large_order: v("large_order"),
        medium_order: v("medium_order"),
        small_order: v("small_order"),
        large_buy: v("large_buy"),
        large_sell: v("large_sell"),
        medium_buy: v("medium_buy"),
        medium_sell: v("medium_sell"),
        small_buy: v("small_buy"),
        small_sell: v("small_sell"),
        net_buy_large: v("net_buy_large"),
        net_buy_medium: v("net_buy_medium"),
        net_buy_small: v("net_buy_small"),
        avg_amount: v("avg_amount"),
        vwap: v("vwap"),
        buy_vwap: v("buy_vwap"),
        sell_vwap: v("sell_vwap"),
        twap: v("twap"),
        mid: v("mid_price"),
        bids: side("bid"),
        asks: side("ask"),
    }
}

/// A day rule's factor; `None` when the name is not a new-library factor.
pub fn factor_of(rule: &Rule) -> Option<Factor> {
    Factor::daily(&rule.factor)
}

pub fn validate(symbol: &str, rules: &[Rule]) -> Result<()> {
    ensure!(rules.len() <= 16, "at most 16 day rules");
    let mut seen = std::collections::BTreeSet::new();
    for rule in rules {
        ensure!(
            factor_of(rule).is_some(),
            "{} is not a daily new-library factor",
            rule.factor
        );
        ensure!(
            rule.symbol == symbol,
            "day rule {} is for {}",
            rule.key(),
            rule.symbol
        );
        ensure!(
            matches!(rule.sign, -1 | 1),
            "day rule {} sign must be -1 or 1",
            rule.key()
        );
        ensure!(
            rule.smoothing.is_none(),
            "day rule {} takes no smoothing",
            rule.key()
        );
        ensure!(
            rule.id
                .as_ref()
                .is_none_or(|id| !id.is_empty()
                    && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')),
            "invalid day rule ID"
        );
        ensure!(
            seen.insert(rule.key().to_ascii_lowercase()),
            "duplicate day rule ID"
        );
        rule.gates()
            .with_context(|| format!("day rule {} has invalid NQ {:?}", rule.key(), rule.nq))?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct RuleState {
    pub factor: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub raw: Option<f64>,
    /// z-score of the signed raw value.
    pub z: Option<f64>,
    pub quantile: Option<f64>,
    pub ready: bool,
    pub long_gate: bool,
    pub short_gate: bool,
    pub position: i8,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct Outcome {
    /// The last daily bar: the positions apply from the next trading day.
    pub signal_day: u32,
    pub bars: usize,
    pub rules: Vec<RuleState>,
}

/// Replays every rule over the daily bars, oldest first, from flat.
pub fn compute(bars: &[(u32, Input)], rules: &[Rule]) -> Result<Outcome> {
    replay(bars, rules, |_, _| {})
}

/// [`compute`], showing every bar's rule states to `visit`.
pub(super) fn replay(
    bars: &[(u32, Input)],
    rules: &[Rule],
    mut visit: impl FnMut(u32, &[RuleState]),
) -> Result<Outcome> {
    let signal_day = bars.last().context("no daily bar")?.0;
    let factors: Vec<Factor> = rules
        .iter()
        .map(|rule| factor_of(rule).with_context(|| format!("unknown day factor {}", rule.factor)))
        .collect::<Result<_>>()?;
    let gates: Vec<Option<(f64, f64)>> = rules.iter().map(Rule::gates).collect::<Result<_>>()?;
    let parameters = super::engine::parameters(Interval::Hour, false);
    let mut transforms: Vec<Transform> = rules
        .iter()
        .map(|_| Transform::new(&parameters, Interval::Hour))
        .collect();
    let mut ranks = vec![Ranks::default(); rules.len()];
    let mut states: Vec<RuleState> = rules
        .iter()
        .map(|rule| RuleState {
            factor: rule.factor.clone(),
            id: rule.id.clone(),
            raw: None,
            z: None,
            quantile: None,
            ready: false,
            long_gate: false,
            short_gate: false,
            position: 0,
        })
        .collect();
    let mut series = Series::default();
    let mut nq = CloseNq::default();
    for (day, bar) in bars {
        series.push(bar.clone());
        // Day gates use the decision bar's own close.
        let nq_state = nq.observe(bar.close);
        for (i, rule) in rules.iter().enumerate() {
            let raw = series.value(factors[i]);
            let mut field =
                transforms[i].observe_with_forward_fill(raw.map(|v| v * f64::from(rule.sign)));
            field.quantile = ranks[i].observe(field.value);
            field.ready = field.value.is_some() && field.quantile.is_some();
            let (long_gate, short_gate) = match gates[i] {
                None => (true, true),
                Some((long, short)) => nq_state
                    .as_ref()
                    .map_or((false, false), |state| state.gates(long, short)),
            };
            let state = &mut states[i];
            state.position = Thresholds::RESEARCH.next(
                state.position,
                field.quantile.filter(|_| field.ready),
                (long_gate, short_gate),
            );
            state.raw = raw;
            state.z = field.value;
            state.quantile = field.quantile;
            state.ready = field.ready;
            state.long_gate = long_gate;
            state.short_gate = short_gate;
        }
        visit(*day, &states);
    }
    Ok(Outcome {
        signal_day,
        bars: bars.len(),
        rules: states,
    })
}

type FileStamp = (u32, SystemTime, u64);
/// Parsed daily bars by date, with the file identity they were read from.
type Cache = BTreeMap<u32, (SystemTime, u64, Input)>;

fn load(
    symbol: &str,
    rules: &[Rule],
    cutoff: Cutoff,
    cached: Option<&[FileStamp]>,
    cache: &Mutex<Cache>,
) -> Result<Option<(Vec<FileStamp>, Outcome)>> {
    let dir = product_dir(symbol)?;
    let mut stamps = Vec::new();
    for entry in fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))? {
        let entry = entry?;
        let Some(day) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.strip_suffix(".parquet"))
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&d| d <= cutoff.through())
        else {
            continue;
        };
        let meta = entry.metadata()?;
        stamps.push((day, meta.modified()?, meta.len()));
    }
    stamps.sort();
    let last = stamps.last().context("no closed daily bar")?.0;
    ensure!(
        !cutoff.exact() || last == cutoff.through(),
        "daily bar {} not written yet",
        cutoff.through()
    );
    if cached == Some(stamps.as_slice()) {
        return Ok(None);
    }
    let mut cache = cache.lock().unwrap_or_else(|p| p.into_inner());
    cache.retain(|day, _| stamps.binary_search_by_key(day, |s| s.0).is_ok());
    for &(day, modified, len) in &stamps {
        if cache
            .get(&day)
            .is_some_and(|(m, l, _)| *m == modified && *l == len)
        {
            continue;
        }
        let path = dir.join(format!("{day}.parquet"));
        let bar = read_bar(&path).with_context(|| format!("read {}", path.display()))?;
        cache.insert(day, (modified, len, bar));
    }
    let bars: Vec<(u32, Input)> = cache
        .iter()
        .map(|(day, (_, _, bar))| (*day, bar.clone()))
        .collect();
    drop(cache);
    let outcome = compute(&bars, rules)?;
    Ok(Some((stamps, outcome)))
}

/// Synchronous check used before a configuration is applied.
pub fn preflight(symbol: &str, rules: &[Rule], cutoff: Cutoff) -> Result<Value> {
    let (_, outcome) =
        load(symbol, rules, cutoff, None, &Mutex::default())?.context("missing daily bars")?;
    let unready: Vec<_> = outcome
        .rules
        .iter()
        .filter(|rule| !rule.ready)
        .map(|rule| rule.id.clone().unwrap_or_else(|| rule.factor.clone()))
        .collect();
    ensure!(
        unready.is_empty(),
        "{symbol} day rules unready: {unready:?}"
    );
    Ok(json!(outcome))
}

type Job = tokio::task::JoinHandle<Result<Option<(Vec<FileStamp>, Outcome)>>>;

#[derive(Default)]
pub struct RuleDaily {
    key: Option<(Vec<Rule>, Cutoff)>,
    job: Option<Job>,
    next: Option<tokio::time::Instant>,
    stamps: Option<Arc<Vec<FileStamp>>>,
    cache: Arc<Mutex<Cache>>,
    outcome: Option<Outcome>,
    error: Option<String>,
}

impl RuleDaily {
    pub fn reset(&mut self) {
        if let Some(job) = self.job.take() {
            job.abort();
        }
        let cache = std::mem::take(&mut self.cache);
        *self = Self {
            cache,
            ..Self::default()
        };
    }
    /// Positions in force on `trading_day`: decided on an earlier day.
    pub fn positions(&self, trading_day: u32) -> Option<Vec<i8>> {
        self.outcome
            .as_ref()
            .filter(|outcome| outcome.signal_day < trading_day)
            .map(|outcome| outcome.rules.iter().map(|rule| rule.position).collect())
    }
    pub fn view(&self) -> Value {
        json!({"outcome": self.outcome, "error": self.error})
    }
    #[cfg(test)]
    pub fn set_outcome(&mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }

    /// Reads off Tokio's worker threads; returns whether a new outcome arrived.
    /// A failed read keeps the last outcome and retries.
    pub async fn poll(&mut self, symbol: &str, rules: &[Rule], cutoff: Cutoff) -> bool {
        let key = (rules.to_vec(), cutoff);
        if self.key.as_ref() != Some(&key) {
            // New rules restart the replay; the parsed files stay cached.
            let previous_rules = self.key.as_ref().map(|(r, _)| r.clone());
            if let Some(job) = self.job.take() {
                job.abort();
            }
            self.next = None;
            self.stamps = None;
            if previous_rules.as_deref() != Some(rules) {
                self.outcome = None;
            }
            self.key = Some(key);
        }
        let mut changed = false;
        let now = tokio::time::Instant::now();
        if let Some(task) = self.job.take_if(|t| t.is_finished()) {
            match task.await.context("day rule task stopped").and_then(|r| r) {
                Ok(value) => {
                    if let Some((stamps, outcome)) = value {
                        changed = self.outcome.as_ref() != Some(&outcome);
                        self.stamps = Some(Arc::new(stamps));
                        self.outcome = Some(outcome);
                    }
                    self.error = None;
                    self.next = Some(now + Duration::from_secs(60));
                }
                Err(e) => {
                    self.error = Some(format!("{e:#}"));
                    self.next = Some(now + Duration::from_secs(10));
                }
            }
        }
        if self.job.is_none() && self.next.is_none_or(|t| now >= t) {
            let symbol = symbol.to_owned();
            let rules = rules.to_vec();
            let stamps = self.stamps.clone();
            let cache = self.cache.clone();
            self.job = Some(tokio::task::spawn_blocking(move || {
                load(
                    &symbol,
                    &rules,
                    cutoff,
                    stamps.as_deref().map(Vec::as_slice),
                    &cache,
                )
            }));
        }
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(factor: &str, sign: i8, nq: &str) -> Rule {
        Rule {
            symbol: "RB".into(),
            factor: factor.into(),
            id: None,
            sign,
            nq: nq.into(),
            smoothing: None,
        }
    }

    fn bar(i: usize) -> Input {
        let close = 3000.0 + (i as f64 * 0.37).sin() * 80.0 + i as f64;
        Input {
            open: close - 5.0 + (i % 3) as f64 * 4.0,
            high: close + 20.0,
            low: close - 25.0,
            close,
            amount: 1e9,
            small_order: 1e8 * (1.0 + (i as f64 * 0.61).cos() * 0.5),
            ..Input::default()
        }
    }

    #[test]
    fn replay_needs_sixty_raw_values_and_twenty_four_ranks() {
        let bars: Vec<(u32, Input)> = (0..200).map(|i| (20200101 + i as u32, bar(i))).collect();
        let rules = [rule("px_oc_signcorr15", 1, "关")];
        // The first raw value needs 16 bars (15 returns), the z-score 60 raw
        // values (bar 75) and the quantile 24 z-scores (bar 98).
        assert!(compute(&bars[..15], &rules).unwrap().rules[0].raw.is_none());
        assert!(compute(&bars[..16], &rules).unwrap().rules[0].raw.is_some());
        assert!(compute(&bars[..74], &rules).unwrap().rules[0].z.is_none());
        assert!(compute(&bars[..75], &rules).unwrap().rules[0].z.is_some());
        assert!(!compute(&bars[..97], &rules).unwrap().rules[0].ready);
        let outcome = compute(&bars[..98], &rules).unwrap();
        assert!(outcome.rules[0].ready);
        assert_eq!(outcome.signal_day, 20200198);
    }

    #[test]
    fn a_short_rule_negates_the_raw_value_before_ranking() {
        let bars: Vec<(u32, Input)> = (0..200).map(|i| (20200101 + i as u32, bar(i))).collect();
        let long = compute(&bars, &[rule("px_oc_signcorr15", 1, "关")]).unwrap();
        let short = compute(&bars, &[rule("px_oc_signcorr15", -1, "关")]).unwrap();
        assert_eq!(long.rules[0].raw, short.rules[0].raw);
        let (z_long, z_short) = (long.rules[0].z.unwrap(), short.rules[0].z.unwrap());
        assert!((z_long + z_short).abs() < 1e-12);
    }

    #[test]
    fn positions_apply_only_after_their_signal_day() {
        let mut daily = RuleDaily::default();
        daily.set_outcome(Outcome {
            signal_day: 20261214,
            bars: 1,
            rules: vec![RuleState {
                factor: "px_oc_signcorr15".into(),
                id: None,
                raw: None,
                z: None,
                quantile: None,
                ready: true,
                long_gate: true,
                short_gate: true,
                position: -1,
            }],
        });
        assert_eq!(daily.positions(20261214), None);
        assert_eq!(daily.positions(20261215), Some(vec![-1]));
    }

    #[test]
    fn validation_accepts_only_daily_new_library_rules() {
        assert!(validate("RB", &[rule("px_oc_signcorr15", 1, "关")]).is_ok());
        assert!(validate("RB", &[rule("sr_cb388dfcc7", -1, "0.50/0.50")]).is_ok());
        assert!(validate("RB", &[rule("baseline_037", 1, "关")]).is_err());
        assert!(validate("HC", &[rule("px_oc_signcorr15", 1, "关")]).is_err());
        assert!(validate(
            "RB",
            &[
                rule("px_oc_signcorr15", 1, "关"),
                rule("px_oc_signcorr15", -1, "关")
            ]
        )
        .is_err());
    }
}
