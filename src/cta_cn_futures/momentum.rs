//! One fractional day vote per product. Prices and volume come from native
//! contracts only. The signal date is the last closed day, never the session
//! earning the return.
use super::{config::Config, history::Dominant};
use anyhow::{ensure, Context, Result};
use polars::prelude::{DataType, ParquetReader, SerReader};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::BufReader,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

const HOLD: usize = 5;
const Z_WINDOW: usize = 48;
const MIN_REAL: usize = 24;
const VOLUME_WINDOW: usize = 20;
const LISTING_MASK: usize = 120;
const RUBBER: [&str; 3] = ["RU", "NR", "BR"];

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DayConfig {
    pub enabled: bool,
    /// The fractional momentum vote; absent when the day has only rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factor: Option<Factor>,
    /// New-library rules on the daily HFQ bar, one vote each.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<super::config::Rule>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum Factor {
    #[serde(rename = "behavioral_mom_20d")]
    Behavioral,
    #[serde(rename = "ts_mom_3d")]
    Black,
    #[serde(rename = "ts_mom_40d")]
    Oils,
    #[serde(rename = "robust_mom_10d")]
    Rubber,
}

impl Factor {
    pub fn supports(self, symbol: &str) -> bool {
        match self {
            Self::Behavioral => symbol == "V",
            Self::Black => matches!(symbol, "RB" | "HC" | "J" | "JM" | "FG" | "AO" | "SF" | "SM"),
            Self::Oils => matches!(symbol, "A" | "B" | "M" | "Y" | "OI" | "RM"),
            Self::Rubber => RUBBER.contains(&symbol),
        }
    }

    fn window(self) -> usize {
        match self {
            Self::Behavioral => 20,
            Self::Black => 3,
            Self::Oils => 40,
            Self::Rubber => 10,
        }
    }
}

#[derive(Default)]
struct Contract {
    lots: f64,
    priced_lots: f64,
    turnover: f64,
}
impl Contract {
    fn add(&mut self, vol: f64, px: Option<f64>) {
        if !vol.is_finite() || vol <= 0.0 {
            return;
        }
        self.lots += vol;
        if let Some(px) = px.filter(|p| p.is_finite() && *p > 0.0) {
            self.priced_lots += vol;
            self.turnover += vol * px;
        }
    }
    fn price(&self) -> Option<f64> {
        let px = self.turnover / self.priced_lots;
        (px.is_finite() && px > 0.0).then_some(px)
    }
}
type Contracts = BTreeMap<String, Contract>;

fn product_dir(symbol: &str) -> Result<PathBuf> {
    let venue = cn_futures_core::segments::exchange_of(symbol)
        .with_context(|| format!("no minute venue for {symbol}"))?;
    let root = std::env::var_os("CTA_MINUTE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min")
        });
    Ok(root.join(venue).join(symbol))
}

fn read_day(path: &Path) -> Result<Contracts> {
    let frame = ParquetReader::new(BufReader::new(fs::File::open(path)?))
        .with_columns(Some(vec![
            "contract_id".into(),
            "volume".into(),
            "vwap".into(),
        ]))
        .finish()?;
    let names = frame.column("contract_id")?.cast(&DataType::String)?;
    let volume = frame.column("volume")?.cast(&DataType::Float64)?;
    let vwap = frame.column("vwap")?.cast(&DataType::Float64)?;
    let mut contracts = Contracts::new();
    for ((name, vol), px) in names.str()?.into_iter().zip(volume.f64()?).zip(vwap.f64()?) {
        if let (Some(name), Some(vol)) = (name, vol) {
            contracts.entry(name.to_owned()).or_default().add(vol, px);
        }
    }
    Ok(contracts)
}

fn holder_return(previous: &Contracts, today: &Contracts) -> Option<f64> {
    // Contract ID breaks a volume tie deterministically.
    let (main, contract) = previous
        .iter()
        .max_by(|a, b| a.1.lots.total_cmp(&b.1.lots).then_with(|| b.0.cmp(a.0)))?;
    let r = today.get(main)?.price()? / contract.price()? - 1.0;
    r.is_finite().then_some(r)
}

#[derive(Default, Clone, Copy)]
struct Row {
    holder: Option<f64>,
    lots: Option<f64>,
}

fn read_rows(dir: &Path, dates: &[u32]) -> Result<Vec<Row>> {
    let mut previous = Contracts::new();
    let mut rows = Vec::with_capacity(dates.len());
    for day in dates {
        let path = dir.join(format!("{day}.parquet"));
        if !path.try_exists()? {
            rows.push(Row::default());
            previous.clear();
            continue;
        }
        let contracts = read_day(&path).with_context(|| format!("read {}", path.display()))?;
        rows.push(Row {
            holder: holder_return(&previous, &contracts),
            lots: Some(contracts.values().map(|c| c.lots).sum()),
        });
        previous = contracts;
    }
    Ok(rows)
}

fn rank_z(value: f64, returns: impl Iterator<Item = f64>) -> Option<f64> {
    let (mut n, mut less, mut equal) = (0, 0, 0);
    for r in returns {
        n += 1;
        less += i32::from(r < value);
        equal += i32::from(r == value);
    }
    if n < 2 {
        return None;
    }
    let rank = f64::from(less) + f64::from(equal + 1) / 2.0;
    let n = f64::from(n);
    Some((rank - (n + 1.0) / 2.0) / ((n + 1.0) * (n - 1.0) / 12.0).sqrt())
}

fn raw(factor: Factor, values: &[Option<f64>]) -> Option<f64> {
    let window = values.get(values.len().checked_sub(factor.window())?..)?;
    // V is the entire chemical universe, so its volatility cannot be below
    // the cross-sectional median. No reversal is possible.
    let value = if factor == Factor::Rubber {
        window.iter().copied().sum::<Option<f64>>()? / factor.window() as f64
    } else {
        window
            .iter()
            .try_fold(0.0, |sum, r| Some(sum + (*r)?.max(-0.999).ln_1p()))?
            .exp_m1()
    };
    value.is_finite().then_some(value)
}

fn zscore(history: &[Option<f64>]) -> Option<f64> {
    let window = &history[history.len().saturating_sub(Z_WINDOW)..];
    let mut real = window.iter().flatten().copied();
    let latest = real.next_back()?;
    let count = real.clone().count() + 1;
    if count < MIN_REAL {
        return None;
    }
    // Centre on the last real observation so a constant window has zero variance.
    let delta = real.clone().map(|x| x - latest).sum::<f64>() / count as f64;
    let ss = delta * delta + real.map(|x| (x - latest - delta).powi(2)).sum::<f64>();
    let z = -delta / (ss / (count - 1) as f64).sqrt();
    z.is_finite().then_some(z)
}

#[derive(Clone, Debug, Serialize)]
pub struct Vote {
    pub signal_day: u32,
    pub raw: Option<f64>,
    pub z: Option<f64>,
    pub signals: Vec<Option<i8>>,
    pub position: Option<f64>,
}

fn calculate(
    factor: Factor,
    signal_day: u32,
    rows: &[Row],
    peers: &[Vec<Row>],
    new_listing: bool,
) -> Vote {
    let mut values = Vec::new();
    let mut inputs = Vec::new();
    let mut valid_returns = 0;
    for (i, row) in rows.iter().enumerate() {
        valid_returns += usize::from(row.holder.is_some());
        values.push(if factor == Factor::Rubber {
            row.holder.and_then(|r| {
                rank_z(
                    r,
                    std::iter::once(r).chain(peers.iter().filter_map(|p| p[i].holder)),
                )
            })
        } else {
            row.holder
        });
        let thick = i + 1 >= VOLUME_WINDOW
            && rows[i + 1 - VOLUME_WINDOW..=i]
                .iter()
                .map(|r| r.lots)
                .sum::<Option<f64>>()
                .is_some_and(|lots| lots >= 10_000.0 * VOLUME_WINDOW as f64);
        inputs.push(if thick && (!new_listing || valid_returns > LISTING_MASK) {
            raw(factor, &values)
        } else {
            None
        });
    }
    let signals: Vec<_> = (rows.len().saturating_sub(HOLD)..rows.len())
        .map(|i| zscore(&inputs[..=i]).map(|z| i8::from(z > 0.0) - i8::from(z < 0.0)))
        .collect();
    let position = if signals.len() == HOLD {
        signals
            .iter()
            .copied()
            .sum::<Option<i8>>()
            .map(|sum| f64::from(sum) / HOLD as f64)
    } else {
        None
    };
    Vote {
        signal_day,
        raw: inputs.last().copied().flatten(),
        z: zscore(&inputs),
        signals,
        position,
    }
}

// During the break the REST source can still name the just-closed session.
// Warm its next-session vote, but never apply it to the same trading day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cutoff {
    through: u32,
    exact: bool,
}
impl Cutoff {
    /// The newest closed day a signal may come from.
    pub fn through(&self) -> u32 {
        self.through
    }
    /// Whether that day must already be on file.
    pub fn exact(&self) -> bool {
        self.exact
    }
    pub fn for_market(main: &Dominant) -> Self {
        let local = chrono::Utc::now() + chrono::Duration::hours(8);
        let date = local
            .format("%Y%m%d")
            .to_string()
            .parse::<u32>()
            .unwrap_or_default();
        let source = main.source_trading_day;
        if source < main.trading_day
            || source < date
            || (source == date && chrono::Timelike::hour(&local) >= 16)
        {
            Self {
                through: source,
                exact: true,
            }
        } else {
            Self {
                through: main.trading_day.saturating_sub(1),
                exact: false,
            }
        }
    }
}

#[derive(PartialEq, Eq)]
struct Stamp(Vec<(u32, Vec<Option<SystemTime>>)>);

fn load(
    symbol: &str,
    factor: Factor,
    cutoff: Cutoff,
    cached: Option<&Stamp>,
) -> Result<Option<(Stamp, Vote)>> {
    let mut dirs = vec![product_dir(symbol)?];
    if factor == Factor::Rubber {
        for peer in RUBBER.into_iter().filter(|&s| s != symbol) {
            dirs.push(product_dir(peer)?);
        }
    }
    // File dates only: a missing product day must not splice two returns or
    // shrink a 48-session window. RB and V supply the common session calendar.
    let mut dates = BTreeSet::new();
    for dir in dirs
        .iter()
        .cloned()
        .chain([product_dir("RB")?, product_dir("V")?])
        .collect::<BTreeSet<_>>()
    {
        for entry in fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))? {
            let name = entry?.file_name();
            if let Some(day) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".parquet"))
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|&d| d <= cutoff.through)
            {
                dates.insert(day);
            }
        }
    }
    let signal_day = *dates
        .last()
        .context("no closed day on native minute tape")?;
    ensure!(
        !cutoff.exact || signal_day == cutoff.through,
        "missing closed day {}",
        cutoff.through
    );
    // The supplied universe has exactly two post-2021-01-10 listings. Count
    // actual returns, including enough preceding returns to exhaust the mask.
    let first = match symbol {
        "AO" => Some(20230620),
        "BR" => Some(20230731),
        _ => None,
    };
    let lookback = Z_WINDOW + HOLD - 1 + factor.window().max(VOLUME_WINDOW);
    let dates: Vec<_> = dates.into_iter().collect();
    let mut start = dates
        .len()
        .saturating_sub(lookback + if first.is_some() { LISTING_MASK } else { 0 });
    loop {
        let chosen = &dates[start..];
        let mut stamp = Stamp(Vec::with_capacity(chosen.len()));
        for &day in chosen {
            let mut times = Vec::new();
            for dir in &dirs {
                let path = dir.join(format!("{day}.parquet"));
                times.push(match fs::metadata(&path) {
                    Ok(meta) => Some(meta.modified()?),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && day != signal_day => None,
                    Err(e) => return Err(e).with_context(|| format!("stat {}", path.display())),
                });
            }
            stamp.0.push((day, times));
        }
        if cached == Some(&stamp) {
            return Ok(None);
        }
        let rows = read_rows(&dirs[0], chosen)?;
        if first.is_some_and(|d| chosen[0] >= d)
            && start > 0
            && rows[..rows.len().saturating_sub(lookback - 1)]
                .iter()
                .filter(|r| r.holder.is_some())
                .count()
                < LISTING_MASK
        {
            start = start.saturating_sub(LISTING_MASK);
            continue;
        }
        let peers = dirs[1..]
            .iter()
            .map(|dir| read_rows(dir, chosen))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Some((
            stamp,
            calculate(factor, signal_day, &rows, &peers, first.is_some()),
        )));
    }
}

pub fn preflight(cfg: &Config, main: &Dominant) -> Result<Value> {
    let day = cfg.day.as_ref().context("missing day configuration")?;
    let cutoff = Cutoff::for_market(main);
    let mut view = json!({"enabled":true,"factor":day.factor,"factor_ready":true});
    if let Some(factor) = day.factor {
        let (_, vote) = load(&cfg.symbol, factor, cutoff, None)?.context("missing day history")?;
        ensure!(
            vote.position.is_some(),
            "{} day vote unready: {vote:?}",
            cfg.symbol
        );
        view["vote"] = json!(vote);
    }
    if !day.rules.is_empty() {
        view["rules"] = super::day_rules::preflight(&cfg.symbol, &day.rules, cutoff)?;
    }
    Ok(view)
}

type Job = tokio::task::JoinHandle<Result<Option<(Stamp, Vote)>>>;

#[derive(Default)]
pub struct Daily {
    key: Option<(Factor, Cutoff)>,
    job: Option<Job>,
    next: Option<tokio::time::Instant>,
    stamp: Option<std::sync::Arc<Stamp>>,
    vote: Option<Vote>,
    error: Option<String>,
    pub pending: bool,
    trading_day: u32,
    /// What the configuration asks for: the momentum vote, the rules.
    wants: (bool, bool),
    rules: super::day_rules::RuleDaily,
}

impl Daily {
    pub fn reset(&mut self) {
        self.reset_vote();
        self.rules.reset();
        self.pending = false;
        self.trading_day = 0;
        self.wants = (false, false);
    }
    fn reset_vote(&mut self) {
        if let Some(job) = self.job.take() {
            job.abort();
        }
        self.key = None;
        self.next = None;
        self.stamp = None;
        self.vote = None;
        self.error = None;
    }

    /// Every configured part has a decision from an earlier day.
    pub fn applicable(&self) -> bool {
        let (vote, rules) = self.wants;
        (vote || rules)
            && (!vote
                || self
                    .vote
                    .as_ref()
                    .is_some_and(|v| v.signal_day < self.trading_day))
            && (!rules || self.rules.positions(self.trading_day).is_some())
    }
    /// The rules' positions in force today (empty without rules).
    pub fn rule_positions(&self) -> Vec<i8> {
        if !self.wants.1 {
            return Vec::new();
        }
        self.rules.positions(self.trading_day).unwrap_or_default()
    }
    pub fn position(&self) -> Option<f64> {
        self.vote
            .as_ref()
            .filter(|v| v.signal_day < self.trading_day)?
            .position
    }
    pub fn view(&self, cfg: &Config, live: bool) -> Value {
        let day = cfg.day.as_ref();
        json!({"enabled":day.is_some_and(|d| d.enabled),"trading":cfg.trades_day(),
            "factor":day.and_then(|d| d.factor), "factor_ready":self.vote.as_ref().is_some_and(|v| v.position.is_some()),
            "live_ready":live && self.applicable(),"vote":self.vote,"error":self.error,
            "rules":day.map(|d| &d.rules),"rule_state":self.rules.view(),
            "rule_positions":self.rules.positions(self.trading_day)})
    }

    // All directory scans, metadata checks and Parquet reads stay off Tokio's
    // two worker threads. Retry failed reads without reusing a prior day's vote.
    pub async fn poll(&mut self, cfg: &Config, main: &Dominant) {
        let Some(day) = cfg.day.as_ref().filter(|_| cfg.trades_day()) else {
            self.reset();
            return;
        };
        let cutoff = Cutoff::for_market(main);
        self.wants = (day.factor.is_some(), !day.rules.is_empty());
        if self.trading_day != main.trading_day {
            self.trading_day = main.trading_day;
            self.pending = true;
        }
        if day.rules.is_empty() {
            self.rules.reset();
        } else if self.rules.poll(&cfg.symbol, &day.rules, cutoff).await {
            self.pending = true;
        }
        let Some(factor) = day.factor else {
            self.reset_vote();
            return;
        };
        let key = (factor, cutoff);
        if self.key != Some(key) {
            self.reset_vote();
            self.key = Some(key);
        }
        let now = tokio::time::Instant::now();
        if let Some(task) = self.job.take_if(|t| t.is_finished()) {
            let result = task.await.context("day task stopped").and_then(|r| r);
            match result {
                Ok(value) => {
                    if let Some((stamp, vote)) = value {
                        self.pending = true;
                        self.stamp = Some(std::sync::Arc::new(stamp));
                        self.vote = Some(vote);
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
            let symbol = cfg.symbol.clone();
            let stamp = self.stamp.clone();
            self.job = Some(tokio::task::spawn_blocking(move || {
                load(&symbol, factor, cutoff, stamp.as_deref())
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cta_cn_futures::{
        engine::{Engine, Ledger},
        extras::Extras,
        summary,
    };

    #[test]
    fn price_and_roll_use_yesterdays_busiest_native_contract() {
        let mut prev = Contracts::new();
        let a = prev.entry("a".into()).or_default();
        a.add(1., Some(4.));
        a.add(3., Some(12.));
        a.add(4., Some(0.));
        a.add(0., Some(99.));
        assert_eq!(a.price(), Some(10.));
        assert_eq!(a.lots, 8.);
        prev.entry("b".into()).or_default().add(6., Some(100.));
        let mut today = Contracts::new();
        today.entry("b".into()).or_default().add(100., Some(70.));
        assert_eq!(holder_return(&prev, &today), None);
        today.entry("a".into()).or_default().add(2., Some(15.));
        assert_eq!(holder_return(&prev, &today), Some(0.5));
    }

    #[test]
    fn z_uses_only_real_values_and_fills_only_the_numerator() {
        let mut values: Vec<_> = (1..=24).map(|x| Some(x as f64)).collect();
        assert_eq!(zscore(&values[..23]), None);
        values.extend([None; 24]);
        assert!((zscore(&values).unwrap() - 11.5 / 50_f64.sqrt()).abs() < 1e-12);
        values.push(None);
        assert_eq!(zscore(&values), None);
        assert_eq!(zscore(&[Some(0.01); 48]), None);
        assert_eq!(
            zscore(&[vec![Some(-1.); 12], vec![Some(1.); 12], vec![Some(0.)]].concat()),
            Some(0.)
        );
    }

    #[test]
    fn positive_compounds_can_have_negative_z_and_require_five_signs() {
        let rows: Vec<_> = (0..90)
            .map(|i| Row {
                holder: Some(0.1 - i as f64 * 0.001),
                lots: Some(10_000.),
            })
            .collect();
        let vote = calculate(Factor::Black, 1, &rows, &[], false);
        assert!(vote.raw.unwrap() > 0.0);
        assert_eq!(vote.position, Some(-1.));
        assert_eq!(
            calculate(Factor::Oils, 1, &rows[..66], &[], false).position,
            None
        );
        assert_eq!(
            calculate(Factor::Oils, 1, &rows[..67], &[], false).position,
            Some(-1.)
        );
        assert_eq!(
            calculate(Factor::Behavioral, 1, &rows, &[], false).position,
            Some(-1.)
        );
        assert!(raw(Factor::Black, &[Some(-1.), Some(0.), Some(0.)])
            .is_some_and(|v| (v + 0.999).abs() < 1e-12));
        assert_eq!(raw(Factor::Black, &[Some(1.), None, Some(1.)]), None);
    }

    #[test]
    fn listing_counts_only_returns_and_thin_raw_is_missing_before_z() {
        let mut rows: Vec<_> = (0..150)
            .map(|i| Row {
                holder: Some(i as f64 / 1000.),
                lots: Some(10_000.),
            })
            .collect();
        rows[1].holder = None;
        assert_eq!(
            calculate(Factor::Black, 1, &rows[..121], &[], true).raw,
            None
        );
        assert!(calculate(Factor::Black, 1, &rows[..122], &[], true)
            .raw
            .is_some());
        rows[149].lots = Some(9_999.);
        let vote = calculate(Factor::Black, 1, &rows, &[], true);
        assert_eq!(vote.raw, None);
        assert_eq!(vote.position, Some(1.));
    }

    #[test]
    fn rubber_average_ties_missing_returns_and_complete_smoothing() {
        assert_eq!(rank_z(1., [1.].into_iter()), None);
        assert_eq!(rank_z(2., [1., 2.].into_iter()), Some(1.));
        assert!(
            (rank_z(1., [1., 1., 2.].into_iter()).unwrap() + 0.5 / (2_f64 / 3.).sqrt()).abs()
                < 1e-12
        );
        let rows = vec![
            Row {
                holder: Some(2.),
                lots: Some(20_000.)
            };
            30
        ];
        let mut peers = vec![
            vec![
                Row {
                    holder: Some(1.),
                    lots: None
                };
                30
            ],
            vec![Row::default(); 30],
        ];
        assert_eq!(
            calculate(Factor::Rubber, 1, &rows, &peers, false).raw,
            Some(1.)
        );
        peers[0][20].holder = None;
        assert_eq!(calculate(Factor::Rubber, 1, &rows, &peers, false).raw, None);
    }

    #[test]
    fn preview_never_votes_in_its_signal_session_and_is_one_fractional_vote_afterward() {
        let mut cfg: Config = serde_json::from_str(include_str!(
            "../../tests/fixtures/cta_cn_futures_legacy.json"
        ))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        cfg.data_directory = dir.path().into();
        cfg.rules.truncate(1);
        let engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let mut extras = Extras::new(&cfg).unwrap();
        extras.day.vote = Some(Vote {
            signal_day: 20261211,
            raw: None,
            z: None,
            signals: vec![],
            position: Some(0.6),
        });
        extras.day.trading_day = 20261211;
        assert_eq!(summary::mean(&engine, &extras), Some(0.));
        extras.day.trading_day = 20261214;
        assert_eq!(summary::mean(&engine, &extras), Some(0.3));
        extras.day.reset();
        assert_eq!(summary::mean(&engine, &extras), Some(0.));
    }

    #[test]
    fn each_new_library_day_rule_is_one_vote_from_the_next_trading_day() {
        let mut cfg: Config = serde_json::from_str(include_str!(
            "../../tests/fixtures/cta_cn_futures_legacy.json"
        ))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        cfg.data_directory = dir.path().into();
        cfg.rules.truncate(1);
        let engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let mut extras = Extras::new(&cfg).unwrap();
        extras.day.wants = (true, true);
        extras.day.vote = Some(Vote {
            signal_day: 20261211,
            raw: None,
            z: None,
            signals: vec![],
            position: Some(0.6),
        });
        let state = |position| super::super::day_rules::RuleState {
            factor: "px_oc_signcorr15".into(),
            id: None,
            raw: None,
            z: None,
            quantile: None,
            ready: true,
            long_gate: true,
            short_gate: true,
            position,
        };
        extras
            .day
            .rules
            .set_outcome(super::super::day_rules::Outcome {
                signal_day: 20261214,
                bars: 1,
                rules: vec![state(-1), state(-1)],
            });
        extras.day.trading_day = 20261214;
        // The rules decided on 20261214 wait for the next trading day.
        assert!(!extras.day.applicable());
        assert_eq!(summary::mean(&engine, &extras), Some(0.3));
        extras.day.trading_day = 20261215;
        assert!(extras.day.applicable());
        // The hourly factor (0), the momentum vote (0.6) and two rules (-1, -1).
        assert!((summary::mean(&engine, &extras).unwrap() - (0.6 - 2.) / 4.).abs() < 1e-12);
    }

    #[test]
    fn a_product_decided_by_the_day_alone_rolls_with_the_dominant() {
        let mut cfg: Config = serde_json::from_str(include_str!(
            "../../tests/fixtures/cta_cn_futures_legacy.json"
        ))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        cfg.data_directory = dir.path().into();
        cfg.enabled = false;
        cfg.rules.clear();
        cfg.day = Some(DayConfig {
            enabled: true,
            factor: None,
            rules: vec![super::super::config::Rule {
                symbol: cfg.symbol.clone(),
                factor: "px_oc_signcorr15".into(),
                id: None,
                sign: 1,
                nq: "关".into(),
                smoothing: None,
            }],
        });
        cfg.validate().unwrap();
        let engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let mut extras = Extras::new(&cfg).unwrap();
        extras.day.wants = (false, true);
        let state = super::super::day_rules::RuleState {
            factor: "px_oc_signcorr15".into(),
            id: None,
            raw: None,
            z: None,
            quantile: None,
            ready: true,
            long_gate: true,
            short_gate: true,
            position: -1,
        };
        extras
            .day
            .rules
            .set_outcome(super::super::day_rules::Outcome {
                signal_day: 20261214,
                bars: 1,
                rules: vec![state],
            });
        extras.day.trading_day = 20261215;
        assert!(super::super::summarize(&cfg, &engine, &mut extras, "sn2612").unwrap());
        // The next dominant rolls the short: the old contract goes to zero.
        assert!(super::super::summarize(&cfg, &engine, &mut extras, "sn2701").unwrap());
        let published = super::super::publication::positions(&engine, &extras).unwrap();
        let targets = &published[&format!("{}-summary", cfg.strategy_group().unwrap())].targets;
        assert_eq!(
            targets,
            &BTreeMap::from([
                ("SHFE:sn2612".to_owned(), 0),
                ("SHFE:sn2701".to_owned(), -1)
            ])
        );
        // Off the roster it keeps the contract it holds: a stale hourly ledger
        // (an old intraday decision) never rolls it back.
        let stale = Engine::new(
            &cfg,
            Ledger {
                contract: "sn2611".into(),
                last_decision_ms: 99,
                ..Ledger::default()
            },
        )
        .unwrap();
        cfg.set_active(false);
        extras.set_active(false);
        super::super::summarize(&cfg, &stale, &mut extras, "sn2612").unwrap();
        let published = super::super::publication::positions(&stale, &extras).unwrap();
        let targets = &published[&format!("{}-summary", cfg.strategy_group().unwrap())].targets;
        assert_eq!(
            targets.keys().collect::<Vec<_>>(),
            ["SHFE:sn2612", "SHFE:sn2701"]
        );
    }
}
