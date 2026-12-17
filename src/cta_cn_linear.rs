//! `cn-futures-cross-sectional-01`: cross-sectional term-structure positions for the
//! ten black-sector products. Purely end-of-day: each closed trading day's
//! native minute tape yields per-contract daily prices, five raw factors,
//! cross-sectional signs and, for the next trading day, one linear position
//! per product: `round(k × Σ factor positions)` lots on yesterday's busiest
//! contract. Nothing is sent to Manager or Exec.
// Series are parallel arrays indexed by factor, product and calendar day.
#![allow(clippy::needless_range_loop)]
use anyhow::{bail, ensure, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use polars::prelude::{DataType, ParquetReader, SerReader};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufReader, Write},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, UNIX_EPOCH},
};

pub mod publication;

pub const NAME: &str = "cn-futures-cross-sectional-01";

static INSTANCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// This worker's instance name: `config.name`, else [`NAME`].
pub fn instance_name() -> &'static str {
    INSTANCE.get().map_or(NAME, String::as_str)
}
const HISTORY_START: u32 = 20200101;
const NEW_LISTING_CUTOFF: u32 = 20210110;
const NEW_LISTING_DAYS: usize = 120;
const VOLUME_WINDOW: usize = 20;
const MIN_VOLUME: f64 = 10_000.0;
const ACTIVE_SHARE: f64 = 0.01;
const HOLD: usize = 5;
const SLIPPAGE_TICKS: f64 = 5.0;
const POLL: Duration = Duration::from_secs(60);

pub struct Product {
    pub code: &'static str,
    pub name: &'static str,
    venue_dir: &'static str,
    pub exchange: &'static str,
    pub tick: f64,
    /// Contract size (exchange specification), for the notional estimate.
    pub multiplier: f64,
}

const fn product(
    code: &'static str,
    name: &'static str,
    venue_dir: &'static str,
    exchange: &'static str,
    tick: f64,
    multiplier: f64,
) -> Product {
    Product {
        code,
        name,
        venue_dir,
        exchange,
        tick,
        multiplier,
    }
}

pub const UNIVERSE: [Product; 10] = [
    product("RB", "螺纹钢", "xsge", "SHFE", 1.0, 10.0),
    product("HC", "热轧卷板", "xsge", "SHFE", 1.0, 10.0),
    product("J", "焦炭", "xdce", "DCE", 0.5, 100.0),
    product("JM", "焦煤", "xdce", "DCE", 0.5, 60.0),
    product("FG", "玻璃", "xzce", "CZCE", 1.0, 20.0),
    product("SA", "纯碱", "xzce", "CZCE", 1.0, 20.0),
    product("AO", "氧化铝", "xsge", "SHFE", 1.0, 20.0),
    product("SH", "烧碱", "xzce", "CZCE", 1.0, 30.0),
    product("SF", "硅铁", "xzce", "CZCE", 2.0, 5.0),
    product("SM", "锰硅", "xzce", "CZCE", 2.0, 5.0),
];
const P: usize = UNIVERSE.len();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Factor {
    NearNext,
    MainSimple20,
    MainSimple60,
    MainLog90,
    NearFarLog90,
}
pub const FACTORS: [Factor; 5] = [
    Factor::NearNext,
    Factor::MainSimple20,
    Factor::MainSimple60,
    Factor::MainLog90,
    Factor::NearFarLog90,
];
const F: usize = FACTORS.len();

impl Factor {
    pub fn id(self) -> &'static str {
        match self {
            Self::NearNext => "near_next",
            Self::MainSimple20 => "main_simple_20d",
            Self::MainSimple60 => "main_simple_60d",
            Self::MainLog90 => "main_log_90d",
            Self::NearFarLog90 => "near_far_log_90d",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::NearNext => "近月次近月",
            Self::MainSimple20 => "主次简单20日",
            Self::MainSimple60 => "主次简单60日",
            Self::MainLog90 => "主次对数90日",
            Self::NearFarLog90 => "近远月对数90日",
        }
    }
}

// ---------------------------------------------------------------- config

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub bind: String,
    /// k per product: lots for one unit of summed factor position.
    pub lots: BTreeMap<String, i64>,
    /// Products switched off: their target is zero, but they stay in the
    /// cross-section that every other product is compared with.
    #[serde(default)]
    pub disabled: BTreeSet<String>,
    /// Instance name shown on the panel; defaults to `cn-futures-cross-sectional-01`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Native Manager account that receives each decision; absent publishes nowhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<publication::Settings>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let cfg: Self =
            serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }
    fn validate(&self) -> Result<()> {
        let want: BTreeSet<_> = UNIVERSE.iter().map(|p| p.code).collect();
        let have: BTreeSet<_> = self.lots.keys().map(String::as_str).collect();
        ensure!(
            want == have,
            "lots must list exactly {:?}, got {:?}",
            want,
            have
        );
        for (code, k) in &self.lots {
            ensure!((0..=1000).contains(k), "lots.{code} must be 0..=1000");
        }
        for code in &self.disabled {
            ensure!(
                want.contains(code.as_str()),
                "disabled: unknown product {code}"
            );
        }
        if let Some(publication) = &self.publication {
            publication.validate()?;
        }
        if let Some(name) = &self.name {
            ensure!(
                name.starts_with("cn-futures-cross-sectional-")
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
                "name must look like cn-futures-cross-sectional-NN"
            );
        }
        Ok(())
    }
    pub fn enabled(&self, code: &str) -> bool {
        !self.disabled.contains(code)
    }
}

// ---------------------------------------------------------------- tape

/// One native contract on one trading day.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ContractDay {
    /// Total traded lots over every minute.
    pub lots: f64,
    /// Lots and turnover of minutes with both volume and VWAP positive.
    pub priced: f64,
    pub turnover: f64,
    /// First valid open of the trading-day file and its minute.
    pub open: Option<f64>,
    pub open_ts: Option<i64>,
}

impl ContractDay {
    pub fn add(&mut self, ts: i64, open: Option<f64>, vol: Option<f64>, vwap: Option<f64>) {
        if let Some(o) = open.filter(|o| o.is_finite() && *o > 0.0) {
            if self.open_ts.is_none_or(|t| ts < t) {
                self.open = Some(o);
                self.open_ts = Some(ts);
            }
        }
        let Some(vol) = vol.filter(|v| v.is_finite() && *v > 0.0) else {
            return;
        };
        self.lots += vol;
        if let Some(px) = vwap.filter(|p| p.is_finite() && *p > 0.0) {
            self.priced += vol;
            self.turnover += vol * px;
        }
    }
    pub fn price(&self) -> Option<f64> {
        let px = self.turnover / self.priced;
        (px.is_finite() && px > 0.0).then_some(px)
    }
}

pub type DayFile = BTreeMap<String, ContractDay>;

fn read_day(path: &Path) -> Result<DayFile> {
    let frame = ParquetReader::new(BufReader::new(fs::File::open(path)?))
        .with_columns(Some(vec![
            "contract_id".into(),
            "ts".into(),
            "open".into(),
            "volume".into(),
            "vwap".into(),
        ]))
        .finish()?;
    let names = frame.column("contract_id")?.cast(&DataType::String)?;
    let ts = frame.column("ts")?.cast(&DataType::Int64)?;
    let open = frame.column("open")?.cast(&DataType::Float64)?;
    let volume = frame.column("volume")?.cast(&DataType::Float64)?;
    let vwap = frame.column("vwap")?.cast(&DataType::Float64)?;
    let mut day = DayFile::new();
    for ((((name, ts), open), vol), px) in names
        .str()?
        .into_iter()
        .zip(ts.i64()?)
        .zip(open.f64()?)
        .zip(volume.f64()?)
        .zip(vwap.f64()?)
    {
        if let (Some(name), Some(ts)) = (name, ts) {
            day.entry(name.to_owned())
                .or_default()
                .add(ts, open, vol, px);
        }
    }
    Ok(day)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct Cached {
    len: u64,
    mtime_ns: u128,
    contracts: DayFile,
}

/// Daily per-contract summaries per product, mirrored to `data/daily/`.
pub struct Tape {
    root: PathBuf,
    cache_dir: Option<PathBuf>,
    days: Vec<BTreeMap<u32, Cached>>,
}

fn minute_root() -> PathBuf {
    std::env::var_os("CTA_MINUTE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min")
        })
}

impl Tape {
    pub fn new(root: PathBuf, cache_dir: Option<PathBuf>) -> Result<Self> {
        let mut days = vec![BTreeMap::new(); P];
        if let Some(dir) = &cache_dir {
            fs::create_dir_all(dir)?;
            for (i, p) in UNIVERSE.iter().enumerate() {
                let path = dir.join(format!("{}.json", p.code));
                match fs::read(&path) {
                    // A corrupt cache is only a cache: rebuild it from the tape.
                    Ok(bytes) => days[i] = serde_json::from_slice(&bytes).unwrap_or_default(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
                }
            }
        }
        Ok(Self {
            root,
            cache_dir,
            days,
        })
    }

    /// Re-read new or rewritten day files. Returns whether anything changed.
    pub fn refresh(&mut self) -> Result<bool> {
        let mut any = false;
        for (i, p) in UNIVERSE.iter().enumerate() {
            let dir = self.root.join(p.venue_dir).join(p.code);
            let mut seen = BTreeSet::new();
            let mut changed = false;
            for entry in fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))? {
                let entry = entry?;
                let Some(day) = entry
                    .file_name()
                    .to_str()
                    .and_then(|s| s.strip_suffix(".parquet"))
                    .and_then(|s| s.parse::<u32>().ok())
                    .filter(|&d| d >= HISTORY_START)
                else {
                    continue;
                };
                seen.insert(day);
                let meta = entry.metadata()?;
                let mtime_ns = meta
                    .modified()?
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos();
                if self.days[i]
                    .get(&day)
                    .is_some_and(|c| c.len == meta.len() && c.mtime_ns == mtime_ns)
                {
                    continue;
                }
                let path = entry.path();
                let contracts =
                    read_day(&path).with_context(|| format!("read {}", path.display()))?;
                self.days[i].insert(
                    day,
                    Cached {
                        len: meta.len(),
                        mtime_ns,
                        contracts,
                    },
                );
                changed = true;
            }
            let before = self.days[i].len();
            self.days[i].retain(|d, _| seen.contains(d));
            changed |= before != self.days[i].len();
            if changed {
                any = true;
                if let Some(dir) = &self.cache_dir {
                    write_atomic(
                        &dir.join(format!("{}.json", p.code)),
                        &serde_json::to_vec(&self.days[i])?,
                    )?;
                }
            }
        }
        Ok(any)
    }

    pub fn product_days(&self) -> Vec<BTreeMap<u32, DayFile>> {
        self.days
            .iter()
            .map(|m| m.iter().map(|(d, c)| (*d, c.contracts.clone())).collect())
            .collect()
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path).with_context(|| format!("rename {}", path.display()))
}

// ---------------------------------------------------------------- dates

fn date(day: u32) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt((day / 10000) as i32, day / 100 % 100, day % 100)
}

/// Delivery reference date (the 15th of the delivery month) of a native
/// contract: `rb2701` / `j2701` are YYMM, CZCE `SA701` is YMM, with the
/// decade taken nearest to the trading day.
pub fn expiry(contract: &str, trading_day: u32) -> Option<NaiveDate> {
    let digits: String = contract
        .chars()
        .skip_while(|c| c.is_ascii_alphabetic())
        .collect();
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (year, month) = match digits.len() {
        4 => (
            2000 + digits[..2].parse::<i32>().ok()?,
            digits[2..].parse().ok()?,
        ),
        3 => {
            let now = (trading_day / 10000) as i32;
            let mut year = now - now % 10 + digits[..1].parse::<i32>().ok()?;
            if year < now - 1 {
                year += 10;
            } else if year > now + 8 {
                year -= 10;
            }
            (year, digits[1..].parse().ok()?)
        }
        _ => return None,
    };
    NaiveDate::from_ymd_opt(year, month, 15)
}

// ---------------------------------------------------------------- per day

/// A contract usable on its trading day: positive price, not past the 15th
/// of its delivery month.
struct Tradable<'a> {
    id: &'a str,
    lots: f64,
    price: f64,
    expiry: NaiveDate,
}

fn tradable(day: u32, contracts: &DayFile) -> Vec<Tradable<'_>> {
    let Some(today) = date(day) else {
        return vec![];
    };
    contracts
        .iter()
        .filter_map(|(id, c)| {
            let expiry = expiry(id, day).filter(|e| today <= *e)?;
            Some(Tradable {
                id,
                lots: c.lots,
                price: c.price()?,
                expiry,
            })
        })
        .collect()
}

fn busiest<'a, 'b>(items: impl Iterator<Item = &'b Tradable<'a>>) -> Option<&'b Tradable<'a>>
where
    'a: 'b,
{
    // Contract ID breaks a volume tie deterministically.
    items.max_by(|a, b| a.lots.total_cmp(&b.lots).then_with(|| b.id.cmp(a.id)))
}

/// The volume leader that tomorrow's orders go to.
pub fn leader(day: u32, contracts: &DayFile) -> Option<String> {
    busiest(tradable(day, contracts).iter()).map(|t| t.id.to_owned())
}

fn annualised(near: &Tradable, far: &Tradable, log: bool) -> Option<f64> {
    let days = (far.expiry - near.expiry).num_days();
    if days <= 0 {
        return None;
    }
    let spread = if log {
        near.price.ln() - far.price.ln()
    } else {
        near.price / far.price - 1.0
    };
    let v = spread * 365.0 / days as f64;
    v.is_finite().then_some(v)
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Spreads {
    pub near_next_log: Option<f64>,
    pub main_simple: Option<f64>,
    pub main_log: Option<f64>,
}

pub fn spreads(day: u32, contracts: &DayFile) -> Spreads {
    let all = tradable(day, contracts);
    let top = contracts.values().map(|c| c.lots).fold(0.0, f64::max);
    let active: Vec<_> = all
        .into_iter()
        .filter(|t| t.lots > 0.0 && t.lots >= ACTIVE_SHARE * top)
        .collect();
    // One contract per delivery month: the busiest.
    let mut months: BTreeMap<NaiveDate, &Tradable> = BTreeMap::new();
    for t in &active {
        months
            .entry(t.expiry)
            .and_modify(|cur| {
                if busiest([*cur, t].into_iter()).is_some_and(|b| b.id == t.id) {
                    *cur = t;
                }
            })
            .or_insert(t);
    }
    let by_expiry: Vec<_> = months.values().copied().collect();
    let near_next_log = match by_expiry.as_slice() {
        [near, far, ..] => annualised(near, far, true),
        _ => None,
    };
    let mut by_volume = by_expiry.clone();
    by_volume.sort_by(|a, b| b.lots.total_cmp(&a.lots).then_with(|| a.id.cmp(b.id)));
    let (main_simple, main_log) = match by_volume.as_slice() {
        [a, b, ..] => {
            let (near, far) = if a.expiry < b.expiry { (a, b) } else { (b, a) };
            (annualised(near, far, false), annualised(near, far, true))
        }
        _ => (None, None),
    };
    Spreads {
        near_next_log,
        main_simple,
        main_log,
    }
}

// ---------------------------------------------------------------- model

fn mean_window(series: &[Option<f64>], end: usize, window: usize) -> Option<f64> {
    let start = (end + 1).checked_sub(window)?;
    let sum = series[start..=end].iter().copied().sum::<Option<f64>>()?;
    Some(sum / window as f64)
}

fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let n = values.len();
    Some(if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) / 2.0
    })
}

/// Mean of the previous five signals; any missing signal voids it.
fn hold(signals: &[Option<i8>]) -> Option<f64> {
    debug_assert_eq!(signals.len(), HOLD);
    let sum = signals
        .iter()
        .map(|s| s.map(i32::from))
        .sum::<Option<i32>>()?;
    Some(f64::from(sum) / HOLD as f64)
}

fn sign(x: f64) -> i8 {
    i8::from(x > 0.0) - i8::from(x < 0.0)
}

/// Every series is indexed by the common calendar.
pub struct Model {
    pub calendar: Vec<u32>,
    pub present: Vec<Vec<bool>>,
    pub leader: Vec<Vec<Option<String>>>,
    /// Contract held on day i: the previous calendar day's leader.
    pub order: Vec<Vec<Option<String>>>,
    pub open: Vec<Vec<Option<f64>>>,
    /// Open-to-next-open return of `order[i]`.
    pub ret: Vec<Vec<Option<f64>>>,
    pub masked: Vec<Vec<bool>>,
    pub volume_ok: Vec<Vec<bool>>,
    /// raw[f][p][i]
    pub raw: Vec<Vec<Vec<Option<f64>>>>,
    /// median[f][i]
    pub median: Vec<Vec<Option<f64>>>,
    pub signal: Vec<Vec<Vec<Option<i8>>>>,
    /// position[f][p][i] held on day i (signals i-5..i-1); index len() is
    /// the next trading day.
    pub position: Vec<Vec<Vec<Option<f64>>>>,
}

impl Model {
    /// `days[p]` maps a trading day to its contracts. The calendar ends at the
    /// last day every product has closed.
    pub fn build(days: &[BTreeMap<u32, DayFile>]) -> Result<Self> {
        ensure!(days.len() == P, "expected {P} products");
        let last_complete = days
            .iter()
            .map(|d| d.keys().next_back().copied().unwrap_or(0))
            .min()
            .unwrap_or(0);
        let calendar: Vec<u32> = days
            .iter()
            .flat_map(|d| d.keys().copied())
            .filter(|&d| d <= last_complete)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        ensure!(!calendar.is_empty(), "no closed trading day on the tape");
        let n = calendar.len();
        let empty = DayFile::new();
        let mut m = Model {
            calendar: calendar.clone(),
            present: vec![vec![false; n]; P],
            leader: vec![vec![None; n]; P],
            order: vec![vec![None; n]; P],
            open: vec![vec![None; n]; P],
            ret: vec![vec![None; n]; P],
            masked: vec![vec![false; n]; P],
            volume_ok: vec![vec![false; n]; P],
            raw: vec![vec![vec![None; n]; P]; F],
            median: vec![vec![None; n]; F],
            signal: vec![vec![vec![None; n]; P]; F],
            position: vec![vec![vec![None; n + 1]; P]; F],
        };
        for p in 0..P {
            let day = |i: usize| days[p].get(&calendar[i]);
            let mut lots = vec![None; n];
            let mut near_next = vec![None; n];
            let mut simple = vec![None; n];
            let mut log = vec![None; n];
            for i in 0..n {
                let Some(contracts) = day(i) else { continue };
                m.present[p][i] = true;
                lots[i] = Some(contracts.values().map(|c| c.lots).sum::<f64>());
                m.leader[p][i] = leader(calendar[i], contracts);
                let s = spreads(calendar[i], contracts);
                near_next[i] = s.near_next_log;
                simple[i] = s.main_simple;
                log[i] = s.main_log;
                if i > 0 {
                    m.order[p][i] = m.leader[p][i - 1].clone();
                }
                m.open[p][i] = m.order[p][i].as_ref().and_then(|c| contracts.get(c)?.open);
            }
            for i in 0..n.saturating_sub(1) {
                let (Some(c), Some(o)) = (&m.order[p][i], m.open[p][i]) else {
                    continue;
                };
                let next = day(i + 1).unwrap_or(&empty).get(c).and_then(|c| c.open);
                m.ret[p][i] = next.map(|x| x / o - 1.0).filter(|r| r.is_finite());
            }
            // New listings: products whose first open-to-open return is after
            // the cutoff have no raw factors through their 120th return day.
            let returns: Vec<usize> = (0..n).filter(|&i| m.ret[p][i].is_some()).collect();
            if returns
                .first()
                .is_some_and(|&i| calendar[i] > NEW_LISTING_CUTOFF)
            {
                let through = returns.get(NEW_LISTING_DAYS - 1).copied().unwrap_or(n);
                for i in 0..n.min(through + 1) {
                    m.masked[p][i] = true;
                }
            }
            for i in 0..n {
                m.volume_ok[p][i] =
                    mean_window(&lots, i, VOLUME_WINDOW).is_some_and(|v| v >= MIN_VOLUME);
                if !m.volume_ok[p][i] || m.masked[p][i] {
                    continue;
                }
                let values = [
                    near_next[i],
                    mean_window(&simple, i, 20),
                    mean_window(&simple, i, 60),
                    mean_window(&log, i, 90),
                    mean_window(&near_next, i, 90),
                ];
                for f in 0..F {
                    m.raw[f][p][i] = values[f];
                }
            }
        }
        for f in 0..F {
            for i in 0..n {
                let mut values: Vec<f64> = (0..P).filter_map(|p| m.raw[f][p][i]).collect();
                let Some(med) = median(&mut values) else {
                    continue;
                };
                m.median[f][i] = Some(med);
                for p in 0..P {
                    m.signal[f][p][i] = m.raw[f][p][i].map(|v| sign(v - med));
                }
            }
            for p in 0..P {
                for i in HOLD..=n {
                    m.position[f][p][i] = hold(&m.signal[f][p][i - HOLD..i]);
                }
            }
        }
        Ok(m)
    }

    pub fn signal_day(&self) -> u32 {
        *self.calendar.last().expect("calendar is never empty")
    }

    /// `round(k × Σ_f position)`, missing factor positions count as zero.
    pub fn target_lots(&self, p: usize, i: usize, k: i64) -> (f64, i64) {
        let sum: f64 = (0..F).filter_map(|f| self.position[f][p][i]).sum();
        // Positions are multiples of 0.2: snap before rounding half away from zero.
        let units = (sum * 5.0).round() / 5.0;
        (units, (units * k as f64).round() as i64)
    }

    /// The live view: signals through the last closed day, positions and
    /// contracts for the next trading day.
    pub fn snapshot(&self, cfg: &Config) -> Value {
        let n = self.calendar.len();
        let last = n - 1;
        let window: Vec<u32> = self.calendar[n.saturating_sub(HOLD)..].to_vec();
        let mut products = serde_json::Map::new();
        let mut targets = serde_json::Map::new();
        for (p, prod) in UNIVERSE.iter().enumerate() {
            let k = cfg.lots[prod.code];
            let enabled = cfg.enabled(prod.code);
            let (units, lots) = self.target_lots(p, n, k);
            let lots = if enabled { lots } else { 0 };
            let contract = self.leader[p][last].clone();
            let mut factors = serde_json::Map::new();
            for (f, factor) in FACTORS.iter().enumerate() {
                factors.insert(
                    factor.id().into(),
                    json!({
                        "label": factor.label(),
                        "raw": self.raw[f][p][last],
                        "signals": self.signal[f][p][n.saturating_sub(HOLD)..].to_vec(),
                        "position": self.position[f][p][n],
                    }),
                );
            }
            let market = contract
                .as_ref()
                .map(|c| format!("{}:{}", prod.exchange, c));
            if let Some(market) = &market {
                targets.insert(market.clone(), json!(lots));
            }
            products.insert(
                prod.code.into(),
                json!({
                    "name": prod.name,
                    "k": k,
                    "enabled": enabled,
                    "contract": market,
                    "position_units": units,
                    "target_lots": lots,
                    "present": self.present[p][last],
                    "volume_ok": self.volume_ok[p][last],
                    "new_listing_masked": self.masked[p][last],
                    "factors": factors,
                }),
            );
        }
        let medians: serde_json::Map<_, _> = FACTORS
            .iter()
            .enumerate()
            .map(|(f, factor)| (factor.id().to_owned(), json!(self.median[f][last])))
            .collect();
        json!({
            "name": instance_name(),
            "signal_day": self.signal_day(),
            "signal_days": window,
            "applies_to": "next trading day after signal_day, filled at its first open",
            "medians": medians,
            "targets": targets,
            "products": products,
        })
    }
}

// ---------------------------------------------------------------- replay

pub struct Replay {
    pub calendar: Vec<u32>,
    /// sleeve[f][p][i]: net daily return of one factor on one product.
    pub sleeve: Vec<Vec<Vec<f64>>>,
}

impl Replay {
    pub fn new(m: &Model) -> Self {
        let n = m.calendar.len();
        let mut sleeve = vec![vec![vec![0.0; n]; P]; F];
        for f in 0..F {
            for (p, prod) in UNIVERSE.iter().enumerate() {
                let mut held = 0.0;
                for i in 0..n {
                    let Some(pos) = m.position[f][p][i] else {
                        held = 0.0;
                        continue;
                    };
                    let cost = m.open[p][i]
                        .map_or(0.0, |o| SLIPPAGE_TICKS * prod.tick / o * (pos - held).abs());
                    sleeve[f][p][i] = pos * m.ret[p][i].unwrap_or(0.0) - cost;
                    held = pos;
                }
            }
        }
        Self {
            calendar: m.calendar.clone(),
            sleeve,
        }
    }

    /// Equal weight across products of each product's factor mean, which
    /// equals the mean of all 50 sleeves.
    pub fn combo(&self) -> Vec<f64> {
        (0..self.calendar.len())
            .map(|i| {
                (0..P)
                    .map(|p| (0..F).map(|f| self.sleeve[f][p][i]).sum::<f64>() / F as f64)
                    .sum::<f64>()
                    / P as f64
            })
            .collect()
    }
}

fn stats(returns: &[f64]) -> Value {
    let n = returns.len().max(1) as f64;
    let mean = returns.iter().sum::<f64>() / n;
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0).max(1.0);
    let (mut cum, mut peak, mut dd) = (0.0_f64, 0.0_f64, 0.0_f64);
    for r in returns {
        cum += r;
        peak = peak.max(cum);
        dd = dd.min(cum - peak);
    }
    json!({
        "days": returns.len(),
        "cumulative": cum,
        "annual_return": mean * 243.0,
        "annual_vol": var.sqrt() * 243_f64.sqrt(),
        "sharpe": mean / var.sqrt() * 243_f64.sqrt(),
        "max_drawdown": dd,
    })
}

fn write_replay(m: &Model, dir: &Path) -> Result<Value> {
    fs::create_dir_all(dir)?;
    let replay = Replay::new(m);
    let combo = replay.combo();
    let mut out = String::from("date,combo");
    for p in &UNIVERSE {
        out += &format!(",{}", p.code);
    }
    out.push('\n');
    for (i, day) in m.calendar.iter().enumerate() {
        out += &format!("{day},{:.10}", combo[i]);
        for p in 0..P {
            let v = (0..F).map(|f| replay.sleeve[f][p][i]).sum::<f64>() / F as f64;
            out += &format!(",{v:.10}");
        }
        out.push('\n');
    }
    fs::write(dir.join("combo.csv"), out)?;
    let opt = |v: Option<f64>| v.map(|v| format!("{v:.12}")).unwrap_or_default();
    let mut out =
        String::from("date,symbol,factor,raw,median,signal,position,contract,open,ret,sleeve\n");
    for i in 0..m.calendar.len() {
        for (p, prod) in UNIVERSE.iter().enumerate() {
            for (f, factor) in FACTORS.iter().enumerate() {
                out += &format!(
                    "{},{},{},{},{},{},{},{},{},{},{:.12}\n",
                    m.calendar[i],
                    prod.code,
                    factor.id(),
                    opt(m.raw[f][p][i]),
                    opt(m.median[f][i]),
                    m.signal[f][p][i].map(|s| s.to_string()).unwrap_or_default(),
                    opt(m.position[f][p][i]),
                    m.order[p][i].as_deref().unwrap_or(""),
                    opt(m.open[p][i]),
                    opt(m.ret[p][i]),
                    replay.sleeve[f][p][i],
                );
            }
        }
    }
    fs::write(dir.join("sleeves.csv"), out)?;
    let first = m.position[0][0]
        .iter()
        .position(Option::is_some)
        .unwrap_or(0);
    Ok(
        json!({"from": m.calendar.get(first), "through": m.signal_day(), "combo": stats(&combo[first..])}),
    )
}

// ---------------------------------------------------------------- service

#[derive(Parser)]
#[command(about = "cn-futures-cross-sectional-01 daily cross-sectional term-structure positions")]
struct Args {
    #[arg(long, default_value = "config/cn_futures_cross_sectional_01.json")]
    config: PathBuf,
    #[arg(long, default_value = "data")]
    data_directory: PathBuf,
    /// Compute once, print the live view and exit.
    #[arg(long)]
    once: bool,
    /// Write combo.csv / sleeves.csv into this directory and exit.
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

struct Worker {
    config_path: PathBuf,
    config: Config,
    config_mtime: Option<std::time::SystemTime>,
    config_error: Option<String>,
    data: PathBuf,
    tape: Tape,
    view: Option<Value>,
    published: Option<Value>,
    /// Decision time of `published`.
    published_ms: Option<i64>,
}

impl Worker {
    fn reload_config(&mut self) {
        let mtime = fs::metadata(&self.config_path)
            .and_then(|m| m.modified())
            .ok();
        if mtime == self.config_mtime {
            return;
        }
        self.config_mtime = mtime;
        match Config::load(&self.config_path) {
            Ok(cfg) => {
                if cfg.bind != self.config.bind
                    || cfg.publication != self.config.publication
                    || cfg.name != self.config.name
                {
                    self.config_error = Some("bind or publication changes need a restart".into());
                } else {
                    self.config_error = None;
                }
                if cfg.lots != self.config.lots || cfg.disabled != self.config.disabled {
                    println!(
                        "{}",
                        json!({"event":"config_reloaded",
                            "from":{"lots":self.config.lots,"disabled":self.config.disabled},
                            "to":{"lots":cfg.lots,"disabled":cfg.disabled}})
                    );
                    self.view = None;
                }
                self.config.lots = cfg.lots;
                self.config.disabled = cfg.disabled;
            }
            Err(e) => self.config_error = Some(format!("{e:#}")),
        }
    }

    fn step(&mut self) -> Result<()> {
        self.reload_config();
        let changed = self.tape.refresh()?;
        if !changed && self.view.is_some() {
            return Ok(());
        }
        let days = self.tape.product_days();
        let model = Model::build(&days)?;
        let mut view = model.snapshot(&self.config);
        // The signal day's VWAP of each product's next contract, for the
        // panel's notional estimate.
        let signal_day = model.signal_day();
        for (p, prod) in UNIVERSE.iter().enumerate() {
            let price = model.leader[p][model.calendar.len() - 1]
                .as_ref()
                .and_then(|leader| days[p].get(&signal_day)?.get(leader)?.price());
            view["products"][prod.code]["price"] = json!(price);
        }
        let newest = days
            .iter()
            .filter_map(|d| d.keys().next_back().copied())
            .max()
            .unwrap_or(0);
        let waiting: Vec<_> = UNIVERSE
            .iter()
            .zip(&days)
            .filter(|(_, d)| d.keys().next_back().copied() != Some(newest))
            .map(|(p, _)| p.code)
            .collect();
        view["waiting_for"] = json!(if model.signal_day() < newest {
            json!({"day": newest, "products": waiting})
        } else {
            Value::Null
        });
        let decision = json!({"signal_day": view["signal_day"], "targets": view["targets"],
            "lots": self.config.lots, "disabled": self.config.disabled});
        if self.published.as_ref() != Some(&decision) {
            let decided_ms = now_ms();
            self.published_ms = Some(decided_ms);
            let record = json!({"decided_ms": decided_ms, "decision": decision, "products": view["products"]});
            write_atomic(
                &self.data.join("positions.json"),
                &serde_json::to_vec_pretty(&record)?,
            )?;
            let mut log = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.data.join("positions_history.jsonl"))?;
            writeln!(log, "{}", serde_json::to_string(&record)?)?;
            println!(
                "{}",
                json!({"event":"positions","signal_day":view["signal_day"],"targets":view["targets"]})
            );
            self.published = Some(decision);
        }
        self.view = Some(view);
        Ok(())
    }
}

type Shared = Arc<RwLock<Value>>;

/// Panel writes: one product's switch or k, applied to the config file the
/// worker reloads, then reported back once the worker has recomputed.
struct Writer {
    config_path: PathBuf,
    digest: [u8; 32],
    notify: Arc<tokio::sync::Notify>,
    lock: tokio::sync::Mutex<()>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    symbol: String,
    enabled: Option<bool>,
    lots: Option<i64>,
}

/// The instance's panel credential; created private on first start.
fn access_digest(data: &Path) -> Result<[u8; 32]> {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let path = data.join("config-access-token");
    if !path.exists() {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        write!(
            file,
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        )?;
        file.sync_all()?;
    }
    let meta = fs::symlink_metadata(&path)?;
    ensure!(
        meta.is_file() && meta.permissions().mode() & 0o077 == 0,
        "{} must be a private file",
        path.display()
    );
    let token = fs::read_to_string(&path)?;
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid {}",
        path.display()
    );
    Ok(Sha256::digest(token.as_bytes()).into())
}

fn authorize(digest: &[u8; 32], headers: &axum::http::HeaderMap) -> Result<(), String> {
    use sha2::{Digest, Sha256};
    let header = |name: &str| headers.get(name).and_then(|h| h.to_str().ok());
    if header("sec-fetch-site") == Some("cross-site") {
        return Err("cross-origin writes are forbidden".into());
    }
    if let (Some(origin), Some(host)) = (header("origin"), header("host")) {
        if origin.split("://").nth(1) != Some(host) {
            return Err("cross-origin writes are forbidden".into());
        }
    }
    let token = header("authorization").and_then(|h| h.strip_prefix("Bearer "));
    if token.is_none_or(|t| <[u8; 32]>::from(Sha256::digest(t.as_bytes())) != *digest) {
        return Err("缺少或错误的访问凭据：请先用带 #access= 的面板链接打开一次".into());
    }
    Ok(())
}

impl Writer {
    async fn apply(&self, change: &Change) -> Result<String> {
        let _guard = self.lock.lock().await;
        let mut cfg = Config::load(&self.config_path)?;
        let code = UNIVERSE
            .iter()
            .find(|p| p.code.eq_ignore_ascii_case(&change.symbol))
            .with_context(|| format!("unknown product {}", change.symbol))?
            .code
            .to_owned();
        if let Some(lots) = change.lots {
            cfg.lots.insert(code.clone(), lots);
        }
        match change.enabled {
            Some(true) => {
                cfg.disabled.remove(&code);
            }
            Some(false) => {
                cfg.disabled.insert(code.clone());
            }
            None => {}
        }
        cfg.validate()?;
        let mut text = serde_json::to_string_pretty(&cfg)?;
        text.push('\n');
        write_atomic(&self.config_path, text.as_bytes())?;
        println!(
            "{}",
            json!({"event":"panel_write","symbol":code,"enabled":change.enabled,"lots":change.lots})
        );
        self.notify.notify_one();
        Ok(code)
    }
}

async fn write_config(
    writer: &Writer,
    shared: &Shared,
    headers: &axum::http::HeaderMap,
    change: Change,
) -> (axum::http::StatusCode, Value) {
    use axum::http::StatusCode;
    if let Err(e) = authorize(&writer.digest, headers) {
        return (StatusCode::UNAUTHORIZED, json!({"error": e}));
    }
    let code = match writer.apply(&change).await {
        Ok(code) => code,
        Err(e) => return (StatusCode::BAD_REQUEST, json!({"error": format!("{e:#}")})),
    };
    // The worker reloads and recomputes from cached days well within this wait.
    for _ in 0..100 {
        let v = shared.read().map(|v| v.clone()).unwrap_or(Value::Null);
        let row = &v["products"][code.as_str()];
        let applied = change.enabled.is_none_or(|e| row["enabled"] == json!(e))
            && change.lots.is_none_or(|k| row["k"] == json!(k));
        if applied && v["ready"] == json!(true) {
            if let Some(detail) = product_detail(&v, &code) {
                return (StatusCode::OK, detail);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (
        StatusCode::GATEWAY_TIMEOUT,
        json!({"error": "已写入配置，但 10 秒内未完成重算，请稍后刷新"}),
    )
}

fn signed(v: &Value, digits: usize) -> String {
    v.as_f64()
        .map(|x| format!("{x:+.digits$}"))
        .unwrap_or_else(|| "—".into())
}

/// `/api/products`, in the shape of the 01 panel. The first product sits at
/// the instance root.
fn product_index(view: &Value) -> Value {
    let products: Vec<Value> = UNIVERSE
        .iter()
        .enumerate()
        .map(|(i, p)| {
            json!({"symbol": p.code, "exchange": p.exchange,
                "sector": crate::cta_cn_futures::sectors::label(p.code),
                "enabled": view["products"][p.code]["enabled"].as_bool().unwrap_or(true),
                "valuation": valuation(view, p),
                "path": if i == 0 { String::new() } else { format!("products/{}/", p.code.to_lowercase()) }})
        })
        .collect();
    json!({"name": instance_name(), "products": products,
        "valuation_lots": {"label": "k", "max_per_lot": F, "min": 0, "max": 1000, "write": "config"},
        "valuation_basis": format!("最大手数 = 5 × k（{} 个因子仓位同向满仓），最大持仓金额 = 最大手数 × 信号日主力合约成交均价 × 合约乘数；按每个品种都满仓估算（多空同额）。", F)})
}

/// The most a product can hold: every factor position at ±1, `F × k` lots.
fn valuation(view: &Value, p: &Product) -> Value {
    let row = &view["products"][p.code];
    let k = row["k"].as_i64();
    let lots = k.map(|k| k * F as i64);
    let price = row["price"].as_f64();
    let contract = row["contract"]
        .as_str()
        .map(|market| market.split_once(':').map_or(market, |(_, c)| c));
    json!({"lots": k, "max_lots": lots, "contract": contract, "price": price,
        "price_day": view["signal_day"], "multiplier": p.multiplier,
        "max_notional": lots.zip(price).map(|(lots, price)| lots as f64 * price * p.multiplier)})
}

/// `/api/products/<symbol>` for the shared read-only panel: one `day`
/// frequency holding the five factors, and the product's k as its lots.
fn product_detail(view: &Value, symbol: &str) -> Option<Value> {
    let (i, p) = UNIVERSE
        .iter()
        .enumerate()
        .find(|(_, p)| p.code.eq_ignore_ascii_case(symbol))?;
    let row = &view["products"][p.code];
    let k = row["k"].as_i64();
    let enabled = row["enabled"].as_bool().unwrap_or(true);
    let rules: Vec<Value> = FACTORS
        .iter()
        .map(|f| json!({"factor": f.id(), "sign": 1, "NQ": "关闭"}))
        .collect();
    let round4 = |v: &Value| json!(v.as_f64().map(|x| (x * 1e4).round() / 1e4));
    let status: Vec<Value> = FACTORS
        .iter()
        .map(|f| {
            let x = &row["factors"][f.id()];
            let lots = x["position"]
                .as_f64()
                .zip(k)
                .map(|(pos, k)| (pos * k as f64 * 10.0).round() / 10.0);
            let signals: Vec<String> = x["signals"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|s| s.as_i64().map_or("空".into(), |s| format!("{s:+}")))
                        .collect()
                })
                .unwrap_or_default();
            json!([
                f.label(),
                round4(&x["raw"]),
                round4(&view["medians"][f.id()]),
                signals.last().cloned().unwrap_or_else(|| "空".into()),
                signals.join(" "),
                x["position"],
                lots,
            ])
        })
        .collect();
    let position = if view["ready"] == json!(true) {
        format!(
            "线性 · k={} · 预估 {} 手 {}（信号日 {}，预估仓位之和 {}）",
            k.map_or("—".into(), |k| k.to_string()),
            row["target_lots"]
                .as_i64()
                .map_or("—".into(), |l| format!("{l:+}")),
            row["contract"].as_str().unwrap_or(""),
            view["signal_day"],
            signed(&row["position_units"], 1),
        )
    } else {
        "线性 · 首次计算中".into()
    };
    Some(json!({
        "name": instance_name(),
        "strategy_group": instance_name(),
        "symbol": p.code,
        "exchange": p.exchange,
        "path": if i == 0 { String::new() } else { format!("products/{}/", p.code.to_lowercase()) },
        "enabled": enabled,
        "configured": ["day"],
        "frequencies": {"day": {"enabled": enabled, "rules": rules}},
        "aggregate": {"algorithm": "linear", "lots": k},
        "product_lots": k,
        "window_parameters": {},
        "position_text": position,
        // Factor state for the panel's status table; the rules stay configuration only.
        "factor_status": {
            "title": format!("信号日 {}，预估用于下一交易日开盘", view["signal_day"]),
            "columns": ["因子", "因子值", "当日中位数", "当前信号", "近5日信号", "预估仓位", "预估手数"],
            // Directional columns, coloured by sign.
            "signed": [3, 5, 6],
            "rows": status,
            "total": ["合计", null, null, null, null, row["position_units"], row["target_lots"]],
        },
        "writable": true,
        "texts": {
            "native-readonly-notice": null,
            "strategy-hint": "日频截面期限结构：每个交易日收盘后计算，下一交易日开盘按新仓位调整。",
            "enabled-desc": "关闭后该品种目标为 0，仍参加截面中位数。",
            "native-window-params": "10 个黑色品种内比较：信号 = sign(因子 − 当日中位数)，仓位 = 前 5 个交易日信号均值，缺一天为空。20 日均量不足 1 万手或新上市前 120 个收益日，因子为空。预估手数 = k × 预估仓位，五个因子相加后取整即品种预估手数，下一交易日开盘执行。",
            "product-hint": null,
            "product-algorithm-desc": "品种手数 = round(k × 五个因子仓位之和)。",
            "product-lots-desc": "k：仓位之和为 1 时的手数。",
            "factor-hint": null,
            "symbol-members": "下单合约为信号日成交量最大、未过交割月 15 日的合约，下一交易日首笔开盘成交。",
        },
    }))
}

async fn serve(bind: String, shared: Shared, writer: Arc<Writer>) -> Result<()> {
    use axum::{
        extract::Path as UrlPath,
        http::StatusCode,
        response::{Html, IntoResponse},
        routing::get,
        Json, Router,
    };
    static PAGE: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        include_str!("../web/cta_factor_config/index.html").replacen(
            "<body>",
            "<body data-native-futures=\"true\">",
            1,
        )
    });
    let read = |s: &Shared| s.read().map(|v| v.clone()).unwrap_or(Value::Null);
    let (state, targets, detail, index, written) = (
        shared.clone(),
        shared.clone(),
        shared.clone(),
        shared.clone(),
        shared,
    );
    let app = Router::new()
        .route("/", get(|| async { Html(PAGE.as_str()) }))
        .route("/products/:product", get(|| async { Html(PAGE.as_str()) }))
        .route("/products/:product/", get(|| async { Html(PAGE.as_str()) }))
        .route(
            "/api/products",
            get(move || {
                let v = read(&index);
                async move { Json(product_index(&v)) }
            }),
        )
        .route(
            "/api/products/:symbol",
            get(move |UrlPath(symbol): UrlPath<String>| {
                let v = read(&detail);
                async move {
                    match product_detail(&v, &symbol) {
                        Some(d) => Json(d).into_response(),
                        None => (
                            StatusCode::NOT_FOUND,
                            Json(json!({"error": format!("unknown product {symbol}")})),
                        )
                            .into_response(),
                    }
                }
            }),
        )
        .route(
            "/api/config",
            axum::routing::post(
                move |headers: axum::http::HeaderMap, Json(change): Json<Change>| {
                    let (writer, shared) = (writer.clone(), written.clone());
                    async move {
                        let (code, body) = write_config(&writer, &shared, &headers, change).await;
                        (code, Json(body))
                    }
                },
            ),
        )
        .route(
            "/state",
            get(move || {
                let v = read(&state);
                async move { Json(v) }
            }),
        )
        .route(
            "/targets",
            get(move || {
                let v = read(&targets);
                async move {
                    Json(
                        json!({"name": instance_name(), "ready": v["ready"], "signal_day": v["signal_day"],
                        "targets": v["targets"], "error": v["error"]}),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .with_context(|| format!("bind {bind}"))?;
    axum::serve(listener, app).await?;
    Ok(())
}

pub async fn run() -> Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    if let Some(name) = &config.name {
        INSTANCE.set(name.clone()).ok();
    }
    if let Some(dir) = &args.replay {
        let mut tape = Tape::new(minute_root(), Some(args.data_directory.join("daily")))?;
        tape.refresh()?;
        let model = Model::build(&tape.product_days())?;
        println!(
            "{}",
            serde_json::to_string_pretty(&write_replay(&model, dir)?)?
        );
        return Ok(());
    }
    if args.once {
        let mut tape = Tape::new(minute_root(), Some(args.data_directory.join("daily")))?;
        tape.refresh()?;
        let model = Model::build(&tape.product_days())?;
        println!(
            "{}",
            serde_json::to_string_pretty(&model.snapshot(&config))?
        );
        return Ok(());
    }
    fs::create_dir_all(&args.data_directory)?;
    let record = fs::read(args.data_directory.join("positions.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
    let published = record.as_ref().map(|v| v["decision"].clone());
    let published_ms = record.as_ref().and_then(|v| v["decided_ms"].as_i64());
    let publisher = config
        .publication
        .clone()
        .map(|settings| {
            let products: Vec<&str> = UNIVERSE.iter().map(|p| p.code).collect();
            publication::Publisher::start(settings, &products, &args.data_directory)
        })
        .transpose()?;
    let shared: Shared = Arc::new(RwLock::new(
        json!({"name": instance_name(), "ready": false}),
    ));
    let notify = Arc::new(tokio::sync::Notify::new());
    let writer = Arc::new(Writer {
        config_path: args.config.clone(),
        digest: access_digest(&args.data_directory)?,
        notify: notify.clone(),
        lock: tokio::sync::Mutex::new(()),
    });
    let server = tokio::spawn(serve(config.bind.clone(), shared.clone(), writer));
    let mut worker = Worker {
        config_mtime: fs::metadata(&args.config).and_then(|m| m.modified()).ok(),
        config_path: args.config,
        config,
        config_error: None,
        tape: Tape::new(minute_root(), Some(args.data_directory.join("daily")))?,
        data: args.data_directory,
        view: None,
        published,
        published_ms,
    };
    println!(
        "{}",
        json!({"event":"start","name":instance_name(),"bind":worker.config.bind})
    );
    loop {
        if server.is_finished() {
            server.await??;
            bail!("http server stopped");
        }
        let (w, result) = tokio::task::spawn_blocking(move || {
            let r = worker.step();
            (worker, r)
        })
        .await?;
        worker = w;
        let mut view = worker
            .view
            .clone()
            .unwrap_or_else(|| json!({"name": instance_name()}));
        view["ready"] = json!(worker.view.is_some());
        view["checked_ms"] = json!(now_ms());
        view["config_error"] = json!(worker.config_error);
        if let Some(publisher) = &publisher {
            // Only a computed decision is sent, never a stale panel state.
            if let (Some(decision), Some(ms), true) = (
                &worker.published,
                worker.published_ms,
                worker.view.is_some(),
            ) {
                match publication::Decision::from_record(ms, decision) {
                    Ok(decision) => publisher.observe(decision),
                    Err(e) => eprintln!(
                        "{}",
                        json!({"event":"publication_skipped","error":format!("{e:#}")})
                    ),
                }
            }
            view["publication"] = publisher.status();
        }
        view["error"] = match &result {
            Ok(()) => Value::Null,
            Err(e) => {
                eprintln!(
                    "{}",
                    json!({"event":"refresh_failed","error":format!("{e:#}")})
                );
                json!(format!("{e:#}"))
            }
        };
        *shared
            .write()
            .map_err(|_| anyhow::anyhow!("state lock poisoned"))? = view;
        tokio::select! {
            _ = tokio::time::sleep(POLL) => {}
            _ = notify.notified() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Datelike;

    fn c(lots: f64, price: f64, open: f64) -> ContractDay {
        let mut d = ContractDay::default();
        d.add(10, Some(open), Some(lots), Some(price));
        d
    }

    #[test]
    fn czce_decade_and_expiry_day() {
        let d = |y, m| NaiveDate::from_ymd_opt(y, m, 15);
        assert_eq!(expiry("rb2701", 20261211), d(2027, 1));
        assert_eq!(expiry("SA701", 20261211), d(2027, 1));
        assert_eq!(expiry("SA001", 20291211), d(2030, 1));
        assert_eq!(expiry("FG912", 20191211), d(2019, 12));
        assert_eq!(expiry("j2701", 20261211), d(2027, 1));
        assert_eq!(expiry("bad", 20261211), None);
    }

    #[test]
    fn daily_price_uses_positive_minutes_and_first_open() {
        let mut d = ContractDay::default();
        d.add(120, Some(9.0), Some(1.0), Some(4.0));
        d.add(60, None, Some(0.0), None);
        d.add(180, Some(8.0), Some(3.0), Some(12.0));
        d.add(240, Some(7.0), Some(4.0), None);
        d.add(90, Some(5.0), None, None);
        assert_eq!(d.price(), Some(10.0));
        assert_eq!(d.lots, 8.0);
        assert_eq!(d.open, Some(5.0));
    }

    #[test]
    fn spreads_follow_eligibility_and_volume_ranks() {
        let mut day = DayFile::new();
        // Past its 15th on 2026-12-16: excluded from everything.
        day.insert("rb2612".into(), c(1e6, 100.0, 100.0));
        day.insert("rb2701".into(), c(1000.0, 110.0, 110.0));
        // Below 1% of the busiest contract (including the expired one).
        day.insert("rb2702".into(), c(9999.0, 999.0, 999.0));
        day.insert("rb2705".into(), c(50_000.0, 100.0, 100.0));
        day.insert("rb2710".into(), c(20_000.0, 90.0, 90.0));
        let s = spreads(20261216, &day);
        // 1% of 1e6 = 1e4: rb2701 (1000) and rb2702 drop out.
        let d = |a: &str, b: &str| {
            (NaiveDate::parse_from_str(b, "%Y%m%d").unwrap()
                - NaiveDate::parse_from_str(a, "%Y%m%d").unwrap())
            .num_days() as f64
        };
        let span = d("20270515", "20271015");
        assert!(
            (s.near_next_log.unwrap() - (100_f64.ln() - 90_f64.ln()) * 365.0 / span).abs() < 1e-12
        );
        assert!((s.main_simple.unwrap() - (100.0 / 90.0 - 1.0) * 365.0 / span).abs() < 1e-12);
        assert_eq!(leader(20261216, &day).as_deref(), Some("rb2705"));
        day.remove("rb2710");
        assert_eq!(spreads(20261216, &day), Spreads::default());
    }

    fn universe_days(
        start: (i32, u32, u32),
        n: usize,
        f: impl Fn(usize, usize) -> DayFile,
    ) -> Vec<BTreeMap<u32, DayFile>> {
        let start = NaiveDate::from_ymd_opt(start.0, start.1, start.2).unwrap();
        (0..P)
            .map(|p| {
                (0..n)
                    .map(|i| {
                        let d = start + chrono::Duration::days(i as i64);
                        (d.year() as u32 * 10000 + d.month() * 100 + d.day(), f(p, i))
                    })
                    .collect()
            })
            .collect()
    }
    const OLD: (i32, u32, u32) = (2020, 6, 1);

    fn curve(p: usize, i: usize) -> DayFile {
        // Product p's far contract trades p% below its near contract.
        let mut day = DayFile::new();
        let near = 100.0 + i as f64 * 0.1;
        let code = UNIVERSE[p].code.to_lowercase();
        day.insert(format!("{code}2601"), c(30_000.0, near, near));
        day.insert(
            format!("{code}2606"),
            c(20_000.0, near / (1.0 + p as f64 / 100.0), near),
        );
        day
    }

    #[test]
    fn signals_need_full_windows_and_positions_need_five_signals() {
        let m = Model::build(&universe_days(OLD, 100, curve)).unwrap();
        let n = m.calendar.len();
        let near = FACTORS.iter().position(|f| *f == Factor::NearNext).unwrap();
        let log90 = FACTORS
            .iter()
            .position(|f| *f == Factor::MainLog90)
            .unwrap();
        assert!(m.masked.iter().flatten().all(|m| !m));
        // The volume filter needs 20 days; the 90-day mean needs 90.
        assert_eq!(m.raw[near][0][18], None);
        assert!(m.raw[near][0][19].is_some());
        assert_eq!(m.raw[log90][0][88], None);
        assert!(m.raw[log90][0][89].is_some());
        // Today's signal never enters today's position.
        assert_eq!(m.position[near][0][23], None);
        assert_eq!(m.position[near][0][24], Some(-1.0));
        assert_eq!(m.position[log90][9][93], None);
        assert_eq!(m.position[log90][9][94], Some(1.0));
        // Ten values: the median lies between products 4 and 5.
        assert_eq!(m.signal[near][4][50], Some(-1));
        assert_eq!(m.signal[near][5][50], Some(1));
        assert_eq!(m.target_lots(9, n, 2), (5.0, 10));
        assert_eq!(m.target_lots(0, n, 2), (-5.0, -10));
        assert_eq!(m.leader[0][n - 1].as_deref(), Some("rb2601"));
        let view = m.snapshot(&Config {
            bind: String::new(),
            lots: UNIVERSE.iter().map(|p| (p.code.to_owned(), 2)).collect(),
            disabled: BTreeSet::new(),
            publication: None,
            name: None,
        });
        assert_eq!(view["targets"]["CZCE:fg2601"], json!(-10));
        assert_eq!(view["products"]["SM"]["target_lots"], json!(10));
    }

    #[test]
    fn missing_signal_voids_the_position_and_lots_round_half_away() {
        assert_eq!(
            hold(&[Some(1), Some(1), Some(1), Some(-1), Some(-1)]),
            Some(0.2)
        );
        assert_eq!(hold(&[Some(1), Some(1), None, Some(-1), Some(0)]), None);
        let mut m = Model::build(&universe_days(OLD, 40, curve)).unwrap();
        let n = m.calendar.len();
        let mut set = |values: [Option<f64>; F]| {
            for (f, v) in values.into_iter().enumerate() {
                m.position[f][1][n] = v;
            }
            m.target_lots(1, n, 2)
        };
        // 0.4 × 2 = 0.8 → 1, 0.2 × 2 = 0.4 → 0, -0.6 × 2 = -1.2 → -1.
        assert_eq!(
            set([Some(0.2), Some(0.2), Some(-0.2), Some(0.2), None]),
            (0.4, 1)
        );
        assert_eq!(set([Some(0.2), None, None, None, None]), (0.2, 0));
        assert_eq!(set([Some(-0.6), None, None, None, None]), (-0.6, -1));
        assert_eq!(set([Some(-0.8), None, None, None, None]), (-0.8, -2));
        assert_eq!(set([None; F]), (0.0, 0));
    }

    #[test]
    fn new_listing_masks_through_the_120th_return_day() {
        // Starting after the cutoff, every product is a new listing.
        let m = Model::build(&universe_days((2024, 1, 2), 200, curve)).unwrap();
        let first_ret = m.ret[0].iter().position(Option::is_some).unwrap();
        let last_masked = first_ret + NEW_LISTING_DAYS - 1;
        assert!(m.masked[0][last_masked]);
        assert!(!m.masked[0][last_masked + 1]);
        assert_eq!(m.raw[0][0][last_masked], None);
        assert!(m.raw[0][0][last_masked + 1].is_some());
    }

    #[test]
    fn replay_charges_each_sleeve_on_its_own_change() {
        let mut m = Model::build(&universe_days(OLD, 130, curve)).unwrap();
        let i = m.calendar.len() - 2;
        m.position[0][0][i - 1] = Some(0.2);
        m.position[0][0][i] = Some(-0.6);
        m.ret[0][i] = Some(0.01);
        m.open[0][i] = Some(100.0);
        let want = -0.6 * 0.01 - 5.0 * 1.0 / 100.0 * 0.8;
        assert!((Replay::new(&m).sleeve[0][0][i] - want).abs() < 1e-15);
        m.position[0][0][i] = None;
        assert_eq!(Replay::new(&m).sleeve[0][0][i], 0.0);
    }

    #[test]
    fn calendar_stops_at_the_last_day_every_product_closed() {
        let mut days = universe_days(OLD, 30, curve);
        let last = *days[0].keys().next_back().unwrap();
        days[3].remove(&last);
        let m = Model::build(&days).unwrap();
        assert!(m.signal_day() < last);
        assert_eq!(m.calendar.len(), 29);
    }

    #[test]
    fn panel_api_lists_products_and_shows_lots() {
        let index = product_index(&Value::Null);
        assert_eq!(index["products"][0]["path"], json!(""));
        assert_eq!(index["products"][1]["path"], json!("products/hc/"));
        let m = Model::build(&universe_days(OLD, 100, curve)).unwrap();
        let mut v = m.snapshot(&Config {
            bind: String::new(),
            lots: UNIVERSE.iter().map(|p| (p.code.to_owned(), 2)).collect(),
            disabled: BTreeSet::new(),
            publication: None,
            name: None,
        });
        v["ready"] = json!(true);
        let d = product_detail(&v, "fg").unwrap();
        assert_eq!(d["symbol"], json!("FG"));
        assert_eq!(d["aggregate"]["lots"], json!(2));
        assert_eq!(
            d["frequencies"]["day"]["rules"].as_array().unwrap().len(),
            5
        );
        assert!(d["position_text"]
            .as_str()
            .unwrap()
            .contains("预估 -10 手 CZCE:fg2601"));
        assert!(product_detail(&v, "XX").is_none());
        // The most FG can hold: 5 × k lots at the signal day's price.
        v["products"]["FG"]["price"] = json!(1000.0);
        let fg = &product_index(&v)["products"][4]["valuation"];
        assert_eq!(
            (fg["lots"].clone(), fg["max_lots"].clone()),
            (json!(2), json!(10))
        );
        assert_eq!(fg["contract"], json!("fg2601"));
        assert_eq!(fg["max_notional"], json!(200_000.0));
        assert_eq!(
            UNIVERSE.map(|p| p.multiplier),
            [10.0, 10.0, 100.0, 60.0, 20.0, 20.0, 20.0, 30.0, 5.0, 5.0]
        );
        let off = m.snapshot(&Config {
            bind: String::new(),
            lots: UNIVERSE.iter().map(|p| (p.code.to_owned(), 2)).collect(),
            disabled: ["FG".to_owned()].into(),
            publication: None,
            name: None,
        });
        assert_eq!(off["targets"]["CZCE:fg2601"], json!(0));
        assert_eq!(off["targets"]["SHFE:rb2601"], json!(-10));
        assert_eq!(product_index(&off)["products"][4]["enabled"], json!(false));
        assert_eq!(
            product_detail(&off, "FG").unwrap()["frequencies"]["day"]["enabled"],
            json!(false)
        );
    }

    #[test]
    fn writes_need_the_token_and_the_same_origin() {
        use axum::http::HeaderMap;
        use sha2::{Digest, Sha256};
        let digest: [u8; 32] = Sha256::digest(b"abc").into();
        let mut h = HeaderMap::new();
        assert!(authorize(&digest, &h).is_err());
        h.insert("authorization", "Bearer abc".parse().unwrap());
        h.insert("host", "124.223.189.200".parse().unwrap());
        h.insert("origin", "http://124.223.189.200".parse().unwrap());
        assert!(authorize(&digest, &h).is_ok());
        h.insert("origin", "http://evil.example".parse().unwrap());
        assert!(authorize(&digest, &h).is_err());
        h.remove("origin");
        h.insert("sec-fetch-site", "cross-site".parse().unwrap());
        assert!(authorize(&digest, &h).is_err());
    }

    #[tokio::test]
    async fn panel_write_updates_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cfg.json");
        let cfg = Config {
            bind: "127.0.0.1:0".into(),
            lots: UNIVERSE.iter().map(|p| (p.code.to_owned(), 2)).collect(),
            disabled: BTreeSet::new(),
            publication: None,
            name: None,
        };
        fs::write(&path, serde_json::to_vec(&cfg).unwrap()).unwrap();
        let writer = Writer {
            config_path: path.clone(),
            digest: [0; 32],
            notify: Arc::default(),
            lock: tokio::sync::Mutex::new(()),
        };
        let change = |symbol: &str, enabled, lots| Change {
            symbol: symbol.into(),
            enabled,
            lots,
        };
        assert_eq!(
            writer
                .apply(&change("hc", Some(false), Some(3)))
                .await
                .unwrap(),
            "HC"
        );
        let saved = Config::load(&path).unwrap();
        assert_eq!(saved.lots["HC"], 3);
        assert!(!saved.enabled("HC"));
        writer.apply(&change("HC", Some(true), None)).await.unwrap();
        assert!(Config::load(&path).unwrap().enabled("HC"));
        assert!(writer.apply(&change("HC", None, Some(-1))).await.is_err());
        assert!(writer.apply(&change("XX", Some(true), None)).await.is_err());
        assert_eq!(Config::load(&path).unwrap().lots["HC"], 3);
    }

    #[test]
    fn config_must_list_every_product() {
        let mut lots: BTreeMap<String, i64> =
            UNIVERSE.iter().map(|p| (p.code.to_owned(), 2)).collect();
        let mut cfg = Config {
            bind: "127.0.0.1:0".into(),
            lots: lots.clone(),
            disabled: BTreeSet::new(),
            publication: None,
            name: None,
        };
        assert!(cfg.validate().is_ok());
        cfg.disabled.insert("XX".into());
        assert!(cfg.validate().is_err());
        cfg.disabled = ["SA".to_owned()].into();
        assert!(cfg.validate().is_ok());
        lots.remove("SH");
        assert!(Config {
            bind: "x".into(),
            lots,
            disabled: BTreeSet::new(),
            publication: None,
            name: None,
        }
        .validate()
        .is_err());
    }
}
