//! `cn-futures-cross-sectional-01`: daily cross-sectional portfolios. Each
//! portfolio (a sector, or all 45 commodities) compares its products on a
//! few factors every trading day: a product above the portfolio's median
//! scores +1, below −1, and the leg's side may flip that. A leg holds either
//! the mean of the previous five signals or yesterday's signal. A product's
//! position in a portfolio is the weighted mean of its legs, sized at
//! `notional_per_product` for a full position and traded on yesterday's
//! busiest contract at the next session's open. Each portfolio publishes to
//! its own Manager strategy group, one member per product.
//!
//! Daily prices come from the native minute tape: P = Σ(VWAP × volume) / Σ
//! volume over minutes with both positive; a return is today's P over
//! yesterday's P of yesterday's busiest contract.
// Series are parallel arrays indexed by product and calendar day.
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
/// Research cost per unit of position change.
const COST: f64 = 0.0003;
const POLL: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------- products

pub struct Product {
    pub code: &'static str,
    venue_dir: &'static str,
    pub exchange: &'static str,
    /// Contract size (exchange specification).
    pub multiplier: f64,
}

const fn product(
    code: &'static str,
    venue_dir: &'static str,
    exchange: &'static str,
    multiplier: f64,
) -> Product {
    Product {
        code,
        venue_dir,
        exchange,
        multiplier,
    }
}

/// The 45 commodities (multipliers from the market_replay reference).
pub const PRODUCTS: [Product; 45] = [
    product("TA", "xzce", "CZCE", 5.0),
    product("PX", "xzce", "CZCE", 5.0),
    product("PR", "xzce", "CZCE", 15.0),
    product("EG", "xdce", "DCE", 10.0),
    product("PF", "xzce", "CZCE", 5.0),
    product("MA", "xzce", "CZCE", 10.0),
    product("L", "xdce", "DCE", 5.0),
    product("PP", "xdce", "DCE", 5.0),
    product("V", "xdce", "DCE", 5.0),
    product("PG", "xdce", "DCE", 20.0),
    product("PL", "xzce", "CZCE", 20.0),
    product("RB", "xsge", "SHFE", 10.0),
    product("HC", "xsge", "SHFE", 10.0),
    product("J", "xdce", "DCE", 100.0),
    product("JM", "xdce", "DCE", 60.0),
    product("FG", "xzce", "CZCE", 20.0),
    product("SA", "xzce", "CZCE", 20.0),
    product("AO", "xsge", "SHFE", 20.0),
    product("SH", "xzce", "CZCE", 30.0),
    product("SF", "xzce", "CZCE", 5.0),
    product("SM", "xzce", "CZCE", 5.0),
    product("CU", "xsge", "SHFE", 5.0),
    product("BC", "xsie", "INE", 5.0),
    product("AL", "xsge", "SHFE", 5.0),
    product("AD", "xsge", "SHFE", 10.0),
    product("ZN", "xsge", "SHFE", 5.0),
    product("NI", "xsge", "SHFE", 1.0),
    product("SN", "xsge", "SHFE", 1.0),
    product("SS", "xsge", "SHFE", 5.0),
    product("PT", "xgfe", "GFEX", 1000.0),
    product("A", "xdce", "DCE", 10.0),
    product("B", "xdce", "DCE", 10.0),
    product("M", "xdce", "DCE", 10.0),
    product("Y", "xdce", "DCE", 10.0),
    product("OI", "xzce", "CZCE", 10.0),
    product("RM", "xzce", "CZCE", 10.0),
    product("AU", "xsge", "SHFE", 1000.0),
    product("AG", "xsge", "SHFE", 15.0),
    product("PD", "xgfe", "GFEX", 1000.0),
    product("RU", "xsge", "SHFE", 10.0),
    product("NR", "xsie", "INE", 10.0),
    product("BR", "xsge", "SHFE", 5.0),
    product("LC", "xgfe", "GFEX", 1.0),
    product("PS", "xgfe", "GFEX", 3.0),
    product("SI", "xgfe", "GFEX", 5.0),
];

pub fn lookup(code: &str) -> Option<&'static Product> {
    PRODUCTS.iter().find(|p| p.code.eq_ignore_ascii_case(code))
}

// ---------------------------------------------------------------- config

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Factor {
    /// (ln nearest − ln next) × 365 / days between their delivery dates.
    NearNext,
    /// 20-day mean of (near / far − 1) × 365 / days over the two busiest months.
    #[serde(rename = "main_simple_20d")]
    MainSimple20d,
    /// Compounded return over the last 40 trading days.
    #[serde(rename = "momentum_40d")]
    Momentum40d,
    /// 5-day mean of (day high − close) / close of the return contract.
    #[serde(rename = "high_amplitude_5d")]
    HighAmplitude5d,
}
pub const FACTORS: [Factor; 4] = [
    Factor::NearNext,
    Factor::MainSimple20d,
    Factor::Momentum40d,
    Factor::HighAmplitude5d,
];

impl Factor {
    pub fn id(self) -> &'static str {
        match self {
            Self::NearNext => "near_next",
            Self::MainSimple20d => "main_simple_20d",
            Self::Momentum40d => "momentum_40d",
            Self::HighAmplitude5d => "high_amplitude_5d",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::NearNext => "近月次近月",
            Self::MainSimple20d => "主次简单20日",
            Self::Momentum40d => "截面动量40日",
            Self::HighAmplitude5d => "高振幅",
        }
    }
    /// Signals a position holds: the mean of the last five, or yesterday's.
    pub fn hold(self) -> usize {
        match self {
            Self::HighAmplitude5d => 1,
            _ => 5,
        }
    }
    fn index(self) -> usize {
        FACTORS.iter().position(|f| *f == self).expect("listed")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    /// Above the median goes long.
    LongAbove,
    /// Above the median goes short.
    ShortAbove,
}

impl Side {
    fn sign(self) -> i8 {
        match self {
            Self::LongAbove => 1,
            Self::ShortAbove => -1,
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::LongAbove => "高于中位数做多",
            Self::ShortAbove => "高于中位数做空",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Leg {
    pub factor: Factor,
    pub side: Side,
    pub weight: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Portfolio {
    /// Manager group suffix: `<strategy_group>-<id>`.
    pub id: String,
    pub label: String,
    pub products: Vec<String>,
    pub legs: Vec<Leg>,
}

fn one_million() -> f64 {
    1_000_000.0
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub bind: String,
    /// Notional of a full (±1) position in one product and portfolio, CNY.
    #[serde(default = "one_million")]
    pub notional_per_product: f64,
    pub portfolios: Vec<Portfolio>,
    /// Products switched off: their target is zero in every portfolio, but
    /// they stay in the cross-sections the other products are compared with.
    #[serde(default)]
    pub disabled: BTreeSet<String>,
    /// Instance name shown on the panel; defaults to `cn-futures-cross-sectional-01`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Native Manager account; each portfolio is the group
    /// `<strategy_group>-<id>` with token `<token_env>_<ID>`. Absent publishes nowhere.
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
        ensure!(
            self.notional_per_product.is_finite()
                && (1.0..=1e9).contains(&self.notional_per_product),
            "notional_per_product must be 1..1e9"
        );
        ensure!(!self.portfolios.is_empty(), "no portfolios");
        let mut ids = BTreeSet::new();
        for q in &self.portfolios {
            ensure!(
                !q.id.is_empty()
                    && q.id
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                    && ids.insert(q.id.as_str()),
                "portfolio id {:?} must be unique lower-case letters or digits",
                q.id
            );
            let mut seen = BTreeSet::new();
            for code in &q.products {
                ensure!(
                    lookup(code).is_some_and(|p| p.code == code),
                    "portfolio {}: unknown product {code}",
                    q.id
                );
                ensure!(
                    seen.insert(code.as_str()),
                    "portfolio {}: {code} twice",
                    q.id
                );
            }
            ensure!(
                q.products.len() >= 2,
                "portfolio {} needs two products",
                q.id
            );
            ensure!(!q.legs.is_empty(), "portfolio {} has no legs", q.id);
            for leg in &q.legs {
                ensure!(
                    leg.weight.is_finite() && leg.weight > 0.0,
                    "portfolio {}: leg weights must be positive",
                    q.id
                );
            }
        }
        let universe = self.universe();
        for code in &self.disabled {
            ensure!(
                universe.iter().any(|p| p.code == code),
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
    /// Every product some portfolio holds, in table order.
    pub fn universe(&self) -> Vec<&'static Product> {
        PRODUCTS
            .iter()
            .filter(|p| {
                self.portfolios
                    .iter()
                    .any(|q| q.products.iter().any(|c| c == p.code))
            })
            .collect()
    }
    /// The Manager settings of one portfolio's group.
    pub fn group_settings(&self, q: &Portfolio) -> Option<publication::Settings> {
        self.publication.as_ref().map(|s| publication::Settings {
            strategy_group: format!("{}-{}", s.strategy_group, q.id),
            token_env: format!("{}_{}", s.token_env, q.id.to_ascii_uppercase()),
            ..s.clone()
        })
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
    /// Highest positive minute high.
    pub high: Option<f64>,
    /// Last positive minute close and its minute.
    pub close: Option<f64>,
    pub close_ts: Option<i64>,
}

fn positive(v: Option<f64>) -> Option<f64> {
    v.filter(|v| v.is_finite() && *v > 0.0)
}

impl ContractDay {
    pub fn add(
        &mut self,
        ts: i64,
        open: Option<f64>,
        high: Option<f64>,
        close: Option<f64>,
        vol: Option<f64>,
        vwap: Option<f64>,
    ) {
        if let Some(o) = positive(open) {
            if self.open_ts.is_none_or(|t| ts < t) {
                self.open = Some(o);
                self.open_ts = Some(ts);
            }
        }
        if let Some(h) = positive(high) {
            self.high = Some(self.high.map_or(h, |cur| cur.max(h)));
        }
        if let Some(c) = positive(close) {
            if self.close_ts.is_none_or(|t| ts > t) {
                self.close = Some(c);
                self.close_ts = Some(ts);
            }
        }
        let Some(vol) = positive(vol) else {
            return;
        };
        self.lots += vol;
        if let Some(px) = positive(vwap) {
            self.priced += vol;
            self.turnover += vol * px;
        }
    }
    /// Volume-weighted day price.
    pub fn price(&self) -> Option<f64> {
        let px = self.turnover / self.priced;
        (px.is_finite() && px > 0.0).then_some(px)
    }
    /// (high − close) / close.
    pub fn amplitude(&self) -> Option<f64> {
        let (h, c) = (self.high?, self.close?);
        let v = (h - c) / c;
        v.is_finite().then_some(v)
    }
}

pub type DayFile = BTreeMap<String, ContractDay>;

fn read_day(path: &Path) -> Result<DayFile> {
    let frame = ParquetReader::new(BufReader::new(fs::File::open(path)?))
        .with_columns(Some(vec![
            "contract_id".into(),
            "ts".into(),
            "open".into(),
            "high".into(),
            "close".into(),
            "volume".into(),
            "vwap".into(),
        ]))
        .finish()?;
    let column = |name: &str| frame.column(name)?.cast(&DataType::Float64);
    let names = frame.column("contract_id")?.cast(&DataType::String)?;
    let ts = frame.column("ts")?.cast(&DataType::Int64)?;
    let (open, high, close) = (column("open")?, column("high")?, column("close")?);
    let (volume, vwap) = (column("volume")?, column("vwap")?);
    let mut day = DayFile::new();
    let rows = names
        .str()?
        .into_iter()
        .zip(ts.i64()?)
        .zip(open.f64()?)
        .zip(high.f64()?)
        .zip(close.f64()?)
        .zip(volume.f64()?)
        .zip(vwap.f64()?);
    for ((((((name, ts), open), high), close), vol), px) in rows {
        if let (Some(name), Some(ts)) = (name, ts) {
            day.entry(name.to_owned())
                .or_default()
                .add(ts, open, high, close, vol, px);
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
    products: Vec<&'static Product>,
    days: Vec<BTreeMap<u32, Cached>>,
}

fn minute_root() -> PathBuf {
    std::env::var_os("CTA_MINUTE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min")
        })
}

/// Cache file of one product; the version changes with `ContractDay`.
fn cache_file(dir: &Path, code: &str) -> PathBuf {
    dir.join(format!("{code}.v2.json"))
}

impl Tape {
    pub fn new(
        root: PathBuf,
        cache_dir: Option<PathBuf>,
        products: Vec<&'static Product>,
    ) -> Result<Self> {
        let mut days = vec![BTreeMap::new(); products.len()];
        if let Some(dir) = &cache_dir {
            fs::create_dir_all(dir)?;
            for (i, p) in products.iter().enumerate() {
                let path = cache_file(dir, p.code);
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
            products,
            days,
        })
    }

    /// One product's new or rewritten day files; `None` when nothing changed.
    fn refresh_product(
        root: &Path,
        p: &Product,
        known: &BTreeMap<u32, Cached>,
    ) -> Result<Option<BTreeMap<u32, Cached>>> {
        let dir = root.join(p.venue_dir).join(p.code);
        let mut next = BTreeMap::new();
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
            let meta = entry.metadata()?;
            let mtime_ns = meta
                .modified()?
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            if let Some(c) = known
                .get(&day)
                .filter(|c| c.len == meta.len() && c.mtime_ns == mtime_ns)
            {
                next.insert(day, c.clone());
                continue;
            }
            let path = entry.path();
            let contracts = read_day(&path).with_context(|| format!("read {}", path.display()))?;
            next.insert(
                day,
                Cached {
                    len: meta.len(),
                    mtime_ns,
                    contracts,
                },
            );
            changed = true;
        }
        changed |= next.len() != known.len();
        Ok(changed.then_some(next))
    }

    /// Re-read new or rewritten day files, products in parallel. Returns
    /// whether anything changed.
    pub fn refresh(&mut self) -> Result<bool> {
        let root = self.root.clone();
        let results: Vec<Result<Option<BTreeMap<u32, Cached>>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = self
                .products
                .iter()
                .zip(&self.days)
                .map(|(p, known)| {
                    let root = &root;
                    scope.spawn(move || Self::refresh_product(root, p, known))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| bail!("tape reader panicked")))
                .collect()
        });
        let mut any = false;
        for (i, result) in results.into_iter().enumerate() {
            let Some(next) = result? else { continue };
            self.days[i] = next;
            any = true;
            if let Some(dir) = &self.cache_dir {
                write_atomic(
                    &cache_file(dir, self.products[i].code),
                    &serde_json::to_vec(&self.days[i])?,
                )?;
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

/// A contract usable on its trading day: positive price and volume, not
/// past the 15th of its delivery month.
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
                lots: positive(Some(c.lots))?,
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

/// The volume leader: tomorrow's return contract and order contract.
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
}

/// Term-structure spreads over the active contracts (at least 1% of the
/// day's busiest), keeping the busiest contract of each delivery month.
pub fn spreads(day: u32, contracts: &DayFile) -> Spreads {
    let all = tradable(day, contracts);
    let top = contracts.values().map(|c| c.lots).fold(0.0, f64::max);
    let active: Vec<_> = all
        .into_iter()
        .filter(|t| t.lots >= ACTIVE_SHARE * top)
        .collect();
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
    let main_simple = match by_volume.as_slice() {
        [a, b, ..] => {
            let (near, far) = if a.expiry < b.expiry { (a, b) } else { (b, a) };
            annualised(near, far, false)
        }
        _ => None,
    };
    Spreads {
        near_next_log,
        main_simple,
    }
}

// ---------------------------------------------------------------- model

/// Mean of the window ending at `end`; any missing value voids it.
fn mean_window(series: &[Option<f64>], end: usize, window: usize) -> Option<f64> {
    let start = (end + 1).checked_sub(window)?;
    let sum = series[start..=end].iter().copied().sum::<Option<f64>>()?;
    Some(sum / window as f64)
}

/// exp(Σ ln(1 + r)) − 1 over the window ending at `end`; any missing return voids it.
fn compounded(series: &[Option<f64>], end: usize, window: usize) -> Option<f64> {
    let start = (end + 1).checked_sub(window)?;
    let logs = series[start..=end]
        .iter()
        .map(|r| r.map(|r| (1.0 + r).ln()))
        .sum::<Option<f64>>()?;
    let v = logs.exp() - 1.0;
    v.is_finite().then_some(v)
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

fn sign(x: f64) -> i8 {
    i8::from(x > 0.0) - i8::from(x < 0.0)
}

/// One leg of one portfolio over the calendar.
pub struct LegSeries {
    pub median: Vec<Option<f64>>,
    /// signal[m][i] of the portfolio's m-th product.
    pub signal: Vec<Vec<Option<i8>>>,
    /// position[m][i] held on day i (index `len()` is the next trading day).
    pub position: Vec<Vec<Option<f64>>>,
}

/// Every series is indexed by the common calendar.
pub struct Model {
    pub products: Vec<&'static Product>,
    pub portfolios: Vec<Portfolio>,
    /// Global product index of each portfolio's products.
    pub members: Vec<Vec<usize>>,
    pub calendar: Vec<u32>,
    pub leader: Vec<Vec<Option<String>>>,
    /// Day price of the day's leader (sizing for the next day).
    pub leader_price: Vec<Vec<Option<f64>>>,
    /// Return contract of day i: the previous day's leader.
    pub order: Vec<Vec<Option<String>>>,
    /// P_i / P_{i−1} − 1 of `order[i]`.
    pub ret: Vec<Vec<Option<f64>>>,
    pub masked: Vec<Vec<bool>>,
    pub volume_ok: Vec<Vec<bool>>,
    /// raw[factor][p][i]
    pub raw: Vec<Vec<Vec<Option<f64>>>>,
    /// legs[q][l]
    pub legs: Vec<Vec<LegSeries>>,
}

/// A portfolio's position in one product on one day.
#[derive(Clone, Debug, PartialEq)]
pub struct Holding {
    pub units: f64,
    pub lots: i64,
    /// `EXCHANGE:contract` the lots are on; none without a leader.
    pub market: Option<String>,
}

/// Lots of a position: units of `notional` at `price` × multiplier, rounded,
/// and never a nonzero amount below the exchange minimum opening order.
pub fn to_lots(units: f64, notional: f64, price: f64, product: &Product) -> i64 {
    let raw = units * notional / (price * product.multiplier);
    if !raw.is_finite() {
        return 0;
    }
    let lots = raw.round() as i64;
    let minimum = i64::from(crate::cta_cn_futures::order_limits::minimum_open(
        product.code,
    ));
    if lots != 0 && lots.abs() < minimum {
        return if raw.abs() * 2.0 >= minimum as f64 {
            lots.signum() * minimum
        } else {
            0
        };
    }
    lots
}

impl Model {
    /// `days[p]` maps a trading day to the contracts of `products[p]`. The
    /// calendar ends at the last day every product with data has closed.
    pub fn build(
        products: Vec<&'static Product>,
        days: &[BTreeMap<u32, DayFile>],
        portfolios: &[Portfolio],
    ) -> Result<Self> {
        let np = products.len();
        ensure!(days.len() == np, "expected {np} products");
        let last_complete = days
            .iter()
            .filter_map(|d| d.keys().next_back().copied())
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
        let nf = FACTORS.len();
        let mut m = Model {
            members: portfolios
                .iter()
                .map(|q| {
                    q.products
                        .iter()
                        .map(|c| {
                            products
                                .iter()
                                .position(|p| p.code == c)
                                .context("portfolio product outside the universe")
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<_>>()?,
            products,
            portfolios: portfolios.to_vec(),
            calendar: calendar.clone(),
            leader: vec![vec![None; n]; np],
            leader_price: vec![vec![None; n]; np],
            order: vec![vec![None; n]; np],
            ret: vec![vec![None; n]; np],
            masked: vec![vec![false; n]; np],
            volume_ok: vec![vec![false; n]; np],
            raw: vec![vec![vec![None; n]; np]; nf],
            legs: Vec::new(),
        };
        for p in 0..np {
            let day = |i: usize| days[p].get(&calendar[i]);
            let mut lots = vec![None; n];
            let mut near_next = vec![None; n];
            let mut simple = vec![None; n];
            let mut amplitude = vec![None; n];
            for i in 0..n {
                let Some(contracts) = day(i) else { continue };
                lots[i] = Some(contracts.values().map(|c| c.lots).sum::<f64>());
                m.leader[p][i] = leader(calendar[i], contracts);
                m.leader_price[p][i] = m.leader[p][i]
                    .as_ref()
                    .and_then(|c| contracts.get(c)?.price());
                let s = spreads(calendar[i], contracts);
                near_next[i] = s.near_next_log;
                simple[i] = s.main_simple;
                if i == 0 {
                    continue;
                }
                m.order[p][i] = m.leader[p][i - 1].clone();
                let Some(order) = &m.order[p][i] else {
                    continue;
                };
                let today = contracts.get(order);
                amplitude[i] = today.and_then(ContractDay::amplitude);
                let before = day(i - 1)
                    .and_then(|d| d.get(order))
                    .and_then(ContractDay::price);
                m.ret[p][i] = today
                    .and_then(ContractDay::price)
                    .zip(before)
                    .map(|(now, then)| now / then - 1.0)
                    .filter(|r| r.is_finite());
            }
            // New listings: products whose first return is after the cutoff
            // have no factors through their 120th return day.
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
                for (f, factor) in FACTORS.iter().enumerate() {
                    m.raw[f][p][i] = match factor {
                        Factor::NearNext => near_next[i],
                        Factor::MainSimple20d => mean_window(&simple, i, 20),
                        Factor::Momentum40d => compounded(&m.ret[p], i, 40),
                        Factor::HighAmplitude5d => mean_window(&amplitude, i, 5),
                    };
                }
            }
        }
        for (q, portfolio) in portfolios.iter().enumerate() {
            let members = &m.members[q];
            let mut legs = Vec::new();
            for leg in &portfolio.legs {
                let raw = &m.raw[leg.factor.index()];
                let mut series = LegSeries {
                    median: vec![None; n],
                    signal: vec![vec![None; n]; members.len()],
                    position: vec![vec![None; n + 1]; members.len()],
                };
                for i in 0..n {
                    let mut values: Vec<f64> = members.iter().filter_map(|&p| raw[p][i]).collect();
                    let Some(med) = median(&mut values) else {
                        continue;
                    };
                    series.median[i] = Some(med);
                    for (k, &p) in members.iter().enumerate() {
                        series.signal[k][i] = raw[p][i].map(|v| sign(v - med) * leg.side.sign());
                    }
                }
                let hold = leg.factor.hold();
                for k in 0..members.len() {
                    for i in hold..=n {
                        let window = &series.signal[k][i - hold..i];
                        series.position[k][i] = window
                            .iter()
                            .map(|s| s.map(f64::from))
                            .sum::<Option<f64>>()
                            .map(|sum| sum / hold as f64);
                    }
                }
                legs.push(series);
            }
            m.legs.push(legs);
        }
        Ok(m)
    }

    pub fn signal_day(&self) -> u32 {
        *self.calendar.last().expect("calendar is never empty")
    }

    /// Weighted mean of the legs that hold anything on day i; a product a
    /// leg has no position for counts as zero in it.
    pub fn units(&self, q: usize, k: usize, i: usize) -> Option<f64> {
        let (mut sum, mut weight) = (0.0, 0.0);
        for (l, leg) in self.portfolios[q].legs.iter().enumerate() {
            let positions = &self.legs[q][l].position;
            if positions.iter().all(|p| p[i].is_none()) {
                continue;
            }
            weight += leg.weight;
            sum += leg.weight * positions[k][i].unwrap_or(0.0);
        }
        (weight > 0.0).then(|| sum / weight)
    }

    /// Every portfolio's targets for day i (1..=len), from signals through
    /// day i−1, on day i−1's leader at its price.
    pub fn decision_at(&self, cfg: &Config, i: usize) -> BTreeMap<String, PortfolioTargets> {
        let mut out = BTreeMap::new();
        for (q, portfolio) in self.portfolios.iter().enumerate() {
            let mut holdings = BTreeMap::new();
            let mut targets = BTreeMap::new();
            for (k, &p) in self.members[q].iter().enumerate() {
                let product = self.products[p];
                let units = self.units(q, k, i).unwrap_or(0.0);
                let contract = self.leader[p][i - 1].clone();
                let lots = match (&contract, self.leader_price[p][i - 1]) {
                    (Some(_), Some(price)) if cfg.enabled(product.code) => {
                        to_lots(units, cfg.notional_per_product, price, product)
                    }
                    _ => 0,
                };
                let market = contract.map(|c| format!("{}:{c}", product.exchange));
                if let Some(market) = &market {
                    targets.insert(market.clone(), lots);
                }
                holdings.insert(
                    product.code.to_owned(),
                    Holding {
                        units,
                        lots,
                        market,
                    },
                );
            }
            out.insert(portfolio.id.clone(), PortfolioTargets { targets, holdings });
        }
        out
    }

    /// The live view: signals through the last closed day, positions and
    /// contracts for the next trading day.
    pub fn snapshot(&self, cfg: &Config) -> Value {
        let n = self.calendar.len();
        let last = n - 1;
        let decision = self.decision_at(cfg, n);
        let mut products = serde_json::Map::new();
        for (p, product) in self.products.iter().enumerate() {
            let mut net = 0;
            let mut held = serde_json::Map::new();
            for (q, portfolio) in self.portfolios.iter().enumerate() {
                let Some(k) = self.members[q].iter().position(|&x| x == p) else {
                    continue;
                };
                let holding = &decision[&portfolio.id].holdings[product.code];
                net += holding.lots;
                let legs: Vec<Value> = portfolio
                    .legs
                    .iter()
                    .enumerate()
                    .map(|(l, leg)| {
                        let series = &self.legs[q][l];
                        let hold = leg.factor.hold();
                        json!({
                            "factor": leg.factor.id(), "label": leg.factor.label(),
                            "side": leg.side, "weight": leg.weight, "hold": hold,
                            "raw": self.raw[leg.factor.index()][p][last],
                            "median": series.median[last],
                            "signals": series.signal[k][n.saturating_sub(5)..].to_vec(),
                            "position": series.position[k][n],
                        })
                    })
                    .collect();
                held.insert(
                    portfolio.id.clone(),
                    json!({"label": portfolio.label, "units": holding.units,
                        "lots": holding.lots, "legs": legs}),
                );
            }
            let contract = self.leader[p][last].clone();
            products.insert(
                product.code.into(),
                json!({
                    "exchange": product.exchange,
                    "enabled": cfg.enabled(product.code),
                    "contract": contract.as_ref().map(|c| format!("{}:{c}", product.exchange)),
                    "price": self.leader_price[p][last],
                    "multiplier": product.multiplier,
                    "min_open_lots": crate::cta_cn_futures::order_limits::minimum_open(product.code),
                    "net_lots": net,
                    "volume_ok": self.volume_ok[p][last],
                    "new_listing_masked": self.masked[p][last],
                    "portfolios": held,
                }),
            );
        }
        let portfolios: serde_json::Map<String, Value> = self
            .portfolios
            .iter()
            .map(|q| {
                (
                    q.id.clone(),
                    json!({"label": q.label, "products": q.products, "legs": q.legs.iter().map(|leg| json!({
                        "factor": leg.factor.id(), "label": leg.factor.label(), "side": leg.side,
                        "side_label": leg.side.label(), "weight": leg.weight, "hold": leg.factor.hold()})).collect::<Vec<_>>()}),
                )
            })
            .collect();
        json!({
            "name": instance_name(),
            "signal_day": self.signal_day(),
            "applies_to": "next trading day after signal_day, filled at its first open",
            "notional_per_product": cfg.notional_per_product,
            "portfolios": portfolios,
            "targets": decision.iter().map(|(id, d)| (id.clone(), json!(d.targets))).collect::<serde_json::Map<_, _>>(),
            "products": products,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PortfolioTargets {
    /// `EXCHANGE:contract` → lots.
    pub targets: BTreeMap<String, i64>,
    pub holdings: BTreeMap<String, Holding>,
}

// ---------------------------------------------------------------- replay

/// Research NAV of each portfolio: a leg's daily return is the mean over its
/// products with a position of position × return − cost × |change|; a
/// portfolio's is the mean of its legs that have one.
pub fn portfolio_returns(m: &Model) -> Vec<Vec<Option<f64>>> {
    let n = m.calendar.len();
    let mut out = Vec::new();
    for (q, portfolio) in m.portfolios.iter().enumerate() {
        let mut legs = Vec::new();
        for l in 0..portfolio.legs.len() {
            let series = &m.legs[q][l];
            let mut daily = vec![None; n];
            let mut held: Vec<Option<f64>> = vec![None; m.members[q].len()];
            for i in 0..n {
                let mut sum = 0.0;
                let mut count = 0;
                for (k, &p) in m.members[q].iter().enumerate() {
                    let Some(pos) = series.position[k][i] else {
                        held[k] = None;
                        continue;
                    };
                    let change = (pos - held[k].unwrap_or(0.0)).abs();
                    held[k] = Some(pos);
                    let Some(r) = m.ret[p][i] else { continue };
                    sum += pos * r - COST * change;
                    count += 1;
                }
                if count > 0 {
                    daily[i] = Some(sum / f64::from(count));
                }
            }
            legs.push(daily);
        }
        out.push(
            (0..n)
                .map(|i| {
                    let values: Vec<f64> = legs.iter().filter_map(|leg| leg[i]).collect();
                    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
                })
                .collect(),
        );
    }
    out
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
        "nav": 1.0 + cum,
        "annual_return": mean * 243.0,
        "annual_vol": var.sqrt() * 243_f64.sqrt(),
        "sharpe": mean / var.sqrt() * 243_f64.sqrt(),
        "max_drawdown": dd,
    })
}

/// Writes `nav.csv` (daily return and NAV per portfolio) through `through`.
fn write_replay(m: &Model, dir: &Path, through: Option<u32>) -> Result<Value> {
    fs::create_dir_all(dir)?;
    let returns = portfolio_returns(m);
    let end = m
        .calendar
        .iter()
        .rposition(|&d| through.is_none_or(|t| d <= t))
        .context("no day through the cutoff")?;
    let mut out = String::from("date");
    for q in &m.portfolios {
        out += &format!(",{0}_return,{0}_nav", q.id);
    }
    out.push('\n');
    let mut nav = vec![1.0; m.portfolios.len()];
    for i in 0..=end {
        out += &m.calendar[i].to_string();
        for q in 0..m.portfolios.len() {
            match returns[q][i] {
                Some(r) => {
                    nav[q] += r;
                    out += &format!(",{r:.10},{:.10}", nav[q]);
                }
                None => out += ",,",
            }
        }
        out.push('\n');
    }
    fs::write(dir.join("nav.csv"), out)?;
    let summary: serde_json::Map<String, Value> = m
        .portfolios
        .iter()
        .enumerate()
        .map(|(q, portfolio)| {
            let days: Vec<(u32, f64)> = (0..=end)
                .filter_map(|i| returns[q][i].map(|r| (m.calendar[i], r)))
                .collect();
            let values: Vec<f64> = days.iter().map(|(_, r)| *r).collect();
            let mut s = stats(&values);
            s["from"] = json!(days.first().map(|(d, _)| d));
            s["label"] = json!(portfolio.label);
            (portfolio.id.clone(), s)
        })
        .collect();
    Ok(json!({"through": m.calendar[end], "portfolios": summary}))
}

/// Paper backfill batches (cn_futures_paper_backfill input): one line per
/// portfolio per trading day from `from`, decided at 16:30 CST of the day
/// before with that day's targets.
fn write_batches(m: &Model, cfg: &Config, from: u32, path: &Path) -> Result<usize> {
    let settings = cfg
        .publication
        .as_ref()
        .context("backfill needs publication settings")?;
    let mut out = String::new();
    let mut lines = 0;
    for i in 1..m.calendar.len() {
        if m.calendar[i] < from {
            continue;
        }
        let signal_day = date(m.calendar[i - 1]).context("calendar day")?;
        let decided = signal_day
            .and_hms_opt(8, 30, 0)
            .context("16:30 CST")?
            .and_utc()
            .timestamp_micros();
        // The backfill wants strictly increasing decision times: groups of
        // one day follow each other by a microsecond.
        for (offset, (id, d)) in (0_i64..).zip(m.decision_at(cfg, i)) {
            let group = format!("{}-{id}", settings.strategy_group);
            let mut strategies = serde_json::Map::new();
            for (code, holding) in &d.holdings {
                let member = format!("{group}-{}", code.to_ascii_lowercase());
                // A product without a contract holds nothing.
                let own: BTreeMap<&String, i64> =
                    holding.market.iter().map(|m| (m, holding.lots)).collect();
                strategies.insert(member, json!(own));
            }
            out += &serde_json::to_string(&json!({
                "decision_us": decided + offset,
                "trading_day": m.calendar[i].to_string(),
                "strategy_group": group,
                "strategies": strategies,
            }))?;
            out.push('\n');
            lines += 1;
        }
    }
    fs::write(path, out)?;
    Ok(lines)
}

// ---------------------------------------------------------------- service

#[derive(Parser)]
#[command(about = "cn-futures-cross-sectional-01 daily cross-sectional portfolios")]
struct Args {
    #[arg(long, default_value = "config/cn_futures_cross_sectional_01.json")]
    config: PathBuf,
    #[arg(long, default_value = "data")]
    data_directory: PathBuf,
    /// Compute once, print the live view and exit.
    #[arg(long)]
    once: bool,
    /// Write nav.csv into this directory and exit.
    #[arg(long)]
    replay: Option<PathBuf>,
    /// Last day of the replay (YYYYMMDD).
    #[arg(long)]
    through: Option<u32>,
    /// Write paper backfill batches (JSON lines) to this file and exit.
    #[arg(long)]
    batches: Option<PathBuf>,
    /// First trading day of the backfill batches (YYYYMMDD).
    #[arg(long, default_value_t = 20261201)]
    from: u32,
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
                    || cfg.portfolios != self.config.portfolios
                {
                    self.config_error =
                        Some("bind, publication or portfolio changes need a restart".into());
                } else {
                    self.config_error = None;
                }
                if cfg.notional_per_product != self.config.notional_per_product
                    || cfg.disabled != self.config.disabled
                {
                    println!(
                        "{}",
                        json!({"event":"config_reloaded",
                            "from":{"notional_per_product":self.config.notional_per_product,"disabled":self.config.disabled},
                            "to":{"notional_per_product":cfg.notional_per_product,"disabled":cfg.disabled}})
                    );
                    self.view = None;
                }
                self.config.notional_per_product = cfg.notional_per_product;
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
        let model = Model::build(self.config.universe(), &days, &self.config.portfolios)?;
        let mut view = model.snapshot(&self.config);
        let newest = days
            .iter()
            .filter_map(|d| d.keys().next_back().copied())
            .max()
            .unwrap_or(0);
        let waiting: Vec<_> = model
            .products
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
            "notional_per_product": self.config.notional_per_product, "disabled": self.config.disabled});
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

/// Panel writes: one product's switch, applied to the config file the
/// worker reloads, then reported back once the worker has recomputed.
struct Writer {
    config_path: PathBuf,
    notify: Arc<tokio::sync::Notify>,
    lock: tokio::sync::Mutex<()>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    symbol: String,
    enabled: Option<bool>,
}

/// Panel writes need no credential (user decision, 2026-12-17); another
/// site still cannot write through a visitor's browser.
fn same_origin(headers: &axum::http::HeaderMap) -> Result<(), String> {
    let header = |name: &str| headers.get(name).and_then(|h| h.to_str().ok());
    if header("sec-fetch-site") == Some("cross-site") {
        return Err("cross-origin writes are forbidden".into());
    }
    if let (Some(origin), Some(host)) = (header("origin"), header("host")) {
        if origin.split("://").nth(1) != Some(host) {
            return Err("cross-origin writes are forbidden".into());
        }
    }
    Ok(())
}

impl Writer {
    async fn apply(&self, change: &Change) -> Result<String> {
        let _guard = self.lock.lock().await;
        let mut cfg = Config::load(&self.config_path)?;
        let code = cfg
            .universe()
            .into_iter()
            .find(|p| p.code.eq_ignore_ascii_case(&change.symbol))
            .with_context(|| format!("unknown product {}", change.symbol))?
            .code
            .to_owned();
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
            json!({"event":"panel_write","symbol":code,"enabled":change.enabled})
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
    if let Err(e) = same_origin(headers) {
        return (StatusCode::FORBIDDEN, json!({"error": e}));
    }
    let code = match writer.apply(&change).await {
        Ok(code) => code,
        Err(e) => return (StatusCode::BAD_REQUEST, json!({"error": format!("{e:#}")})),
    };
    // The worker reloads and recomputes from cached days well within this wait.
    for _ in 0..100 {
        let v = shared.read().map(|v| v.clone()).unwrap_or(Value::Null);
        let row = &v["products"][code.as_str()];
        let applied = change.enabled.is_none_or(|e| row["enabled"] == json!(e));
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

/// Products of the view in table order.
fn view_products(view: &Value) -> Vec<&'static Product> {
    PRODUCTS
        .iter()
        .filter(|p| view["products"].get(p.code).is_some())
        .collect()
}

/// `/api/products`, in the shape of the 01 panel. The first product sits at
/// the instance root.
fn product_index(view: &Value) -> Value {
    let products: Vec<Value> = view_products(view)
        .into_iter()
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
        "valuation_lots": {"label": "目标手数", "notional_label": "目标持仓金额", "min": -10000, "max": 10000},
        "valuation_basis": format!("目标手数 = 下一交易日各组合（本板块和全商品）在该品种上的手数之和；每个组合满仓 = {} 万元名义，按信号日主力合约成交均价 × 合约乘数折手。目标持仓金额 = |目标手数| × 成交均价 × 合约乘数。",
            view["notional_per_product"].as_f64().unwrap_or(0.0) / 1e4)})
}

/// The product's net target across portfolios at the signal day's price.
fn valuation(view: &Value, p: &Product) -> Value {
    let row = &view["products"][p.code];
    let lots = row["net_lots"].as_i64();
    let price = row["price"].as_f64();
    let contract = row["contract"]
        .as_str()
        .map(|market| market.split_once(':').map_or(market, |(_, c)| c));
    json!({"lots": lots, "max_lots": lots.map(i64::abs), "contract": contract, "price": price,
        "price_day": view["signal_day"], "multiplier": p.multiplier,
        "min_lots": row["min_open_lots"],
        "max_notional": lots.zip(price).map(|(lots, price)| lots.abs() as f64 * price * p.multiplier)})
}

/// `/api/products/<symbol>` for the shared panel: one `day` frequency
/// listing the product's legs in every portfolio that holds it.
fn product_detail(view: &Value, symbol: &str) -> Option<Value> {
    let products = view_products(view);
    let (i, p) = products
        .iter()
        .enumerate()
        .find(|(_, p)| p.code.eq_ignore_ascii_case(symbol))?;
    let row = &view["products"][p.code];
    let enabled = row["enabled"].as_bool().unwrap_or(true);
    let round4 = |v: &Value| json!(v.as_f64().map(|x| (x * 1e4).round() / 1e4));
    let mut rules = Vec::new();
    let mut status = Vec::new();
    for (id, held) in row["portfolios"].as_object().into_iter().flatten() {
        let label = held["label"].as_str().unwrap_or(id);
        for leg in held["legs"].as_array().into_iter().flatten() {
            rules.push(json!({"factor": leg["factor"], "sign": if leg["side"] == "short_above" { -1 } else { 1 }, "NQ": "关闭"}));
            let signals: Vec<String> = leg["signals"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|s| s.as_i64().map_or("空".into(), |s| format!("{s:+}")))
                        .collect()
                })
                .unwrap_or_default();
            let side = if leg["side"] == "short_above" {
                "高于中位数做空"
            } else {
                "高于中位数做多"
            };
            status.push(json!([
                label,
                format!(
                    "{}（{}，持有{}日，权重{}）",
                    leg["label"].as_str().unwrap_or(""),
                    side,
                    leg["hold"],
                    round4(&leg["weight"])
                ),
                round4(&leg["raw"]),
                round4(&leg["median"]),
                signals.last().cloned().unwrap_or_else(|| "空".into()),
                signals.join(" "),
                leg["position"],
                null,
            ]));
        }
        status.push(json!([
            label,
            "组合仓位",
            null,
            null,
            null,
            null,
            round4(&held["units"]),
            held["lots"]
        ]));
    }
    let position = if view["ready"] == json!(true) {
        format!(
            "截面组合 · 目标 {} 手 {}（信号日 {}）",
            row["net_lots"]
                .as_i64()
                .map_or("—".into(), |l| format!("{l:+}")),
            row["contract"].as_str().unwrap_or(""),
            view["signal_day"],
        )
    } else {
        "截面组合 · 首次计算中".into()
    };
    let notional = view["notional_per_product"].as_f64().unwrap_or(0.0) / 1e4;
    Some(json!({
        "name": instance_name(),
        "strategy_group": instance_name(),
        "symbol": p.code,
        "exchange": p.exchange,
        "path": if i == 0 { String::new() } else { format!("products/{}/", p.code.to_lowercase()) },
        "enabled": enabled,
        "configured": ["day"],
        "frequencies": {"day": {"enabled": enabled, "rules": rules}},
        "aggregate": {"algorithm": "linear"},
        "product_lots": row["net_lots"],
        "window_parameters": {},
        "position_text": position,
        "factor_status": {
            "title": format!("信号日 {}，用于下一交易日开盘", view["signal_day"]),
            "columns": ["组合", "因子", "因子值", "组合中位数", "当前信号", "近5日信号", "仓位", "目标手数"],
            // Directional columns, coloured by sign.
            "signed": [4, 6, 7],
            "rows": status,
            "total": ["合计", null, null, null, null, null, null, row["net_lots"]],
        },
        "writable": true,
        "texts": {
            "native-readonly-notice": null,
            "strategy-hint": "日频截面组合：每个交易日收盘后计算，下一交易日开盘按新仓位调整。",
            "enabled-desc": "关闭后该品种在所有组合中的目标为 0，仍参加各组合的中位数。",
            "native-window-params": format!("每个组合在本组合品种内比较：信号 = sign(因子 − 当日中位数)，做空腿取反；持有 5 日的腿仓位 = 前 5 个信号均值（缺一天为空），高振幅持有 1 日（昨天的信号）。20 日日均成交量不足 1 万手或新上市前 120 个收益日，因子为空。组合仓位 = 有数的腿按权重平均；每个组合满仓 {notional} 万元，按信号日主力合约成交均价 × 合约乘数折手，不低于交易所最小开仓；品种目标 = 本板块组合 + 全商品组合。"),
            "product-hint": null,
            "product-algorithm-desc": "截面组合：板块内等金额，多因子按权重平均。",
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

fn build_model(cfg: &Config, data: &Path) -> Result<Model> {
    let mut tape = Tape::new(minute_root(), Some(data.join("daily")), cfg.universe())?;
    tape.refresh()?;
    Model::build(cfg.universe(), &tape.product_days(), &cfg.portfolios)
}

pub async fn run() -> Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    if let Some(name) = &config.name {
        INSTANCE.set(name.clone()).ok();
    }
    if let Some(dir) = &args.replay {
        let model = build_model(&config, &args.data_directory)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&write_replay(&model, dir, args.through)?)?
        );
        return Ok(());
    }
    if let Some(path) = &args.batches {
        let model = build_model(&config, &args.data_directory)?;
        let lines = write_batches(&model, &config, args.from, path)?;
        println!(
            "{}",
            json!({"batches": lines, "from": args.from, "through": model.signal_day(), "file": path})
        );
        return Ok(());
    }
    if args.once {
        let model = build_model(&config, &args.data_directory)?;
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
    // One publisher per portfolio, each its own group, outbox and token.
    let mut publishers = Vec::new();
    for q in &config.portfolios {
        if let Some(settings) = config.group_settings(q) {
            let products: Vec<&str> = q.products.iter().map(String::as_str).collect();
            let dir = args.data_directory.join("publication").join(&q.id);
            fs::create_dir_all(&dir)?;
            publishers.push((
                q.id.clone(),
                publication::Publisher::start(settings, &products, &dir)?,
            ));
        }
    }
    let shared: Shared = Arc::new(RwLock::new(
        json!({"name": instance_name(), "ready": false}),
    ));
    let notify = Arc::new(tokio::sync::Notify::new());
    let writer = Arc::new(Writer {
        config_path: args.config.clone(),
        notify: notify.clone(),
        lock: tokio::sync::Mutex::new(()),
    });
    let server = tokio::spawn(serve(config.bind.clone(), shared.clone(), writer));
    let mut worker = Worker {
        config_mtime: fs::metadata(&args.config).and_then(|m| m.modified()).ok(),
        config_path: args.config,
        tape: Tape::new(
            minute_root(),
            Some(args.data_directory.join("daily")),
            config.universe(),
        )?,
        config,
        config_error: None,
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
        if !publishers.is_empty() {
            let mut status = serde_json::Map::new();
            // Only a computed decision is sent, never a stale panel state.
            if let (Some(decision), Some(ms), true) = (
                &worker.published,
                worker.published_ms,
                worker.view.is_some(),
            ) {
                for (id, publisher) in &publishers {
                    match publication::Decision::from_record(
                        ms,
                        &json!({"signal_day": decision["signal_day"], "targets": decision["targets"][id]}),
                    ) {
                        Ok(decision) => publisher.observe(decision),
                        Err(e) => eprintln!(
                            "{}",
                            json!({"event":"publication_skipped","portfolio":id,"error":format!("{e:#}")})
                        ),
                    }
                }
            }
            for (id, publisher) in &publishers {
                status.insert(id.clone(), publisher.status());
            }
            view["publication"] = Value::Object(status);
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

    fn c(lots: f64, price: f64) -> ContractDay {
        let mut d = ContractDay::default();
        d.add(
            10,
            Some(price),
            Some(price * 1.01),
            Some(price),
            Some(lots),
            Some(price),
        );
        d
    }

    #[test]
    fn czce_decade_and_expiry_day() {
        let d = |y, m| NaiveDate::from_ymd_opt(y, m, 15);
        assert_eq!(expiry("rb2701", 20261211), d(2027, 1));
        assert_eq!(expiry("SA701", 20261211), d(2027, 1));
        assert_eq!(expiry("SA001", 20291211), d(2030, 1));
        assert_eq!(expiry("FG912", 20191211), d(2019, 12));
        assert_eq!(expiry("bad", 20261211), None);
    }

    #[test]
    fn day_price_high_close_and_amplitude() {
        let mut d = ContractDay::default();
        d.add(120, Some(9.0), Some(11.0), Some(10.0), Some(1.0), Some(4.0));
        d.add(60, None, None, None, Some(0.0), None);
        d.add(
            180,
            Some(8.0),
            Some(13.0),
            Some(12.0),
            Some(3.0),
            Some(12.0),
        );
        d.add(240, Some(7.0), Some(12.5), Some(10.0), Some(4.0), None);
        d.add(90, Some(5.0), Some(0.0), None, None, None);
        assert_eq!(d.price(), Some(10.0));
        assert_eq!(d.lots, 8.0);
        assert_eq!(d.open, Some(5.0));
        assert_eq!((d.high, d.close), (Some(13.0), Some(10.0)));
        assert!((d.amplitude().unwrap() - 0.3).abs() < 1e-12);
    }

    #[test]
    fn spreads_follow_eligibility_and_volume_ranks() {
        let mut day = DayFile::new();
        // Past its 15th on 2026-12-16: excluded from everything.
        day.insert("rb2612".into(), c(1e6, 100.0));
        day.insert("rb2701".into(), c(1000.0, 110.0));
        // Below 1% of the busiest contract (including the expired one).
        day.insert("rb2702".into(), c(9999.0, 999.0));
        day.insert("rb2705".into(), c(50_000.0, 100.0));
        day.insert("rb2710".into(), c(20_000.0, 90.0));
        let s = spreads(20261216, &day);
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

    #[test]
    fn compounding_and_windows_need_every_value() {
        let r = [Some(0.1), Some(-0.1), None, Some(0.2)];
        assert!((compounded(&r, 1, 2).unwrap() - (1.1 * 0.9 - 1.0)).abs() < 1e-12);
        assert_eq!(compounded(&r, 2, 2), None);
        assert_eq!(compounded(&r, 0, 2), None);
        assert_eq!(mean_window(&r, 3, 2), None);
        assert!((mean_window(&r, 1, 2).unwrap() - 0.0).abs() < 1e-12);
    }

    #[test]
    fn lots_round_and_respect_the_minimum_opening_order() {
        let ps = lookup("PS").unwrap();
        // 1e6 / (33_800 × 3) = 9.86 lots.
        assert_eq!(to_lots(1.0, 1e6, 33_800.0, ps), 10);
        // 0.2 × 9.86 = 1.97 lots: below half of PS's 5, so nothing.
        assert_eq!(to_lots(0.2, 1e6, 33_800.0, ps), 0);
        // 0.3 × 9.86 = 2.96 ≥ 2.5: the minimum, with the sign.
        assert_eq!(to_lots(-0.3, 1e6, 33_800.0, ps), -5);
        let rb = lookup("RB").unwrap();
        assert_eq!(to_lots(-1.0 / 3.0, 1e6, 3000.0, rb), -11);
        assert_eq!(to_lots(0.0, 1e6, 3000.0, rb), 0);
    }

    fn config(portfolios: Vec<Portfolio>) -> Config {
        Config {
            bind: String::new(),
            notional_per_product: 1e6,
            portfolios,
            disabled: BTreeSet::new(),
            name: None,
            publication: None,
        }
    }

    fn portfolio(id: &str, products: &[&str], legs: &[(Factor, Side, f64)]) -> Portfolio {
        Portfolio {
            id: id.into(),
            label: id.into(),
            products: products.iter().map(|s| (*s).to_owned()).collect(),
            legs: legs
                .iter()
                .map(|&(factor, side, weight)| Leg {
                    factor,
                    side,
                    weight,
                })
                .collect(),
        }
    }

    /// Product p's far contract trades p% below its near contract; prices
    /// drift by p bp a day and the day high is p‰ above the close.
    fn days(products: &[&Product], n: usize) -> Vec<BTreeMap<u32, DayFile>> {
        let start = NaiveDate::from_ymd_opt(2020, 6, 1).unwrap();
        (0..products.len())
            .map(|p| {
                (0..n)
                    .map(|i| {
                        let d = start + chrono::Duration::days(i as i64);
                        let near = 100.0 * (1.0 + p as f64 * 1e-4).powi(i as i32);
                        let code = products[p].code.to_lowercase();
                        let mut day = DayFile::new();
                        let mut main = ContractDay::default();
                        main.add(
                            10,
                            Some(near),
                            Some(near * (1.0 + p as f64 / 1000.0)),
                            Some(near),
                            Some(30_000.0),
                            Some(near),
                        );
                        day.insert(format!("{code}2601"), main);
                        day.insert(
                            format!("{code}2606"),
                            c(20_000.0, near / (1.0 + p as f64 / 100.0)),
                        );
                        (d.year() as u32 * 10000 + d.month() * 100 + d.day(), day)
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn legs_compare_within_their_portfolio_and_hold_their_windows() {
        let cfg = config(vec![
            portfolio(
                "black",
                &["RB", "HC", "J"],
                &[
                    (Factor::NearNext, Side::LongAbove, 3.0),
                    (Factor::HighAmplitude5d, Side::ShortAbove, 1.0),
                ],
            ),
            portfolio(
                "all",
                &["RB", "HC", "J", "A"],
                &[(Factor::Momentum40d, Side::LongAbove, 1.0)],
            ),
        ]);
        let universe = cfg.universe();
        assert_eq!(
            universe.iter().map(|p| p.code).collect::<Vec<_>>(),
            ["RB", "HC", "J", "A"]
        );
        let m = Model::build(universe.clone(), &days(&universe, 100), &cfg.portfolios).unwrap();
        let n = m.calendar.len();
        // Near−next grows with p: RB below the median, J above.
        let near = &m.legs[0][0];
        assert_eq!(near.signal[0][n - 1], Some(-1));
        assert_eq!(near.signal[1][n - 1], Some(0));
        assert_eq!(near.signal[2][n - 1], Some(1));
        // Amplitude also grows with p, and the short leg flips it.
        let amp = &m.legs[0][1];
        assert_eq!(amp.signal[2][n - 1], Some(-1));
        // Hold 1 is yesterday's signal; hold 5 the mean of five.
        assert_eq!(amp.position[2][n], Some(-1.0));
        assert_eq!(near.position[2][n], Some(1.0));
        // The 20-day volume filter voids the first 19 days.
        assert!(m.raw[0][0][18].is_none() && m.raw[0][0][19].is_some());
        // Momentum needs 40 returns (from day 1): first value on day 40.
        assert!(m.raw[2][0][39].is_none() && m.raw[2][0][40].is_some());
        // The all-commodities median includes A (p = 3).
        assert_eq!(m.legs[1][0].signal[3][n - 1], Some(1));
        // Weighted 3:1 — J: (3 × 1 − 1) / 4, RB: (−3 + 1) / 4, HC: 0.
        assert_eq!(m.units(0, 2, n), Some(0.5));
        assert_eq!(m.units(0, 0, n), Some(-0.5));
        assert_eq!(m.units(0, 1, n), Some(0.0));
        let d = m.decision_at(&cfg, n);
        let j = &d["black"].holdings["J"];
        assert_eq!(j.market.as_deref(), Some("DCE:j2601"));
        // 0.5 × 1e6 / (J's price × 100).
        let price = m.leader_price[2][n - 1].unwrap();
        assert_eq!(j.lots, (0.5 * 1e6 / (price * 100.0)).round() as i64);
        assert_eq!(d["black"].targets.len(), 3);
        let view = m.snapshot(&cfg);
        assert_eq!(
            view["products"]["J"]["net_lots"],
            json!(d["black"].holdings["J"].lots + d["all"].holdings["J"].lots)
        );
        // Disabled products trade nothing but stay in the medians.
        let mut off = cfg.clone();
        off.disabled.insert("J".into());
        let d = m.decision_at(&off, n);
        assert_eq!(d["black"].holdings["J"].lots, 0);
        assert_eq!(d["black"].holdings["J"].units, 0.5);
        let returns = portfolio_returns(&m);
        assert!(returns[0][n - 1].is_some());
    }

    #[test]
    fn deployed_configuration_is_the_research_specification() {
        let cfg: Config =
            serde_json::from_str(include_str!("../config/cn_futures_cross_sectional_01.json"))
                .unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.universe().len(), 45);
        let ids: Vec<_> = cfg.portfolios.iter().map(|q| q.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "chemical",
                "black",
                "nonferrous",
                "oils",
                "silicon",
                "commodities"
            ]
        );
        let black = &cfg.portfolios[1];
        assert_eq!(black.products.len(), 10);
        assert_eq!(black.legs.len(), 3);
        assert_eq!(cfg.portfolios[5].products.len(), 45);
        for q in &cfg.portfolios {
            if q.id == "commodities" {
                continue;
            }
            for code in &q.products {
                assert_eq!(
                    crate::cta_cn_futures::sectors::label(code),
                    q.label,
                    "{code}"
                );
            }
        }
    }

    #[test]
    fn writes_need_only_the_same_origin() {
        use axum::http::HeaderMap;
        let mut h = HeaderMap::new();
        assert!(same_origin(&h).is_ok());
        h.insert("host", "124.223.189.200".parse().unwrap());
        h.insert("origin", "http://124.223.189.200".parse().unwrap());
        assert!(same_origin(&h).is_ok());
        h.insert("origin", "http://evil.example".parse().unwrap());
        assert!(same_origin(&h).is_err());
        h.remove("origin");
        h.insert("sec-fetch-site", "cross-site".parse().unwrap());
        assert!(same_origin(&h).is_err());
    }

    #[tokio::test]
    async fn panel_write_switches_a_product_in_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cfg.json");
        let cfg = config(vec![portfolio(
            "black",
            &["RB", "HC"],
            &[(Factor::NearNext, Side::LongAbove, 1.0)],
        )]);
        fs::write(&path, serde_json::to_vec(&cfg).unwrap()).unwrap();
        let writer = Writer {
            config_path: path.clone(),
            notify: Arc::default(),
            lock: tokio::sync::Mutex::new(()),
        };
        let change = |symbol: &str, enabled| Change {
            symbol: symbol.into(),
            enabled,
        };
        assert_eq!(
            writer.apply(&change("hc", Some(false))).await.unwrap(),
            "HC"
        );
        assert!(Config::load(&path).unwrap().disabled.contains("HC"));
        assert!(writer.apply(&change("AU", Some(false))).await.is_err());
        writer.apply(&change("HC", Some(true))).await.unwrap();
        assert!(Config::load(&path).unwrap().disabled.is_empty());
    }
}
