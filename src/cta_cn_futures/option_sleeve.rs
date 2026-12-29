//! The IM option sleeve of the index 1-minute list (2026-12-24): two factors
//! on a guide series built from MO options, held in IM futures.
//!
//! * The guide of a trading day uses the futures month locked by the volumes
//!   of the earlier days ([`Lock`]). Each minute takes the call and the put of
//!   that month struck nearest to the month's futures close; the guide's close
//!   is (call + put) / futures and its open interest the sum of the two.
//! * `qlib158_STD60` and `oi_corr60` roll over guide bars only. They are then
//!   placed on the futures' minutes; a minute without a guide bar is missing.
//! * Smoothing, z-score, quantile and thresholds are those of the 1-minute
//!   new-library rules. The target is the mean of the two positions times the
//!   lots, rounded with halves away from zero.
//!
//! The position is a pure function of the bars. Archived days are replayed
//! once; the current day is replayed on every decision from everything that
//! has arrived, so late or repaired rows and restarts need no bookkeeping.
use super::{
    config::Config,
    history::{self, Dominant, History},
    live, newlib,
    newlib::{Ranks, Smoother, Windows},
};
use crate::cta_cn_linear::publication::{Decision, Publisher, Settings};
use anyhow::{ensure, Context as _, Result};
use chrono::{Datelike, NaiveDate, Timelike};
use clap::Parser;
use cn_futures_pbs::sources::redis::{Event as FeedEvent, RedisFeed};
use polars::prelude::{DataType, ParquetReader, SerReader};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};

const MINUTE: i64 = 60;
const SHANGHAI: i64 = 8 * 3600;
const WINDOW: usize = 60;
/// Index option minute bars, every CFFEX product and bar length together.
const TOPICS: [&str; 1] = ["mdl.13.78.*"];
/// Archived trading days replayed: the windows need 25, the rest lets the
/// held positions converge to those of the whole history.
const REPLAY_DAYS: usize = 90;
/// A minute is decided with what arrived once this long past its end.
const DEADLINE_MS: i64 = 20_000;
/// Futures minutes still missing this long past their end come from gRPC.
const FUTURES_GRACE_MS: i64 = 6_000;

// ------------------------------------------------------------------ contracts

/// `IM2701` -> (`2701`); only the product's own four-digit months.
fn future_month<'a>(product: &str, contract: &'a str) -> Option<&'a str> {
    contract
        .strip_prefix(product)
        .filter(|m| m.len() == 4 && m.bytes().all(|b| b.is_ascii_digit()))
}

/// `MO2701-C-4950` -> (`2701`, is call, 4950).
fn parse_option<'a>(product: &str, contract: &'a str) -> Option<(&'a str, bool, f64)> {
    let mut parts = contract.strip_prefix(product)?.split('-');
    let month = parts
        .next()
        .filter(|m| m.len() == 4 && m.bytes().all(|b| b.is_ascii_digit()))?;
    let call = match parts.next()? {
        "C" => true,
        "P" => false,
        _ => return None,
    };
    let strike = parts.next()?.parse().ok()?;
    parts.next().is_none().then_some((month, call, strike))
}

/// Months since year 0 of a `YYMM` code.
fn month_index(month: &str) -> Option<i64> {
    let code: i64 = month.parse().ok()?;
    Some((2000 + code / 100) * 12 + code % 100)
}

fn date(day: u32) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt((day / 10_000) as i32, day / 100 % 100, day % 100)
}

fn third_friday(index: i64) -> Option<NaiveDate> {
    let first =
        NaiveDate::from_ymd_opt(((index - 1) / 12) as i32, ((index - 1) % 12) as u32 + 1, 1)?;
    let offset = (4 - i64::from(first.weekday().num_days_from_monday())).rem_euclid(7);
    first.checked_add_signed(chrono::Duration::days(offset + 14))
}

/// The futures contract whose option month the guide uses. It moves after a
/// day's close and applies from the next trading day.
#[derive(Clone, Debug, Default, PartialEq)]
struct Lock {
    contract: Option<String>,
    pending: Option<(String, u32)>,
}
impl Lock {
    fn close(&mut self, product: &str, day: u32, volumes: &BTreeMap<String, f64>) -> Result<()> {
        let today = date(day).context("trading day")?;
        let current = i64::from(today.year()) * 12 + i64::from(today.month());
        let mut ranked: Vec<(i64, f64, &String)> = volumes
            .iter()
            .filter(|(_, volume)| **volume > 0.0)
            .filter_map(|(contract, &volume)| {
                let index = month_index(future_month(product, contract)?)?;
                (index >= current).then_some((index, volume, contract))
            })
            .collect();
        ranked.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.total_cmp(&a.1)));
        ranked.truncate(2);
        // The busier of the two nearest months, the nearer one on a tie.
        let Some(&(front, _, _)) = ranked.first() else {
            return Ok(());
        };
        let &(_, volume, leader) = ranked
            .iter()
            .max_by(|a, b| a.1.total_cmp(&b.1).then(b.0.cmp(&a.0)))
            .context("leader")?;
        let held = self
            .contract
            .as_ref()
            .map(|contract| (contract, volumes.get(contract).copied().unwrap_or(0.0)))
            .filter(|(_, held)| *held > 0.0);
        let Some((contract, held)) = held else {
            self.move_to(leader);
            return Ok(());
        };
        if contract == leader {
            self.pending = None;
            return Ok(());
        }
        let index = future_month(product, contract)
            .and_then(month_index)
            .context("locked month")?;
        let expiring = index == front
            && third_friday(index)
                .is_some_and(|expiry| (0..=7).contains(&(expiry - today).num_days()));
        if volume > held && (index == current || expiring) {
            self.move_to(leader);
            return Ok(());
        }
        if volume < 1.10 * held {
            self.pending = None;
            return Ok(());
        }
        let days = match &self.pending {
            Some((pending, days)) if pending == leader => days + 1,
            _ => 1,
        };
        if days >= 2 {
            self.move_to(leader);
        } else {
            self.pending = Some((leader.clone(), days));
        }
        Ok(())
    }
    fn move_to(&mut self, contract: &str) {
        self.contract = Some(contract.to_owned());
        self.pending = None;
    }
}

// ---------------------------------------------------------------- guide bars

#[derive(Clone, Copy, Debug, PartialEq)]
struct OptionBar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    open_interest: f64,
}
/// One minute's bars of the locked month, by contract.
type Chain = BTreeMap<String, OptionBar>;

#[derive(Clone, Copy, Debug, PartialEq)]
struct FutureBar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct Guide {
    close: f64,
    open_interest: f64,
    call: String,
    put: String,
}

fn guide(product: &str, chain: &Chain, future: &FutureBar) -> Option<Guide> {
    let positive = |values: [f64; 4]| values.iter().all(|v| *v > 0.0);
    if !positive([future.open, future.high, future.low, future.close]) {
        return None;
    }
    // The nearest strike; on a tie the busier contract, then name order.
    let nearest = |call: bool| {
        let mut best: Option<(f64, f64, &String, &OptionBar)> = None;
        for (contract, bar) in chain {
            let Some((_, side, strike)) = parse_option(product, contract) else {
                continue;
            };
            if side != call || !bar.close.is_finite() || bar.close <= 0.0 {
                continue;
            }
            let distance = (strike - future.close).abs();
            if best.is_none_or(|(d, v, _, _)| distance < d || (distance == d && bar.volume > v)) {
                best = Some((distance, bar.volume, contract, bar));
            }
        }
        best.map(|(_, _, contract, bar)| (contract.clone(), *bar))
    };
    let (call, c) = nearest(true)?;
    let (put, p) = nearest(false)?;
    if ![c, p]
        .iter()
        .all(|leg| positive([leg.open, leg.high, leg.low, leg.close]))
    {
        return None;
    }
    Some(Guide {
        close: (c.close + p.close) / future.close,
        open_interest: c.open_interest + p.open_interest,
        call,
        put,
    })
}

// ------------------------------------------------------------------- factors

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum OptionFactor {
    /// Sample deviation of the guide close over 60 bars, over the close.
    #[serde(rename = "qlib158_STD60")]
    Std60,
    /// Correlation of the open interest change with the guide return, 60 bars.
    #[serde(rename = "oi_corr60")]
    OiCorr60,
}
impl OptionFactor {
    fn name(self) -> &'static str {
        match self {
            Self::Std60 => "qlib158_STD60",
            Self::OiCorr60 => "oi_corr60",
        }
    }
    /// `bars` are the newest guide bars (close, open interest), oldest first.
    fn value(self, bars: &VecDeque<(f64, f64)>) -> Option<f64> {
        match self {
            Self::Std60 => {
                let start = bars.len().checked_sub(WINDOW)?;
                let closes: Vec<f64> = bars.range(start..).map(|b| b.0).collect();
                let (_, deviation) = moments(&closes);
                let last = *closes.last()?;
                (last != 0.0)
                    .then(|| deviation / last)
                    .filter(|v| v.is_finite())
            }
            Self::OiCorr60 => {
                let start = bars.len().checked_sub(WINDOW + 1)?;
                let bars: Vec<(f64, f64)> = bars.range(start..).copied().collect();
                let steps: Vec<f64> = bars.windows(2).map(|w| w[1].1 - w[0].1).collect();
                let returns: Vec<f64> = bars.windows(2).map(|w| w[1].0 / w[0].0 - 1.0).collect();
                let (ms, ds) = moments(&steps);
                let (mr, dr) = moments(&returns);
                let covariance = steps
                    .iter()
                    .zip(&returns)
                    .map(|(s, r)| (s - ms) * (r - mr))
                    .sum::<f64>()
                    / (WINDOW - 1) as f64;
                (ds > 0.0 && dr > 0.0)
                    .then(|| covariance / (ds * dr))
                    .filter(|v| v.is_finite())
            }
        }
    }
}

/// Mean and sample standard deviation; exactly 0 for equal values.
fn moments(values: &[f64]) -> (f64, f64) {
    let mean = newlib::mean(values);
    if values.iter().all(|v| *v == values[0]) {
        return (mean, 0.0);
    }
    let square = values.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>();
    (mean, (square / (values.len() - 1) as f64).sqrt())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub factor: OptionFactor,
    pub sign: i8,
    pub smoothing: usize,
}

#[derive(Clone)]
struct RuleState {
    rule: Rule,
    smoother: Smoother,
    filled: Option<f64>,
    window: VecDeque<f64>,
    ranks: Ranks,
    raw: Option<f64>,
    z: Option<f64>,
    quantile: Option<f64>,
    position: i8,
}
impl RuleState {
    fn new(rule: Rule) -> Self {
        Self {
            rule,
            smoother: Smoother::new(rule.smoothing),
            filled: None,
            window: VecDeque::new(),
            ranks: Ranks::new(Windows::MINUTE),
            raw: None,
            z: None,
            quantile: None,
            position: 0,
        }
    }
    fn observe(&mut self, raw: Option<f64>) {
        self.raw = raw;
        self.filled = self.smoother.observe(raw).or(self.filled);
        if let Some(value) = self.filled {
            if self.window.len() == Windows::MINUTE.z_window {
                self.window.pop_front();
            }
            self.window.push_back(value);
            if self.window.len() >= Windows::MINUTE.z_min {
                self.z = Some(clipped_zscore(self.window.make_contiguous()));
            }
        }
        self.quantile = self
            .ranks
            .observe(self.z.map(|z| z * f64::from(self.rule.sign)));
        if let Some(q) = self.quantile {
            if (self.position > 0 && q < 0.30) || (self.position < 0 && q > 0.70) {
                self.position = 0;
            }
            if self.position == 0 {
                self.position = i8::from(q > 0.90) - i8::from(q < 0.10);
            }
        }
    }
}

/// The newest value clipped to three deviations, scored in the clipped window.
fn clipped_zscore(values: &[f64]) -> f64 {
    let (mean, deviation) = moments(values);
    let (low, high) = (mean - 3.0 * deviation, mean + 3.0 * deviation);
    let clipped: Vec<f64> = values.iter().map(|v| v.clamp(low, high)).collect();
    let (mean, deviation) = moments(&clipped);
    if deviation > 0.0 {
        (clipped[clipped.len() - 1] - mean) / deviation
    } else {
        0.0
    }
}

/// The sleeve after a sequence of futures minutes.
#[derive(Clone)]
struct Sleeve {
    bars: VecDeque<(f64, f64)>,
    rules: Vec<RuleState>,
}
impl Sleeve {
    fn new(rules: &[Rule]) -> Self {
        Self {
            bars: VecDeque::new(),
            rules: rules.iter().copied().map(RuleState::new).collect(),
        }
    }
    /// One futures minute, with its guide bar if there was one.
    fn step(&mut self, guide: Option<&Guide>) {
        if let Some(guide) = guide {
            if self.bars.len() > WINDOW {
                self.bars.pop_front();
            }
            self.bars.push_back((guide.close, guide.open_interest));
        }
        for state in &mut self.rules {
            let raw = guide.and_then(|_| state.rule.factor.value(&self.bars));
            state.observe(raw);
        }
    }
    fn mean(&self) -> f64 {
        self.rules
            .iter()
            .map(|r| f64::from(r.position))
            .sum::<f64>()
            / self.rules.len() as f64
    }
    fn lots(&self, full: i32) -> i64 {
        (self.mean() * f64::from(full)).round() as i64
    }
    fn view(&self) -> Value {
        json!(self
            .rules
            .iter()
            .map(
                |r| json!({"factor": r.rule.factor.name(), "sign": r.rule.sign,
                "smoothing": r.rule.smoothing, "raw": r.raw, "z": r.z,
                "quantile": r.quantile, "position": r.position})
            )
            .collect::<Vec<_>>())
    }
}

// ------------------------------------------------------------------- archive

fn columns(path: &Path, names: &[&str]) -> Result<polars::prelude::DataFrame> {
    let file = std::fs::File::open(path).with_context(|| path.display().to_string())?;
    ParquetReader::new(std::io::BufReader::new(file))
        .with_columns(Some(names.iter().map(|n| (*n).to_owned()).collect()))
        .finish()
        .with_context(|| path.display().to_string())
}
fn floats(frame: &polars::prelude::DataFrame, name: &str) -> Result<Vec<f64>> {
    Ok(frame
        .column(name)?
        .cast(&DataType::Float64)?
        .f64()?
        .into_iter()
        .map(|v| v.unwrap_or(f64::NAN))
        .collect())
}
fn contracts(frame: &polars::prelude::DataFrame) -> Result<Vec<String>> {
    Ok(frame
        .column("contract_id")?
        .cast(&DataType::String)?
        .str()?
        .into_iter()
        .map(|v| v.unwrap_or_default().to_owned())
        .collect())
}
fn seconds(frame: &polars::prelude::DataFrame) -> Result<Vec<i64>> {
    frame
        .column("ts")?
        .i64()?
        .into_iter()
        .map(|v| v.context("null ts"))
        .collect()
}
fn days(directory: &Path) -> Result<BTreeSet<u32>> {
    Ok(std::fs::read_dir(directory)
        .with_context(|| directory.display().to_string())?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            (path.extension()? == "parquet")
                .then(|| path.file_stem()?.to_str()?.parse().ok())
                .flatten()
        })
        .collect())
}

/// Day files of one product: options, unadjusted futures and the adjusted
/// main series, whose minutes are the sleeve's clock.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Archive {
    pub options: PathBuf,
    pub futures: PathBuf,
    pub main: PathBuf,
}
/// Everything the archive settles.
#[derive(Clone)]
struct Base {
    /// The last archived trading day.
    day: u32,
    /// The month of the day after it.
    lock: String,
    sleeve: Sleeve,
    /// Contracts of the locked month seen in a minute of the last day.
    expected: usize,
}
struct Row<'a> {
    ts: i64,
    guide: Option<&'a Guide>,
    sleeve: &'a Sleeve,
}

impl Archive {
    fn file(directory: &Path, day: u32) -> PathBuf {
        directory.join(format!("{day}.parquet"))
    }
    fn days(&self) -> Result<Vec<u32>> {
        let (options, futures, main) = (
            days(&self.options)?,
            days(&self.futures)?,
            days(&self.main)?,
        );
        // The lock runs over the days both venues have; the newest day only
        // counts once its adjusted series is out as well.
        let last = main.last().copied().unwrap_or(0);
        Ok(options
            .intersection(&futures)
            .copied()
            .filter(|day| *day <= last)
            .collect())
    }
    fn volumes(&self, day: u32) -> Result<BTreeMap<String, f64>> {
        let frame = columns(&Self::file(&self.futures, day), &["contract_id", "volume"])?;
        let mut volumes = BTreeMap::new();
        for (contract, volume) in contracts(&frame)?
            .into_iter()
            .zip(floats(&frame, "volume")?)
        {
            if volume.is_finite() {
                *volumes.entry(contract).or_insert(0.0) += volume;
            }
        }
        Ok(volumes)
    }
    fn futures(&self, day: u32, contract: &str) -> Result<BTreeMap<i64, FutureBar>> {
        let frame = columns(
            &Self::file(&self.futures, day),
            &["contract_id", "ts", "open", "high", "low", "close"],
        )?;
        let price = |name| floats(&frame, name);
        let (open, high, low, close) = (
            price("open")?,
            price("high")?,
            price("low")?,
            price("close")?,
        );
        Ok(contracts(&frame)?
            .iter()
            .zip(seconds(&frame)?)
            .enumerate()
            .filter(|(_, (c, _))| *c == contract)
            .map(|(i, (_, ts))| {
                let bar = FutureBar {
                    open: open[i],
                    high: high[i],
                    low: low[i],
                    close: close[i],
                };
                (ts, bar)
            })
            .collect())
    }
    fn options(&self, day: u32, product: &str, month: &str) -> Result<BTreeMap<i64, Chain>> {
        let frame = columns(
            &Self::file(&self.options, day),
            &[
                "contract_id",
                "ts",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "open_interest",
            ],
        )?;
        let value = |name| floats(&frame, name);
        let (open, high, low, close) = (
            value("open")?,
            value("high")?,
            value("low")?,
            value("close")?,
        );
        let (volume, open_interest) = (value("volume")?, value("open_interest")?);
        let mut minutes: BTreeMap<i64, Chain> = BTreeMap::new();
        for (i, (contract, ts)) in contracts(&frame)?
            .into_iter()
            .zip(seconds(&frame)?)
            .enumerate()
        {
            if parse_option(product, &contract).is_some_and(|(m, _, _)| m == month) {
                minutes.entry(ts).or_default().insert(
                    contract,
                    OptionBar {
                        open: open[i],
                        high: high[i],
                        low: low[i],
                        close: close[i],
                        volume: volume[i],
                        open_interest: open_interest[i],
                    },
                );
            }
        }
        Ok(minutes)
    }
    /// Replays the archive through its last day (`through` at most); `seen`
    /// receives every replayed minute.
    fn replay(
        &self,
        cfg: &Settings1Min,
        through: Option<u32>,
        mut seen: impl FnMut(Row),
    ) -> Result<Base> {
        let days: Vec<u32> = self
            .days()?
            .into_iter()
            .filter(|day| through.is_none_or(|last| *day <= last))
            .collect();
        let &day = days.last().context("the archive has no complete day")?;
        // One small file a day over the whole history: read them in parallel.
        let threads = 4;
        let mut volumes = BTreeMap::new();
        std::thread::scope(|scope| -> Result<()> {
            let readers: Vec<_> = days
                .chunks(days.len().div_ceil(threads))
                .map(|chunk| {
                    scope.spawn(move || {
                        chunk
                            .iter()
                            .map(|&day| Ok((day, self.volumes(day)?)))
                            .collect::<Result<Vec<_>>>()
                    })
                })
                .collect();
            for reader in readers {
                volumes.extend(
                    reader
                        .join()
                        .map_err(|_| anyhow::anyhow!("archive reader panicked"))??,
                );
            }
            Ok(())
        })?;
        let first = days[days.len().saturating_sub(REPLAY_DAYS)];
        let (mut lock, mut sleeve) = (Lock::default(), Sleeve::new(&cfg.rules));
        let mut expected = 0;
        for &day in &days {
            if day >= first {
                let contract = lock.contract.clone();
                let (futures, options) = match &contract {
                    Some(contract) => {
                        let month = future_month(&cfg.product, contract).context("locked month")?;
                        (
                            self.futures(day, contract)?,
                            self.options(day, &cfg.option_product, month)?,
                        )
                    }
                    None => Default::default(),
                };
                expected = options.values().map(BTreeMap::len).max().unwrap_or(0);
                let clock: BTreeSet<i64> = {
                    let path = Self::file(&self.main, day);
                    seconds(&columns(&path, &["ts"])?)?.into_iter().collect()
                };
                for ts in clock {
                    let guide = futures
                        .get(&ts)
                        .zip(options.get(&ts))
                        .and_then(|(future, chain)| guide(&cfg.option_product, chain, future));
                    sleeve.step(guide.as_ref());
                    seen(Row {
                        ts,
                        guide: guide.as_ref(),
                        sleeve: &sleeve,
                    });
                }
            }
            lock.close(&cfg.product, day, &volumes[&day])?;
        }
        Ok(Base {
            day,
            lock: lock.contract.context("no locked month")?,
            sleeve,
            expected,
        })
    }
}

// ---------------------------------------------------------------- vendor rows

struct VendorRow {
    contract: String,
    ts: i64,
    bar: OptionBar,
}
/// One vendor CSV row (SecurityID, BarTime, Open, Close, High, Low, volume,
/// value, open interest, Unit, TradDay, ActionDay, ...). `None` for other
/// products and bar lengths and for bars outside continuous trading. The time
/// is the bar's right end.
fn vendor_row(product: &str, day: u32, line: &str) -> Result<Option<VendorRow>> {
    let fields: Vec<&str> = line.trim_end().split(',').collect();
    if parse_option(product, fields[0]).is_none() {
        return Ok(None);
    }
    ensure!(fields.len() >= 12, "short option row {line:?}");
    let compact = |text: &str| text.replace('-', "").parse::<u32>();
    if fields[9].trim() != "1" || compact(fields[10])? != day {
        return Ok(None);
    }
    let clock = fields[1].split(':').collect::<Vec<_>>();
    ensure!(clock.len() == 3, "bar time {:?}", fields[1]);
    let minute = clock[0].parse::<i64>()? * 60 + clock[1].parse::<i64>()? - 1;
    if !session_minutes().contains(&minute) {
        return Ok(None);
    }
    let number = |i: usize| {
        fields[i]
            .trim()
            .parse::<f64>()
            .with_context(|| format!("option field {i} in {line:?}"))
    };
    Ok(Some(VendorRow {
        contract: fields[0].to_owned(),
        ts: midnight(compact(fields[11])?)? + minute * MINUTE,
        bar: OptionBar {
            open: number(2)?,
            close: number(3)?,
            high: number(4)?,
            low: number(5)?,
            volume: number(6)?,
            open_interest: number(8)?,
        },
    }))
}
/// Unix seconds of 00:00 in Shanghai.
fn midnight(day: u32) -> Result<i64> {
    let start = date(day).and_then(|d| d.and_hms_opt(0, 0, 0));
    Ok(start.context("calendar day")?.and_utc().timestamp() - SHANGHAI)
}
/// The 240 index futures minutes, as minutes after midnight (left ends).
fn session_minutes() -> &'static BTreeSet<i64> {
    static MINUTES: std::sync::LazyLock<BTreeSet<i64>> = std::sync::LazyLock::new(|| {
        (9 * 60 + 30..11 * 60 + 30)
            .chain(13 * 60..15 * 60)
            .collect()
    });
    &MINUTES
}

/// The vendor's day file, read as it grows.
struct Tail {
    url: String,
    offset: u64,
    partial: Vec<u8>,
}
impl Tail {
    fn new(base: &str, day: u32) -> Self {
        Self {
            url: format!("{}/{day}/mdl_13_78_0.csv", base.trim_end_matches('/')),
            offset: 0,
            partial: Vec::new(),
        }
    }
    /// The complete lines added since the last call.
    async fn read(&mut self, http: &reqwest::Client) -> Result<Vec<String>> {
        let response = http
            .get(&self.url)
            .header("Range", format!("bytes={}-", self.offset))
            .send()
            .await?;
        // Nothing new (416), or no file yet before the open.
        if matches!(response.status().as_u16(), 404 | 416) {
            return Ok(Vec::new());
        }
        let response = response.error_for_status()?;
        ensure!(
            self.offset == 0 || response.status().as_u16() == 206,
            "vendor file server ignored the range"
        );
        let body = response.bytes().await?;
        self.offset += body.len() as u64;
        self.partial.extend_from_slice(&body);
        let end = self
            .partial
            .iter()
            .rposition(|b| *b == b'\n')
            .map_or(0, |i| i + 1);
        let lines = self.partial.drain(..end).collect::<Vec<u8>>();
        Ok(String::from_utf8_lossy(&lines)
            .lines()
            .map(str::to_owned)
            .collect())
    }
}

/// Subscribes in its own thread; the rows go through a bounded queue, and
/// whatever is lost comes back with the day file.
fn subscribe(endpoint: std::net::SocketAddrV4) -> Result<crossbeam_channel::Receiver<String>> {
    let (tx, rx) = crossbeam_channel::bounded(65_536);
    std::thread::Builder::new()
        .name("option-minutes".into())
        .spawn(move || {
            let mut feed = RedisFeed::new(endpoint, &TOPICS);
            loop {
                if let Some(FeedEvent::Message(message)) = feed.poll() {
                    let text = String::from_utf8_lossy(&message.payload).into_owned();
                    // Some relays repeat the topic in front of the row.
                    let row = text.split_once(" || ").map_or(text.as_str(), |(_, r)| r);
                    for line in row.lines() {
                        match tx.try_send(line.to_owned()) {
                            Err(crossbeam_channel::TrySendError::Disconnected(_)) => return,
                            Ok(()) | Err(crossbeam_channel::TrySendError::Full(_)) => {}
                        }
                    }
                }
            }
        })?;
    Ok(rx)
}

// -------------------------------------------------------------------- config

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Settings1Min {
    pub name: String,
    pub bind: String,
    /// Futures product traded, e.g. `IM`, and its options, e.g. `MO`.
    pub product: String,
    pub option_product: String,
    /// Contract size of the futures.
    pub multiplier: f64,
    /// Lots of a full position.
    pub lots: i32,
    pub rules: Vec<Rule>,
    pub archive: Archive,
    /// The vendor's day files, `<vendor_files>/<day>/mdl_13_78_0.csv`.
    pub vendor_files: String,
    pub redis_endpoint: std::net::SocketAddrV4,
    pub dominant_url: String,
    pub history_grpc: String,
    pub publication: Option<Settings>,
}
impl Settings1Min {
    fn load(path: &Path) -> Result<Self> {
        let cfg: Self = serde_json::from_slice(
            &std::fs::read(path).with_context(|| path.display().to_string())?,
        )?;
        ensure!(
            !cfg.rules.is_empty()
                && cfg
                    .rules
                    .iter()
                    .all(|r| matches!(r.sign, -1 | 1) && (1..=240).contains(&r.smoothing)),
            "rules need a sign of -1 or 1 and a smoothing of 1..240 bars"
        );
        ensure!((1..=100).contains(&cfg.lots), "lots must be 1..100");
        ensure!(cfg.multiplier > 0.0, "multiplier must be positive");
        ensure!(
            cfg.bind.parse::<std::net::SocketAddr>()?.ip().is_loopback(),
            "bind must be a loopback address"
        );
        if let Some(publication) = &cfg.publication {
            publication.validate()?;
        }
        Ok(cfg)
    }
    /// The futures side reuses the time-series worker's market code.
    fn market(&self) -> Result<Config> {
        serde_json::from_value(json!({
            "name": self.name, "exchange": "CFFEX", "symbol": self.product,
            "interval": "1h", "enabled": false,
            "dominant_url": self.dominant_url, "history_grpc": self.history_grpc,
            "history_days": 60, "redis_endpoint": self.redis_endpoint,
            "data_directory": "data", "bind": self.bind, "rules": [],
            "entry": {"factor_long_quantile": 0.9, "factor_short_quantile": 0.1,
                "nq_change_enabled": false, "nq_long_quantile": 0.5, "nq_short_quantile": 0.5},
            "exits": {"factor_exit_quantile_long": 0.3, "factor_exit_quantile_short": 0.7},
        }))
        .context("futures market settings")
    }
}

// -------------------------------------------------------------------- worker

/// The published position, kept across restarts for contracts still to clear.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
struct Record {
    trading_day: u32,
    decided_ms: i64,
    minute: i64,
    contract: String,
    lots: i64,
    /// Contracts held earlier, sent as explicit zeros.
    retired: BTreeSet<String>,
}
impl Record {
    fn targets(&self) -> BTreeMap<String, i64> {
        self.retired
            .iter()
            .map(|c| (format!("CFFEX:{c}"), 0))
            .chain([(format!("CFFEX:{}", self.contract), self.lots)])
            .collect()
    }
    /// The next record; the clock moves only with the position.
    fn next(&self, contract: &str, lots: i64, trading_day: u32, minute: i64, now_ms: i64) -> Self {
        let mut retired = self.retired.clone();
        if !self.contract.is_empty() {
            retired.insert(self.contract.clone());
        }
        retired.remove(contract);
        Self {
            trading_day,
            decided_ms: now_ms,
            minute,
            contract: contract.to_owned(),
            lots,
            retired,
        }
    }
    fn moved(&self, next: &Self) -> bool {
        self.contract != next.contract || self.lots != next.lots
    }
}

/// The current trading day's inputs.
struct Today {
    day: u32,
    main: Dominant,
    /// `main` with the locked month as its contract.
    locked: Dominant,
    options: BTreeMap<i64, Chain>,
    futures: BTreeMap<i64, FutureBar>,
    tail: Tail,
    input: Option<live::Input>,
    /// The last minute decided and whether earlier rows changed since.
    decided: Option<i64>,
    dirty: bool,
}
impl Today {
    fn minutes(&self) -> Result<impl Iterator<Item = i64>> {
        let start = midnight(self.day)?;
        Ok(session_minutes().iter().map(move |m| start + m * MINUTE))
    }
    fn insert(&mut self, row: VendorRow, month: &str, product: &str) {
        if parse_option(product, &row.contract).is_none_or(|(m, _, _)| m != month) {
            return;
        }
        let chain = self.options.entry(row.ts).or_default();
        if chain.get(&row.contract) != Some(&row.bar) {
            chain.insert(row.contract, row.bar);
            self.dirty |= self.decided.is_some_and(|d| row.ts <= d);
        }
    }
    fn insert_future(&mut self, row: &cn_market_proto::MinuteBar) {
        let bar = FutureBar {
            open: row.open,
            high: row.high,
            low: row.low,
            close: row.close,
        };
        let ts = row.open_time_ms / 1000;
        if !bar.close.is_finite() {
            return;
        }
        if self.futures.insert(ts, bar) != Some(bar) {
            self.dirty |= self.decided.is_some_and(|d| ts <= d);
        }
    }
}

fn log(value: Value) {
    println!("{value}");
    let _ = std::io::stdout().flush();
}
fn alert(event: &str, error: &anyhow::Error) {
    eprintln!("{}", json!({"event": event, "error": format!("{error:#}")}));
}

struct Worker {
    cfg: Settings1Min,
    market: Config,
    context: Option<live::Context>,
    base: Base,
    /// The newest archived option day, with or without its futures day.
    options_day: u32,
    dominant: Dominant,
    today: Option<Today>,
    record: Record,
    record_path: PathBuf,
    publisher: Option<Publisher>,
    sleeve: Sleeve,
    guide: Option<Guide>,
    http: reqwest::Client,
    error: Option<String>,
}

impl Worker {
    /// Records and publishes the position after `minute` of `day`.
    fn commit(&mut self, contract: &str, day: u32, minute: i64) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        let lots = self.sleeve.lots(self.cfg.lots);
        let next = self.record.next(contract, lots, day, minute, now);
        if self.record.moved(&next) {
            super::atomic(&self.record_path, &next)?;
            log(
                json!({"event": "target", "trading_day": day, "minute": minute,
                "contract": contract, "lots": lots, "mean": self.sleeve.mean(),
                "previous": {"contract": self.record.contract, "lots": self.record.lots}}),
            );
            self.record = next;
        }
        self.publish();
        Ok(())
    }
    fn publish(&self) {
        if let Some(publisher) = &self.publisher {
            if !self.record.contract.is_empty() {
                publisher.observe(Decision {
                    signal_day: self.record.trading_day,
                    trading_day: Some(self.record.trading_day),
                    decided_ms: self.record.decided_ms,
                    targets: self.record.targets(),
                });
            }
        }
    }
    /// A trading day opens with its first native quote.
    fn open(&mut self, day: u32) -> Result<()> {
        ensure!(
            self.base.day == self.dominant.source_trading_day,
            "the archive ends on {} but the preceding trading day is {}",
            self.base.day,
            self.dominant.source_trading_day
        );
        // Both can lag together when the futures day job failed; the option
        // archive then already holds a day the replay lacks.
        ensure!(
            self.options_day <= self.base.day || self.options_day >= day,
            "the futures archive ends on {} but options exist for {}",
            self.base.day,
            self.options_day
        );
        let main = self.dominant.for_day(day)?;
        let mut locked = main.clone();
        if locked.contract != self.base.lock {
            // The main contract is the second clock of the locked month.
            locked.secondary = Some(main.contract.clone());
            locked.contract = self.base.lock.clone();
        }
        log(
            json!({"event": "day", "trading_day": day, "contract": main.contract,
            "locked": self.base.lock, "archive_day": self.base.day}),
        );
        self.today = Some(Today {
            day,
            main,
            locked,
            options: BTreeMap::new(),
            futures: BTreeMap::new(),
            tail: Tail::new(&self.cfg.vendor_files, day),
            input: None,
            decided: None,
            dirty: false,
        });
        Ok(())
    }
    fn quote(&mut self, event: live::Event) -> Result<()> {
        let live::Event::Quote(quote) = event else {
            if let Some(today) = &mut self.today {
                today.input = None;
            }
            return Ok(());
        };
        if quote.trading_day <= self.base.day {
            return Ok(());
        }
        if self
            .today
            .as_ref()
            .is_none_or(|t| t.day < quote.trading_day)
        {
            self.open(quote.trading_day)?;
        }
        let (Some(today), Some(context)) = (&mut self.today, &self.context) else {
            return Ok(());
        };
        if today.input.is_none() {
            if quote.symbol() != today.locked.contract.as_bytes() {
                return Ok(());
            }
            // The minute it starts in is partial and comes from gRPC.
            today.input = Some(live::Input::new(
                context.clone(),
                self.cfg.multiplier,
                quote.exchange_ts_us / 1000,
            ));
        }
        let Some(input) = &mut today.input else {
            return Ok(());
        };
        match input.observe(live::Event::Quote(quote), &today.locked) {
            Ok(rows) => rows.iter().for_each(|row| today.insert_future(row)),
            Err(error) => {
                alert("futures_input_reset", &error);
                today.input = None;
            }
        }
        Ok(())
    }
    /// Seals minutes no further quote of the locked month will close (session
    /// ends, quiet spells). `venue_ms` was read before the queue was drained.
    fn clock(&mut self, now_ms: i64, venue_ms: i64) {
        let Some(today) = &mut self.today else {
            return;
        };
        let Some(input) = &mut today.input else {
            return;
        };
        match input.clock(now_ms, venue_ms, &today.locked) {
            Ok(rows) => rows.iter().for_each(|row| today.insert_future(row)),
            Err(error) => {
                alert("futures_input_reset", &error);
                today.input = None;
            }
        }
    }
    /// The next undecided minute that has ended.
    fn due(&self, now_ms: i64) -> Result<Option<i64>> {
        let Some(today) = &self.today else {
            return Ok(None);
        };
        let ended: Vec<i64> = today
            .minutes()?
            .take_while(|ts| (ts + MINUTE) * 1000 <= now_ms)
            .collect();
        let next = ended
            .iter()
            .copied()
            .find(|ts| today.decided.is_none_or(|d| *ts > d));
        // Minutes already overdue (a start or a stall) are decided together.
        Ok(match next {
            Some(first) => ended
                .iter()
                .copied()
                .rfind(|ts| (ts + MINUTE) * 1000 + DEADLINE_MS <= now_ms)
                .filter(|last| *last > first)
                .or(Some(first)),
            None => today.decided.filter(|_| today.dirty),
        })
    }
    /// Whether every input of the minute is there.
    fn complete(&self, ts: i64) -> bool {
        self.today.as_ref().is_some_and(|today| {
            let expected = today
                .options
                .range(..ts)
                .map(|(_, chain)| chain.len())
                .max()
                .unwrap_or(self.base.expected);
            today.futures.contains_key(&ts)
                && today
                    .options
                    .get(&ts)
                    .is_some_and(|chain| chain.len() >= expected.max(2))
        })
    }
    /// Replays today through `through` and commits the position.
    fn decide(&mut self, through: i64) -> Result<()> {
        let Some(today) = &mut self.today else {
            return Ok(());
        };
        let mut sleeve = self.base.sleeve.clone();
        let (mut last, mut missing) = (None, Vec::new());
        let minutes: Vec<i64> = today.minutes()?.take_while(|ts| *ts <= through).collect();
        for ts in minutes {
            last = today
                .futures
                .get(&ts)
                .zip(today.options.get(&ts))
                .and_then(|(future, chain)| guide(&self.cfg.option_product, chain, future));
            if last.is_none() {
                missing.push(ts);
            }
            sleeve.step(last.as_ref());
        }
        let repaired = std::mem::take(&mut today.dirty);
        today.decided = Some(through);
        let (day, contract) = (today.day, today.main.contract.clone());
        let future = today.futures.get(&through).map(|f| f.close);
        let count = today.options.get(&through).map_or(0, BTreeMap::len);
        self.sleeve = sleeve;
        self.guide = last;
        log(
            json!({"event": "minute", "minute": through, "repaired": repaired,
            "wall_lag_ms": chrono::Utc::now().timestamp_millis() - (through + MINUTE) * 1000,
            "future": future, "options": count, "guide": self.guide,
            "missing": missing.len(), "last_missing": missing.last(),
            "mean": self.sleeve.mean(), "rules": self.sleeve.view()}),
        );
        self.commit(&contract, day, through)
    }
    async fn repair_futures(&mut self) -> Result<()> {
        let Some(today) = &mut self.today else {
            return Ok(());
        };
        let start = midnight(today.day)? * 1000;
        let mut history = History::default();
        history
            .fetch(
                &self.market,
                &today.locked,
                start,
                chrono::Utc::now().timestamp_millis(),
            )
            .await?;
        for row in history.minutes.values() {
            // What the live feed already sealed stays.
            if super::recovery::closed(&history, row)
                && !today.futures.contains_key(&(row.open_time_ms / 1000))
            {
                today.insert_future(row);
            }
        }
        Ok(())
    }
    async fn read_tail(&mut self) -> Result<()> {
        let Some(today) = &mut self.today else {
            return Ok(());
        };
        let lines = today.tail.read(&self.http).await?;
        self.rows(lines.iter().map(String::as_str));
        Ok(())
    }
    fn rows<'a>(&mut self, lines: impl Iterator<Item = &'a str>) {
        let Some(today) = &mut self.today else {
            return;
        };
        let month = future_month(&self.cfg.product, &self.base.lock)
            .unwrap_or_default()
            .to_owned();
        for line in lines {
            match vendor_row(&self.cfg.option_product, today.day, line) {
                Ok(Some(row)) => today.insert(row, &month, &self.cfg.option_product),
                Ok(None) => {}
                Err(error) => alert("option_row_rejected", &error),
            }
        }
    }
    fn view(&self) -> Value {
        let today = self.today.as_ref();
        json!({
            "name": self.cfg.name, "product": self.cfg.product,
            "ready": self.error.is_none(), "error": self.error,
            "archive_day": self.base.day, "locked": self.base.lock,
            "trading_day": today.map(|t| t.day),
            "contract": today.map_or(&self.dominant.contract, |t| &t.main.contract),
            "minute": today.and_then(|t| t.decided),
            "option_minutes": today.map_or(0, |t| t.options.len()),
            "future_minutes": today.map_or(0, |t| t.futures.len()),
            "guide": self.guide, "mean": self.sleeve.mean(), "full_lots": self.cfg.lots,
            "rules": self.sleeve.view(), "target": self.record,
            "targets": self.record.targets(),
            "publication": self.publisher.as_ref().map(Publisher::status),
            "checked_ms": chrono::Utc::now().timestamp_millis(),
        })
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value = "data")]
    data_directory: PathBuf,
    /// Writes every replayed archive minute to this CSV file and exits.
    #[arg(long)]
    replay: Option<PathBuf>,
    /// Last archived day a replay reads.
    #[arg(long)]
    through: Option<u32>,
    /// With `--replay`: a vendor option file of the day after the replay, its
    /// futures minutes taken from the archive.
    #[arg(long, requires = "replay")]
    vendor_file: Option<PathBuf>,
}

fn write_replay(cfg: &Settings1Min, args: &Args, path: &Path) -> Result<Value> {
    let mut csv = std::io::BufWriter::new(std::fs::File::create(path)?);
    writeln!(csv, "ts,factor,raw,z,q,position")?;
    let text = |v: Option<f64>| v.map_or(String::new(), |v| format!("{v:.17e}"));
    let mut write = |row: Row| -> Result<()> {
        for r in &row.sleeve.rules {
            let z = r.z.map(|z| z * f64::from(r.rule.sign));
            let (raw, z, q) = (text(r.raw), text(z), text(r.quantile));
            let name = r.rule.factor.name();
            writeln!(csv, "{},{name},{raw},{z},{q},{}", row.ts, r.position)?;
        }
        writeln!(
            csv,
            "{},__guide__,{},{},,0",
            row.ts,
            text(row.guide.map(|g| g.close)),
            text(row.guide.map(|g| g.open_interest))
        )?;
        writeln!(
            csv,
            "{},__product__,{:.17e},,,{}",
            row.ts,
            row.sleeve.mean(),
            row.sleeve.lots(cfg.lots)
        )?;
        Ok(())
    };
    let mut failed = None;
    let base = cfg.archive.replay(cfg, args.through, |row| {
        if let Err(error) = write(row) {
            failed.get_or_insert(error);
        }
    })?;
    if let Some(error) = failed {
        return Err(error);
    }
    let mut sleeve = base.sleeve.clone();
    let mut vendor_day = None;
    if let Some(file) = &args.vendor_file {
        let day = days(&cfg.archive.futures)?
            .range(base.day + 1..)
            .next()
            .copied()
            .context("no futures day after the replay")?;
        let month = future_month(&cfg.product, &base.lock).context("locked month")?;
        let futures = cfg.archive.futures(day, &base.lock)?;
        let mut options: BTreeMap<i64, Chain> = BTreeMap::new();
        for line in std::fs::read_to_string(file)?.lines() {
            if let Some(row) = vendor_row(&cfg.option_product, day, line)? {
                if parse_option(&cfg.option_product, &row.contract)
                    .is_some_and(|(m, _, _)| m == month)
                {
                    options
                        .entry(row.ts)
                        .or_default()
                        .insert(row.contract, row.bar);
                }
            }
        }
        let start = midnight(day)?;
        for minute in session_minutes() {
            let ts = start + minute * MINUTE;
            let guide = futures
                .get(&ts)
                .zip(options.get(&ts))
                .and_then(|(future, chain)| guide(&cfg.option_product, chain, future));
            sleeve.step(guide.as_ref());
            write(Row {
                ts,
                guide: guide.as_ref(),
                sleeve: &sleeve,
            })?;
        }
        vendor_day = Some(day);
    }
    Ok(
        json!({"archive_day": base.day, "locked": base.lock, "vendor_day": vendor_day,
        "mean": sleeve.mean(), "lots": sleeve.lots(cfg.lots), "rules": sleeve.view()}),
    )
}

pub async fn run() -> Result<()> {
    let args = Args::parse();
    let cfg = Settings1Min::load(&args.config)?;
    if let Some(path) = &args.replay {
        let summary = write_replay(&cfg, &args, path)?;
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }
    std::fs::create_dir_all(&args.data_directory)?;
    // Two workers would publish against each other.
    let lock = std::fs::File::create(args.data_directory.join(".lock"))?;
    lock.try_lock()
        .map_err(|e| anyhow::anyhow!("another worker holds the data directory: {e}"))?;
    let market = cfg.market()?;
    let dominant = history::dominant(&market).await?;
    let base = {
        let cfg = cfg.clone();
        tokio::task::spawn_blocking(move || cfg.archive.replay(&cfg, None, |_| {})).await??
    };
    let record_path = args.data_directory.join("position.json");
    let record: Record = match std::fs::read(&record_path) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("decode position.json")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Record::default(),
        Err(e) => return Err(e.into()),
    };
    let publisher = cfg
        .publication
        .clone()
        .map(|s| Publisher::start(s, &[cfg.product.as_str()], &args.data_directory))
        .transpose()?;
    let (quotes, clocks, _ingress) = live::capture(cfg.redis_endpoint, [&market].into_iter())?;
    let quotes = quotes.into_iter().next().context("futures queue")?;
    let option_rows = subscribe(cfg.redis_endpoint)?;
    let shared: Arc<RwLock<Value>> = Arc::new(RwLock::new(Value::Null));
    let listener = tokio::net::TcpListener::bind(&cfg.bind).await?;
    let state = shared.clone();
    let app = axum::Router::new().route(
        "/state",
        axum::routing::get(move || {
            let view = state.read().map(|v| v.clone()).unwrap_or(Value::Null);
            async move { axum::Json(view) }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    log(
        json!({"event": "start", "name": cfg.name, "archive_day": base.day, "locked": base.lock,
        "mean": base.sleeve.mean(), "rules": base.sleeve.view()}),
    );
    let mut worker = Worker {
        market,
        context: None,
        sleeve: base.sleeve.clone(),
        base,
        options_day: 0,
        dominant,
        today: None,
        record,
        record_path,
        publisher,
        guide: None,
        http: reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()?,
        error: None,
        cfg,
    };
    if worker.record.contract.is_empty() {
        // The standing position a worker running through the last close holds.
        let main = &worker.dominant;
        let (contract, day) = (main.scheduled_next.clone(), main.source_trading_day);
        let minute = midnight(day)? + (15 * 60 - 1) * MINUTE;
        worker.commit(&contract, day, minute)?;
    } else {
        worker.publish();
    }
    let every = |seconds: u64| Duration::from_secs(seconds);
    let start = tokio::time::Instant::now();
    let (mut next_tail, mut next_repair, mut next_refresh) = (start, start, start);
    loop {
        ensure!(!server.is_finished(), "http server stopped");
        let mut failure = None;
        let venue_ms = clocks.get("CFFEX");
        while let Ok(event) = quotes.try_recv() {
            if let Err(error) = worker.quote(event) {
                failure = Some(error);
            }
        }
        let rows: Vec<String> = option_rows.try_iter().collect();
        worker.rows(rows.iter().map(String::as_str));
        let now = tokio::time::Instant::now();
        let now_ms = chrono::Utc::now().timestamp_millis();
        worker.clock(now_ms, venue_ms);
        if now >= next_refresh {
            next_refresh = now + every(60);
            if let Err(error) = refresh(&mut worker).await {
                failure = Some(error);
            }
        }
        if worker.today.is_some() && now >= next_tail {
            next_tail = now + every(3);
            if let Err(error) = worker.read_tail().await {
                failure = Some(error.context("vendor option file"));
            }
        }
        match worker.due(now_ms) {
            Ok(Some(minute)) => {
                let late = now_ms - (minute + MINUTE) * 1000;
                let has_future = worker
                    .today
                    .as_ref()
                    .is_some_and(|t| t.futures.contains_key(&minute));
                if !has_future && late > FUTURES_GRACE_MS && now >= next_repair {
                    next_repair = now + every(5);
                    if let Err(error) = worker.repair_futures().await {
                        failure = Some(error.context("futures minutes from gRPC"));
                    }
                }
                if worker.complete(minute) || late > DEADLINE_MS {
                    worker.decide(minute)?;
                }
            }
            Ok(None) => {}
            Err(error) => failure = Some(error),
        }
        if let Some(error) = failure {
            let text = format!("{error:#}");
            if worker.error.as_ref() != Some(&text) {
                alert("worker_error", &error);
            }
            worker.error = Some(text);
        } else if now + every(59) <= next_refresh {
            // Cleared by a refresh round without a failure.
            worker.error = None;
        }
        if let Ok(mut view) = shared.write() {
            *view = worker.view();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Follows the archive and the main contract; a newly archived day replaces
/// the live one.
async fn refresh(worker: &mut Worker) -> Result<()> {
    if worker.context.is_none() {
        worker.context = Some(history::parameters(&worker.market).await?);
    }
    let (settled, options_day) = {
        let archive = worker.cfg.archive.clone();
        tokio::task::spawn_blocking(move || -> Result<_> {
            let newest = days(&archive.options)?.last().copied().unwrap_or(0);
            Ok((archive.days()?.last().copied().unwrap_or(0), newest))
        })
        .await??
    };
    worker.options_day = options_day;
    let clock = chrono::Utc::now() + chrono::Duration::hours(8);
    // Never swap the history under a running day.
    let running = worker.today.is_some() && (9..16).contains(&clock.hour());
    if settled > worker.base.day && !running {
        let cfg = worker.cfg.clone();
        let base =
            tokio::task::spawn_blocking(move || cfg.archive.replay(&cfg, None, |_| {})).await??;
        log(
            json!({"event": "archive", "archive_day": base.day, "locked": base.lock,
            "mean": base.sleeve.mean(), "live_mean": worker.sleeve.mean(),
            "rules": base.sleeve.view(), "live_rules": worker.sleeve.view()}),
        );
        worker.today = worker.today.take().filter(|t| t.day > base.day);
        worker.sleeve = base.sleeve.clone();
        worker.base = base;
        worker.context = None;
    }
    if worker.today.is_none() {
        worker.dominant = history::dominant_with(&worker.market, Some(&worker.dominant)).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn volumes(rows: &[(&str, f64)]) -> BTreeMap<String, f64> {
        rows.iter().map(|(c, v)| ((*c).to_owned(), *v)).collect()
    }
    fn lock(contract: &str) -> Lock {
        Lock {
            contract: Some(contract.into()),
            pending: None,
        }
    }

    #[test]
    fn the_month_moves_after_two_days_or_at_once_near_expiry() {
        let mut state = Lock::default();
        let close = |state: &mut Lock, day, rows: &[(&str, f64)]| {
            state.close("IM", day, &volumes(rows)).unwrap();
            state.contract.clone().unwrap()
        };
        // Only the two nearest months compete.
        let rows = [("IM2611", 5.0), ("IM2612", 9.0), ("IM2703", 99.0)];
        assert_eq!(close(&mut state, 20261102, &rows), "IM2612");
        // 1.10x on two consecutive days, counted afresh after a break.
        let mut state = lock("IM2612");
        let ahead = [("IM2612", 100.0), ("IM2701", 111.0)];
        let level = [("IM2612", 100.0), ("IM2701", 109.0)];
        assert_eq!(close(&mut state, 20261123, &ahead), "IM2612");
        assert_eq!(close(&mut state, 20261124, &level), "IM2612");
        assert_eq!(close(&mut state, 20261125, &ahead), "IM2612");
        assert_eq!(close(&mut state, 20261126, &ahead), "IM2701");
        // In the delivery month any lead moves it at once.
        assert_eq!(close(&mut lock("IM2612"), 20261201, &level), "IM2701");
        // Within seven days of the third Friday as well; a dead lock always.
        assert_eq!(
            third_friday(2026 * 12 + 12),
            NaiveDate::from_ymd_opt(2026, 12, 18)
        );
        assert_eq!(
            close(&mut lock("IM2612"), 20261123, &[("IM2701", 1.0)]),
            "IM2701"
        );
    }

    fn option(close: f64, volume: f64, open_interest: f64) -> OptionBar {
        OptionBar {
            open: close,
            high: close,
            low: close,
            close,
            volume,
            open_interest,
        }
    }

    #[test]
    fn the_guide_takes_the_nearest_strikes_and_the_busier_on_a_tie() {
        let future = FutureBar {
            open: 7000.0,
            high: 7000.0,
            low: 7000.0,
            close: 7050.0,
        };
        let mut chain = Chain::from([
            ("MO2701-C-7000".to_owned(), option(150.0, 1.0, 10.0)),
            ("MO2701-C-7100".to_owned(), option(100.0, 2.0, 20.0)),
            ("MO2701-P-7000".to_owned(), option(90.0, 3.0, 30.0)),
            ("MO2701-P-7100".to_owned(), option(140.0, 3.0, 40.0)),
        ]);
        let bar = guide("MO", &chain, &future).unwrap();
        assert_eq!(
            (bar.call.as_str(), bar.put.as_str()),
            ("MO2701-C-7100", "MO2701-P-7000")
        );
        assert_eq!(bar.close, 190.0 / 7050.0);
        assert_eq!(bar.open_interest, 50.0);
        // A leg without a full price range voids the minute.
        chain.get_mut("MO2701-C-7100").unwrap().low = 0.0;
        assert_eq!(guide("MO", &chain, &future), None);
    }

    #[test]
    fn vendor_rows_keep_one_minute_continuous_bars_on_their_left_end() {
        let row = |time: &str, unit: &str| {
            format!("MO2701-C-7000,{time},1.0,4.0,5.0,0.5,7,700.0,41,{unit},2026-12-24,2026-12-24,{time},9")
        };
        let bar = |line: &str| vendor_row("MO", 20261224, line).unwrap();
        let first = bar(&row("09:31:00.000", "1")).unwrap();
        assert_eq!(first.ts, 1_798_075_800);
        assert_eq!(
            (
                first.bar.open,
                first.bar.high,
                first.bar.low,
                first.bar.close
            ),
            (1.0, 5.0, 0.5, 4.0)
        );
        assert_eq!((first.bar.volume, first.bar.open_interest), (7.0, 41.0));
        assert!(bar(&row("15:00:00.000", "1")).is_some());
        assert!(bar(&row("11:30:00.000", "1")).is_some());
        // The auction, longer bars, other products and days, the header.
        assert!(bar(&row("09:30:00.000", "1")).is_none());
        assert!(bar(&row("09:31:00.000", "3")).is_none());
        assert!(bar("SecurityID,BarTime").is_none());
        assert!(bar("IO2701-C-4000,09:31:00.000").is_none());
        assert!(vendor_row("MO", 20261225, &row("09:31:00.000", "1"))
            .unwrap()
            .is_none());
        assert!(vendor_row("MO", 20261224, "MO2701-C-7000,09:31:00.000,1").is_err());
    }

    #[test]
    fn a_roll_clears_the_old_contract_and_holding_it_again_does_not() {
        let first = Record::default().next("IM2703", 1, 20261225, 1, 1);
        assert_eq!(
            first.targets(),
            BTreeMap::from([("CFFEX:IM2703".to_owned(), 1)])
        );
        let rolled = first.next("IM2706", -1, 20270312, 2, 2);
        assert!(first.moved(&rolled));
        assert_eq!(
            rolled.targets(),
            BTreeMap::from([
                ("CFFEX:IM2703".to_owned(), 0),
                ("CFFEX:IM2706".to_owned(), -1)
            ])
        );
        let back = rolled.next("IM2703", 0, 20270315, 3, 3);
        assert_eq!(
            back.targets(),
            BTreeMap::from([
                ("CFFEX:IM2703".to_owned(), 0),
                ("CFFEX:IM2706".to_owned(), 0)
            ])
        );
        assert!(!back.moved(&back.next("IM2703", 0, 20270316, 4, 4)));
    }

    /// A worker on 2026-12-24 without network or publication.
    fn worker(directory: &Path) -> Worker {
        let mut cfg = Settings1Min::load(Path::new(
            "config/cta_cn_index_option/cn_futures_index_option_01.json",
        ))
        .unwrap();
        cfg.publication = None;
        let dominant = Dominant {
            contract: "IM2703".into(),
            trading_day: 20261223,
            source_trading_day: 20261223,
            scheduled_next: "IM2703".into(),
            secondary: None,
            secondary_next: None,
        };
        let sleeve = Sleeve::new(&cfg.rules);
        let mut worker = Worker {
            market: cfg.market().unwrap(),
            context: None,
            base: Base {
                day: 20261223,
                lock: "IM2701".into(),
                sleeve: sleeve.clone(),
                expected: 4,
            },
            options_day: 0,
            dominant,
            today: None,
            record: Record::default(),
            record_path: directory.join("position.json"),
            publisher: None,
            sleeve,
            guide: None,
            http: reqwest::Client::new(),
            error: None,
            cfg,
        };
        // An option day without its futures day: the replay has a hole.
        worker.options_day = 20261224;
        assert!(worker.open(20261225).is_err());
        worker.open(20261224).unwrap();
        worker
    }
    fn vendor(minute: i64, strike: u32, side: char, close: f64) -> String {
        let end = minute + 1;
        format!(
            "MO2701-{side}-{strike},{:02}:{:02}:00.000,{close},{close},{close},{close},5,1.0,{},1,\
             2026-12-24,2026-12-24,x,1\r\n",
            end / 60,
            end % 60,
            40 + minute % 7
        )
    }

    #[test]
    fn a_minute_is_decided_when_complete_or_late_and_late_rows_are_replayed() {
        let directory = tempfile::tempdir().unwrap();
        let mut w = worker(directory.path());
        let today = w.today.as_ref().unwrap();
        // Orders go to the main contract, prices come from the locked month.
        assert_eq!(today.main.contract, "IM2703");
        assert_eq!(today.locked.contract, "IM2701");
        assert_eq!(today.locked.secondary.as_deref(), Some("IM2703"));

        let start = midnight(20261224).unwrap();
        let first = 9 * 60 + 30;
        let ts = |minute: i64| start + minute * MINUTE;
        let end_ms = |minute: i64| (ts(minute) + MINUTE) * 1000;
        let future = |w: &mut Worker, minute: i64, close: f64| {
            w.today
                .as_mut()
                .unwrap()
                .insert_future(&cn_market_proto::MinuteBar {
                    open_time_ms: ts(minute) * 1000,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    ..Default::default()
                });
        };
        let rows = |minute: i64| {
            [
                vendor(minute, 7000, 'C', 100.0 + minute as f64 % 11.0),
                vendor(minute, 7000, 'P', 90.0),
                vendor(minute, 7100, 'C', 60.0),
                vendor(minute, 7100, 'P', 150.0),
            ]
        };
        assert_eq!(w.due(end_ms(first) - 1).unwrap(), None);
        assert_eq!(w.due(end_ms(first)).unwrap(), Some(ts(first)));
        let all = rows(first);
        w.rows(all[..3].iter().map(String::as_str));
        future(&mut w, first, 7010.0);
        assert!(!w.complete(ts(first)));
        w.rows(all[3..].iter().map(String::as_str));
        assert!(w.complete(ts(first)));
        w.decide(ts(first)).unwrap();
        assert_eq!(w.guide.as_ref().unwrap().call, "MO2701-C-7000");
        // Decided once; nothing is due until the next minute ends.
        assert_eq!(w.due(end_ms(first) + 5_000).unwrap(), None);
        assert_eq!(w.record.contract, "IM2703");

        // The second minute lacks a leg at its deadline: no guide bar.
        let second = rows(first + 1);
        w.rows(second[1..2].iter().map(String::as_str));
        future(&mut w, first + 1, 7010.0);
        assert!(!w.complete(ts(first + 1)));
        w.decide(ts(first + 1)).unwrap();
        assert_eq!(w.guide, None);
        assert_eq!(w.sleeve.bars.len(), 1);
        // Its late rows make the same minute due again, and it is replayed.
        w.rows(second.iter().map(String::as_str));
        assert_eq!(
            w.due(end_ms(first + 1) + 9_000).unwrap(),
            Some(ts(first + 1))
        );
        w.decide(ts(first + 1)).unwrap();
        assert_eq!(w.sleeve.bars.len(), 2);
        assert_eq!(w.due(end_ms(first + 1) + 9_000).unwrap(), None);
        // The same rows again change nothing.
        w.rows(second.iter().map(String::as_str));
        assert_eq!(w.due(end_ms(first + 1) + 9_000).unwrap(), None);

        // After a stall every overdue minute is decided in one replay.
        for minute in first + 2..first + 90 {
            future(&mut w, minute, 7010.0);
            w.rows(rows(minute).iter().map(String::as_str));
        }
        let stalled = end_ms(first + 89) + DEADLINE_MS;
        assert_eq!(w.due(stalled).unwrap(), Some(ts(first + 89)));
        w.decide(ts(first + 89)).unwrap();
        let raw: Vec<_> = w.sleeve.rules.iter().map(|r| r.raw).collect();
        assert!(raw.iter().all(Option::is_some), "{raw:?}");

        // A worker started now reaches the same state from the same rows.
        let other = tempfile::tempdir().unwrap();
        let mut again = worker(other.path());
        for minute in first..first + 90 {
            future(&mut again, minute, 7010.0);
            again.rows(rows(minute).iter().map(String::as_str));
        }
        again.decide(ts(first + 89)).unwrap();
        assert_eq!(
            raw,
            again.sleeve.rules.iter().map(|r| r.raw).collect::<Vec<_>>()
        );
    }

    #[test]
    fn half_the_mean_is_a_full_lot() {
        let rule = |factor, sign| Rule {
            factor,
            sign,
            smoothing: 60,
        };
        let mut sleeve = Sleeve::new(&[
            rule(OptionFactor::Std60, 1),
            rule(OptionFactor::OiCorr60, -1),
        ]);
        assert_eq!(sleeve.lots(1), 0);
        sleeve.rules[0].position = -1;
        assert_eq!(sleeve.lots(1), -1);
        sleeve.rules[1].position = 1;
        assert_eq!(sleeve.lots(1), 0);
    }
}
