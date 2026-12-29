//! Check the Perp S41 / Top6 research against Tardis data: rebuild one-minute
//! rows, run the live v4 engine, trade the live sizing at the 3-minute VWAP that
//! follows each signal, and chart PnL by symbol, by frequency and in total.
//!
//! The rules were fitted on data that includes the replayed days, so this
//! verifies the calculation and the execution assumption, not the strategy.
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDate};
use clap::{Parser, ValueEnum};
use flate2::read::MultiGzDecoder;
use mkt_signal::{
    common::amount_threshold::AmountThreshold,
    cta_perp::symbol::{
        bars::{Minute, DAY_SECS, MINUTE_SECS},
        config::{Profile, PROFILES},
        factor_series,
        params::{Params, Thresholds},
        FactorBook, FactorSeries, Frequency, SymbolRules,
    },
    factor_pub::{
        tardis_input::{ReplayEvent, ReplayInput},
        trade_flow_feature_pub::local_baseline::LocalBaselineAggregator,
    },
};
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const FREQUENCIES: [(Frequency, &str); 3] = [
    (Frequency::M5, "5m"),
    (Frequency::M15, "15m"),
    (Frequency::H1, "1h"),
];
const DAY_MINUTES: usize = 1440;
const MARK_MINUTES: usize = 60;
const REPORT: &str = include_str!("../../web/lgq_backtest_verify/report.html");

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Source {
    /// Rebuild the replayed days from Tardis trades and L2.
    Tardis,
    /// Read them from the stored minute history, to compare the two.
    History,
}

#[derive(Parser)]
struct Args {
    /// Root holding binance_usd_<symbol>/{trades,incremental_book_L2,derivative_ticker}.
    #[arg(long)]
    tardis_root: PathBuf,
    /// Copy of the live minute files, {SYMBOL}/{day}.f64; read only.
    #[arg(long)]
    history: PathBuf,
    /// Rebuilt Tardis minutes; existing days are reused.
    #[arg(long)]
    cache: PathBuf,
    /// Live settings: <environment>.json, amount_thresholds.json, market_rules.json.
    #[arg(long)]
    live_config: PathBuf,
    /// First and last replayed UTC day, inclusive.
    #[arg(long)]
    start: NaiveDate,
    #[arg(long)]
    end: NaiveDate,
    /// First warm-up day; must be in `history`.
    #[arg(long)]
    warmup_start: NaiveDate,
    #[arg(long, value_enum, default_value = "tardis")]
    source: Source,
    /// Merge Tardis snapshots into the held book instead of restarting it as the
    /// lgq files do. This is what a feed without snapshots amounts to, and what
    /// the live worker sees today. Needs its own --cache.
    #[arg(long)]
    merge_book_snapshots: bool,
    /// One-way cost on traded notional. The research files use 0.0002.
    #[arg(long, default_value_t = 0.0002)]
    fee_rate: f64,
    /// Execution window after the signal bar closes.
    #[arg(long, default_value_t = 3)]
    vwap_minutes: usize,
    #[arg(long, default_value_t = 64)]
    threads: usize,
    #[arg(long)]
    output: PathBuf,
}

/// Redis parameters of a deployment plus the tolerance of its executor.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveConfig {
    symbol_max_pos_u: BTreeMap<String, f64>,
    thresholds: Thresholds,
    target_tolerance_usdt: f64,
}

#[derive(Deserialize)]
struct SourceMonth {
    apply_month: String,
    symbols: BTreeMap<String, AmountThreshold>,
}

/// Exchange order limits.
#[derive(Clone, Copy)]
struct Limits {
    step: f64,
    min_qty: f64,
    min_notional: f64,
    tolerance: f64,
}

impl Limits {
    fn parse(rules: &Value, symbol: &str, tolerance: f64) -> Result<Self> {
        let field = |name: &str| -> Result<f64> {
            rules["symbols"][symbol][name]
                .as_str()
                .with_context(|| format!("{symbol}: no {name}"))?
                .parse()
                .context("invalid market rule")
        };
        Ok(Self {
            step: field("qty_step")?,
            min_qty: field("min_qty")?,
            min_notional: field("min_notional")?,
            tolerance,
        })
    }

    /// Part of `delta` the executor would trade: nothing inside the tolerance,
    /// whole steps otherwise. Orders that only reduce may be below the minimum
    /// notional, as on the exchange.
    fn order(&self, position: f64, delta: f64, price: f64) -> f64 {
        if delta.abs() * price <= self.tolerance {
            return 0.0;
        }
        let qty = (delta.abs() / self.step + 1e-9).floor() * self.step;
        let reduces = position * delta < 0.0 && qty <= position.abs() + self.step * 1e-6;
        if qty < self.min_qty * (1.0 - 1e-9) || (!reduces && qty * price < self.min_notional) {
            return 0.0;
        }
        qty.copysign(delta)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Fill {
    Vwap(usize),
    /// Research convention: the close that produced the signal.
    Close,
}

/// Additive accounts of one symbol, split by the factors' frequency.
#[derive(Clone, Copy, Default)]
struct Account {
    qty: f64,
    cash: f64,
    fee: f64,
    funding: f64,
}

impl Account {
    fn gross(&self, price: f64) -> f64 {
        self.cash + self.qty * price
    }
    fn net(&self, price: f64) -> f64 {
        self.gross(price) - self.fee - self.funding
    }
}

struct Trade {
    ts: i64,
    target: f64,
    qty: f64,
    signal_price: f64,
    price: f64,
    fee: f64,
}

#[derive(Default)]
struct Outcome {
    /// Net PnL per frequency at each hourly mark, starting at zero.
    marks: Vec<[f64; 3]>,
    gross: [f64; 3],
    fee: [f64; 3],
    funding: [f64; 3],
    turnover: f64,
    trades: Vec<Trade>,
    /// Decisions without a finite target or without trades in the window.
    skipped: usize,
}

struct Market<'a> {
    minutes: &'a [Minute],
    /// Index of the first replayed minute.
    start: usize,
    /// Settled rate by settlement time.
    funding: &'a BTreeMap<i64, f64>,
    fee_rate: f64,
}

/// Quote and base volume traded in `minutes`, as a volume-weighted price.
fn vwap(minutes: &[Minute]) -> Option<f64> {
    let (mut quote, mut base) = (0.0, 0.0);
    for side in minutes.iter().flat_map(|m| m.trade) {
        if side.amount > 0.0 && side.vwap > 0.0 {
            quote += side.amount;
            base += side.amount / side.vwap;
        }
    }
    (base > 0.0).then(|| quote / base)
}

fn simulate(
    market: &Market,
    rules: &SymbolRules,
    series: &[FactorSeries],
    max_pos_u: f64,
    limits: Limits,
    fill: Fill,
) -> Result<Outcome> {
    let Market { minutes, start, .. } = *market;
    let base = rules
        .factors
        .iter()
        .map(|r| r.frequency.minutes())
        .min()
        .context("no factors")?;
    if let Fill::Vwap(window) = fill {
        ensure!(
            (1..=base).contains(&window),
            "VWAP window exceeds the {base}m signal interval"
        );
    }
    ensure!(start > 0, "no minutes before the replay");
    let mut out = Outcome::default();
    let mut accounts = [Account::default(); 3];
    let mut pending: Option<(usize, [f64; 3], Trade)> = None;
    for i in start..=minutes.len() {
        // `i` is the boundary after minute `i - 1`.
        let ts = minutes[i - 1].ts + MINUTE_SECS;
        let close = minutes[i - 1].close;
        if pending.as_ref().is_some_and(|(at, ..)| *at == i) {
            let (_, changes, trade) = pending.take().context("no pending order")?;
            for (account, change) in accounts.iter_mut().zip(changes) {
                account.qty += change;
                account.cash -= change * trade.price;
                // Signed share, so offsetting frequencies add up to the real fee.
                account.fee += trade.fee * change / trade.qty;
            }
            out.turnover += trade.qty.abs() * trade.price;
            out.trades.push(trade);
        }
        if let Some(rate) = market.funding.get(&ts).filter(|_| i < minutes.len()) {
            for account in &mut accounts {
                account.funding += account.qty * close * rate;
            }
        }
        if (i - start) % MARK_MINUTES == 0 || i == minutes.len() {
            out.marks.push(accounts.map(|a| a.net(close)));
        }
        if i == minutes.len() || i % base != 0 {
            continue;
        }
        let mut target = [0.0; 3];
        let mut finite = close > 0.0;
        for (rule, factor) in rules.factors.iter().zip(series) {
            let bar = i / rule.frequency.minutes() - 1;
            finite &= factor.feature[bar].is_finite() && factor.target[bar].is_finite();
            let slot = FREQUENCIES
                .iter()
                .position(|(f, _)| *f == rule.frequency)
                .context("unknown frequency")?;
            target[slot] += factor.target[bar] / rules.factors.len() as f64;
        }
        let (at, price) = match fill {
            Fill::Vwap(window) => (
                i + window,
                minutes
                    .get(i..i + window)
                    .and_then(vwap)
                    .unwrap_or(f64::NAN),
            ),
            Fill::Close => (i + 1, close),
        };
        if !finite || !price.is_finite() {
            out.skipped += 1;
            continue;
        }
        let position: f64 = accounts.iter().map(|a| a.qty).sum();
        let gaps: [f64; 3] =
            std::array::from_fn(|k| target[k] * max_pos_u / close - accounts[k].qty);
        let delta: f64 = gaps.iter().sum();
        let qty = limits.order(position, delta, close);
        if qty != 0.0 {
            let trade = Trade {
                ts,
                target: target.iter().sum(),
                qty,
                signal_price: close,
                price,
                fee: qty.abs() * price * market.fee_rate,
            };
            pending = Some((at, gaps.map(|gap| gap * qty / delta), trade));
        }
    }
    ensure!(pending.is_none(), "an order was left unfilled");
    let last = minutes[minutes.len() - 1].close;
    out.gross = accounts.map(|a| a.gross(last));
    out.fee = accounts.map(|a| a.fee);
    out.funding = accounts.map(|a| a.funding);
    Ok(out)
}

fn day_path(root: &Path, symbol: &str, day: NaiveDate) -> PathBuf {
    root.join(symbol).join(format!("{day}.f64"))
}

fn day_start(day: NaiveDate) -> i64 {
    day.and_hms_opt(0, 0, 0)
        .map_or(0, |t| t.and_utc().timestamp())
}

/// Append one stored day, which must be complete, without touching the file.
fn read_day(path: &Path, day: NaiveDate, out: &mut Vec<Minute>) -> Result<()> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let width = Minute::columns().len() * 8;
    ensure!(
        bytes.len() == width * DAY_MINUTES,
        "{} is not a complete day",
        path.display()
    );
    for (i, row) in bytes.chunks_exact(width).enumerate() {
        let values: Vec<f64> = row
            .as_chunks::<8>()
            .0
            .iter()
            .map(|b| f64::from_le_bytes(*b))
            .collect();
        let mut minute = Minute::from_values(&values).context("invalid minute row")?;
        ensure!(
            minute.ts == day_start(day) + i as i64 * MINUTE_SECS,
            "{}: unexpected time in row {i}",
            path.display()
        );
        minute.fill_missing(out.last());
        out.push(minute);
    }
    Ok(())
}

fn tardis_path(root: &Path, kind: &str, symbol: &str, day: NaiveDate) -> PathBuf {
    root.join(format!(
        "binance_usd_{}/{kind}/binance-futures_{kind}_{day}_{symbol}.csv.gz",
        symbol.to_lowercase()
    ))
}

/// Rebuild one day. Every Tardis day file starts with a book snapshot that
/// replaces the book, so days do not depend on each other. That snapshot is
/// often stamped just before midnight: apply it, and drop only its minute.
fn rebuild_day(
    args: &Args,
    symbol: &str,
    day: NaiveDate,
    threshold: AmountThreshold,
) -> Result<()> {
    let file = |kind| {
        let path = tardis_path(&args.tardis_root, kind, symbol, day);
        ensure!(path.is_file(), "missing {}", path.display());
        Ok(path)
    };
    let mut input = ReplayInput::from_files(
        vec![file("trades")?],
        vec![file("incremental_book_L2")?],
        symbol,
    )?;
    let start = day_start(day);
    let end_us = (start + DAY_SECS) * 1_000_000;
    let mut aggregator = LocalBaselineAggregator::new();
    aggregator.enable_full_depth();
    if !args.merge_book_snapshots {
        aggregator.replace_book_on_snapshot();
    }
    let mut rows: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    let mut drain = |aggregator: &mut LocalBaselineAggregator| {
        aggregator.drain_ten_second_bars();
        for bar in aggregator.drain_sixty_second_bars() {
            let minute = Minute::from_baseline(&bar);
            rows.insert(minute.ts, minute.values());
        }
    };
    while let Some(event) = input.next_event()? {
        let ts = event.timestamp_us();
        if ts >= end_us {
            break;
        }
        match event {
            ReplayEvent::Trade(t) => {
                aggregator.on_trade_with_threshold(ts, t.side == 'B', t.price, t.amount, threshold);
            }
            ReplayEvent::Book(b) => {
                aggregator.on_book(ts, b.is_snapshot, &b.bids, &b.asks);
            }
        }
        drain(&mut aggregator);
    }
    aggregator.flush_until_ms(end_us / 1000);
    drain(&mut aggregator);
    let width = Minute::columns().len();
    let mut bytes = Vec::with_capacity(DAY_MINUTES * width * 8);
    let (mut missing, mut bookless) = (0, 0);
    for i in 0..DAY_MINUTES as i64 {
        let ts = start + i * MINUTE_SECS;
        let row = rows.remove(&ts).unwrap_or_else(|| {
            missing += 1;
            let mut row = vec![f64::NAN; width];
            row[0] = ts as f64;
            row
        });
        // Column 2 is the best bid.
        bookless += usize::from(row[2].is_nan());
        bytes.extend(row.iter().flat_map(|v| v.to_le_bytes()));
    }
    ensure!(
        missing <= 5 && bookless <= 5,
        "{symbol} {day}: {missing} minutes missing, {bookless} without a book"
    );
    let path = day_path(&args.cache, symbol, day);
    fs::create_dir_all(path.parent().context("no cache directory")?)?;
    let partial = path.with_extension("partial");
    fs::write(&partial, bytes)?;
    fs::rename(partial, path)?;
    Ok(())
}

/// Rates by settlement time: the last quote before each settlement still
/// carries the rate that is about to be paid.
fn funding_day(root: &Path, symbol: &str, day: NaiveDate) -> Result<BTreeMap<i64, f64>> {
    let path = tardis_path(root, "derivative_ticker", symbol, day);
    let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
    let mut lines = BufReader::new(MultiGzDecoder::new(file)).lines();
    let header = lines.next().context("empty derivative_ticker")??;
    let column = |name: &str| {
        header
            .split(',')
            .position(|c| c == name)
            .with_context(|| format!("no {name} column"))
    };
    let (at, rate) = (column("funding_timestamp")?, column("funding_rate")?);
    let mut out = BTreeMap::new();
    for line in lines {
        let line = line?;
        let cells: Vec<&str> = line.split(',').collect();
        if let (Some(Ok(at)), Some(Ok(rate))) = (
            cells.get(at).map(|v| v.parse::<i64>()),
            cells.get(rate).map(|v| v.parse::<f64>()),
        ) {
            out.insert(at / 1_000_000, rate);
        }
    }
    Ok(out)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

struct Strategy {
    profile: Profile,
    book: FactorBook,
    live: LiveConfig,
}

fn load_strategies(args: &Args) -> Result<Vec<Strategy>> {
    PROFILES
        .into_iter()
        .map(|profile| {
            let live: LiveConfig = read_json(
                &args
                    .live_config
                    .join(format!("{}.json", profile.environment)),
            )?;
            let mut book = FactorBook::parse(profile.book)?;
            if !profile.symbols.is_empty() {
                book.symbols
                    .retain(|s, _| profile.symbols.contains(&s.as_str()));
            }
            Params {
                symbol_max_pos_u: live.symbol_max_pos_u.clone(),
                thresholds: live.thresholds,
            }
            .validate(book.symbols.keys())
            .with_context(|| profile.environment.to_string())?;
            Ok(Strategy {
                profile,
                book,
                live,
            })
        })
        .collect()
}

fn add(total: &mut [f64; 3], part: &[f64; 3]) {
    total.iter_mut().zip(part).for_each(|(t, p)| *t += p);
}

fn max_drawdown(curve: &[f64]) -> f64 {
    let mut peak = f64::NEG_INFINITY;
    curve.iter().fold(0.0, |worst: f64, v| {
        peak = peak.max(*v);
        worst.max(peak - v)
    })
}

fn time_text(ts: i64) -> String {
    DateTime::from_timestamp(ts, 0).map_or_else(String::new, |t| t.format("%F %R").to_string())
}

/// Write the CSV files of one strategy and return its part of the report.
fn write_strategy(
    args: &Args,
    strategy: &Strategy,
    results: &BTreeMap<String, (Outcome, Outcome)>,
    times: &[i64],
) -> Result<Value> {
    let dir = args.output.join(strategy.profile.environment);
    fs::create_dir_all(&dir)?;
    let mut trades = BufWriter::new(File::create(dir.join("trades.csv"))?);
    writeln!(
        trades,
        "signal_time_utc,symbol,target,qty,signal_close,fill_vwap,fee_usdt"
    )?;
    let mut by_frequency = vec![[0.0; 3]; times.len()];
    let mut at_close = vec![0.0; times.len()];
    let (mut gross, mut fee, mut funding) = ([0.0; 3], [0.0; 3], [0.0; 3]);
    let mut symbols = Vec::new();
    for (symbol, (outcome, reference)) in results {
        ensure!(
            outcome.marks.len() == times.len(),
            "{symbol}: marks do not line up"
        );
        for (i, mark) in outcome.marks.iter().enumerate() {
            add(&mut by_frequency[i], mark);
            at_close[i] += reference.marks[i].iter().sum::<f64>();
        }
        add(&mut gross, &outcome.gross);
        add(&mut fee, &outcome.fee);
        add(&mut funding, &outcome.funding);
        for t in &outcome.trades {
            writeln!(
                trades,
                "{},{symbol},{},{},{},{},{}",
                time_text(t.ts),
                t.target,
                t.qty,
                t.signal_price,
                t.price,
                t.fee
            )?;
        }
        let curve: Vec<f64> = outcome.marks.iter().map(|m| m.iter().sum()).collect();
        symbols.push(json!({
            "name": symbol,
            "gross": outcome.gross.iter().sum::<f64>(),
            "fee": outcome.fee.iter().sum::<f64>(),
            "funding": outcome.funding.iter().sum::<f64>(),
            "turnover": outcome.turnover,
            "trades": outcome.trades.len(),
            "skipped": outcome.skipped,
            "max_pos_u": strategy.live.symbol_max_pos_u[symbol],
            "net": curve,
        }));
    }
    trades.flush()?;
    let total: Vec<f64> = by_frequency.iter().map(|m| m.iter().sum()).collect();
    let mut curves = BufWriter::new(File::create(dir.join("pnl.csv"))?);
    write!(curves, "time_utc,total,total_at_signal_close,5m,15m,1h")?;
    for symbol in results.keys() {
        write!(curves, ",{symbol}")?;
    }
    writeln!(curves)?;
    for (i, ts) in times.iter().enumerate() {
        let [m5, m15, h1] = by_frequency[i];
        write!(
            curves,
            "{},{},{},{m5},{m15},{h1}",
            time_text(*ts),
            total[i],
            at_close[i]
        )?;
        for (outcome, _) in results.values() {
            write!(curves, ",{}", outcome.marks[i].iter().sum::<f64>())?;
        }
        writeln!(curves)?;
    }
    curves.flush()?;
    let turnover: f64 = results.values().map(|(o, _)| o.turnover).sum();
    let (gross_sum, fee_sum, funding_sum): (f64, f64, f64) =
        (gross.iter().sum(), fee.iter().sum(), funding.iter().sum());
    let net = total[total.len() - 1];
    ensure!(
        (net - (gross_sum - fee_sum - funding_sum)).abs() < 1e-6,
        "PnL parts do not add up"
    );
    let count = |f: Frequency| {
        strategy
            .book
            .symbols
            .values()
            .flat_map(|s| &s.factors)
            .filter(|r| r.frequency == f)
            .count()
    };
    println!(
        "{:<30} net {net:>9.2}  gross {gross_sum:>9.2}  fee {fee_sum:>8.2}  funding {funding_sum:>7.2}  \
         turnover {turnover:>11.0}  trades {:>6}  max drawdown {:>7.2}  at signal close {:>9.2}  skipped {}",
        strategy.profile.environment,
        results.values().map(|(o, _)| o.trades.len()).sum::<usize>(),
        max_drawdown(&total),
        at_close[at_close.len() - 1],
        results.values().map(|(o, _)| o.skipped).sum::<usize>(),
    );
    Ok(json!({
        "environment": strategy.profile.environment,
        "label": strategy.profile.label,
        "limit": strategy.live.symbol_max_pos_u.values().sum::<f64>(),
        "tolerance": strategy.live.target_tolerance_usdt,
        "drawdown": max_drawdown(&total),
        "at_close": at_close,
        "frequencies": FREQUENCIES.iter().enumerate().map(|(k, (f, name))| json!({
            "name": name,
            "factors": count(*f),
            "gross": gross[k],
            "fee": fee[k],
            "funding": funding[k],
            "net": by_frequency.iter().map(|m| m[k]).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "symbols": symbols,
    }))
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.warmup_start < args.start && args.start <= args.end,
        "days must be ordered warmup-start < start <= end"
    );
    ensure!(
        args.fee_rate.is_finite() && args.fee_rate >= 0.0,
        "invalid fee rate"
    );
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build_global()?;
    let clock = Instant::now();
    let strategies = load_strategies(&args)?;
    let symbols: BTreeSet<String> = strategies
        .iter()
        .flat_map(|s| s.book.symbols.keys().cloned())
        .collect();
    let replayed: Vec<NaiveDate> = args
        .start
        .iter_days()
        .take_while(|d| *d <= args.end)
        .collect();
    let rules: Value = read_json(&args.live_config.join("market_rules.json"))?;

    if args.source == Source::Tardis {
        let thresholds: SourceMonth = read_json(&args.live_config.join("amount_thresholds.json"))?;
        let mut work = Vec::new();
        for symbol in &symbols {
            let threshold = *thresholds
                .symbols
                .get(symbol)
                .with_context(|| format!("{symbol}: no order-size thresholds"))?;
            ensure!(
                threshold.is_online(),
                "{symbol}: invalid order-size thresholds"
            );
            for day in &replayed {
                if day_path(&args.cache, symbol, *day).is_file() {
                    continue;
                }
                ensure!(
                    day.format("%Y-%m").to_string() == thresholds.apply_month,
                    "{day}: order-size thresholds apply to {}",
                    thresholds.apply_month
                );
                let book = tardis_path(&args.tardis_root, "incremental_book_L2", symbol, *day);
                let size = fs::metadata(&book)
                    .with_context(|| format!("missing {}", book.display()))?
                    .len();
                work.push((size, symbol, *day, threshold));
            }
        }
        // Largest first, handed out one by one, so no big day is left for last.
        work.sort_by_key(|(size, ..)| std::cmp::Reverse(*size));
        eprintln!("rebuilding {} symbol-days from Tardis", work.len());
        work.into_iter()
            .par_bridge()
            .try_for_each(|(_, symbol, day, threshold)| {
                rebuild_day(&args, symbol, day, threshold)
                    .with_context(|| format!("rebuild {symbol} {day}"))
            })?;
        eprintln!("minutes ready after {:.0?}", clock.elapsed());
    }

    let warmup = args
        .warmup_start
        .iter_days()
        .take_while(|d| *d < args.start)
        .count();
    let start = warmup * DAY_MINUTES;
    let data: BTreeMap<String, (Vec<Minute>, BTreeMap<i64, f64>)> = symbols
        .par_iter()
        .map(|symbol| {
            let mut minutes = Vec::with_capacity(start + replayed.len() * DAY_MINUTES);
            for day in args.warmup_start.iter_days().take(warmup) {
                read_day(&day_path(&args.history, symbol, day), day, &mut minutes)?;
            }
            let root = match args.source {
                Source::Tardis => &args.cache,
                Source::History => &args.history,
            };
            for day in &replayed {
                read_day(&day_path(root, symbol, *day), *day, &mut minutes)?;
            }
            let funding: Vec<_> = replayed
                .par_iter()
                .map(|day| funding_day(&args.tardis_root, symbol, *day))
                .collect::<Result<_>>()?;
            let mut rates = BTreeMap::new();
            funding.into_iter().for_each(|day| rates.extend(day));
            Ok((symbol.clone(), (minutes, rates)))
        })
        .collect::<Result<_>>()?;
    eprintln!("data loaded after {:.0?}", clock.elapsed());

    let jobs: Vec<(usize, &String)> = strategies
        .iter()
        .enumerate()
        .flat_map(|(i, s)| s.book.symbols.keys().map(move |symbol| (i, symbol)))
        .collect();
    let outcomes: Vec<(usize, String, (Outcome, Outcome))> = jobs
        .into_par_iter()
        .map(|(i, symbol)| {
            let strategy = &strategies[i];
            let book = &strategy.book.symbols[symbol];
            let (minutes, funding) = &data[symbol];
            let series = factor_series(minutes, &book.factors, &strategy.live.thresholds)?;
            let market = Market {
                minutes,
                start,
                funding,
                fee_rate: args.fee_rate,
            };
            let limits = Limits::parse(&rules, symbol, strategy.live.target_tolerance_usdt)?;
            let max_pos_u = strategy.live.symbol_max_pos_u[symbol];
            let run = |fill| simulate(&market, book, &series, max_pos_u, limits, fill);
            Ok((
                i,
                symbol.clone(),
                (run(Fill::Vwap(args.vwap_minutes))?, run(Fill::Close)?),
            ))
        })
        .collect::<Result<_>>()?;
    let mut results: Vec<BTreeMap<String, (Outcome, Outcome)>> =
        strategies.iter().map(|_| BTreeMap::new()).collect();
    for (i, symbol, outcome) in outcomes {
        results[i].insert(symbol, outcome);
    }

    let first = day_start(args.start);
    let times: Vec<i64> = (0..=replayed.len() * DAY_MINUTES / MARK_MINUTES)
        .map(|i| first + (i * MARK_MINUTES) as i64 * MINUTE_SECS)
        .collect();
    fs::create_dir_all(&args.output)?;
    let sections = strategies
        .iter()
        .zip(&results)
        .map(|(strategy, results)| write_strategy(&args, strategy, results, &times))
        .collect::<Result<Vec<_>>>()?;
    let report = json!({
        "start": args.start.to_string(),
        "end": args.end.to_string(),
        "fee_rate": args.fee_rate,
        "vwap_minutes": args.vwap_minutes,
        "source": match args.source {
            Source::Tardis if args.merge_book_snapshots => "Tardis（盘口连续，不重置）",
            Source::Tardis => "Tardis（快照处重置盘口，与 lgq 一致）", Source::History => "线上分钟历史" },
        "times": times,
        "strategies": sections,
    });
    let path = args.output.join("report.html");
    // "</" cannot appear inside the script element that holds the data.
    let data = report.to_string().replace("</", "<\\/");
    fs::write(&path, REPORT.replacen("/*REPORT_DATA*/null", &data, 1))?;
    eprintln!("{} after {:.0?}", path.display(), clock.elapsed());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_signal::cta_perp::symbol::FactorRule;

    const FREE: Limits = Limits {
        step: 1e-9,
        min_qty: 0.0,
        min_notional: 0.0,
        tolerance: 0.0,
    };

    /// Two days at the given closes; every minute trades at its close.
    fn minutes(close: impl Fn(usize) -> f64) -> Vec<Minute> {
        let width = Minute::columns().len();
        (0..2 * DAY_MINUTES)
            .map(|i| {
                let mut m = Minute::from_values(&vec![0.0; width]).unwrap();
                m.ts = i as i64 * MINUTE_SECS;
                m.close = close(i);
                for side in &mut m.trade {
                    side.vwap = close(i);
                    side.amount = 1000.0;
                }
                m
            })
            .collect()
    }

    fn rules(frequencies: &[&str]) -> SymbolRules {
        let factors: Vec<FactorRule> = frequencies
            .iter()
            .map(|f| {
                serde_json::from_value(json!({
                    "因子": f, "符号": 1, "频率": f, "库": "1408", "引擎": "C14", "特征": "x"
                }))
                .unwrap()
            })
            .collect();
        SymbolRules {
            count: factors.len(),
            factors,
        }
    }

    fn series(frequency: Frequency, target: impl Fn(usize) -> f64) -> FactorSeries {
        let target: Vec<f64> = (0..2 * DAY_MINUTES / frequency.minutes())
            .map(target)
            .collect();
        FactorSeries {
            feature: target.clone(),
            raw: target.clone(),
            target,
        }
    }

    #[test]
    fn orders_follow_tolerance_steps_and_minimums() {
        let limits = Limits {
            step: 0.001,
            min_qty: 0.001,
            min_notional: 50.0,
            tolerance: 10.0,
        };
        let close = |a: f64, b: f64| assert!((a - b).abs() < 1e-12, "{a} != {b}");
        close(limits.order(0.0, 0.0001, 90_000.0), 0.0);
        close(limits.order(0.0, 0.0019, 90_000.0), 0.001);
        close(limits.order(0.0, -0.003, 90_000.0), -0.003);
        close(limits.order(0.0, 0.004, 10_000.0), 0.0);
        // Reducing is allowed below the minimum notional; reversing is not.
        close(limits.order(-0.004, 0.004, 10_000.0), 0.004);
        close(limits.order(-0.002, 0.004, 10_000.0), 0.0);
    }

    #[test]
    fn fills_use_only_the_minutes_after_the_signal() {
        // The signal closes at the start of day two; the next minutes trade higher.
        let market_minutes = minutes(|i| match i.checked_sub(DAY_MINUTES) {
            None => 100.0,
            Some(k) if k < 3 => 101.0 + k as f64,
            Some(_) => 110.0,
        });
        let funding = BTreeMap::from([(DAY_SECS, 0.01), (DAY_SECS + 8 * 3600, 0.01)]);
        let market = Market {
            minutes: &market_minutes,
            start: DAY_MINUTES,
            funding: &funding,
            fee_rate: 0.001,
        };
        let factor = [series(Frequency::H1, |_| 1.0)];
        let coarse = Limits {
            tolerance: 200.0,
            ..FREE
        };
        let out = simulate(
            &market,
            &rules(&["1h"]),
            &factor,
            1000.0,
            coarse,
            Fill::Vwap(3),
        )
        .unwrap();
        let price = 3.0 / (1.0 / 101.0 + 1.0 / 102.0 + 1.0 / 103.0);
        assert_eq!(out.trades.len(), 1);
        assert!((out.trades[0].qty - 10.0).abs() < 1e-6);
        assert!((out.trades[0].price - price).abs() < 1e-9);
        // The settlement at the signal time precedes the position.
        let expected = 10.0 * (110.0 - price) - 10.0 * price * 0.001 - 10.0 * 110.0 * 0.01;
        assert!((out.marks.last().unwrap()[2] - expected).abs() < 1e-4);
        assert_eq!(out.marks.len(), 25);
        assert_eq!(out.marks[0], [0.0; 3]);
    }

    #[test]
    fn frequencies_add_up_to_the_symbol_when_they_offset() {
        let market_minutes = minutes(|i| 100.0 + (i as f64 / 37.0).sin());
        let funding = BTreeMap::new();
        let market = Market {
            minutes: &market_minutes,
            start: DAY_MINUTES,
            funding: &funding,
            fee_rate: 0.0002,
        };
        let factors = [
            series(Frequency::M5, |i| (i as f64 / 5.0).sin()),
            series(Frequency::H1, |i| -(i as f64 / 3.0).cos()),
        ];
        let limits = Limits {
            step: 0.1,
            tolerance: 10.0,
            ..FREE
        };
        let out = simulate(
            &market,
            &rules(&["5m", "1h"]),
            &factors,
            1000.0,
            limits,
            Fill::Vwap(3),
        )
        .unwrap();
        // Recompute the symbol from its trades alone.
        let last = market_minutes.last().unwrap().close;
        let direct: f64 = out
            .trades
            .iter()
            .map(|t| t.qty * (last - t.price) - t.fee)
            .sum();
        let split: f64 = out.marks.last().unwrap().iter().sum();
        assert!(out.trades.len() > 50);
        assert!((direct - split).abs() < 1e-9);
        assert_eq!(out.marks.last().unwrap()[1], 0.0);
    }
}
