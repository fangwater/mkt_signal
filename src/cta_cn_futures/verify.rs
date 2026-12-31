//! Offline check of a time-series instance: replays the HFQ minute archive
//! through the live engine and the live product position, trades each target
//! change at the VWAP of the traded minutes that follow, and writes the same
//! report as `lgq_backtest_verify`.
//!
//! The execution matches a Manager paper account: every target change fills on
//! its own window, closing the opposite holding first, oldest day first.
//! Prices are additive HFQ; fees use the native price.
use super::{
    config::Config,
    day_rules,
    engine::{Bar, Engine, Ledger},
    sectors,
    summary::Summary,
};
use crate::cta_factor_calc::config::Interval;
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Days, NaiveDate};
use clap::Parser;
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const REPORT: &str = include_str!("../../web/lgq_backtest_verify/report.html");
const ZONE_SECS: i64 = 8 * 3600;

#[derive(Parser)]
struct Args {
    /// Copy of the instance's primary configuration, its products beside it.
    #[arg(long)]
    config: PathBuf,
    /// 1-minute HFQ bars, <venue>/<PRODUCT>/<yyyymmdd>.parquet.
    #[arg(long)]
    minutes: PathBuf,
    /// Daily HFQ bars, same layout; read whole, as the live process does.
    #[arg(long)]
    days: PathBuf,
    /// Directory of <venue>_dominant.csv: the contract traded on each day.
    #[arg(long)]
    dominant: PathBuf,
    /// Multiplier and account fee rates by product.
    #[arg(long)]
    fees: PathBuf,
    /// `cta-cn-index-option --replay` output; required by option votes.
    #[arg(long)]
    option_votes: Option<PathBuf>,
    /// First and last replayed trading day, inclusive.
    #[arg(long)]
    start: NaiveDate,
    #[arg(long)]
    end: NaiveDate,
    /// Traded minutes of the execution window.
    #[arg(long, default_value_t = 3)]
    vwap_minutes: usize,
    #[arg(long, default_value_t = 32)]
    threads: usize,
    #[arg(long)]
    output: PathBuf,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fee {
    per_lot: f64,
    rate: f64,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rates {
    multiplier: f64,
    #[allow(dead_code)]
    source: String,
    open: Fee,
    close_today: Fee,
    close_yesterday: Fee,
}

impl Rates {
    fn amount(&self, fee: Fee, lots: i64, price: f64) -> f64 {
        lots as f64 * (fee.per_lot + price * self.multiplier * fee.rate)
    }
}

/// One replayed minute. `target` is what the product holds after its close.
struct Step {
    end: i64,
    day: u32,
    close: f64,
    volume: f64,
    vwap: f64,
    /// Native price less HFQ price.
    offset: f64,
    /// None while the product cannot decide: the previous target stands.
    target: Option<i64>,
}

struct Trade {
    signal: i64,
    fill: i64,
    contract: String,
    target: i64,
    lots: i64,
    signal_price: f64,
    price: f64,
    fee: f64,
}

#[derive(Default)]
struct Outcome {
    /// Net PnL after the close of every replayed minute.
    net: Vec<f64>,
    gross: f64,
    fee: f64,
    turnover: f64,
    rolls: usize,
    /// Target changes without a trade in their window.
    skipped: usize,
    /// Position value after every minute, at the native price.
    notional: Vec<f64>,
    trades: Vec<Trade>,
}

/// Open lots by trading day, oldest first, all of one sign.
#[derive(Default)]
struct Holding(VecDeque<(u32, i64)>);

impl Holding {
    fn net(&self) -> i64 {
        self.0.iter().map(|(_, lots)| lots).sum()
    }
    /// Trades `delta` lots on `day` and returns the fee.
    fn trade(&mut self, delta: i64, day: u32, price: f64, rates: &Rates) -> f64 {
        let mut left = delta.abs();
        let mut fee = 0.0;
        while left > 0 {
            let Some((opened, lots)) = self.0.front_mut() else {
                break;
            };
            if lots.signum() == delta.signum() {
                break;
            }
            let closed = left.min(lots.abs());
            let rate = if *opened == day {
                rates.close_today
            } else {
                rates.close_yesterday
            };
            fee += rates.amount(rate, closed, price);
            *lots += closed * delta.signum();
            left -= closed;
            if *lots == 0 {
                self.0.pop_front();
            }
        }
        if left > 0 {
            fee += rates.amount(rates.open, left, price);
            self.0.push_back((day, left * delta.signum()));
        }
        fee
    }
}

/// `window` traded minutes after the signal, or its own close when zero.
fn simulate(
    steps: &[Step],
    contracts: &BTreeMap<u32, String>,
    rates: &Rates,
    window: usize,
) -> Result<Outcome> {
    struct Order {
        /// Step whose close completes the window.
        at: usize,
        lots: i64,
        price: f64,
        native: f64,
        trade: Trade,
    }
    let mut out = Outcome::default();
    let mut orders: VecDeque<Order> = VecDeque::new();
    let mut holding = Holding::default();
    let (mut cash, mut ordered, mut target) = (0.0, 0i64, 0i64);
    for (i, step) in steps.iter().enumerate() {
        let contract = contracts
            .get(&step.day)
            .with_context(|| format!("no dominant contract on {}", step.day))?;
        let native = step.close + step.offset;
        // A new dominant closes the old contract and opens the same lots.
        if i > 0
            && steps[i - 1].day != step.day
            && contracts.get(&steps[i - 1].day) != Some(contract)
        {
            let lots = holding.net();
            if lots != 0 {
                out.fee += holding.trade(-lots, step.day, native, rates);
                out.fee += holding.trade(lots, step.day, native, rates);
                out.turnover += 2.0 * lots.abs() as f64 * native * rates.multiplier;
                out.rolls += 1;
            }
        }
        target = step.target.unwrap_or(target);
        let lots = target - ordered;
        if lots != 0 && (window == 0 || i + window < steps.len()) {
            let fills = &steps[i + usize::from(window > 0)..=i + window];
            let volume: f64 = fills.iter().map(|s| s.volume).sum();
            if window > 0 && volume <= 0.0 {
                out.skipped += 1;
            } else {
                let average = |value: fn(&Step) -> f64| {
                    fills
                        .iter()
                        .filter(|s| s.volume > 0.0)
                        .map(|s| value(s) * s.volume)
                        .sum::<f64>()
                        / volume
                };
                let (price, native) = if window == 0 {
                    (step.close, native)
                } else {
                    (average(|s| s.vwap), average(|s| s.vwap + s.offset))
                };
                ordered = target;
                orders.push_back(Order {
                    at: i + window,
                    lots,
                    price,
                    native,
                    trade: Trade {
                        signal: step.end,
                        fill: steps[i + window].end,
                        contract: String::new(),
                        target,
                        lots,
                        signal_price: step.close + step.offset,
                        price: native,
                        fee: 0.0,
                    },
                });
            }
        }
        while orders.front().is_some_and(|order| order.at == i) {
            let mut order = orders.pop_front().context("no order")?;
            cash -= order.lots as f64 * order.price * rates.multiplier;
            order.trade.fee = holding.trade(order.lots, step.day, order.native, rates);
            order.trade.contract.clone_from(contract);
            out.fee += order.trade.fee;
            out.turnover += order.lots.abs() as f64 * order.native * rates.multiplier;
            out.trades.push(order.trade);
        }
        let lots = holding.net() as f64 * rates.multiplier;
        out.gross = cash + lots * step.close;
        out.net.push(out.gross - out.fee);
        out.notional.push((lots * native).abs());
    }
    ensure!(orders.is_empty(), "an order was left unfilled");
    Ok(out)
}

fn day_number(day: NaiveDate) -> Result<u32> {
    Ok(day.format("%Y%m%d").to_string().parse()?)
}

fn day_files(root: &Path, venue: &str, symbol: &str) -> Result<Vec<(u32, PathBuf)>> {
    let dir = root.join(venue).join(symbol);
    let mut files = Vec::new();
    for entry in fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))? {
        let path = entry?.path();
        let day = path.file_stem().and_then(|s| s.to_str()?.parse().ok());
        if let Some(day) = day.filter(|_| path.extension().is_some_and(|e| e == "parquet")) {
            files.push((day, path));
        }
    }
    files.sort();
    Ok(files)
}

fn dominants(path: &Path, symbol: &str) -> Result<BTreeMap<u32, String>> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut lines = text.lines();
    ensure!(
        lines
            .next()
            .is_some_and(|h| h.starts_with("trad_day,product_id,instrument_id,")),
        "unexpected columns in {}",
        path.display()
    );
    let mut out = BTreeMap::new();
    for line in lines {
        let cells: Vec<&str> = line.split(',').collect();
        if cells.len() > 2 && cells[1] == symbol && !cells[2].is_empty() {
            out.insert(cells[0].replace('-', "").parse()?, cells[2].to_owned());
        }
    }
    Ok(out)
}

/// Positions of the option factors after each archived minute, by its start.
fn read_option_votes(path: &Path, factors: &[String]) -> Result<BTreeMap<i64, Vec<i8>>> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut lines = text.lines();
    ensure!(
        lines.next() == Some("ts,factor,raw,z,q,position"),
        "unexpected columns in {}",
        path.display()
    );
    let mut out: BTreeMap<i64, Vec<Option<i8>>> = BTreeMap::new();
    for line in lines {
        let cells: Vec<&str> = line.split(',').collect();
        ensure!(cells.len() == 6, "bad option row {line}");
        if let Some(i) = factors.iter().position(|f| f == cells[1]) {
            out.entry(cells[0].parse()?)
                .or_insert_with(|| vec![None; factors.len()])[i] = Some(cells[5].parse()?);
        }
    }
    out.into_iter()
        .map(|(ts, votes)| {
            let votes: Option<Vec<i8>> = votes.into_iter().collect();
            Ok((ts, votes.context("an option factor is missing")?))
        })
        .collect()
}

struct Product {
    symbol: String,
    frequency: &'static str,
    factors: usize,
    lots: i32,
    steps: Vec<Step>,
    contracts: BTreeMap<u32, String>,
}

/// Runs one product from flat over its live warm-up and keeps the replay.
fn replay(args: &Args, cfg: &Config, rates: &Rates) -> Result<Product> {
    let symbol = cfg.symbol.clone();
    let venue = cn_futures_core::segments::exchange_of(&symbol).context("unknown venue")?;
    let minute = cfg.for_interval(Interval::Minute);
    // Products the archive replay cannot reproduce are refused, not skipped.
    ensure!(
        !cfg.trading()
            && !cfg.for_interval(Interval::FiveMinutes).trading()
            && !cfg.for_interval(Interval::FifteenMinutes).trading(),
        "only 1-minute and day rules can be replayed"
    );
    ensure!(cfg.summarizes(), "per-frequency targets are not supported");
    let day_rules: &[_] = match cfg.day.as_ref().filter(|_| cfg.trades_day()) {
        Some(day) => {
            ensure!(day.factor.is_none(), "day momentum cannot be replayed");
            &day.rules
        }
        None => &[],
    };
    ensure!(
        minute.trading() || !day_rules.is_empty(),
        "no trading rules"
    );
    let options = match cfg.option_votes.as_ref().filter(|_| minute.trading()) {
        Some(settings) => Some(read_option_votes(
            args.option_votes
                .as_ref()
                .context("--option-votes is required")?,
            &settings.factors,
        )?),
        None => None,
    };
    let (start, end) = (day_number(args.start)?, day_number(args.end)?);

    // Day rules replay the whole stored history, as the live process does.
    let mut daily: BTreeMap<u32, Vec<i8>> = BTreeMap::new();
    if !day_rules.is_empty() {
        let bars = day_files(&args.days, venue, &symbol)?
            .into_iter()
            .filter(|(day, _)| *day <= end)
            .map(|(day, path)| Ok((day, day_rules::read_bar(&path)?)))
            .collect::<Result<Vec<_>>>()?;
        day_rules::replay(&bars, day_rules, |day, states| {
            daily.insert(day, states.iter().map(|s| s.position).collect());
        })?;
    }
    let first = if minute.trading() {
        let days = Days::new(cfg.history_days.try_into()?);
        day_number(args.start.checked_sub_days(days).context("warm-up start")?)?
    } else {
        start
    };
    let files: Vec<_> = day_files(&args.minutes, venue, &symbol)?
        .into_iter()
        .filter(|(day, _)| (first..=end).contains(day))
        .collect();
    let contracts = dominants(
        &args.dominant.join(format!("{venue}_dominant.csv")),
        &symbol,
    )?;
    let mut engine = Engine::new(&minute, Ledger::default())?;
    let mut summary = Summary::new(cfg)?;
    ensure!(!summary.started(), "the replay must start without a ledger");
    let mut steps = Vec::new();
    let mut offset = f64::NAN;
    for (n, (day, path)) in files.iter().enumerate() {
        let mut rows =
            day_rules::read_rows(path).with_context(|| format!("read {}", path.display()))?;
        rows.sort_by_key(|(ts, _)| *ts);
        let contract = contracts
            .get(day)
            .with_context(|| format!("no dominant contract on {day}"))?;
        // A decision after the last close applies to the next trading day.
        let next = files.get(n + 1).map_or(u32::MAX, |(day, _)| *day);
        let count = rows.len();
        for (i, (ts, row)) in rows.into_iter().enumerate() {
            if minute.trading() {
                engine.observe(&Bar::from_hfq(ts, 1, *day, &row), contract, 1.0, true)?;
            }
            if row.volume > 0.0 {
                offset = row.amount / row.volume / rates.multiplier - row.vwap;
            }
            let applies = if i + 1 == count { next } else { *day };
            let mut votes = engine.factor_positions();
            let mut complete = !minute.trading() || !engine.latest.is_empty();
            if let Some(options) = &options {
                match options.range(..=ts).next_back() {
                    Some((_, positions)) => votes.extend(positions),
                    None => complete = false,
                }
            }
            if !day_rules.is_empty() {
                match daily.range(..applies).next_back() {
                    Some((_, positions)) => votes.extend(positions),
                    None => complete = false,
                }
            }
            if complete {
                let sum: f64 = votes.iter().map(|&v| f64::from(v)).sum();
                summary.decide(Some(sum / votes.len() as f64), contract, (ts + 60) * 1000);
            }
            if *day >= start {
                steps.push(Step {
                    end: ts + 60,
                    day: *day,
                    close: row.close,
                    volume: row.volume,
                    vwap: row.vwap,
                    offset,
                    target: complete.then(|| summary.target_lots()),
                });
            }
        }
    }
    ensure!(!steps.is_empty(), "no minutes to replay");
    ensure!(
        steps.last().map(|s| s.day) == Some(end),
        "the archive does not reach {end}"
    );
    ensure!(
        steps.iter().all(|s| s.close.is_finite()
            && s.offset.is_finite()
            && (s.volume <= 0.0 || s.vwap.is_finite())),
        "a replayed minute has no price"
    );
    ensure!(
        !minute.trading() || engine.ready(),
        "factors are not ready at the end of the replay"
    );
    Ok(Product {
        frequency: match (minute.trading(), day_rules.is_empty()) {
            (true, true) => "1min",
            (false, false) => "日频",
            _ => "1min＋日频",
        },
        factors: minute.rules.len() * usize::from(minute.trading())
            + day_rules.len()
            + cfg.option_votes.as_ref().map_or(0, |o| o.factors.len()),
        lots: cfg.product_lots(),
        symbol,
        steps,
        contracts,
    })
}

fn time_text(ts: i64) -> String {
    DateTime::from_timestamp(ts + ZONE_SECS, 0)
        .map_or_else(String::new, |t| t.format("%F %R").to_string())
}

/// Shared marks: the last minute of every clock hour any product trades,
/// split at trading days. Returns their times and each day's first mark.
fn marks(products: &[Product]) -> (Vec<i64>, Vec<(u32, usize)>) {
    let ends: BTreeMap<i64, u32> = products
        .iter()
        .flat_map(|p| p.steps.iter().map(|s| (s.end, s.day)))
        .collect();
    let ends: Vec<(i64, u32)> = ends.into_iter().collect();
    let (mut times, mut days) = (Vec::new(), Vec::<(u32, usize)>::new());
    // The curves start flat, a minute before the first close.
    times.extend(ends.first().map(|(end, _)| end - 60));
    for (i, &(end, day)) in ends.iter().enumerate() {
        if days.last().is_none_or(|(last, _)| *last != day) {
            days.push((day, times.len()));
        }
        let hour = |ts: i64| (ts - 1).div_euclid(3600);
        if ends
            .get(i + 1)
            .is_none_or(|&(next, d)| d != day || hour(next) != hour(end))
        {
            times.push(end);
        }
    }
    (times, days)
}

/// `values` (one per step) at every mark, zero before the first step.
fn sample(steps: &[Step], values: &[f64], times: &[i64]) -> Vec<f64> {
    let mut at = 0;
    times
        .iter()
        .map(|time| {
            while steps.get(at).is_some_and(|s| s.end <= *time) {
                at += 1;
            }
            at.checked_sub(1).map_or(0.0, |i| values[i])
        })
        .collect()
}

fn add(total: &mut [f64], part: &[f64]) {
    total.iter_mut().zip(part).for_each(|(t, p)| *t += p);
}

fn max_drawdown(curve: &[f64]) -> f64 {
    let mut peak = f64::NEG_INFINITY;
    curve.iter().fold(0.0, |worst: f64, v| {
        peak = peak.max(*v);
        worst.max(peak - v)
    })
}

/// Sums of the products sharing one `key`.
fn groups(results: &[Value], key: &str) -> Vec<Value> {
    let names: BTreeSet<&str> = results.iter().filter_map(|r| r[key].as_str()).collect();
    names
        .into_iter()
        .map(|name| {
            let members: Vec<&Value> = results.iter().filter(|r| r[key] == name).collect();
            let sum = |field: &str| {
                members
                    .iter()
                    .filter_map(|r| r[field].as_f64())
                    .sum::<f64>()
            };
            let count = members[0]["net"].as_array().map_or(0, Vec::len);
            let net: Vec<f64> = (0..count)
                .map(|i| members.iter().filter_map(|r| r["net"][i].as_f64()).sum())
                .collect();
            json!({"name": name, "products": members.len(), "factors": sum("factors"),
                "trades": sum("trades"), "turnover": sum("turnover"), "gross": sum("gross"),
                "fee": sum("fee"), "funding": 0.0, "net": net})
        })
        .collect()
}

pub fn run() -> Result<()> {
    let args = Args::parse();
    ensure!(args.start <= args.end, "start must not follow end");
    ensure!(args.vwap_minutes > 0, "the execution window is empty");
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build_global()?;
    let clock = Instant::now();
    fs::create_dir_all(&args.output)?;
    let mut primary = Config::load(&args.config)?;
    // Never look at a live ledger, whatever the working directory.
    primary.data_directory = args.output.join("no-ledger");
    let settings = primary
        .publication
        .clone()
        .context("the instance publishes nothing")?;
    let mut configs = vec![primary.clone()];
    let directory = args.config.parent().context("configuration directory")?;
    for file in &primary.additional_products {
        let mut cfg = Config::load(&directory.join(file))?;
        cfg.attach_to(&primary);
        configs.push(cfg);
    }
    configs.retain(|cfg| settings.trades(&cfg.symbol));
    ensure!(!configs.is_empty(), "no product is online");
    let rates: BTreeMap<String, Rates> = serde_json::from_slice(
        &fs::read(&args.fees).with_context(|| format!("read {}", args.fees.display()))?,
    )
    .context("parse the fee rates")?;
    let rate = |symbol: &str| {
        rates
            .get(symbol)
            .with_context(|| format!("no fee rates for {symbol}"))
    };
    let products: Vec<Product> = configs
        .par_iter_mut()
        .map(|cfg| {
            let product = (|| {
                cfg.set_active(true);
                replay(&args, cfg, rate(&cfg.symbol)?)
            })()
            .with_context(|| format!("replay {}", cfg.symbol))?;
            eprintln!("{} ready after {:.0?}", product.symbol, clock.elapsed());
            Ok(product)
        })
        .collect::<Result<_>>()?;

    let (times, days) = marks(&products);
    let mut trades = BufWriter::new(File::create(args.output.join("trades.csv"))?);
    writeln!(
        trades,
        "signal_time,fill_time,symbol,contract,target,lots,signal_close,fill_vwap,fee"
    )?;
    // Every decision, including the last ones, too late to be traded here.
    let mut targets = BufWriter::new(File::create(args.output.join("targets.csv"))?);
    writeln!(targets, "time,symbol,contract,target")?;
    let mut results = Vec::new();
    let mut total = vec![0.0; times.len()];
    let mut at_close = vec![0.0; times.len()];
    let mut notional = vec![0.0; times.len()];
    for product in &products {
        let symbol = &product.symbol;
        let run = |window| {
            simulate(&product.steps, &product.contracts, rate(symbol)?, window)
                .with_context(|| format!("trade {symbol}"))
        };
        let (outcome, reference) = (run(args.vwap_minutes)?, run(0)?);
        let net = sample(&product.steps, &outcome.net, &times);
        add(&mut total, &net);
        add(
            &mut at_close,
            &sample(&product.steps, &reference.net, &times),
        );
        add(
            &mut notional,
            &sample(&product.steps, &outcome.notional, &times),
        );
        let mut last = None;
        for step in &product.steps {
            if step.target.is_some() && step.target != last {
                last = step.target;
                let contract = &product.contracts[&step.day];
                writeln!(
                    targets,
                    "{},{symbol},{contract},{}",
                    time_text(step.end),
                    last.unwrap_or(0)
                )?;
            }
        }
        for t in &outcome.trades {
            writeln!(
                trades,
                "{},{},{symbol},{},{},{},{:.4},{:.4},{:.4}",
                time_text(t.signal),
                time_text(t.fill),
                t.contract,
                t.target,
                t.lots,
                t.signal_price,
                t.price,
                t.fee
            )?;
        }
        results.push(json!({
            "name": symbol, "sector": sectors::label(symbol), "frequency": product.frequency,
            "factors": product.factors, "lots": product.lots, "trades": outcome.trades.len(),
            "rolls": outcome.rolls, "skipped": outcome.skipped, "turnover": outcome.turnover,
            "gross": outcome.gross, "fee": outcome.fee, "funding": 0.0, "net": net,
        }));
    }
    trades.flush()?;
    targets.flush()?;
    let mut curves = BufWriter::new(File::create(args.output.join("pnl.csv"))?);
    write!(curves, "time,total,total_at_signal_close")?;
    for product in &products {
        write!(curves, ",{}", product.symbol)?;
    }
    writeln!(curves)?;
    for (i, time) in times.iter().enumerate() {
        write!(curves, "{},{},{}", time_text(*time), total[i], at_close[i])?;
        for result in &results {
            write!(curves, ",{}", result["net"][i])?;
        }
        writeln!(curves)?;
    }
    curves.flush()?;
    let sum = |field: &str| {
        results
            .iter()
            .filter_map(|r| r[field].as_f64())
            .sum::<f64>()
    };
    let net = total.last().copied().unwrap_or(0.0);
    ensure!(
        (net - (sum("gross") - sum("fee"))).abs() < 1e-3,
        "PnL parts do not add up"
    );
    println!(
        "{} net {net:.0}  gross {:.0}  fee {:.0}  turnover {:.0}  trades {}  rolls {}  \
         max drawdown {:.0}  at signal close {:.0}  skipped {}",
        primary.name,
        sum("gross"),
        sum("fee"),
        sum("turnover"),
        sum("trades"),
        sum("rolls"),
        max_drawdown(&total),
        at_close.last().copied().unwrap_or(0.0),
        sum("skipped"),
    );
    let report = json!({
        "market": "cn",
        "start": args.start.to_string(),
        "end": args.end.to_string(),
        "vwap_minutes": args.vwap_minutes,
        "times": times,
        "days": days,
        "strategies": [{
            "label": primary.name,
            "limit": notional.iter().fold(0.0, |a: f64, b| a.max(*b)),
            "drawdown": max_drawdown(&total),
            "at_close": at_close,
            "frequencies": groups(&results, "frequency"),
            "sectors": groups(&results, "sector"),
            "symbols": results,
        }],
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

    fn rates() -> Rates {
        let fee = |per_lot| Fee { per_lot, rate: 0.0 };
        Rates {
            multiplier: 10.0,
            source: String::new(),
            open: fee(1.0),
            close_today: fee(5.0),
            close_yesterday: fee(2.0),
        }
    }

    /// Minutes at price 100, 101, ... on one day unless `day` says otherwise.
    fn steps(targets: &[i64], day: impl Fn(usize) -> u32) -> Vec<Step> {
        targets
            .iter()
            .enumerate()
            .map(|(i, &target)| Step {
                end: (i as i64 + 1) * 60,
                day: day(i),
                close: 100.0 + i as f64,
                volume: 1.0,
                vwap: 100.0 + i as f64,
                offset: 0.0,
                target: Some(target),
            })
            .collect()
    }

    fn contracts(names: &[(u32, &str)]) -> BTreeMap<u32, String> {
        names.iter().map(|(d, n)| (*d, (*n).to_owned())).collect()
    }

    #[test]
    fn a_change_fills_on_the_minutes_after_its_signal() {
        let steps = steps(&[0, 2, 2, 2, 2, 2], |_| 1);
        let out = simulate(&steps, &contracts(&[(1, "a")]), &rates(), 3).unwrap();
        assert_eq!(out.trades.len(), 1);
        // The signal closes minute 1, so minutes 2 to 4 fill it.
        assert_eq!((out.trades[0].price, out.trades[0].fill), (103.0, 300));
        assert_eq!(out.net[3], 0.0);
        assert_eq!(out.gross, 2.0 * (105.0 - 103.0) * 10.0);
        assert_eq!(out.fee, 2.0);
        let close = simulate(&steps, &contracts(&[(1, "a")]), &rates(), 0).unwrap();
        assert_eq!(close.trades[0].price, 101.0);
    }

    #[test]
    fn overlapping_windows_fill_separately_and_the_tail_is_not_ordered() {
        let steps = steps(&[1, 0, 0, 0, 0, -1, -1], |_| 1);
        let out = simulate(&steps, &contracts(&[(1, "a")]), &rates(), 3).unwrap();
        let fills: Vec<_> = out.trades.iter().map(|t| (t.lots, t.price)).collect();
        assert_eq!(fills, [(1, 102.0), (-1, 103.0)]);
        // Opened and closed on one day.
        assert_eq!(out.fee, 1.0 + 5.0);
        assert_eq!(out.gross, 10.0);
    }

    #[test]
    fn a_roll_costs_both_legs_and_keeps_the_position() {
        let day = |i| if i < 3 { 1 } else { 2 };
        let steps = steps(&[1, 1, 1, 1, 0, 0, 0], day);
        let out = simulate(&steps, &contracts(&[(1, "a"), (2, "b")]), &rates(), 1).unwrap();
        assert_eq!(out.rolls, 1);
        // Open; roll closes yesterday's lot and opens today's; close today's.
        assert_eq!(out.fee, 1.0 + (2.0 + 1.0) + 5.0);
        assert_eq!(out.gross, (105.0 - 101.0) * 10.0);
        let kept = simulate(&steps, &contracts(&[(1, "a"), (2, "a")]), &rates(), 1).unwrap();
        assert_eq!((kept.rolls, kept.fee), (0, 1.0 + 2.0));
    }

    #[test]
    fn an_undecided_minute_keeps_the_target() {
        let mut steps = steps(&[1, 1, 1, 1], |_| 1);
        steps[2].target = None;
        let out = simulate(&steps, &contracts(&[(1, "a")]), &rates(), 1).unwrap();
        assert_eq!(out.trades.len(), 1);
    }
}
