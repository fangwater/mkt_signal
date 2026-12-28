//! Live per-symbol worker: stored minutes, then retained Kafka, then live bars.
//!
//! `history_dir/minutes/{SYMBOL}/{day}.f64` holds raw rows of
//! [`Minute::values`]. Kafka rebuilds the book from its first retained record;
//! only minutes after the stored history are added, so a restart never changes
//! rows that were already used.
use super::{
    bars::{Minute, DAY_SECS, MINUTE_SECS},
    factor_targets, FactorRule, FactorTarget, Frequency, Top6Book, HISTORY_DAYS,
};
use crate::{
    common::amount_threshold::AmountThreshold,
    cta_factor_calc::{
        runtime::{atomic_json, now_ms, FileLock},
        thresholds::load_binance_futures,
    },
    cta_position_publisher::{PositionPublisher, Publication},
    factor_pub::trade_flow_feature_pub::local_baseline::LocalBaselineAggregator,
};
use anyhow::{ensure, Context, Result};
use chrono::DateTime;
use clap::Parser;
use log::{info, warn};
use mkt_parsers::msg::mkt_msg::Level;
use period_pbs::{
    kafka::{decode_period_payload, KafkaConsumerConfig, RawKafkaConsumer},
    pb::{IncrementOrderBookInfo, PeriodMessage, SymbolInfo, TradeInfo},
    period::normalize_timestamp_ms,
};
use runtime_common::symbol_util::normalize_symbol_for_internal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Levels per side in the snapshot that starts each Tardis day file.
const DAILY_BOOK_LEVELS: usize = 1000;
const TOPIC: &str = "binance-futures";
/// Live once the latest finished minute is at most this old.
const LIVE_AGE_SECS: i64 = 90;
/// Without new minutes for this long the last targets stay and an error shows.
const STALE_SECS: i64 = 300;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "config/cta_top6.toml")]
    config: PathBuf,
    /// Print the targets of the stored history and exit.
    #[arg(long)]
    once: bool,
    /// Write every minute rebuilt from Kafka to this directory and exit at the head.
    #[arg(long, conflicts_with = "once")]
    dump_kafka: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PositionConfig {
    pub enabled: bool,
    pub max_pos_u: f64,
    pub min_change_u: f64,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub book: PathBuf,
    pub history_dir: PathBuf,
    pub strategy_name: String,
    #[serde(default = "default_history_days")]
    history_days: usize,
    /// Startup-only. A signal monitor has no publisher or simulated holdings.
    #[serde(default)]
    signal_only: bool,
    pub position: PositionConfig,
    kafka: KafkaConsumerConfig,
}

fn default_history_days() -> usize {
    HISTORY_DAYS
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        Self::parse(path, &fs::read_to_string(path)?)
    }

    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        let mut config: Self = toml::from_str(text).context("parse Top6 config")?;
        let parent = path.parent().unwrap_or(Path::new("."));
        config.book = parent.join(&config.book);
        config.history_dir = parent.join(&config.history_dir);
        ensure!(
            (HISTORY_DAYS..=365).contains(&config.history_days),
            "invalid history_days"
        );
        if config.strategy_name == "cta-perp01-bn-pos" {
            ensure!(
                config.history_days >= 176,
                "S41 requires its full PCA and rolling rank history"
            );
        }
        let p = &config.position;
        if config.signal_only {
            ensure!(
                !p.enabled && p.max_pos_u == 0.0 && p.min_change_u == 0.0,
                "signal-only monitoring requires publication off and zero sizing"
            );
        } else {
            ensure!(
                p.max_pos_u.is_finite() && p.max_pos_u > 0.0,
                "max_pos_u must be positive"
            );
        }
        ensure!(
            p.min_change_u.is_finite() && p.min_change_u >= 0.0,
            "min_change_u must not be negative"
        );
        Ok(config)
    }
}

fn day_file(root: &Path, symbol: &str, day: i64) -> Result<PathBuf> {
    let date = DateTime::from_timestamp(day * DAY_SECS, 0).context("invalid day")?;
    Ok(root
        .join(symbol)
        .join(format!("{}.f64", date.format("%Y-%m-%d"))))
}

fn append_minute(root: &Path, symbol: &str, minute: &Minute) -> Result<()> {
    let path = day_file(root, symbol, minute.ts.div_euclid(DAY_SECS))?;
    fs::create_dir_all(path.parent().context("minute file has no directory")?)?;
    let bytes: Vec<u8> = minute
        .values()
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
    file.write_all(&bytes)
        .with_context(|| format!("append {}", path.display()))
}

/// Load complete history days plus the current part-day.
fn load_minutes(root: &Path, symbol: &str, history_days: usize) -> Result<Vec<Minute>> {
    let width = Minute::columns().len() * 8;
    let mut files: Vec<PathBuf> = fs::read_dir(root.join(symbol))
        .with_context(|| format!("{symbol}: no minute history"))?
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|path| path.extension().is_some_and(|e| e == "f64"))
        .collect();
    files.sort();
    let files = files.split_off(files.len().saturating_sub(history_days + 1));
    let mut out: Vec<Minute> = Vec::with_capacity(files.len() * 1440);
    for path in files {
        let mut bytes = fs::read(&path)?;
        let partial = bytes.len() % width;
        if partial != 0 {
            // A crash can leave an unfinished last row; Kafka supplies it again.
            bytes.truncate(bytes.len() - partial);
            OpenOptions::new()
                .write(true)
                .open(&path)?
                .set_len(bytes.len() as u64)?;
        }
        for row in bytes.chunks_exact(width) {
            let values: Vec<f64> = row
                .as_chunks::<8>()
                .0
                .iter()
                .map(|b| f64::from_le_bytes(*b))
                .collect();
            let mut minute = Minute::from_values(&values)
                .with_context(|| format!("invalid row in {}", path.display()))?;
            ensure!(
                out.last().is_none_or(|p| minute.ts - p.ts == MINUTE_SECS),
                "{symbol}: minutes are not contiguous in {}",
                path.display()
            );
            minute.fill_missing(out.last());
            out.push(minute);
        }
    }
    ensure!(
        out.len() >= history_days * 1440,
        "{symbol}: only {} stored minutes",
        out.len()
    );
    Ok(out)
}

/// One symbol's live one-minute aggregation.
struct Stream {
    aggregator: LocalBaselineAggregator,
    last_book_ms: i64,
}

impl Stream {
    fn new() -> Self {
        let mut aggregator = LocalBaselineAggregator::new();
        aggregator.enable_full_depth();
        aggregator.restart_book_daily(DAILY_BOOK_LEVELS);
        Self {
            aggregator,
            last_book_ms: 0,
        }
    }

    fn on_period(&mut self, info: &SymbolInfo, threshold: AmountThreshold) -> Vec<Minute> {
        enum Event<'a> {
            Book(&'a IncrementOrderBookInfo),
            Trade(&'a TradeInfo),
        }
        let mut events: Vec<(i64, Event)> = info
            .incs
            .iter()
            .map(|b| (normalize_timestamp_ms(b.timestamp), Event::Book(b)))
            .chain(
                info.trades
                    .iter()
                    .map(|t| (normalize_timestamp_ms(t.timestamp), Event::Trade(t))),
            )
            .filter(|(ts, _)| *ts > 0)
            .collect();
        events.sort_by_key(|(ts, _)| *ts);
        for (ts, event) in events {
            match event {
                Event::Book(book) => {
                    if ts < self.last_book_ms {
                        continue;
                    }
                    self.last_book_ms = ts;
                    let levels = |side: &[period_pbs::pb::PriceLevel]| {
                        side.iter()
                            .map(|p| Level::from_values(p.price, p.amount))
                            .collect::<Vec<_>>()
                    };
                    self.aggregator.on_retained_book(
                        ts * 1000,
                        book.is_snapshot,
                        &levels(&book.bids),
                        &levels(&book.asks),
                    );
                }
                Event::Trade(trade) => {
                    let buy = match trade.side.to_ascii_lowercase().as_str() {
                        "b" | "buy" => true,
                        "s" | "sell" => false,
                        _ => continue,
                    };
                    self.aggregator.on_trade_with_threshold(
                        ts * 1000,
                        buy,
                        trade.price,
                        trade.amount,
                        threshold,
                    );
                }
            }
        }
        self.aggregator.drain_ten_second_bars();
        self.aggregator
            .drain_sixty_second_bars()
            .iter()
            .map(Minute::from_baseline)
            .collect()
    }
}

/// Whether a bar finished after `from`, up to and including `to`.
fn finished(frequency: Frequency, from: i64, to: i64) -> bool {
    let width = frequency.minutes() as i64 * MINUTE_SECS;
    to.div_euclid(width) > from.div_euclid(width)
}

struct Symbol {
    history_days: usize,
    rules: Vec<FactorRule>,
    minutes: Vec<Minute>,
    stream: Stream,
    targets: Vec<Option<FactorTarget>>,
    /// End of the minute the targets were last updated for.
    computed: i64,
}

impl Symbol {
    fn next_minute(&self) -> i64 {
        self.minutes.last().map_or(0, |m| m.ts + MINUTE_SECS)
    }

    /// Append a finished minute; `false` when it is already stored.
    fn push(&mut self, mut minute: Minute) -> Result<bool> {
        let next = self.next_minute();
        if minute.ts < next {
            return Ok(false);
        }
        ensure!(
            minute.ts == next,
            "Kafka starts {} minutes after the stored history; backfill it first",
            (minute.ts - next) / MINUTE_SECS
        );
        minute.fill_missing(self.minutes.last());
        self.minutes.push(minute);
        let keep = minute.ts.div_euclid(DAY_SECS) - self.history_days as i64;
        let drop = self
            .minutes
            .partition_point(|m| m.ts.div_euclid(DAY_SECS) < keep);
        self.minutes.drain(..drop);
        Ok(true)
    }

    /// Recalculate the factors whose bar just finished, or all of them at first.
    fn calculate(&mut self) -> Result<()> {
        let next = self.next_minute();
        let first = self.targets.iter().any(Option::is_none);
        let due: Vec<usize> = (0..self.rules.len())
            .filter(|&i| first || finished(self.rules[i].frequency, self.computed, next))
            .collect();
        if !due.is_empty() {
            let rules: Vec<FactorRule> = due.iter().map(|&i| self.rules[i].clone()).collect();
            for (i, target) in due.into_iter().zip(factor_targets(&self.minutes, &rules)?) {
                self.targets[i] = Some(target);
            }
        }
        self.computed = next;
        Ok(())
    }

    fn due(&self) -> bool {
        let next = self.next_minute();
        next != self.computed
            && (self.targets.iter().any(Option::is_none)
                || finished(Frequency::M5, self.computed, next))
    }

    /// Mean of the positions all factors currently hold.
    fn target(&self) -> Option<f64> {
        let values = self
            .targets
            .iter()
            .map(|t| t.as_ref().map(|t| t.target))
            .collect::<Option<Vec<_>>>()?;
        Some(values.iter().sum::<f64>() / values.len() as f64)
    }
}

/// Quantities last chosen for each symbol; kept across restarts.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Holdings {
    max_pos_u: f64,
    qty: BTreeMap<String, f64>,
}

impl Holdings {
    /// Returns whether the held quantity changed.
    fn resize(&mut self, symbol: &str, target: f64, price: f64, config: &PositionConfig) -> bool {
        if !(target.is_finite() && price.is_finite() && price > 0.0) {
            return false;
        }
        let wanted = target * config.max_pos_u;
        let held = self.qty.get(symbol).copied();
        let close = target == 0.0 && held != Some(0.0);
        if let Some(held) = held {
            if !close && (wanted - held * price).abs() < config.min_change_u {
                return false;
            }
        }
        self.qty.insert(symbol.into(), wanted / price);
        true
    }

    fn payload(&self, strategy: &str) -> Value {
        let targets: BTreeMap<&String, Value> = self
            .qty
            .iter()
            .map(|(symbol, qty)| {
                let value = if *qty == 0.0 {
                    json!("clear")
                } else {
                    json!(qty)
                };
                (symbol, json!({"qty": value, "signal": 0}))
            })
            .collect();
        json!({"strategy_name": strategy, "targets": targets})
    }
}

fn threshold_for(thresholds: &BTreeMap<String, [f64; 2]>, symbol: &str) -> Result<AmountThreshold> {
    let [medium, large] = *thresholds
        .get(&format!("{TOPIC}:{symbol}"))
        .with_context(|| format!("{symbol}: no order-size threshold"))?;
    Ok(AmountThreshold {
        medium_notional_threshold: medium,
        large_notional_threshold: large,
    })
}

struct Feed {
    consumer: RawKafkaConsumer,
    config: KafkaConsumerConfig,
    head: i64,
}

impl Feed {
    /// Read the single-partition market topic from its first retained record.
    fn open(config: &KafkaConsumerConfig) -> Result<Self> {
        let mut config = config.clone();
        config.topics = vec![TOPIC.into()];
        config.offset_reset = "earliest".into();
        config.enable_auto_commit = false;
        config.group_id = format!("{}-{}", config.group_id, uuid::Uuid::new_v4());
        config.client_id = config.group_id.clone();
        let consumer = RawKafkaConsumer::new_unassigned(&config)?;
        let marks = consumer.query_topic_watermarks(
            &config.topics,
            config.metadata_timeout_ms,
            config.watermark_timeout_ms,
        )?;
        ensure!(marks.len() == 1, "{TOPIC} must have exactly one partition");
        let mark = &marks[0];
        ensure!(mark.high > mark.low, "{TOPIC} has no retained records");
        consumer.assign_offsets(&[(mark.topic.clone(), mark.partition, mark.low)])?;
        let head = mark.high - 1;
        Ok(Self {
            consumer,
            config,
            head,
        })
    }

    fn poll(&self, timeout_ms: u64) -> Result<Option<(i64, PeriodMessage)>> {
        let Some(record) = self.consumer.poll(timeout_ms) else {
            return Ok(None);
        };
        let record = record.context("poll Top6 Kafka")?;
        let (_, _, period) =
            decode_period_payload(&record.payload, self.config.payload_compression)
                .context("decode Top6 PeriodMessage")?;
        Ok(Some((record.offset, period)))
    }
}

fn calculate_all(symbols: &mut BTreeMap<String, Symbol>) -> Result<Vec<String>> {
    let due: Vec<(&String, &mut Symbol)> = symbols.iter_mut().filter(|(_, s)| s.due()).collect();
    std::thread::scope(|scope| {
        let jobs: Vec<_> = due
            .into_iter()
            .map(|(name, symbol)| (name, scope.spawn(move || symbol.calculate())))
            .collect();
        jobs.into_iter()
            .map(|(name, job)| {
                job.join()
                    .map_err(|_| anyhow::anyhow!("calculation panicked"))
                    .and_then(|r| r)
                    .with_context(|| name.clone())?;
                Ok(name.clone())
            })
            .collect()
    })
}

fn summary(symbols: &BTreeMap<String, Symbol>) -> Value {
    symbols
        .iter()
        .map(|(name, s)| {
            let last = s.minutes.last();
            (
                name.clone(),
                json!({
                    "target": s.target(),
                    "minutes": s.minutes.len(),
                    "last_minute": last.map(|m| m.ts),
                    "price": last.map(|m| m.close),
                    "calculated_to": s.computed,
                    "factors": s.targets,
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

pub async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    let book = Top6Book::parse(&fs::read_to_string(&config.book)?)?;
    if let Some(root) = &args.dump_kafka {
        return dump_kafka(&config, &book, root);
    }
    let minutes_root = config.history_dir.join("minutes");
    let history_days = config.history_days;
    let mut symbols: BTreeMap<String, Symbol> = std::thread::scope(|scope| {
        let jobs: Vec<_> = book
            .symbols
            .into_iter()
            .map(|(name, rules)| {
                let root = &minutes_root;
                scope.spawn(move || -> Result<(String, Symbol)> {
                    let minutes = load_minutes(root, &name, history_days)?;
                    let targets = vec![None; rules.factors.len()];
                    let symbol = Symbol {
                        history_days,
                        rules: rules.factors,
                        minutes,
                        stream: Stream::new(),
                        targets,
                        computed: 0,
                    };
                    Ok((name, symbol))
                })
            })
            .collect();
        jobs.into_iter()
            .map(|job| {
                job.join()
                    .map_err(|_| anyhow::anyhow!("history loader panicked"))?
            })
            .collect::<Result<_>>()
    })?;
    if args.once {
        calculate_all(&mut symbols)?;
        println!("{}", serde_json::to_string(&summary(&symbols))?);
        return Ok(());
    }
    run(&args.config, config, symbols, &minutes_root).await
}

fn dump_kafka(config: &Config, book: &Top6Book, root: &Path) -> Result<()> {
    ensure!(!root.exists(), "{} already exists", root.display());
    let thresholds = load_binance_futures()?;
    let mut streams = HashMap::new();
    for name in book.symbols.keys() {
        streams.insert(
            name.clone(),
            (Stream::new(), threshold_for(&thresholds, name)?),
        );
    }
    let feed = Feed::open(&config.kafka)?;
    let mut offset = -1;
    while offset < feed.head {
        let Some((at, period)) = feed.poll(1000)? else {
            continue;
        };
        offset = at;
        for info in &period.symbol_infos {
            let name = normalize_symbol_for_internal(&info.symbol);
            if let Some((stream, threshold)) = streams.get_mut(&name) {
                for minute in stream.on_period(info, *threshold) {
                    append_minute(root, &name, &minute)?;
                }
            }
        }
    }
    Ok(())
}

async fn run(
    config_path: &Path,
    config: Config,
    mut symbols: BTreeMap<String, Symbol>,
    minutes_root: &Path,
) -> Result<()> {
    let _lock = FileLock::acquire(&config.history_dir.join(".worker.lock"))?;
    let mut thresholds = load_binance_futures()?;
    for name in symbols.keys() {
        threshold_for(&thresholds, name)?;
    }
    let mut thresholds_at = Instant::now();
    let mut position = config.position.clone();
    let holdings_path = config.history_dir.join("holdings.json");
    let mut holdings: Holdings = match fs::read(&holdings_path) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("parse Top6 holdings")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Holdings::default(),
        Err(e) => return Err(e).context("read Top6 holdings"),
    };
    let mut publisher = (!config.signal_only)
        .then(PositionPublisher::from_env)
        .transpose()?;
    let feed = Feed::open(&config.kafka)?;
    info!(
        "Top6 history loaded; replaying Kafka to offset {}",
        feed.head
    );
    let mut live = false;
    let mut errors: BTreeMap<&str, String> = BTreeMap::new();
    let mut status_at = Instant::now();
    loop {
        let polled = tokio::task::block_in_place(|| feed.poll(200));
        match polled {
            Ok(None) => {}
            Err(e) => {
                let message = format!("{e:#}");
                if errors.get("kafka") != Some(&message) {
                    warn!("{message}");
                }
                errors.insert("kafka", message);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Ok(Some((_, period))) => {
                errors.remove("kafka");
                for info in &period.symbol_infos {
                    let name = normalize_symbol_for_internal(&info.symbol);
                    let Some(symbol) = symbols.get_mut(&name) else {
                        continue;
                    };
                    let threshold = threshold_for(&thresholds, &name)?;
                    for minute in symbol.stream.on_period(info, threshold) {
                        if symbol.push(minute).with_context(|| name.clone())? {
                            append_minute(minutes_root, &name, &minute)?;
                        }
                    }
                }
            }
        }
        let now = now_ms() / 1000;
        let oldest = symbols.values().map(Symbol::next_minute).min().unwrap_or(0);
        if !live && now - oldest <= LIVE_AGE_SECS {
            live = true;
            info!("Top6 caught up with Kafka");
        }
        if live && symbols.values().any(Symbol::due) {
            let started = Instant::now();
            let updated = tokio::task::block_in_place(|| calculate_all(&mut symbols))?;
            if !config.signal_only {
                for name in &updated {
                    let symbol = &symbols[name];
                    let price = symbol.minutes.last().map_or(f64::NAN, |m| m.close);
                    if let Some(target) = symbol.target() {
                        let changed = holdings.resize(name, target, price, &position);
                        info!(
                            "{name} target={target:.4} price={price} qty={:.6} changed={changed}",
                            holdings.qty.get(name).copied().unwrap_or(0.0)
                        );
                    }
                }
                holdings.max_pos_u = position.max_pos_u;
                atomic_json(&holdings_path, &holdings)?;
            }
            info!("calculated {updated:?} in {:?}", started.elapsed());
            status_at -= Duration::from_secs(1);
        }
        if status_at.elapsed() < Duration::from_secs(1) {
            continue;
        }
        status_at = Instant::now();
        match Config::load(config_path) {
            Ok(next)
                if next.signal_only != config.signal_only
                    || next.strategy_name != config.strategy_name =>
            {
                errors.insert(
                    "config",
                    "mode or strategy change requires restart".to_owned(),
                );
            }
            Ok(next) => {
                errors.remove("config");
                if next.position != position {
                    info!("position settings changed: {:?}", next.position);
                    position = next.position;
                }
            }
            Err(e) => {
                errors.insert("config", format!("{e:#}"));
            }
        }
        if live && !config.signal_only && holdings.max_pos_u != position.max_pos_u {
            for (name, symbol) in &symbols {
                let price = symbol.minutes.last().map_or(f64::NAN, |m| m.close);
                if let Some(target) = symbol.target() {
                    holdings.resize(name, target, price, &position);
                }
            }
            holdings.max_pos_u = position.max_pos_u;
            atomic_json(&holdings_path, &holdings)?;
        }
        if thresholds_at.elapsed() >= Duration::from_secs(180) {
            thresholds_at = Instant::now();
            let loaded = load_binance_futures().and_then(|next| {
                for name in symbols.keys() {
                    threshold_for(&next, name)?;
                }
                Ok(next)
            });
            match loaded {
                Ok(next) => {
                    thresholds = next;
                    errors.remove("thresholds");
                }
                Err(e) => {
                    errors.insert("thresholds", format!("{e:#}"));
                }
            }
        }
        if live && now - oldest > STALE_SECS {
            errors.insert("data", format!("no new minute for {} s", now - oldest));
        } else {
            errors.remove("data");
        }
        let Some(publisher) = publisher.as_mut() else {
            // The authenticated read-only panel serves this allowlist. Never
            // expose raw errors, account information or Manager endpoints.
            atomic_json(
                &config.history_dir.join("signals.json"),
                &json!({
                    "strategy": config.strategy_name,
                    "updated_ms": now_ms(),
                    "live": live,
                    "signal_only": true,
                    "errors": errors.keys().collect::<Vec<_>>(),
                    "symbols": summary(&symbols),
                }),
            )?;
            continue;
        };
        if live && position.enabled && holdings.qty.len() == symbols.len() {
            publisher.submit(BTreeMap::from([(
                config.strategy_name.clone(),
                Publication {
                    payload: holdings.payload(&config.strategy_name),
                    context: json!({}),
                },
            )]));
        } else {
            publisher.pause();
        }
        for delivery in publisher.drain_deliveries() {
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(config.history_dir.join("deliveries.jsonl"))?;
            writeln!(
                file,
                "{}",
                json!({"published_ts_us": delivery.published_ts_us, "target": delivery.publication.payload})
            )?;
        }
        atomic_json(
            &config.history_dir.join("state.json"),
            &json!({
                "updated_ms": now_ms(),
                "live": live,
                "position": {
                    "enabled": position.enabled,
                    "max_pos_u": position.max_pos_u,
                    "min_change_u": position.min_change_u,
                },
                "holdings": holdings.qty,
                "manager": publisher.statuses(),
                "errors": errors,
                "symbols": summary(&symbols),
            }),
        )?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> PositionConfig {
        PositionConfig {
            enabled: true,
            max_pos_u: 1000.0,
            min_change_u: 20.0,
        }
    }

    #[test]
    fn per_symbol_configs_are_separate_and_perp01_starts_disabled() {
        let config = Config::load(Path::new("config/cta_top6/cta_top6.toml")).unwrap();
        assert!(config.book.is_file());
        assert_eq!(config.history_days, HISTORY_DAYS);
        let perp = Config::load(Path::new("config/cta_perp01/cta_perp01.toml")).unwrap();
        assert!(!perp.position.enabled);
        assert!(perp.signal_only && !config.signal_only);
        assert_eq!(perp.position.max_pos_u, 0.);
        let template = include_str!("../../config/cta_perp01/cta_perp01.toml");
        for invalid in [
            template.replace("enabled = false", "enabled = true"),
            template.replace("max_pos_u = 0.0", "max_pos_u = 1.0"),
            template.replace("signal_only = true", "signal_only = false"),
        ] {
            assert!(Config::parse(Path::new("perp.toml"), &invalid).is_err());
        }
        assert_eq!(perp.history_days, 176);
        assert_eq!(perp.strategy_name, "cta-perp01-bn-pos");
        assert_ne!(perp.history_dir, config.history_dir);
        assert!(perp.book.is_file());
    }

    #[test]
    fn small_changes_keep_the_quantity_and_zero_always_closes() {
        let mut h = Holdings::default();
        assert!(h.resize("SOLUSDT", 0.5, 100.0, &settings()));
        assert_eq!(h.qty["SOLUSDT"], 5.0);
        assert!(!h.resize("SOLUSDT", 0.51, 100.0, &settings()));
        assert!(!h.resize("SOLUSDT", f64::NAN, 100.0, &settings()));
        assert!(!h.resize("SOLUSDT", 0.9, f64::NAN, &settings()));
        assert_eq!(h.qty["SOLUSDT"], 5.0);
        assert!(h.resize("SOLUSDT", 0.6, 100.0, &settings()));
        assert_eq!(h.qty["SOLUSDT"], 6.0);
        h.qty.insert("SOLUSDT".into(), 0.01);
        assert!(h.resize("SOLUSDT", 0.0, 100.0, &settings()));
        assert_eq!(
            h.payload("s")["targets"]["SOLUSDT"],
            json!({"qty": "clear", "signal": 0})
        );
    }

    #[test]
    fn a_bar_crossed_by_several_minutes_is_still_calculated() {
        assert!(!finished(Frequency::M5, 300, 540));
        assert!(finished(Frequency::M5, 300, 600));
        assert!(finished(Frequency::M5, 540, 660));
        assert!(!finished(Frequency::H1, 3600, 7140));
        assert!(finished(Frequency::H1, 3540, 3660));
    }

    #[test]
    fn stored_minutes_round_trip() {
        let columns = Minute::columns().len();
        let mut values: Vec<f64> = (0..columns).map(|i| i as f64 + 0.5).collect();
        values[0] = 1_800_000_000.0;
        assert_eq!(Minute::from_values(&values).unwrap().values(), values);
        assert!(Minute::from_values(&values[1..]).is_none());
        values.push(1.0);
        assert!(Minute::from_values(&values).is_none());
    }
}
