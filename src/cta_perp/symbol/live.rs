//! Live per-symbol worker: stored minutes, then retained Kafka, then live bars.
//!
//! `history_dir/minutes/{SYMBOL}/{day}.f64` holds raw rows of
//! [`Minute::values`]. Kafka rebuilds the book from its first retained record;
//! only minutes after the stored history are added, so a restart never changes
//! rows that were already used. Quantities are a function of those rows and the
//! Redis parameters alone, so no position ledger is kept.
use super::{
    bars::{Minute, DAY_SECS, MINUTE_SECS},
    config::Config,
    factor_targets,
    params::{self, Params, Thresholds},
    symbol_target, FactorBook, FactorRule, FactorTarget, Frequency,
};
use crate::{
    common::amount_threshold::AmountThreshold,
    cta_factor_calc::{
        runtime::{atomic_json, now_ms, FileLock},
        thresholds::load_binance_futures,
    },
    cta_position_publisher::{EndpointStatus, PositionPublisher, Publication},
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
use runtime_common::redis_client::RedisSettings;
use runtime_common::symbol_util::normalize_symbol_for_internal;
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
const PARAMS_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    /// Print the targets of the stored history and exit.
    #[arg(long)]
    once: bool,
    /// Write every minute rebuilt from Kafka to this directory and exit at the head.
    #[arg(long, conflicts_with = "once")]
    dump_kafka: Option<PathBuf>,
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
    fn new(merge_book_snapshots: bool) -> Self {
        let mut aggregator = LocalBaselineAggregator::new();
        aggregator.enable_full_depth();
        if !merge_book_snapshots {
            aggregator.replace_book_on_snapshot();
        }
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
    thresholds: Thresholds,
}

impl Symbol {
    /// New thresholds replay the rank engines over the stored history.
    fn set_thresholds(&mut self, thresholds: Thresholds) {
        if self.thresholds != thresholds {
            self.thresholds = thresholds;
            self.targets = vec![None; self.rules.len()];
            self.computed = 0;
        }
    }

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
            for (i, target) in
                due.into_iter()
                    .zip(factor_targets(&self.minutes, &rules, &self.thresholds)?)
            {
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

    /// Close of the last finished bar of this symbol's fastest factor, so a
    /// mid-bar restart yields the same quantity as a running worker.
    fn price(&self) -> f64 {
        let width = self
            .rules
            .iter()
            .map(|r| r.frequency.minutes())
            .min()
            .unwrap_or(1);
        let partial = (self.next_minute() / MINUTE_SECS).rem_euclid(width as i64);
        self.minutes
            .iter()
            .rev()
            .nth(partial as usize)
            .map_or(f64::NAN, |m| m.close)
    }

    /// Mean of the positions all factors currently hold.
    fn target(&self) -> Option<f64> {
        let factors = self.targets.iter().cloned().collect::<Option<Vec<_>>>()?;
        Some(symbol_target(&factors))
    }

    fn quantity(&self, symbol_max_pos_u: f64) -> Option<f64> {
        let price = self.price();
        let finite = self.targets.iter().all(|t| {
            t.as_ref()
                .is_some_and(|t| t.feature.is_finite() && t.target.is_finite())
        });
        (finite && price.is_finite() && price > 0.0)
            .then(|| self.target())
            .flatten()
            .map(|target| target * symbol_max_pos_u / price)
    }

    fn current(&self, now: i64) -> bool {
        (0..=LIVE_AGE_SECS).contains(&(now - self.next_minute()))
            && self.computed.div_euclid(300) == now.div_euclid(300)
    }
}

/// Quantities of the complete strategy, or `None` while any symbol is not
/// current. A partial set is never published.
fn quantities(
    symbols: &BTreeMap<String, Symbol>,
    params: &Params,
    now: i64,
) -> Option<BTreeMap<String, f64>> {
    symbols
        .iter()
        .map(|(name, s)| {
            let quantity = s.quantity(*params.symbol_max_pos_u.get(name)?)?;
            s.current(now).then(|| (name.clone(), quantity))
        })
        .collect()
}

fn payload(strategy: &str, quantities: &BTreeMap<String, f64>) -> Value {
    let targets: BTreeMap<&String, Value> = quantities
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
        let record = record.context("poll Perp Kafka")?;
        let (_, _, period) =
            decode_period_payload(&record.payload, self.config.payload_compression)
                .context("decode Perp PeriodMessage")?;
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
                    "price": s.price(),
                    "calculated_to": s.computed,
                    "factors": s.targets,
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

// Only these acknowledgement fields may reach the browser. The private
// state.json contains Manager URLs and raw error messages.
fn public_delivery(status: &[EndpointStatus]) -> Value {
    json!({
        "pending": status.iter().any(|s| !s.pending_strategies.is_empty()),
        "failed": status.is_empty() || status.iter().any(|s| s.error.is_some()),
        "last_success_ts_us": status.iter().map(|s| s.last_success_ts_us).min().flatten(),
    })
}

pub async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    let environment = config.profile()?.environment;
    let book = config.load_book()?;
    if let Some(root) = &args.dump_kafka {
        return dump_kafka(&config, &book, root);
    }
    let minutes_root = config.history_dir.join("minutes");
    let history_days = config.history_days;
    let merge_book_snapshots = config.merge_book_snapshots;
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
                        stream: Stream::new(merge_book_snapshots),
                        targets,
                        computed: 0,
                        thresholds: Thresholds::default(),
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
    run(config, environment, symbols, &minutes_root).await
}

fn dump_kafka(config: &Config, book: &FactorBook, root: &Path) -> Result<()> {
    ensure!(!root.exists(), "{} already exists", root.display());
    let thresholds = load_binance_futures()?;
    let mut streams = HashMap::new();
    for name in book.symbols.keys() {
        streams.insert(
            name.clone(),
            (
                Stream::new(config.merge_book_snapshots),
                threshold_for(&thresholds, name)?,
            ),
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
    config: Config,
    environment: &str,
    mut symbols: BTreeMap<String, Symbol>,
    minutes_root: &Path,
) -> Result<()> {
    let _lock = FileLock::acquire(&config.history_dir.join(".worker.lock"))?;
    let mut thresholds = load_binance_futures()?;
    for name in symbols.keys() {
        threshold_for(&thresholds, name)?;
    }
    let mut thresholds_at = Instant::now();
    let redis = RedisSettings::default();
    let mut params: Option<Params> = None;
    let mut params_at: Option<Instant> = None;
    let mut publisher = PositionPublisher::from_env()?;
    ensure!(
        !publisher.is_empty(),
        "Perp publication requires a Manager endpoint"
    );
    let feed = Feed::open(&config.kafka)?;
    info!(
        "Perp history loaded; replaying Kafka to offset {}",
        feed.head
    );
    let mut replayed = false;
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
            Ok(Some((at, period))) => {
                replayed |= at >= feed.head;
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
        if !live && replayed && now - oldest <= LIVE_AGE_SECS {
            live = true;
            info!("Perp caught up with Kafka");
        }
        if params_at.is_none_or(|at| at.elapsed() >= PARAMS_INTERVAL) {
            params_at = Some(Instant::now());
            let loaded = tokio::task::block_in_place(|| {
                params::read(&mut params::connect(&redis)?, environment)?.parse(symbols.keys())
            });
            match loaded {
                Ok(next) => {
                    errors.remove("params");
                    if params.as_ref() != Some(&next) {
                        info!("parameters changed: {next:?}");
                        for symbol in symbols.values_mut() {
                            symbol.set_thresholds(next.thresholds);
                        }
                        params = Some(next);
                    }
                }
                // Publication pauses, so the Manager keeps the last targets.
                Err(e) => {
                    let message = format!("{e:#}");
                    if errors.get("params") != Some(&message) {
                        warn!("{message}");
                    }
                    errors.insert("params", message);
                }
            }
        }
        if live && symbols.values().any(Symbol::due) {
            let started = Instant::now();
            let updated = tokio::task::block_in_place(|| calculate_all(&mut symbols))?;
            info!("calculated {updated:?} in {:?}", started.elapsed());
            status_at -= Duration::from_secs(1);
        }
        if status_at.elapsed() < Duration::from_secs(1) {
            continue;
        }
        status_at = Instant::now();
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
        let holdings = params
            .as_ref()
            .filter(|_| live)
            .and_then(|p| quantities(&symbols, p, now_ms() / 1000));
        let publishable = holdings.as_ref().filter(|_| errors.is_empty());
        let ready = publishable.is_some();
        if let Some(quantities) = publishable {
            publisher.submit(BTreeMap::from([(
                config.strategy_name.clone(),
                Publication {
                    payload: payload(&config.strategy_name, quantities),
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
        let statuses = publisher.statuses();
        let snapshot = summary(&symbols);
        atomic_json(
            &config.history_dir.join("state.json"),
            &json!({
                "updated_ms": now_ms(),
                "live": live,
                "ready": ready,
                "strategy": config.strategy_name,
                "publication": public_delivery(&statuses),
                "params": params,
                "holdings": holdings,
                "manager": statuses,
                "errors": errors,
                "symbols": snapshot,
            }),
        )?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn symbol(now: i64) -> Symbol {
        let mut book = FactorBook::parse(include_str!(
            "../../../config/cta_perp/s41_symbol_deploy.json"
        ))
        .unwrap();
        let rules = book.symbols.remove("BTCUSDT").unwrap().factors;
        let targets = rules
            .iter()
            .map(|r| {
                Some(FactorTarget {
                    factor: r.name.clone(),
                    feature: 1.,
                    raw: -0.25,
                    target: -0.5,
                })
            })
            .collect();
        let minutes = (0..now / 60)
            .map(|i| {
                let mut values = vec![1.; Minute::columns().len()];
                values[0] = i as f64 * 60.;
                let mut m = Minute::from_values(&values).unwrap();
                m.close = 100. + i as f64;
                m
            })
            .collect();
        Symbol {
            history_days: 176,
            rules,
            targets,
            minutes,
            stream: Stream::new(false),
            computed: now,
            thresholds: Thresholds::default(),
        }
    }

    #[test]
    fn quantity_uses_the_closed_bar_and_requires_every_symbol_to_be_current() {
        let mut symbols = BTreeMap::from([("BTCUSDT".to_owned(), symbol(1020))]);
        let mut params = Params {
            symbol_max_pos_u: BTreeMap::from([("BTCUSDT".into(), 1000.)]),
            thresholds: Thresholds::default(),
        };
        // 17 minutes are stored; the last finished 5m bar closed at minute 14.
        let expected = BTreeMap::from([("BTCUSDT".to_owned(), -0.5 * 1000. / 114.)]);
        assert_eq!(quantities(&symbols, &params, 1021), Some(expected.clone()));
        assert_eq!(
            payload("s", &expected)["targets"]["BTCUSDT"]["qty"],
            expected["BTCUSDT"]
        );
        assert_eq!(quantities(&symbols, &params, 1111), None);
        params.symbol_max_pos_u.insert("BTCUSDT".into(), 0.);
        let closed = quantities(&symbols, &params, 1021).unwrap();
        assert_eq!(payload("s", &closed)["targets"]["BTCUSDT"]["qty"], "clear");
        params.symbol_max_pos_u.clear();
        assert_eq!(quantities(&symbols, &params, 1021), None);
        params.symbol_max_pos_u.insert("BTCUSDT".into(), 1.);

        let s = symbols.get_mut("BTCUSDT").unwrap();
        s.set_thresholds(Thresholds::default());
        assert!(!s.due());
        s.set_thresholds(Thresholds {
            open_long: 0.8,
            ..Thresholds::default()
        });
        assert!(s.due() && s.target().is_none());
        assert_eq!(quantities(&symbols, &params, 1021), None);
    }

    #[test]
    fn public_ack_never_includes_urls_or_error_details() {
        let mut endpoint = EndpointStatus {
            manager_url: "private_endpoint".into(),
            error: Some("private_error".into()),
            last_success_ts_us: Some(456),
            pending_strategies: vec!["s".into()],
        };
        let value = public_delivery(std::slice::from_ref(&endpoint));
        assert!(!value.to_string().contains("private"));
        assert_eq!(value["pending"], true);
        assert_eq!(value["failed"], true);
        endpoint.error = None;
        assert_eq!(public_delivery(&[endpoint])["last_success_ts_us"], 456);
        assert_eq!(public_delivery(&[])["failed"], true);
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
