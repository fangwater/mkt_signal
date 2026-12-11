//! US equity CTA driven by IB's per-contract Kafka feeds.
mod analytics;
mod engine;
mod feed;
mod kline;
mod output;
mod storage;

use crate::cta_factor_calc::{
    config::Interval,
    runtime::{atomic_json, FileLock},
};
use anyhow::{ensure, Context, Result};
use axum::{extract::State, routing::get, Json, Router};
use clap::Parser;
use engine::{Engine, InstrumentStatus, PositionSnapshot, Targets};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::IntoFuture,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

const NS_PER_MS: i64 = 1_000_000;
type Latest = watch::Receiver<Option<Arc<PositionSnapshot>>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    name: String,
    interval: Interval,
    l2_topic_prefix: String,
    kline_topic_prefix: String,
    kafka_partition: i32,
    kafka_config: PathBuf,
    listen: SocketAddr,
    data_directory: PathBuf,
    instruments: BTreeMap<String, i64>,
    #[serde(default)]
    active_instruments: Option<Vec<String>>,
    depth_levels: usize,
    max_quote_age_ms: i64,
    close_delay_ms: i64,
    min_coverage: f64,
    max_spread_bps: f64,
    entry_imbalance: f64,
    exit_imbalance: f64,
    #[serde(default = "initial_nav")]
    nav_initial_equity_usd: f64,
    #[serde(default)]
    nav_fee_bps: f64,
}

fn initial_nav() -> f64 {
    100_000.0
}

fn ticker(instrument: &str) -> &str {
    instrument
        .rsplit_once(".STK.")
        .map_or("", |(symbol, _)| symbol)
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        let mut cfg: Self =
            serde_json::from_slice(&fs::read(path).context("read US stocks CTA configuration")?)?;
        ensure!(cfg.name == "us-stocks-01", "expected instance us-stocks-01");
        ensure!(
            cfg.interval == Interval::Minute,
            "US stock position snapshots use one-minute bars"
        );
        ensure!(
            !cfg.l2_topic_prefix.is_empty()
                && !cfg.kline_topic_prefix.is_empty()
                && cfg.l2_topic_prefix != cfg.kline_topic_prefix
                && cfg.kafka_partition >= 0,
            "invalid Kafka topic or partition"
        );
        ensure!(
            cfg.instruments.iter().all(|(id, &qty)| {
                let symbol = ticker(id);
                id.len() <= 128
                    && id.bytes().all(|x| x.is_ascii_graphic())
                    && !symbol.is_empty()
                    && symbol
                        .bytes()
                        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'.' | b'-' | b'_'))
                    && qty >= 0
            }),
            "configure full L2 instrument IDs and nonnegative absolute share sizes"
        );
        if let Some(active) = cfg.active_instruments.take() {
            let selected: BTreeSet<_> = active.iter().map(String::as_str).collect();
            ensure!(
                selected.len() == active.len(),
                "active_instruments contains a duplicate contract"
            );
            for id in &selected {
                ensure!(
                    cfg.instruments.contains_key(*id),
                    "active instrument {id} has no share size in instruments"
                );
            }
            cfg.instruments
                .retain(|id, _| selected.contains(id.as_str()));
        }
        ensure!(
            cfg.topics(&cfg.l2_topic_prefix).len() == cfg.instruments.len(),
            "configured instruments must have unique Kafka topic suffixes"
        );
        ensure!((1..=50).contains(&cfg.depth_levels), "invalid depth_levels");
        ensure!(
            (1..=cfg.interval.millis()).contains(&cfg.max_quote_age_ms)
                && (1..cfg.max_quote_age_ms).contains(&cfg.close_delay_ms),
            "require 0 < close_delay_ms < max_quote_age_ms <= interval"
        );
        ensure!(
            cfg.min_coverage > 0.0 && cfg.min_coverage <= 1.0,
            "invalid min_coverage"
        );
        ensure!(
            cfg.max_spread_bps.is_finite() && cfg.max_spread_bps > 0.0,
            "invalid max_spread_bps"
        );
        ensure!(
            cfg.exit_imbalance >= 0.0
                && cfg.exit_imbalance < cfg.entry_imbalance
                && cfg.entry_imbalance <= 1.0,
            "require 0 <= exit_imbalance < entry_imbalance <= 1"
        );
        ensure!(
            cfg.nav_initial_equity_usd.is_finite()
                && cfg.nav_initial_equity_usd > 0.0
                && cfg.nav_fee_bps.is_finite()
                && cfg.nav_fee_bps >= 0.0,
            "invalid theoretical NAV capital or fee rate"
        );
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        cfg.kafka_config = base.join(cfg.kafka_config);
        cfg.data_directory = base.join(cfg.data_directory);
        Ok(cfg)
    }

    fn topics(&self, prefix: &str) -> BTreeMap<String, String> {
        self.instruments
            .keys()
            .map(|id| {
                let symbol = ticker(id).to_ascii_lowercase();
                (format!("{prefix}.{symbol}"), id.clone())
            })
            .collect()
    }

    fn targets_path(&self) -> PathBuf {
        self.data_directory.join("targets.json")
    }

    fn read_targets(&self) -> Result<Targets> {
        let bytes = match fs::read(self.targets_path()) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Targets::empty(self));
            }
            Err(error) => return Err(error).context("read US stock target ledger"),
        };
        let mut targets: Targets =
            serde_json::from_slice(&bytes).context("decode US stock target ledger")?;
        ensure!(
            targets.strategy_name == self.name && targets.position_unit == "share",
            "US stock target ledger belongs to a different position contract"
        );
        for (id, position) in &targets.positions {
            ensure!(
                self.instruments.contains_key(id) || position.target_shares == 0,
                "target ledger has a nonzero position for removed instrument {id}"
            );
        }
        targets
            .positions
            .retain(|id, _| self.instruments.contains_key(id));
        targets.interval = self.interval;
        Ok(targets)
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    /// Validate settings without connecting to Kafka.
    #[arg(long, conflicts_with = "preflight")]
    check: bool,
    /// Verify active instruments on live Kafka without writing positions.
    #[arg(long)]
    preflight: bool,
    #[arg(long)]
    core: Option<usize>,
}

#[derive(Clone, Serialize)]
struct Report {
    #[serde(flatten)]
    targets: Targets,
    live_ready: bool,
    source_error: Option<String>,
    dropped_messages: u64,
    instruments: BTreeMap<String, InstrumentStatus>,
    position_ready: BTreeMap<String, bool>,
}

impl Report {
    fn new(engine: &Engine, error: Option<String>, dropped_messages: u64) -> Self {
        let instruments = engine.status(now_ns());
        let position_ready: BTreeMap<_, _> = instruments
            .iter()
            .map(|(id, status)| {
                let ready = error.is_none()
                    && status.fresh
                    && engine.targets.positions.get(id).is_some_and(|position| {
                        status
                            .latest_factors
                            .as_ref()
                            .is_some_and(|bar| bar.ready && bar.end_us == position.decision_us)
                    });
                (id.clone(), ready)
            })
            .collect();
        let live_ready = position_ready.values().all(|ready| *ready);
        Self {
            targets: engine.targets.clone(),
            live_ready,
            source_error: error,
            dropped_messages,
            instruments,
            position_ready,
        }
    }
}

type SharedReport = Arc<RwLock<Report>>;

fn report_lock(report: &SharedReport) -> std::sync::RwLockReadGuard<'_, Report> {
    report
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

async fn state(State(report): State<SharedReport>) -> Json<Report> {
    Json(report_lock(&report).clone())
}

async fn targets(State(report): State<SharedReport>) -> Json<serde_json::Value> {
    let report = report_lock(&report);
    Json(serde_json::json!({
        "strategy_name": report.targets.strategy_name,
        "interval": report.targets.interval,
        "position_unit": report.targets.position_unit,
        "positions": report.targets.positions,
        "live_ready": report.live_ready,
        "position_ready": report.position_ready,
        "source_error": report.source_error,
    }))
}

async fn factors(State(report): State<SharedReport>) -> Json<BTreeMap<String, InstrumentStatus>> {
    Json(report_lock(&report).instruments.clone())
}

fn now_ns() -> i64 {
    runtime_common::time_util::get_timestamp_us() * 1_000
}

fn ingest(
    engine: &mut Engine,
    record: feed::Record,
    topics: &BTreeMap<String, String>,
    cfg: &Config,
) -> Result<()> {
    let contract = topics.get(record.topic()?).context("unexpected L2 topic")?;
    let snapshot = feed::Snapshot::decode(record.payload()?)?;
    ensure!(
        snapshot.contract_id == *contract
            && !snapshot.capture_id.is_empty()
            && snapshot.sequence > 0,
        "invalid L2 contract or capture identity"
    );
    engine.observe(snapshot, record.offset(), now_ns(), cfg);
    Ok(())
}

fn open_l2(
    cfg: &Config,
    kafka: &rdkafka::ClientConfig,
    topics: &BTreeMap<String, String>,
) -> Result<feed::Feed> {
    let mut reader = feed::Feed::open(kafka)?;
    for topic in topics.keys() {
        reader.add(topic, cfg.kafka_partition, feed::Start::Live)?;
    }
    Ok(reader)
}

fn preflight(cfg: &Config, kafka: &rdkafka::ClientConfig, saved: Targets) -> Result<()> {
    let topics = cfg.topics(&cfg.l2_topic_prefix);
    let reader = open_l2(cfg, kafka, &topics)?;
    let mut engine = Engine::new(cfg, now_ns(), saved);
    let deadline = Instant::now() + Duration::from_secs(32);
    while Instant::now() < deadline {
        if let Some(record) = reader.poll()? {
            if let Err(error) = ingest(&mut engine, record, &topics, cfg) {
                log::warn!("skip malformed L2 payload during preflight: {error}");
            }
        }
        let status = engine.status(now_ns());
        if status.values().all(|instrument| instrument.fresh) {
            println!(
                "{}",
                serde_json::json!({
                    "strategy_name": cfg.name, "l2_topics": topics,
                    "partition": cfg.kafka_partition,
                    "positions_preserved": true, "instruments": status,
                })
            );
            return Ok(());
        }
    }
    let missing: Vec<_> = engine
        .status(now_ns())
        .into_iter()
        .filter_map(|(instrument, status)| (!status.fresh).then_some(instrument))
        .collect();
    anyhow::bail!("preflight did not see a fresh two-sided L2 snapshot for {missing:?}");
}

fn worker(
    cfg: Config,
    kafka: rdkafka::ClientConfig,
    mut engine: Engine,
    outputs: WorkerOutputs,
    stop: Arc<AtomicBool>,
    core: Option<usize>,
) -> Result<()> {
    runtime_common::affinity::maybe_pin_current_thread(core, "US_STOCKS_CORE")?;
    let topics = cfg.topics(&cfg.l2_topic_prefix);
    let mut source = None;
    let mut error = None;
    let mut dropped = 0_u64;
    let mut publish_at = Instant::now();
    let mut previous = outputs.previous_quantities;
    while !stop.load(Ordering::Relaxed) {
        if source.is_none() {
            match open_l2(&cfg, &kafka, &topics) {
                Ok(reader) => {
                    source = Some(reader);
                    error = None;
                }
                Err(cause) => {
                    log::warn!("cannot start L2 input: {cause:#}");
                    error = Some(cause.to_string());
                }
            }
        }
        if let Some(reader) = &source {
            match reader.poll() {
                Ok(Some(record)) => {
                    if let Err(cause) = ingest(&mut engine, record, &topics, &cfg) {
                        dropped += 1;
                        if dropped == 1 || dropped.is_power_of_two() {
                            log::warn!("dropped {dropped} malformed L2 messages: {cause}");
                        }
                    }
                }
                Ok(None) => {}
                Err(cause) => {
                    log::warn!("L2 input disconnected: {cause:#}");
                    error = Some(cause.to_string());
                    source = None;
                    engine.disconnect();
                }
            }
        }
        let closed = engine.close_due(now_ns(), &cfg);
        if let Some(decided) = closed {
            let view = Report::new(&engine, error.clone(), dropped);
            let snapshot = Arc::new(PositionSnapshot::new(
                &engine.targets,
                &view.position_ready,
                engine.last_closed_us(),
                runtime_common::time_util::get_timestamp_us(),
            ));
            let current = quantities(&engine.targets);
            let changed = current != previous;
            outputs.latest.send_replace(Some(snapshot.clone()));
            outputs
                .disk
                .send(storage::MinuteWrite {
                    positions: decided.then(|| engine.targets.clone()),
                    factors: view.instruments.clone(),
                    change: changed.then_some(snapshot),
                })
                .map_err(|_| anyhow::anyhow!("US stock disk writer stopped"))?;
            previous = current;
            *outputs
                .report
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = view;
        }
        let now = Instant::now();
        if closed.is_none() && (now >= publish_at || source.is_none()) {
            *outputs
                .report
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Report::new(&engine, error.clone(), dropped);
            publish_at = now + Duration::from_millis(250);
        }
        if source.is_none() {
            std::thread::sleep(Duration::from_secs(1));
        }
    }
    Ok(())
}

struct WorkerOutputs {
    report: SharedReport,
    latest: watch::Sender<Option<Arc<PositionSnapshot>>>,
    disk: mpsc::UnboundedSender<storage::MinuteWrite>,
    previous_quantities: BTreeMap<String, i64>,
}

fn quantities(targets: &Targets) -> BTreeMap<String, i64> {
    targets
        .positions
        .iter()
        .map(|(instrument, position)| (instrument.clone(), position.target_shares))
        .collect()
}

pub async fn run() -> Result<()> {
    let args = Args::parse();
    let _ = env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .try_init();
    let cfg = Config::load(&args.config)?;
    if args.check {
        println!(
            "{}",
            serde_json::json!({
                "strategy_name": cfg.name, "interval": cfg.interval, "position_unit": "share",
                "instruments": cfg.instruments,
                "l2_topics": cfg.topics(&cfg.l2_topic_prefix),
                "kline_topics": cfg.topics(&cfg.kline_topic_prefix),
                "partition": cfg.kafka_partition,
            })
        );
        return Ok(());
    }
    if cfg.instruments.is_empty() {
        log::info!("no active US stock instruments; skipping Kafka and position service startup");
        return Ok(());
    }
    let kafka = feed::client_config(&cfg.kafka_config)?;
    if args.preflight {
        let saved = cfg.read_targets()?;
        return tokio::task::spawn_blocking(move || preflight(&cfg, &kafka, saved)).await?;
    }
    fs::create_dir_all(&cfg.data_directory)?;
    let _lock = FileLock::acquire(&cfg.data_directory.join("worker.lock"))
        .context("lock US stock worker")?;
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .context("bind US stock CTA HTTP")?;
    let outbox = Arc::new(storage::Outbox::open(&cfg.data_directory)?);
    let mut saved = cfg.read_targets()?;
    let (recovered, previous_quantities) = outbox.recover(&mut saved)?;
    if recovered {
        ensure!(
            saved.positions.iter().all(|(id, position)| {
                cfg.instruments.contains_key(id) || position.target_shares == 0
            }),
            "pending US stock position snapshot contains an unconfigured instrument"
        );
        saved
            .positions
            .retain(|id, _| cfg.instruments.contains_key(id));
        atomic_json(&cfg.targets_path(), &saved)?;
    }
    let engine = Engine::new(&cfg, now_ns(), saved);
    let report = Arc::new(RwLock::new(Report::new(&engine, None, 0)));
    let dsn = std::env::var("US_STOCKS_PG_URL")
        .ok()
        .filter(|dsn| !dsn.trim().is_empty());
    let history = Arc::new(analytics::History::new(
        dsn.clone(),
        cfg.name.clone(),
        cfg.instruments.keys().cloned().collect(),
        cfg.nav_initial_equity_usd,
        cfg.nav_fee_bps,
    ));
    let (latest, snapshots) = watch::channel(None);
    let (pg_status, storage_status) = watch::channel(storage::PgStatus {
        configured: dsn.is_some(),
        ..Default::default()
    });
    let app = Router::new()
        .route("/state", get(state))
        .route("/factors", get(factors))
        .route("/targets", get(targets))
        .with_state(report.clone())
        .merge(output::routes(
            snapshots,
            storage_status,
            report.clone(),
            history,
        ));
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("install US stock CTA SIGTERM handler")?;
    let stop = Arc::new(AtomicBool::new(false));
    let worker_stop = stop.clone();
    let (disk_sender, disk_jobs) = mpsc::unbounded_channel();
    let disk_directory = cfg.data_directory.clone();
    let disk_outbox = outbox.clone();
    let mut disk =
        tokio::task::spawn_blocking(move || disk_outbox.write(&disk_directory, disk_jobs));
    let pg = tokio::spawn(storage::persist(
        outbox,
        cfg.name.clone(),
        dsn.clone(),
        pg_status,
    ));
    let kline_worker = dsn.map(|dsn| {
        let kafka = kafka.clone();
        let topics = cfg.topics(&cfg.kline_topic_prefix);
        let partition = cfg.kafka_partition;
        let stop = stop.clone();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            kline::run(&kafka, topics, partition, &dsn, &runtime, &stop)
        })
    });
    let outputs = WorkerOutputs {
        report,
        latest,
        disk: disk_sender,
        previous_quantities,
    };
    let mut worker = tokio::task::spawn_blocking(move || {
        worker(cfg, kafka, engine, outputs, worker_stop, args.core)
    });
    let http = axum::serve(listener, app).into_future();
    let (result, worker_done, disk_done) = tokio::select! {
        result = &mut worker => (result.context("join US stock compute worker").and_then(|result| result), true, false),
        result = &mut disk => (result.context("join US stock disk writer").and_then(|result| result), false, true),
        result = http => (result.context("serve US stock CTA HTTP"), false, false),
        _ = terminate.recv() => (Ok(()), false, false),
        result = tokio::signal::ctrl_c() => (result.context("listen for US stock CTA SIGINT"), false, false),
    };
    stop.store(true, Ordering::Relaxed);
    let worker_result = if worker_done { Ok(()) } else { worker.await? };
    let disk_result = if disk_done { Ok(()) } else { disk.await? };
    pg.abort();
    if let Some(kline_worker) = kline_worker {
        kline_worker.await.context("join US stock Kline worker")?;
    }
    result.and(worker_result).and(disk_result)
}
