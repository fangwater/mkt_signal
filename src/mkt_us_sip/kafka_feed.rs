//! Fills the Kafka topic of US-stock slices from Alpaca's history API: first the past,
//! then the present a few seconds behind the clock. The topic itself is the checkpoint,
//! so a restart continues after the last stored slice and fills whatever is missing.

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, SecondsFormat, Timelike, Utc};
use clap::Parser;
use flate2::read::{GzDecoder, ZlibDecoder};
use flate2::write::ZlibEncoder;
use futures::StreamExt;
use period_pbs::period::period_upper_bound_ms;
use prost::Message as _;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message as _, Offset, TopicPartitionList};
use reqwest::StatusCode;

use super::alpaca::{scan_page, AlpacaAdapter, KEY_ENV};
use super::slice::{period_of_ns, Batch, Slicer, UsStockSlice, PERIOD_MS};

const API: &str = "https://data.alpaca.markets/v2/stocks";
/// Limit of the consumers and of the broker.
const MAX_MESSAGE: usize = 10_485_760;
/// Read but not stored again after a restart, to know the quotes in force.
const WARM_UP: i64 = 10 * 60_000 / PERIOD_MS;
/// Slices per request while catching up. The pages of one request can only be read one
/// after the other, so the busy hours need short ones.
fn catch_up(ts_ms: i64) -> i64 {
    let utc = DateTime::from_timestamp_millis(ts_ms).unwrap_or_default();
    let t = utc.with_timezone(&chrono_tz::America::New_York);
    match t.hour() * 60 + t.minute() {
        565..=964 => 2, // 09:25 to 16:05
        _ => 20,
    }
}

#[derive(Parser, Debug)]
#[command(about = "US-stock L1 slices: Alpaca history API -> Kafka")]
struct Args {
    /// Asset -> US ticker, written by scripts/mkt_us_sip/gen_symbols.py.
    #[arg(long)]
    symbols: PathBuf,
    #[arg(long)]
    brokers: String,
    #[arg(long, default_value = "us-stock-sip")]
    topic: String,
    /// Where an empty topic starts, e.g. 2026-12-18T01:00:00Z.
    #[arg(long)]
    start: Option<DateTime<Utc>>,
    /// Stop here instead of following the market.
    #[arg(long)]
    until: Option<DateTime<Utc>>,
    /// Windows requested at the same time.
    #[arg(long, default_value_t = 32)]
    concurrency: usize,
    /// How long after its end a slice is requested.
    #[arg(long, default_value_t = 10)]
    lag_secs: i64,
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn rfc3339(ms: i64, ns: i64) -> String {
    (DateTime::from_timestamp_millis(ms).unwrap_or_default() + chrono::Duration::nanoseconds(ns))
        .to_rfc3339_opts(SecondsFormat::Nanos, true)
}

struct Api {
    http: reqwest::Client,
    key: [String; 2],
}

impl Api {
    /// Every quote or trade of the slices `first..=last`.
    async fn window(&self, kind: &str, symbols: &str, first: i64, last: i64) -> Result<Batch> {
        // Both ends of a request are inclusive, the lower bound of a slice is not.
        let start = rfc3339(period_upper_bound_ms(first - 1, PERIOD_MS), 1);
        let end = rfc3339(period_upper_bound_ms(last, PERIOD_MS), 0);
        let mut out = Batch::new();
        let mut token = String::new();
        loop {
            let mut query = vec![
                ("symbols", symbols),
                ("feed", "sip"),
                ("limit", "10000"),
                ("start", &start),
                ("end", &end),
            ];
            if !token.is_empty() {
                query.push(("page_token", &token));
            }
            let raw = self.page(kind, &query).await?;
            let next = scan_page(&raw, &mut |e| out.push(e))
                .with_context(|| format!("unexpected {kind} page at {start}"))?;
            if next.is_empty() {
                return Ok(out);
            }
            ensure!(next != token, "{kind} at {start}: the page token repeats");
            token = next;
        }
    }

    /// Repeats until it works; only a refusal by the server is final.
    async fn page(&self, kind: &str, query: &[(&str, &str)]) -> Result<Vec<u8>> {
        let mut wait = Duration::from_secs(1);
        loop {
            let error = match self.try_page(kind, query).await {
                Ok((StatusCode::OK, raw)) => return Ok(raw),
                Ok((status, raw)) => {
                    let text = String::from_utf8_lossy(&raw[..raw.len().min(300)]).into_owned();
                    if status.is_client_error()
                        && status != StatusCode::TOO_MANY_REQUESTS
                        && status != StatusCode::REQUEST_TIMEOUT
                    {
                        bail!("Alpaca {kind}: HTTP {status} {text}");
                    }
                    format!("HTTP {status} {text}")
                }
                Err(e) => format!("{e:#}"),
            };
            log::warn!("{kind} page failed, again in {wait:?}: {error}");
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(30));
        }
    }

    async fn try_page(&self, kind: &str, query: &[(&str, &str)]) -> Result<(StatusCode, Vec<u8>)> {
        let reply = self
            .http
            .get(format!("{API}/{kind}"))
            .query(query)
            .header("APCA-API-KEY-ID", &self.key[0])
            .header("APCA-API-SECRET-KEY", &self.key[1])
            .header("Accept-Encoding", "gzip")
            .send()
            .await
            .map_err(|e| e.without_url())?;
        let status = reply.status();
        let zipped = reply
            .headers()
            .get("content-encoding")
            .is_some_and(|v| v == "gzip");
        let body = reply.bytes().await.map_err(|e| e.without_url())?;
        if !zipped {
            return Ok((status, body.to_vec()));
        }
        let mut raw = Vec::with_capacity(body.len() * 10);
        GzDecoder::new(&body[..]).read_to_end(&mut raw)?;
        Ok((status, raw))
    }
}

/// The last stored slice.
fn last_period(brokers: &str, topic: &str) -> Result<Option<i64>> {
    let wait = Duration::from_secs(10);
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "us_stock_slice_resume")
        .set("enable.auto.commit", "false")
        .set("fetch.message.max.bytes", MAX_MESSAGE.to_string())
        .create()?;
    let (low, high) = consumer
        .fetch_watermarks(topic, 0, wait)
        .with_context(|| format!("Kafka topic {topic} at {brokers}"))?;
    if high <= low {
        return Ok(None);
    }
    let mut at = TopicPartitionList::new();
    at.add_partition_offset(topic, 0, Offset::Offset(high - 1))?;
    consumer.assign(&at)?;
    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        let Some(m) = consumer.poll(Duration::from_secs(1)) else {
            continue;
        };
        let m = m.context("read the last slice")?;
        let mut raw = Vec::new();
        ZlibDecoder::new(m.payload().unwrap_or_default()).read_to_end(&mut raw)?;
        return Ok(Some(UsStockSlice::decode(&raw[..])?.period));
    }
    bail!("the last slice of {topic} could not be read")
}

async fn store(producer: &FutureProducer, topic: &str, slices: &[UsStockSlice]) -> Result<usize> {
    let mut sent = Vec::with_capacity(slices.len());
    let mut bytes = 0;
    for s in slices {
        let mut z = ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        z.write_all(&s.encode_to_vec())?;
        let payload = z.finish()?;
        bytes += payload.len();
        let key = s.period.to_string();
        // The time of the slice, not of the backfill, decides when Kafka drops it.
        let record = FutureRecord::to(topic)
            .partition(0)
            .key(&key)
            .payload(&payload)
            .timestamp(s.ts);
        sent.push(
            producer
                .send_result(record)
                .map_err(|(e, _)| e)
                .with_context(|| format!("queue slice {}", s.period))?,
        );
    }
    for one in sent {
        one.await
            .context("Kafka producer stopped")?
            .map_err(|(e, _)| e)
            .context("store slice")?;
    }
    Ok(bytes)
}

async fn run(args: Args) -> Result<()> {
    AlpacaAdapter::require_key()?;
    let file = super::TickerFile::open(args.symbols.clone())?;
    let (brokers, topic) = (args.brokers.clone(), args.topic.clone());
    let stored = tokio::task::spawn_blocking(move || last_period(&brokers, &topic)).await??;
    let begin = match (stored, args.start) {
        (Some(p), _) => p + 1,
        (None, Some(t)) => period_of_ns(t.timestamp_millis() * 1_000_000) + 1,
        (None, None) => bail!("{} is empty: --start is required", args.topic),
    };
    let stop = args.until.map_or(i64::MAX, |t| {
        period_of_ns(t.timestamp_millis() * 1_000_000) + 1
    });
    log::info!(
        "{} tickers, first new slice {} ({})",
        file.tickers.len(),
        begin,
        rfc3339(period_upper_bound_ms(begin, PERIOD_MS), 0)
    );
    let api = Arc::new(Api {
        // HTTP/2 would squeeze all windows into one slow connection.
        http: reqwest::Client::builder()
            .http1_only()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()?,
        key: KEY_ENV.map(|name| std::env::var(name).unwrap_or_default().trim().to_string()),
    });
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &args.brokers)
        .set("enable.idempotence", "true")
        .set("message.max.bytes", MAX_MESSAGE.to_string())
        .set("message.timeout.ms", "60000")
        .create()?;

    let lag = args.lag_secs * 1000;
    let windows =
        futures::stream::unfold((begin - WARM_UP, file), |(first, mut file)| async move {
            if first >= stop {
                return None;
            }
            let ready = period_upper_bound_ms(first, PERIOD_MS) + lag;
            let wait = ready - now_ms();
            if wait > 0 {
                tokio::time::sleep(Duration::from_millis(wait as u64)).await;
            }
            let available = 1 + (now_ms() - ready).max(0) / PERIOD_MS;
            let mut n = available.min(catch_up(ready - lag)).min(stop - first);
            if first < begin {
                n = n.min(begin - first);
            }
            // A changed list counts from this window on.
            file.refresh();
            let tickers = file.tickers.clone();
            Some(((first, first + n - 1, tickers), (first + n, file)))
        });
    let mut batches = Box::pin(
        windows
            .map(|(first, last, tickers)| {
                let api = api.clone();
                async move {
                    tokio::spawn(async move {
                        let symbols = tickers.join(",");
                        let (mut events, quotes) = tokio::try_join!(
                            api.window("trades", &symbols, first, last),
                            api.window("quotes", &symbols, first, last)
                        )?;
                        events.extend(quotes);
                        anyhow::Ok((first, last, tickers, events))
                    })
                    .await?
                }
            })
            .buffered(args.concurrency),
    );

    let mut slicer = Slicer::default();
    let (mut rows, mut bytes, mut since) = (0, 0, Instant::now());
    while let Some(batch) = batches.next().await {
        let (first, last, tickers, events) = batch?;
        slicer.keep(&tickers);
        rows += events.len();
        let slices = slicer.cut(first, last, events, now_ms());
        if first >= begin {
            bytes += store(&producer, &args.topic, &slices).await?;
        }
        let spent = since.elapsed().as_secs_f64();
        if spent >= 60.0 {
            let end = period_upper_bound_ms(last, PERIOD_MS);
            log::info!(
                "stored up to {} behind={}s rows/s={:.0} kafka_mb={:.1}",
                rfc3339(end, 0),
                (now_ms() - end) / 1000,
                rows as f64 / spent,
                bytes as f64 / 1e6
            );
            (rows, bytes, since) = (0, 0, Instant::now());
        }
    }
    log::info!("done");
    Ok(())
}

pub fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.concurrency > 0, "--concurrency must be positive");
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(3)
        .enable_all()
        .build()?
        .block_on(run(args))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_hours_use_short_windows() {
        let at = |s: &str| catch_up(DateTime::parse_from_rfc3339(s).unwrap().timestamp_millis());
        assert_eq!(at("2026-12-18T14:24:59Z"), 20);
        assert_eq!(at("2026-12-18T14:25:00Z"), 2);
        assert_eq!(at("2026-12-18T21:04:59Z"), 2);
        assert_eq!(at("2026-12-18T21:05:00Z"), 20);
        assert_eq!(at("2026-07-01T13:30:00Z"), 2);
    }
}
