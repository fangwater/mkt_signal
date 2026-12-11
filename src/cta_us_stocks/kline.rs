use super::{
    analytics::MINUTE_US,
    feed::{Feed, Start},
    storage::{connect, sql_error},
};
use anyhow::{ensure, Context, Result};
use rdkafka::ClientConfig;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::runtime::Handle;
use tokio_postgres::Client;

const BATCH_SIZE: usize = 128;
const QUERY_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Deserialize)]
struct MinuteTradeBar {
    contract_id: String,
    bar_start_us: i64,
    bar_end_us: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

impl MinuteTradeBar {
    fn decode(data: &[u8], contract: &str) -> Result<Self> {
        let bar: Self = serde_json::from_slice(data).context("decode JSON minute trade bar")?;
        ensure!(
            bar.contract_id == contract,
            "minute bar contract differs from its topic"
        );
        ensure!(
            bar.bar_start_us > 0
                && bar.bar_end_us % MINUTE_US == 0
                && bar.bar_end_us.checked_sub(bar.bar_start_us) == Some(MINUTE_US)
                && [bar.open, bar.high, bar.low, bar.close, bar.volume]
                    .iter()
                    .all(|value| value.is_finite())
                && bar.low > 0.0
                && bar.low <= bar.open.min(bar.close)
                && bar.high >= bar.open.max(bar.close)
                && bar.volume >= 0.0,
            "invalid minute trade bar"
        );
        Ok(bar)
    }
}

async fn offsets(client: &Client, partition: i32) -> Result<BTreeMap<String, i64>> {
    let rows = client
        .query(
            "SELECT topic, next_offset FROM us_stocks_kline_offsets WHERE partition = $1",
            &[&partition],
        )
        .await
        .map_err(|error| sql_error("load minute Kline Kafka offsets", &error))?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

async fn persist_batch(
    client: &mut Client,
    partition: i32,
    bars: &[MinuteTradeBar],
    offsets: &BTreeMap<String, i64>,
) -> Result<()> {
    async {
        let transaction = client.transaction().await?;
        let bar_statement = transaction
            .prepare(
                "INSERT INTO us_stocks_minute_klines
             (instrument, bar_end_us, open_price, high_price, low_price, close_price, volume_ib)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (instrument, bar_end_us) DO UPDATE SET
               open_price = EXCLUDED.open_price, high_price = EXCLUDED.high_price,
               low_price = EXCLUDED.low_price, close_price = EXCLUDED.close_price,
               volume_ib = EXCLUDED.volume_ib",
            )
            .await?;
        let offset_statement = transaction
            .prepare(
                "INSERT INTO us_stocks_kline_offsets (topic, partition, next_offset)
             VALUES ($1, $2, $3) ON CONFLICT (topic, partition) DO UPDATE SET
             next_offset = EXCLUDED.next_offset",
            )
            .await?;
        for bar in bars {
            transaction
                .execute(
                    &bar_statement,
                    &[
                        &bar.contract_id,
                        &bar.bar_end_us,
                        &bar.open,
                        &bar.high,
                        &bar.low,
                        &bar.close,
                        &bar.volume,
                    ],
                )
                .await?;
        }
        for (topic, next) in offsets {
            transaction
                .execute(&offset_statement, &[topic, &partition, next])
                .await?;
        }
        transaction.commit().await
    }
    .await
    .map_err(|error| sql_error("store minute Klines and Kafka offsets", &error))
}

fn consume(
    kafka: &ClientConfig,
    topics: &BTreeMap<String, String>,
    partition: i32,
    dsn: &str,
    runtime: &Handle,
    stop: &AtomicBool,
) -> Result<()> {
    let (mut client, saved) = runtime.block_on(async {
        let client = connect(dsn).await?;
        let saved = tokio::time::timeout(QUERY_TIMEOUT, offsets(&client, partition))
            .await
            .context("read minute Kline offsets timed out")??;
        Ok::<_, anyhow::Error>((client, saved))
    })?;
    let mut feed = Feed::open(kafka)?;
    for topic in topics.keys() {
        if stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        feed.add(topic, partition, Start::History(saved.get(topic).copied()))?;
    }

    let mut bars = Vec::with_capacity(BATCH_SIZE);
    let mut next_offsets = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        for _ in 0..BATCH_SIZE {
            let Some(record) = feed.poll()? else { break };
            let topic = record.topic()?;
            let instrument = topics.get(topic).context("unexpected minute Kline topic")?;
            let next = record
                .offset()
                .checked_add(1)
                .context("invalid Kafka offset")?;
            match record
                .payload()
                .and_then(|bytes| MinuteTradeBar::decode(bytes, instrument))
            {
                Ok(bar) => bars.push(bar),
                Err(error) => log::warn!(
                    "skip invalid minute Kline at {topic}/{}: {error}",
                    record.offset()
                ),
            }
            next_offsets.insert(topic.to_owned(), next);
        }
        if next_offsets.is_empty() {
            continue;
        }
        runtime.block_on(async {
            tokio::time::timeout(
                QUERY_TIMEOUT,
                persist_batch(&mut client, partition, &bars, &next_offsets),
            )
            .await
            .context("commit minute Klines timed out")?
        })?;
        bars.clear();
        next_offsets.clear();
    }
    Ok(())
}

pub(super) fn run(
    kafka: &ClientConfig,
    topics: BTreeMap<String, String>,
    partition: i32,
    dsn: &str,
    runtime: &Handle,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::Relaxed) {
        if let Err(error) = consume(kafka, &topics, partition, dsn, runtime, stop) {
            log::warn!("minute Kline ingestion disconnected: {error:#}");
            std::thread::sleep(Duration::from_secs(2));
        }
    }
}
