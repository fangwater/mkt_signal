use anyhow::{bail, ensure, Context, Result};
use prost::Message;
use rdkafka::{
    bindings as sys,
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
};
use std::{
    collections::BTreeMap,
    ffi::{CStr, CString},
    fs,
    path::Path,
    ptr::{self, NonNull},
    slice,
    time::Duration,
};

#[derive(Message)]
pub(super) struct Snapshot {
    #[prost(string, tag = "1")]
    pub contract_id: String,
    #[prost(uint64, tag = "3")]
    pub sequence: u64,
    #[prost(message, optional, tag = "4")]
    pub timestamp_received: Option<ReceiveTime>,
    #[prost(oneof = "Payload", tags = "5, 6, 7, 8, 13")]
    pub payload: Option<Payload>,
    #[prost(string, tag = "9")]
    pub capture_id: String,
}

#[derive(prost::Oneof)]
pub(super) enum Payload {
    #[prost(message, tag = "5")]
    Book(Book),
    #[prost(message, tag = "6")]
    Reset(Marker),
    #[prost(message, tag = "7")]
    Warning(Marker),
    #[prost(message, tag = "8")]
    Gap(Marker),
    #[prost(message, tag = "13")]
    Heartbeat(Marker),
}

#[derive(Message)]
pub(super) struct Marker {}

#[derive(Message)]
pub(super) struct ReceiveTime {
    #[prost(int64, tag = "1")]
    pub seconds: i64,
    #[prost(int32, tag = "2")]
    pub nanos: i32,
}

impl ReceiveTime {
    pub fn unix_ns(&self) -> Option<i64> {
        if !(0..1_000_000_000).contains(&self.nanos) || self.seconds <= 0 {
            return None;
        }
        self.seconds
            .checked_mul(1_000_000_000)?
            .checked_add(i64::from(self.nanos))
    }
}

#[derive(Message)]
pub(super) struct Book {
    #[prost(message, repeated, tag = "1")]
    pub bids: Vec<Level>,
    #[prost(message, repeated, tag = "2")]
    pub asks: Vec<Level>,
}

// Venue is intentionally skipped. The factors aggregate the sizes at each price.
#[derive(Message)]
pub(super) struct Level {
    #[prost(double, tag = "1")]
    pub price: f64,
    #[prost(double, tag = "2")]
    pub size: f64,
}

pub(super) fn client_config(path: &Path) -> Result<ClientConfig> {
    let raw = fs::read_to_string(path).context("read private Kafka configuration")?;
    let mut fields = BTreeMap::new();
    for (index, line) in raw.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .with_context(|| format!("invalid Kafka configuration line {}", index + 1))?;
        ensure!(
            fields.insert(key.trim(), value.trim()).is_none(),
            "duplicate Kafka setting on line {}",
            index + 1
        );
    }

    let required = |key: &str| {
        fields
            .get(key)
            .filter(|value| !value.is_empty())
            .copied()
            .with_context(|| format!("missing Kafka setting {key}"))
    };
    ensure!(
        required("security.protocol")?.eq_ignore_ascii_case("sasl_ssl")
            && required("sasl.mechanisms")?.eq_ignore_ascii_case("SCRAM-SHA-512"),
        "L2 Kafka requires SASL_SSL with SCRAM-SHA-512"
    );
    let ca = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(required("ssl.ca.location")?);
    ensure!(ca.is_file(), "Kafka CA certificate is missing");
    let mut cfg = ClientConfig::new();
    for key in ["bootstrap.servers", "sasl.username", "sasl.password"] {
        cfg.set(key, required(key)?);
    }
    cfg.set("client.id", "cta-us-stocks-l2")
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "SCRAM-SHA-512")
        .set("ssl.ca.location", ca.to_str().context("invalid CA path")?)
        .set("ssl.endpoint.identification.algorithm", "https")
        .set("enable.ssl.certificate.verification", "true")
        .set("allow.auto.create.topics", "false")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("enable.partition.eof", "false")
        .set("auto.offset.reset", "error")
        .set("queued.max.messages.kbytes", "1024")
        .set("queued.min.messages", "1000")
        .set("fetch.wait.max.ms", "50")
        .set("socket.timeout.ms", "10000")
        .set(
            "fetch.message.max.bytes",
            fields
                .get("fetch.message.max.bytes")
                .copied()
                .unwrap_or("131072"),
        );
    Ok(cfg)
}

struct Partition {
    topic: NonNull<sys::rd_kafka_topic_t>,
    partition: i32,
}

impl Drop for Partition {
    fn drop(&mut self) {
        unsafe {
            sys::rd_kafka_consume_stop(self.topic.as_ptr(), self.partition);
            sys::rd_kafka_topic_destroy(self.topic.as_ptr());
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Start {
    Live,
    History(Option<i64>),
}

pub(super) struct Feed {
    partitions: Vec<Partition>,
    queue: NonNull<sys::rd_kafka_queue_t>,
    // Owns the native client for as long as the topic handle is in use.
    client: BaseConsumer,
}

impl Feed {
    pub fn open(config: &ClientConfig) -> Result<Self> {
        // The exchange grants topic reads without a consumer-group ACL. Use the
        // same direct partition consumption API as kcat -C and leave group.id unset.
        let client: BaseConsumer = config
            .create()
            .map_err(|_| anyhow::anyhow!("initialize TLS Kafka client"))?;
        let queue = NonNull::new(unsafe { sys::rd_kafka_queue_new(client.client().native_ptr()) })
            .context("create direct Kafka fetch queue")?;
        Ok(Self {
            partitions: Vec::new(),
            queue,
            client,
        })
    }

    pub fn add(&mut self, topic: &str, partition: i32, start: Start) -> Result<i64> {
        let (low, high) = self
            .client
            .fetch_watermarks(topic, partition, Duration::from_secs(5))
            .with_context(|| format!("get Kafka watermarks for {topic}/{partition}"))?;
        ensure!(low >= 0 && high >= low, "invalid Kafka watermarks");
        let offset = match start {
            Start::Live => high,
            Start::History(saved) => {
                let saved = saved.unwrap_or(low);
                ensure!(
                    saved <= high,
                    "Kafka cursor for {topic}/{partition} exceeds high watermark"
                );
                if saved < low {
                    log::warn!("Kafka history expired for {topic}/{partition}: {saved}..{low}");
                }
                saved.max(low)
            }
        };
        let topic_name = CString::new(topic).context("invalid Kafka topic")?;
        let handle = NonNull::new(unsafe {
            sys::rd_kafka_topic_new(
                self.client.client().native_ptr(),
                topic_name.as_ptr(),
                ptr::null_mut(),
            )
        })
        .context("open Kafka topic")?;
        if unsafe {
            sys::rd_kafka_consume_start_queue(
                handle.as_ptr(),
                partition,
                offset,
                self.queue.as_ptr(),
            )
        } != 0
        {
            let error = unsafe { sys::rd_kafka_last_error() };
            unsafe { sys::rd_kafka_topic_destroy(handle.as_ptr()) };
            bail!("start direct Kafka fetch for {topic}/{partition}: {error:?}");
        }
        self.partitions.push(Partition {
            topic: handle,
            partition,
        });
        log::info!("Kafka {topic}/{partition} offset={offset} retained={low}..{high}");
        Ok(offset)
    }

    pub fn poll(&self) -> Result<Option<Record>> {
        let Some(message) =
            NonNull::new(unsafe { sys::rd_kafka_consume_queue(self.queue.as_ptr(), 50) })
        else {
            let error = unsafe { sys::rd_kafka_last_error() };
            if error == sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__TIMED_OUT {
                return Ok(None);
            }
            bail!("poll direct Kafka queue: {error:?}");
        };
        let record = Record(message);
        let error = record.raw().err;
        if error == sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__PARTITION_EOF {
            return Ok(None);
        }
        ensure!(
            error == sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR,
            "Kafka fetch: {error:?}"
        );
        Ok(Some(record))
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.partitions.clear();
        unsafe { sys::rd_kafka_queue_destroy(self.queue.as_ptr()) };
    }
}

pub(super) struct Record(NonNull<sys::rd_kafka_message_t>);

impl Record {
    fn raw(&self) -> &sys::rd_kafka_message_t {
        unsafe { self.0.as_ref() }
    }

    pub fn offset(&self) -> i64 {
        self.raw().offset
    }

    pub fn topic(&self) -> Result<&str> {
        let handle = NonNull::new(self.raw().rkt).context("Kafka record has no topic")?;
        Ok(unsafe { CStr::from_ptr(sys::rd_kafka_topic_name(handle.as_ptr())) }.to_str()?)
    }

    pub fn payload(&self) -> Result<&[u8]> {
        let msg = self.raw();
        ensure!(!msg.payload.is_null() && msg.len > 0, "empty Kafka payload");
        Ok(unsafe { slice::from_raw_parts(msg.payload.cast::<u8>(), msg.len) })
    }
}

impl Drop for Record {
    fn drop(&mut self) {
        unsafe { sys::rd_kafka_message_destroy(self.0.as_ptr()) };
    }
}
