//! The live process: Redis Pub/Sub in, ten-level books out.

use super::config::Config;
use super::depth::{Builder, Depth};
use super::mdl::{self, Day, TOPICS};
use crate::emt::process;
use anyhow::{bail, ensure, Context, Result};
use iceoryx2::prelude::*;
use serde_json::{json, Value};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddrV4, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// A slower subscriber loses the oldest books.
pub const SUBSCRIBER_BUFFER: usize = 65_536;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const READ_TIMEOUT: Duration = Duration::from_millis(50);
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(5);
const REPORT_INTERVAL: Duration = Duration::from_secs(10);
const READ_SIZE: usize = 1 << 20;
const MAX_FRAME: usize = 1 << 20;

// Plain integers and byte arrays, without pointers.
unsafe impl ZeroCopySend for Depth {}

/// One reply of the feeder.
#[derive(Debug, PartialEq, Eq)]
enum Reply<'a> {
    Message { topic: &'a [u8], row: &'a [u8] },
    Subscribed,
    Pong,
}
/// A line without its CRLF and the rest, `None` until it is complete.
fn line(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let end = input.iter().position(|&b| b == b'\n')?;
    let line = &input[..end];
    Some((line.strip_suffix(b"\r").unwrap_or(line), &input[end + 1..]))
}
fn bulk(input: &[u8]) -> Result<Option<(&[u8], &[u8])>> {
    let Some((header, rest)) = line(input) else {
        ensure!(input.len() < 32, "invalid Redis length");
        return Ok(None);
    };
    let length = header
        .strip_prefix(b"$")
        .context("expected a Redis string")?;
    let length: usize = std::str::from_utf8(length)?.parse()?;
    ensure!(length <= MAX_FRAME, "Redis message too long");
    if rest.len() < length + 2 {
        return Ok(None);
    }
    ensure!(&rest[length..length + 2] == b"\r\n", "invalid Redis string");
    Ok(Some((&rest[..length], &rest[length + 2..])))
}
/// The first reply and the rest of the input, `None` until it is complete.
fn reply(input: &[u8]) -> Result<Option<(Reply<'_>, &[u8])>> {
    let Some((header, rest)) = line(input) else {
        ensure!(input.len() < 512, "invalid Redis reply");
        return Ok(None);
    };
    match header {
        b"+PONG" => return Ok(Some((Reply::Pong, rest))),
        b"*3" => {}
        _ => bail!("unexpected Redis reply {}", header.escape_ascii()),
    }
    let Some((kind, rest)) = bulk(rest)? else {
        return Ok(None);
    };
    let Some((topic, rest)) = bulk(rest)? else {
        return Ok(None);
    };
    if kind == b"subscribe" {
        return Ok(line(rest).map(|(_, rest)| (Reply::Subscribed, rest)));
    }
    ensure!(kind == b"message", "unexpected Redis message kind");
    Ok(bulk(rest)?.map(|(row, rest)| (Reply::Message { topic, row }, rest)))
}

struct Connection {
    socket: TcpStream,
    /// Received bytes; `start..end` are not handled yet.
    buffer: Vec<u8>,
    start: usize,
    end: usize,
    subscribed: usize,
    pinged: Instant,
    heard: Instant,
}
impl Connection {
    fn open(endpoint: SocketAddrV4) -> Result<Self> {
        let mut socket = TcpStream::connect_timeout(&endpoint.into(), CONNECT_TIMEOUT)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(READ_TIMEOUT))?;
        socket.set_write_timeout(Some(CONNECT_TIMEOUT))?;
        for topic in TOPICS {
            let length = topic.len();
            write!(socket, "*2\r\n$9\r\nSUBSCRIBE\r\n${length}\r\n{topic}\r\n")?;
        }
        let now = Instant::now();
        Ok(Self {
            socket,
            buffer: vec![0; 2 * (READ_SIZE + MAX_FRAME)],
            start: 0,
            end: 0,
            subscribed: 0,
            pinged: now,
            heard: now,
        })
    }
    /// Reads once and passes every complete message to `on_row`.
    fn poll(&mut self, mut on_row: impl FnMut(&str, &[u8])) -> Result<()> {
        if self.buffer.len() - self.end < READ_SIZE {
            self.buffer.copy_within(self.start..self.end, 0);
            (self.start, self.end) = (0, self.end - self.start);
        }
        let now = Instant::now();
        if now - self.pinged >= PING_INTERVAL {
            self.pinged = now;
            self.socket.write_all(b"*1\r\n$4\r\nPING\r\n")?;
        }
        match self.socket.read(&mut self.buffer[self.end..]) {
            Ok(0) => bail!("feeder closed the connection"),
            Ok(length) => self.end += length,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                ensure!(
                    now - self.heard < 2 * PING_INTERVAL,
                    "feeder does not answer"
                );
                return Ok(());
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        self.heard = now;
        let mut rest = &self.buffer[self.start..self.end];
        while let Some((reply, next)) = reply(rest)? {
            rest = next;
            match reply {
                Reply::Message { topic, row } => {
                    let topic = TOPICS.iter().find(|known| known.as_bytes() == topic);
                    let row = row.trim_ascii_end();
                    on_row(topic.context("message of another topic")?, row);
                }
                Reply::Subscribed => self.subscribed += 1,
                Reply::Pong => ensure!(
                    self.subscribed == TOPICS.len(),
                    "feeder did not confirm the subscriptions"
                ),
            }
        }
        self.start = self.end - rest.len();
        Ok(())
    }
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_micros() as i64)
}
/// The current day in Beijing.
fn today() -> Result<Day> {
    let now = chrono::DateTime::from_timestamp_micros(now_us() + 8 * 3_600 * 1_000_000);
    Day::new(now.context("invalid system time")?.date_naive())
}

/// Publishes books on `config.service` until `duration` elapses or `stop` is
/// set. Channel numbers restart every day: run one process per trading day,
/// started before 9:15. Reports go to `output`.
pub fn run(
    config: &Config,
    duration: Option<Duration>,
    stop: &AtomicBool,
    mut output: impl FnMut(Value),
) -> Result<()> {
    let day = today()?;
    let mut builder = Builder::new(&config.tracked()?);
    let node = NodeBuilder::new()
        .name(&NodeName::new("tonglian_l2")?)
        .create::<ipc::Service>()?;
    let service = node
        .service_builder(&ServiceName::new(&config.service)?)
        .publish_subscribe::<Depth>()
        .max_publishers(1)
        .subscriber_max_buffer_size(SUBSCRIBER_BUFFER)
        .open_or_create()?;
    let publisher = service.publisher_builder().create()?;
    if let Some(cpu) = config.cpu {
        process::pin(cpu)?;
    }

    let (mut rows, mut invalid, mut books, mut connects) = (0u64, 0u64, 0u64, 0u64);
    let mut failed = None;
    let mut connection: Option<Connection> = None;
    let started = Instant::now();
    let mut reported = started;
    let mut retry = started;
    while !stop.load(Ordering::Relaxed) && duration.is_none_or(|limit| started.elapsed() < limit) {
        let mut publish = |depth: &Depth| {
            let sent = publisher
                .loan_uninit()
                .map_err(anyhow::Error::from)
                .and_then(|sample| Ok(sample.write_payload(*depth).send()?));
            match sent {
                Ok(_) => books += 1,
                Err(error) => failed = Some(error),
            }
        };
        if let Some(open) = connection.as_mut() {
            let now = now_us();
            let polled = open.poll(|topic, row| {
                rows += 1;
                match mdl::parse(topic, row, day) {
                    Ok(tick) => builder.push(tick, now, &mut publish),
                    Err(error) => {
                        invalid += 1;
                        if invalid.is_power_of_two() {
                            eprintln!("tonglian-l2: {error:#}: {}", row.escape_ascii());
                        }
                    }
                }
            });
            if let Err(error) = polled {
                eprintln!("tonglian-l2: disconnected: {error:#}");
                connection = None;
                retry = Instant::now() + RECONNECT_DELAY;
            }
        } else if Instant::now() < retry {
            std::thread::sleep(READ_TIMEOUT);
        } else {
            match Connection::open(config.endpoint) {
                Ok(open) => {
                    connects += 1;
                    connection = Some(open);
                }
                Err(error) => {
                    eprintln!("tonglian-l2: connect: {error:#}");
                    retry = Instant::now() + RECONNECT_DELAY;
                }
            }
        }
        builder.expire(now_us(), &mut publish);
        if let Some(error) = failed.take() {
            return Err(error.context("publish a book"));
        }
        if reported.elapsed() >= REPORT_INTERVAL {
            reported = Instant::now();
            output(report(&builder, rows, invalid, books, connects));
        }
    }
    output(report(&builder, rows, invalid, books, connects));
    Ok(())
}
fn report(builder: &Builder, rows: u64, invalid: u64, books: u64, connects: u64) -> Value {
    let channels: Vec<_> = builder
        .merge()
        .status()
        .map(|(market, channel, next, missing)| {
            json!({"market": format!("{market:?}").to_uppercase(), "channel": channel,
                   "next": next, "missing": missing})
        })
        .collect();
    json!({"type": "tonglian_l2_stats", "rows": rows, "invalid": invalid, "books": books,
           "connects": connects, "channels": channels})
}

#[cfg(test)]
mod tests {
    use super::*;

    const INPUT: &[u8] = b"*3\r\n$9\r\nsubscribe\r\n$10\r\nmdl.4.24.*\r\n:1\r\n\
        *3\r\n$7\r\nmessage\r\n$10\r\nmdl.4.24.*\r\n$5\r\n1,2,\n\r\n+PONG\r\n";

    #[test]
    fn replies_survive_any_split() {
        let (first, rest) = reply(INPUT).unwrap().unwrap();
        assert_eq!(first, Reply::Subscribed);
        let (second, rest) = reply(rest).unwrap().unwrap();
        let want = Reply::Message {
            topic: b"mdl.4.24.*",
            row: b"1,2,\n",
        };
        assert_eq!(second, want);
        assert_eq!(reply(rest).unwrap(), Some((Reply::Pong, &b""[..])));

        // Cut anywhere, only complete replies come out.
        let ends = [40, INPUT.len() - 7, INPUT.len()];
        for cut in 0..INPUT.len() {
            let (mut rest, mut count) = (&INPUT[..cut], 0);
            while let Some((_, next)) = reply(rest).unwrap() {
                (rest, count) = (next, count + 1);
            }
            assert_eq!(count, ends.iter().filter(|&&end| end <= cut).count());
        }
    }
    #[test]
    fn foreign_replies_are_errors() {
        for input in [&b"-ERR no\r\n"[..], b"*3\r\n$x\r\n", b"*3\r\n:1\r\n"] {
            assert!(reply(input).is_err());
        }
    }
}
