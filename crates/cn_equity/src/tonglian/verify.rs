//! Rebuilds an archived day through the live code path and compares the books
//! with the exchange's own ten-level snapshots.

use super::book::Side10;
use super::depth::{Builder, Depth, CROSSED};
use super::mdl::{self, Day, Market, SSE_TICK, SZSE_EXECUTION, SZSE_ORDER};
use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader};
use std::path::Path;

/// A snapshot does not name the tick it was taken at. It matches when the
/// rebuilt book was equal at any moment this close to its time.
const WINDOW_US: i64 = 3_000_000;
/// The ticks of that moment are in once ticks this much later arrive. By
/// exchange time: at the open the tick streams lag by seconds.
const SETTLE_US: i64 = 5_000_000;
const EXAMPLES: usize = 3;

struct Rows {
    name: String,
    reader: BufReader<File>,
    line: Vec<u8>,
}
impl Rows {
    fn open(directory: &Path, name: &str) -> Result<(Self, Vec<String>)> {
        let path = directory.join(name);
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let mut rows = Self {
            name: name.to_owned(),
            reader: BufReader::with_capacity(8 << 20, file),
            line: Vec::new(),
        };
        ensure!(rows.advance()?, "{name} is empty");
        let header = std::str::from_utf8(rows.row())?;
        let columns = header.split(',').map(str::to_owned).collect();
        Ok((rows, columns))
    }
    fn advance(&mut self) -> Result<bool> {
        self.line.clear();
        self.reader
            .read_until(b'\n', &mut self.line)
            .with_context(|| format!("read {}", self.name))?;
        // The last line of a file that is still being written is cut off.
        Ok(self.line.ends_with(b"\n"))
    }
    fn row(&self) -> &[u8] {
        self.line.trim_ascii_end()
    }
}
struct Ticks {
    rows: Rows,
    topic: &'static str,
    local_column: usize,
    local_us: Option<i64>,
}
impl Ticks {
    fn open(directory: &Path, name: &str, topic: &'static str, day: Day) -> Result<Self> {
        let (rows, columns) = Rows::open(directory, name)?;
        let mut ticks = Self {
            rows,
            topic,
            local_column: column(&columns, "LocalTime")?,
            local_us: None,
        };
        ticks.advance(day)?;
        Ok(ticks)
    }
    fn advance(&mut self, day: Day) -> Result<()> {
        self.local_us = match self.rows.advance()? {
            true => {
                let mut fields = self.rows.row().split(|&b| b == b',');
                let local = fields.nth(self.local_column).context("row too short")?;
                Some(day.time(local)?)
            }
            false => None,
        };
        Ok(())
    }
}
fn column(columns: &[String], name: &str) -> Result<usize> {
    let position = columns.iter().position(|column| column == name);
    position.with_context(|| format!("column {name} missing"))
}

struct Snapshot {
    symbol: [u8; 6],
    phase: String,
    exchange_us: i64,
    trades: i64,
    volume: i64,
    bids: Side10,
    asks: Side10,
}
struct Snapshots {
    rows: Rows,
    symbol: usize,
    phase: usize,
    time: usize,
    trades: usize,
    volume: usize,
    /// Price, quantity and order count columns, bids then asks.
    levels: [[[usize; 3]; 10]; 2],
}
impl Snapshots {
    fn open(directory: &Path, market: Market) -> Result<Self> {
        let (name, phase, trades, volume) = match market {
            Market::Sse => ("mdl_4_4_0.csv", "InstruStatus", "TradNumber", "TradVolume"),
            Market::Szse => ("mdl_6_28_0.csv", "TradingPhaseCode", "TurnNum", "Volume"),
        };
        let (rows, columns) = Rows::open(directory, name)?;
        let mut levels = [[[0; 3]; 10]; 2];
        for (side, (word, letter)) in levels.iter_mut().zip([("Bid", "B"), ("Ask", "S")]) {
            for (level, place) in side.iter_mut().zip(1..) {
                *level = [
                    column(&columns, &format!("{word}Price{place}"))?,
                    column(&columns, &format!("{word}Volume{place}"))?,
                    column(&columns, &format!("NumOrders{letter}{place}"))?,
                ];
            }
        }
        Ok(Self {
            symbol: column(&columns, "SecurityID")?,
            phase: column(&columns, phase)?,
            time: column(&columns, "UpdateTime")?,
            trades: column(&columns, trades)?,
            volume: column(&columns, volume)?,
            rows,
            levels,
        })
    }
    fn next(&mut self, day: Day) -> Result<Option<Snapshot>> {
        if !self.rows.advance()? {
            return Ok(None);
        }
        let fields: Vec<_> = self.rows.row().split(|&b| b == b',').collect();
        let field = |column: usize| fields.get(column).copied().context("snapshot too short");
        let whole = |column: usize| -> Result<i64> {
            let field = field(column)?;
            Ok(if field.is_empty() {
                0
            } else {
                mdl::e4(field)? / 10_000
            })
        };
        let side = |columns: &[[usize; 3]; 10]| -> Result<Side10> {
            let mut out = Side10::default();
            for (level, &[price, quantity, orders]) in out.iter_mut().zip(columns) {
                if whole(quantity)? != 0 {
                    level.price_e4 = mdl::e4(field(price)?)?;
                    level.quantity = whole(quantity)?;
                    level.orders = whole(orders)?;
                }
            }
            Ok(out)
        };
        let phase = std::str::from_utf8(field(self.phase)?)?.trim();
        Ok(Some(Snapshot {
            symbol: mdl::symbol(field(self.symbol)?)?,
            phase: phase.to_owned(),
            exchange_us: day.time(field(self.time)?)?,
            trades: whole(self.trades)?,
            volume: whole(self.volume)?,
            bids: side(&self.levels[0])?,
            asks: side(&self.levels[1])?,
        }))
    }
}

fn digest(bids: &Side10, asks: &Side10) -> u64 {
    let mut hasher = DefaultHasher::new();
    for level in bids.iter().chain(asks) {
        (level.price_e4, level.quantity, level.orders).hash(&mut hasher);
    }
    hasher.finish()
}
struct State {
    since_us: i64,
    book: u64,
    trades: i64,
    volume: i64,
}
#[derive(Default)]
struct History {
    states: VecDeque<State>,
    last: Depth,
}
#[derive(Default)]
struct Tally {
    snapshots: u64,
    book: u64,
    book_and_volume: u64,
    examples: Vec<Value>,
}
/// Channels lag by different amounts, so each has a clock of its own.
#[derive(Default)]
struct Channel {
    last_us: i64,
    deferred: VecDeque<Snapshot>,
}
#[derive(Default)]
struct Check {
    histories: HashMap<[u8; 6], History>,
    /// By trading phase and the first two digits of the code.
    tallies: BTreeMap<(String, String), Tally>,
    crossed_books: u64,
    books: u64,
    /// Latest exchange time minus local time seen, to spot a clock mistake.
    max_lead_us: i64,
    last_us: i64,
    /// Time of the next snapshot in the file.
    next_snapshot_us: i64,
    channels: HashMap<u16, Channel>,
    /// Mismatches by minute of exchange time.
    minutes: BTreeMap<i64, u64>,
}
impl Check {
    fn book(&mut self, depth: &Depth) {
        self.books += 1;
        self.last_us = self.last_us.max(depth.exchange_ts_us);
        self.crossed_books += u64::from(depth.flags & CROSSED != 0);
        self.max_lead_us = self
            .max_lead_us
            .max(depth.exchange_ts_us - depth.recv_ts_us);
        let channel = self.channels.entry(depth.channel).or_default();
        channel.last_us = channel.last_us.max(depth.exchange_ts_us);
        let history = self.histories.entry(depth.symbol).or_default();
        history.states.push_back(State {
            since_us: depth.exchange_ts_us,
            book: digest(&depth.bids, &depth.asks),
            trades: depth.trades,
            volume: depth.volume,
        });
        history.last = *depth;
        // Time jumps over breaks: keep what waiting snapshots still need.
        let waiting = channel.deferred.front().map_or(i64::MAX, |s| s.exchange_us);
        let needed = depth.exchange_ts_us.min(waiting).min(self.next_snapshot_us);
        let old = needed - 4 * (WINDOW_US + SETTLE_US);
        while history.states.get(1).is_some_and(|s| s.since_us < old) {
            history.states.pop_front();
        }
    }
    /// Compares the snapshot once its channel has caught up.
    fn defer(&mut self, snapshot: Snapshot) {
        match self.histories.get(&snapshot.symbol) {
            Some(history) => {
                let channel = self.channels.entry(history.last.channel).or_default();
                channel.deferred.push_back(snapshot);
            }
            None => self.snapshot(&snapshot),
        }
    }
    fn settle(&mut self) {
        let mut due = Vec::new();
        for channel in self.channels.values_mut() {
            while let Some(snapshot) = channel
                .deferred
                .pop_front_if(|s| s.exchange_us <= channel.last_us - SETTLE_US)
            {
                due.push(snapshot);
            }
        }
        for snapshot in &due {
            self.snapshot(snapshot);
        }
    }
    fn snapshot(&mut self, snapshot: &Snapshot) {
        let class = String::from_utf8_lossy(&snapshot.symbol[..2]).into_owned();
        let tally = self
            .tallies
            .entry((snapshot.phase.clone(), class))
            .or_default();
        tally.snapshots += 1;
        let want = digest(&snapshot.bids, &snapshot.asks);
        let empty = digest(&Side10::default(), &Side10::default());
        let (mut book, mut volume) = (false, false);
        match self.histories.get(&snapshot.symbol) {
            None => (book, volume) = (want == empty, want == empty && snapshot.volume == 0),
            Some(history) => {
                let states = &history.states;
                for (i, state) in states.iter().enumerate() {
                    let until = states.get(i + 1).map_or(i64::MAX, |next| next.since_us);
                    if state.since_us <= snapshot.exchange_us + WINDOW_US
                        && until >= snapshot.exchange_us - WINDOW_US
                        && state.book == want
                    {
                        book = true;
                        volume |=
                            state.volume == snapshot.volume && state.trades == snapshot.trades;
                    }
                }
            }
        }
        tally.book += u64::from(book);
        tally.book_and_volume += u64::from(volume);
        if !book {
            let minute = snapshot.exchange_us / 60_000_000;
            *self.minutes.entry(minute).or_default() += 1;
        }
        if !book && tally.examples.len() < EXAMPLES {
            let last = self.histories.get(&snapshot.symbol).map(|h| h.last);
            let text = |side: &Side10| {
                let used = side.iter().filter(|level| level.quantity != 0);
                let text: Vec<_> = used
                    .map(|l| format!("{}x{}({})", l.price_e4, l.quantity, l.orders))
                    .collect();
                text.join(" ")
            };
            tally.examples.push(json!({
                "symbol": String::from_utf8_lossy(&snapshot.symbol),
                "time_us": snapshot.exchange_us, "volume": snapshot.volume,
                "bids": text(&snapshot.bids), "asks": text(&snapshot.asks),
                "rebuilt": last.map(|last| json!({
                    "time_us": last.exchange_ts_us, "volume": last.volume,
                    "bids": text(&last.bids), "asks": text(&last.asks)})),
            }));
        }
    }
}
/// Virtual prices of a call auction are not a book.
fn comparable(phase: &str) -> bool {
    !(phase.is_empty()
        || ["START", "OCALL", "CCALL", "SUSP"].contains(&phase)
        || ["S", "O", "C", "H", "V"]
            .iter()
            .any(|p| phase.len() == 2 && phase.starts_with(p)))
}

fn market(
    directory: &Path,
    market: Market,
    day: Day,
    securities: &[(Market, [u8; 6])],
) -> Result<Value> {
    let mut streams = match market {
        Market::Sse => vec![Ticks::open(directory, "mdl_4_24_0.csv", SSE_TICK, day)?],
        Market::Szse => vec![
            Ticks::open(directory, "mdl_6_33_0.csv", SZSE_ORDER, day)?,
            Ticks::open(directory, "mdl_6_36_0.csv", SZSE_EXECUTION, day)?,
        ],
    };
    let mut snapshots = Snapshots::open(directory, market)?;
    let mut pending = snapshots.next(day)?;
    let close = day.time(b"15:00:00.000")?;
    let mut builder = Builder::new(securities);
    let mut check = Check::default();
    let (mut ticks, mut invalid) = (0u64, 0u64);
    loop {
        // The rows in the order they arrived.
        let first = streams
            .iter_mut()
            .filter(|stream| stream.local_us.is_some())
            .min_by_key(|stream| stream.local_us);
        let now = first.as_ref().and_then(|stream| stream.local_us);
        while let Some(snapshot) = pending.take_if(|s| s.exchange_us + SETTLE_US <= check.last_us) {
            let wanted = securities.is_empty() || securities.contains(&(market, snapshot.symbol));
            if wanted && comparable(&snapshot.phase) {
                check.defer(snapshot);
            }
            pending = snapshots.next(day)?;
        }
        check.next_snapshot_us = pending.as_ref().map_or(i64::MAX, |s| s.exchange_us);
        let (Some(stream), Some(now)) = (first, now) else {
            break;
        };
        ticks += 1;
        let emit = &mut |depth: &Depth| check.book(depth);
        match mdl::parse(stream.topic, stream.rows.row(), day) {
            Ok(tick) => builder.push(tick, now, emit),
            Err(_) => invalid += 1,
        }
        if ticks % 256 == 0 {
            builder.expire(now, emit);
            check.settle();
        }
        stream.advance(day)?;
    }
    // After the last tick of a complete day the books stay as they are.
    if check.last_us >= close {
        check
            .channels
            .values_mut()
            .for_each(|c| c.last_us = i64::MAX);
        check.settle();
        while let Some(snapshot) = pending.take() {
            let wanted = securities.is_empty() || securities.contains(&(market, snapshot.symbol));
            if wanted && comparable(&snapshot.phase) {
                check.snapshot(&snapshot);
            }
            pending = snapshots.next(day)?;
        }
    }
    let groups: Vec<_> = check
        .tallies
        .into_iter()
        .map(|((phase, class), tally)| {
            json!({"phase": phase, "code": class, "snapshots": tally.snapshots,
                   "book": tally.book, "book_and_volume": tally.book_and_volume,
                   "examples": tally.examples})
        })
        .collect();
    let mut minutes: Vec<_> = check.minutes.into_iter().collect();
    minutes.sort_by_key(|&(_, count)| std::cmp::Reverse(count));
    let minutes: Vec<_> = minutes
        .into_iter()
        .take(10)
        .map(|(minute, count)| {
            let beijing = (minute + 8 * 60) % (24 * 60);
            json!([format!("{:02}:{:02}", beijing / 60, beijing % 60), count])
        })
        .collect();
    let missing: u64 = builder.merge().status().map(|(.., missing)| missing).sum();
    Ok(json!({
        "market": format!("{market:?}").to_uppercase(), "ticks": ticks, "invalid": invalid,
        "missing": missing, "books": check.books, "crossed_books": check.crossed_books,
        "max_exchange_lead_us": check.max_lead_us, "worst_minutes": minutes, "groups": groups,
    }))
}

/// `directory` is named after its day, `YYYYMMDD`. One report per market.
pub fn run(
    directory: &Path,
    securities: &[(Market, [u8; 6])],
    mut output: impl FnMut(Value),
) -> Result<()> {
    let name = directory.file_name().and_then(|name| name.to_str());
    let day = NaiveDate::parse_from_str(name.unwrap_or_default(), "%Y%m%d")
        .context("the directory must be named YYYYMMDD")?;
    let day = Day::new(day)?;
    let reports = std::thread::scope(|scope| {
        [Market::Sse, Market::Szse]
            .map(|side| scope.spawn(move || market(directory, side, day, securities)))
            .map(|thread| thread.join().expect("verify thread panicked"))
    });
    for report in reports {
        output(report?);
    }
    Ok(())
}
