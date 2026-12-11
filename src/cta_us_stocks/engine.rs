use super::{
    feed::{Book, Level, Payload, Snapshot},
    Config, NS_PER_MS,
};
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, collections::BTreeMap};

#[derive(Clone, Copy, Debug, Serialize)]
struct BookFactors {
    spread_bps: f64,
    depth_imbalance: f64,
    microprice_bps: f64,
}

/// Sum sizes at the best price and across the first N distinct prices.
/// A single price can contain multiple venue levels.
fn depth(levels: &mut Vec<Level>, bids: bool, depth_levels: usize) -> Option<(f64, f64, f64)> {
    levels.retain(|level| {
        level.price.is_finite() && level.price > 0.0 && level.size.is_finite() && level.size > 0.0
    });
    levels.sort_unstable_by(|a, b| {
        if bids {
            b.price.total_cmp(&a.price)
        } else {
            a.price.total_cmp(&b.price)
        }
    });
    let best_price = levels.first()?.price;
    let mut best_size = 0.0;
    let mut total_size = 0.0;
    let mut previous_price = 0.0;
    let mut prices = 0;
    for level in levels {
        if level.price != previous_price {
            prices += 1;
            previous_price = level.price;
            if prices > depth_levels {
                break;
            }
        }
        total_size += level.size;
        if prices == 1 {
            best_size += level.size;
        }
    }
    (best_size.is_finite() && total_size.is_finite()).then_some((best_price, best_size, total_size))
}

impl BookFactors {
    fn from_book(mut book: Book, levels: usize) -> Option<Self> {
        let (bid, bid_size, bid_depth) = depth(&mut book.bids, true, levels)?;
        let (ask, ask_size, ask_depth) = depth(&mut book.asks, false, levels)?;
        let depth_sum = bid_depth + ask_depth;
        let best_sum = bid_size + ask_size;
        if bid >= ask || !depth_sum.is_finite() || !best_sum.is_finite() {
            return None;
        }
        let mid = bid + (ask - bid) / 2.0;
        let spread_bps = (ask - bid) / mid * 10_000.0;
        Some(Self {
            spread_bps,
            depth_imbalance: (bid_depth - ask_depth) / depth_sum,
            microprice_bps: (bid_size - ask_size) / best_sum * spread_bps / 2.0,
        })
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct FactorBar {
    pub end_us: i64,
    pub valid_fraction: f64,
    pub spread_bps: Option<f64>,
    pub depth_imbalance: Option<f64>,
    pub microprice_bps: Option<f64>,
    pub ready: bool,
}

#[derive(Default)]
struct WeightedBar {
    covered_ns: i64,
    covered_until_ns: i64,
    spread: f64,
    imbalance: f64,
    microprice: f64,
}

impl WeightedBar {
    fn extend(&mut self, from: i64, until: i64, book: BookFactors) {
        let ns = until - from;
        self.covered_ns += ns;
        self.covered_until_ns = until;
        self.spread += ns as f64 * book.spread_bps;
        self.imbalance += ns as f64 * book.depth_imbalance;
        self.microprice += ns as f64 * book.microprice_bps;
    }

    fn finish(self, end_ns: i64, bar_ns: i64, min_coverage: f64) -> FactorBar {
        let duration = self.covered_ns as f64;
        let valid_fraction = duration / bar_ns as f64;
        FactorBar {
            end_us: end_ns / 1_000,
            valid_fraction,
            spread_bps: (duration > 0.0).then(|| self.spread / duration),
            depth_imbalance: (duration > 0.0).then(|| self.imbalance / duration),
            microprice_bps: (duration > 0.0).then(|| self.microprice / duration),
            ready: valid_fraction >= min_coverage && self.covered_until_ns == end_ns,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub(super) struct Position {
    pub target_shares: i64,
    pub decision_us: i64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub(super) struct Targets {
    pub strategy_name: String,
    pub interval: crate::cta_factor_calc::config::Interval,
    pub position_unit: String,
    pub positions: BTreeMap<String, Position>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) struct PositionSnapshot {
    pub strategy_name: String,
    pub bar_end_us: i64,
    pub published_us: i64,
    pub ready: bool,
    pub rows: Vec<PositionRow>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) struct PositionRow {
    pub instrument: String,
    pub target_shares: Option<i64>,
    pub decision_us: Option<i64>,
    pub ready: bool,
}

impl PositionSnapshot {
    pub fn new(
        positions: &Targets,
        ready: &BTreeMap<String, bool>,
        bar_end_us: i64,
        published_us: i64,
    ) -> Self {
        Self {
            strategy_name: positions.strategy_name.clone(),
            bar_end_us,
            published_us,
            ready: ready.values().all(|ready| *ready),
            rows: ready
                .iter()
                .map(|(id, ready)| {
                    let position = positions.positions.get(id);
                    PositionRow {
                        instrument: id.clone(),
                        target_shares: position.map(|row| row.target_shares),
                        decision_us: position.map(|row| row.decision_us),
                        ready: *ready,
                    }
                })
                .collect(),
        }
    }
}

impl Targets {
    pub fn empty(cfg: &Config) -> Self {
        Self {
            strategy_name: cfg.name.clone(),
            interval: cfg.interval,
            position_unit: "share".into(),
            positions: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct InstrumentStatus {
    pub timestamp_received_us: Option<i64>,
    pub kafka_offset: Option<i64>,
    pub fresh: bool,
    pub latest_factors: Option<FactorBar>,
}

#[derive(Default)]
struct Instrument {
    cursor_ns: i64,
    latest_ns: Option<i64>,
    offset: Option<i64>,
    capture_id: String,
    sequence: u64,
    book: Option<BookFactors>,
    bars: BTreeMap<i64, WeightedBar>,
    latest_bar: Option<FactorBar>,
}

impl Instrument {
    fn invalidate(&mut self) {
        self.book = None;
        self.latest_ns = None;
        self.bars.clear();
    }

    fn fresh_at(&self, now_ns: i64, stale_ns: i64) -> bool {
        self.book.is_some() && self.latest_ns.is_some_and(|ns| now_ns - ns <= stale_ns)
    }

    fn advance(&mut self, until_ns: i64, bar_ns: i64, stale_ns: i64) {
        if until_ns <= self.cursor_ns {
            return;
        }
        if let (Some(book), Some(stamp)) = (self.book, self.latest_ns) {
            let end = until_ns.min(stamp + stale_ns);
            let mut start = self.cursor_ns;
            while start < end {
                let bar_end = (start.div_euclid(bar_ns) + 1) * bar_ns;
                let next = end.min(bar_end);
                self.bars
                    .entry(bar_end)
                    .or_default()
                    .extend(start, next, book);
                start = next;
            }
        }
        self.cursor_ns = until_ns;
    }
}

pub(super) struct Engine {
    instruments: BTreeMap<String, Instrument>,
    bar_ns: i64,
    stale_ns: i64,
    close_delay_ns: i64,
    last_closed_ns: i64,
    pub targets: Targets,
}

impl Engine {
    pub fn last_closed_us(&self) -> i64 {
        self.last_closed_ns / 1_000
    }

    pub fn new(cfg: &Config, now_ns: i64, targets: Targets) -> Self {
        let bar_ns = cfg.interval.millis() * NS_PER_MS;
        Self {
            instruments: cfg
                .instruments
                .keys()
                .map(|id| (id.clone(), Instrument::default()))
                .collect(),
            bar_ns,
            stale_ns: cfg.max_quote_age_ms * NS_PER_MS,
            close_delay_ns: cfg.close_delay_ms * NS_PER_MS,
            last_closed_ns: now_ns.div_euclid(bar_ns) * bar_ns,
            targets,
        }
    }

    pub fn observe(&mut self, snapshot: Snapshot, offset: i64, receive_ns: i64, cfg: &Config) {
        let Some(state) = self.instruments.get_mut(&snapshot.contract_id) else {
            return;
        };
        if state.offset.is_some_and(|last| offset <= last) {
            return;
        }
        state.offset = Some(offset);
        if snapshot.capture_id != state.capture_id
            || state.sequence.checked_add(1) != Some(snapshot.sequence)
        {
            state.invalidate();
            state.capture_id = snapshot.capture_id;
        }
        state.sequence = snapshot.sequence;
        let book = match snapshot.payload {
            Some(Payload::Book(book)) => BookFactors::from_book(book, cfg.depth_levels),
            Some(Payload::Heartbeat(_)) => state.book,
            Some(Payload::Reset(_) | Payload::Gap(_)) | None => {
                state.invalidate();
                return;
            }
            Some(Payload::Warning(_)) => return,
        };
        let Some(stamp) = snapshot.timestamp_received.and_then(|time| time.unix_ns()) else {
            state.invalidate();
            return;
        };
        if stamp < state.cursor_ns
            || stamp < receive_ns - self.stale_ns
            || stamp > receive_ns + self.close_delay_ns
        {
            return;
        }
        state.advance(stamp, self.bar_ns, self.stale_ns);
        state.latest_ns = Some(stamp);
        state.book = book;
    }

    pub fn disconnect(&mut self) {
        for state in self.instruments.values_mut() {
            state.invalidate();
            state.offset = None;
            state.capture_id.clear();
            state.sequence = 0;
        }
    }

    /// None if no bar closed, otherwise whether the close updated the target ledger.
    pub fn close_due(&mut self, now_ns: i64, cfg: &Config) -> Option<bool> {
        let end = (now_ns - self.close_delay_ns).div_euclid(self.bar_ns) * self.bar_ns;
        if end <= self.last_closed_ns {
            return None;
        }
        self.last_closed_ns = end;
        let mut decided = false;
        for (id, state) in &mut self.instruments {
            state.advance(end, self.bar_ns, self.stale_ns);
            let bar = state.bars.remove(&end).unwrap_or_default().finish(
                end,
                self.bar_ns,
                cfg.min_coverage,
            );
            state.bars.retain(|boundary, _| *boundary > end);
            let existing = self.targets.positions.get(id);
            if bar.ready
                && state.fresh_at(now_ns, self.stale_ns)
                && bar
                    .spread_bps
                    .is_some_and(|spread| spread <= cfg.max_spread_bps)
                && existing.is_none_or(|position| position.decision_us < bar.end_us)
            {
                let held = existing.map_or(0, |position| position.target_shares);
                let limit = cfg.instruments[id];
                let imbalance = bar.depth_imbalance.unwrap_or_default();
                let target = target_shares(
                    imbalance,
                    held,
                    limit,
                    cfg.entry_imbalance,
                    cfg.exit_imbalance,
                );
                self.targets.positions.insert(
                    id.clone(),
                    Position {
                        target_shares: target,
                        decision_us: bar.end_us,
                    },
                );
                decided = true;
            }
            state.latest_bar = Some(bar);
        }
        Some(decided)
    }

    pub fn status(&self, now_ns: i64) -> BTreeMap<String, InstrumentStatus> {
        self.instruments
            .iter()
            .map(|(id, state)| {
                let fresh = state.fresh_at(now_ns, self.stale_ns);
                (
                    id.clone(),
                    InstrumentStatus {
                        timestamp_received_us: state.latest_ns.map(|ns| ns / 1_000),
                        kafka_offset: state.offset,
                        fresh,
                        latest_factors: state.latest_bar.clone(),
                    },
                )
            })
            .collect()
    }
}

fn target_shares(value: f64, held: i64, limit: i64, entry: f64, exit: f64) -> i64 {
    if value >= entry {
        limit
    } else if value <= -entry {
        -limit
    } else {
        match held.cmp(&0) {
            Ordering::Greater if value > exit => limit,
            Ordering::Less if value < -exit => -limit,
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests;
