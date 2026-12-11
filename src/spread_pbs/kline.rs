//! Closed OHLCV from the venue's deduplicated public trade stream.
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use anyhow::{ensure, Result};
use mkt_parsers::msg::mkt_msg::KlineMsg;
use runtime_common::time_util::get_timestamp_us;

use super::adapter::RawTradeFrame;
use super::paced_window::WindowFeed;
use super::publisher::{
    SpreadKlinePublisher, SpreadPbsPublishRoots, SpreadPbsPublisherPool, SpreadTradePublisher,
};
use order_common::TradingVenue;

const SECOND_US: i64 = 1_000_000;
const CLOSE_GRACE_US: i64 = SECOND_US;
// Current, closing and two retry buckets. A broken IPC consumer path cannot
// grow the live publisher without bound.
const MAX_PENDING_BUCKETS: usize = 4;

#[derive(Clone, Copy)]
pub(super) enum Period {
    S15,
    S30,
    Minute,
}

impl Period {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value {
            "15" => Ok(Self::S15),
            "30" => Ok(Self::S30),
            "60" => Ok(Self::Minute),
            _ => anyhow::bail!("SPREAD_PBS_KLINE_SECONDS must be 15, 30 or 60"),
        }
    }

    pub(super) fn channel(self) -> &'static str {
        match self {
            Self::S15 => "kline_15s",
            Self::S30 => "kline_30s",
            Self::Minute => "kline",
        }
    }

    fn duration_us(self) -> i64 {
        (match self {
            Self::S15 => 15,
            Self::S30 => 30,
            Self::Minute => 60,
        }) * SECOND_US
    }
}

struct Candle {
    first: (i64, i64),
    last: (i64, i64),
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    count: u64,
}

impl Candle {
    fn new(key: (i64, i64), price: f64) -> Self {
        Self {
            first: key,
            last: key,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: 0.0,
            count: 0,
        }
    }

    fn add(&mut self, key: (i64, i64), price: f64, amount: f64) {
        if key < self.first {
            self.first = key;
            self.open = price;
        }
        if key > self.last {
            self.last = key;
            self.close = price;
        }
        self.low = self.low.min(price);
        self.high = self.high.max(price);
        self.volume += amount;
        self.count += 1;
    }
}

struct Candles {
    duration_us: i64,
    first_open_us: i64,
    pending: BTreeMap<i64, HashMap<String, Candle>>,
}

impl Candles {
    fn new(period: Period, start_us: i64) -> Self {
        let duration_us = period.duration_us();
        let boundary = start_us - start_us.rem_euclid(duration_us);
        Self {
            duration_us,
            first_open_us: if boundary == start_us {
                boundary
            } else {
                boundary + duration_us
            },
            pending: Default::default(),
        }
    }

    fn observe(&mut self, now: i64, ts: i64, id: i64, symbol: &str, price: f64, amount: f64) {
        if ts < self.first_open_us
            || ts > now.saturating_add(CLOSE_GRACE_US)
            || !price.is_finite()
            || price <= 0.0
            || !amount.is_finite()
            || amount <= 0.0
        {
            return;
        }
        let open = ts - ts.rem_euclid(self.duration_us);
        if now - open >= self.duration_us + CLOSE_GRACE_US {
            return;
        }
        let bars = self.pending.entry(open).or_default();
        let key = (ts, id);
        let bar = if let Some(bar) = bars.get_mut(symbol) {
            bar
        } else {
            bars.entry(symbol.to_owned())
                .or_insert_with(|| Candle::new(key, price))
        };
        bar.add(key, price, amount);
        if self.pending.len() > MAX_PENDING_BUCKETS {
            let (old, bars) = self.pending.pop_first().expect("nonempty pending buckets");
            self.first_open_us = self.first_open_us.max(old + self.duration_us);
            log::warn!(
                "spread_pbs kline backlog dropped {} unpublished bars at {old}us",
                bars.len()
            );
        }
    }

    fn flush(&mut self, now: i64, mut publish: impl FnMut(&KlineMsg) -> Result<()>) -> Result<()> {
        while let Some((&open, _)) = self.pending.first_key_value() {
            if now - open < self.duration_us + CLOSE_GRACE_US {
                break;
            }
            self.first_open_us = self.first_open_us.max(open + self.duration_us);
            let bars = self.pending.get_mut(&open).expect("pending bucket");
            // Only unconfirmed local publications are retried.
            let mut result = Ok(());
            bars.retain(|symbol, bar| {
                let sent = publish(&KlineMsg::create_with_count(
                    symbol.clone(),
                    bar.open,
                    bar.high,
                    bar.low,
                    bar.close,
                    bar.volume,
                    open / 1_000,
                    bar.count,
                ));
                if let Err(err) = sent {
                    result = Err(err);
                    return true;
                }
                false
            });
            result?;
            self.pending.remove(&open);
        }
        Ok(())
    }
}

pub(super) struct TradeOutputs {
    raw: Option<SpreadTradePublisher>,
    window: Option<RefCell<WindowFeed>>,
    kline: Option<(SpreadKlinePublisher, RefCell<Candles>)>,
}

impl TradeOutputs {
    pub(super) fn new(
        pool: &SpreadPbsPublisherPool,
        venue: TradingVenue,
        roots: &SpreadPbsPublishRoots,
        publish_raw: bool,
        period: Option<Period>,
        now_us: i64,
    ) -> Result<Rc<Self>> {
        let raw = publish_raw
            .then(|| pool.trade_for(venue.data_pub_slug(), roots.dat_root()))
            .transpose()?;
        let kline = period
            .map(|period| {
                pool.kline_for(venue.data_pub_slug(), roots.dat_root(), period)
                    .map(|publisher| (publisher, RefCell::new(Candles::new(period, now_us))))
            })
            .transpose()?;
        ensure!(
            raw.is_some() || kline.is_some(),
            "trade stream requires an output"
        );
        let window = if venue.is_futures() && matches!(period, Some(Period::S15)) {
            Some(RefCell::new(WindowFeed::new(
                pool.window_node()?,
                venue,
                roots,
            )?))
        } else {
            None
        };
        let out = Rc::new(Self { raw, kline, window });
        if out.kline.is_some() {
            let weak = Rc::downgrade(&out);
            tokio::task::spawn_local(async move {
                let mut timer = tokio::time::interval(Duration::from_millis(250));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    timer.tick().await;
                    let Some(out) = weak.upgrade() else {
                        break;
                    };
                    if let Err(e) = out.flush_closed(get_timestamp_us()) {
                        log::warn!("spread_pbs kline publish failed: {e:#}");
                    }
                }
            });
        }
        Ok(out)
    }

    fn flush_closed(&self, now_us: i64) -> Result<()> {
        if let Some((publisher, bars)) = &self.kline {
            bars.borrow_mut().flush(now_us, |bar| {
                publisher.publish(bar)?;
                if let Some(feed) = &self.window {
                    feed.borrow_mut().observe(bar, now_us);
                }
                Ok(())
            })?;
        }
        if let Some(feed) = &self.window {
            feed.borrow_mut().flush(now_us)?;
        }
        Ok(())
    }

    pub(super) fn seed_symbols(&self, symbols: &[String]) -> Result<()> {
        if let Some(raw) = &self.raw {
            raw.seed_symbols(symbols)?;
        }
        Ok(())
    }

    pub(super) fn publish_trade(&self, recv_us: i64, trade: RawTradeFrame<'_>) -> Result<()> {
        if let Some(raw) = &self.raw {
            raw.publish_trade(
                trade.symbol,
                trade.trade_id,
                trade.timestamp_us,
                trade.side,
                trade.price,
                trade.amount,
            )?;
        }
        if let Some((_, bars)) = &self.kline {
            bars.borrow_mut().observe(
                recv_us,
                trade.match_time_us,
                trade.trade_id,
                trade.symbol,
                trade.price,
                trade.amount,
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_bars_follow_trade_time_then_identity_across_half_open_boundaries() {
        for (size, name) in [(15, "kline_15s"), (30, "kline_30s"), (60, "kline")] {
            let period = Period::parse(&size.to_string()).unwrap();
            assert_eq!(period.channel(), name);
            let span = size * SECOND_US;
            let mut bars = Candles::new(period, 1);
            bars.observe(5, 5, 1, "X", 999.0, 1.0); // startup fragment
            let next = 2 * span;
            for (ts, id, px) in [
                (span + 5, 3, 101.0),
                (span + 5, 1, 99.0),
                (next - 1, 4, 100.0),
                (span + 5, 2, 98.0),
            ] {
                bars.observe(next, ts, id, "X", px, 2.0);
            }
            bars.observe(next, next, 5, "X", 102.0, 1.0);
            bars.observe(next, next, 6, "X", f64::NAN, 1.0);
            bars.observe(next, next, 7, "X", 500.0, -1.0);
            bars.flush(next + CLOSE_GRACE_US - 1, |_| panic!("premature close"))
                .unwrap();
            // No subsequent trade is needed to close either bar.
            let mut emitted = vec![];
            let mut publish = |m: &KlineMsg| {
                emitted.push((
                    m.timestamp,
                    m.open_price,
                    m.high_price,
                    m.low_price,
                    m.close_price,
                    m.volume,
                    m.count,
                ));
                Ok(())
            };
            bars.flush(next + CLOSE_GRACE_US, &mut publish).unwrap();
            bars.observe(next + CLOSE_GRACE_US, next - 1, 8, "X", 999.0, 100.0);
            bars.flush(next + 4 * span, &mut publish).unwrap();
            assert_eq!(
                emitted,
                [
                    (span / 1000, 99.0, 101.0, 98.0, 100.0, 8.0, 4),
                    (next / 1000, 102.0, 102.0, 102.0, 102.0, 1.0, 1)
                ]
            );
        }
        assert!(Period::parse("0").is_err());
    }

    #[test]
    fn retries_unpublished_symbols_only_and_bounds_outage_memory() {
        let mut bars = Candles::new(Period::S15, 0);
        let span = bars.duration_us;
        for symbol in ["A", "B"] {
            bars.observe(0, 0, 1, symbol, 100.0, 2.0);
        }
        let mut accepted = Vec::new();
        assert!(bars
            .flush(span + CLOSE_GRACE_US, |bar| {
                anyhow::ensure!(bar.symbol == "A", "IPC unavailable");
                accepted.push(bar.symbol.clone());
                Ok(())
            })
            .is_err());
        bars.flush(span + CLOSE_GRACE_US, |bar| {
            accepted.push(bar.symbol.clone());
            Ok(())
        })
        .unwrap();
        assert_eq!(accepted, ["A", "B"]);
        for i in 1..=8 {
            let now = span * i;
            bars.observe(now, now, i, "X", 100.0, 1.0);
            let _ = bars.flush(now, |_| anyhow::bail!("IPC unavailable"));
        }
        assert_eq!(bars.pending.len(), MAX_PENDING_BUCKETS);
        let mut recovered = Vec::new();
        bars.flush(10 * span, |bar| {
            recovered.push(bar.timestamp);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            recovered,
            (5..=8).map(|i| i * span / 1000).collect::<Vec<_>>()
        );
    }
}
