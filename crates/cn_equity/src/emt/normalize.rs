//! Exchange-specific L2 records to one tick and snapshot model.
//!
//! Prices are 1e-4 yuan and quantities 1e-3 of the exchange's own unit, the
//! finest scale either exchange publishes, so both conversions are exact.
//! Whether the SSE unit is a share or a lot is unverified; compare
//! [`Tick::amount_e5`] with price times quantity (see [`Tick::amount_matches`]).

use super::raw::{
    RawSnap, RawTick, RECORD_SSE_TICK, RECORD_SZSE_EXECUTION, RECORD_SZSE_ORDER, SSE, SZSE,
};
use anyhow::{bail, ensure, Context, Result};
use chrono::NaiveDate;

const BEIJING_OFFSET_US: i64 = 8 * 3_600 * 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Market {
    Sse,
    Szse,
}
impl Market {
    pub fn from_raw(value: u8) -> Result<Self> {
        match value {
            SSE => Ok(Self::Sse),
            SZSE => Ok(Self::Szse),
            _ => bail!("unknown EMT market {value}"),
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sse => "SSE",
            Self::Szse => "SZSE",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderType {
    Limit,
    /// SZSE market order; the published price is passed through and is not a limit.
    Market,
    /// SZSE best-own-side order; the published price is passed through.
    BestOwn,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Add {
        side: Side,
        order_type: OrderType,
        /// SSE only: quantity already executed when the order was published.
        matched_e3: i64,
    },
    Cancel {
        side: Side,
    },
    Trade {
        /// Published by SSE only; SZSE does not state the aggressor.
        aggressor: Option<Side>,
    },
    /// SSE product status, exchange code 0..=8.
    Status(u8),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tick {
    pub market: Market,
    pub symbol: [u8; 6],
    pub kind: Kind,
    pub channel: u16,
    pub seq: u64,
    /// Exchange order ids; 0 means that side is not referenced.
    pub buy_id: u64,
    pub sell_id: u64,
    pub price_e4: i64,
    pub quantity_e3: i64,
    /// SSE trades only, 1e-5 yuan.
    pub amount_e5: Option<i64>,
    pub exchange_ts_us: i64,
    pub nic_ns: Option<u64>,
    pub recv_ns: i64,
    pub rebuilt: bool,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Level {
    pub price_e4: i64,
    pub quantity_e3: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snap {
    pub market: Market,
    pub symbol: [u8; 6],
    pub trades: u64,
    pub quantity_e3: i64,
    pub pre_close_e4: i64,
    pub open_e4: i64,
    pub high_e4: i64,
    pub low_e4: i64,
    pub last_e4: i64,
    pub close_e4: i64,
    /// Published by SZSE only.
    pub limits_e4: Option<(i64, i64)>,
    pub status: u8,
    pub bids: [Level; 10],
    pub asks: [Level; 10],
    pub exchange_ts_us: i64,
    pub nic_ns: Option<u64>,
    pub recv_ns: i64,
}

fn symbol(raw: &[u8; 9]) -> Result<[u8; 6]> {
    let (code, tail) = raw.split_at(6);
    ensure!(
        code.iter().all(u8::is_ascii_digit) && matches!(tail[0], 0 | b' '),
        "invalid EMT security code"
    );
    Ok(code.try_into()?)
}
fn scaled(value: u64, factor: i64) -> Result<i64> {
    i64::try_from(value)?
        .checked_mul(factor)
        .context("EMT quantity overflow")
}
fn nic(value: u64) -> Option<u64> {
    (value != 0).then_some(value)
}
fn date(value: u64) -> Result<NaiveDate> {
    NaiveDate::from_ymd_opt(
        i32::try_from(value / 10_000)?,
        (value / 100 % 100) as u32,
        (value % 100) as u32,
    )
    .context("invalid EMT date")
}
/// Beijing wall time to UTC epoch microseconds; `hhmmss` allows second 60.
fn epoch_us(day: NaiveDate, hhmmss: u64, fraction_us: i64) -> Result<i64> {
    let (hour, minute, second) = (hhmmss / 10_000, hhmmss / 100 % 100, hhmmss % 100);
    ensure!(
        hour < 24 && minute < 60 && second <= 60,
        "invalid EMT time {hhmmss}"
    );
    let midnight = day
        .and_hms_opt(0, 0, 0)
        .context("invalid EMT date")?
        .and_utc()
        .timestamp_micros();
    let seconds = (hour * 3_600 + minute * 60 + second) as i64;
    Ok(midnight + seconds * 1_000_000 + fraction_us - BEIJING_OFFSET_US)
}
/// SZSE `YYYYMMDDHHMMSSsss`.
fn szse_time(value: u64) -> Result<i64> {
    epoch_us(
        date(value / 1_000_000_000)?,
        value / 1_000 % 1_000_000,
        (value % 1_000) as i64 * 1_000,
    )
}

impl Tick {
    /// `trading_day` dates SSE ticks, which carry only a time of day.
    pub fn from_raw(raw: &RawTick, trading_day: NaiveDate) -> Result<Self> {
        let market = Market::from_raw(raw.market)?;
        let mut tick = Self {
            market,
            symbol: symbol(&raw.symbol)?,
            kind: Kind::Status(0),
            channel: raw.channel,
            seq: raw.seq,
            buy_id: raw.buy_id,
            sell_id: raw.sell_id,
            price_e4: i64::from(raw.price),
            quantity_e3: 0,
            amount_e5: None,
            exchange_ts_us: 0,
            nic_ns: nic(raw.nic_ns),
            recv_ns: raw.recv_ns,
            rebuilt: raw.rebuilt != 0,
        };
        match (market, raw.record) {
            (Market::Sse, RECORD_SSE_TICK) => tick.sse(raw, trading_day)?,
            (Market::Szse, RECORD_SZSE_ORDER) => tick.szse_order(raw)?,
            (Market::Szse, RECORD_SZSE_EXECUTION) => tick.szse_execution(raw)?,
            _ => bail!("EMT record {} does not belong to its market", raw.record),
        }
        Ok(tick)
    }
    fn sse(&mut self, raw: &RawTick, day: NaiveDate) -> Result<()> {
        // HHMMSSss, hundredths of a second.
        self.exchange_ts_us = epoch_us(
            day,
            raw.exchange_time / 100,
            (raw.exchange_time % 100) as i64 * 10_000,
        )?;
        if raw.tick_type == b'S' {
            ensure!(raw.side <= 8, "unknown SSE product status {}", raw.side);
            self.kind = Kind::Status(raw.side);
            (self.price_e4, self.buy_id, self.sell_id) = (0, 0, 0);
            return Ok(());
        }
        self.price_e4 *= 10;
        self.quantity_e3 = scaled(raw.quantity, 1)?;
        let side = match raw.side {
            0 => Some(Side::Buy),
            1 => Some(Side::Sell),
            2 if raw.tick_type == b'T' => None,
            other => bail!("unknown SSE side {other}"),
        };
        self.kind = match (raw.tick_type, side) {
            (b'A', Some(side)) => Kind::Add {
                side,
                order_type: OrderType::Limit,
                matched_e3: scaled(raw.value, 1)?,
            },
            (b'D', Some(side)) => Kind::Cancel { side },
            (b'T', aggressor) => {
                self.amount_e5 = Some(scaled(raw.value, 1)?);
                Kind::Trade { aggressor }
            }
            (other, _) => bail!("unknown SSE tick type {other}"),
        };
        match self.kind {
            Kind::Add { side, .. } | Kind::Cancel { side } => self.require_id(side),
            _ => self.require_both_ids(),
        }
    }
    fn szse_order(&mut self, raw: &RawTick) -> Result<()> {
        self.exchange_ts_us = szse_time(raw.exchange_time)?;
        self.quantity_e3 = scaled(raw.quantity, 10)?;
        let side = match raw.side {
            b'1' => Side::Buy,
            b'2' => Side::Sell,
            other => bail!("unsupported SZSE order side {other}"),
        };
        let order_type = match raw.order_type {
            b'1' => OrderType::Market,
            b'2' => OrderType::Limit,
            b'U' => OrderType::BestOwn,
            other => bail!("unknown SZSE order type {other}"),
        };
        // SZSE executions reference an order by its message sequence number.
        match side {
            Side::Buy => self.buy_id = raw.seq,
            Side::Sell => self.sell_id = raw.seq,
        }
        self.kind = Kind::Add {
            side,
            order_type,
            matched_e3: 0,
        };
        Ok(())
    }
    fn szse_execution(&mut self, raw: &RawTick) -> Result<()> {
        self.exchange_ts_us = szse_time(raw.exchange_time)?;
        self.quantity_e3 = scaled(raw.quantity, 10)?;
        match raw.tick_type {
            b'F' => {
                self.kind = Kind::Trade { aggressor: None };
                self.require_both_ids()
            }
            b'4' => {
                let side = match (raw.buy_id, raw.sell_id) {
                    (1.., 0) => Side::Buy,
                    (0, 1..) => Side::Sell,
                    _ => bail!("SZSE cancel must reference exactly one order"),
                };
                self.kind = Kind::Cancel { side };
                Ok(())
            }
            other => bail!("unknown SZSE execution type {other}"),
        }
    }
    fn require_id(&self, side: Side) -> Result<()> {
        let id = match side {
            Side::Buy => self.buy_id,
            Side::Sell => self.sell_id,
        };
        ensure!(id != 0, "EMT order id missing");
        Ok(())
    }
    fn require_both_ids(&self) -> Result<()> {
        ensure!(
            self.buy_id != 0 && self.sell_id != 0,
            "EMT trade order id missing"
        );
        Ok(())
    }
    /// Whether the published amount equals price times quantity, taking the
    /// quantity unit as one share. `None` when the feed has no amount.
    pub fn amount_matches(&self) -> Option<bool> {
        self.amount_e5.map(|amount| {
            i128::from(self.price_e4) * i128::from(self.quantity_e3) == i128::from(amount) * 100
        })
    }
}

impl Snap {
    pub fn from_raw(raw: &RawSnap) -> Result<Self> {
        let market = Market::from_raw(raw.market)?;
        let (price_factor, quantity_factor) = match market {
            Market::Sse => (10, 1),
            Market::Szse => (1, 10),
        };
        let price = |value: u32| i64::from(value) * price_factor;
        let levels = |prices: &[u32; 10], quantities: &[u64; 10]| -> Result<[Level; 10]> {
            let mut out = [Level::default(); 10];
            for (level, (&p, &q)) in out.iter_mut().zip(prices.iter().zip(quantities)) {
                *level = Level {
                    price_e4: price(p),
                    quantity_e3: scaled(q, quantity_factor)?,
                };
            }
            Ok(out)
        };
        Ok(Self {
            market,
            symbol: symbol(&raw.symbol)?,
            trades: raw.trades,
            quantity_e3: scaled(raw.quantity, quantity_factor)?,
            pre_close_e4: price(raw.pre_close),
            open_e4: price(raw.open),
            high_e4: price(raw.high),
            low_e4: price(raw.low),
            last_e4: price(raw.last),
            close_e4: price(raw.close),
            limits_e4: (market == Market::Szse)
                .then(|| (price(raw.lower_limit), price(raw.upper_limit))),
            status: match market {
                Market::Sse => raw.instrument_status,
                Market::Szse => raw.status >> 4,
            },
            bids: levels(&raw.bid_price, &raw.bid_quantity)?,
            asks: levels(&raw.ask_price, &raw.ask_quantity)?,
            exchange_ts_us: match market {
                Market::Sse => epoch_us(date(raw.trading_date.into())?, raw.exchange_time, 0)?,
                Market::Szse => szse_time(raw.exchange_time)?,
            },
            nic_ns: nic(raw.nic_ns),
            recv_ns: raw.recv_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, 22).unwrap()
    }
    // 2026-12-22 14:30:25.02 Beijing.
    const TS: i64 = 1_797_921_025_020_000;

    fn sse(tick_type: u8, side: u8) -> RawTick {
        RawTick {
            seq: 9,
            buy_id: 11,
            sell_id: 12,
            quantity: 200_000,
            value: 0,
            exchange_time: 14_302_502,
            price: 10_010,
            channel: 3,
            market: SSE,
            record: RECORD_SSE_TICK,
            tick_type,
            side,
            symbol: *b"600000\0\0\0",
            ..Default::default()
        }
    }
    fn szse(record: u8) -> RawTick {
        RawTick {
            seq: 77,
            quantity: 20_000,
            exchange_time: 20_261_222_143_025_020,
            price: 100_100,
            channel: 2011,
            market: SZSE,
            record,
            symbol: *b"000001\0\0\0",
            ..Default::default()
        }
    }

    #[test]
    fn both_exchanges_share_scale_and_clock() {
        let a = Tick::from_raw(&sse(b'A', 0), day()).unwrap();
        let mut raw = szse(RECORD_SZSE_ORDER);
        (raw.side, raw.order_type) = (b'1', b'2');
        let b = Tick::from_raw(&raw, day()).unwrap();
        for tick in [a, b] {
            assert_eq!(tick.price_e4, 100_100);
            assert_eq!(tick.quantity_e3, 200_000);
            assert_eq!(tick.exchange_ts_us, TS);
        }
        assert_eq!(b.buy_id, 77);
        assert_eq!(b.sell_id, 0);
    }
    #[test]
    fn sse_kinds() {
        let mut raw = sse(b'A', 1);
        raw.value = 50_000;
        assert_eq!(
            Tick::from_raw(&raw, day()).unwrap().kind,
            Kind::Add {
                side: Side::Sell,
                order_type: OrderType::Limit,
                matched_e3: 50_000
            }
        );
        assert_eq!(
            Tick::from_raw(&sse(b'D', 0), day()).unwrap().kind,
            Kind::Cancel { side: Side::Buy }
        );
        assert_eq!(
            Tick::from_raw(&sse(b'T', 2), day()).unwrap().kind,
            Kind::Trade { aggressor: None }
        );
        assert_eq!(
            Tick::from_raw(&sse(b'S', 3), day()).unwrap().kind,
            Kind::Status(3)
        );
        assert!(Tick::from_raw(&sse(b'A', 2), day()).is_err());
        assert!(Tick::from_raw(&sse(b'X', 0), day()).is_err());
    }
    #[test]
    fn sse_amount_exposes_the_quantity_unit() {
        let mut raw = sse(b'T', 0);
        // 10.01 yuan * 200 shares = 2002 yuan.
        raw.value = 200_200_000;
        assert_eq!(
            Tick::from_raw(&raw, day()).unwrap().amount_matches(),
            Some(true)
        );
        // The same trade if the feed counted 100-share lots.
        raw.quantity = 2_000;
        assert_eq!(
            Tick::from_raw(&raw, day()).unwrap().amount_matches(),
            Some(false)
        );
    }
    #[test]
    fn szse_cancel_comes_from_the_execution_stream() {
        let mut raw = szse(RECORD_SZSE_EXECUTION);
        raw.tick_type = b'4';
        raw.sell_id = 5;
        assert_eq!(
            Tick::from_raw(&raw, day()).unwrap().kind,
            Kind::Cancel { side: Side::Sell }
        );
        raw.buy_id = 4;
        assert!(Tick::from_raw(&raw, day()).is_err());
        raw.tick_type = b'F';
        assert_eq!(
            Tick::from_raw(&raw, day()).unwrap().kind,
            Kind::Trade { aggressor: None }
        );
    }
    #[test]
    fn malformed_records_are_errors() {
        let mut raw = sse(b'A', 0);
        raw.symbol = *b"60000X\0\0\0";
        assert!(Tick::from_raw(&raw, day()).is_err());
        let mut raw = sse(b'A', 0);
        raw.exchange_time = 24_000_000;
        assert!(Tick::from_raw(&raw, day()).is_err());
        let mut raw = sse(b'A', 0);
        raw.record = RECORD_SZSE_ORDER;
        assert!(Tick::from_raw(&raw, day()).is_err());
    }
    #[test]
    fn snapshots_share_scale() {
        let mut raw = RawSnap {
            market: SSE,
            instrument_status: 3,
            trading_date: 20_261_222,
            exchange_time: 143_025,
            last: 10_010,
            symbol: *b"600000\0\0\0",
            ..Default::default()
        };
        raw.bid_price[0] = 10_010;
        raw.bid_quantity[0] = 200_000;
        let a = Snap::from_raw(&raw).unwrap();
        raw.market = SZSE;
        raw.status = 0x20;
        raw.exchange_time = 20_261_222_143_025_000;
        raw.last = 100_100;
        raw.bid_price[0] = 100_100;
        raw.bid_quantity[0] = 20_000;
        (raw.lower_limit, raw.upper_limit) = (90_000, 110_000);
        let b = Snap::from_raw(&raw).unwrap();
        assert_eq!(a.bids, b.bids);
        assert_eq!(a.last_e4, b.last_e4);
        assert_eq!(a.exchange_ts_us, b.exchange_ts_us);
        assert_eq!((a.status, b.status), (3, 2));
        assert_eq!((a.limits_e4, b.limits_e4), (None, Some((90_000, 110_000))));
    }
}
