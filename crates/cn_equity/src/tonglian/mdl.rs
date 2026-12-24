//! Tonglian MDL rows, as sent by the Redis feeder and archived in `mdl_*.csv`.

use anyhow::{bail, ensure, Context, Result};
use chrono::NaiveDate;

pub const SSE_TICK: &str = "mdl.4.24.*";
pub const SZSE_ORDER: &str = "mdl.6.33.*";
pub const SZSE_EXECUTION: &str = "mdl.6.36.*";
pub const TOPICS: [&str; 3] = [SSE_TICK, SZSE_ORDER, SZSE_EXECUTION];

const BEIJING_OFFSET_US: i64 = 8 * 3_600 * 1_000_000;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Market {
    Sse = 1,
    Szse = 2,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderType {
    Limit,
    /// SZSE order without a price of its own, against the opposite side.
    Market,
    /// SZSE order at the best price of its own side.
    BestOwn,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Add(Side, OrderType),
    Cancel,
    Trade,
    /// Takes a sequence number but does not concern a book: SSE product status,
    /// SZSE repo and lending.
    Other,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tick {
    pub market: Market,
    pub event: Event,
    pub channel: u16,
    pub symbol: [u8; 6],
    /// Counts from 1 in each channel, over both SZSE streams.
    pub seq: u64,
    /// Order ids; 0 when that side is not referenced.
    pub buy_id: u64,
    pub sell_id: u64,
    /// 1e-4 yuan.
    pub price_e4: i64,
    pub quantity: i64,
    pub exchange_ts_us: i64,
}

fn integer(field: &[u8]) -> Result<u64> {
    ensure!(
        !field.is_empty() && field.len() < 19 && field.iter().all(u8::is_ascii_digit),
        "invalid MDL integer"
    );
    Ok(field
        .iter()
        .fold(0, |n, digit| n * 10 + u64::from(digit - b'0')))
}
/// Decimal text to 1e-4 units without going through a float.
pub(super) fn e4(field: &[u8]) -> Result<i64> {
    let dot = field.iter().position(|&b| b == b'.').unwrap_or(field.len());
    let fraction = field.get(dot + 1..).unwrap_or_default();
    ensure!(
        fraction.iter().all(u8::is_ascii_digit)
            && fraction.iter().skip(4).all(|&digit| digit == b'0'),
        "MDL price finer than 1e-4"
    );
    let fraction = (0..4).fold(0, |n, i| {
        n * 10 + i64::from(fraction.get(i).map_or(0, |digit| digit - b'0'))
    });
    let whole = i64::try_from(integer(&field[..dot])?)?;
    whole
        .checked_mul(10_000)
        .and_then(|n| n.checked_add(fraction))
        .context("MDL price overflow")
}
pub(super) fn symbol(field: &[u8]) -> Result<[u8; 6]> {
    let code: [u8; 6] = field.try_into().context("invalid security code")?;
    ensure!(code.iter().all(u8::is_ascii_digit), "invalid security code");
    Ok(code)
}
/// Rows carry a Beijing time of day only; the day comes from the caller.
#[derive(Clone, Copy, Debug)]
pub struct Day(i64);
impl Day {
    pub fn new(day: NaiveDate) -> Result<Self> {
        let midnight = day.and_hms_opt(0, 0, 0).context("invalid trading day")?;
        Ok(Self(
            midnight.and_utc().timestamp_micros() - BEIJING_OFFSET_US,
        ))
    }
    /// `HH:MM:SS.mmm` to epoch microseconds.
    pub fn time(self, field: &[u8]) -> Result<i64> {
        ensure!(
            field.len() == 12 && field[2] == b':' && field[5] == b':' && field[8] == b'.',
            "invalid MDL time"
        );
        let hour = integer(&field[..2])?;
        let minute = integer(&field[3..5])?;
        let second = integer(&field[6..8])?;
        ensure!(hour < 24 && minute < 60 && second <= 60, "invalid MDL time");
        let seconds = hour * 3_600 + minute * 60 + second;
        Ok(self.0 + (seconds * 1_000 + integer(&field[9..])?) as i64 * 1_000)
    }
}
/// The first `N` comma-separated fields; later ones are ignored.
fn fields<const N: usize>(row: &[u8]) -> Result<[&[u8]; N]> {
    let mut out = [&row[..0]; N];
    let mut rest = row.split(|&b| b == b',');
    for field in &mut out {
        *field = rest.next().context("MDL row too short")?;
    }
    Ok(out)
}

/// One row of `topic`, without its line ending.
pub fn parse(topic: &str, row: &[u8], day: Day) -> Result<Tick> {
    match topic {
        SSE_TICK => sse_tick(row, day),
        SZSE_ORDER => szse_order(row, day),
        SZSE_EXECUTION => szse_execution(row, day),
        _ => bail!("unexpected MDL topic {topic}"),
    }
}
fn sse_tick(row: &[u8], day: Day) -> Result<Tick> {
    let [seq, channel, code, time, kind, buy, sell, price, quantity, _, flag] = fields(row)?;
    let mut tick = Tick {
        market: Market::Sse,
        event: Event::Other,
        channel: u16::try_from(integer(channel)?)?,
        symbol: symbol(code)?,
        seq: integer(seq)?,
        buy_id: 0,
        sell_id: 0,
        price_e4: 0,
        quantity: 0,
        exchange_ts_us: day.time(time)?,
    };
    if kind == b"S" {
        return Ok(tick);
    }
    tick.price_e4 = e4(price)?;
    tick.quantity = i64::try_from(integer(quantity)?)?;
    tick.buy_id = integer(buy)?;
    tick.sell_id = integer(sell)?;
    tick.event = match (kind, flag) {
        (b"A", b"B") => Event::Add(Side::Buy, OrderType::Limit),
        (b"A", b"S") => Event::Add(Side::Sell, OrderType::Limit),
        (b"D", _) => Event::Cancel,
        (b"T", _) => Event::Trade,
        _ => bail!("unknown SSE tick type"),
    };
    tick.check_ids()?;
    Ok(tick)
}
fn szse_order(row: &[u8], day: Day) -> Result<Tick> {
    let [channel, seq, stream, code, _, price, quantity, side, time, kind] = fields(row)?;
    let mut tick = Tick {
        market: Market::Szse,
        event: Event::Other,
        channel: u16::try_from(integer(channel)?)?,
        symbol: symbol(code)?,
        seq: integer(seq)?,
        buy_id: 0,
        sell_id: 0,
        price_e4: 0,
        quantity: 0,
        exchange_ts_us: day.time(time)?,
    };
    if stream != b"011" {
        return Ok(tick);
    }
    // ASCII codes in decimal: 49 '1', 50 '2', 85 'U'.
    let kind = match kind {
        b"49" => OrderType::Market,
        b"50" => OrderType::Limit,
        b"85" => OrderType::BestOwn,
        _ => bail!("unknown SZSE order type"),
    };
    // Executions reference an order by its sequence number.
    let side = match side {
        b"49" => Side::Buy,
        b"50" => Side::Sell,
        _ => return Ok(tick),
    };
    match side {
        Side::Buy => tick.buy_id = tick.seq,
        Side::Sell => tick.sell_id = tick.seq,
    }
    tick.price_e4 = e4(price)?;
    tick.quantity = i64::try_from(integer(quantity)?)?;
    tick.event = Event::Add(side, kind);
    Ok(tick)
}
fn szse_execution(row: &[u8], day: Day) -> Result<Tick> {
    let [channel, seq, stream, buy, sell, code, _, price, quantity, kind, time] = fields(row)?;
    let mut tick = Tick {
        market: Market::Szse,
        event: Event::Other,
        channel: u16::try_from(integer(channel)?)?,
        symbol: symbol(code)?,
        seq: integer(seq)?,
        buy_id: integer(buy)?,
        sell_id: integer(sell)?,
        price_e4: e4(price)?,
        quantity: i64::try_from(integer(quantity)?)?,
        exchange_ts_us: day.time(time)?,
    };
    if stream != b"011" {
        return Ok(tick);
    }
    // 70 'F', 52 '4'.
    tick.event = match kind {
        b"70" => Event::Trade,
        b"52" => Event::Cancel,
        _ => bail!("unknown SZSE execution type"),
    };
    tick.check_ids()?;
    Ok(tick)
}
impl Tick {
    fn check_ids(&self) -> Result<()> {
        let valid = match self.event {
            Event::Trade => self.buy_id != 0 && self.sell_id != 0,
            Event::Cancel => (self.buy_id == 0) != (self.sell_id == 0),
            Event::Add(Side::Buy, _) => self.buy_id != 0,
            Event::Add(Side::Sell, _) => self.sell_id != 0,
            Event::Other => true,
        };
        ensure!(valid, "MDL order id missing");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day() -> Day {
        Day::new(NaiveDate::from_ymd_opt(2026, 12, 24).unwrap()).unwrap()
    }
    // 2026-12-24 09:51:40.550 Beijing.
    const TS: i64 = 1_798_077_100_550_000;

    // Rows below are from the feeder's archive.
    #[test]
    fn sse_rows() {
        let row = b"4456168,1006,688191,09:51:40.550,A,0,2845390,11.860,600,0.000,S,09:51:40.716,34049236";
        let tick = parse(SSE_TICK, row, day()).unwrap();
        assert_eq!(tick.event, Event::Add(Side::Sell, OrderType::Limit));
        assert_eq!((tick.channel, tick.seq), (1006, 4_456_168));
        assert_eq!((tick.buy_id, tick.sell_id), (0, 2_845_390));
        assert_eq!((tick.price_e4, tick.quantity), (118_600, 600));
        assert_eq!(tick.exchange_ts_us, TS);

        let row = b"4456170,1006,601288,09:51:40.550,T,2845392,2721517,7.520,1500,11280.000,B,09:51:40.716,34049238";
        assert_eq!(parse(SSE_TICK, row, day()).unwrap().event, Event::Trade);
        let row = b"4456165,1006,518880,09:51:40.550,D,2839901,0,7.409,28400,0.000,B,09:51:40.716,34049233";
        assert_eq!(parse(SSE_TICK, row, day()).unwrap().event, Event::Cancel);
        let row = b"1,1002,601995,00:23:54.340,S,0,0,0.000,0,0.000,START,09:15:00.072,1";
        assert_eq!(parse(SSE_TICK, row, day()).unwrap().event, Event::Other);
    }
    #[test]
    fn szse_rows() {
        let row =
            b"2035,460217,011,127092,102 ,207.2960,10,49,10:00:15.050,50,10:00:15.057,36331922,";
        let tick = parse(SZSE_ORDER, row, day()).unwrap();
        assert_eq!(tick.event, Event::Add(Side::Buy, OrderType::Limit));
        assert_eq!((tick.buy_id, tick.sell_id), (460_217, 0));
        assert_eq!((tick.price_e4, tick.quantity), (2_072_960, 10));

        let row = b"2011,280,011,279,0,300059,102 ,0.0000,100,52,09:15:00.010,09:15:00.030,1,";
        let tick = parse(SZSE_EXECUTION, row, day()).unwrap();
        assert_eq!(tick.event, Event::Cancel);
        assert_eq!((tick.buy_id, tick.quantity), (279, 100));
        assert_eq!(&tick.symbol, b"300059");
    }
    #[test]
    fn malformed_rows_are_errors() {
        for row in [
            &b""[..],
            b"1,1002,601995",
            b"1,1002,60199X,09:51:40.550,A,1,0,1.000,100,0.000,B",
            b"1,1002,601995,09:51:40.550,A,0,0,1.000,100,0.000,B",
            b"1,1002,601995,09:51:40.550,X,1,0,1.000,100,0.000,B",
            b"1,1002,601995,09:51:40,A,1,0,1.000,100,0.000,B",
            b"1,1002,601995,09:51:40.550,A,1,0,1.00001,100,0.000,B",
            b"1,1002,601995,09:51:40.550,A,1,0,-1.000,100,0.000,B",
        ] {
            assert!(parse(SSE_TICK, row, day()).is_err());
        }
    }
    #[test]
    fn prices_are_exact() {
        for cents in 1..100_000i64 {
            let text = format!("{}.{:02}00", cents / 100, cents % 100);
            assert_eq!(e4(text.as_bytes()).unwrap(), cents * 100);
        }
    }
}
