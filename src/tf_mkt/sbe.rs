//! Borrowed views over the binary quote/trade frames: no heap allocation per message.

fn array<const N: usize>(raw: &[u8], at: usize) -> Option<[u8; N]> {
    raw.get(at..at.checked_add(N)?)?.try_into().ok()
}

pub fn i64_at(raw: &[u8], at: usize) -> Option<i64> {
    array(raw, at).map(i64::from_le_bytes)
}

fn u16_at(raw: &[u8], at: usize) -> Option<usize> {
    array(raw, at).map(|b| usize::from(u16::from_le_bytes(b)))
}

fn i8_at(raw: &[u8], at: usize) -> Option<i8> {
    raw.get(at).map(|b| *b as i8)
}

fn text(raw: &[u8], at: usize) -> Option<(&str, usize)> {
    let end = at + 1 + usize::from(*raw.get(at)?);
    Some((std::str::from_utf8(raw.get(at + 1..end)?).ok()?, end))
}

const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// Dividing by an exact power of ten rounds once, so 10516e-2 equals the literal 105.16.
pub fn decimal(mantissa: i64, exponent: i8) -> f64 {
    let m = mantissa as f64;
    match POW10.get(usize::from(exponent.unsigned_abs())) {
        Some(p) if exponent < 0 => m / p,
        Some(p) => m * p,
        None => f64::NAN,
    }
}

pub struct SpotQuote<'a> {
    pub symbol: &'a str,
    pub event_us: i64,
    pub id: i64,
    pub px: [f64; 4],
}

pub fn binance_spot_quote(raw: &[u8]) -> Option<SpotQuote<'_>> {
    if u16_at(raw, 2)? != usize::from(mkt_parsers::binance::SBE_TEMPLATE_BBO) {
        return None;
    }
    let (pe, qe) = (i8_at(raw, 24)?, i8_at(raw, 25)?);
    Some(SpotQuote {
        event_us: i64_at(raw, 8)?,
        id: i64_at(raw, 16)?,
        px: [
            decimal(i64_at(raw, 26)?, pe),
            decimal(i64_at(raw, 34)?, qe),
            decimal(i64_at(raw, 42)?, pe),
            decimal(i64_at(raw, 50)?, qe),
        ],
        symbol: text(raw, 8 + u16_at(raw, 0)?)?.0,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    BinanceSpot,
    Bitget,
    Gate,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Trade {
    pub match_us: i64,
    pub id: i64,
    pub buy: bool,
    pub price: f64,
    pub size: f64,
}

pub struct Trades<'a> {
    pub symbol: &'a str,
    /// Raw push time.
    pub push_time: i64,
    layout: Layout,
    entries: &'a [u8],
    entry_len: usize,
    match_us: i64,
    pe: i8,
    qe: i8,
}

pub fn trades(layout: Layout, raw: &[u8]) -> Option<Trades<'_>> {
    use mkt_parsers::{binance, bitget, gate};
    // Template, exponents offset, minimum entry length, bytes of the entry count.
    let (template, exponents, min_len, count_bytes) = match layout {
        Layout::BinanceSpot => (binance::SBE_TEMPLATE_TRADE, 24, 25, 4),
        Layout::Bitget => (bitget::SBE_TEMPLATE_PUBLIC_TRADE, 8, 33, 2),
        Layout::Gate => (gate::SBE_TEMPLATE_TRADE, 17, 32, 2),
    };
    if u16_at(raw, 2)? != usize::from(template) {
        return None;
    }
    let group = 8 + u16_at(raw, 0)?;
    let entry_len = u16_at(raw, group)?;
    let count = if count_bytes == 4 {
        u32::from_le_bytes(array(raw, group + 2)?) as usize
    } else {
        u16_at(raw, group + 2)?
    };
    if entry_len < min_len {
        return None;
    }
    let start = group + 2 + count_bytes;
    let end = start.checked_add(entry_len.checked_mul(count)?)?;
    let entries = raw.get(start..end)?;
    // Gate puts the channel name before the contract.
    let at = match layout {
        Layout::Gate => text(raw, end)?.1,
        _ => end,
    };
    Some(Trades {
        symbol: text(raw, at)?.0,
        push_time: i64_at(raw, if layout == Layout::Bitget { 10 } else { 8 })?,
        layout,
        entries,
        entry_len,
        match_us: i64_at(raw, 16).unwrap_or(0),
        pe: i8_at(raw, exponents)?,
        qe: i8_at(raw, exponents + 1)?,
    })
}

impl Trades<'_> {
    pub fn iter(&self) -> impl Iterator<Item = Trade> + '_ {
        self.entries.chunks_exact(self.entry_len).map(|e| {
            let f = |i: usize| i64::from_le_bytes(e[8 * i..8 * i + 8].try_into().unwrap());
            let (match_us, id, price, size, buy) = match self.layout {
                Layout::BinanceSpot => (self.match_us, f(0), f(1), f(2), e[24] == 0),
                Layout::Bitget => (f(0), f(1), f(2), f(3), e[32] == 0),
                Layout::Gate => (f(0), f(1), f(3), f(2).saturating_abs(), f(2) >= 0),
            };
            Trade {
                match_us,
                id,
                buy,
                price: decimal(price, self.pe),
                size: decimal(size, self.qe),
            }
        })
    }
}

/// Synthetic frames for tests; layouts are checked against the shared parsers.
#[doc(hidden)]
pub mod frames {
    use super::Layout;

    fn head(block: u16, template: u16, schema: u16) -> Vec<u8> {
        [block, template, schema, 0]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect()
    }

    fn put(out: &mut Vec<u8>, values: &[i64]) {
        out.extend(values.iter().flat_map(|v| v.to_le_bytes()));
    }

    fn put_text(out: &mut Vec<u8>, value: &str) {
        out.push(value.len() as u8);
        out.extend_from_slice(value.as_bytes());
    }

    pub fn spot_quote(symbol: &str, us: i64, id: i64, px: [i64; 4]) -> Vec<u8> {
        let mut out = head(50, 10001, 1);
        put(&mut out, &[us, id]);
        out.extend([-2i8 as u8, -4i8 as u8]);
        put(&mut out, &px);
        put_text(&mut out, symbol);
        out
    }

    /// `rows` are (match time, id, price mantissa, signed size mantissa).
    pub fn trades(layout: Layout, symbol: &str, us: i64, rows: &[(i64, i64, i64, i64)]) -> Vec<u8> {
        let exponents = [-2i8 as u8, -4i8 as u8];
        let n = rows.len();
        let mut out = match layout {
            Layout::BinanceSpot => {
                let mut out = head(18, 10000, 1);
                put(&mut out, &[us, rows[0].0]);
                out.extend(exponents);
                out.extend(25u16.to_le_bytes());
                out.extend((n as u32).to_le_bytes());
                out
            }
            Layout::Bitget => {
                let mut out = head(10, mkt_parsers::bitget::SBE_TEMPLATE_PUBLIC_TRADE, 1);
                out.extend(exponents);
                put(&mut out, &[us]);
                out.extend(40u16.to_le_bytes());
                out.extend((n as u16).to_le_bytes());
                out
            }
            Layout::Gate => {
                let mut out = head(11, 2, 1);
                put(&mut out, &[us]);
                out.push(1);
                out.extend(exponents);
                out.extend(32u16.to_le_bytes());
                out.extend((n as u16).to_le_bytes());
                out
            }
        };
        for &(t, id, price, size) in rows {
            match layout {
                Layout::BinanceSpot => {
                    put(&mut out, &[id, price, size.abs()]);
                    out.push(u8::from(size < 0));
                }
                Layout::Bitget => {
                    put(&mut out, &[t, id, price, size.abs()]);
                    out.push(u8::from(size < 0));
                    out.extend([0; 7]);
                }
                Layout::Gate => put(&mut out, &[t, id, size, price]),
            }
        }
        if layout == Layout::Gate {
            put_text(&mut out, "futures.trades");
        }
        put_text(&mut out, symbol);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::{binance, bitget, gate};

    #[test]
    fn borrowed_views_equal_the_shared_parsers() {
        let us = 1_796_000_000_123_456;
        let raw = frames::spot_quote("AAPLBUSDT", us, 7, [10516, 25000, 10518, 31000]);
        let (a, b) = (
            binance_spot_quote(&raw).unwrap(),
            binance::parse_sbe_bbo(&raw).unwrap(),
        );
        assert_eq!(
            (a.symbol, a.event_us, a.id),
            (&*b.symbol, b.timestamp_us, b.seq_id)
        );
        assert_eq!(a.px, [105.16, 2.5, 105.18, 3.1]);
        assert!((a.px[2] - b.ask_price).abs() < 1e-9 && (a.px[3] - b.ask_amount).abs() < 1e-9);

        let rows = [
            (us - 9000, 11, 10516, 15000),
            (us - 9000, 12, 10517, -20000),
        ];
        for layout in [Layout::BinanceSpot, Layout::Bitget, Layout::Gate] {
            let raw = frames::trades(layout, "GDX_USDT", us, &rows);
            let got = trades(layout, &raw).unwrap();
            let got: Vec<_> = got
                .iter()
                .map(|t| {
                    (
                        t.match_us,
                        t.id,
                        if t.buy { 'B' } else { 'S' },
                        t.price,
                        t.size,
                    )
                })
                .collect();
            let want: Vec<_> = match layout {
                Layout::BinanceSpot => binance::parse_sbe_trades(&raw)
                    .into_iter()
                    .map(|t| (t.match_time_us, t.trade_id, t.side, t.price, t.amount))
                    .collect(),
                Layout::Bitget => bitget::parse_sbe_public_trades(&raw)
                    .unwrap()
                    .into_iter()
                    .map(|t| (t.timestamp_us, t.trade_id, t.side, t.price, t.amount))
                    .collect(),
                Layout::Gate => gate::parse_sbe_trades(&raw)
                    .into_iter()
                    .map(|t| (t.timestamp_us, t.trade_id, t.side, t.price, t.amount))
                    .collect(),
            };
            assert_eq!(got.len(), 2, "{layout:?}");
            for (g, w) in got.iter().zip(&want) {
                assert_eq!((g.0, g.1, g.2), (w.0, w.1, w.2), "{layout:?}");
                assert!((g.3 - w.3).abs() < 1e-9 && (g.4 - w.4).abs() < 1e-9);
            }
            let view = trades(layout, &raw).unwrap();
            assert_eq!((view.symbol, view.push_time), ("GDX_USDT", us));
            // Every truncation is refused, never a panic.
            for n in 0..raw.len() {
                assert!(trades(layout, &raw[..n]).is_none(), "{layout:?} {n}");
            }
        }
    }
}
