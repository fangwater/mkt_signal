//! Little-endian empirical CDF of strict price-crossing distances. Repeated edges retain their multiplicity.
use super::PERIOD_US;
use anyhow::{ensure, Result};
use order_common::{Side, TradingVenue};

pub(super) const N: usize = 20;
// A counted 128-byte KlineMsg allows at most 64 bytes for its symbol.
pub(crate) const MAX_SYMBOL: usize = 64;
const HEADER: usize = 16;
const MAGIC: &[u8; 4] = b"XCDF";
pub(super) const MAX_BYTES: usize = HEADER + MAX_SYMBOL + 2 * N * 8;

/// First representable offset for which the original strict comparison fails.
/// Using the actual subtraction preserves touch semantics even at rounding ties.
pub(super) fn strict_edge(anchor: f64, excursion: f64) -> f64 {
    let tolerance = 4.0 * f64::EPSILON * anchor;
    if excursion <= tolerance {
        return 0.0;
    }
    let mut lo = 0;
    let mut hi = excursion.to_bits();
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if excursion - f64::from_bits(mid) > tolerance {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    f64::from_bits(hi)
}

#[derive(Debug, Clone, PartialEq)]
pub struct CrossingCdf {
    pub end_us: i64,
    sample_count: u8,
    buy: [f64; N],
    sell: [f64; N],
}

impl CrossingCdf {
    pub(super) fn from_edges(
        end_us: i64,
        sample_count: u8,
        mut buy: [f64; N],
        mut sell: [f64; N],
    ) -> Self {
        buy.sort_unstable_by(f64::total_cmp);
        sell.sort_unstable_by(f64::total_cmp);
        Self {
            end_us,
            sample_count,
            buy,
            sell,
        }
    }

    pub fn sample_count(&self) -> usize {
        usize::from(self.sample_count)
    }

    /// Return (old-price strict crossing probability, same-side L1 crossing probability).
    pub fn cross_probabilities(&self, side: Side, ticks: f64, tick: f64) -> (f64, f64) {
        let edges = match side {
            Side::Buy => &self.buy,
            Side::Sell => &self.sell,
        };
        let survival = |d| {
            (N - edges.partition_point(|&edge| edge <= d)) as f64 / f64::from(self.sample_count)
        };
        let offset = ticks * tick;
        let q = survival(0.0);
        let p = if offset.is_nan() {
            0.0
        } else {
            survival(offset.max(0.0))
        };
        (p, q)
    }

    pub(super) fn encode(&self, venue: TradingVenue, symbol: &str) -> Result<Vec<u8>> {
        let positive = |edges: &[f64; N]| edges.partition_point(|&edge| edge == 0.0);
        encode_frame(
            venue,
            symbol,
            self.end_us,
            self.sample_count,
            &self.buy[positive(&self.buy)..],
            &self.sell[positive(&self.sell)..],
        )
    }
}

pub(super) fn empty_frame(venue: TradingVenue, symbol: &str, end_us: i64) -> Result<Vec<u8>> {
    encode_frame(venue, symbol, end_us, 0, &[], &[])
}

fn encode_frame(
    venue: TradingVenue,
    symbol: &str,
    end_us: i64,
    count: u8,
    buy: &[f64],
    sell: &[f64],
) -> Result<Vec<u8>> {
    ensure!(
        (1..=MAX_SYMBOL).contains(&symbol.len()),
        "invalid CDF symbol length"
    );
    let partial = usize::from(count) < N;
    // Old readers reject the reserved length bit instead of using 20 for a partial curve.
    let symbol_field = symbol.len() as u8 | if partial { 0x80 } else { 0 };
    let mut bytes = Vec::with_capacity(
        HEADER + symbol.len() + usize::from(partial) + 8 * (buy.len() + sell.len()),
    );
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&[
        venue.to_u8(),
        symbol_field,
        buy.len() as u8,
        sell.len() as u8,
    ]);
    bytes.extend_from_slice(&end_us.to_le_bytes());
    if partial {
        bytes.push(count);
    }
    bytes.extend_from_slice(symbol.as_bytes());
    for edge in buy.iter().chain(sell) {
        bytes.extend_from_slice(&edge.to_le_bytes());
    }
    Ok(bytes)
}

pub(super) fn reset_frame(venue: TradingVenue) -> [u8; HEADER] {
    let mut bytes = [0; HEADER];
    bytes[..4].copy_from_slice(MAGIC);
    bytes[4] = venue.to_u8();
    bytes
}

pub enum Frame<'a> {
    Reset,
    NoSamples(&'a str, i64),
    Curve(&'a str, CrossingCdf),
}

pub fn decode(bytes: &[u8], venue: TradingVenue) -> Result<Frame<'_>> {
    ensure!(
        bytes.len() >= HEADER && &bytes[..4] == MAGIC && bytes[4] == venue.to_u8(),
        "invalid CDF header or venue"
    );
    if bytes == reset_frame(venue) {
        return Ok(Frame::Reset);
    }
    let partial = bytes[5] & 0x80 != 0;
    let len = usize::from(bytes[5] & 0x7f);
    let header = HEADER + usize::from(partial);
    let count = if partial {
        let n = *bytes
            .get(HEADER)
            .ok_or_else(|| anyhow::anyhow!("missing CDF sample count"))?;
        ensure!(usize::from(n) < N, "invalid partial CDF count");
        n
    } else {
        N as u8
    };
    let buy = usize::from(bytes[6]);
    let sell = usize::from(bytes[7]);
    ensure!(
        (1..=MAX_SYMBOL).contains(&len)
            && buy <= usize::from(count)
            && sell <= usize::from(count)
            && bytes.len() == header + len + 8 * (buy + sell),
        "invalid CDF lengths"
    );
    let end_us = i64::from_le_bytes(bytes[8..HEADER].try_into()?);
    ensure!(
        end_us > 0 && end_us % PERIOD_US == 0,
        "invalid CDF window end"
    );
    let symbol = std::str::from_utf8(&bytes[header..header + len])?;
    if count == 0 {
        return Ok(Frame::NoSamples(symbol, end_us));
    }
    let mut data = bytes[header + len..].chunks_exact(8);
    let mut read_side = |count| -> Result<[f64; N]> {
        let mut edges = [0.0; N];
        let mut previous = 0.0;
        for (edge, chunk) in edges[N - count..].iter_mut().zip(data.by_ref()) {
            *edge = f64::from_le_bytes(chunk.try_into()?);
            ensure!(
                edge.is_finite() && *edge > 0.0 && *edge >= previous,
                "invalid CDF edges"
            );
            previous = *edge;
        }
        Ok(edges)
    };
    Ok(Frame::Curve(
        symbol,
        CrossingCdf {
            end_us,
            sample_count: count,
            buy: read_side(buy)?,
            sell: read_side(sell)?,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cutoffs_match_strict_subtraction_at_representable_neighbors() {
        for anchor in [0.000004, 1.0, 119.03, 58_927.50, 1e150] {
            let tol = 4.0 * f64::EPSILON * anchor;
            for excursion in [
                -anchor,
                0.0,
                tol,
                tol.next_up(),
                2.0 * tol,
                0.001 * anchor,
                anchor,
            ] {
                let edge = strict_edge(anchor, excursion);
                for d in [
                    0.0,
                    edge.next_down().max(0.0),
                    edge,
                    edge.next_up(),
                    excursion.max(0.0),
                    anchor,
                ] {
                    assert_eq!(
                        edge > d,
                        excursion > tol && excursion - d > tol,
                        "anchor={anchor} excursion={excursion} offset={d}"
                    );
                }
            }
        }
    }

    #[test]
    fn partial_count_roundtrip_and_invalid_counts() {
        let venue = TradingVenue::BinanceFutures;
        let mut edges = [0.0; N];
        edges[0] = 1.0;
        let cdf = CrossingCdf::from_edges(PERIOD_US, 7, edges, [0.0; N]);
        let data = cdf.encode(venue, "BTCUSDT").unwrap();
        let Frame::Curve(_, copy) = decode(&data, venue).unwrap() else {
            panic!("expected partial curve")
        };
        assert_eq!(copy.sample_count(), 7);
        assert_eq!(
            copy.cross_probabilities(Side::Buy, 0.0, 1.0),
            (1.0 / 7.0, 1.0 / 7.0)
        );
        for n in [0, 20, 21] {
            let mut bad = data.clone();
            bad[HEADER] = n;
            assert!(decode(&bad, venue).is_err());
        }
        for len in 0..data.len() {
            assert!(decode(&data[..len], venue).is_err());
        }
        let empty = empty_frame(venue, "BTCUSDT", PERIOD_US).unwrap();
        assert!(matches!(
            decode(&empty, venue).unwrap(),
            Frame::NoSamples("BTCUSDT", PERIOD_US)
        ));
    }

    #[test]
    fn wire_is_compact_little_endian_strict_and_rejects_invalid_frames() {
        let venue = TradingVenue::BinanceFutures;
        let mut buy = [0.0; N];
        buy[..3].copy_from_slice(&[3.0, 1.0, 3.0]);
        let cdf = CrossingCdf::from_edges(100 * PERIOD_US, N as u8, buy, [0.0; N]);
        let bytes = cdf.encode(venue, "BTCUSDT").unwrap();
        assert_eq!(bytes.len(), 16 + 7 + 24);
        assert_eq!(&bytes[..8], b"XCDF\x01\x07\x03\x00");
        assert_eq!(&bytes[23..31], &1.0f64.to_le_bytes());
        let Frame::Curve("BTCUSDT", copy) = decode(&bytes, venue).unwrap() else {
            panic!("expected BTC")
        };
        assert_eq!(copy, cdf);
        assert_eq!(copy.cross_probabilities(Side::Buy, 1.0, 1.0), (0.10, 0.15));
        assert_eq!(copy.cross_probabilities(Side::Buy, 3.0, 1.0), (0.0, 0.15));
        assert_eq!(copy.cross_probabilities(Side::Sell, 0.0, 1.0), (0.0, 0.0));
        for n in 0..bytes.len() {
            assert!(decode(&bytes[..n], venue).is_err());
        }
        assert!(decode(&bytes, TradingVenue::OkexFutures).is_err());
        for bad in [f64::NAN, f64::INFINITY, -1.0, 0.0, 0.5] {
            let mut invalid = bytes.clone();
            invalid[31..39].copy_from_slice(&bad.to_le_bytes());
            assert!(decode(&invalid, venue).is_err());
        }
    }
}
