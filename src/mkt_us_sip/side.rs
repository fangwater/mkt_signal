//! Aggressor side of a trade, inferred after Lee and Ready: the SIP does not report it.

use super::msg::{UsStockSipMsg, FLAG_IRREGULAR, FLAG_OFF_EXCHANGE, KIND_QUOTE};

pub const BUY: u8 = b'B';
pub const SELL: u8 = b'S';
/// Off exchange, not a current price, or nothing to compare with.
pub const NONE: u8 = b'N';
/// Decided by the quote in force: above or below its midpoint.
pub const BY_QUOTE: u8 = b'Q';
/// Decided by the last different trade price.
pub const BY_TICK: u8 = b'T';

/// Half of this is far below the smallest price step ($0.0001).
const SAME: f64 = 1e-5;

/// What is known about one ticker, in arrival order.
#[derive(Debug, Clone, Copy, Default)]
pub struct Tracker {
    /// Bid plus ask of the quote in force; 0 without one.
    twice_mid: f64,
    last_price: f64,
    /// Direction of the last price change between judged trades; 0 before the first.
    tick: u8,
}

impl Tracker {
    /// Quotes are remembered, trades get `inferred_side` and `side_basis`.
    pub fn apply(&mut self, m: &mut UsStockSipMsg) {
        if m.kind == KIND_QUOTE {
            // A crossed market has no meaningful midpoint.
            self.twice_mid = if m.bid <= m.ask { m.bid + m.ask } else { 0.0 };
            return;
        }
        (m.inferred_side, m.side_basis) = (NONE, 0);
        if m.flags & (FLAG_OFF_EXCHANGE | FLAG_IRREGULAR) != 0 {
            return;
        }
        if self.last_price > 0.0 && (m.bid - self.last_price).abs() > SAME {
            self.tick = if m.bid > self.last_price { BUY } else { SELL };
        }
        self.last_price = m.bid;
        let from_mid = 2.0 * m.bid - self.twice_mid;
        if self.twice_mid > 0.0 && from_mid.abs() > SAME {
            m.inferred_side = if from_mid > 0.0 { BUY } else { SELL };
            m.side_basis = BY_QUOTE;
        } else if self.tick != 0 {
            (m.inferred_side, m.side_basis) = (self.tick, BY_TICK);
        }
    }

    /// The venue withdrew one side of the quote.
    pub fn quote_gone(&mut self) {
        self.twice_mid = 0.0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mkt_us_sip::msg::{FLAG_ODD_LOT, KIND_TRADE};

    #[test]
    fn follows_quote_then_tick() {
        let mut t = Tracker::default();
        let trade = |t: &mut Tracker, price: f64, flags: u16| {
            let mut m = UsStockSipMsg {
                kind: KIND_TRADE,
                bid: price,
                flags,
                ..Default::default()
            };
            t.apply(&mut m);
            (m.inferred_side, m.side_basis)
        };
        let quote = |t: &mut Tracker, bid: f64, ask: f64| {
            let mut m = UsStockSipMsg {
                kind: KIND_QUOTE,
                bid,
                ask,
                ..Default::default()
            };
            t.apply(&mut m);
            assert_eq!((m.inferred_side, m.side_basis), (0, 0));
        };
        // Nothing known, then the tick rule alone; equal prices keep the last direction.
        assert_eq!(trade(&mut t, 10.0, 0), (NONE, 0));
        assert_eq!(trade(&mut t, 10.0, 0), (NONE, 0));
        assert_eq!(trade(&mut t, 10.01, 0), (BUY, BY_TICK));
        assert_eq!(trade(&mut t, 10.01, 0), (BUY, BY_TICK));
        assert_eq!(trade(&mut t, 10.0, 0), (SELL, BY_TICK));
        // The quote decides against the tick; the midpoint falls back to it.
        quote(&mut t, 10.0, 10.02);
        assert_eq!(trade(&mut t, 10.02, FLAG_ODD_LOT), (BUY, BY_QUOTE));
        assert_eq!(trade(&mut t, 10.0101, 0), (BUY, BY_QUOTE));
        assert_eq!(trade(&mut t, 10.0099, 0), (SELL, BY_QUOTE));
        assert_eq!(trade(&mut t, 10.01, 0), (BUY, BY_TICK));
        // Skipped trades are not judged and do not move the tick reference.
        for flags in [FLAG_OFF_EXCHANGE, FLAG_IRREGULAR] {
            assert_eq!(trade(&mut t, 9.0, flags), (NONE, 0));
        }
        assert_eq!(trade(&mut t, 10.01, 0), (BUY, BY_TICK));
        // Withdrawn and crossed quotes leave the tick rule.
        t.quote_gone();
        assert_eq!(trade(&mut t, 10.0, 0), (SELL, BY_TICK));
        quote(&mut t, 10.03, 10.02);
        assert_eq!(trade(&mut t, 10.1, 0), (BUY, BY_TICK));
        // A locked market still has a midpoint.
        quote(&mut t, 10.2, 10.2);
        assert_eq!(trade(&mut t, 10.15, 0), (SELL, BY_QUOTE));
    }
}
