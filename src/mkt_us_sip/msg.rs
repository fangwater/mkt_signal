use iceoryx2::prelude::ZeroCopySend;
use mkt_parsers::msg::mkt_msg::MktMsgType;

pub const KIND_QUOTE: u8 = 1;
pub const KIND_TRADE: u8 = 2;

/// Best bid is not below the best ask (locked or crossed markets).
pub const FLAG_LOCKED: u16 = 1;
/// Quote without the regular condition, or trade that does not set the last price
/// (late report, average price, official open/close, ...). Odd lots have their own flag.
pub const FLAG_IRREGULAR: u16 = 2;
pub const FLAG_ODD_LOT: u16 = 4;
/// Trade reported by a FINRA facility (dark pool or wholesaler), not by an exchange.
pub const FLAG_OFF_EXCHANGE: u16 = 8;

/// One consolidated US-equity quote (NBBO) or trade. The same 96 little-endian bytes
/// travel over IPC and ZMQ; fields are ordered so that there is no padding.
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(C)]
pub struct UsStockSipMsg {
    /// `MktMsgType::UsStockSip`
    pub msg_type: u32,
    pub kind: u8,
    /// ASCII: A = NYSE, B = other exchanges, C = Nasdaq listings.
    pub tape: u8,
    pub flags: u16,
    /// Publication counter of the process; a jump means lost messages.
    pub seq: u64,
    /// US ticker (`BRK.B`), padded with zeros.
    pub symbol: [u8; 16],
    /// Time in the feed, nanoseconds. Alpaca does not say whose clock it is.
    pub sip_ns: i64,
    /// Local receive time, microseconds.
    pub recv_us: i64,
    /// 0 for quotes.
    pub trade_id: i64,
    /// Best bid, or the trade price.
    pub bid: f64,
    /// Shares at the best bid, or traded.
    pub bid_size: f64,
    /// 0 for trades, like `ask_size` and `ask_exchange`.
    pub ask: f64,
    pub ask_size: f64,
    /// ASCII exchange code of the best bid, or of the trade.
    pub bid_exchange: u8,
    pub ask_exchange: u8,
    /// ASCII SIP condition codes as received, padded with zeros.
    pub conditions: [u8; 4],
    /// Our estimate, see `side`: ASCII `B`, `S` or `N` (not judged); 0 for quotes.
    pub inferred_side: u8,
    /// ASCII `Q` by the quote, `T` by the previous trade price; 0 when not judged.
    pub side_basis: u8,
}

pub const BYTES: usize = 96;
const _: () = assert!(size_of::<UsStockSipMsg>() == BYTES);

// SAFETY: `repr(C)` plain data without pointers, references or drop glue.
unsafe impl ZeroCopySend for UsStockSipMsg {}

impl Default for UsStockSipMsg {
    fn default() -> Self {
        Self {
            msg_type: MktMsgType::UsStockSip as u32,
            kind: 0,
            tape: 0,
            flags: 0,
            seq: 0,
            symbol: [0; 16],
            sip_ns: 0,
            recv_us: 0,
            trade_id: 0,
            bid: 0.0,
            bid_size: 0.0,
            ask: 0.0,
            ask_size: 0.0,
            bid_exchange: 0,
            ask_exchange: 0,
            conditions: [0; 4],
            inferred_side: 0,
            side_basis: 0,
        }
    }
}

impl UsStockSipMsg {
    pub fn as_bytes(&self) -> &[u8; BYTES] {
        // SAFETY: `repr(C)` plain data of exactly this size without padding.
        unsafe { &*std::ptr::from_ref(self).cast() }
    }

    /// ZMQ topic, `quote/AAPL/` or `trade/AAPL/`, written into `buf`.
    pub fn topic<'a>(&self, buf: &'a mut [u8; 23]) -> &'a [u8] {
        let n = self.symbol.iter().position(|b| *b == 0).unwrap_or(16);
        buf[..6].copy_from_slice(if self.kind == KIND_TRADE {
            b"trade/"
        } else {
            b"quote/"
        });
        buf[6..6 + n].copy_from_slice(&self.symbol[..n]);
        buf[6 + n] = b'/';
        &buf[..7 + n]
    }
}

/// `None` when the ticker does not fit.
pub fn symbol_bytes(symbol: &[u8]) -> Option<[u8; 16]> {
    let mut out = [0; 16];
    out.get_mut(..symbol.len())?.copy_from_slice(symbol);
    Some(out)
}
