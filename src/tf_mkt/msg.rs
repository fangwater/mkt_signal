use iceoryx2::prelude::ZeroCopySend;

pub const VERSION: u16 = 1;
pub const FACTORS: usize = 24;
pub const KIND_QUOTE: u8 = 1;
pub const KIND_TRADE: u8 = 2;

/// Replaces the previous quote of the same exchange millisecond.
pub const FLAG_SAME_MS: u16 = 1;
/// Local factors have their full 32-update history.
pub const FLAG_WARM: u16 = 2;
/// Exchange time moved backwards; factors are not valid.
pub const FLAG_LATE: u16 = 4;

/// One quote (with factors for the Binance perpetual) or one trade.
///
/// Times are microseconds. For trades `bid`/`bid_size` hold price and size and
/// `side` is 1 for an aggressive buy, -1 for a sell. Sizes are in base units.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct TfMsg {
    pub version: u16,
    pub flags: u16,
    pub asset: u16,
    pub kind: u8,
    pub venue: u8,
    pub side: i32,
    /// Bit i set when `factors[i]` is valid.
    pub factor_mask: u32,
    /// Per-process publication counter; a jump means the subscriber lost messages.
    pub seq: u64,
    pub symbol: [u8; 16],
    /// Matching-engine time; 0 when the venue does not send it (Binance spot quotes).
    pub match_us: i64,
    /// Time the venue pushed the message.
    pub send_us: i64,
    pub recv_us: i64,
    pub publish_us: i64,
    pub update_id: i64,
    pub bid: f64,
    pub bid_size: f64,
    pub ask: f64,
    pub ask_size: f64,
    pub factors: [f32; FACTORS],
}

// SAFETY: `repr(C)` plain data without pointers, references or drop glue.
unsafe impl ZeroCopySend for TfMsg {}

pub fn symbol_bytes(symbol: &str) -> [u8; 16] {
    let mut out = [0; 16];
    let n = symbol.len().min(16);
    out[..n].copy_from_slice(&symbol.as_bytes()[..n]);
    out
}
