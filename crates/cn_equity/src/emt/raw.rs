//! Layout shared with `cpp/emt_l2_bridge.h`.

pub const SSE: u8 = 1;
pub const SZSE: u8 = 2;
pub const RECORD_SSE_TICK: u8 = 1;
pub const RECORD_SZSE_ORDER: u8 = 2;
pub const RECORD_SZSE_EXECUTION: u8 = 3;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct RawTick {
    pub seq: u64,
    pub buy_id: u64,
    pub sell_id: u64,
    pub quantity: u64,
    pub value: u64,
    pub exchange_time: u64,
    pub nic_ns: u64,
    pub recv_ns: i64,
    pub price: u32,
    pub channel: u16,
    pub market: u8,
    pub record: u8,
    pub tick_type: u8,
    pub side: u8,
    pub order_type: u8,
    pub security_type: u8,
    pub sub_security_type: u8,
    pub rebuilt: u8,
    pub symbol: [u8; 9],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct RawSnap {
    pub trades: u64,
    pub quantity: u64,
    pub value: u64,
    pub exchange_time: u64,
    pub nic_ns: u64,
    pub recv_ns: i64,
    pub bid_quantity: [u64; 10],
    pub ask_quantity: [u64; 10],
    pub bid_price: [u32; 10],
    pub ask_price: [u32; 10],
    pub pre_close: u32,
    pub open: u32,
    pub high: u32,
    pub low: u32,
    pub last: u32,
    pub close: u32,
    pub upper_limit: u32,
    pub lower_limit: u32,
    pub trading_date: u32,
    pub market: u8,
    pub status: u8,
    pub instrument_status: u8,
    pub security_type: u8,
    pub symbol: [u8; 9],
}
