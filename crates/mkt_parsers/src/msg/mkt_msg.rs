use anyhow::{bail, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};

#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum MktMsgType {
    TimeSignal = 1111, //btc的Partial Book Depth 100ms 推送一次，作为collect的信号
    TradeInfo = 1001,
    OrderBookInc = 1005,
    TpReset = 1009,
    Kline = 1010,
    MarkPrice = 1011,
    IndexPrice = 1012,
    LiquidationOrder = 1013,
    FundingRate = 1014,
    AskBidSpread = 1015, // 买卖价差（最优买卖价）
    OpenInterest = 1016,
    UsStockSip = 1020, // mkt_us_sip::msg::UsStockSipMsg
    FactorValue = 2001,
    PairMmResample = 3001,
    TradeFlowFeature = 3002,
    TradeNotionalKll = 3003,
    Feature = 4101,
    Model = 4102,
    Error = 2222,
}

pub const PAIRMM_RESAMPLE_MAX_VALUES: usize = 512;
pub const FEATURE_MSG_TYPE: u32 = MktMsgType::Feature as u32;
pub const MODEL_MSG_TYPE: u32 = MktMsgType::Model as u32;

pub const MODEL_STATUS_OK: u8 = 0;
pub const MODEL_STATUS_BAD_DIM: u8 = 1;
pub const MODEL_STATUS_INFER_ERR: u8 = 2;
pub const MODEL_STATUS_DECODE_ERR: u8 = 3;

#[inline]
fn put_symbol_header(buf: &mut BytesMut, msg_type: MktMsgType, symbol: &str) {
    buf.put_u32_le(msg_type as u32);
    buf.put_u32_le(symbol.len() as u32);
    buf.put(symbol.as_bytes());
}

#[inline]
pub fn ask_bid_spread_msg_bytes_borrowed(
    symbol: &str,
    timestamp: i64,
    bid_price: f64,
    bid_amount: f64,
    ask_price: f64,
    ask_amount: f64,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 32);
    put_symbol_header(&mut buf, MktMsgType::AskBidSpread, symbol);
    buf.put_i64_le(timestamp);
    buf.put_f64_le(bid_price);
    buf.put_f64_le(bid_amount);
    buf.put_f64_le(ask_price);
    buf.put_f64_le(ask_amount);
    buf.freeze()
}

#[inline]
pub fn trade_msg_bytes_borrowed(
    symbol: &str,
    id: i64,
    timestamp: i64,
    side: char,
    price: f64,
    amount: f64,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 8 + 1 + 7 + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::TradeInfo, symbol);
    buf.put_i64_le(id);
    buf.put_i64_le(timestamp);
    buf.put_u8(side as u8);
    buf.put_slice(&[0u8; 7]);
    buf.put_f64_le(price);
    buf.put_f64_le(amount);
    buf.freeze()
}

#[inline]
pub fn kline_msg_bytes_borrowed(
    symbol: &str,
    open_price: f64,
    high_price: f64,
    low_price: f64,
    close_price: f64,
    volume: f64,
    timestamp: i64,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 5 * 8 + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::Kline, symbol);
    buf.put_f64_le(open_price);
    buf.put_f64_le(high_price);
    buf.put_f64_le(low_price);
    buf.put_f64_le(close_price);
    buf.put_f64_le(volume);
    buf.put_i64_le(timestamp);
    buf.put_u64_le(0);
    buf.freeze()
}

#[inline]
pub fn mark_price_msg_bytes_borrowed(symbol: &str, mark_price: f64, timestamp: i64) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::MarkPrice, symbol);
    buf.put_f64_le(mark_price);
    buf.put_i64_le(timestamp);
    buf.freeze()
}

#[inline]
pub fn index_price_msg_bytes_borrowed(symbol: &str, index_price: f64, timestamp: i64) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::IndexPrice, symbol);
    buf.put_f64_le(index_price);
    buf.put_i64_le(timestamp);
    buf.freeze()
}

#[inline]
pub fn funding_rate_msg_bytes_borrowed(
    symbol: &str,
    funding_rate: f64,
    next_funding_time: i64,
    timestamp: i64,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::FundingRate, symbol);
    buf.put_f64_le(funding_rate);
    buf.put_i64_le(next_funding_time);
    buf.put_i64_le(timestamp);
    buf.freeze()
}

#[inline]
pub fn liquidation_msg_bytes_borrowed(
    symbol: &str,
    liquidation_side: char,
    executed_qty: f64,
    price: f64,
    timestamp: i64,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + 4 + symbol.len() + 1 + 8 + 8 + 8);
    put_symbol_header(&mut buf, MktMsgType::LiquidationOrder, symbol);
    buf.put_u8(liquidation_side as u8);
    buf.put_f64_le(executed_qty);
    buf.put_f64_le(price);
    buf.put_i64_le(timestamp);
    buf.freeze()
}

#[inline]
#[allow(clippy::too_many_arguments)]
pub fn inc_msg_bytes_borrowed(
    symbol: &str,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    is_last: bool,
    chunk_index: u8,
    bids_count: u32,
    asks_count: u32,
    bids: impl IntoIterator<Item = Level>,
    asks: impl IntoIterator<Item = Level>,
) -> Bytes {
    let levels_size = (bids_count + asks_count) as usize * std::mem::size_of::<Level>();
    let mut buf =
        BytesMut::with_capacity(4 + 4 + symbol.len() + 8 + 8 + 8 + 1 + 7 + 4 + 4 + levels_size);
    put_symbol_header(&mut buf, MktMsgType::OrderBookInc, symbol);
    buf.put_i64_le(first_update_id);
    buf.put_i64_le(final_update_id);
    buf.put_i64_le(timestamp);
    buf.put_u8(if is_snapshot { 1 } else { 0 });
    buf.put_u8(if is_last { 1 } else { 0 });
    buf.put_u8(chunk_index);
    buf.put_slice(&[0u8; 5]);
    buf.put_u32_le(bids_count);
    buf.put_u32_le(asks_count);
    for level in bids {
        buf.put_f64_le(level.price);
        buf.put_f64_le(level.amount);
    }
    for level in asks {
        buf.put_f64_le(level.price);
        buf.put_f64_le(level.amount);
    }
    buf.freeze()
}

#[inline]
pub fn signal_msg_bytes(source: SignalSource, timestamp: i64) -> Bytes {
    let mut buf = BytesMut::with_capacity(16);
    buf.put_u32_le(MktMsgType::TimeSignal as u32);
    buf.put_u32_le(source as u32);
    buf.put_i64_le(timestamp);
    buf.freeze()
}

#[allow(dead_code)]
pub struct MktMsg {
    pub msg_type: MktMsgType,
    pub msg_length: u32,
    pub data: Bytes,
}

#[repr(u32)]
#[derive(Debug, Clone, Copy)]
pub enum SignalSource {
    Ipc = 1,
    Tcp = 2,
}

pub struct SignalMsg {
    pub msg_type: MktMsgType,
    pub source: SignalSource,
    pub timestamp: i64,
}

pub struct KlineMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub open_price: f64,
    pub high_price: f64,
    pub low_price: f64,
    pub close_price: f64,
    pub volume: f64,
    pub timestamp: i64,
    pub count: u64,
}

pub struct FundingRateMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub funding_rate: f64, // 当前资金费率
    pub next_funding_time: i64,
    pub timestamp: i64,
}

pub struct FactorValueMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub factor_indices: Vec<u16>,
    pub factor_values: Vec<f64>,
    pub factor_ready_flags: Vec<bool>,
}

#[derive(Debug, Clone)]
pub struct PairMmResampleMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub venue: u8,
    pub values: Vec<f64>,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeatureStatus {
    AllReady = 0,
    WarmingUp = 1,
    MissingDepth = 2,
    Reload = 3,
}

impl FeatureStatus {
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::AllReady,
            1 => Self::WarmingUp,
            2 => Self::MissingDepth,
            3 => Self::Reload,
            _ => Self::WarmingUp,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FeatureMsg {
    pub msg_type: u32,
    pub symbol_length: u32,
    pub symbol: String,
    pub ts_ms: i64,
    pub status: u8,
    pub feature_dim: u16,
    pub features: Vec<f64>,
}

#[derive(Debug, Clone)]
pub struct ModelMsg {
    pub msg_type: u32,
    pub symbol_length: u32,
    pub symbol: String,
    pub ts_in_ms: i64,
    pub ts_out_ms: i64,
    pub seq_no: u64,
    pub score: f64,
    pub score_quantile: Option<f64>,
    pub score_ready: bool,
    /// Exact rolling thresholds for raw-score decisions. A producer that does
    /// not publish threshold decisions leaves both fields as `None`.
    pub score_long_threshold: Option<f64>,
    pub score_short_threshold: Option<f64>,
    /// Optional directional filter inputs and their exact rolling thresholds.
    /// CTA uses long `value >= threshold` and short `value <= threshold`.
    pub filter_long_value: Option<f64>,
    pub filter_long_threshold: Option<f64>,
    pub filter_short_value: Option<f64>,
    pub filter_short_threshold: Option<f64>,
    /// Strategy-neutral percentile ranks for directional filter values.
    /// Subscribers compare these ranks against their own configured quantiles.
    pub filter_long_quantile: Option<f64>,
    pub filter_short_quantile: Option<f64>,
    pub filter_ready: bool,
    pub status: u8,
    pub feature_dim: u16,
    pub factor_indices: Vec<u16>,
    pub factor_values: Vec<f32>,
}

const MODEL_FILTER_QUANTILES_MAGIC: u32 = u32::from_le_bytes(*b"NQP1");

#[allow(dead_code)]
impl FundingRateMsg {
    /// 从字节数组获取symbol的引用（零拷贝）
    #[inline]
    pub fn get_symbol(data: &[u8]) -> &str {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        std::str::from_utf8(&data[8..8 + symbol_length]).unwrap()
    }

    /// 获取funding_rate（零拷贝）
    #[inline]
    pub fn get_funding_rate(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length; // header + symbol

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取next_funding_time（零拷贝）
    #[inline]
    pub fn get_next_funding_time(data: &[u8]) -> i64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 8; // header + symbol + funding_rate

        i64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取timestamp（零拷贝）
    #[inline]
    pub fn get_timestamp(data: &[u8]) -> i64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 16; // header + symbol + funding_rate + next_funding_time

        i64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }
}

pub struct MarkPriceMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub mark_price: f64,
    pub timestamp: i64,
}

pub struct IndexPriceMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub index_price: f64,
    pub timestamp: i64,
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct AskBidSpreadMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub timestamp: i64, // 时间戳 µs（spread_pbs 已统一升精度）；币安现货 bookTicker 缺 E/T 时为 0
    pub bid_price: f64, // 最优买价
    pub bid_amount: f64, // 最优买量
    pub ask_price: f64, // 最优卖价
    pub ask_amount: f64, // 最优卖量
}

#[allow(dead_code)]
impl AskBidSpreadMsg {
    /// Create an ask/bid spread message
    pub fn create(
        symbol: String,
        timestamp: i64,
        bid_price: f64,
        bid_amount: f64,
        ask_price: f64,
        ask_amount: f64,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::AskBidSpread,
            symbol_length,
            symbol,
            timestamp,
            bid_price,
            bid_amount,
            ask_price,
            ask_amount,
        }
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + timestamp(8) + 4*f64(32)
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 32;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write data
        buf.put_i64_le(self.timestamp);
        buf.put_f64_le(self.bid_price);
        buf.put_f64_le(self.bid_amount);
        buf.put_f64_le(self.ask_price);
        buf.put_f64_le(self.ask_amount);

        buf.freeze()
    }

    /// 从字节数组获取symbol的引用（零拷贝）
    #[inline]
    pub fn get_symbol(data: &[u8]) -> &str {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        std::str::from_utf8(&data[8..8 + symbol_length]).unwrap()
    }

    /// 获取timestamp（零拷贝）
    #[inline]
    pub fn get_timestamp(data: &[u8]) -> i64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length;

        i64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取bid_price（零拷贝）
    #[inline]
    pub fn get_bid_price(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 8; // header + symbol + timestamp

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取bid_amount（零拷贝）
    #[inline]
    pub fn get_bid_amount(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 16; // header + symbol + timestamp + bid_price

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取ask_price（零拷贝）
    #[inline]
    pub fn get_ask_price(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 24; // header + symbol + timestamp + bid_price + bid_amount

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取ask_amount（零拷贝）
    #[inline]
    pub fn get_ask_amount(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 32; // header + symbol + timestamp + bid_price + bid_amount + ask_price

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }
}

/// 对永续合约来说, 币安的预估结算没有意义，不需要考虑Estimated Settle Price字段
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct Level {
    pub price: f64,
    pub amount: f64,
}

impl Level {
    pub fn new(price_str: &str, amount_str: &str) -> Self {
        let price = price_str.parse::<f64>().unwrap_or(0.0);
        let amount = amount_str.parse::<f64>().unwrap_or(0.0);
        Self { price, amount }
    }

    pub fn from_values(price: f64, amount: f64) -> Self {
        Self { price, amount }
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct IncMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub first_update_id: i64,
    pub final_update_id: i64,
    pub timestamp: i64,
    // 8字节对齐的字段
    pub is_snapshot: bool,
    // 在Rust中，我们使用数组来表示padding，padding[0] 表示 is_last
    pub padding: [u8; 7],
    pub bids_count: u32,
    pub asks_count: u32,
    // 存储所有档位数据，bids在前，asks在后
    pub levels: Vec<Level>,
}

impl IncMsg {
    /// Create an incremental orderbook message
    pub fn create(
        symbol: String,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids_count: u32,
        asks_count: u32,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        let total_levels = (bids_count + asks_count) as usize;
        let levels = vec![Level::from_values(0.0, 0.0); total_levels];
        let mut padding = [0u8; 7];
        padding[0] = 1; // 默认为最后一条

        Self {
            msg_type: MktMsgType::OrderBookInc,
            symbol_length,
            symbol,
            first_update_id,
            final_update_id,
            timestamp,
            is_snapshot,
            padding,
            bids_count,
            asks_count,
            levels,
        }
    }

    /// 获取 is_last 标志
    pub fn is_last(&self) -> bool {
        self.padding[0] != 0
    }

    /// 设置 is_last 标志
    pub fn set_is_last(&mut self, is_last: bool) {
        self.padding[0] = if is_last { 1 } else { 0 };
    }

    /// 获取 chunk_index（分片索引）
    pub fn chunk_index(&self) -> u8 {
        self.padding[1]
    }

    /// 设置 chunk_index（分片索引）
    pub fn set_chunk_index(&mut self, index: u8) {
        self.padding[1] = index;
    }

    /// Set a bid level
    pub fn set_bid_level(&mut self, index: usize, level: Level) {
        if index < self.bids_count as usize && index < self.levels.len() {
            self.levels[index] = level;
        }
    }

    /// Set an ask level  
    pub fn set_ask_level(&mut self, index: usize, level: Level) {
        let ask_start = self.bids_count as usize;
        let ask_index = ask_start + index;
        if index < self.asks_count as usize && ask_index < self.levels.len() {
            self.levels[ask_index] = level;
        }
    }

    /// Convert message to bytes (C++ compatible layout)
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size:
        // msg_type(4) + symbol_length(4) + symbol + first_update_id(8) + final_update_id(8) + timestamp(8) +
        // is_snapshot(1) + padding(7, padding[0] 为 is_last) + bids_count(4) + asks_count(4) + levels(levels.len() * 16)
        let levels_size = self.levels.len() * std::mem::size_of::<Level>();
        let total_size =
            4 + 4 + self.symbol_length as usize + 8 + 8 + 8 + 1 + 7 + 4 + 4 + levels_size;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write orderbook data
        buf.put_i64_le(self.first_update_id);
        buf.put_i64_le(self.final_update_id);
        buf.put_i64_le(self.timestamp);

        // Write is_snapshot and padding (padding[0] stores is_last)
        buf.put_u8(if self.is_snapshot { 1 } else { 0 });
        buf.put(&self.padding[..]); // 7 bytes padding

        // Write counts
        buf.put_u32_le(self.bids_count);
        buf.put_u32_le(self.asks_count);

        // Write levels (price and amount pairs, 16 bytes each)
        for level in &self.levels {
            buf.put_f64_le(level.price);
            buf.put_f64_le(level.amount);
        }

        buf.freeze()
    }

    /// Get the total size of the message
    #[allow(dead_code)]
    pub fn size(&self) -> usize {
        4 + 4 + self.symbol_length as usize + 8 + 8 + 8 + 8 + 4 + 4 + (self.levels.len() * 16)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct TradeMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub id: i64,
    /// Exchange timestamp. Legacy JSON producers may write milliseconds; SBE producers write microseconds.
    pub timestamp: i64,
    // 8字节对齐的字段
    pub side: char,
    // 在Rust中，我们使用数组来表示padding
    pub padding: [u8; 7],
    pub price: f64,
    pub amount: f64,
}

pub struct LiquidationMsg {
    pub msg_type: MktMsgType,
    pub symbol_length: u32,
    pub symbol: String,
    pub liquidation_side: char,
    pub executed_qty: f64,
    pub price: f64,
    pub timestamp: i64,
}

impl TradeMsg {
    /// Create a trade message with proper byte alignment
    pub fn create(
        symbol: String,
        id: i64,
        timestamp: i64,
        side: char,
        price: f64,
        amount: f64,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::TradeInfo,
            symbol_length,
            symbol,
            id,
            timestamp,
            side,
            padding: [0u8; 7], // 7字节填充，确保8字节对齐
            price,
            amount,
        }
    }

    /// Convert message to bytes with proper alignment
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size:
        // msg_type(4) + symbol_length(4) + symbol + id(8) + timestamp(8) +
        // side(1) + padding(7) + price(8) + amount(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 8 + 1 + 7 + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write trade data
        buf.put_i64_le(self.id);
        buf.put_i64_le(self.timestamp);

        // Write side with 8-byte alignment (side + 7 bytes padding)
        buf.put_u8(self.side as u8);
        buf.put(&self.padding[..]); // 7 bytes padding

        // Write price and amount (both 8 bytes, naturally aligned)
        buf.put_f64_le(self.price);
        buf.put_f64_le(self.amount);

        buf.freeze()
    }

    /// Get the total aligned size of the message
    #[allow(dead_code)]
    pub fn aligned_size(&self) -> usize {
        4 + 4 + self.symbol_length as usize + 8 + 8 + 8 + 8 + 8 // Last 8 includes side+padding as one 8-byte unit
    }
}

impl LiquidationMsg {
    /// Create a liquidation message
    pub fn create(
        symbol: String,
        liquidation_side: char,
        executed_qty: f64,
        price: f64,
        timestamp: i64,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::LiquidationOrder,
            symbol_length,
            symbol,
            liquidation_side,
            executed_qty,
            price,
            timestamp,
        }
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + liquidation_side(1) + executed_qty(8) + price(8) + timestamp(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 1 + 8 + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write liquidation data
        buf.put_u8(self.liquidation_side as u8);
        buf.put_f64_le(self.executed_qty);
        buf.put_f64_le(self.price);
        buf.put_i64_le(self.timestamp);

        buf.freeze()
    }
}

impl SignalMsg {
    /// 创建一个时间信号消息
    pub fn create(src: SignalSource, tp: i64) -> Self {
        Self {
            msg_type: MktMsgType::TimeSignal,
            source: src,
            timestamp: tp,
        }
    }
    /// 将消息转换为字节数组
    pub fn to_bytes(&self) -> Bytes {
        signal_msg_bytes(self.source, self.timestamp)
    }
}

#[allow(dead_code)]
#[inline]
pub fn get_msg_type(data: &[u8]) -> MktMsgType {
    let msg_type_u32 = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);

    // 转换为枚举类型，未知类型返回 TpReset 作为默认值
    match msg_type_u32 {
        1111 => MktMsgType::TimeSignal,
        1001 => MktMsgType::TradeInfo,
        1005 => MktMsgType::OrderBookInc,
        1009 => MktMsgType::TpReset,
        1010 => MktMsgType::Kline,
        1011 => MktMsgType::MarkPrice,
        1012 => MktMsgType::IndexPrice,
        1013 => MktMsgType::LiquidationOrder,
        1014 => MktMsgType::FundingRate,
        1015 => MktMsgType::AskBidSpread,
        1016 => MktMsgType::OpenInterest,
        2001 => MktMsgType::FactorValue,
        3001 => MktMsgType::PairMmResample,
        3002 => MktMsgType::TradeFlowFeature,
        3003 => MktMsgType::TradeNotionalKll,
        4101 => MktMsgType::Feature,
        4102 => MktMsgType::Model,
        _ => MktMsgType::TpReset, // 默认值
    }
}

impl KlineMsg {
    /// Create a kline message
    pub fn create(
        symbol: String,
        open_price: f64,
        high_price: f64,
        low_price: f64,
        close_price: f64,
        volume: f64,
        timestamp: i64,
    ) -> Self {
        Self::create_with_count(
            symbol,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            timestamp,
            0,
        )
    }

    /// Create a kline message with trade count
    pub fn create_with_count(
        symbol: String,
        open_price: f64,
        high_price: f64,
        low_price: f64,
        close_price: f64,
        volume: f64,
        timestamp: i64,
        count: u64,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::Kline,
            symbol_length,
            symbol,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            timestamp,
            count,
        }
    }

    /// Decode the counted candle format, including zero-padded spread_pbs IPC samples.
    pub fn from_bytes(mut data: &[u8]) -> Result<Self> {
        if data.len() < 8 || data.get_u32_le() != MktMsgType::Kline as u32 {
            bail!("invalid kline header");
        }
        let symbol_len = data.get_u32_le() as usize;
        if symbol_len == 0 || data.len().saturating_sub(symbol_len) < 7 * 8 {
            bail!("truncated kline symbol or body");
        }
        let (symbol, mut body) = data.split_at(symbol_len);
        Ok(Self::create_with_count(
            std::str::from_utf8(symbol)?.to_owned(),
            body.get_f64_le(),
            body.get_f64_le(),
            body.get_f64_le(),
            body.get_f64_le(),
            body.get_f64_le(),
            body.get_i64_le(),
            body.get_u64_le(),
        ))
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + 5*f64(8*5) + timestamp(8) + count(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 5 * 8 + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write OHLCV data
        buf.put_f64_le(self.open_price);
        buf.put_f64_le(self.high_price);
        buf.put_f64_le(self.low_price);
        buf.put_f64_le(self.close_price);
        buf.put_f64_le(self.volume);

        // Write timestamp
        buf.put_i64_le(self.timestamp);

        // Write trade count
        buf.put_u64_le(self.count);

        buf.freeze()
    }
}

impl FundingRateMsg {
    /// Create a funding rate message
    pub fn create(
        symbol: String,
        funding_rate: f64,
        next_funding_time: i64,
        timestamp: i64,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::FundingRate,
            symbol_length,
            symbol,
            funding_rate,
            next_funding_time,
            timestamp,
        }
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + funding_rate(8) + next_funding_time(8) + timestamp(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write funding rate data
        buf.put_f64_le(self.funding_rate);
        buf.put_i64_le(self.next_funding_time);
        buf.put_i64_le(self.timestamp);

        buf.freeze()
    }
}

impl FactorValueMsg {
    pub fn create(symbol: String, value: f64, timestamp_ms: i64, ready: bool) -> Self {
        Self::create_with_factor_index(symbol, value, timestamp_ms, ready, 0)
    }

    pub fn create_with_factor_index(
        symbol: String,
        value: f64,
        timestamp_ms: i64,
        ready: bool,
        factor_index: u16,
    ) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::FactorValue,
            symbol_length,
            symbol,
            timestamp_ms,
            factor_indices: vec![factor_index],
            factor_values: vec![value],
            factor_ready_flags: vec![ready],
        }
    }

    pub fn create_multi(
        symbol: String,
        timestamp_ms: i64,
        factor_indices: Vec<u16>,
        factor_values: Vec<f64>,
        factor_ready_flags: Vec<bool>,
    ) -> Result<Self> {
        let symbol_length = symbol.len() as u32;
        if factor_indices.is_empty() {
            bail!("FactorValueMsg factor list must not be empty");
        }
        if factor_indices.len() != factor_values.len()
            || factor_indices.len() != factor_ready_flags.len()
        {
            bail!(
                "FactorValueMsg shape mismatch: indices={} values={} ready_flags={}",
                factor_indices.len(),
                factor_values.len(),
                factor_ready_flags.len()
            );
        }
        if factor_indices.len() > u16::MAX as usize {
            bail!(
                "FactorValueMsg factor count {} exceeds max {}",
                factor_indices.len(),
                u16::MAX as usize
            );
        }

        Ok(Self {
            msg_type: MktMsgType::FactorValue,
            symbol_length,
            symbol,
            timestamp_ms,
            factor_indices,
            factor_values,
            factor_ready_flags,
        })
    }

    pub fn factor_index(&self) -> u16 {
        self.factor_indices.first().copied().unwrap_or(0)
    }

    pub fn factor_count(&self) -> usize {
        self.effective_factor_count()
    }

    pub fn factors(&self) -> impl Iterator<Item = (u16, f64, bool)> + '_ {
        self.factor_indices
            .iter()
            .copied()
            .zip(self.factor_values.iter().copied())
            .zip(self.factor_ready_flags.iter().copied())
            .map(|((idx, value), ready)| (idx, value, ready))
    }

    pub fn find_factor(&self, factor_index: u16) -> Option<(f64, bool)> {
        self.factors()
            .find(|(idx, _, _)| *idx == factor_index)
            .map(|(_, value, ready)| (value, ready))
    }

    pub fn to_bytes(&self) -> Bytes {
        // New layout:
        // msg_type(u32) | symbol_len(u32) | symbol | timestamp_ms(i64) | factor_count(u16)
        // | factor_count * [factor_index(u16) | value(f64) | ready(u8)]
        let factor_count = self.effective_factor_count();
        let symbol_bytes = self.symbol.as_bytes();
        let symbol_len = symbol_bytes.len();
        let total_size = 4 + 4 + symbol_len + 8 + 2 + factor_count * (2 + 8 + 1);
        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(symbol_len as u32);
        buf.put(symbol_bytes);
        buf.put_i64_le(self.timestamp_ms);
        buf.put_u16_le(factor_count as u16);
        for idx in 0..factor_count {
            buf.put_u16_le(self.factor_indices[idx]);
            buf.put_f64_le(self.factor_values[idx]);
            buf.put_u8(if self.factor_ready_flags[idx] { 1 } else { 0 });
        }

        buf.freeze()
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        if data.len() < 4 + 4 + 8 + 2 {
            bail!("FactorValueMsg too short: {}", data.len());
        }

        let mut cursor = Bytes::copy_from_slice(data);
        let msg_type = cursor.get_u32_le();
        if msg_type != MktMsgType::FactorValue as u32 {
            bail!(
                "invalid FactorValueMsg type {}, expected {}",
                msg_type,
                MktMsgType::FactorValue as u32
            );
        }

        let symbol_len = cursor.get_u32_le() as usize;
        if cursor.remaining() < symbol_len + 8 + 2 {
            bail!(
                "FactorValueMsg truncated before body: remaining={} need={}",
                cursor.remaining(),
                symbol_len + 8 + 2
            );
        }

        let symbol = String::from_utf8(cursor.copy_to_bytes(symbol_len).to_vec())?;
        let timestamp_ms = cursor.get_i64_le();
        let factor_count = cursor.get_u16_le() as usize;
        if factor_count == 0 {
            bail!("FactorValueMsg factor_count must be > 0");
        }
        let needed = factor_count * (2 + 8 + 1);
        if cursor.remaining() < needed {
            bail!(
                "FactorValueMsg truncated in factor payload: remaining={} need={} count={}",
                cursor.remaining(),
                needed,
                factor_count
            );
        }

        let mut factor_indices = Vec::with_capacity(factor_count);
        let mut factor_values = Vec::with_capacity(factor_count);
        let mut factor_ready_flags = Vec::with_capacity(factor_count);
        for _ in 0..factor_count {
            factor_indices.push(cursor.get_u16_le());
            factor_values.push(cursor.get_f64_le());
            factor_ready_flags.push(cursor.get_u8() != 0);
        }

        Ok(Self {
            msg_type: MktMsgType::FactorValue,
            symbol_length: symbol.len() as u32,
            symbol,
            timestamp_ms,
            factor_indices,
            factor_values,
            factor_ready_flags,
        })
    }

    fn effective_factor_count(&self) -> usize {
        self.factor_indices
            .len()
            .min(self.factor_values.len())
            .min(self.factor_ready_flags.len())
    }
}

impl PairMmResampleMsg {
    pub fn create(symbol: String, venue: u8, values: Vec<f64>) -> Result<Self> {
        if values.len() > PAIRMM_RESAMPLE_MAX_VALUES {
            bail!(
                "PairMmResampleMsg value count {} exceeds limit {}",
                values.len(),
                PAIRMM_RESAMPLE_MAX_VALUES
            );
        }
        let symbol_length = symbol.len() as u32;
        Ok(Self {
            msg_type: MktMsgType::PairMmResample,
            symbol_length,
            symbol,
            venue,
            values,
        })
    }

    pub fn with_len(symbol: String, venue: u8, n: usize) -> Result<Self> {
        if n > PAIRMM_RESAMPLE_MAX_VALUES {
            bail!(
                "PairMmResampleMsg value count {} exceeds limit {}",
                n,
                PAIRMM_RESAMPLE_MAX_VALUES
            );
        }
        let symbol_length = symbol.len() as u32;
        Ok(Self {
            msg_type: MktMsgType::PairMmResample,
            symbol_length,
            symbol,
            venue,
            values: vec![0.0; n],
        })
    }

    pub fn value_count(&self) -> usize {
        self.values.len()
    }

    pub fn to_bytes(&self) -> Result<Bytes> {
        if self.values.len() > PAIRMM_RESAMPLE_MAX_VALUES {
            bail!(
                "PairMmResampleMsg value count {} exceeds limit {}",
                self.values.len(),
                PAIRMM_RESAMPLE_MAX_VALUES
            );
        }
        let total_size = 4 + 4 + self.symbol_length as usize + 1 + self.values.len() * 8;
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);
        buf.put(self.symbol.as_bytes());
        buf.put_u8(self.venue);
        for v in &self.values {
            buf.put_f64_le(*v);
        }
        Ok(buf.freeze())
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        if data.len() < 9 {
            bail!("PairMmResampleMsg too short: {} < 9", data.len());
        }
        let mut cursor = Bytes::copy_from_slice(data);
        let msg_type = cursor.get_u32_le();
        if msg_type != MktMsgType::PairMmResample as u32 {
            bail!("invalid PairMmResampleMsg type: {}", msg_type);
        }
        let symbol_len = cursor.get_u32_le() as usize;
        if cursor.len() < symbol_len + 1 {
            bail!(
                "PairMmResampleMsg truncated before symbol: len={} need={}",
                cursor.len(),
                symbol_len + 1
            );
        }
        let symbol_bytes = cursor.copy_to_bytes(symbol_len);
        let symbol = String::from_utf8(symbol_bytes.to_vec())?;
        let symbol_length = symbol.len() as u32;
        let venue = cursor.get_u8();
        let remaining = cursor.len();
        if !remaining.is_multiple_of(8) {
            bail!(
                "PairMmResampleMsg payload misaligned: {} bytes remaining",
                remaining
            );
        }
        let count = remaining / 8;
        if count > PAIRMM_RESAMPLE_MAX_VALUES {
            bail!(
                "PairMmResampleMsg value count {} exceeds limit {}",
                count,
                PAIRMM_RESAMPLE_MAX_VALUES
            );
        }
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            values.push(cursor.get_f64_le());
        }
        Ok(Self {
            msg_type: MktMsgType::PairMmResample,
            symbol_length,
            symbol,
            venue,
            values,
        })
    }
}

impl FeatureMsg {
    pub fn create(symbol: String, ts_ms: i64, status: u8, features: Vec<f64>) -> Self {
        let symbol_length = symbol.len() as u32;
        let feature_dim = features.len() as u16;
        Self {
            msg_type: FEATURE_MSG_TYPE,
            symbol_length,
            symbol,
            ts_ms,
            status,
            feature_dim,
            features,
        }
    }

    /// Layout: msg_type(u32) | symbol_length(u32) | symbol | ts_ms(i64) | status(u8) | feature_dim(u16) | features(f64[])
    pub fn to_bytes(&self) -> Result<Bytes> {
        if self.msg_type != FEATURE_MSG_TYPE {
            bail!(
                "invalid FeatureMsg type {}, expected {}",
                self.msg_type,
                FEATURE_MSG_TYPE
            );
        }

        let feature_dim = self.features.len();
        if feature_dim > u16::MAX as usize {
            bail!("FeatureMsg feature_dim {} exceeds u16::MAX", feature_dim);
        }

        // 4(msg_type) + 4(symbol_length) + symbol + 8(ts_ms) + 1(status) + 2(feature_dim) + feature_dim*8
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 1 + 2 + feature_dim * 8;
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.msg_type);
        buf.put_u32_le(self.symbol_length);
        buf.put(self.symbol.as_bytes());
        buf.put_i64_le(self.ts_ms);
        buf.put_u8(self.status);
        buf.put_u16_le(feature_dim as u16);
        for value in &self.features {
            buf.put_f64_le(*value);
        }
        Ok(buf.freeze())
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        // min: 4 + 4 + 0(symbol) + 8 + 1 + 2 = 19
        if data.len() < 4 + 4 + 8 + 1 + 2 {
            bail!("FeatureMsg too short: {}", data.len());
        }

        let mut cursor = Bytes::copy_from_slice(data);
        let msg_type = cursor.get_u32_le();
        if msg_type != FEATURE_MSG_TYPE {
            bail!(
                "invalid FeatureMsg type {}, expected {}",
                msg_type,
                FEATURE_MSG_TYPE
            );
        }

        let symbol_len = cursor.get_u32_le() as usize;
        // need: symbol + 8(ts_ms) + 1(status) + 2(feature_dim)
        if cursor.remaining() < symbol_len + 8 + 1 + 2 {
            bail!(
                "FeatureMsg truncated before body: remaining={} need={}",
                cursor.remaining(),
                symbol_len + 8 + 1 + 2
            );
        }

        let symbol = String::from_utf8(cursor.copy_to_bytes(symbol_len).to_vec())?;
        let ts_ms = cursor.get_i64_le();
        let status = cursor.get_u8();
        let feature_dim = cursor.get_u16_le() as usize;

        if cursor.remaining() < feature_dim * 8 {
            bail!(
                "FeatureMsg feature payload too short: remaining={} need={}",
                cursor.remaining(),
                feature_dim * 8
            );
        }

        let mut features = Vec::with_capacity(feature_dim);
        for _ in 0..feature_dim {
            features.push(cursor.get_f64_le());
        }

        Ok(Self {
            msg_type,
            symbol_length: symbol.len() as u32,
            symbol,
            ts_ms,
            status,
            feature_dim: feature_dim as u16,
            features,
        })
    }
}

impl ModelMsg {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        symbol: String,
        ts_in_ms: i64,
        ts_out_ms: i64,
        seq_no: u64,
        score: f64,
        score_quantile: Option<f64>,
        score_ready: bool,
        status: u8,
        factor_indices: Vec<u16>,
        factor_values: Vec<f32>,
    ) -> Self {
        assert_eq!(
            factor_indices.len(),
            factor_values.len(),
            "factor_indices and factor_values must have the same length"
        );
        let symbol_length = symbol.len() as u32;
        let feature_dim = factor_indices.len() as u16;
        Self {
            msg_type: MODEL_MSG_TYPE,
            symbol_length,
            symbol,
            ts_in_ms,
            ts_out_ms,
            seq_no,
            score,
            score_quantile,
            score_ready,
            score_long_threshold: None,
            score_short_threshold: None,
            filter_long_value: None,
            filter_long_threshold: None,
            filter_short_value: None,
            filter_short_threshold: None,
            filter_long_quantile: None,
            filter_short_quantile: None,
            filter_ready: false,
            status,
            feature_dim,
            factor_indices,
            factor_values,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_decision_context(
        mut self,
        score_long_threshold: Option<f64>,
        score_short_threshold: Option<f64>,
        filter_long_value: Option<f64>,
        filter_long_threshold: Option<f64>,
        filter_short_value: Option<f64>,
        filter_short_threshold: Option<f64>,
        filter_ready: bool,
    ) -> Self {
        self.score_long_threshold = score_long_threshold;
        self.score_short_threshold = score_short_threshold;
        self.filter_long_value = filter_long_value;
        self.filter_long_threshold = filter_long_threshold;
        self.filter_short_value = filter_short_value;
        self.filter_short_threshold = filter_short_threshold;
        self.filter_ready = filter_ready;
        self
    }

    pub fn with_filter_quantiles(
        mut self,
        filter_long_quantile: Option<f64>,
        filter_short_quantile: Option<f64>,
    ) -> Self {
        self.filter_long_quantile = filter_long_quantile;
        self.filter_short_quantile = filter_short_quantile;
        self
    }

    pub fn to_bytes(&self) -> Result<Bytes> {
        if self.msg_type != MODEL_MSG_TYPE {
            bail!(
                "invalid ModelMsg type {}, expected {}",
                self.msg_type,
                MODEL_MSG_TYPE
            );
        }

        let dim = self.feature_dim as usize;
        let total_size = 4
            + 4
            + self.symbol_length as usize
            + 8
            + 8
            + 8
            + 8
            + 1
            + 7
            + 2
            + dim * 2
            + dim * 4
            + 8
            + 1
            + 8 * 6
            + 1
            + 4
            + 8 * 2;
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.msg_type);
        buf.put_u32_le(self.symbol_length);
        buf.put(self.symbol.as_bytes());
        buf.put_i64_le(self.ts_in_ms);
        buf.put_i64_le(self.ts_out_ms);
        buf.put_u64_le(self.seq_no);
        buf.put_f64_le(self.score);
        buf.put_u8(self.status);
        buf.put_slice(&[0u8; 7]);
        // new fields: feature_dim + factor_indices + factor_values
        buf.put_u16_le(self.feature_dim);
        for &idx in &self.factor_indices {
            buf.put_u16_le(idx);
        }
        for &val in &self.factor_values {
            buf.put_f32_le(val);
        }
        buf.put_f64_le(self.score_quantile.unwrap_or(f64::NAN));
        buf.put_u8(if self.score_ready { 1 } else { 0 });
        for value in [
            self.score_long_threshold,
            self.score_short_threshold,
            self.filter_long_value,
            self.filter_long_threshold,
            self.filter_short_value,
            self.filter_short_threshold,
        ] {
            buf.put_f64_le(value.unwrap_or(f64::NAN));
        }
        buf.put_u8(if self.filter_ready { 1 } else { 0 });
        buf.put_u32_le(MODEL_FILTER_QUANTILES_MAGIC);
        buf.put_f64_le(self.filter_long_quantile.unwrap_or(f64::NAN));
        buf.put_f64_le(self.filter_short_quantile.unwrap_or(f64::NAN));
        Ok(buf.freeze())
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        // minimum: header + at least feature_dim(u16)
        if data.len() < 4 + 4 + 8 + 8 + 8 + 8 + 1 + 7 + 2 {
            bail!("ModelMsg too short: {}", data.len());
        }

        let mut cursor = Bytes::copy_from_slice(data);
        let msg_type = cursor.get_u32_le();
        if msg_type != MODEL_MSG_TYPE {
            bail!(
                "invalid ModelMsg type {}, expected {}",
                msg_type,
                MODEL_MSG_TYPE
            );
        }

        let symbol_len = cursor.get_u32_le() as usize;
        if cursor.remaining() < symbol_len + 8 + 8 + 8 + 8 + 1 + 7 + 2 {
            bail!(
                "ModelMsg truncated before body: remaining={} need={}",
                cursor.remaining(),
                symbol_len + 8 + 8 + 8 + 8 + 1 + 7 + 2
            );
        }

        let symbol = String::from_utf8(cursor.copy_to_bytes(symbol_len).to_vec())?;
        let ts_in_ms = cursor.get_i64_le();
        let ts_out_ms = cursor.get_i64_le();
        let seq_no = cursor.get_u64_le();
        let score = cursor.get_f64_le();
        let status = cursor.get_u8();
        cursor.advance(7);

        let feature_dim = cursor.get_u16_le() as usize;
        let needed = feature_dim * 2 + feature_dim * 4 + 8 + 1 + 8 * 6 + 1;
        if cursor.remaining() < needed {
            bail!(
                "ModelMsg truncated in feature/quantile/ready payload: remaining={} need={} dim={}",
                cursor.remaining(),
                needed,
                feature_dim
            );
        }

        let mut factor_indices = Vec::with_capacity(feature_dim);
        for _ in 0..feature_dim {
            factor_indices.push(cursor.get_u16_le());
        }
        let mut factor_values = Vec::with_capacity(feature_dim);
        for _ in 0..feature_dim {
            factor_values.push(cursor.get_f32_le());
        }

        let raw = cursor.get_f64_le();
        let score_quantile = (raw.is_finite() && (0.0..=1.0).contains(&raw)).then_some(raw);
        let score_ready = cursor.get_u8() != 0;
        let mut read_optional = || {
            let value = cursor.get_f64_le();
            value.is_finite().then_some(value)
        };
        let score_long_threshold = read_optional();
        let score_short_threshold = read_optional();
        let filter_long_value = read_optional();
        let filter_long_threshold = read_optional();
        let filter_short_value = read_optional();
        let filter_short_threshold = read_optional();
        let filter_ready = cursor.get_u8() != 0;
        let (filter_long_quantile, filter_short_quantile) = if cursor.remaining() >= 20
            && cursor.get_u32_le() == MODEL_FILTER_QUANTILES_MAGIC
        {
            let long_value = cursor.get_f64_le();
            let short_value = cursor.get_f64_le();
            (
                (long_value.is_finite() && (0.0..=1.0).contains(&long_value)).then_some(long_value),
                (short_value.is_finite() && (0.0..=1.0).contains(&short_value))
                    .then_some(short_value),
            )
        } else {
            (None, None)
        };

        Ok(Self {
            msg_type,
            symbol_length: symbol.len() as u32,
            symbol,
            ts_in_ms,
            ts_out_ms,
            seq_no,
            score,
            score_quantile,
            score_ready,
            score_long_threshold,
            score_short_threshold,
            filter_long_value,
            filter_long_threshold,
            filter_short_value,
            filter_short_threshold,
            filter_long_quantile,
            filter_short_quantile,
            filter_ready,
            status,
            feature_dim: feature_dim as u16,
            factor_indices,
            factor_values,
        })
    }
}

impl MarkPriceMsg {
    /// Create a mark price message
    pub fn create(symbol: String, mark_price: f64, timestamp: i64) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::MarkPrice,
            symbol_length,
            symbol,
            mark_price,
            timestamp,
        }
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + mark_price(8) + timestamp(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write mark price data
        buf.put_f64_le(self.mark_price);
        buf.put_i64_le(self.timestamp);

        buf.freeze()
    }

    /// 从字节数组获取symbol的引用（零拷贝）
    #[inline]
    pub fn get_symbol(data: &[u8]) -> &str {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        std::str::from_utf8(&data[8..8 + symbol_length]).unwrap()
    }

    /// 获取mark_price（零拷贝）
    #[inline]
    pub fn get_mark_price(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length; // header + symbol

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取timestamp（零拷贝）
    #[inline]
    pub fn get_timestamp(data: &[u8]) -> i64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 8; // header + symbol + mark_price

        i64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }
}

impl IndexPriceMsg {
    /// Create an index price message
    pub fn create(symbol: String, index_price: f64, timestamp: i64) -> Self {
        let symbol_length = symbol.len() as u32;
        Self {
            msg_type: MktMsgType::IndexPrice,
            symbol_length,
            symbol,
            index_price,
            timestamp,
        }
    }

    /// Convert message to bytes
    pub fn to_bytes(&self) -> Bytes {
        // Calculate total size: msg_type(4) + symbol_length(4) + symbol + index_price(8) + timestamp(8)
        let total_size = 4 + 4 + self.symbol_length as usize + 8 + 8;
        let mut buf = BytesMut::with_capacity(total_size);

        // Write header
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.symbol_length);

        // Write symbol
        buf.put(self.symbol.as_bytes());

        // Write index price data
        buf.put_f64_le(self.index_price);
        buf.put_i64_le(self.timestamp);

        buf.freeze()
    }

    /// 从字节数组获取symbol的引用（零拷贝）
    #[inline]
    pub fn get_symbol(data: &[u8]) -> &str {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        std::str::from_utf8(&data[8..8 + symbol_length]).unwrap()
    }

    /// 获取index_price（零拷贝）
    #[inline]
    pub fn get_index_price(data: &[u8]) -> f64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length; // header + symbol

        f64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }

    /// 获取timestamp（零拷贝）
    #[inline]
    pub fn get_timestamp(data: &[u8]) -> i64 {
        let symbol_length = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
        let offset = 8 + symbol_length + 8; // header + symbol + index_price

        i64::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ])
    }
}

impl MktMsg {
    /// 从bytes创建消息
    pub fn create(msg_type: MktMsgType, data: Bytes) -> Self {
        Self {
            msg_type,
            msg_length: data.len() as u32,
            data,
        }
    }
    /// 创建TP Reset消息
    pub fn tp_reset() -> Self {
        Self::create(MktMsgType::TpReset, Bytes::new())
    }

    pub fn to_bytes(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(8 + self.data.len());
        buf.put_u32_le(self.msg_type as u32);
        buf.put_u32_le(self.msg_length);
        buf.put(self.data.clone());
        buf.freeze()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_msg_roundtrip_preserves_score_quantile() {
        let msg = ModelMsg::create(
            "BTCUSDT".to_string(),
            100,
            200,
            3,
            0.42,
            Some(0.91),
            false,
            MODEL_STATUS_OK,
            vec![1, 7],
            vec![0.5, -0.25],
        )
        .with_decision_context(
            Some(0.4),
            Some(-0.4),
            Some(0.03),
            Some(0.02),
            Some(-0.04),
            Some(-0.03),
            true,
        )
        .with_filter_quantiles(Some(0.75), Some(0.25));

        let decoded = ModelMsg::from_bytes(msg.to_bytes().unwrap().as_ref()).unwrap();
        assert_eq!(decoded.symbol, "BTCUSDT");
        assert_eq!(decoded.score, 0.42);
        assert_eq!(decoded.score_quantile, Some(0.91));
        assert!(!decoded.score_ready);
        assert_eq!(decoded.score_long_threshold, Some(0.4));
        assert_eq!(decoded.score_short_threshold, Some(-0.4));
        assert_eq!(decoded.filter_long_value, Some(0.03));
        assert_eq!(decoded.filter_long_threshold, Some(0.02));
        assert_eq!(decoded.filter_short_value, Some(-0.04));
        assert_eq!(decoded.filter_short_threshold, Some(-0.03));
        assert_eq!(decoded.filter_long_quantile, Some(0.75));
        assert_eq!(decoded.filter_short_quantile, Some(0.25));
        assert!(decoded.filter_ready);
        assert_eq!(decoded.factor_indices, vec![1, 7]);
        assert_eq!(decoded.factor_values, vec![0.5, -0.25]);
    }

    #[test]
    fn model_msg_accepts_payload_without_filter_quantiles() {
        let msg = ModelMsg::create(
            "BTCUSDT".to_string(),
            100,
            200,
            3,
            0.42,
            Some(0.91),
            true,
            MODEL_STATUS_OK,
            vec![],
            vec![],
        );
        let encoded = msg.to_bytes().unwrap();
        let legacy_len = encoded.len() - 20;
        let decoded = ModelMsg::from_bytes(&encoded[..legacy_len]).unwrap();
        assert_eq!(decoded.filter_long_quantile, None);
        assert_eq!(decoded.filter_short_quantile, None);
    }

    #[test]
    fn model_msg_zero_padded_legacy_payload_has_no_filter_quantiles() {
        let msg = ModelMsg::create(
            "BTCUSDT".to_string(),
            100,
            200,
            3,
            0.42,
            Some(0.91),
            true,
            MODEL_STATUS_OK,
            vec![],
            vec![],
        );
        let encoded = msg.to_bytes().unwrap();
        let legacy_len = encoded.len() - 20;
        let mut padded = encoded[..legacy_len].to_vec();
        padded.resize(crate::msg::model_ipc::MODEL_PAYLOAD_MAX_BYTES, 0);
        let decoded = ModelMsg::from_bytes(&padded).unwrap();
        assert_eq!(decoded.filter_long_quantile, None);
        assert_eq!(decoded.filter_short_quantile, None);
    }

    #[test]
    fn borrowed_symbol_encoders_match_struct_bytes() {
        assert_eq!(
            ask_bid_spread_msg_bytes_borrowed("BTCUSDT", 11, 1.0, 2.0, 3.0, 4.0),
            AskBidSpreadMsg::create("BTCUSDT".to_string(), 11, 1.0, 2.0, 3.0, 4.0).to_bytes()
        );
        assert_eq!(
            trade_msg_bytes_borrowed("BTCUSDT", 12, 13, 'B', 4.0, 5.0),
            TradeMsg::create("BTCUSDT".to_string(), 12, 13, 'B', 4.0, 5.0).to_bytes()
        );
        assert_eq!(
            kline_msg_bytes_borrowed("BTCUSDT", 1.0, 2.0, 0.5, 1.5, 99.0, 14),
            KlineMsg::create("BTCUSDT".to_string(), 1.0, 2.0, 0.5, 1.5, 99.0, 14).to_bytes()
        );
        assert_eq!(
            mark_price_msg_bytes_borrowed("BTCUSDT", 25.0, 15),
            MarkPriceMsg::create("BTCUSDT".to_string(), 25.0, 15).to_bytes()
        );
        assert_eq!(
            index_price_msg_bytes_borrowed("BTCUSDT", 24.9, 16),
            IndexPriceMsg::create("BTCUSDT".to_string(), 24.9, 16).to_bytes()
        );
        assert_eq!(
            funding_rate_msg_bytes_borrowed("BTCUSDT", 0.0001, 17, 18),
            FundingRateMsg::create("BTCUSDT".to_string(), 0.0001, 17, 18).to_bytes()
        );
        assert_eq!(
            liquidation_msg_bytes_borrowed("BTCUSDT", 'S', 2.0, 3.0, 19),
            LiquidationMsg::create("BTCUSDT".to_string(), 'S', 2.0, 3.0, 19).to_bytes()
        );
        assert_eq!(
            signal_msg_bytes(SignalSource::Tcp, 23),
            SignalMsg::create(SignalSource::Tcp, 23).to_bytes()
        );

        let mut inc = IncMsg::create("BTCUSDT".to_string(), 20, 21, 22, true, 1, 2);
        inc.set_is_last(false);
        inc.set_chunk_index(3);
        inc.set_bid_level(0, Level::from_values(100.0, 1.0));
        inc.set_ask_level(0, Level::from_values(101.0, 2.0));
        inc.set_ask_level(1, Level::from_values(102.0, 3.0));
        assert_eq!(
            inc_msg_bytes_borrowed(
                "BTCUSDT",
                20,
                21,
                22,
                true,
                false,
                3,
                1,
                2,
                [Level::from_values(100.0, 1.0)],
                [
                    Level::from_values(101.0, 2.0),
                    Level::from_values(102.0, 3.0),
                ],
            ),
            inc.to_bytes()
        );
    }
}
