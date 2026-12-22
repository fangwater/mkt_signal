use anyhow::Result;
use bytes::Bytes;
use mkt_parsers::binance::RawBook;
use serde_json::Value;

use mkt_parsers::msg::mkt_msg::Level;
use std::time::Duration;
use tokio_tungstenite_v030::tungstenite::{Message, Utf8Bytes};

/// 各家 spread 解析后的统一中间表示。
#[derive(Debug, Clone)]
pub struct BboFrame {
    /// 归一化后的 symbol（去 `-`/`-SWAP`、统一大写，例如 `BTCUSDT`）。
    pub symbol: String,
    /// 服务器时间戳，微秒（µs）。各 adapter 在解析点把交易所原生 ms 升精度到 us，
    /// 全链路下游（Quote.ts / TradingLeg.ts / OrderTimeStamp.mkt_t）统一 µs。
    /// 部分 venue 没有事件时间时（例如 Binance 现货 bookTicker 缺 `E/T`）填 0。
    pub ts_us: i64,
    /// 单 symbol 内的交易所顺序键。多数 venue 严格单调递增；没有原生
    /// BBO sequence 的 venue 通过 `bbo_dedup_policy()` 选择内容身份去重。
    /// 各 venue 字段各异：
    /// - OKex bbo-tbt:    `data[].seqId`
    /// - Binance depth5/bookTicker: `u`
    /// - Bybit  orderbook.1: `data.u`
    /// - Gate  *.book_ticker: `result.u`
    /// - Bitget books1:    `data[].seq` (字符串)
    pub seq_id: i64,
    /// True when this frame is a venue snapshot that may reset the global sequence baseline.
    /// Bybit can send a fresh snapshot with `u=1` after backend restart; the shared de-dup layer
    /// clears its high-water marks when such a snapshot moves below the previous `u`.
    pub reset_seq: bool,
    pub bid_price: f64,
    pub bid_amount: f64,
    pub ask_price: f64,
    pub ask_amount: f64,
}

/// Cross-leg BBO de-duplication semantics for a venue feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BboDedupPolicy {
    /// `BboFrame.seq_id` is strictly increasing within one symbol.
    MonotonicSequence,
    /// The venue has no monotonic sequence. De-duplicate the complete quote
    /// identity `(symbol, timestamp, bid px/sz, ask px/sz)` within a bounded window.
    RecentIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RawBboFrame<'a> {
    pub symbol: &'a str,
    pub timestamp_us: i64,
    pub seq_id: i64,
    pub reset_seq: bool,
    pub bid_price: f64,
    pub bid_amount: f64,
    pub ask_price: f64,
    pub ask_amount: f64,
}

/// Known binary adapters dispatch a frame once instead of probing every parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryChannel {
    Bbo,
    Trade,
    Incremental,
    Derivatives,
    Ignored,
}

/// 各家逐笔成交解析后的统一中间表示。
#[derive(Debug, Clone)]
pub struct TradeFrame {
    /// 归一化后的 symbol（去 `-`/`-SWAP`、统一大写，例如 `BTCUSDT`）。
    pub symbol: String,
    /// 交易所时间戳，微秒（us）。OKX SBE 使用 outTime 原样填入。
    pub timestamp_us: i64,
    /// Exchange trade time for OHLC buckets. May differ from the stream event time.
    pub match_time_us: i64,
    pub seq_id: i64,
    pub trade_id: i64,
    pub side: char,
    pub price: f64,
    pub amount: f64,
}

/// Cross-leg trade de-duplication semantics for a venue feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeDedupPolicy {
    /// `TradeFrame.seq_id` is strictly increasing within one symbol.
    MonotonicSequence,
    /// The venue has no monotonic sequence. De-duplicate the documented identity
    /// `(symbol, timestamp, trade_id)` within a bounded reconnect window.
    RecentIdentity,
}

/// Cross-leg order-book de-duplication semantics for snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrementalDedupPolicy {
    /// A snapshot may reset the sequence baseline (the existing CEX behavior).
    SnapshotCanReset,
    /// Snapshot ordering keys are monotonic and duplicate/older snapshots are dropped.
    MonotonicIncludingSnapshots,
    /// The venue has timestamped full books but no strict sequence. Reject
    /// older timestamps and de-duplicate the exact `(timestamp, bids, asks)`
    /// identity while accepting different books from the same millisecond.
    RecentSnapshotIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionAckPolicy {
    None,
    /// Hyperliquid acknowledges each public subscription by echoing its type and coin.
    HyperliquidTypeAndCoin,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RawTradeFrame<'a> {
    pub symbol: &'a str,
    pub timestamp_us: i64,
    /// Exchange trade time for OHLC buckets. May differ from the stream event time.
    pub match_time_us: i64,
    pub seq_id: i64,
    pub trade_id: i64,
    pub side: char,
    pub price: f64,
    pub amount: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RawIncrementalView<'a> {
    pub symbol: &'a str,
    pub timestamp_us: i64,
    pub seq_id: i64,
    pub prev_seq_id: i64,
    pub first_update_id: i64,
    pub final_update_id: i64,
    pub gap_check: bool,
    pub is_snapshot: bool,
    pub bids_raw: &'a [u8],
    pub asks_raw: &'a [u8],
    pub bids_count: usize,
    pub asks_count: usize,
}

pub enum RawIncremental<'a> {
    Parsed(RawBook<'a>),
    View(RawIncrementalView<'a>),
}

/// SBE incremental orderbook event decoded to the existing dat_pbs IncMsg semantics.
#[derive(Debug, Clone)]
pub enum IncrementalFrame {
    Book {
        symbol: String,
        timestamp: i64,
        seq_id: i64,
        prev_seq_id: i64,
        first_update_id: i64,
        final_update_id: i64,
        gap_check: bool,
        is_snapshot: bool,
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    SequenceOnly {
        symbol: String,
        timestamp: i64,
        seq_id: i64,
        prev_seq_id: i64,
    },
}

/// 心跳策略。`ws.rs` 按 `interval` 周期触发 `build()`，None 表示不主动 keepalive。
pub struct KeepaliveSpec {
    pub interval: Duration,
    pub build: Box<dyn Fn() -> Message>,
}

impl KeepaliveSpec {
    pub fn text(interval: Duration, payload: impl Into<String>) -> Self {
        // 预转换为 Utf8Bytes(引用计数 Bytes),每次心跳 clone 零分配。
        let s: Utf8Bytes = payload.into().into();
        Self {
            interval,
            build: Box::new(move || Message::Text(s.clone())),
        }
    }

    pub fn dynamic(interval: Duration, build: impl Fn() -> Message + 'static) -> Self {
        Self {
            interval,
            build: Box::new(build),
        }
    }
}

pub enum WsHeaders {
    Static(Vec<(String, String)>),
    PerHandshake(fn() -> Result<Vec<(String, String)>>),
}

impl Default for WsHeaders {
    fn default() -> Self {
        Self::Static(Vec::new())
    }
}

/// 单 venue 的连接 + 解析 + 心跳适配器。
///
/// `current_thread` runtime 下被 `Rc<dyn VenueAdapter>` 共享给两条 ws task，
/// 因此 trait 不要求 `Send`/`Sync`。
///
/// `parse_frame` 接收 `app.rs` 已经 `serde_json` 解析过的 `&Value`，
/// 避免双路竞速场景下同一帧被重复 `from_str`。BBO 走 emit callback，
/// 避免热路径为单条 frame 构造 `Vec<BboFrame>`。
/// 双路去重按 adapter 的 `bbo_dedup_policy()` 在 `process_frame` 内完成。
pub trait VenueAdapter {
    fn name(&self) -> &'static str;
    fn ws_url(&self) -> String;
    fn binary_channel(&self, _raw: &[u8]) -> Option<BinaryChannel> {
        None
    }
    fn parse_sbe_bbo<'a>(&self, _raw: &'a [u8]) -> Result<Option<mkt_parsers::sbe::Bbo<'a>>> {
        Ok(None)
    }
    fn normalize_sbe_symbol(&self, symbol: &str) -> String {
        symbol.to_ascii_uppercase()
    }
    fn ws_headers(&self) -> WsHeaders {
        WsHeaders::default()
    }
    fn build_subscribe(&self, symbols: &[String]) -> Vec<Value>;
    /// Split one main leg's subscribe messages across several connections. All
    /// connections of a leg share its source IP, handler and restart schedule.
    fn split_connections(&self, subscribe_msgs: Vec<Value>) -> Vec<Vec<Value>> {
        vec![subscribe_msgs]
    }
    fn build_trade_subscribe(&self, _symbols: &[String]) -> Vec<Value> {
        Vec::new()
    }
    fn build_incremental_subscribe(&self, _symbols: &[String]) -> Vec<Value> {
        Vec::new()
    }
    fn build_derivatives_subscribe(&self, _symbols: &[String]) -> Vec<Value> {
        Vec::new()
    }
    fn bbo_dedup_policy(&self) -> BboDedupPolicy {
        BboDedupPolicy::MonotonicSequence
    }
    fn trade_dedup_policy(&self) -> TradeDedupPolicy {
        TradeDedupPolicy::MonotonicSequence
    }
    fn incremental_dedup_policy(&self) -> IncrementalDedupPolicy {
        IncrementalDedupPolicy::SnapshotCanReset
    }
    fn subscription_ack_policy(&self) -> SubscriptionAckPolicy {
        SubscriptionAckPolicy::None
    }
    /// Whether a decoded-frame error invalidates the current WebSocket session.
    ///
    /// Most legacy adapters retain their historical log-and-drop behavior.
    /// Adapters with an authoritative subscription catalog can opt into a
    /// reconnect so malformed or catalog-drifted frames are never silent.
    fn reconnect_on_parse_error(&self) -> bool {
        false
    }
    /// A verified post-de-dup order-book gap must terminate the current public
    /// session before the discontinuous delta is published.
    fn reconnect_on_incremental_gap(&self) -> bool {
        false
    }
    /// Called before reconnecting after a fatal parse error.
    fn on_fatal_parse_error(&self) {}
    /// Optional symbol-table hook for adapters that keep per-symbol hot-path state.
    fn seed_symbols(&self, _symbols: &[String]) {}
    fn symbol_slot_index(&self, _symbol: &str) -> Option<usize> {
        None
    }
    /// Some replacement channels live on a different public endpoint from BBO.
    /// None means use `ws_url()` and the main dual legs.
    fn trade_ws_url(&self) -> Option<String> {
        None
    }
    fn incremental_ws_url(&self) -> Option<String> {
        None
    }
    fn derivatives_ws_url(&self) -> Option<String> {
        None
    }
    fn inst_id_code(&self, _symbol: &str) -> Option<i64> {
        None
    }
    fn parse_frame(
        &self,
        value: &Value,
        emit: &mut dyn FnMut(BboFrame) -> Result<()>,
    ) -> Result<()>;
    /// Optional raw fast path for fixed-shape BBO frames. Return Ok(true) when the
    /// frame was fully handled and the caller can skip `serde_json::Value`.
    fn parse_bbo_raw(
        &self,
        _raw: &[u8],
        _emit: &mut dyn FnMut(BboFrame) -> Result<()>,
    ) -> Result<bool> {
        Ok(false)
    }
    /// Optional borrowed raw BBO parser for hot paths that can consume fields
    /// directly and avoid allocating the intermediate `BboFrame.symbol`.
    fn parse_bbo_raw_borrowed<'a>(&self, _raw: &'a [u8]) -> Option<RawBboFrame<'a>> {
        None
    }
    /// Optional borrowed raw trade parser. The callback supports venues that
    /// batch multiple trades in one WebSocket frame without allocating a Vec.
    fn parse_trades_raw_borrowed(
        &self,
        raw: &[u8],
        emit: &mut dyn FnMut(RawTradeFrame<'_>),
    ) -> bool {
        if let Some(trade) = self.parse_trade_raw_borrowed(raw) {
            emit(trade);
            true
        } else {
            false
        }
    }
    /// Backwards-compatible single-trade hook used by venues whose frames
    /// always contain exactly one trade.
    fn parse_trade_raw_borrowed<'a>(&self, _raw: &'a [u8]) -> Option<RawTradeFrame<'a>> {
        None
    }
    /// Optional borrowed raw incremental parser for fixed-shape orderbook deltas.
    /// This lets callers publish directly from stack-backed levels.
    fn parse_incremental_raw<'a>(&self, _raw: &'a [u8]) -> Option<RawIncremental<'a>> {
        None
    }
    fn parse_trade_frame(&self, _value: &Value) -> Result<Vec<TradeFrame>> {
        Ok(Vec::new())
    }
    fn parse_incremental_frame(&self, _value: &Value) -> Result<Vec<IncrementalFrame>> {
        Ok(Vec::new())
    }
    fn parse_derivatives_frame(&self, _value: &Value) -> Result<Vec<Bytes>> {
        Ok(Vec::new())
    }
    /// Return true for JSON feeds whose hot path is intentionally raw-only. When
    /// a raw parser misses, callers should drop the frame instead of allocating
    /// a fallback `serde_json::Value`.
    fn skip_json_fallback_after_raw_miss(&self) -> bool {
        false
    }
    /// Optional raw derivatives hot path. Return encoded messages when the
    /// frame was fully handled so shared A/B dedup runs before IPC publication.
    fn parse_derivatives_raw(
        &self,
        _raw: &[u8],
        _symbol_slot: &mut dyn FnMut(&str) -> Option<usize>,
    ) -> Option<Vec<Bytes>> {
        None
    }
    fn parse_binary_frame(
        &self,
        _raw: &[u8],
        _emit: &mut dyn FnMut(BboFrame) -> Result<()>,
    ) -> Result<()> {
        Ok(())
    }
    fn parse_trade_binary_frame(&self, _raw: &[u8]) -> Result<Vec<TradeFrame>> {
        Ok(Vec::new())
    }
    fn parse_incremental_binary_frame(&self, _raw: &[u8]) -> Result<Vec<IncrementalFrame>> {
        Ok(Vec::new())
    }
    fn parse_derivatives_binary_frame(&self, _raw: &[u8]) -> Result<Vec<Bytes>> {
        Ok(Vec::new())
    }
    /// 返回 None 表示完全依赖服务端 ws-Ping/Pong；返回 Some 表示主动按 interval 发心跳。
    fn keepalive(&self) -> Option<KeepaliveSpec>;

    #[cfg(test)]
    fn collect_frame(&self, value: &Value) -> Result<Vec<BboFrame>>
    where
        Self: Sized,
    {
        let mut out = Vec::new();
        self.parse_frame(value, &mut |frame| {
            out.push(frame);
            Ok(())
        })?;
        Ok(out)
    }

    #[cfg(test)]
    fn collect_binary_frame(&self, raw: &[u8]) -> Result<Vec<BboFrame>>
    where
        Self: Sized,
    {
        let mut out = Vec::new();
        self.parse_binary_frame(raw, &mut |frame| {
            out.push(frame);
            Ok(())
        })?;
        Ok(out)
    }
}

/// 按 venue 创建对应 adapter；非支持的 venue 返回 Ok(None)。
///
/// 当前支持：OKex / Binance / Bybit / Gate / Bitget / Hyperliquid。
///
/// OKex 必须 await：SBE 端订阅要先 REST 拉 instIdCode 映射；其他 venue 同步构造。
pub async fn create_adapter(
    venue: order_common::TradingVenue,
) -> Result<Option<Box<dyn VenueAdapter>>> {
    use order_common::TradingVenue;
    let adapter: Box<dyn VenueAdapter> = match venue {
        TradingVenue::OkexMargin | TradingVenue::OkexFutures => {
            if crate::spread_pbs::okex::json_transport_from_env()? {
                Box::<crate::spread_pbs::okex::OkexPublicJson>::default()
            } else {
                Box::new(crate::spread_pbs::okex::OkexAdapter::new(venue).await?)
            }
        }
        TradingVenue::BinanceMargin
        | TradingVenue::BinanceFutures
        | TradingVenue::BinanceCoinFutures => {
            Box::new(crate::spread_pbs::binance::BinanceAdapter::new(venue))
        }
        TradingVenue::BybitMargin | TradingVenue::BybitFutures => {
            Box::new(crate::spread_pbs::bybit::BybitAdapter::new(venue))
        }
        TradingVenue::GateMargin => {
            Box::new(crate::spread_pbs::gate_sbe::GateSpotSbeAdapter::new())
        }
        TradingVenue::GateFutures => Box::new(crate::spread_pbs::gate_sbe::GateSbeAdapter::new()),
        TradingVenue::BitgetMargin
        | TradingVenue::BitgetFutures
        | TradingVenue::BitgetCoinFutures => {
            Box::new(crate::spread_pbs::bitget::BitgetAdapter::new(venue))
        }
        TradingVenue::HyperliquidMargin | TradingVenue::HyperliquidFutures => Box::new(
            crate::spread_pbs::hyperliquid::HyperliquidAdapter::new(venue)?,
        ),
        _ => return Ok(None),
    };
    Ok(Some(adapter))
}
