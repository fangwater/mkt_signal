use anyhow::{Context, Result};
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use iceoryx2::service::builder::publish_subscribe::{
    PublishSubscribeOpenError, PublishSubscribeOpenOrCreateError,
};
use iceoryx2::service::ipc;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use runtime_common::fast_hash::{fast_hash_map, FastHashMap};
use runtime_common::ipc_service_name::binance_futures_market_data_capacity;
use runtime_common::symbol_util::market_data_pub_slug;
use std::cell::RefCell;
use std::rc::Rc;

use mkt_parsers::msg::mkt_msg::{Level, MktMsgType};

/// AskBidSpreadMsg wire format 实测占用：4B msg_type + 4B symbol_len + N(symbol)
/// + 8B ts + 4×8B = 至多 ~80 字节。预留到 128 与 dat_pbs 对齐，便于
/// 未来扩展且和 forwarder.rs 的 SPREAD_MAX_BYTES 一致。
pub const SPREAD_PAYLOAD_BYTES: usize = 128;
pub const TRADE_PAYLOAD_BYTES: usize = 128;
pub const DERIVATIVES_PAYLOAD_BYTES: usize = 128;
pub const INCREMENTAL_PAYLOAD_BYTES: usize = 2048;

const SYMBOL_PREFIX_BYTES: usize = 128;
const HISTORY_SIZE: usize = 100;
const SUBSCRIBER_MAX_BUFFER: usize = 8192;
/// Caps requested when a spread_pbs service is (re)created. Service capacity is
/// fixed at creation time, so raising these values only takes effect after the
/// service is recreated.
const PUBSUB_MAX_NODES: usize = 64;
const PUBSUB_MAX_SUBSCRIBERS: usize = 64;

pub const DEFAULT_SPREAD_SERVICE_ROOT: &str = "spread_pbs";
pub const TEST_SPREAD_SERVICE_ROOT: &str = "spread_pbs_test";
pub const DEFAULT_DAT_SERVICE_ROOT: &str = "dat_pbs";
pub const TEST_DAT_SERVICE_ROOT: &str = "dat_pbs_test";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpreadPbsPublishRoots {
    spread_root: String,
    dat_root: String,
}

impl SpreadPbsPublishRoots {
    /// Independent Gate/Bitget futures BBO process; never shares FR publishers.
    pub fn futures_bbo(test: bool) -> Self {
        let root = if test {
            "futures_bbo_test"
        } else {
            "futures_bbo"
        };
        Self {
            spread_root: root.to_string(),
            dat_root: root.to_string(),
        }
    }

    pub fn production() -> Self {
        Self {
            spread_root: DEFAULT_SPREAD_SERVICE_ROOT.to_string(),
            dat_root: DEFAULT_DAT_SERVICE_ROOT.to_string(),
        }
    }

    pub fn test() -> Self {
        Self {
            spread_root: TEST_SPREAD_SERVICE_ROOT.to_string(),
            dat_root: TEST_DAT_SERVICE_ROOT.to_string(),
        }
    }

    pub fn new(spread_root: impl Into<String>, dat_root: impl Into<String>) -> Result<Self> {
        Ok(Self {
            spread_root: clean_service_root(spread_root.into())?,
            dat_root: clean_service_root(dat_root.into())?,
        })
    }

    pub fn spread_root(&self) -> &str {
        &self.spread_root
    }

    pub fn dat_root(&self) -> &str {
        &self.dat_root
    }
}

impl Default for SpreadPbsPublishRoots {
    fn default() -> Self {
        Self::production()
    }
}

fn clean_service_root(root: String) -> Result<String> {
    let root = root.trim().trim_matches('/').to_string();
    anyhow::ensure!(!root.is_empty(), "iceoryx service root cannot be empty");
    anyhow::ensure!(
        !root.contains('/'),
        "iceoryx service root must be a single path component: {}",
        root
    );
    Ok(root)
}

/// Open or create a spread_pbs pub/sub service. Shared Binance futures
/// services require their full capacity. Other services can still open
/// existing instances with their original capacity.
fn open_or_create_pubsub<Payload>(
    node: &iceoryx2::node::Node<ipc::Service>,
    service_name: &str,
    history_size: usize,
    legacy_max_subscribers: usize,
) -> Result<PortFactory<ipc::Service, Payload, ()>>
where
    Payload: std::fmt::Debug + ZeroCopySend,
{
    let name = ServiceName::new(service_name)?;
    let builder = || {
        node.service_builder(&name)
            .publish_subscribe::<Payload>()
            .max_publishers(1)
            .history_size(history_size)
            .subscriber_max_buffer_size(SUBSCRIBER_MAX_BUFFER)
    };
    if let Some(capacity) = binance_futures_market_data_capacity(service_name) {
        return builder()
            .max_nodes(capacity)
            .max_subscribers(capacity)
            .open_or_create()
            .with_context(|| {
                format!(
                    "open or create {service_name} with capacity {capacity}; existing smaller services must be recreated"
                )
            });
    }
    match builder()
        .max_subscribers(PUBSUB_MAX_SUBSCRIBERS)
        .max_nodes(PUBSUB_MAX_NODES)
        .open_or_create()
    {
        Ok(service) => Ok(service),
        Err(err) => {
            let smaller_existing_caps = matches!(
                err,
                PublishSubscribeOpenOrCreateError::PublishSubscribeOpenError(
                    PublishSubscribeOpenError::DoesNotSupportRequestedAmountOfNodes
                        | PublishSubscribeOpenError::DoesNotSupportRequestedAmountOfSubscribers
                )
            );
            if !smaller_existing_caps {
                return Err(err.into());
            }
            log::warn!(
                "service {} exists with smaller caps; opening with legacy max_subscribers={} (recreate service to raise caps)",
                service_name,
                legacy_max_subscribers
            );
            Ok(builder()
                .max_subscribers(legacy_max_subscribers)
                .open_or_create()?)
        }
    }
}

fn service_name(root: &str, venue_slug: &str, channel: &str) -> Result<String> {
    let root = clean_service_root(root.to_string())?;
    Ok(format!("{}/{}/{}", root, venue_slug, channel))
}

fn sanitize_node_component(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn publisher_node_name(
    default_root: &str,
    default_prefix: &str,
    root: &str,
    venue_slug: &str,
    suffix: &str,
) -> Result<String> {
    let root = clean_service_root(root.to_string())?;
    let prefix = if root == default_root {
        default_prefix.to_string()
    } else {
        sanitize_node_component(&root)
    };
    let venue = venue_slug.replace('-', "_");
    if suffix.is_empty() {
        Ok(format!("{}_{}", prefix, venue))
    } else {
        Ok(format!("{}_{}_{}", prefix, venue, suffix))
    }
}

fn publish_padded<const N: usize>(
    publisher: &Publisher<ipc::Service, [u8; N], ()>,
    data: &[u8],
    kind: &str,
) -> Result<()> {
    anyhow::ensure!(
        data.len() <= N,
        "{} payload {} exceeds {}",
        kind,
        data.len(),
        N
    );

    let mut sample = publisher.loan_uninit()?;
    sample.payload_mut().write([0u8; N]);
    let mut sample = unsafe { sample.assume_init() };
    sample.payload_mut()[..data.len()].copy_from_slice(data);
    sample.send()?;
    Ok(())
}

#[inline]
fn write_u32_le(buf: &mut [u8], offset: &mut usize, value: u32) {
    buf[*offset..*offset + 4].copy_from_slice(&value.to_le_bytes());
    *offset += 4;
}

#[inline]
fn write_i64_le(buf: &mut [u8], offset: &mut usize, value: i64) {
    buf[*offset..*offset + 8].copy_from_slice(&value.to_le_bytes());
    *offset += 8;
}

#[inline]
fn write_f64_le(buf: &mut [u8], offset: &mut usize, value: f64) {
    buf[*offset..*offset + 8].copy_from_slice(&value.to_le_bytes());
    *offset += 8;
}

pub trait PayloadLevel {
    fn price(&self) -> f64;
    fn amount(&self) -> f64;
}

impl PayloadLevel for Level {
    fn price(&self) -> f64 {
        self.price
    }

    fn amount(&self) -> f64 {
        self.amount
    }
}

impl PayloadLevel for mkt_parsers::binance::Level {
    fn price(&self) -> f64 {
        self.price
    }

    fn amount(&self) -> f64 {
        self.amount
    }
}

impl PayloadLevel for mkt_parsers::RawJsonLevel {
    fn price(&self) -> f64 {
        self.price
    }

    fn amount(&self) -> f64 {
        self.amount
    }
}

#[inline]
fn write_symbol(buf: &mut [u8], offset: &mut usize, symbol: &str) -> Result<()> {
    anyhow::ensure!(
        symbol.len() <= u32::MAX as usize,
        "symbol too long: {} bytes",
        symbol.len()
    );
    write_u32_le(buf, offset, symbol.len() as u32);
    let end = *offset + symbol.len();
    buf[*offset..end].copy_from_slice(symbol.as_bytes());
    *offset = end;
    Ok(())
}

fn publish_write<const N: usize>(
    publisher: &Publisher<ipc::Service, [u8; N], ()>,
    min_len: usize,
    kind: &str,
    write: impl FnOnce(&mut [u8]) -> Result<usize>,
) -> Result<()> {
    anyhow::ensure!(min_len <= N, "{} payload {} exceeds {}", kind, min_len, N);

    let mut sample = publisher.loan_uninit()?;
    sample.payload_mut().write([0u8; N]);
    let mut sample = unsafe { sample.assume_init() };
    let written = write(sample.payload_mut())?;
    anyhow::ensure!(written <= N, "{} payload {} exceeds {}", kind, written, N);
    sample.send()?;
    Ok(())
}

#[inline]
fn bbo_payload_len(symbol: &str) -> usize {
    4 + 4 + symbol.len() + 8 + 32
}

#[cfg(test)]
fn write_bbo_payload(
    buf: &mut [u8],
    symbol: &str,
    timestamp_us: i64,
    bid_price: f64,
    bid_amount: f64,
    ask_price: f64,
    ask_amount: f64,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::AskBidSpread as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_i64_le(buf, &mut off, timestamp_us);
    write_f64_le(buf, &mut off, bid_price);
    write_f64_le(buf, &mut off, bid_amount);
    write_f64_le(buf, &mut off, ask_price);
    write_f64_le(buf, &mut off, ask_amount);
    Ok(off)
}

#[derive(Clone)]
struct BboPayloadPrefix {
    bytes: [u8; SPREAD_PAYLOAD_BYTES],
    len: usize,
    total_len: usize,
}

impl BboPayloadPrefix {
    fn new(symbol: &str) -> Result<Self> {
        let len = 4 + 4 + symbol.len();
        let total_len = bbo_payload_len(symbol);
        anyhow::ensure!(
            total_len <= SPREAD_PAYLOAD_BYTES,
            "spread payload {} exceeds {}",
            total_len,
            SPREAD_PAYLOAD_BYTES
        );
        let mut bytes = [0u8; SPREAD_PAYLOAD_BYTES];
        let mut off = 0usize;
        write_u32_le(&mut bytes, &mut off, MktMsgType::AskBidSpread as u32);
        write_symbol(&mut bytes, &mut off, symbol)?;
        Ok(Self {
            bytes,
            len,
            total_len,
        })
    }
}

fn write_bbo_payload_with_prefix(
    buf: &mut [u8],
    prefix: &BboPayloadPrefix,
    timestamp_us: i64,
    bid_price: f64,
    bid_amount: f64,
    ask_price: f64,
    ask_amount: f64,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    write_i64_le(buf, &mut off, timestamp_us);
    write_f64_le(buf, &mut off, bid_price);
    write_f64_le(buf, &mut off, bid_amount);
    write_f64_le(buf, &mut off, ask_price);
    write_f64_le(buf, &mut off, ask_amount);
    off
}

fn ensure_bbo_prefix_at_index(
    cache: &mut FastHashMap<String, BboPayloadPrefix>,
    by_index: &mut Vec<Option<BboPayloadPrefix>>,
    symbol: &str,
    index: usize,
) -> Result<()> {
    if index < by_index.len() && by_index[index].is_some() {
        return Ok(());
    }

    let prefix = if let Some(prefix) = cache.get(symbol) {
        prefix.clone()
    } else {
        let prefix = BboPayloadPrefix::new(symbol)?;
        cache.insert(symbol.to_string(), prefix.clone());
        prefix
    };

    if by_index.len() <= index {
        by_index.resize_with(index + 1, || None);
    }
    by_index[index] = Some(prefix);
    Ok(())
}

fn seed_bbo_prefixes(
    cache: &mut FastHashMap<String, BboPayloadPrefix>,
    by_index: &mut Vec<Option<BboPayloadPrefix>>,
    symbols: &[String],
) -> Result<()> {
    for symbol in symbols {
        if !cache.contains_key(symbol.as_str()) {
            let index = by_index.len();
            ensure_bbo_prefix_at_index(cache, by_index, symbol, index)?;
        }
    }
    Ok(())
}

#[inline]
fn trade_payload_len(symbol: &str) -> usize {
    4 + 4 + symbol.len() + 8 + 8 + 1 + 7 + 8 + 8
}

fn write_trade_payload(
    buf: &mut [u8],
    symbol: &str,
    id: i64,
    timestamp_us: i64,
    side: char,
    price: f64,
    amount: f64,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::TradeInfo as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_i64_le(buf, &mut off, id);
    write_i64_le(buf, &mut off, timestamp_us);
    buf[off] = side as u8;
    off += 8;
    write_f64_le(buf, &mut off, price);
    write_f64_le(buf, &mut off, amount);
    Ok(off)
}

#[derive(Clone)]
struct TradePayloadPrefix {
    bytes: [u8; TRADE_PAYLOAD_BYTES],
    len: usize,
    total_len: usize,
}

impl TradePayloadPrefix {
    fn new(symbol: &str) -> Result<Self> {
        let len = 4 + 4 + symbol.len();
        let total_len = trade_payload_len(symbol);
        anyhow::ensure!(
            total_len <= TRADE_PAYLOAD_BYTES,
            "trade payload {} exceeds {}",
            total_len,
            TRADE_PAYLOAD_BYTES
        );
        let mut bytes = [0u8; TRADE_PAYLOAD_BYTES];
        let mut off = 0usize;
        write_u32_le(&mut bytes, &mut off, MktMsgType::TradeInfo as u32);
        write_symbol(&mut bytes, &mut off, symbol)?;
        Ok(Self {
            bytes,
            len,
            total_len,
        })
    }
}

fn write_trade_payload_with_prefix(
    buf: &mut [u8],
    prefix: &TradePayloadPrefix,
    id: i64,
    timestamp_us: i64,
    side: char,
    price: f64,
    amount: f64,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    write_i64_le(buf, &mut off, id);
    write_i64_le(buf, &mut off, timestamp_us);
    buf[off] = side as u8;
    off += 8;
    write_f64_le(buf, &mut off, price);
    write_f64_le(buf, &mut off, amount);
    off
}

fn ensure_trade_prefix_at_index(
    cache: &mut FastHashMap<String, TradePayloadPrefix>,
    by_index: &mut Vec<Option<TradePayloadPrefix>>,
    symbol: &str,
    index: usize,
) -> Result<()> {
    if index < by_index.len() && by_index[index].is_some() {
        return Ok(());
    }
    let prefix = if let Some(prefix) = cache.get(symbol) {
        prefix.clone()
    } else {
        let prefix = TradePayloadPrefix::new(symbol)?;
        cache.insert(symbol.to_string(), prefix.clone());
        prefix
    };

    if by_index.len() <= index {
        by_index.resize_with(index + 1, || None);
    }
    by_index[index] = Some(prefix);
    Ok(())
}

fn seed_trade_prefixes(
    cache: &mut FastHashMap<String, TradePayloadPrefix>,
    by_index: &mut Vec<Option<TradePayloadPrefix>>,
    symbols: &[String],
) -> Result<()> {
    for symbol in symbols {
        if !cache.contains_key(symbol.as_str()) {
            let index = by_index.len();
            ensure_trade_prefix_at_index(cache, by_index, symbol, index)?;
        }
    }
    Ok(())
}

#[inline]
fn incremental_payload_len(symbol: &str, bids_count: usize, asks_count: usize) -> usize {
    4 + 4 + symbol.len() + 8 + 8 + 8 + 1 + 7 + 4 + 4 + (bids_count + asks_count) * 16
}

#[derive(Clone)]
struct IncrementalPayloadPrefix {
    bytes: [u8; SYMBOL_PREFIX_BYTES],
    len: usize,
    fixed_len: usize,
}

impl IncrementalPayloadPrefix {
    fn new(symbol: &str) -> Result<Self> {
        let len = 4 + 4 + symbol.len();
        let fixed_len = incremental_payload_len(symbol, 0, 0);
        anyhow::ensure!(
            len <= SYMBOL_PREFIX_BYTES,
            "incremental prefix {} exceeds {}",
            len,
            SYMBOL_PREFIX_BYTES
        );
        anyhow::ensure!(
            fixed_len <= INCREMENTAL_PAYLOAD_BYTES,
            "incremental payload {} exceeds {}",
            fixed_len,
            INCREMENTAL_PAYLOAD_BYTES
        );
        let mut bytes = [0u8; SYMBOL_PREFIX_BYTES];
        let mut off = 0usize;
        write_u32_le(&mut bytes, &mut off, MktMsgType::OrderBookInc as u32);
        write_symbol(&mut bytes, &mut off, symbol)?;
        Ok(Self {
            bytes,
            len,
            fixed_len,
        })
    }

    #[inline]
    fn total_len(&self, bids_count: usize, asks_count: usize) -> usize {
        self.fixed_len + (bids_count + asks_count) * 16
    }
}

fn ensure_incremental_prefix_at_index(
    cache: &mut FastHashMap<String, IncrementalPayloadPrefix>,
    by_index: &mut Vec<Option<IncrementalPayloadPrefix>>,
    symbol: &str,
    index: usize,
) -> Result<()> {
    if index < by_index.len() && by_index[index].is_some() {
        return Ok(());
    }
    let prefix = if let Some(prefix) = cache.get(symbol) {
        prefix.clone()
    } else {
        let prefix = IncrementalPayloadPrefix::new(symbol)?;
        cache.insert(symbol.to_string(), prefix.clone());
        prefix
    };

    if by_index.len() <= index {
        by_index.resize_with(index + 1, || None);
    }
    by_index[index] = Some(prefix);
    Ok(())
}

fn seed_incremental_prefixes(
    cache: &mut FastHashMap<String, IncrementalPayloadPrefix>,
    by_index: &mut Vec<Option<IncrementalPayloadPrefix>>,
    symbols: &[String],
) -> Result<()> {
    for symbol in symbols {
        if !cache.contains_key(symbol.as_str()) {
            let index = by_index.len();
            ensure_incremental_prefix_at_index(cache, by_index, symbol, index)?;
        }
    }
    Ok(())
}

#[inline]
fn mark_price_payload_len(symbol: &str) -> usize {
    4 + 4 + symbol.len() + 8 + 8
}

#[inline]
fn funding_rate_payload_len(symbol: &str) -> usize {
    4 + 4 + symbol.len() + 8 + 8 + 8
}

#[inline]
fn liquidation_payload_len(symbol: &str) -> usize {
    4 + 4 + symbol.len() + 1 + 8 + 8 + 8
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_payload(
    buf: &mut [u8],
    symbol: &str,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids: &[Level],
    bids_start: usize,
    bids_count: usize,
    asks: &[Level],
    asks_start: usize,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> Result<usize> {
    write_incremental_payload_from_levels(
        buf,
        symbol,
        first_update_id,
        final_update_id,
        timestamp,
        is_snapshot,
        bids,
        bids_start,
        bids_count,
        asks,
        asks_start,
        asks_count,
        chunk_idx,
        total_chunks,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_payload_from_levels<B: PayloadLevel, A: PayloadLevel>(
    buf: &mut [u8],
    symbol: &str,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids: &[B],
    bids_start: usize,
    bids_count: usize,
    asks: &[A],
    asks_start: usize,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::OrderBookInc as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_i64_le(buf, &mut off, first_update_id);
    write_i64_le(buf, &mut off, final_update_id);
    write_i64_le(buf, &mut off, timestamp);
    buf[off] = u8::from(is_snapshot);
    buf[off + 1] = u8::from(chunk_idx == total_chunks - 1);
    buf[off + 2] = chunk_idx as u8;
    off += 8;
    write_u32_le(buf, &mut off, bids_count as u32);
    write_u32_le(buf, &mut off, asks_count as u32);
    for level in &bids[bids_start..bids_start + bids_count] {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    for level in &asks[asks_start..asks_start + asks_count] {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    Ok(off)
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_header_with_prefix(
    buf: &mut [u8],
    prefix: &IncrementalPayloadPrefix,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids_count: usize,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    write_i64_le(buf, &mut off, first_update_id);
    write_i64_le(buf, &mut off, final_update_id);
    write_i64_le(buf, &mut off, timestamp);
    buf[off] = u8::from(is_snapshot);
    buf[off + 1] = u8::from(chunk_idx == total_chunks - 1);
    buf[off + 2] = chunk_idx as u8;
    off += 8;
    write_u32_le(buf, &mut off, bids_count as u32);
    write_u32_le(buf, &mut off, asks_count as u32);
    off
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_payload_from_levels_with_prefix<B: PayloadLevel, A: PayloadLevel>(
    buf: &mut [u8],
    prefix: &IncrementalPayloadPrefix,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids: &[B],
    bids_start: usize,
    bids_count: usize,
    asks: &[A],
    asks_start: usize,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> usize {
    let mut off = write_incremental_header_with_prefix(
        buf,
        prefix,
        first_update_id,
        final_update_id,
        timestamp,
        is_snapshot,
        bids_count,
        asks_count,
        chunk_idx,
        total_chunks,
    );
    for level in &bids[bids_start..bids_start + bids_count] {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    for level in &asks[asks_start..asks_start + asks_count] {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    off
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_payload_from_iter<B, A, BL, AL>(
    buf: &mut [u8],
    symbol: &str,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids: B,
    bids_count: usize,
    asks: A,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> Result<usize>
where
    B: IntoIterator<Item = BL>,
    A: IntoIterator<Item = AL>,
    BL: PayloadLevel,
    AL: PayloadLevel,
{
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::OrderBookInc as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_i64_le(buf, &mut off, first_update_id);
    write_i64_le(buf, &mut off, final_update_id);
    write_i64_le(buf, &mut off, timestamp);
    buf[off] = u8::from(is_snapshot);
    buf[off + 1] = u8::from(chunk_idx == total_chunks - 1);
    buf[off + 2] = chunk_idx as u8;
    off += 8;
    write_u32_le(buf, &mut off, bids_count as u32);
    write_u32_le(buf, &mut off, asks_count as u32);
    for level in bids {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    for level in asks {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    Ok(off)
}

#[allow(clippy::too_many_arguments)]
fn write_incremental_payload_from_iter_with_prefix<B, A, BL, AL>(
    buf: &mut [u8],
    prefix: &IncrementalPayloadPrefix,
    first_update_id: i64,
    final_update_id: i64,
    timestamp: i64,
    is_snapshot: bool,
    bids: B,
    bids_count: usize,
    asks: A,
    asks_count: usize,
    chunk_idx: usize,
    total_chunks: usize,
) -> usize
where
    B: IntoIterator<Item = BL>,
    A: IntoIterator<Item = AL>,
    BL: PayloadLevel,
    AL: PayloadLevel,
{
    let mut off = write_incremental_header_with_prefix(
        buf,
        prefix,
        first_update_id,
        final_update_id,
        timestamp,
        is_snapshot,
        bids_count,
        asks_count,
        chunk_idx,
        total_chunks,
    );
    for level in bids {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    for level in asks {
        write_f64_le(buf, &mut off, level.price());
        write_f64_le(buf, &mut off, level.amount());
    }
    off
}

fn write_price_payload(
    buf: &mut [u8],
    msg_type: MktMsgType,
    symbol: &str,
    price: f64,
    timestamp: i64,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, msg_type as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_f64_le(buf, &mut off, price);
    write_i64_le(buf, &mut off, timestamp);
    Ok(off)
}

#[derive(Clone)]
struct DerivativePayloadPrefix {
    bytes: [u8; SYMBOL_PREFIX_BYTES],
    len: usize,
    total_len: usize,
}

impl DerivativePayloadPrefix {
    fn new(msg_type: MktMsgType, symbol: &str, total_len: usize) -> Result<Self> {
        let len = 4 + 4 + symbol.len();
        anyhow::ensure!(
            len <= SYMBOL_PREFIX_BYTES,
            "derivatives prefix {} exceeds {}",
            len,
            SYMBOL_PREFIX_BYTES
        );
        anyhow::ensure!(
            total_len <= DERIVATIVES_PAYLOAD_BYTES,
            "derivatives payload {} exceeds {}",
            total_len,
            DERIVATIVES_PAYLOAD_BYTES
        );
        let mut bytes = [0u8; SYMBOL_PREFIX_BYTES];
        let mut off = 0usize;
        write_u32_le(&mut bytes, &mut off, msg_type as u32);
        write_symbol(&mut bytes, &mut off, symbol)?;
        Ok(Self {
            bytes,
            len,
            total_len,
        })
    }
}

#[derive(Clone)]
struct DerivativesPayloadPrefixes {
    mark: DerivativePayloadPrefix,
    index: DerivativePayloadPrefix,
    funding: DerivativePayloadPrefix,
    liquidation: DerivativePayloadPrefix,
}

impl DerivativesPayloadPrefixes {
    fn new(symbol: &str) -> Result<Self> {
        Ok(Self {
            mark: DerivativePayloadPrefix::new(
                MktMsgType::MarkPrice,
                symbol,
                mark_price_payload_len(symbol),
            )?,
            index: DerivativePayloadPrefix::new(
                MktMsgType::IndexPrice,
                symbol,
                mark_price_payload_len(symbol),
            )?,
            funding: DerivativePayloadPrefix::new(
                MktMsgType::FundingRate,
                symbol,
                funding_rate_payload_len(symbol),
            )?,
            liquidation: DerivativePayloadPrefix::new(
                MktMsgType::LiquidationOrder,
                symbol,
                liquidation_payload_len(symbol),
            )?,
        })
    }
}

fn ensure_derivatives_prefix_at_index(
    cache: &mut FastHashMap<String, DerivativesPayloadPrefixes>,
    by_index: &mut Vec<Option<DerivativesPayloadPrefixes>>,
    symbol: &str,
    index: usize,
) -> Result<()> {
    if index < by_index.len() && by_index[index].is_some() {
        return Ok(());
    }
    let prefix = if let Some(prefix) = cache.get(symbol) {
        prefix.clone()
    } else {
        let prefix = DerivativesPayloadPrefixes::new(symbol)?;
        cache.insert(symbol.to_string(), prefix.clone());
        prefix
    };

    if by_index.len() <= index {
        by_index.resize_with(index + 1, || None);
    }
    by_index[index] = Some(prefix);
    Ok(())
}

fn seed_derivatives_prefixes(
    cache: &mut FastHashMap<String, DerivativesPayloadPrefixes>,
    by_index: &mut Vec<Option<DerivativesPayloadPrefixes>>,
    symbols: &[String],
) -> Result<()> {
    for symbol in symbols {
        if !cache.contains_key(symbol.as_str()) {
            let index = by_index.len();
            ensure_derivatives_prefix_at_index(cache, by_index, symbol, index)?;
        }
    }
    Ok(())
}

fn derivatives_prefixes_for_slot<'a>(
    cache: &mut FastHashMap<String, DerivativesPayloadPrefixes>,
    by_index: &'a mut Vec<Option<DerivativesPayloadPrefixes>>,
    symbol: &str,
    index: usize,
) -> Result<&'a DerivativesPayloadPrefixes> {
    ensure_derivatives_prefix_at_index(cache, by_index, symbol, index)?;
    Ok(by_index[index].as_ref().expect("prefix inserted"))
}

fn write_price_payload_with_prefix(
    buf: &mut [u8],
    prefix: &DerivativePayloadPrefix,
    price: f64,
    timestamp: i64,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    write_f64_le(buf, &mut off, price);
    write_i64_le(buf, &mut off, timestamp);
    off
}

fn write_funding_rate_payload(
    buf: &mut [u8],
    symbol: &str,
    funding_rate: f64,
    next_funding_time: i64,
    timestamp: i64,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::FundingRate as u32);
    write_symbol(buf, &mut off, symbol)?;
    write_f64_le(buf, &mut off, funding_rate);
    write_i64_le(buf, &mut off, next_funding_time);
    write_i64_le(buf, &mut off, timestamp);
    Ok(off)
}

fn write_funding_rate_payload_with_prefix(
    buf: &mut [u8],
    prefix: &DerivativePayloadPrefix,
    funding_rate: f64,
    next_funding_time: i64,
    timestamp: i64,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    write_f64_le(buf, &mut off, funding_rate);
    write_i64_le(buf, &mut off, next_funding_time);
    write_i64_le(buf, &mut off, timestamp);
    off
}

fn write_liquidation_payload(
    buf: &mut [u8],
    symbol: &str,
    side: char,
    amount: f64,
    price: f64,
    timestamp: i64,
) -> Result<usize> {
    let mut off = 0usize;
    write_u32_le(buf, &mut off, MktMsgType::LiquidationOrder as u32);
    write_symbol(buf, &mut off, symbol)?;
    buf[off] = side as u8;
    off += 1;
    write_f64_le(buf, &mut off, amount);
    write_f64_le(buf, &mut off, price);
    write_i64_le(buf, &mut off, timestamp);
    Ok(off)
}

fn write_liquidation_payload_with_prefix(
    buf: &mut [u8],
    prefix: &DerivativePayloadPrefix,
    side: char,
    amount: f64,
    price: f64,
    timestamp: i64,
) -> usize {
    buf[..prefix.len].copy_from_slice(&prefix.bytes[..prefix.len]);
    let mut off = prefix.len;
    buf[off] = side as u8;
    off += 1;
    write_f64_le(buf, &mut off, amount);
    write_f64_le(buf, &mut off, price);
    write_i64_le(buf, &mut off, timestamp);
    off
}

/// `spread_pbs/<venue>/ask_bid_spread` 服务的 publisher 包装。
///
/// Each service has a single publisher and is independent of `dat_pbs` BBO.
pub struct SpreadPublisher {
    publisher: Rc<Publisher<ipc::Service, [u8; SPREAD_PAYLOAD_BYTES], ()>>,
    service_name: String,
    bbo_prefix_by_symbol: RefCell<FastHashMap<String, BboPayloadPrefix>>,
    bbo_prefix_by_index: RefCell<Vec<Option<BboPayloadPrefix>>>,
}

/// One publisher per IPC service, shared by all market tasks in this process.
/// Symbol-slot caches stay with each task because USD-M and COIN-M reuse slot IDs.
#[derive(Clone, Default)]
pub struct SpreadPbsPublisherPool {
    small: SharedPublisherPool<128>,
    incremental: SharedPublisherPool<INCREMENTAL_PAYLOAD_BYTES>,
}

#[derive(Clone, Default)]
struct SharedPublisherPool<const N: usize> {
    publishers: Rc<RefCell<FastHashMap<String, Rc<Publisher<ipc::Service, [u8; N], ()>>>>>,
    node_config: Option<iceoryx2::config::Config>,
}

impl<const N: usize> SharedPublisherPool<N> {
    fn publisher_for(
        &self,
        venue_slug: &str,
        root: &str,
        channel: &str,
    ) -> Result<(Rc<Publisher<ipc::Service, [u8; N], ()>>, String)> {
        let kline = channel.starts_with("kline");
        let venue_slug = if kline {
            venue_slug
        } else {
            market_data_pub_slug(venue_slug)
        };
        let name = service_name(root, venue_slug, channel)?;
        let mut publishers = self.publishers.borrow_mut();
        if !publishers.contains_key(&name) {
            let bbo = channel == "ask_bid_spread";
            let node_name = publisher_node_name(
                if bbo {
                    DEFAULT_SPREAD_SERVICE_ROOT
                } else {
                    DEFAULT_DAT_SERVICE_ROOT
                },
                "spread_pbs",
                root,
                venue_slug,
                if bbo { "" } else { channel },
            )?;
            let mut builder = NodeBuilder::new().name(&NodeName::new(&node_name)?);
            if let Some(config) = &self.node_config {
                builder = builder.config(config);
            }
            let node = builder.create::<ipc::Service>()?;
            let service = open_or_create_pubsub::<[u8; N]>(
                &node,
                &name,
                if channel == "derivatives" || kline {
                    50
                } else {
                    HISTORY_SIZE
                },
                if channel == "incremental" || kline {
                    10
                } else {
                    64
                },
            )?;
            publishers.insert(name.clone(), Rc::new(service.publisher_builder().create()?));
            log::info!(
                "spread_pbs publisher ready: service={} max_publishers=1 payload={}B",
                name,
                N
            );
        }
        Ok((publishers[&name].clone(), name))
    }
}

impl SpreadPbsPublisherPool {
    #[cfg(test)]
    pub(crate) fn with_test_config(config: iceoryx2::config::Config) -> Self {
        let mut pool = Self::default();
        pool.small.node_config = Some(config.clone());
        pool.incremental.node_config = Some(config);
        pool
    }

    pub(super) fn window_node(&self) -> Result<Node<ipc::Service>> {
        let mut builder = NodeBuilder::new();
        if let Some(config) = &self.small.node_config {
            builder = builder.config(config);
        }
        Ok(builder.create::<ipc::Service>()?)
    }

    pub(super) fn kline_for(
        &self,
        venue_slug: &str,
        root: &str,
        period: super::kline::Period,
    ) -> Result<SpreadKlinePublisher> {
        // Existing Kline consumers use the venue slug even for Binance inverse futures.
        let (publisher, _) = self
            .small
            .publisher_for(venue_slug, root, period.channel())?;
        Ok(SpreadKlinePublisher(publisher))
    }

    pub fn bbo_for(&self, venue_slug: &str, root: &str) -> Result<SpreadPublisher> {
        let (publisher, service_name) =
            self.small
                .publisher_for(venue_slug, root, "ask_bid_spread")?;
        Ok(SpreadPublisher {
            publisher,
            service_name,
            bbo_prefix_by_symbol: RefCell::new(fast_hash_map()),
            bbo_prefix_by_index: RefCell::new(Vec::new()),
        })
    }
    pub fn trade_for(&self, venue_slug: &str, root: &str) -> Result<SpreadTradePublisher> {
        let (publisher, service_name) = self.small.publisher_for(venue_slug, root, "trade")?;
        Ok(SpreadTradePublisher {
            publisher,
            service_name,
            trade_prefix_by_symbol: RefCell::new(fast_hash_map()),
            trade_prefix_by_index: RefCell::new(Vec::new()),
        })
    }
    pub fn incremental_for(
        &self,
        venue_slug: &str,
        root: &str,
    ) -> Result<SpreadIncrementalPublisher> {
        self.incremental_channel_for(venue_slug, root, "incremental")
    }
    /// Incremental-format publisher on a non-default channel, e.g.
    /// `dat_pbs/gate-futures-rpi/incremental_depth_50`.
    pub fn incremental_channel_for(
        &self,
        venue_slug: &str,
        root: &str,
        channel: &str,
    ) -> Result<SpreadIncrementalPublisher> {
        let (publisher, service_name) =
            self.incremental.publisher_for(venue_slug, root, channel)?;
        Ok(SpreadIncrementalPublisher {
            publisher,
            service_name,
            incremental_prefix_by_symbol: RefCell::new(fast_hash_map()),
            incremental_prefix_by_index: RefCell::new(Vec::new()),
        })
    }
    pub fn derivatives_for(
        &self,
        venue_slug: &str,
        root: &str,
    ) -> Result<SpreadDerivativesPublisher> {
        let (publisher, service_name) =
            self.small.publisher_for(venue_slug, root, "derivatives")?;
        Ok(SpreadDerivativesPublisher {
            publisher,
            service_name,
            derivatives_prefix_by_symbol: RefCell::new(fast_hash_map()),
            derivatives_prefix_by_index: RefCell::new(Vec::new()),
        })
    }
}

pub(super) struct SpreadKlinePublisher(Rc<Publisher<ipc::Service, [u8; 128], ()>>);

impl SpreadKlinePublisher {
    pub(super) fn publish(&self, bar: &mkt_parsers::msg::mkt_msg::KlineMsg) -> Result<()> {
        publish_padded(&self.0, &bar.to_bytes(), "kline")
    }
}

/// spread_pbs 直接替代旧 `dat_pbs/<venue>/trade` 的 publisher。
///
/// 使用 open_or_create，允许进程重启/中途替换复用已存在 service；`max_publishers=1`
/// 仍然避免两个活跃 publisher 同时写同一通道。
pub struct SpreadTradePublisher {
    publisher: Rc<Publisher<ipc::Service, [u8; TRADE_PAYLOAD_BYTES], ()>>,
    service_name: String,
    trade_prefix_by_symbol: RefCell<FastHashMap<String, TradePayloadPrefix>>,
    trade_prefix_by_index: RefCell<Vec<Option<TradePayloadPrefix>>>,
}

/// spread_pbs 直接替代旧 `dat_pbs/<venue>/incremental` 的 publisher。
///
/// 与 trade replacement 一样 open_or_create；同名活跃 publisher 由 max_publishers 限制。
pub struct SpreadIncrementalPublisher {
    publisher: Rc<Publisher<ipc::Service, [u8; INCREMENTAL_PAYLOAD_BYTES], ()>>,
    service_name: String,
    incremental_prefix_by_symbol: RefCell<FastHashMap<String, IncrementalPayloadPrefix>>,
    incremental_prefix_by_index: RefCell<Vec<Option<IncrementalPayloadPrefix>>>,
}

/// spread_pbs 直接替代旧 `dat_pbs/<venue>/derivatives` 的 publisher。
pub struct SpreadDerivativesPublisher {
    publisher: Rc<Publisher<ipc::Service, [u8; DERIVATIVES_PAYLOAD_BYTES], ()>>,
    service_name: String,
    derivatives_prefix_by_symbol: RefCell<FastHashMap<String, DerivativesPayloadPrefixes>>,
    derivatives_prefix_by_index: RefCell<Vec<Option<DerivativesPayloadPrefixes>>>,
}

impl SpreadPublisher {
    /// `venue_slug` 直接使用 `data_pub_slug()`（如 `okex-futures`）。
    pub fn new(venue_slug: &str) -> Result<Self> {
        Self::new_with_root(venue_slug, DEFAULT_SPREAD_SERVICE_ROOT)
    }

    /// Same BBO payload, but published under a caller-selected service root.
    pub fn new_with_root(venue_slug: &str, service_root: &str) -> Result<Self> {
        SpreadPbsPublisherPool::default().bbo_for(venue_slug, service_root)
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    pub fn seed_symbols(&self, symbols: &[String]) -> Result<()> {
        let mut cache = self.bbo_prefix_by_symbol.borrow_mut();
        let mut by_index = self.bbo_prefix_by_index.borrow_mut();
        seed_bbo_prefixes(&mut cache, &mut by_index, symbols)
    }

    /// 同步 publish。`data` 长度需 ≤ `SPREAD_PAYLOAD_BYTES`。
    pub fn publish(&self, data: &[u8]) -> Result<()> {
        publish_padded(&self.publisher, data, "spread")
    }

    pub fn publish_bbo(
        &self,
        symbol: &str,
        timestamp_us: i64,
        bid_price: f64,
        bid_amount: f64,
        ask_price: f64,
        ask_amount: f64,
    ) -> Result<()> {
        let cache = self.bbo_prefix_by_symbol.borrow();
        if let Some(prefix) = cache.get(symbol) {
            return self.publish_bbo_with_prefix(
                prefix,
                timestamp_us,
                bid_price,
                bid_amount,
                ask_price,
                ask_amount,
            );
        }
        drop(cache);

        let mut cache = self.bbo_prefix_by_symbol.borrow_mut();
        if !cache.contains_key(symbol) {
            cache.insert(symbol.to_string(), BboPayloadPrefix::new(symbol)?);
        }
        let prefix = cache.get(symbol).expect("prefix inserted");
        self.publish_bbo_with_prefix(
            prefix,
            timestamp_us,
            bid_price,
            bid_amount,
            ask_price,
            ask_amount,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_bbo_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        timestamp_us: i64,
        bid_price: f64,
        bid_amount: f64,
        ask_price: f64,
        ask_amount: f64,
    ) -> Result<()> {
        let cache = self.bbo_prefix_by_index.borrow();
        if let Some(Some(prefix)) = cache.get(slot_index) {
            return self.publish_bbo_with_prefix(
                prefix,
                timestamp_us,
                bid_price,
                bid_amount,
                ask_price,
                ask_amount,
            );
        }
        drop(cache);

        let mut cache = self.bbo_prefix_by_symbol.borrow_mut();
        let mut by_index = self.bbo_prefix_by_index.borrow_mut();
        ensure_bbo_prefix_at_index(&mut cache, &mut by_index, symbol, slot_index)?;
        let prefix = by_index[slot_index].as_ref().expect("prefix inserted");
        self.publish_bbo_with_prefix(
            prefix,
            timestamp_us,
            bid_price,
            bid_amount,
            ask_price,
            ask_amount,
        )
    }

    fn publish_bbo_with_prefix(
        &self,
        prefix: &BboPayloadPrefix,
        timestamp_us: i64,
        bid_price: f64,
        bid_amount: f64,
        ask_price: f64,
        ask_amount: f64,
    ) -> Result<()> {
        publish_write(&self.publisher, prefix.total_len, "spread", |buf| {
            Ok(write_bbo_payload_with_prefix(
                buf,
                prefix,
                timestamp_us,
                bid_price,
                bid_amount,
                ask_price,
                ask_amount,
            ))
        })
    }
}

impl SpreadTradePublisher {
    pub fn new_open_or_create(venue_slug: &str) -> Result<Self> {
        Self::new_open_or_create_with_root(venue_slug, DEFAULT_DAT_SERVICE_ROOT)
    }

    pub fn new_open_or_create_with_root(venue_slug: &str, service_root: &str) -> Result<Self> {
        SpreadPbsPublisherPool::default().trade_for(venue_slug, service_root)
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    pub fn publish(&self, data: &[u8]) -> Result<()> {
        publish_padded(&self.publisher, data, "trade")
    }

    pub fn seed_symbols(&self, symbols: &[String]) -> Result<()> {
        let mut cache = self.trade_prefix_by_symbol.borrow_mut();
        let mut by_index = self.trade_prefix_by_index.borrow_mut();
        seed_trade_prefixes(&mut cache, &mut by_index, symbols)
    }

    pub fn publish_trade(
        &self,
        symbol: &str,
        id: i64,
        timestamp_us: i64,
        side: char,
        price: f64,
        amount: f64,
    ) -> Result<()> {
        let min_len = trade_payload_len(symbol);
        publish_write(&self.publisher, min_len, "trade", |buf| {
            write_trade_payload(buf, symbol, id, timestamp_us, side, price, amount)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_trade_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        id: i64,
        timestamp_us: i64,
        side: char,
        price: f64,
        amount: f64,
    ) -> Result<()> {
        let cache = self.trade_prefix_by_index.borrow();
        if let Some(Some(prefix)) = cache.get(slot_index) {
            return publish_write(&self.publisher, prefix.total_len, "trade", |buf| {
                Ok(write_trade_payload_with_prefix(
                    buf,
                    prefix,
                    id,
                    timestamp_us,
                    side,
                    price,
                    amount,
                ))
            });
        }
        drop(cache);

        let mut by_symbol = self.trade_prefix_by_symbol.borrow_mut();
        let mut by_index = self.trade_prefix_by_index.borrow_mut();
        ensure_trade_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefix = by_index[slot_index].as_ref().expect("prefix inserted");
        publish_write(&self.publisher, prefix.total_len, "trade", |buf| {
            Ok(write_trade_payload_with_prefix(
                buf,
                prefix,
                id,
                timestamp_us,
                side,
                price,
                amount,
            ))
        })
    }
}

impl SpreadIncrementalPublisher {
    pub fn new_open_or_create(venue_slug: &str) -> Result<Self> {
        Self::new_open_or_create_with_root(venue_slug, DEFAULT_DAT_SERVICE_ROOT)
    }

    pub fn new_open_or_create_with_root(venue_slug: &str, service_root: &str) -> Result<Self> {
        SpreadPbsPublisherPool::default().incremental_for(venue_slug, service_root)
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    pub fn publish(&self, data: &[u8]) -> Result<()> {
        publish_padded(&self.publisher, data, "incremental")
    }

    pub fn seed_symbols(&self, symbols: &[String]) -> Result<()> {
        let mut cache = self.incremental_prefix_by_symbol.borrow_mut();
        let mut by_index = self.incremental_prefix_by_index.borrow_mut();
        seed_incremental_prefixes(&mut cache, &mut by_index, symbols)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_chunk(
        &self,
        symbol: &str,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids: &[Level],
        bids_start: usize,
        bids_count: usize,
        asks: &[Level],
        asks_start: usize,
        asks_count: usize,
        chunk_idx: usize,
        total_chunks: usize,
    ) -> Result<()> {
        let min_len = incremental_payload_len(symbol, bids_count, asks_count);
        publish_write(&self.publisher, min_len, "incremental", |buf| {
            write_incremental_payload(
                buf,
                symbol,
                first_update_id,
                final_update_id,
                timestamp,
                is_snapshot,
                bids,
                bids_start,
                bids_count,
                asks,
                asks_start,
                asks_count,
                chunk_idx,
                total_chunks,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_chunk_from_levels<B: PayloadLevel, A: PayloadLevel>(
        &self,
        symbol: &str,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids: &[B],
        bids_start: usize,
        bids_count: usize,
        asks: &[A],
        asks_start: usize,
        asks_count: usize,
        chunk_idx: usize,
        total_chunks: usize,
    ) -> Result<()> {
        let min_len = incremental_payload_len(symbol, bids_count, asks_count);
        publish_write(&self.publisher, min_len, "incremental", |buf| {
            write_incremental_payload_from_levels(
                buf,
                symbol,
                first_update_id,
                final_update_id,
                timestamp,
                is_snapshot,
                bids,
                bids_start,
                bids_count,
                asks,
                asks_start,
                asks_count,
                chunk_idx,
                total_chunks,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_chunk_for_slot<B: PayloadLevel, A: PayloadLevel>(
        &self,
        slot_index: usize,
        symbol: &str,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids: &[B],
        bids_start: usize,
        bids_count: usize,
        asks: &[A],
        asks_start: usize,
        asks_count: usize,
        chunk_idx: usize,
        total_chunks: usize,
    ) -> Result<()> {
        let cache = self.incremental_prefix_by_index.borrow();
        if let Some(Some(prefix)) = cache.get(slot_index) {
            let min_len = prefix.total_len(bids_count, asks_count);
            return publish_write(&self.publisher, min_len, "incremental", |buf| {
                Ok(write_incremental_payload_from_levels_with_prefix(
                    buf,
                    prefix,
                    first_update_id,
                    final_update_id,
                    timestamp,
                    is_snapshot,
                    bids,
                    bids_start,
                    bids_count,
                    asks,
                    asks_start,
                    asks_count,
                    chunk_idx,
                    total_chunks,
                ))
            });
        }
        drop(cache);

        let mut by_symbol = self.incremental_prefix_by_symbol.borrow_mut();
        let mut by_index = self.incremental_prefix_by_index.borrow_mut();
        ensure_incremental_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefix = by_index[slot_index].as_ref().expect("prefix inserted");
        let min_len = prefix.total_len(bids_count, asks_count);
        publish_write(&self.publisher, min_len, "incremental", |buf| {
            Ok(write_incremental_payload_from_levels_with_prefix(
                buf,
                prefix,
                first_update_id,
                final_update_id,
                timestamp,
                is_snapshot,
                bids,
                bids_start,
                bids_count,
                asks,
                asks_start,
                asks_count,
                chunk_idx,
                total_chunks,
            ))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_chunk_from_iter<B, A, BL, AL>(
        &self,
        symbol: &str,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids: B,
        bids_count: usize,
        asks: A,
        asks_count: usize,
        chunk_idx: usize,
        total_chunks: usize,
    ) -> Result<()>
    where
        B: IntoIterator<Item = BL>,
        A: IntoIterator<Item = AL>,
        BL: PayloadLevel,
        AL: PayloadLevel,
    {
        let min_len = incremental_payload_len(symbol, bids_count, asks_count);
        publish_write(&self.publisher, min_len, "incremental", |buf| {
            write_incremental_payload_from_iter(
                buf,
                symbol,
                first_update_id,
                final_update_id,
                timestamp,
                is_snapshot,
                bids,
                bids_count,
                asks,
                asks_count,
                chunk_idx,
                total_chunks,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_chunk_from_iter_for_slot<B, A, BL, AL>(
        &self,
        slot_index: usize,
        symbol: &str,
        first_update_id: i64,
        final_update_id: i64,
        timestamp: i64,
        is_snapshot: bool,
        bids: B,
        bids_count: usize,
        asks: A,
        asks_count: usize,
        chunk_idx: usize,
        total_chunks: usize,
    ) -> Result<()>
    where
        B: IntoIterator<Item = BL>,
        A: IntoIterator<Item = AL>,
        BL: PayloadLevel,
        AL: PayloadLevel,
    {
        let cache = self.incremental_prefix_by_index.borrow();
        if let Some(Some(prefix)) = cache.get(slot_index) {
            let min_len = prefix.total_len(bids_count, asks_count);
            return publish_write(&self.publisher, min_len, "incremental", |buf| {
                Ok(write_incremental_payload_from_iter_with_prefix(
                    buf,
                    prefix,
                    first_update_id,
                    final_update_id,
                    timestamp,
                    is_snapshot,
                    bids,
                    bids_count,
                    asks,
                    asks_count,
                    chunk_idx,
                    total_chunks,
                ))
            });
        }
        drop(cache);

        let mut by_symbol = self.incremental_prefix_by_symbol.borrow_mut();
        let mut by_index = self.incremental_prefix_by_index.borrow_mut();
        ensure_incremental_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefix = by_index[slot_index].as_ref().expect("prefix inserted");
        let min_len = prefix.total_len(bids_count, asks_count);
        publish_write(&self.publisher, min_len, "incremental", |buf| {
            Ok(write_incremental_payload_from_iter_with_prefix(
                buf,
                prefix,
                first_update_id,
                final_update_id,
                timestamp,
                is_snapshot,
                bids,
                bids_count,
                asks,
                asks_count,
                chunk_idx,
                total_chunks,
            ))
        })
    }
}

impl SpreadDerivativesPublisher {
    pub fn new_open_or_create(venue_slug: &str) -> Result<Self> {
        Self::new_open_or_create_with_root(venue_slug, DEFAULT_DAT_SERVICE_ROOT)
    }

    pub fn new_open_or_create_with_root(venue_slug: &str, service_root: &str) -> Result<Self> {
        SpreadPbsPublisherPool::default().derivatives_for(venue_slug, service_root)
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    pub fn publish(&self, data: &[u8]) -> Result<()> {
        publish_padded(&self.publisher, data, "derivatives")
    }

    pub fn seed_symbols(&self, symbols: &[String]) -> Result<()> {
        let mut cache = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        seed_derivatives_prefixes(&mut cache, &mut by_index, symbols)
    }

    pub fn publish_mark_price(&self, symbol: &str, price: f64, timestamp: i64) -> Result<()> {
        let min_len = mark_price_payload_len(symbol);
        publish_write(&self.publisher, min_len, "derivatives", |buf| {
            write_price_payload(buf, MktMsgType::MarkPrice, symbol, price, timestamp)
        })
    }

    pub fn publish_mark_price_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        price: f64,
        timestamp: i64,
    ) -> Result<()> {
        let cache = self.derivatives_prefix_by_index.borrow();
        if let Some(Some(prefixes)) = cache.get(slot_index) {
            return publish_write(
                &self.publisher,
                prefixes.mark.total_len,
                "derivatives",
                |buf| {
                    Ok(write_price_payload_with_prefix(
                        buf,
                        &prefixes.mark,
                        price,
                        timestamp,
                    ))
                },
            );
        }
        drop(cache);

        let mut by_symbol = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        ensure_derivatives_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefixes = by_index[slot_index].as_ref().expect("prefix inserted");
        publish_write(
            &self.publisher,
            prefixes.mark.total_len,
            "derivatives",
            |buf| {
                Ok(write_price_payload_with_prefix(
                    buf,
                    &prefixes.mark,
                    price,
                    timestamp,
                ))
            },
        )
    }

    pub fn publish_index_price(&self, symbol: &str, price: f64, timestamp: i64) -> Result<()> {
        let min_len = mark_price_payload_len(symbol);
        publish_write(&self.publisher, min_len, "derivatives", |buf| {
            write_price_payload(buf, MktMsgType::IndexPrice, symbol, price, timestamp)
        })
    }

    pub fn publish_index_price_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        price: f64,
        timestamp: i64,
    ) -> Result<()> {
        let cache = self.derivatives_prefix_by_index.borrow();
        if let Some(Some(prefixes)) = cache.get(slot_index) {
            return publish_write(
                &self.publisher,
                prefixes.index.total_len,
                "derivatives",
                |buf| {
                    Ok(write_price_payload_with_prefix(
                        buf,
                        &prefixes.index,
                        price,
                        timestamp,
                    ))
                },
            );
        }
        drop(cache);

        let mut by_symbol = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        ensure_derivatives_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefixes = by_index[slot_index].as_ref().expect("prefix inserted");
        publish_write(
            &self.publisher,
            prefixes.index.total_len,
            "derivatives",
            |buf| {
                Ok(write_price_payload_with_prefix(
                    buf,
                    &prefixes.index,
                    price,
                    timestamp,
                ))
            },
        )
    }

    pub fn publish_funding_rate(
        &self,
        symbol: &str,
        funding_rate: f64,
        next_funding_time: i64,
        timestamp: i64,
    ) -> Result<()> {
        let min_len = funding_rate_payload_len(symbol);
        publish_write(&self.publisher, min_len, "derivatives", |buf| {
            write_funding_rate_payload(buf, symbol, funding_rate, next_funding_time, timestamp)
        })
    }

    pub fn publish_funding_rate_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        funding_rate: f64,
        next_funding_time: i64,
        timestamp: i64,
    ) -> Result<()> {
        let cache = self.derivatives_prefix_by_index.borrow();
        if let Some(Some(prefixes)) = cache.get(slot_index) {
            return publish_write(
                &self.publisher,
                prefixes.funding.total_len,
                "derivatives",
                |buf| {
                    Ok(write_funding_rate_payload_with_prefix(
                        buf,
                        &prefixes.funding,
                        funding_rate,
                        next_funding_time,
                        timestamp,
                    ))
                },
            );
        }
        drop(cache);

        let mut by_symbol = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        ensure_derivatives_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefixes = by_index[slot_index].as_ref().expect("prefix inserted");
        publish_write(
            &self.publisher,
            prefixes.funding.total_len,
            "derivatives",
            |buf| {
                Ok(write_funding_rate_payload_with_prefix(
                    buf,
                    &prefixes.funding,
                    funding_rate,
                    next_funding_time,
                    timestamp,
                ))
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_mark_price_bundle_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        mark_price: Option<f64>,
        index_price: Option<f64>,
        funding_rate: Option<f64>,
        next_funding_time: Option<i64>,
        timestamp: i64,
    ) -> Result<usize> {
        let mut count = 0usize;
        let cache = self.derivatives_prefix_by_index.borrow();
        if let Some(Some(prefixes)) = cache.get(slot_index) {
            if let Some(price) = mark_price {
                publish_write(
                    &self.publisher,
                    prefixes.mark.total_len,
                    "derivatives",
                    |buf| {
                        Ok(write_price_payload_with_prefix(
                            buf,
                            &prefixes.mark,
                            price,
                            timestamp,
                        ))
                    },
                )?;
                count += 1;
            }
            if let Some(price) = index_price {
                publish_write(
                    &self.publisher,
                    prefixes.index.total_len,
                    "derivatives",
                    |buf| {
                        Ok(write_price_payload_with_prefix(
                            buf,
                            &prefixes.index,
                            price,
                            timestamp,
                        ))
                    },
                )?;
                count += 1;
            }
            if let (Some(rate), Some(next_time)) = (funding_rate, next_funding_time) {
                publish_write(
                    &self.publisher,
                    prefixes.funding.total_len,
                    "derivatives",
                    |buf| {
                        Ok(write_funding_rate_payload_with_prefix(
                            buf,
                            &prefixes.funding,
                            rate,
                            next_time,
                            timestamp,
                        ))
                    },
                )?;
                count += 1;
            }
            return Ok(count);
        }
        drop(cache);

        let mut by_symbol = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        let prefixes =
            derivatives_prefixes_for_slot(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        if let Some(price) = mark_price {
            publish_write(
                &self.publisher,
                prefixes.mark.total_len,
                "derivatives",
                |buf| {
                    Ok(write_price_payload_with_prefix(
                        buf,
                        &prefixes.mark,
                        price,
                        timestamp,
                    ))
                },
            )?;
            count += 1;
        }
        if let Some(price) = index_price {
            publish_write(
                &self.publisher,
                prefixes.index.total_len,
                "derivatives",
                |buf| {
                    Ok(write_price_payload_with_prefix(
                        buf,
                        &prefixes.index,
                        price,
                        timestamp,
                    ))
                },
            )?;
            count += 1;
        }
        if let (Some(rate), Some(next_time)) = (funding_rate, next_funding_time) {
            publish_write(
                &self.publisher,
                prefixes.funding.total_len,
                "derivatives",
                |buf| {
                    Ok(write_funding_rate_payload_with_prefix(
                        buf,
                        &prefixes.funding,
                        rate,
                        next_time,
                        timestamp,
                    ))
                },
            )?;
            count += 1;
        }
        Ok(count)
    }

    pub fn publish_liquidation(
        &self,
        symbol: &str,
        side: char,
        amount: f64,
        price: f64,
        timestamp: i64,
    ) -> Result<()> {
        let min_len = liquidation_payload_len(symbol);
        publish_write(&self.publisher, min_len, "derivatives", |buf| {
            write_liquidation_payload(buf, symbol, side, amount, price, timestamp)
        })
    }

    pub fn publish_liquidation_for_slot(
        &self,
        slot_index: usize,
        symbol: &str,
        side: char,
        amount: f64,
        price: f64,
        timestamp: i64,
    ) -> Result<()> {
        let cache = self.derivatives_prefix_by_index.borrow();
        if let Some(Some(prefixes)) = cache.get(slot_index) {
            return publish_write(
                &self.publisher,
                prefixes.liquidation.total_len,
                "derivatives",
                |buf| {
                    Ok(write_liquidation_payload_with_prefix(
                        buf,
                        &prefixes.liquidation,
                        side,
                        amount,
                        price,
                        timestamp,
                    ))
                },
            );
        }
        drop(cache);

        let mut by_symbol = self.derivatives_prefix_by_symbol.borrow_mut();
        let mut by_index = self.derivatives_prefix_by_index.borrow_mut();
        ensure_derivatives_prefix_at_index(&mut by_symbol, &mut by_index, symbol, slot_index)?;
        let prefixes = by_index[slot_index].as_ref().expect("prefix inserted");
        publish_write(
            &self.publisher,
            prefixes.liquidation.total_len,
            "derivatives",
            |buf| {
                Ok(write_liquidation_payload_with_prefix(
                    buf,
                    &prefixes.liquidation,
                    side,
                    amount,
                    price,
                    timestamp,
                ))
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::msg::mkt_msg::{
        AskBidSpreadMsg, FundingRateMsg, IncMsg, IndexPriceMsg, LiquidationMsg, MarkPriceMsg,
        TradeMsg,
    };
    use runtime_common::ipc_service_name::{
        BINANCE_FUTURES_BBO_SERVICE, BINANCE_FUTURES_DERIVATIVES_SERVICE,
    };

    #[test]
    fn native_binance_services_deliver_to_more_than_128_subscriber_nodes() {
        let directory =
            std::env::temp_dir().join(format!("native_binance_ipc_{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(directory.as_os_str().as_encoded_bytes()).unwrap(),
        );
        {
            let pool = SpreadPbsPublisherPool::with_test_config(config.clone());
            let bbo = pool.bbo_for("binance-futures", "spread_pbs").unwrap();
            let derivatives = pool.derivatives_for("binance-futures", "dat_pbs").unwrap();
            let bbo_name = ServiceName::new(BINANCE_FUTURES_BBO_SERVICE).unwrap();
            let derivatives_name = ServiceName::new(BINANCE_FUTURES_DERIVATIVES_SERVICE).unwrap();
            let mut subscribers = Vec::new();
            for _ in 0..129 {
                let node = NodeBuilder::new()
                    .config(&config)
                    .create::<ipc::Service>()
                    .unwrap();
                let bbo_service = node
                    .service_builder(&bbo_name)
                    .publish_subscribe::<[u8; SPREAD_PAYLOAD_BYTES]>()
                    .open()
                    .unwrap();
                let derivatives_service = node
                    .service_builder(&derivatives_name)
                    .publish_subscribe::<[u8; DERIVATIVES_PAYLOAD_BYTES]>()
                    .open()
                    .unwrap();
                let bbo_subscriber = bbo_service.subscriber_builder().buffer_size(1).create();
                let derivatives_subscriber = derivatives_service
                    .subscriber_builder()
                    .buffer_size(1)
                    .create();
                subscribers.push((bbo_subscriber.unwrap(), derivatives_subscriber.unwrap()));
            }
            bbo.publish_bbo("BTCUSDT", 123, 100.0, 1.0, 101.0, 2.0)
                .unwrap();
            derivatives
                .publish_mark_price("BTCUSDT", 100.5, 123)
                .unwrap();
            for (bbo_subscriber, derivatives_subscriber) in subscribers {
                let quote = bbo_subscriber.receive().unwrap().unwrap();
                assert_eq!(AskBidSpreadMsg::get_symbol(quote.payload()), "BTCUSDT");
                let mark_price = derivatives_subscriber.receive().unwrap().unwrap();
                assert_eq!(MarkPriceMsg::get_mark_price(mark_price.payload()), 100.5);
            }
        }
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn futures_bbo_coexists_with_fr_and_keeps_venues_isolated() {
        let directory =
            std::env::temp_dir().join(format!("futures_bbo_ipc_{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(directory.as_os_str().as_encoded_bytes()).unwrap(),
        );
        {
            let mut pool = SpreadPbsPublisherPool::default();
            pool.small.node_config = Some(config.clone());
            let node = NodeBuilder::new()
                .config(&config)
                .create::<ipc::Service>()
                .unwrap();
            let mut publishers = Vec::new();
            let mut services = Vec::new();
            let mut subscribers = Vec::new();
            for root in [
                SpreadPbsPublishRoots::production(),
                SpreadPbsPublishRoots::futures_bbo(false),
                SpreadPbsPublishRoots::futures_bbo(true),
            ] {
                for venue in ["gate-futures", "bitget-futures"] {
                    let publisher = pool.bbo_for(venue, root.spread_root()).unwrap();
                    assert_eq!(
                        publisher.service_name(),
                        format!("{}/{venue}/ask_bid_spread", root.spread_root())
                    );
                    let service = node
                        .service_builder(&ServiceName::new(publisher.service_name()).unwrap())
                        .publish_subscribe::<[u8; SPREAD_PAYLOAD_BYTES]>()
                        .open()
                        .unwrap();
                    subscribers.push(service.subscriber_builder().create().unwrap());
                    services.push(service);
                    publishers.push(publisher);
                }
            }
            for (index, publisher) in publishers.iter().enumerate() {
                publisher
                    .publish_bbo("BTCUSDT", 123, 100.0, index as f64, 101.0, 2.0)
                    .unwrap();
            }
            for (index, subscriber) in subscribers.iter().enumerate() {
                let sample = subscriber.receive().unwrap().expect("own channel BBO");
                assert_eq!(AskBidSpreadMsg::get_symbol(sample.payload()), "BTCUSDT");
                assert_eq!(AskBidSpreadMsg::get_timestamp(sample.payload()), 123);
                assert_eq!(
                    AskBidSpreadMsg::get_bid_amount(sample.payload()),
                    index as f64
                );
                assert!(
                    subscriber.receive().unwrap().is_none(),
                    "cross-channel message leak"
                );
            }
        }
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn combined_binance_streams_share_ipc_without_sharing_symbol_slots() {
        let root = format!(
            "bbo_merge_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let directory = std::env::temp_dir().join(&root);
        std::fs::create_dir(&directory).unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(directory.as_os_str().as_encoded_bytes()).unwrap(),
        );
        let mut pool = SpreadPbsPublisherPool::default();
        pool.small.node_config = Some(config.clone());
        pool.incremental.node_config = Some(config.clone());
        // COIN-M may finish metadata loading before USD-M.
        let coin = pool.bbo_for("binance-coin-futures", &root).unwrap();
        let linear = pool.bbo_for("binance-futures", &root).unwrap();
        assert!(Rc::ptr_eq(&coin.publisher, &linear.publisher));
        assert_eq!(
            coin.service_name(),
            format!("{root}/binance-futures/ask_bid_spread")
        );
        coin.seed_symbols(&["BTCUSD_PERP".into()]).unwrap();
        linear
            .seed_symbols(&["BTCUSDT".into(), "BTCUSDC".into()])
            .unwrap();

        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let service = node
            .service_builder(&ServiceName::new(linear.service_name()).unwrap())
            .publish_subscribe::<[u8; SPREAD_PAYLOAD_BYTES]>()
            .open()
            .unwrap();
        let subscriber = service.subscriber_builder().create().unwrap();
        let cases = [
            (&linear, 0, "BTCUSDT", 1.0),
            (&coin, 0, "BTCUSD_PERP", 100.0),
            (&linear, 1, "BTCUSDC", 2.0),
            // A newly listed coin symbol must not overwrite USD-M slot 1.
            (&coin, 1, "ETHUSD_PERP", 200.0),
            (&linear, 1, "BTCUSDC", 3.0),
        ];
        for (publisher, slot, symbol, amount) in cases {
            publisher
                .publish_bbo_for_slot(slot, symbol, 123, 50_000.0, amount, 50_001.0, amount + 1.0)
                .unwrap();
        }
        for (_, _, symbol, amount) in cases {
            let sample = subscriber.receive().unwrap().expect("combined BBO message");
            assert_eq!(AskBidSpreadMsg::get_symbol(sample.payload()), symbol);
            assert_eq!(AskBidSpreadMsg::get_bid_amount(sample.payload()), amount);
            assert_eq!(AskBidSpreadMsg::get_timestamp(sample.payload()), 123);
        }
        assert!(subscriber.receive().unwrap().is_none());
        {
            let linear_trade = pool.trade_for("binance-futures", &root).unwrap();
            let coin_trade = pool.trade_for("binance-coin-futures", &root).unwrap();
            let linear_inc = pool.incremental_for("binance-futures", &root).unwrap();
            let coin_inc = pool.incremental_for("binance-coin-futures", &root).unwrap();
            let linear_drv = pool.derivatives_for("binance-futures", &root).unwrap();
            let coin_drv = pool.derivatives_for("binance-coin-futures", &root).unwrap();
            assert!(Rc::ptr_eq(&linear_trade.publisher, &coin_trade.publisher));
            assert!(Rc::ptr_eq(&linear_inc.publisher, &coin_inc.publisher));
            assert!(Rc::ptr_eq(&linear_drv.publisher, &coin_drv.publisher));
            assert_eq!(
                linear_trade.service_name(),
                format!("{root}/binance-futures/trade")
            );
            assert_eq!(
                linear_inc.service_name(),
                format!("{root}/binance-futures/incremental")
            );
            assert_eq!(
                linear_drv.service_name(),
                format!("{root}/binance-futures/derivatives")
            );
            let trade_service = node
                .service_builder(&ServiceName::new(linear_trade.service_name()).unwrap())
                .publish_subscribe::<[u8; TRADE_PAYLOAD_BYTES]>()
                .open()
                .unwrap();
            let trades = trade_service.subscriber_builder().create().unwrap();
            let inc_service = node
                .service_builder(&ServiceName::new(linear_inc.service_name()).unwrap())
                .publish_subscribe::<[u8; INCREMENTAL_PAYLOAD_BYTES]>()
                .open()
                .unwrap();
            let increments = inc_service.subscriber_builder().create().unwrap();
            let drv_service = node
                .service_builder(&ServiceName::new(linear_drv.service_name()).unwrap())
                .publish_subscribe::<[u8; DERIVATIVES_PAYLOAD_BYTES]>()
                .open()
                .unwrap();
            let derivatives = drv_service.subscriber_builder().create().unwrap();
            let streams = [
                (&linear_trade, &linear_inc, &linear_drv),
                (&coin_trade, &coin_inc, &coin_drv),
            ];
            // Same source slot numbers, interleaved USD-M and COIN-M traffic.
            for (source, slot, symbol, amount) in [
                (0, 0, "BTCUSDT", 1.0),
                (1, 0, "BTCUSD_PERP", 100.0),
                (0, 1, "BTCUSDC", 2.0),
                (1, 1, "ETHUSD_PERP", 200.0),
                (0, 1, "BTCUSDC", 3.0),
            ] {
                let (trade, inc, drv) = streams[source];
                trade
                    .publish_trade_for_slot(slot, symbol, 10, 123, 'B', 50_000.0, amount)
                    .unwrap();
                let expected =
                    TradeMsg::create(symbol.into(), 10, 123, 'B', 50_000.0, amount).to_bytes();
                assert_eq!(
                    &trades.receive().unwrap().unwrap().payload()[..expected.len()],
                    &expected[..]
                );

                let bids = [Level::from_values(50_000.0, amount)];
                let asks = [Level::from_values(50_001.0, amount + 1.0)];
                inc.publish_chunk_for_slot(
                    slot, symbol, 10, 11, 123, false, &bids, 0, 1, &asks, 0, 1, 0, 1,
                )
                .unwrap();
                let mut expected = IncMsg::create(symbol.into(), 10, 11, 123, false, 1, 1);
                expected.set_is_last(true);
                expected.set_bid_level(0, bids[0]);
                expected.set_ask_level(0, asks[0]);
                let expected = expected.to_bytes();
                assert_eq!(
                    &increments.receive().unwrap().unwrap().payload()[..expected.len()],
                    &expected[..]
                );

                assert_eq!(
                    drv.publish_mark_price_bundle_for_slot(
                        slot,
                        symbol,
                        Some(50_000.0),
                        Some(49_999.0),
                        Some(0.0001),
                        Some(456),
                        123
                    )
                    .unwrap(),
                    3
                );
                for expected in [
                    MarkPriceMsg::create(symbol.into(), 50_000.0, 123).to_bytes(),
                    IndexPriceMsg::create(symbol.into(), 49_999.0, 123).to_bytes(),
                    FundingRateMsg::create(symbol.into(), 0.0001, 456, 123).to_bytes(),
                ] {
                    assert_eq!(
                        &derivatives.receive().unwrap().unwrap().payload()[..expected.len()],
                        &expected[..]
                    );
                }
            }
            assert!(trades.receive().unwrap().is_none());
            assert!(increments.receive().unwrap().is_none());
            assert!(derivatives.receive().unwrap().is_none());
        }
        // Another deployment still cannot write to the same service.
        let mut other = SpreadPbsPublisherPool::default();
        other.small.node_config = Some(config);
        assert!(other.bbo_for("binance-coin-futures", &root).is_err());
        drop(subscriber);
        drop(service);
        drop(node);
        drop(linear);
        drop(coin);
        drop(pool);
        drop(other);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn direct_bbo_writer_matches_ask_bid_spread_msg_bytes() {
        let expected = AskBidSpreadMsg::create(
            "BTCUSDT".to_string(),
            1_700_000_000_123_456,
            100.1,
            2.3,
            100.2,
            3.4,
        )
        .to_bytes();
        let mut buf = [0u8; SPREAD_PAYLOAD_BYTES];
        let written = write_bbo_payload(
            &mut buf,
            "BTCUSDT",
            1_700_000_000_123_456,
            100.1,
            2.3,
            100.2,
            3.4,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn cached_bbo_prefix_writer_matches_ask_bid_spread_msg_bytes() {
        let expected = AskBidSpreadMsg::create(
            "ETHUSDT".to_string(),
            1_700_000_000_654_321,
            2000.1,
            5.6,
            2000.2,
            7.8,
        )
        .to_bytes();
        let prefix = BboPayloadPrefix::new("ETHUSDT").unwrap();
        let mut buf = [0u8; SPREAD_PAYLOAD_BYTES];
        let written = write_bbo_payload_with_prefix(
            &mut buf,
            &prefix,
            1_700_000_000_654_321,
            2000.1,
            5.6,
            2000.2,
            7.8,
        );
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn direct_trade_writer_matches_trade_msg_bytes() {
        let expected = TradeMsg::create(
            "ETHUSDT".to_string(),
            9001,
            1_700_000_000_123_456,
            'S',
            2000.5,
            0.75,
        )
        .to_bytes();
        let mut buf = [0u8; TRADE_PAYLOAD_BYTES];
        let written = write_trade_payload(
            &mut buf,
            "ETHUSDT",
            9001,
            1_700_000_000_123_456,
            'S',
            2000.5,
            0.75,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn cached_trade_prefix_writer_matches_trade_msg_bytes() {
        let expected = TradeMsg::create(
            "ETHUSDT".to_string(),
            9001,
            1_700_000_000_123_456,
            'S',
            2000.5,
            0.75,
        )
        .to_bytes();
        let prefix = TradePayloadPrefix::new("ETHUSDT").unwrap();
        let mut buf = [0u8; TRADE_PAYLOAD_BYTES];
        let written = write_trade_payload_with_prefix(
            &mut buf,
            &prefix,
            9001,
            1_700_000_000_123_456,
            'S',
            2000.5,
            0.75,
        );
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn bbo_prefix_seed_is_idempotent() {
        let mut cache = fast_hash_map();
        let mut by_index = Vec::new();
        let symbols = ["BTCUSDT".to_string(), "ETHUSDT".to_string()];
        seed_bbo_prefixes(&mut cache, &mut by_index, &symbols).unwrap();
        seed_bbo_prefixes(&mut cache, &mut by_index, &symbols).unwrap();

        assert_eq!(cache.len(), 2);
        assert_eq!(by_index.len(), 2);
        assert_eq!(cache.get("BTCUSDT").unwrap().len, 15);
        assert_eq!(cache.get("ETHUSDT").unwrap().len, 15);
    }

    #[test]
    fn direct_incremental_writer_matches_inc_msg_bytes() {
        let bids = vec![
            Level::from_values(100.0, 1.0),
            Level::from_values(99.5, 2.0),
        ];
        let asks = vec![
            Level::from_values(101.0, 3.0),
            Level::from_values(101.5, 4.0),
        ];
        let mut msg = IncMsg::create("BTCUSDT".to_string(), 10, 11, 123_456, false, 1, 2);
        msg.set_chunk_index(2);
        msg.set_is_last(true);
        msg.set_bid_level(0, bids[1]);
        msg.set_ask_level(0, asks[0]);
        msg.set_ask_level(1, asks[1]);
        let expected = msg.to_bytes();

        let mut buf = [0u8; INCREMENTAL_PAYLOAD_BYTES];
        let written = write_incremental_payload(
            &mut buf, "BTCUSDT", 10, 11, 123_456, false, &bids, 1, 1, &asks, 0, 2, 2, 3,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn cached_incremental_prefix_writer_matches_inc_msg_bytes() {
        let bids = vec![
            Level::from_values(100.0, 1.0),
            Level::from_values(99.5, 2.0),
        ];
        let asks = vec![
            Level::from_values(101.0, 3.0),
            Level::from_values(101.5, 4.0),
        ];
        let mut msg = IncMsg::create("BTCUSDT".to_string(), 10, 11, 123_456, false, 1, 2);
        msg.set_chunk_index(2);
        msg.set_is_last(true);
        msg.set_bid_level(0, bids[1]);
        msg.set_ask_level(0, asks[0]);
        msg.set_ask_level(1, asks[1]);
        let expected = msg.to_bytes();

        let prefix = IncrementalPayloadPrefix::new("BTCUSDT").unwrap();
        let mut buf = [0u8; INCREMENTAL_PAYLOAD_BYTES];
        let written = write_incremental_payload_from_levels_with_prefix(
            &mut buf, &prefix, 10, 11, 123_456, false, &bids, 1, 1, &asks, 0, 2, 2, 3,
        );
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn direct_incremental_iter_writer_matches_inc_msg_bytes() {
        let bids = [
            mkt_parsers::binance::Level {
                price: 100.0,
                amount: 1.0,
            },
            mkt_parsers::binance::Level {
                price: 99.5,
                amount: 2.0,
            },
        ];
        let asks = [
            mkt_parsers::binance::Level {
                price: 101.0,
                amount: 3.0,
            },
            mkt_parsers::binance::Level {
                price: 101.5,
                amount: 4.0,
            },
        ];
        let mut msg = IncMsg::create("BTCUSDT".to_string(), 10, 11, 123_456, false, 1, 2);
        msg.set_chunk_index(2);
        msg.set_is_last(true);
        msg.set_bid_level(0, Level::from_values(99.5, 2.0));
        msg.set_ask_level(0, Level::from_values(101.0, 3.0));
        msg.set_ask_level(1, Level::from_values(101.5, 4.0));
        let expected = msg.to_bytes();

        let mut buf = [0u8; INCREMENTAL_PAYLOAD_BYTES];
        let written = write_incremental_payload_from_iter(
            &mut buf,
            "BTCUSDT",
            10,
            11,
            123_456,
            false,
            bids.into_iter().skip(1).take(1),
            1,
            asks.into_iter().take(2),
            2,
            2,
            3,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
        assert!(buf[written..].iter().all(|b| *b == 0));
    }

    #[test]
    fn direct_derivatives_writers_match_msg_bytes() {
        let mut buf = [0u8; DERIVATIVES_PAYLOAD_BYTES];

        let expected =
            MarkPriceMsg::create("BTCUSDT".to_string(), 25.0, 1_700_000_000_001_000).to_bytes();
        let written = write_price_payload(
            &mut buf,
            MktMsgType::MarkPrice,
            "BTCUSDT",
            25.0,
            1_700_000_000_001_000,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected =
            IndexPriceMsg::create("BTCUSDT".to_string(), 24.9, 1_700_000_000_001_000).to_bytes();
        let written = write_price_payload(
            &mut buf,
            MktMsgType::IndexPrice,
            "BTCUSDT",
            24.9,
            1_700_000_000_001_000,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected = FundingRateMsg::create(
            "BTCUSDT".to_string(),
            0.0001,
            1_700_003_600_000_000,
            1_700_000_000_001_000,
        )
        .to_bytes();
        let written = write_funding_rate_payload(
            &mut buf,
            "BTCUSDT",
            0.0001,
            1_700_003_600_000_000,
            1_700_000_000_001_000,
        )
        .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected = LiquidationMsg::create(
            "BTCUSDT".to_string(),
            'S',
            10.0,
            25.2,
            1_700_000_000_000_000,
        )
        .to_bytes();
        let written =
            write_liquidation_payload(&mut buf, "BTCUSDT", 'S', 10.0, 25.2, 1_700_000_000_000_000)
                .unwrap();
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
    }

    #[test]
    fn cached_derivatives_prefix_writers_match_msg_bytes() {
        let mut buf = [0u8; DERIVATIVES_PAYLOAD_BYTES];
        let prefixes = DerivativesPayloadPrefixes::new("BTCUSDT").unwrap();

        let expected =
            MarkPriceMsg::create("BTCUSDT".to_string(), 25.0, 1_700_000_000_001_000).to_bytes();
        let written =
            write_price_payload_with_prefix(&mut buf, &prefixes.mark, 25.0, 1_700_000_000_001_000);
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected =
            IndexPriceMsg::create("BTCUSDT".to_string(), 24.9, 1_700_000_000_001_000).to_bytes();
        let written =
            write_price_payload_with_prefix(&mut buf, &prefixes.index, 24.9, 1_700_000_000_001_000);
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected = FundingRateMsg::create(
            "BTCUSDT".to_string(),
            0.0001,
            1_700_003_600_000_000,
            1_700_000_000_001_000,
        )
        .to_bytes();
        let written = write_funding_rate_payload_with_prefix(
            &mut buf,
            &prefixes.funding,
            0.0001,
            1_700_003_600_000_000,
            1_700_000_000_001_000,
        );
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);

        let expected = LiquidationMsg::create(
            "BTCUSDT".to_string(),
            'S',
            10.0,
            25.2,
            1_700_000_000_000_000,
        )
        .to_bytes();
        let written = write_liquidation_payload_with_prefix(
            &mut buf,
            &prefixes.liquidation,
            'S',
            10.0,
            25.2,
            1_700_000_000_000_000,
        );
        assert_eq!(written, expected.len());
        assert_eq!(&buf[..written], &expected[..]);
    }
}
