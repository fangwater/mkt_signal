//! 行情频道模块 - 单例访问模式
//!
//! 订阅 open/hedge 两端的行情，维护价差与资金费率数据
//!
//! 数据结构：TradingVenue -> HashMap<Symbol, Value>

use anyhow::{Context, Result};
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use log::{debug, info, warn};
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::common::{FundingRateData, Quote};
use super::symbol_list::SymbolList;
use super::ArbDecision;
use iceoryx2::service::builder::publish_subscribe::PublishSubscribeOpenError;
use mkt_parsers::msg::mkt_msg::{
    get_msg_type, AskBidSpreadMsg, FundingRateMsg, IndexPriceMsg, MarkPriceMsg, MktMsgType,
};
use mkt_parsers::symbol_match::{
    normalize_symbol_for_premium_pair, normalize_symbol_for_whitelist,
};
use order_common::TradingVenue;
use rolling_common::kll_quantile::segmented_quantiles_linear;
use runtime_common::ipc_service_name::binance_futures_market_data_capacity;
use runtime_common::time_util::get_timestamp_us;

// 常量定义
const MARKET_DATA_PAYLOAD: usize = 128;
const MARKET_DATA_MAX_SUBSCRIBERS: usize = 64;
const MARKET_DATA_SUBSCRIBER_MAX_BUFFER: usize = 8192;
pub(crate) const ASKBID_HISTORY_SIZE: usize = 100;
const DERIVATIVES_HISTORY_SIZE: usize = 50;
const DERIVATIVES_DRAIN_BUDGET: usize = 1024;
const DECISION_QUOTE_AGE_KLL_CAPACITY: usize = 10_000;
const DECISION_QUOTE_AGE_KLL_MAX_WINDOW: Duration = Duration::from_secs(60);
const GATE_FUNDING_RATE_SMOOTHING_SAMPLES: usize = 12;

/// Intra BBO 触发抑制阈值（µs）。
/// 老于该阈值的 BBO 仍会更新本地 quote 缓存，但不会触发决策。
const BYBIT_INTRA_BBO_STALE_GATE_US: i64 = 3000;
const BINANCE_INTRA_BBO_STALE_GATE_US: i64 = 2000;

type BboObserver = fn(TradingVenue, &str, Quote, i64);

// Thread-local 单例存储
thread_local! {
    static BBO_OBSERVER: Cell<Option<BboObserver>> = const { Cell::new(None) };
    static MKT_CHANNEL: RefCell<Option<MktChannelInner>> = const { RefCell::new(None) };
    /// 当前进程对 intra BBO 触发应用的 stale gate（µs）。0 = 关闭。
    /// 由 init_singleton_with_mode 在判断 venue pair 后写入。
    static INTRA_BBO_STALE_GATE_US: Cell<i64> = const { Cell::new(0) };
}

fn build_node_name(slug: &str, suffix: &str) -> String {
    format!("trade_signal_{}_{}", slug.replace('-', "_"), suffix)
}

fn is_futures(venue: TradingVenue) -> bool {
    matches!(
        venue,
        TradingVenue::BinanceFutures
            | TradingVenue::BinanceCoinFutures
            | TradingVenue::OkexFutures
            | TradingVenue::BybitFutures
            | TradingVenue::BitgetFutures
            | TradingVenue::BitgetCoinFutures
            | TradingVenue::GateFutures
            | TradingVenue::HyperliquidFutures
    )
}

fn normalize_symbol_key(symbol: &str) -> String {
    // Keep consistent with rolling_metrics/symbol_list: uppercase, remove '-'/'_', strip trailing "SWAP".
    normalize_symbol_for_whitelist(symbol, TradingVenue::OkexFutures)
}

fn normalize_symbol_key_cow(symbol: &str) -> Cow<'_, str> {
    let already_canonical = symbol.is_ascii()
        && !symbol
            .bytes()
            .any(|byte| byte.is_ascii_lowercase() || matches!(byte, b'-' | b'_'))
        && !symbol.ends_with("SWAP")
        && !symbol.ends_with("USDPERP");
    if already_canonical {
        Cow::Borrowed(symbol)
    } else {
        Cow::Owned(normalize_symbol_key(symbol))
    }
}

fn derivative_price_symbol_key(symbol: &str, venue: TradingVenue) -> String {
    if venue == TradingVenue::BinanceCoinFutures {
        normalize_symbol_key(symbol)
    } else {
        normalize_symbol_for_premium_pair(symbol)
    }
}

fn askbid_service_name_for_pair(venue: TradingVenue) -> String {
    format!("spread_pbs/{}/ask_bid_spread", venue.market_data_pub_slug())
}

fn derivatives_service_name(venue: TradingVenue) -> String {
    format!("dat_pbs/{}/derivatives", venue.market_data_pub_slug())
}

pub(crate) fn open_market_data_service(
    node: &Node<ipc::Service>,
    service_name: &str,
    history_size: usize,
) -> Result<PortFactory<ipc::Service, [u8; MARKET_DATA_PAYLOAD], ()>> {
    let name = ServiceName::new(service_name)?;
    let builder = || {
        node.service_builder(&name)
            .publish_subscribe::<[u8; MARKET_DATA_PAYLOAD]>()
            .max_publishers(1)
            .max_subscribers(MARKET_DATA_MAX_SUBSCRIBERS)
            .history_size(history_size)
            .subscriber_max_buffer_size(MARKET_DATA_SUBSCRIBER_MAX_BUFFER)
    };
    let Some(capacity) = binance_futures_market_data_capacity(service_name) else {
        return builder()
            .open_or_create()
            .with_context(|| format!("open or create market data service {service_name}"));
    };
    // Enforce the shared creation capacity only when creating the service.
    // An existing publisher can serve subscribers while its capacity is lower.
    match builder().open() {
        Ok(service) => Ok(service),
        Err(PublishSubscribeOpenError::DoesNotExist) => builder()
            .max_nodes(capacity)
            .max_subscribers(capacity)
            .open_or_create()
            .with_context(|| format!("open or create market data service {service_name}")),
        Err(error) => {
            Err(error).with_context(|| format!("open market data service {service_name}"))
        }
    }
}

fn should_trigger_decision(symbol: &str) -> bool {
    let symbol_list = SymbolList::instance();
    symbol_list.is_in_dump_list(symbol)
        || symbol_list.is_in_fwd_trade_list(symbol)
        || symbol_list.is_in_bwd_trade_list(symbol)
        || symbol_list
            .delist_close_deadline(symbol, get_timestamp_us())
            .is_some()
}

fn funding_rate_data_for_venue(venue: TradingVenue) -> FundingRateData {
    if matches!(venue, TradingVenue::GateFutures) {
        FundingRateData::with_max_series_len(GATE_FUNDING_RATE_SMOOTHING_SAMPLES)
    } else {
        FundingRateData::new()
    }
}

fn mark_dirty_symbol(
    symbol: &str,
    dirty_symbols: &mut Vec<String>,
    dirty_set: &mut HashSet<String>,
) {
    if dirty_set.insert(symbol.to_string()) {
        dirty_symbols.push(symbol.to_string());
    }
}

fn mark_dirty_askbid_symbol(
    symbol: &str,
    trigger_ts: i64,
    dirty_symbols: &mut HashMap<String, i64>,
) {
    if let Some(timestamp) = dirty_symbols.get_mut(symbol) {
        *timestamp = (*timestamp).max(trigger_ts);
    } else {
        dirty_symbols.insert(symbol.to_owned(), trigger_ts);
    }
}

struct DecisionQuoteAgeKll {
    label: String,
    buffer: Vec<f64>,
    window_start: Instant,
}

impl DecisionQuoteAgeKll {
    fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            buffer: Vec::with_capacity(DECISION_QUOTE_AGE_KLL_CAPACITY),
            window_start: Instant::now(),
        }
    }

    fn push(&mut self, age_us: i64) {
        self.maybe_flush();
        self.buffer.push(age_us as f64);
        if self.buffer.len() >= DECISION_QUOTE_AGE_KLL_CAPACITY {
            self.flush();
        }
    }

    fn maybe_flush(&mut self) {
        if self.window_start.elapsed() >= DECISION_QUOTE_AGE_KLL_MAX_WINDOW {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.buffer.is_empty() {
            self.window_start = Instant::now();
            return;
        }

        let qs = [0.50_f32, 0.90, 0.95, 0.99];
        let (n, results) = segmented_quantiles_linear(
            self.buffer.iter().copied(),
            DECISION_QUOTE_AGE_KLL_CAPACITY,
            &qs,
        );
        let p50 = results.first().and_then(|v| *v).unwrap_or(f64::NAN);
        let p90 = results.get(1).and_then(|v| *v).unwrap_or(f64::NAN);
        let p95 = results.get(2).and_then(|v| *v).unwrap_or(f64::NAN);
        let p99 = results.get(3).and_then(|v| *v).unwrap_or(f64::NAN);
        log::info!(
            "mkt_channel[{}] decision_quote_age_us n={} p50={:.0} p90={:.0} p95={:.0} p99={:.0}",
            self.label,
            n,
            p50,
            p90,
            p95,
            p99
        );
        self.buffer.clear();
        self.window_start = Instant::now();
    }
}

fn flush_askbid_dirty_symbols(
    dirty_symbols: &mut HashMap<String, i64>,
    trigger_decisions: bool,
    open_venue: TradingVenue,
    hedge_venue: TradingVenue,
    quotes: &Rc<RefCell<HashMap<TradingVenue, HashMap<String, Quote>>>>,
    stats_triggerable_msgs: &mut u64,
    stats_unlisted_sample: &mut HashSet<String>,
    decision_quote_age: &mut DecisionQuoteAgeKll,
) {
    if dirty_symbols.is_empty() {
        decision_quote_age.maybe_flush();
        return;
    }

    if open_venue == hedge_venue {
        dirty_symbols.clear();
        return;
    }

    if trigger_decisions {
        ArbDecision::poll_input_updates();
    }

    let filter_unlisted_before_spread = trigger_decisions
        && open_venue.trade_engine_exchange() == hedge_venue.trade_engine_exchange();

    for (sym, trigger_ts) in dirty_symbols.drain() {
        let can_trigger = !trigger_decisions || should_trigger_decision(&sym);
        if filter_unlisted_before_spread && !can_trigger {
            if stats_unlisted_sample.len() < 10 {
                stats_unlisted_sample.insert(sym);
            }
            continue;
        }

        let now_us = get_timestamp_us();

        let decision_quote_ts = {
            use super::spread_factor::SpreadFactor;

            let quotes_map = quotes.borrow();
            let open_quote = quotes_map
                .get(&open_venue)
                .and_then(|m| m.get(sym.as_str()))
                .copied();
            let hedge_quote = quotes_map
                .get(&hedge_venue)
                .and_then(|m| m.get(sym.as_str()))
                .copied();
            if let (Some(open_q), Some(hedge_q)) = (open_quote, hedge_quote) {
                if open_q.is_valid() && hedge_q.is_valid() {
                    let spread_factor = SpreadFactor::instance();
                    spread_factor.update(
                        open_venue,
                        sym.as_str(),
                        hedge_venue,
                        sym.as_str(),
                        open_q.bid,
                        open_q.ask,
                        hedge_q.bid,
                        hedge_q.ask,
                    );
                    Some(open_q.ts.max(hedge_q.ts))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if trigger_decisions {
            if !can_trigger {
                if stats_unlisted_sample.len() < 10 {
                    stats_unlisted_sample.insert(sym);
                }
                continue;
            }

            let trigger_age_us = {
                let gate_us = INTRA_BBO_STALE_GATE_US.with(|c| c.get());
                if gate_us > 0 {
                    if trigger_ts <= 0 {
                        continue;
                    }
                    let age_us = now_us.saturating_sub(trigger_ts);
                    if age_us > gate_us {
                        continue;
                    }
                    Some(age_us)
                } else {
                    None
                }
            };
            if let Some(age_us) = trigger_age_us {
                decision_quote_age.push(age_us);
            } else if let Some(quote_ts) = decision_quote_ts.filter(|ts| *ts > 0) {
                decision_quote_age.push(now_us.saturating_sub(quote_ts));
            }
            *stats_triggerable_msgs += 1;
            super::decision_router::trigger_decision(&sym, &sym, open_venue, hedge_venue);
        }
    }

    decision_quote_age.maybe_flush();
}

fn flush_derivatives_dirty_symbols(
    dirty_symbols: &mut Vec<String>,
    dirty_set: &mut HashSet<String>,
    trigger_decisions: bool,
    open_venue: TradingVenue,
    hedge_venue: TradingVenue,
    stats_triggerable_msgs: &mut u64,
    stats_unlisted_sample: &mut HashSet<String>,
) {
    if dirty_symbols.is_empty() {
        return;
    }

    if open_venue == hedge_venue {
        dirty_symbols.clear();
        dirty_set.clear();
        return;
    }

    if trigger_decisions {
        ArbDecision::poll_input_updates();
        for sym in dirty_symbols.iter() {
            let can_trigger = should_trigger_decision(sym);
            if can_trigger {
                *stats_triggerable_msgs += 1;
                super::decision_router::trigger_decision(sym, sym, open_venue, hedge_venue);
            } else if stats_unlisted_sample.len() < 10 {
                stats_unlisted_sample.insert(sym.clone());
            }
        }
    }

    dirty_symbols.clear();
    dirty_set.clear();
}

fn process_askbid_payload(
    payload: &[u8],
    feed_venue: TradingVenue,
    quotes: &Rc<RefCell<HashMap<TradingVenue, HashMap<String, Quote>>>>,
    dirty_symbols: &mut HashMap<String, i64>,
    stats_total_msgs: &mut u64,
    stats_unique_symbols: &mut HashSet<String>,
    stats_last_symbol: &mut String,
) {
    if payload.is_empty() {
        return;
    }

    let msg_type = get_msg_type(payload);
    if msg_type != MktMsgType::AskBidSpread {
        return;
    }

    // 零拷贝解析
    let symbol_raw = AskBidSpreadMsg::get_symbol(payload);
    let feed_venue = feed_venue.market_data_venue_for_symbol(symbol_raw);
    if !quotes.borrow().contains_key(&feed_venue) {
        return;
    }
    let symbol = normalize_symbol_key_cow(symbol_raw);
    let bid_price = AskBidSpreadMsg::get_bid_price(payload);
    let bid_amount = AskBidSpreadMsg::get_bid_amount(payload);
    let ask_price = AskBidSpreadMsg::get_ask_price(payload);
    let ask_amount = AskBidSpreadMsg::get_ask_amount(payload);
    let timestamp = AskBidSpreadMsg::get_timestamp(payload);

    super::local_tlen::update_bbo(
        feed_venue,
        symbol.as_ref(),
        timestamp,
        bid_price,
        bid_amount,
        ask_price,
        ask_amount,
    );

    let quote = Quote {
        bid: bid_price,
        bid_qty: bid_amount,
        ask: ask_price,
        ask_qty: ask_amount,
        ts: timestamp,
    };
    let quote_updated = {
        let mut quotes_map = quotes.borrow_mut();
        if let Some(venue_quotes) = quotes_map.get_mut(&feed_venue) {
            if let Some(entry) = venue_quotes.get_mut(symbol.as_ref()) {
                *entry = quote;
            } else {
                venue_quotes.insert(symbol.as_ref().to_owned(), quote);
            }
            true
        } else {
            false
        }
    };

    if quote_updated {
        let sym = symbol.as_ref();
        if let Some(observe) = BBO_OBSERVER.get() {
            observe(feed_venue, sym, quote, get_timestamp_us());
        }
        *stats_total_msgs += 1;
        stats_last_symbol.clear();
        stats_last_symbol.push_str(sym);
        if !stats_unique_symbols.contains(sym) {
            stats_unique_symbols.insert(sym.to_owned());
        }

        mark_dirty_askbid_symbol(sym, timestamp, dirty_symbols);
    }
}

fn maybe_log_askbid_stats(
    stats_label: &str,
    stats_window_start: &mut Instant,
    stats_total_msgs: &mut u64,
    stats_triggerable_msgs: &mut u64,
    stats_unique_symbols: &mut HashSet<String>,
    stats_unlisted_sample: &mut HashSet<String>,
    stats_last_symbol: &str,
) {
    if stats_window_start.elapsed() < Duration::from_secs(10) {
        return;
    }

    let mut sample: Vec<String> = stats_unlisted_sample.iter().cloned().collect();
    sample.sort();
    debug!(
        "askbid stats: listener={} total_msgs={} triggerable_msgs={} unique_symbols={} last_symbol={} unlisted_sample={}",
        stats_label,
        *stats_total_msgs,
        *stats_triggerable_msgs,
        stats_unique_symbols.len(),
        stats_last_symbol,
        sample.join(",")
    );
    *stats_window_start = Instant::now();
    *stats_total_msgs = 0;
    *stats_triggerable_msgs = 0;
    stats_unique_symbols.clear();
    stats_unlisted_sample.clear();
}

/// MktChannel 单例访问器（零大小类型）
pub struct MktChannel;

/// MktChannel 内部实现，包含所有状态
struct MktChannelInner {
    cqg_markets: HashMap<TradingVenue, crate::cqg_market::Markets>,
    cqg_max_market_age_us: i64,
    /// 盘口数据：TradingVenue -> HashMap<Symbol, Quote>
    quotes: Rc<RefCell<HashMap<TradingVenue, HashMap<String, Quote>>>>,

    /// Funding Rate 数据：TradingVenue -> HashMap<Symbol, FundingRateData>
    funding_rates: Rc<RefCell<HashMap<TradingVenue, HashMap<String, FundingRateData>>>>,

    /// Mark Price 数据：TradingVenue -> HashMap<Symbol, f64> (只存最新值)
    mark_prices: Rc<RefCell<HashMap<TradingVenue, HashMap<String, f64>>>>,

    /// Index Price 数据：TradingVenue -> HashMap<Symbol, f64> (只存最新值)
    index_prices: Rc<RefCell<HashMap<TradingVenue, HashMap<String, f64>>>>,
}

impl MktChannel {
    /// Observe updates on the existing local BBO cache, including invalidations.
    /// The last argument is when the quote became visible in this process (UTC µs).
    pub fn set_bbo_observer(observer: fn(TradingVenue, &str, Quote, i64)) {
        BBO_OBSERVER.set(Some(observer));
    }

    /// 获取全局单例实例
    pub fn instance() -> Self {
        MktChannel
    }

    pub fn is_initialized() -> bool {
        MKT_CHANNEL.with(|mc| mc.borrow().is_some())
    }

    /// 访问内部状态的辅助方法（内部使用）
    fn with_inner<F, R>(f: F) -> R
    where
        F: FnOnce(&MktChannelInner) -> R,
    {
        MKT_CHANNEL.with(|mc| {
            let mc_ref = mc.borrow();
            let inner = mc_ref.as_ref().expect("MktChannel not initialized");
            f(inner)
        })
    }

    /// 初始化单例并启动订阅任务
    ///
    /// open/hedge 由调用方传入；每个 venue 都订阅 ask_bid_spread。
    /// 若某个 venue 是 futures，则额外订阅 funding/mark/index price 衍生品频道。
    pub fn init_singleton(open_venue: TradingVenue, hedge_venue: TradingVenue) -> Result<()> {
        Self::init_singleton_with_mode(open_venue, hedge_venue, true, true)
    }

    /// 初始化只读单例并启动订阅任务，但不触发任何决策逻辑。
    ///
    /// 供 dashboard / 监控类服务复用实时行情与资费缓存，避免误发交易信号。
    pub fn init_singleton_readonly(
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
    ) -> Result<()> {
        Self::init_singleton_with_mode(open_venue, hedge_venue, false, true)
    }

    /// 初始化只包含 spread_pbs BBO 的只读缓存。
    pub fn init_bbo_singleton_readonly(
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
    ) -> Result<()> {
        Self::init_singleton_with_mode(open_venue, hedge_venue, false, false)
    }

    fn init_singleton_with_mode(
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
        trigger_decisions: bool,
        subscribe_derivatives: bool,
    ) -> Result<()> {
        let open_slug = open_venue.data_pub_slug();
        let hedge_slug = hedge_venue.data_pub_slug();

        let is_intra_pair = open_venue.trade_engine_exchange()
            == hedge_venue.trade_engine_exchange()
            && open_venue != hedge_venue;
        let intra_exchange = if is_intra_pair {
            Some(open_venue.trade_engine_exchange())
        } else {
            None
        };
        let derivatives_trigger_decisions = trigger_decisions && !is_intra_pair;
        let gate_us = match intra_exchange {
            Some("bybit") => BYBIT_INTRA_BBO_STALE_GATE_US,
            Some("binance") => BINANCE_INTRA_BBO_STALE_GATE_US,
            _ => 0,
        };
        INTRA_BBO_STALE_GATE_US.with(|c| c.set(gate_us));
        if gate_us > 0 {
            info!(
                "MktChannel intra BBO stale gate enabled: {}us exchange={:?} open={:?} hedge={:?}",
                gate_us, intra_exchange, open_venue, hedge_venue
            );
        }
        if is_intra_pair && trigger_decisions {
            info!(
                "MktChannel intra derivatives decision trigger disabled (open={:?}, hedge={:?})",
                open_venue, hedge_venue
            );
        }

        let open_service = askbid_service_name_for_pair(open_venue);
        let hedge_service = askbid_service_name_for_pair(hedge_venue);

        let open_node = build_node_name(open_slug, "askbid");
        let hedge_node = build_node_name(hedge_slug, "askbid");

        let quotes = Rc::new(RefCell::new(HashMap::new()));
        let funding_rates = Rc::new(RefCell::new(HashMap::new()));
        let mark_prices = Rc::new(RefCell::new(HashMap::new()));
        let index_prices = Rc::new(RefCell::new(HashMap::new()));

        // 初始化 HashMap（为每个 TradingVenue 创建子 HashMap）
        {
            let mut quotes_map = quotes.borrow_mut();
            quotes_map.entry(open_venue).or_default();
            quotes_map.entry(hedge_venue).or_default();
        }
        for venue in [open_venue, hedge_venue] {
            if is_futures(venue) {
                funding_rates.borrow_mut().entry(venue).or_default();
                mark_prices.borrow_mut().entry(venue).or_default();
                index_prices.borrow_mut().entry(venue).or_default();
            }
        }

        info!(
            "MktChannel 初始化完成: open={} hedge={} subscribe_derivatives={} trigger_decisions={}",
            open_service, hedge_service, subscribe_derivatives, trigger_decisions
        );

        let mut cqg_markets = HashMap::new();
        let cqg_max_market_age_us = if open_venue.is_cqg() || hedge_venue.is_cqg() {
            anyhow::ensure!(
                !trigger_decisions && open_venue == hedge_venue,
                "CQG requires a single, read-only listing venue in MktChannel"
            );
            let max_age_us = crate::cqg_market::max_age_us_from_env()?;
            let markets = crate::cqg_market::Markets::default();
            crate::cqg_market::subscribe(open_slug, &open_service, markets.clone())?;
            cqg_markets.insert(open_venue, markets);
            max_age_us
        } else {
            0
        };
        // Publish the singleton before listeners start. IPC backlog can deliver a
        // market message immediately, and decision code reads MktChannel during
        // that callback.
        let inner = MktChannelInner {
            cqg_markets,
            cqg_max_market_age_us,
            quotes: quotes.clone(),
            funding_rates: funding_rates.clone(),
            mark_prices: mark_prices.clone(),
            index_prices: index_prices.clone(),
        };

        MKT_CHANNEL.with(|mc| {
            *mc.borrow_mut() = Some(inner);
        });

        if open_venue.is_cqg() {
            return Ok(());
        }

        // 启动订阅任务。open/hedge 相同（例如 MM）时只订阅一次维护盘口；
        // open/hedge 不同时用单个 paired listener 同步 drain 两路后再判断价差。
        if hedge_service == open_service {
            Self::spawn_askbid_listener(
                open_node,
                open_service,
                trigger_decisions,
                open_venue,
                open_venue,
                hedge_venue,
                quotes.clone(),
            );
            info!(
                "MktChannel askbid uses one service for open={:?} hedge={:?}",
                open_venue, hedge_venue
            );
        } else {
            Self::spawn_paired_askbid_listener(
                open_node,
                open_service,
                hedge_node,
                hedge_service,
                trigger_decisions,
                open_venue,
                hedge_venue,
                quotes.clone(),
            );
        }

        if subscribe_derivatives && is_futures(open_venue) {
            let derivatives_service = derivatives_service_name(open_venue);
            let derivatives_node = build_node_name(open_slug, "derivatives");
            Self::spawn_derivatives_listener(
                derivatives_node,
                derivatives_service,
                derivatives_trigger_decisions,
                open_venue,
                open_venue,
                hedge_venue,
                funding_rates.clone(),
                mark_prices.clone(),
                index_prices.clone(),
            );
        }
        if subscribe_derivatives
            && is_futures(hedge_venue)
            && (!is_futures(open_venue)
                || derivatives_service_name(hedge_venue) != derivatives_service_name(open_venue))
        {
            let derivatives_service = derivatives_service_name(hedge_venue);
            let derivatives_node = build_node_name(hedge_slug, "derivatives");
            Self::spawn_derivatives_listener(
                derivatives_node,
                derivatives_service,
                derivatives_trigger_decisions,
                hedge_venue,
                open_venue,
                hedge_venue,
                funding_rates.clone(),
                mark_prices.clone(),
                index_prices.clone(),
            );
        } else if subscribe_derivatives && hedge_venue == open_venue && is_futures(open_venue) {
            info!(
                "MktChannel derivatives listener deduped for venue={:?}",
                open_venue
            );
        }

        Ok(())
    }

    // ==================== 查询接口 ====================

    /// 查询指定 symbol + tradingVenue 的盘口
    ///
    /// # 参数
    /// - `symbol`: 交易对符号
    /// - `venue`: 交易场所
    ///
    /// # 返回
    /// - Some(Quote): 盘口数据
    /// - None: 未找到或数据无效
    pub fn get_quote(&self, symbol: &str, venue: TradingVenue) -> Option<Quote> {
        if venue.is_cqg() {
            return Self::with_inner(|inner| {
                inner
                    .cqg_markets
                    .get(&venue)?
                    .borrow()
                    .get(symbol)?
                    .quote(get_timestamp_us(), inner.cqg_max_market_age_us)
            });
        }
        let symbol_upper = normalize_symbol_key_cow(symbol);

        Self::with_inner(|inner| {
            let quotes_map = inner.quotes.borrow();
            let venue_quotes = quotes_map.get(&venue)?;
            let quote = venue_quotes.get(symbol_upper.as_ref())?;

            if quote.is_valid() {
                Some(*quote)
            } else {
                None
            }
        })
    }

    pub fn cqg_market_state(
        &self,
        symbol: &str,
        venue: TradingVenue,
    ) -> Option<crate::CqgMarketState> {
        MKT_CHANNEL.with(|channel| {
            channel
                .borrow()
                .as_ref()?
                .cqg_markets
                .get(&venue)?
                .borrow()
                .get(symbol)?
                .state()
        })
    }

    pub fn cqg_quote_deadline_us(&self, symbol: &str, venue: TradingVenue) -> Option<i64> {
        let at = self.cqg_market_state(symbol, venue)?.liveness_us?;
        Self::with_inner(|inner| Some(at.saturating_add(inner.cqg_max_market_age_us)))
    }

    /// 查询 Mark Price（只返回最新值）
    ///
    /// # 参数
    /// - `symbol`: 交易对符号
    /// - `venue`: 交易场所
    pub fn get_mark_price(&self, symbol: &str, venue: TradingVenue) -> Option<f64> {
        if venue.is_cqg() {
            let quote = self.get_quote(symbol, venue)?;
            return Some(quote.bid.midpoint(quote.ask));
        }
        // premium 专用规范化（USD≡USDT，只看前缀），存取双方一致
        let symbol_key = derivative_price_symbol_key(symbol, venue);

        Self::with_inner(|inner| {
            let mark_prices_map = inner.mark_prices.borrow();
            let venue_prices = mark_prices_map.get(&venue)?;
            venue_prices.get(&symbol_key).copied()
        })
    }

    /// 查询 Index Price（只返回最新值）
    pub fn get_index_price(&self, symbol: &str, venue: TradingVenue) -> Option<f64> {
        let symbol_key = derivative_price_symbol_key(symbol, venue);

        Self::with_inner(|inner| {
            let index_prices_map = inner.index_prices.borrow();
            let venue_prices = index_prices_map.get(&venue)?;
            venue_prices.get(&symbol_key).copied()
        })
    }

    /// 查询 Premium Rate = (mark_price - index_price) / index_price
    pub fn get_premium_rate(&self, symbol: &str, venue: TradingVenue) -> Option<f64> {
        let mark_price = self.get_mark_price(symbol, venue)?;
        let index_price = self.get_index_price(symbol, venue)?;
        (index_price > 0.0)
            .then_some((mark_price - index_price) / index_price)
            .filter(|value| value.is_finite())
    }

    /// 查询 Funding Rate 均值
    ///
    /// # 参数
    /// - `symbol`: 交易对符号
    /// - `venue`: 交易场所
    pub fn get_funding_rate_mean(&self, symbol: &str, venue: TradingVenue) -> Option<f64> {
        let symbol_upper = normalize_symbol_key(symbol);

        Self::with_inner(|inner| {
            let funding_rates_map = inner.funding_rates.borrow();
            let venue_rates = funding_rates_map.get(&venue)?;
            let rate_data = venue_rates.get(&symbol_upper)?;
            rate_data.get_mean()
        })
    }

    /// REST 补丁注入：把外部拉到的 funding rate 当作一条样本推进 rolling buffer。
    /// 与 WS 路径共用同一个 push，WS 后续到达会通过 rolling window 自然顶替这条样本。
    /// 目前仅 Gate venue 调用：futures.tickers 是事件驱动，冷门 symbol 长时间无推送，
    /// 用 `/futures/usdt/contracts` 的 funding_rate（与 WS 同字段）每 5 秒兜底。
    /// 返回是否真的写入（false=venue 未初始化或值非有限）。
    pub fn seed_funding_rate(&self, symbol: &str, venue: TradingVenue, rate: f64) -> bool {
        if !rate.is_finite() {
            return false;
        }
        let symbol_upper = normalize_symbol_key(symbol);
        Self::with_inner(|inner| {
            let mut map = inner.funding_rates.borrow_mut();
            if let Some(venue_rates) = map.get_mut(&venue) {
                let rate_data = venue_rates
                    .entry(symbol_upper)
                    .or_insert_with(|| funding_rate_data_for_venue(venue));
                rate_data.push(rate);
                true
            } else {
                false
            }
        })
    }

    /// 查询最新 Funding Rate
    ///
    /// # 参数
    /// - `symbol`: 交易对符号
    /// - `venue`: 交易场所
    pub fn get_latest_funding_rate(&self, symbol: &str, venue: TradingVenue) -> Option<f64> {
        let symbol_upper = normalize_symbol_key(symbol);

        Self::with_inner(|inner| {
            let funding_rates_map = inner.funding_rates.borrow();
            let venue_rates = funding_rates_map.get(&venue)?;
            let rate_data = venue_rates.get(&symbol_upper)?;
            rate_data.get_latest()
        })
    }

    // ==================== 内部辅助方法 ====================

    /// 启动 ask_bid_spread 监听任务
    fn spawn_askbid_listener(
        node_name: String,
        service_name: String,
        trigger_decisions: bool,
        this_venue: TradingVenue,
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
        quotes: Rc<RefCell<HashMap<TradingVenue, HashMap<String, Quote>>>>,
    ) {
        let fast_poll = crate::runtime_flags::enable_ipc_fast_poll();
        tokio::task::spawn_local(async move {
            let result: Result<()> = async move {
                let node = NodeBuilder::new()
                    .name(&NodeName::new(&node_name)?)
                    .create::<ipc::Service>()?;

                let service = open_market_data_service(&node, &service_name, ASKBID_HISTORY_SIZE)?;
                let subscriber = service.subscriber_builder().create()?;

                info!("订阅盘口: {} ({:?})", service_name, this_venue);

                let mut stats_window_start = Instant::now();
                let mut stats_total_msgs: u64 = 0;
                let mut stats_triggerable_msgs: u64 = 0;
                let mut stats_unique_symbols: HashSet<String> = HashSet::new();
                let mut stats_unlisted_sample: HashSet<String> = HashSet::new();
                let mut stats_last_symbol: String = String::new();
                let mut dirty_symbols: HashMap<String, i64> = HashMap::new();
                let mut decision_quote_age = DecisionQuoteAgeKll::new(this_venue.data_pub_slug());

                loop {
                    match subscriber.receive() {
                        Ok(Some(sample)) => {
                            process_askbid_payload(
                                sample.payload(),
                                this_venue,
                                &quotes,
                                &mut dirty_symbols,
                                &mut stats_total_msgs,
                                &mut stats_unique_symbols,
                                &mut stats_last_symbol,
                            );
                            maybe_log_askbid_stats(
                                this_venue.data_pub_slug(),
                                &mut stats_window_start,
                                &mut stats_total_msgs,
                                &mut stats_triggerable_msgs,
                                &mut stats_unique_symbols,
                                &mut stats_unlisted_sample,
                                &stats_last_symbol,
                            );
                        }
                        Ok(None) => {
                            flush_askbid_dirty_symbols(
                                &mut dirty_symbols,
                                trigger_decisions,
                                open_venue,
                                hedge_venue,
                                &quotes,
                                &mut stats_triggerable_msgs,
                                &mut stats_unlisted_sample,
                                &mut decision_quote_age,
                            );
                            crate::runtime_flags::idle_poll_wait(fast_poll).await;
                        }
                        Err(err) => {
                            flush_askbid_dirty_symbols(
                                &mut dirty_symbols,
                                trigger_decisions,
                                open_venue,
                                hedge_venue,
                                &quotes,
                                &mut stats_triggerable_msgs,
                                &mut stats_unlisted_sample,
                                &mut decision_quote_age,
                            );
                            warn!("现货盘口接收错误: {}", err);
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
            }
            .await;

            if let Err(err) = result {
                warn!("现货盘口监听退出: {:?}", err);
            }
        });
    }

    /// 启动 open/hedge ask_bid_spread 成对监听任务。
    ///
    /// 两路在同一个 LocalSet task 内同步 drain：只有当 open 和 hedge 两边
    /// 当前都读到 None 后，才用最新 quote 刷新价差并触发决策。
    fn spawn_paired_askbid_listener(
        open_node_name: String,
        open_service_name: String,
        hedge_node_name: String,
        hedge_service_name: String,
        trigger_decisions: bool,
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
        quotes: Rc<RefCell<HashMap<TradingVenue, HashMap<String, Quote>>>>,
    ) {
        let fast_poll = crate::runtime_flags::enable_ipc_fast_poll();
        tokio::task::spawn_local(async move {
            let result: Result<()> = async move {
                let open_node = NodeBuilder::new()
                    .name(&NodeName::new(&open_node_name)?)
                    .create::<ipc::Service>()?;
                let hedge_node = NodeBuilder::new()
                    .name(&NodeName::new(&hedge_node_name)?)
                    .create::<ipc::Service>()?;

                let open_service =
                    open_market_data_service(&open_node, &open_service_name, ASKBID_HISTORY_SIZE)?;
                let hedge_service = open_market_data_service(
                    &hedge_node,
                    &hedge_service_name,
                    ASKBID_HISTORY_SIZE,
                )?;
                let open_subscriber = open_service.subscriber_builder().create()?;
                let hedge_subscriber = hedge_service.subscriber_builder().create()?;

                info!(
                    "订阅成对盘口: open={} ({:?}) hedge={} ({:?})",
                    open_service_name, open_venue, hedge_service_name, hedge_venue
                );

                let mut stats_window_start = Instant::now();
                let mut stats_total_msgs: u64 = 0;
                let mut stats_triggerable_msgs: u64 = 0;
                let mut stats_unique_symbols: HashSet<String> = HashSet::new();
                let mut stats_unlisted_sample: HashSet<String> = HashSet::new();
                let mut stats_last_symbol: String = String::new();
                let mut dirty_symbols: HashMap<String, i64> = HashMap::new();
                let stats_label = format!(
                    "{}<->{}",
                    open_venue.data_pub_slug(),
                    hedge_venue.data_pub_slug()
                );
                let mut decision_quote_age = DecisionQuoteAgeKll::new(stats_label.clone());

                loop {
                    let mut has_message = false;
                    loop {
                        match open_subscriber.receive() {
                            Ok(Some(sample)) => {
                                has_message = true;
                                process_askbid_payload(
                                    sample.payload(),
                                    open_venue,
                                    &quotes,
                                    &mut dirty_symbols,
                                    &mut stats_total_msgs,
                                    &mut stats_unique_symbols,
                                    &mut stats_last_symbol,
                                );
                            }
                            Ok(None) => break,
                            Err(err) => {
                                flush_askbid_dirty_symbols(
                                    &mut dirty_symbols,
                                    trigger_decisions,
                                    open_venue,
                                    hedge_venue,
                                    &quotes,
                                    &mut stats_triggerable_msgs,
                                    &mut stats_unlisted_sample,
                                    &mut decision_quote_age,
                                );
                                warn!("open 盘口接收错误: {}", err);
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                break;
                            }
                        }
                    }

                    loop {
                        match hedge_subscriber.receive() {
                            Ok(Some(sample)) => {
                                has_message = true;
                                process_askbid_payload(
                                    sample.payload(),
                                    hedge_venue,
                                    &quotes,
                                    &mut dirty_symbols,
                                    &mut stats_total_msgs,
                                    &mut stats_unique_symbols,
                                    &mut stats_last_symbol,
                                );
                            }
                            Ok(None) => break,
                            Err(err) => {
                                flush_askbid_dirty_symbols(
                                    &mut dirty_symbols,
                                    trigger_decisions,
                                    open_venue,
                                    hedge_venue,
                                    &quotes,
                                    &mut stats_triggerable_msgs,
                                    &mut stats_unlisted_sample,
                                    &mut decision_quote_age,
                                );
                                warn!("hedge 盘口接收错误: {}", err);
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                break;
                            }
                        }
                    }

                    maybe_log_askbid_stats(
                        &stats_label,
                        &mut stats_window_start,
                        &mut stats_total_msgs,
                        &mut stats_triggerable_msgs,
                        &mut stats_unique_symbols,
                        &mut stats_unlisted_sample,
                        &stats_last_symbol,
                    );

                    flush_askbid_dirty_symbols(
                        &mut dirty_symbols,
                        trigger_decisions,
                        open_venue,
                        hedge_venue,
                        &quotes,
                        &mut stats_triggerable_msgs,
                        &mut stats_unlisted_sample,
                        &mut decision_quote_age,
                    );
                    if has_message {
                        tokio::task::yield_now().await;
                    } else {
                        crate::runtime_flags::idle_poll_wait(fast_poll).await;
                    }
                }
            }
            .await;

            if let Err(err) = result {
                warn!("成对盘口监听退出: {:?}", err);
            }
        });
    }

    /// 启动衍生品（资金费率 + mark/index price）监听任务
    fn spawn_derivatives_listener(
        node_name: String,
        service_name: String,
        trigger_decisions: bool,
        feed_venue: TradingVenue,
        open_venue: TradingVenue,
        hedge_venue: TradingVenue,
        funding_rates: Rc<RefCell<HashMap<TradingVenue, HashMap<String, FundingRateData>>>>,
        mark_prices: Rc<RefCell<HashMap<TradingVenue, HashMap<String, f64>>>>,
        index_prices: Rc<RefCell<HashMap<TradingVenue, HashMap<String, f64>>>>,
    ) {
        let fast_poll = crate::runtime_flags::enable_ipc_fast_poll();
        tokio::task::spawn_local(async move {
            let result: Result<()> = async move {
                let node = NodeBuilder::new()
                    .name(&NodeName::new(&node_name)?)
                    .create::<ipc::Service>()?;

                let service =
                    open_market_data_service(&node, &service_name, DERIVATIVES_HISTORY_SIZE)?;
                let subscriber = service.subscriber_builder().create()?;

                info!("订阅衍生品数据: {}", service_name);

                let mut stats_window_start = Instant::now();
                let mut stats_funding_msgs: u64 = 0;
                let mut stats_mark_msgs: u64 = 0;
                let mut stats_triggerable_msgs: u64 = 0;
                let mut stats_unique_symbols: HashSet<String> = HashSet::new();
                let mut stats_unlisted_sample: HashSet<String> = HashSet::new();
                let mut stats_last_symbol: String = String::new();
                let mut dirty_funding_symbols: Vec<String> = Vec::new();
                let mut dirty_funding_set: HashSet<String> = HashSet::new();
                let mut drain_count: usize = 0;

                loop {
                    match subscriber.receive() {
                        Ok(Some(sample)) => {
                            drain_count += 1;
                            let payload = sample.payload();
                            if payload.is_empty() {
                                if drain_count >= DERIVATIVES_DRAIN_BUDGET {
                                    flush_derivatives_dirty_symbols(
                                        &mut dirty_funding_symbols,
                                        &mut dirty_funding_set,
                                        trigger_decisions,
                                        open_venue,
                                        hedge_venue,
                                        &mut stats_triggerable_msgs,
                                        &mut stats_unlisted_sample,
                                    );
                                    drain_count = 0;
                                    tokio::task::yield_now().await;
                                }
                                continue;
                            }

                            let msg_type = get_msg_type(payload);
                            match msg_type {
                                MktMsgType::FundingRate => {
                                    // 零拷贝解析
                                    let symbol_raw = FundingRateMsg::get_symbol(payload);
                                    let feed_venue = feed_venue.market_data_venue_for_symbol(symbol_raw);
                                    let symbol = normalize_symbol_key(symbol_raw);
                                    let funding_rate = FundingRateMsg::get_funding_rate(payload);
                                    stats_funding_msgs += 1;
                                    stats_last_symbol = symbol.clone();
                                    stats_unique_symbols.insert(symbol.clone());

                                    let symbol_for_decision = {
                                        let mut funding_rates_map = funding_rates.borrow_mut();
                                        if let Some(venue_rates) =
                                            funding_rates_map.get_mut(&feed_venue)
                                        {
                                            let rate_data = venue_rates
                                                .entry(symbol.clone())
                                                .or_insert_with(|| funding_rate_data_for_venue(feed_venue));

                                            // 立刻更新均值
                                            rate_data.push(funding_rate);
                                            Some(symbol.clone())
                                        } else {
                                            None
                                        }
                                    };

                                    if let Some(sym) = symbol_for_decision {
                                        mark_dirty_symbol(
                                            &sym,
                                            &mut dirty_funding_symbols,
                                            &mut dirty_funding_set,
                                        );
                                    }
                                }
                                MktMsgType::MarkPrice => {
                                    // 零拷贝解析
                                    let symbol_raw = MarkPriceMsg::get_symbol(payload);
                                    let feed_venue = feed_venue.market_data_venue_for_symbol(symbol_raw);
                                    // premium 配对：USD≡USDT，统一前缀，让 BTCUSDT/BTCUSD 落到同一 key
                                    let symbol = derivative_price_symbol_key(symbol_raw, feed_venue);
                                    let mark_price = MarkPriceMsg::get_mark_price(payload);
                                    stats_mark_msgs += 1;

                                    let mut mark_prices_map = mark_prices.borrow_mut();
                                    if let Some(venue_prices) = mark_prices_map.get_mut(&feed_venue)
                                    {
                                        venue_prices.insert(symbol, mark_price);
                                    }
                                }
                                MktMsgType::IndexPrice => {
                                    let symbol_raw = IndexPriceMsg::get_symbol(payload);
                                    let feed_venue = feed_venue.market_data_venue_for_symbol(symbol_raw);
                                    let symbol = derivative_price_symbol_key(symbol_raw, feed_venue);
                                    let index_price = IndexPriceMsg::get_index_price(payload);

                                    let mut index_prices_map = index_prices.borrow_mut();
                                    if let Some(venue_prices) =
                                        index_prices_map.get_mut(&feed_venue)
                                    {
                                        venue_prices.insert(symbol, index_price);
                                    }
                                }
                                _ => {}
                            }

                            if stats_window_start.elapsed() >= Duration::from_secs(10) {
                                let mut sample: Vec<String> =
                                    stats_unlisted_sample.iter().cloned().collect();
                                sample.sort();
                                debug!(
                                    "derivatives stats: venue={:?} funding_msgs={} mark_msgs={} triggerable_msgs={} unique_symbols={} last_symbol={} unlisted_sample={}",
                                    feed_venue,
                                    stats_funding_msgs,
                                    stats_mark_msgs,
                                    stats_triggerable_msgs,
                                    stats_unique_symbols.len(),
                                    stats_last_symbol,
                                    sample.join(",")
                                );
                                stats_window_start = Instant::now();
                                stats_funding_msgs = 0;
                                stats_mark_msgs = 0;
                                stats_triggerable_msgs = 0;
                                stats_unique_symbols.clear();
                                stats_unlisted_sample.clear();
                            }

                            if drain_count >= DERIVATIVES_DRAIN_BUDGET {
                                flush_derivatives_dirty_symbols(
                                    &mut dirty_funding_symbols,
                                    &mut dirty_funding_set,
                                    trigger_decisions,
                                    open_venue,
                                    hedge_venue,
                                    &mut stats_triggerable_msgs,
                                    &mut stats_unlisted_sample,
                                );
                                drain_count = 0;
                                tokio::task::yield_now().await;
                            }
                        }
                        Ok(None) => {
                            flush_derivatives_dirty_symbols(
                                &mut dirty_funding_symbols,
                                &mut dirty_funding_set,
                                trigger_decisions,
                                open_venue,
                                hedge_venue,
                                &mut stats_triggerable_msgs,
                                &mut stats_unlisted_sample,
                            );
                            drain_count = 0;
                            crate::runtime_flags::idle_poll_wait(fast_poll).await;
                        }
                        Err(err) => {
                            flush_derivatives_dirty_symbols(
                                &mut dirty_funding_symbols,
                                &mut dirty_funding_set,
                                trigger_decisions,
                                open_venue,
                                hedge_venue,
                                &mut stats_triggerable_msgs,
                                &mut stats_unlisted_sample,
                            );
                            drain_count = 0;
                            warn!("衍生品数据接收错误: {}", err);
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
            }
            .await;

            if let Err(err) = result {
                warn!("衍生品数据监听退出: {:?}", err);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::prelude::PortFactory as _;

    #[tokio::test]
    async fn arb_backward_queries_wait_for_market_cache() {
        tokio::task::LocalSet::new()
            .run_until(async {
                assert!(!MktChannel::is_initialized());
                let (drained_tx, mut drained_rx) = tokio::sync::oneshot::channel();
                let mut drained_tx = Some(drained_tx);
                crate::arb_decision::spawn_backward_listener_loop("startup_test", move || {
                    if let Some(drained_tx) = drained_tx.take() {
                        let _ = drained_tx.send(());
                    }
                    false
                });
                assert!(
                    tokio::time::timeout(Duration::from_millis(15), &mut drained_rx)
                        .await
                        .is_err()
                );

                MKT_CHANNEL.with(|cache| {
                    *cache.borrow_mut() = Some(MktChannelInner {
                        cqg_markets: HashMap::new(),
                        cqg_max_market_age_us: 0,
                        quotes: Default::default(),
                        funding_rates: Default::default(),
                        mark_prices: Default::default(),
                        index_prices: Default::default(),
                    });
                });
                tokio::time::timeout(Duration::from_secs(1), drained_rx)
                    .await
                    .expect("queued query should be drained after the market cache is ready")
                    .expect("backward listener stayed alive");
            })
            .await;
    }

    #[test]
    fn askbid_dirty_symbol_keeps_latest_timestamp() {
        let mut dirty_symbols = HashMap::new();

        mark_dirty_askbid_symbol("BTCUSDT", 100, &mut dirty_symbols);
        mark_dirty_askbid_symbol("BTCUSDT", 90, &mut dirty_symbols);
        mark_dirty_askbid_symbol("BTCUSDT", 110, &mut dirty_symbols);

        assert_eq!(dirty_symbols.len(), 1);
        assert_eq!(dirty_symbols.get("BTCUSDT"), Some(&110));
    }

    #[test]
    fn zero_bbo_replaces_previous_tradable_quote() {
        thread_local! { static OBSERVED: RefCell<Vec<(f64, i64)>> = const { RefCell::new(Vec::new()) }; }
        MktChannel::set_bbo_observer(|venue, symbol, quote, seen| {
            assert_eq!(
                (venue, symbol),
                (TradingVenue::HyperliquidFutures, "BTCUSDC")
            );
            assert!(seen >= quote.ts);
            OBSERVED.with_borrow_mut(|rows| rows.push((quote.bid, quote.ts)));
        });
        let venue = TradingVenue::HyperliquidFutures;
        let quotes = Rc::new(RefCell::new(HashMap::from([(venue, HashMap::new())])));
        let mut dirty_symbols = HashMap::new();
        let mut total_msgs = 0;
        let mut unique_symbols = HashSet::new();
        let mut last_symbol = String::new();

        for msg in [
            AskBidSpreadMsg::create("BTCUSDC".to_string(), 100, 99.0, 2.0, 101.0, 3.0),
            AskBidSpreadMsg::create("BTCUSDC".to_string(), 110, 0.0, 0.0, 0.0, 0.0),
        ] {
            process_askbid_payload(
                &msg.to_bytes(),
                venue,
                &quotes,
                &mut dirty_symbols,
                &mut total_msgs,
                &mut unique_symbols,
                &mut last_symbol,
            );
        }

        let quotes = quotes.borrow();
        let quote = quotes[&venue].get("BTCUSDC").unwrap();
        assert!(!quote.is_valid());
        assert_eq!((quote.bid, quote.bid_qty), (0.0, 0.0));
        assert_eq!((quote.ask, quote.ask_qty), (0.0, 0.0));
        assert_eq!(quote.ts, 110);
        BBO_OBSERVER.set(None);
        OBSERVED.with_borrow(|rows| assert_eq!(rows.as_slice(), &[(99.0, 100), (0.0, 110)]));
    }

    #[test]
    fn coin_wire_bbo_updates_the_usd_target_key() {
        let venue = TradingVenue::BinanceCoinFutures;
        let quotes = Rc::new(RefCell::new(HashMap::from([(venue, HashMap::new())])));
        let mut dirty = HashMap::new();
        let mut total = 0;
        let mut unique = HashSet::new();
        let mut last = String::new();
        let msg = AskBidSpreadMsg::create("BTCUSD_PERP".into(), 100, 49_999.0, 2.0, 50_001.0, 3.0);
        process_askbid_payload(
            &msg.to_bytes(),
            venue,
            &quotes,
            &mut dirty,
            &mut total,
            &mut unique,
            &mut last,
        );
        let quotes = quotes.borrow();
        assert_eq!(quotes[&venue]["BTCUSD"].bid, 49_999.0);
        assert!(!quotes[&venue].contains_key("BTCUSDT"));
        assert!(!quotes[&venue].contains_key("BTCUSDC"));
        assert_eq!(dirty.get("BTCUSD"), Some(&100));
    }

    #[test]
    fn combined_binance_bbo_routes_each_quote_to_its_native_market() {
        let linear = TradingVenue::BinanceFutures;
        let coin = TradingVenue::BinanceCoinFutures;
        let quotes = Rc::new(RefCell::new(HashMap::from([
            (linear, HashMap::new()),
            (coin, HashMap::new()),
        ])));
        let mut dirty = HashMap::new();
        let mut total = 0;
        let mut unique = HashSet::new();
        let mut last = String::new();
        for (symbol, amount) in [("BTCUSDT", 1.0), ("BTCUSDC", 2.0), ("BTCUSD_PERP", 100.0)] {
            let msg =
                AskBidSpreadMsg::create(symbol.into(), 123, 49_999.0, amount, 50_001.0, amount);
            process_askbid_payload(
                &msg.to_bytes(),
                linear,
                &quotes,
                &mut dirty,
                &mut total,
                &mut unique,
                &mut last,
            );
        }
        let cache = quotes.borrow();
        assert_eq!(cache[&linear].len(), 2);
        assert_eq!(cache[&coin].len(), 1);
        assert_eq!(cache[&linear]["BTCUSDT"].bid_qty, 1.0);
        assert_eq!(cache[&linear]["BTCUSDC"].bid_qty, 2.0);
        assert_eq!(cache[&coin]["BTCUSD"].bid_qty, 100.0);
        assert_eq!(total, 3);
        drop(cache);

        // A linear-only consumer must not cache COIN-M quotes or trigger on them.
        quotes.borrow_mut().remove(&coin);
        dirty.clear();
        let msg =
            AskBidSpreadMsg::create("BTCUSD_PERP".into(), 124, 50_000.0, 200.0, 50_001.0, 200.0);
        process_askbid_payload(
            &msg.to_bytes(),
            linear,
            &quotes,
            &mut dirty,
            &mut total,
            &mut unique,
            &mut last,
        );
        assert!(dirty.is_empty());
        assert_eq!(total, 3);
    }

    #[test]
    fn canonical_market_symbol_is_borrowed() {
        assert!(matches!(
            normalize_symbol_key_cow("BTCUSDT"),
            Cow::Borrowed("BTCUSDT")
        ));
        assert_eq!(normalize_symbol_key_cow("btc-usdt-swap"), "BTCUSDT");
        assert_eq!(normalize_symbol_key_cow("BTCUSD_PERP"), "BTCUSD");
        assert_eq!(normalize_symbol_key_cow("BTCUSDPERP"), "BTCUSD");
        assert_eq!(
            derivative_price_symbol_key("BTCUSD_PERP", TradingVenue::BinanceCoinFutures),
            "BTCUSD"
        );
        assert_eq!(
            derivative_price_symbol_key("BTCUSD", TradingVenue::BinanceCoinFutures),
            "BTCUSD"
        );
    }

    #[test]
    fn binance_venues_use_direct_services() {
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BinanceFutures),
            "spread_pbs/binance-futures/ask_bid_spread"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BinanceCoinFutures),
            "spread_pbs/binance-futures/ask_bid_spread"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::BinanceFutures),
            "dat_pbs/binance-futures/derivatives"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::BinanceCoinFutures),
            "dat_pbs/binance-futures/derivatives"
        );
    }

    #[test]
    fn subscriber_first_creates_native_binance_services_at_full_capacity() {
        let directory =
            std::env::temp_dir().join(format!("binance_subscriber_ipc_{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(directory.as_os_str().as_encoded_bytes()).unwrap(),
        );
        {
            let node = NodeBuilder::new()
                .config(&config)
                .create::<ipc::Service>()
                .unwrap();
            let venue = TradingVenue::BinanceFutures;
            for (name, history) in [
                (askbid_service_name_for_pair(venue), ASKBID_HISTORY_SIZE),
                (derivatives_service_name(venue), DERIVATIVES_HISTORY_SIZE),
            ] {
                let service = open_market_data_service(&node, &name, history).unwrap();
                assert_eq!(service.static_config().max_nodes(), 256);
                assert_eq!(service.static_config().max_subscribers(), 256);
                assert_eq!(service.static_config().history_size(), history);
                drop(service);

                let existing = node
                    .service_builder(&ServiceName::new(&name).unwrap())
                    .publish_subscribe::<[u8; MARKET_DATA_PAYLOAD]>()
                    .max_publishers(1)
                    .max_nodes(20)
                    .max_subscribers(MARKET_DATA_MAX_SUBSCRIBERS)
                    .history_size(history)
                    .subscriber_max_buffer_size(MARKET_DATA_SUBSCRIBER_MAX_BUFFER)
                    .create()
                    .unwrap();
                let connected = open_market_data_service(&node, &name, history).unwrap();
                assert_eq!(connected.static_config().max_nodes(), 20);
                assert_eq!(
                    connected.static_config().max_subscribers(),
                    MARKET_DATA_MAX_SUBSCRIBERS
                );
                assert_eq!(connected.service_id(), existing.service_id());
            }
        }
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn direct_venues_keep_direct_services() {
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::OkexFutures),
            "spread_pbs/okex-futures/ask_bid_spread"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::OkexFutures),
            "dat_pbs/okex-futures/derivatives"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BybitMargin),
            "spread_pbs/bybit-margin/ask_bid_spread"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::BybitFutures),
            "dat_pbs/bybit-futures/derivatives"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::GateMargin),
            "spread_pbs/gate-margin/ask_bid_spread"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::GateFutures),
            "dat_pbs/gate-futures/derivatives"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BitgetMargin),
            "spread_pbs/bitget-margin/ask_bid_spread"
        );
        assert_eq!(
            derivatives_service_name(TradingVenue::BitgetFutures),
            "dat_pbs/bitget-futures/derivatives"
        );
    }

    #[test]
    fn binance_intra_pair_uses_direct_spread_pbs() {
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BinanceMargin),
            "spread_pbs/binance-margin/ask_bid_spread"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BinanceFutures),
            "spread_pbs/binance-futures/ask_bid_spread"
        );
    }

    #[test]
    fn gate_bitget_intra_pairs_use_direct_services() {
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::GateMargin),
            "spread_pbs/gate-margin/ask_bid_spread"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::GateFutures),
            "spread_pbs/gate-futures/ask_bid_spread"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BitgetMargin),
            "spread_pbs/bitget-margin/ask_bid_spread"
        );
        assert_eq!(
            askbid_service_name_for_pair(TradingVenue::BitgetFutures),
            "spread_pbs/bitget-futures/ask_bid_spread"
        );
    }
}
