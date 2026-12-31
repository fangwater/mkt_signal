pub mod account_open_block;
pub mod account_order_stream_health;
pub mod auto_collection_service;
pub mod auto_repay;
pub mod auto_repay_service;
pub mod basic_balance_manager;
pub mod basic_exposure_manager;
pub mod basic_um_manager;
pub mod batch_exec_config;
pub mod batch_exec_reload_notify;
pub mod binance_fr_position_limit_guard;
pub mod binance_pm_buy_capacity;
pub mod binance_std_cm_margin_guard;
pub mod binance_std_um_margin_guard;
pub mod bitget_position_tier_guard;
mod channel;
pub mod chase_exec_config;
pub(crate) mod close_exposure;
pub mod close_inventory;
pub(crate) mod cqg_account;
pub(crate) mod cqg_routing;
pub mod event;
pub mod exec_algorithm_switch;
pub mod exec_leverage_guard;
pub mod exec_paced_cdf;
pub mod exec_position_ledger;
pub mod exec_resample_channel;
pub mod exec_volatility_channel;
pub mod exec_volume_channel;
pub mod fr_position_concentration_guard;
pub mod gate_fr_risk_limit_guard;
mod gate_mark_price_supplement;
mod gate_spot_valuation;
pub mod intra_bwd_symbol_list;
pub mod kalman_filter;
pub mod lazy_taker_action;
pub mod leverage_guard;
pub mod log_throttle;
pub mod manager_market_rules;
pub mod monitor_channel;
pub mod net_position;
pub mod notification_client;
pub mod open_order_rate_limiter;
pub mod order_manager;
pub mod order_queue_position_channel;
pub(crate) mod paced_journal;
pub mod params_load;
pub mod persist_channel;
pub mod price_table;
pub mod query_eng_channel;
pub mod reactor_latency;
pub mod rebalance_usdt;
pub mod reduce_only_lock;
pub mod resample_channel;
pub mod response_reconcile;
mod runner;
pub mod runtime_flags;
pub mod signal_channel;
pub mod signal_hold_feed;
pub mod signal_latency;
pub mod signal_throttle;
pub mod symbol_mapper;
pub mod symbol_util;
pub mod taker_decision_model;
pub mod trade_eng_channel;
pub mod unimmr_close_symbol_list;
pub mod unimmr_force_close;
pub mod unimmr_open_lock;
pub mod usdt_balance_manager;
pub use order_queue_position_channel::OrderQueuePositionChannel;
pub use persist_channel::PersistChannel;
pub use persist_common::{
    ORDER_QUEUE_POSITION_RECORD_CHANNEL, ORDER_UPDATE_RECORD_CHANNEL,
    ORDER_UPDATE_UNMATCHED_RECORD_CHANNEL, TRADE_UPDATE_RECORD_CHANNEL,
    TRADE_UPDATE_UNMATCHED_RECORD_CHANNEL, UNIFORM_ORDER_RECORD_CHANNEL,
};
pub use query_eng_channel::QueryEngHub;
pub use resample_channel::{ResampleChannel, DEFAULT_EXPOSURE_CHANNEL, DEFAULT_RISK_CHANNEL};
pub use runner::{
    publish_snapshot_queries, IntraBwdRefreshConfig, ParamRefreshConfig, PreTrade,
    SnapshotQueryConfig, TakerDecisionModelRefreshConfig,
};
pub use signal_channel::{SignalChannel, DEFAULT_BACKWARD_CHANNEL, DEFAULT_SIGNAL_CHANNEL};
pub use trade_eng_channel::TradeEngHub;

pub(crate) const POSITION_LIMIT_PENDING_BUFFER_MULTIPLIER: f64 = 1.2;
// 限仓 cap 额外预留的价格上涨缓冲（占交易所上限的比例）：检查只用当前 mark，已有仓位会随价格上涨逼近上限
pub(crate) const POSITION_LIMIT_PRICE_BUFFER_RATIO: f64 = 0.015;

pub(crate) fn hyperliquid_account_hash_from_env() -> Result<[u8; 32], String> {
    let address = std::env::var("HYPERLIQUID_ACCOUNT_ADDRESS")
        .map_err(|_| "HYPERLIQUID_ACCOUNT_ADDRESS is required".to_string())?;
    let endpoints = signal_common::hyperliquid::HyperliquidEndpoints::from_env()
        .map_err(|err| format!("invalid Hyperliquid endpoint configuration: {err:#}"))?;
    mkt_parsers::msg::hyperliquid_account_msg::hyperliquid_account_identity_hash(
        &address,
        endpoints.testnet,
    )
    .map_err(|err| format!("invalid HYPERLIQUID_ACCOUNT_ADDRESS: {err:#}"))
}
