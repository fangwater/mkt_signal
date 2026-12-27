// 中英混排的 doc 注释会被 rustdoc 渲染正确,不必逐处调整缩进
#![allow(clippy::doc_lazy_continuation)]

// Normal module declarations
pub mod account;
pub mod bridge;
pub mod common;
pub mod connection;
pub mod cqg_md;
pub mod cta_cn_futures;
pub mod cta_cn_linear;
pub mod cta_factor_calc;
pub mod cta_perp;
mod cta_position_publisher;
pub mod cta_spread;
pub mod cta_top6;
#[cfg(feature = "us-stocks")]
pub mod cta_us_stocks;
pub mod depth_pub;
pub mod factor_pub;
pub mod fair_runtime;
pub mod fr_signal_dashboard;
pub mod market_maker;
pub mod mkt_pub;
pub mod mkt_us_sip;
pub mod paced_cdf;
pub mod parser;
pub mod pre_trade;
pub mod rolling_metrics;
pub mod spread_pbs;
pub mod strategy;
pub mod tf_mkt;
pub mod viz;

// Re-export frequently used modules for backward compatibility
pub use mkt_pub::{app, cfg, iceoryx_forwarder, proxy, sub_msg};
