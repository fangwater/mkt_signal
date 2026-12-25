//! TradFi cross-venue market data. Two pinned single-thread processes:
//!
//! - `tf_mkt_bn`: Binance TradFi perpetual quotes/trades plus spot, computes the
//!   12 Local and 2 Peer factors in the receive path.
//! - `tf_mkt_cross`: Bybit, Gate and Bitget quotes/trades, normalised only.
//!
//! Splitting by exchange keeps every cross-symbol factor inside one address
//! space; the execution venues have no cross-symbol dependency.

pub mod app;
pub mod factors;
pub mod logging;
pub mod msg;
pub mod sbe;
pub mod servers;
pub mod stats;
pub mod symbols;
