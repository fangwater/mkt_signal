//! Per-contract empirical strict-crossing distributions for paced TWAP.
mod feed;
mod market;
pub mod message;

pub use feed::{connect, run, Client};
pub(crate) use message::{decode, CrossingCdf, Frame};
use order_common::TradingVenue;

pub(crate) const PERIOD_US: i64 = 15_000_000;
pub(crate) const MAX_QUOTE_AGE_US: i64 = 1_000_000;

pub(crate) fn supported(venue: TradingVenue) -> bool {
    venue.is_futures() && !venue.is_domestic() && !venue.is_cqg()
}
