//! Independent CQG real-time market data session and in-memory contract books.

mod driver;
mod state;

pub use driver::{run, run_connected, FeedConfig, SubscriptionSpec};
pub use state::{Actions, BookUpdate, FeedStatus, Level, QuotePair, Reason, Sides, Trade, Update};
