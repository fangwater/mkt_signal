//! 单写者行情定价。冷端加载盘前参数，行情路径只更新预分配状态。
mod basis;
pub mod decision;
pub mod discovery;
pub mod execution_models;
pub mod lifecycle;
pub mod order_value;
mod overlay;
pub mod queue;
pub mod reversion;
pub mod shared;
pub mod sizing;
pub mod spread;
pub use overlay::Reference;
pub mod cross_section;
mod fair_price;
mod pricing;
mod transmission;
mod window;

use anyhow::{ensure, Result};
pub use basis::{Bar, Spot};
use chrono::NaiveDate;
pub use fair_price::{
    BasePrice, Baseline, IntradayShadow, Prediction, Prior, COLUMNS, FAIR_PRICE_MS,
};
pub use pricing::{Inputs, LegPrice, Price, Pricing, Setup, Stats, Venue};
use serde::{Deserialize, Serialize};
pub use transmission::{Coefficients, Forecast, Touch, VenueStats, HORIZONS};
pub use window::{Counts, ErrorTotals, Scores};

pub const MAX_AGE: i64 = 500_000;
pub const DAY_US: i64 = 86_400_000_000;
pub fn midnight(day: &str) -> Result<i64> {
    let d = NaiveDate::parse_from_str(day, "%Y-%m-%d")?;
    ensure!(
        day.len() == 10 && d.to_string() == day && day >= "1970-01-01",
        "invalid UTC date"
    );
    Ok(d.and_time(chrono::NaiveTime::MIN)
        .and_utc()
        .timestamp_micros())
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Top {
    pub source_us: i64,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}
impl Top {
    pub fn valid(self) -> bool {
        self.source_us > 0
            && self.bid < self.ask
            && [self.bid, self.ask, self.bid_size, self.ask_size]
                .iter()
                .all(|v| v.is_finite() && *v > 0.)
            && self.mid().is_finite()
            && (self.bid_size + self.ask_size).is_finite()
            && self.microprice().is_finite()
            && self.microprice() > 0.
    }
    pub fn fresh(self, now: i64, age: i64) -> bool {
        self.source_us > 0 && self.source_us <= now && now - self.source_us <= age
    }
    pub fn mid(self) -> f64 {
        (self.bid + self.ask) * 0.5
    }
    fn prices(self) -> [f64; 3] {
        [self.mid(), self.bid, self.ask]
    }
    pub fn microprice(self) -> f64 {
        (self.bid * self.ask_size + self.ask * self.bid_size) / (self.bid_size + self.ask_size)
    }
    pub fn imbalance(self) -> f64 {
        (self.bid_size - self.ask_size) / (self.bid_size + self.ask_size)
    }
    pub fn spread_bp(self) -> f64 {
        1e4 * (self.ask - self.bid) / self.mid()
    }
}
