//! Limits, trading hours and order size for A shares and ETFs.

use super::*;
use serde::Deserialize;

pub(super) const PATH: &str = "config/emt_exec.toml";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    /// Securities, ETFs and order limits.
    pub account: DeskConfig,
    /// How far a taker order may go beyond the best opposite price.
    pub slippage_ticks: i64,
    /// Life of a taker order; the counter has no limit IOC.
    pub taker_ttl_ms: i64,
    /// Before the same order is repeated on the same quote.
    pub retry_interval_ms: u32,
    pub max_quote_age_ms: i64,
    /// Spin instead of sleeping. Only with a core of its own.
    pub busy_poll: bool,
}

impl Config {
    pub(super) fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        config.account.validate()?;
        ensure!(
            config.slippage_ticks >= 0
                && config.taker_ttl_ms > 0
                && config.max_quote_age_ms > 0
                && (100..=60_000).contains(&config.retry_interval_ms),
            "invalid execution settings"
        );
        Ok(config)
    }
    pub(super) fn load() -> Result<Self> {
        let text = std::fs::read_to_string(PATH).with_context(|| format!("read {PATH}"))?;
        Self::parse(&text).with_context(|| format!("parse {PATH}"))
    }
}

/// Continuous trading in seconds of the day, Beijing time. The closing
/// auction accepts no cancels.
const SESSIONS: [(i64, i64); 2] = [(34_200, 41_400), (46_800, 53_820)];
const TRADING_DAY: i64 = 14_220 * SECOND;
const DAY: i64 = 86_400 * SECOND;

fn time_of_day(now: i64) -> (i64, i64) {
    let local = now + 8 * 3_600 * SECOND;
    (local.div_euclid(DAY), local.rem_euclid(DAY))
}
pub(super) fn trading(now: i64) -> bool {
    let (_, time) = time_of_day(now);
    SESSIONS
        .iter()
        .any(|&(open, close)| (open * SECOND..close * SECOND).contains(&time))
}
/// A clock that runs during continuous trading only, for paced execution.
pub(super) fn trading_clock(now: i64) -> i64 {
    let (day, time) = time_of_day(now);
    let elapsed =
        |&(open, close): &(i64, i64)| time.clamp(open * SECOND, close * SECOND) - open * SECOND;
    day * TRADING_DAY + SESSIONS.iter().map(elapsed).sum::<i64>()
}

/// Minimum buy and maximum order quantity of a limit order. STAR and ChiNext
/// have their own.
fn quantity_range((market, symbol): Key) -> (i64, i64) {
    match (market, &symbol[..2]) {
        (EmtMarket::Sse, b"68") => (200, 100_000),
        (EmtMarket::Szse, b"30") => (1, 300_000),
        _ => (1, 1_000_000),
    }
}

/// What may be ordered at a price.
pub(super) struct Room<'a> {
    pub key: Key,
    pub rules: &'a Rules,
    pub limits: &'a Limits,
    pub price_e4: i64,
    pub cash_e4: i64,
    pub sellable: i64,
}

impl Room<'_> {
    /// Most shares in one order, in whole lots.
    pub(super) fn maximum(&self) -> i64 {
        let (_, most) = quantity_range(self.key);
        let most = most.min(self.limits.max_order_value_e4 / self.price_e4);
        most - most % self.rules.lot
    }
    pub(super) fn buy(&self, want: i64) -> Result<i64> {
        // `Account` holds back value + value / 10 000 * fee, so this is safe.
        let per_share = i128::from(self.price_e4) * i128::from(10_000 + self.limits.fee_e4);
        let affordable = i128::from(self.cash_e4.max(0)) * 10_000 / per_share;
        let affordable = i64::try_from(affordable).unwrap_or(i64::MAX);
        let shares = want.min(self.maximum()).min(affordable);
        let shares = shares - shares % self.rules.lot;
        let (least, _) = quantity_range(self.key);
        ensure!(
            shares > 0 && shares >= least,
            if want < self.rules.lot.max(least) {
                "less than the minimum buy quantity is missing"
            } else {
                "cash or order limits leave less than one lot"
            }
        );
        Ok(shares)
    }
    pub(super) fn sell(&self, want: i64) -> Result<i64> {
        ensure!(self.sellable > 0, "nothing is sellable today");
        let shares = want.min(self.sellable);
        let maximum = self.maximum();
        ensure!(maximum > 0, "order limits leave less than one lot");
        // An odd remainder can only be sold as a whole.
        let (lot, (least, _)) = (self.rules.lot, quantity_range(self.key));
        let whole = shares == self.sellable;
        let odd = shares % lot;
        let shares = if shares > maximum {
            maximum
        } else if odd == 0 || odd == self.sellable % lot {
            shares
        } else {
            shares - odd
        };
        ensure!(
            shares > 0 && (whole || shares >= least),
            "less than one lot is left to sell"
        );
        Ok(shares)
    }
}
