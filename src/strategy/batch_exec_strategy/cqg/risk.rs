use anyhow::{ensure, Context, Result};
use cqg::{
    contract::ContractKey,
    price::{Direction, PriceScale},
};
use order_common::{Side, TradingVenue};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
use trade_signal::common::Quote;

use crate::pre_trade::{
    exec_position_ledger::CQG_MAX_CONTRACTS, manager_market_rules::CqgMarketRule,
};

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Config {
    defaults: Limits,
    contracts: BTreeMap<String, Override>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Limits {
    pub max_order_contracts: u64,
    pub max_position_contracts: u64,
    pub max_slippage_ticks: u32,
    pub retry_interval_ms: u32,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Override {
    max_order_contracts: Option<u64>,
    max_position_contracts: Option<u64>,
    max_slippage_ticks: Option<u32>,
    retry_interval_ms: Option<u32>,
    margin: Option<Margin>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Margin {
    pub currency: String,
    pub per_contract: f64,
    pub budget: f64,
}

impl Config {
    pub(super) fn load(venue: TradingVenue) -> Result<Self> {
        let path = Path::new("config/cqg_batch.toml");
        let config = match std::fs::read_to_string(path) {
            Ok(text) => toml::from_str::<Self>(&text).context("parse config/cqg_batch.toml")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(error) => return Err(error).context("read config/cqg_batch.toml"),
        };
        config.defaults.validate()?;
        for (symbol, row) in &config.contracts {
            ContractKey::new(venue, symbol)?;
            config
                .limits(symbol)
                .validate()
                .with_context(|| format!("CQG contract {symbol}"))?;
            if let Some(margin) = &row.margin {
                ensure!(
                    margin.currency.len() == 3
                        && margin
                            .currency
                            .bytes()
                            .all(|byte| byte.is_ascii_uppercase())
                        && margin.per_contract.is_finite()
                        && margin.per_contract > 0.0
                        && margin.budget.is_finite()
                        && margin.budget > 0.0,
                    "invalid CQG margin configuration for {symbol}"
                );
            }
        }
        Ok(config)
    }

    pub(super) fn limits(&self, symbol: &str) -> Limits {
        let Some(row) = self.contracts.get(symbol) else {
            return self.defaults;
        };
        Limits {
            max_order_contracts: row
                .max_order_contracts
                .unwrap_or(self.defaults.max_order_contracts),
            max_position_contracts: row
                .max_position_contracts
                .unwrap_or(self.defaults.max_position_contracts),
            max_slippage_ticks: row
                .max_slippage_ticks
                .unwrap_or(self.defaults.max_slippage_ticks),
            retry_interval_ms: row
                .retry_interval_ms
                .unwrap_or(self.defaults.retry_interval_ms),
        }
    }

    pub(super) fn configured_symbols(&self) -> impl Iterator<Item = &str> {
        self.contracts.keys().map(String::as_str)
    }

    pub(super) fn margin(&self, symbol: &str) -> Option<&Margin> {
        self.contracts.get(symbol)?.margin.as_ref()
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_order_contracts: 1,
            max_position_contracts: 10,
            max_slippage_ticks: 0,
            retry_interval_ms: 1000,
        }
    }
}

impl Limits {
    fn validate(self) -> Result<()> {
        ensure!(
            (1..=CQG_MAX_CONTRACTS as u64).contains(&self.max_order_contracts)
                && (1..=CQG_MAX_CONTRACTS as u64).contains(&self.max_position_contracts),
            "CQG limits must be positive and within the exact contract range"
        );
        ensure!(
            (100..=60_000).contains(&self.retry_interval_ms),
            "CQG retry_interval_ms must be in 100..=60000"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Default, Debug)]
pub(super) struct Reservations {
    pub buys: i128,
    pub sells: i128,
    pub reconciling: bool,
}

impl Reservations {
    pub(super) fn add(&mut self, side: Side, qty: u64) {
        if side.is_buy() {
            self.buys += i128::from(qty);
        } else {
            self.sells += i128::from(qty);
        }
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct Plan {
    pub side: Side,
    pub qty: u64,
    pub price: f64,
    pub native_close: bool,
    pub expands: bool,
    pub valid_until_us: i64,
    pub quote_stamp: QuoteStamp,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Market {
    pub can_place: bool,
    pub scale: Option<f64>,
    pub quote: Option<Quote>,
    pub deadline: i64,
    pub generation: [u64; 3],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct QuoteStamp {
    pub generation: [u64; 3],
    pub book: [u64; 4],
}

impl QuoteStamp {
    fn new(generation: [u64; 3], quote: Quote) -> Self {
        Self {
            generation,
            book: [quote.bid, quote.ask, quote.bid_qty, quote.ask_qty].map(f64::to_bits),
        }
    }
}

pub(super) struct Inputs<'a> {
    pub target: i128,
    pub position: i64,
    pub verified: bool,
    pub reservations: Reservations,
    pub rule: &'a CqgMarketRule,
    pub limits: Limits,
    pub available_margin: Option<f64>,
    pub margin: Option<&'a Margin>,
    pub market: Market,
    pub now: i64,
}

impl Inputs<'_> {
    pub(super) fn plan(&self) -> Result<Plan> {
        let position = i128::from(self.position);
        let lo = position - self.reservations.sells;
        let hi = position + self.reservations.buys;
        let (side, deficit, reducing, worst_directional) = if self.target > hi {
            (Side::Buy, self.target - hi, (-hi).max(0), hi)
        } else if self.target < lo {
            (Side::Sell, lo - self.target, lo.max(0), -lo)
        } else {
            anyhow::bail!("target covered by factual position and outstanding risk");
        };
        let expands = reducing == 0;
        let mut qty = deficit
            .min(i128::from(self.rule.max_order_qty))
            .min(i128::from(self.limits.max_order_contracts));
        if !expands {
            qty = qty.min(reducing);
        } else {
            ensure!(
                position == 0 || (position > 0) == side.is_buy(),
                "wait for the reducing leg to settle before crossing zero"
            );
            ensure!(self.verified, "verified position unavailable for expansion");
            ensure!(
                !self.reservations.reconciling,
                "unconfirmed order facts block expansion"
            );
            let cap = i128::from(self.limits.max_position_contracts);
            ensure!(
                lo.abs().max(hi.abs()) <= cap,
                "worst-case existing position exceeds position cap"
            );
            qty = qty.min(cap - worst_directional);
            let margin = self
                .margin
                .context("margin per contract or budget unavailable")?;
            ensure!(
                margin.currency == self.rule.quote_currency,
                "margin and quote currencies disagree"
            );
            let funds = self
                .available_margin
                .context("purchasing power in quote currency unavailable")?;
            let gross = lo.abs().max(hi.abs()) as f64;
            qty = qty.min(funded_contracts(funds, margin.per_contract));
            qty = qty.min(funded_contracts(margin.budget, margin.per_contract) - gross as i128);
        }
        let qty = u64::try_from(qty.max(0))?;
        let step = self.rule.trade_size_increment;
        let qty = qty / step * step;
        ensure!(
            qty != 0,
            "size, position or margin cap leaves less than one order increment"
        );
        let Market {
            can_place,
            scale,
            quote,
            deadline,
            generation,
        } = self.market;
        ensure!(can_place, "market denies PLACE or matching");
        let quote = quote.context("execution quote stale or unavailable")?;
        ensure!(deadline > self.now, "execution quote expired");
        let scale = PriceScale::new(scale.context("quote scale unavailable")?)?;
        ensure!(
            scale == self.rule.prices.scale(),
            "quote and Manager price scales disagree"
        );
        let band = self.rule.active_price_band(self.now)?;
        let price = marketable_limit(
            self.rule,
            quote,
            side,
            self.limits.max_slippage_ticks,
            band.lower,
            band.upper,
        )?;
        Ok(Plan {
            side,
            qty,
            price,
            native_close: !expands && !self.verified,
            expands,
            quote_stamp: QuoteStamp::new(generation, quote),
            valid_until_us: deadline
                .min(band.valid_until_us)
                .min(self.rule.expires_at_us),
        })
    }
}

fn funded_contracts(amount: f64, per_contract: f64) -> i128 {
    let count = (amount / per_contract)
        .floor()
        .clamp(0.0, CQG_MAX_CONTRACTS as f64) as i64;
    // Division can round upward across an integer boundary.
    i128::from(count - i64::from(count as f64 * per_contract > amount && count > 0))
}

pub(super) fn marketable_limit(
    rule: &CqgMarketRule,
    quote: Quote,
    side: Side,
    ticks: u32,
    lower: i64,
    upper: i64,
) -> Result<f64> {
    let grid = &rule.prices;
    let bid = grid.exact_tick(quote.bid)?;
    let ask = grid.exact_tick(quote.ask)?;
    ensure!(bid <= ask, "crossed CQG quote");
    let scale = grid.scale();
    let offset = i128::from(scale.correct_to_scaled(grid.minimum_tick_size())?) * i128::from(ticks);
    let wire = if side.is_buy() {
        let cap = i128::from(upper).min(i128::from(ask) + offset) as i64;
        grid.marketable_tick(lower.max(ask), cap, Direction::Down)?
    } else {
        let floor = i128::from(lower).max(i128::from(bid) - offset) as i64;
        grid.marketable_tick(floor, upper.min(bid), Direction::Up)?
    };
    let price = scale.project(wire)?;
    ensure!(
        grid.exact_tick(price)? == wire,
        "CQG limit cannot round-trip"
    );
    Ok(price)
}
