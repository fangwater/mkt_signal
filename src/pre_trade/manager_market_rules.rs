use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use cqg::{
    contract::ContractKey,
    price::{ExactPrice, PriceGrid, PriceScale},
    proto::metadata_2::TickSizeByPrice,
};
use log::{info, warn};
use order_common::TradingVenue;
use runtime_common::exchange::Exchange;
use runtime_common::execution_backend::{rapidx_portfolio_id, ExecBackend};
use runtime_common::redis_client::{RedisClient, RedisSettings};
use runtime_common::symbol_util::min_qty_symbol_key;
use serde::Deserialize;
use signal_common::min_qty_table::{MarketType, MinQtyEntry};

use crate::pre_trade::monitor_channel::MonitorChannel;

const MARKET_RULES_KEY: &str = "market_rules";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagerMarketRule {
    status: String,
    base_asset: String,
    quote_asset: String,
    price_tick: String,
    qty_step: String,
    min_qty: String,
    min_notional: Option<String>,
    contract_multiplier: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagerMarketRulesSnapshot<T = ManagerMarketRule> {
    venue: String,
    execution_backend: String,
    portfolio_id: Option<String>,
    fetched_at_us: i64,
    symbols: BTreeMap<String, T>,
}

pub struct ManagerMarketRulesReloader {
    client: RedisClient,
    venue: TradingVenue,
    backend: ExecBackend,
    portfolio_id: Option<String>,
    last_fetched_at_us: i64,
}

impl ManagerMarketRulesReloader {
    pub async fn connect(redis: RedisSettings, venue: TradingVenue) -> Result<Self> {
        if !venue.is_cqg()
            && !matches!(
                venue,
                TradingVenue::BinanceFutures
                    | TradingVenue::BinanceCoinFutures
                    | TradingVenue::OkexFutures
                    | TradingVenue::BinanceMargin
                    | TradingVenue::OkexMargin
                    | TradingVenue::BybitFutures
                    | TradingVenue::BitgetFutures
            )
        {
            bail!("Manager market-rules cache does not support venue {venue:?}");
        }
        let exchange =
            Exchange::from_str(venue.trade_engine_exchange()).context("invalid rule exchange")?;
        let backend = ExecBackend::for_exchange(exchange)?;
        anyhow::ensure!(
            backend != ExecBackend::Ltp
                || matches!(
                    venue,
                    TradingVenue::BinanceFutures
                        | TradingVenue::OkexFutures
                        | TradingVenue::BinanceMargin
                        | TradingVenue::OkexMargin
                ),
            "RapidX inverse futures rules are unsupported"
        );
        let portfolio_id = if backend == ExecBackend::Ltp {
            Some(rapidx_portfolio_id()?)
        } else {
            None
        };
        Ok(Self {
            client: RedisClient::connect(redis).await?,
            venue,
            backend,
            portfolio_id,
            last_fetched_at_us: 0,
        })
    }

    /// Validate the Manager-owned cache before any startup cancellation or leverage writes.
    pub async fn verify_startup(redis: RedisSettings, venue: TradingVenue) -> Result<()> {
        let mut reloader = Self::connect(redis, venue).await?;
        if venue.is_cqg() {
            let snapshot = reloader
                .client
                .get_json::<ManagerMarketRulesSnapshot<serde_json::Value>>(MARKET_RULES_KEY)
                .await?
                .context("Manager market-rules cache is required before Exec startup")?;
            snapshot.validate_provenance(venue, reloader.backend, None)?;
            return snapshot.validate_startup_time(runtime_common::time_util::get_timestamp_us());
        }
        let snapshot = reloader
            .client
            .get_json::<ManagerMarketRulesSnapshot>(MARKET_RULES_KEY)
            .await?
            .context("Manager market-rules cache is required before Exec startup")?;
        snapshot.validate_provenance(venue, reloader.backend, reloader.portfolio_id.as_deref())?;
        snapshot.validate_startup_time(runtime_common::time_util::get_timestamp_us())?;
        snapshot.into_tables(venue)?;
        Ok(())
    }

    pub async fn reload(&mut self) -> Result<bool> {
        if self.venue.is_cqg() {
            return self.reload_cqg().await;
        }
        let Some(snapshot) = self
            .client
            .get_json::<ManagerMarketRulesSnapshot>(MARKET_RULES_KEY)
            .await
            .with_context(|| format!("load Redis key {MARKET_RULES_KEY}"))?
        else {
            return Ok(false);
        };
        snapshot.validate_provenance(self.venue, self.backend, self.portfolio_id.as_deref())?;
        if snapshot.fetched_at_us == self.last_fetched_at_us {
            return Ok(false);
        }
        if snapshot.fetched_at_us < self.last_fetched_at_us {
            bail!(
                "Manager market-rules timestamp moved backwards: previous={} current={}",
                self.last_fetched_at_us,
                snapshot.fetched_at_us
            );
        }

        let fetched_at_us = snapshot.fetched_at_us;
        let (market_type, filters, multipliers, tradable_symbols) =
            snapshot.into_tables(self.venue)?;
        let symbol_count = filters.len();
        MonitorChannel::replace_manager_order_rules(
            self.venue,
            market_type,
            filters,
            multipliers,
            tradable_symbols,
        )
        .map_err(anyhow::Error::msg)?;
        self.last_fetched_at_us = fetched_at_us;
        info!(
            "Manager market-rules cache applied: venue={:?} fetched_at_us={} symbols={}",
            self.venue, fetched_at_us, symbol_count
        );
        Ok(true)
    }

    async fn reload_cqg(&mut self) -> Result<bool> {
        let Some(snapshot) = self
            .client
            .get_json::<ManagerMarketRulesSnapshot<serde_json::Value>>(MARKET_RULES_KEY)
            .await
            .with_context(|| format!("load Redis key {MARKET_RULES_KEY}"))?
        else {
            return Ok(false);
        };
        snapshot.validate_provenance(self.venue, self.backend, None)?;
        ensure!(
            snapshot.fetched_at_us > 0,
            "invalid CQG rule snapshot timestamp"
        );
        if snapshot.fetched_at_us == self.last_fetched_at_us {
            return Ok(false);
        }
        ensure!(
            snapshot.fetched_at_us > self.last_fetched_at_us,
            "CQG rule snapshot timestamp moved backwards"
        );
        let rules = snapshot.cqg_rules(self.venue);
        let count = rules.len();
        CQG_MARKET_RULES.with(|tables| tables.borrow_mut().insert(self.venue, rules));
        self.last_fetched_at_us = snapshot.fetched_at_us;
        info!(
            "CQG market-rules snapshot applied: venue={:?} fetched_at_us={} symbols={count}",
            self.venue, snapshot.fetched_at_us
        );
        Ok(true)
    }

    pub fn spawn(mut self, interval: Duration) {
        tokio::task::spawn_local(async move {
            let mut timer = tokio::time::interval(interval);
            timer.tick().await;
            loop {
                timer.tick().await;
                if let Err(err) = self.reload().await {
                    warn!(
                        "Manager market-rules reload failed; retaining last good in-memory snapshot: {err:#}"
                    );
                }
            }
        });
    }
}

impl<T> ManagerMarketRulesSnapshot<T> {
    fn validate_startup_time(&self, now_us: i64) -> Result<()> {
        let age = now_us.saturating_sub(self.fetched_at_us);
        anyhow::ensure!(
            self.fetched_at_us > 0 && (-60_000_000..=180_000_000).contains(&age),
            "Manager market-rules cache is stale or future-dated at startup"
        );
        Ok(())
    }
    fn validate_provenance(
        &self,
        venue: TradingVenue,
        backend: ExecBackend,
        portfolio: Option<&str>,
    ) -> Result<()> {
        anyhow::ensure!(
            self.venue == venue.data_pub_slug(),
            "Manager market-rules venue mismatch"
        );
        anyhow::ensure!(
            self.execution_backend == backend.as_str(),
            "Manager market-rules execution backend mismatch"
        );
        anyhow::ensure!(
            self.portfolio_id.as_deref() == portfolio,
            "Manager market-rules portfolio mismatch"
        );
        if backend == ExecBackend::Ltp {
            runtime_common::execution_backend::validate_portfolio_id(
                portfolio.context("missing RapidX rule portfolio")?,
            )?;
            anyhow::ensure!(
                matches!(
                    venue,
                    TradingVenue::BinanceFutures
                        | TradingVenue::OkexFutures
                        | TradingVenue::BinanceMargin
                        | TradingVenue::OkexMargin
                ),
                "RapidX inverse futures rules unsupported"
            );
        }
        Ok(())
    }
}

impl ManagerMarketRulesSnapshot {
    fn into_tables(
        &self,
        expected_venue: TradingVenue,
    ) -> Result<(
        MarketType,
        HashMap<String, MinQtyEntry>,
        HashMap<String, f64>,
        HashSet<String>,
    )> {
        let expected_slug = expected_venue.data_pub_slug();
        if self.venue != expected_slug {
            bail!(
                "Manager market-rules venue mismatch: expected={} actual={}",
                expected_slug,
                self.venue
            );
        }
        if self.fetched_at_us <= 0 {
            bail!("Manager market-rules fetched_at_us must be positive");
        }
        if self.symbols.is_empty() {
            bail!("Manager market-rules snapshot is empty");
        }
        let market_type = match expected_venue {
            TradingVenue::BinanceFutures
            | TradingVenue::OkexFutures
            | TradingVenue::BybitFutures
            | TradingVenue::BitgetFutures => MarketType::Futures,
            TradingVenue::BinanceCoinFutures => MarketType::CoinFutures,
            TradingVenue::BinanceMargin | TradingVenue::OkexMargin => MarketType::Spot,
            _ => unreachable!(),
        };
        let mut filters = HashMap::with_capacity(self.symbols.len());
        let mut multipliers = HashMap::new();
        let mut tradable_symbols = HashSet::new();
        for (raw_symbol, rule) in &self.symbols {
            let symbol = min_qty_symbol_key(expected_venue, raw_symbol);
            if symbol.is_empty() || symbol != *raw_symbol {
                bail!("Manager market-rules symbol is not normalized: {raw_symbol}");
            }
            if rule.status.trim().is_empty()
                || rule.base_asset.trim().is_empty()
                || rule.quote_asset.trim().is_empty()
            {
                bail!("Manager market-rules identity fields are empty: {symbol}");
            }
            if matches!(
                expected_venue,
                TradingVenue::BybitFutures | TradingVenue::BitgetFutures
            ) {
                runtime_common::exec_market::validate_symbol(expected_venue, &symbol)?;
                anyhow::ensure!(
                    rule.quote_asset == "USDT" && rule.contract_multiplier.is_none(),
                    "UTA Exec requires base-quantity USDT perpetual rules"
                );
            }
            if expected_venue == TradingVenue::OkexMargin {
                runtime_common::exec_market::validate_symbol(expected_venue, &symbol)?;
                anyhow::ensure!(
                    rule.quote_asset == "USDT"
                        && symbol == format!("{}USDT", rule.base_asset)
                        && rule.contract_multiplier.is_none(),
                    "OKX cash Exec requires USDT spot rules in base quantity"
                );
            }
            let entry = MinQtyEntry {
                symbol: symbol.clone(),
                base_asset: rule.base_asset.to_uppercase(),
                quote_asset: rule.quote_asset.to_uppercase(),
                min_qty: positive_decimal(&symbol, "min_qty", &rule.min_qty)?,
                step_size: positive_decimal(&symbol, "qty_step", &rule.qty_step)?,
                price_tick: Some(positive_decimal(&symbol, "price_tick", &rule.price_tick)?),
                min_notional: rule
                    .min_notional
                    .as_deref()
                    .map(|value| positive_decimal(&symbol, "min_notional", value))
                    .transpose()?,
            };
            if filters.insert(symbol.clone(), entry).is_some() {
                bail!("duplicate Manager market-rules symbol: {symbol}");
            }
            if status_is_tradable(expected_venue, &rule.status) {
                tradable_symbols.insert(symbol.clone());
            }
            if let Some(value) = rule.contract_multiplier.as_deref() {
                multipliers.insert(
                    symbol.clone(),
                    positive_decimal(&symbol, "contract_multiplier", value)?,
                );
            } else if self.execution_backend == "ltp" && expected_venue.is_futures() {
                bail!("RapidX futures rule lacks contract multiplier: {symbol}");
            }
        }
        Ok((market_type, filters, multipliers, tradable_symbols))
    }
}

fn status_is_tradable(venue: TradingVenue, status: &str) -> bool {
    match venue {
        TradingVenue::BinanceFutures
        | TradingVenue::BinanceCoinFutures
        | TradingVenue::BinanceMargin => status.eq_ignore_ascii_case("TRADING"),
        TradingVenue::OkexFutures | TradingVenue::OkexMargin => status.eq_ignore_ascii_case("live"),
        TradingVenue::BybitFutures => status == "Trading",
        TradingVenue::BitgetFutures => status == "online",
        _ => false,
    }
}

fn positive_decimal(symbol: &str, field: &str, value: &str) -> Result<f64> {
    let parsed = value.parse::<f64>().with_context(|| {
        format!("Manager market-rules invalid decimal: {symbol}.{field}={value}")
    })?;
    if !parsed.is_finite() || parsed <= 0.0 {
        bail!("Manager market-rules decimal must be positive: {symbol}.{field}={value}");
    }
    Ok(parsed)
}

thread_local! {
    static CQG_MARKET_RULES: RefCell<HashMap<TradingVenue, HashMap<String, CqgMarketRule>>> =
        RefCell::default();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CqgListingStatus {
    Trading,
    Inactive,
    Expired,
}

#[derive(Debug, Clone)]
pub struct CqgMarketRule {
    pub status: CqgListingStatus,
    pub expires_at_us: i64,
    pub trade_size_increment: u64,
    pub max_order_qty: u64,
    pub quote_currency: String,
    pub amount_multiplier: f64,
    pub prices: PriceGrid,
    pub price_band: Option<CqgPriceBand>,
}

#[derive(Debug, Clone, Copy)]
pub struct CqgPriceBand {
    pub lower: i64,
    pub upper: i64,
    pub valid_until_us: i64,
}

impl CqgMarketRule {
    pub fn is_tradable(&self, now_us: i64) -> bool {
        self.status == CqgListingStatus::Trading && now_us < self.expires_at_us
    }

    pub fn active_price_band(&self, now_us: i64) -> Result<CqgPriceBand> {
        self.price_band
            .filter(|band| now_us < band.valid_until_us)
            .context("CQG confirmed price band is missing or expired")
    }
}

pub fn cqg_market_rule(venue: TradingVenue, symbol: &str) -> Option<CqgMarketRule> {
    CQG_MARKET_RULES.with(|tables| tables.borrow().get(&venue)?.get(symbol).cloned())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCqgMarketRule {
    status: CqgListingStatus,
    expires_at_us: i64,
    trade_size_increment: u64,
    max_order_qty: u64,
    quote_currency: String,
    amount_multiplier: String,
    correct_price_scale: String,
    tick_size: String,
    tick_value: String,
    tick_sizes_by_price: Vec<RawCqgTickBand>,
    price_band: Option<RawCqgPriceBand>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCqgPriceBand {
    lower: String,
    upper: String,
    valid_until_us: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCqgTickBand {
    boundary_price: String,
    tick_size: String,
    tick_value: String,
}

impl RawCqgMarketRule {
    fn validate(self) -> Result<CqgMarketRule> {
        let decimal = ExactPrice::parse_roundtrip_decimal;
        let amount_multiplier = decimal(&self.amount_multiplier)?;
        ensure!(
            self.expires_at_us > 0
                && amount_multiplier > 0.0
                && self.trade_size_increment > 0
                && self.max_order_qty <= 1 << 53
                && self.max_order_qty >= self.trade_size_increment
                && self.max_order_qty.is_multiple_of(self.trade_size_increment),
            "invalid CQG expiry, amount multiplier or order quantity bounds"
        );
        ensure!(
            self.quote_currency.len() == 3
                && self.quote_currency.bytes().all(|b| b.is_ascii_uppercase()),
            "invalid CQG quote currency"
        );
        let tick_size = decimal(&self.tick_size)?;
        let tick_value = decimal(&self.tick_value)?;
        ensure!(tick_value > 0.0, "invalid CQG tick value");
        let mut variable = Vec::with_capacity(self.tick_sizes_by_price.len());
        for band in &self.tick_sizes_by_price {
            let tick_value = decimal(&band.tick_value)?;
            ensure!(tick_value > 0.0, "invalid CQG tick band value");
            variable.push(TickSizeByPrice {
                boundary_price: decimal(&band.boundary_price)?,
                tick_size: decimal(&band.tick_size)?,
                tick_value,
            });
        }
        let prices = PriceGrid::new(
            PriceScale::new(decimal(&self.correct_price_scale)?)?,
            tick_size,
            tick_value,
            &variable,
        )?;
        ensure!(
            prices.validates_amount_multiplier(amount_multiplier)?,
            "CQG amount multiplier disagrees with the tick money value"
        );
        let price_band = self
            .price_band
            .map(|band| {
                let scale = prices.scale();
                let lower = scale.correct_to_scaled(ExactPrice::from_decimal(&band.lower)?)?;
                let upper = scale.correct_to_scaled(ExactPrice::from_decimal(&band.upper)?)?;
                ensure!(
                    lower <= upper && band.valid_until_us > 0,
                    "invalid CQG price band"
                );
                Ok::<_, anyhow::Error>(CqgPriceBand {
                    lower,
                    upper,
                    valid_until_us: band.valid_until_us,
                })
            })
            .transpose()?;
        Ok(CqgMarketRule {
            status: self.status,
            expires_at_us: self.expires_at_us,
            trade_size_increment: self.trade_size_increment,
            max_order_qty: self.max_order_qty,
            quote_currency: self.quote_currency,
            amount_multiplier,
            prices,
            price_band,
        })
    }
}

impl ManagerMarketRulesSnapshot<serde_json::Value> {
    fn cqg_rules(&self, venue: TradingVenue) -> HashMap<String, CqgMarketRule> {
        self.symbols.iter().filter_map(|(symbol, row)| {
            let rule = (|| -> Result<CqgMarketRule> {
                ContractKey::new(venue, symbol)?;
                let raw: RawCqgMarketRule = serde_json::from_value(row.clone())?;
                raw.validate()
            })();
            match rule {
                Ok(rule) => Some((symbol.clone(), rule)),
                Err(error) => {
                    warn!("CQG Manager rule unavailable: venue={venue:?} symbol={symbol} error={error:#}");
                    None
                }
            }
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cqg_manager_rule_snapshot_isolates_missing_and_invalid_symbols() {
        let venue = TradingVenue::CmeFutures;
        let rule = serde_json::json!({
            "status": "trading",
            "expires_at_us": 1000,
            "quote_currency": "USD",
            "trade_size_increment": 2,
            "max_order_qty": 10,
            "amount_multiplier": "50",
            "correct_price_scale": "0.25",
            "tick_size": "0.25",
            "tick_value": "12.5",
            "price_band": {"lower": "-13.75", "upper": "15.25", "valid_until_us": 500},
            "tick_sizes_by_price": [
                {"boundary_price": "0", "tick_size": "0.25", "tick_value": "12.5"},
                {"boundary_price": "10", "tick_size": "0.5", "tick_value": "25"}
            ]
        });
        let mut invalid = rule.clone();
        invalid["trade_size_increment"] = serde_json::json!(1.5);
        let mut inconsistent = rule.clone();
        inconsistent["amount_multiplier"] = serde_json::json!("51");
        let mut inactive = rule.clone();
        inactive["status"] = serde_json::json!("inactive");
        let mut invalid_band = rule.clone();
        invalid_band["price_band"]["lower"] = serde_json::json!("-13.76");
        let mut snapshot: ManagerMarketRulesSnapshot<serde_json::Value> =
            serde_json::from_value(serde_json::json!({
                "venue": "cme-futures",
                "execution_backend": "native",
                "fetched_at_us": 100,
                "symbols": {
                    "EP-Z26": rule,
                    "EPH27": invalid,
                    "EPU27": inconsistent,
                    "EPM27": inactive,
                    "EPV27": invalid_band
                }
            }))
            .unwrap();
        assert!(snapshot
            .validate_provenance(venue, ExecBackend::Native, None)
            .is_ok());
        assert!(snapshot
            .validate_provenance(TradingVenue::ComexFutures, ExecBackend::Native, None)
            .is_err());
        let rules = snapshot.cqg_rules(venue);
        let active = &rules["EP-Z26"];
        assert!(active.is_tradable(999));
        assert!(!active.is_tradable(1000));
        assert!(!rules["EPM27"].is_tradable(999));
        assert!(!rules.contains_key("EPH27"));
        assert!(!rules.contains_key("EPU27"));
        assert!(!rules.contains_key("EPV27"));
        assert!(!rules.contains_key("EPZ27"));
        assert_eq!(active.quote_currency, "USD");
        assert!(active.prices.validate_scaled(-1).is_ok());
        assert!(active.prices.validate_scaled(41).is_err());
        assert!(active.prices.validate_scaled(42).is_ok());
        let band = active.active_price_band(499).unwrap();
        assert_eq!((band.lower, band.upper), (-55, 61));
        assert!(active.active_price_band(500).is_err());

        snapshot.symbols.remove("EP-Z26");
        let replacement = snapshot.cqg_rules(venue);
        assert!(!replacement.contains_key("EP-Z26"));
        assert!(replacement.contains_key("EPM27"));
    }

    #[test]
    fn uta_cache_has_native_statuses_and_usdt_base_units() {
        for (venue, status) in [
            (TradingVenue::BybitFutures, "Trading"),
            (TradingVenue::BitgetFutures, "online"),
        ] {
            let mut snapshot = sample_snapshot();
            snapshot.venue = venue.data_pub_slug().into();
            for rule in snapshot.symbols.values_mut() {
                rule.status = status.into();
                rule.contract_multiplier = None;
            }
            let (_, filters, multipliers, tradable) = snapshot.into_tables(venue).unwrap();
            assert_eq!(filters.len(), tradable.len());
            assert!(multipliers.is_empty());
            for rule in snapshot.symbols.values_mut() {
                rule.status = "settling".into();
            }
            assert!(snapshot.into_tables(venue).unwrap().3.is_empty());
            for rule in snapshot.symbols.values_mut() {
                rule.quote_asset = "USDC".into();
            }
            assert!(snapshot.into_tables(venue).is_err());
        }
    }

    #[test]
    fn cash_rule_snapshot_uses_spot_units_without_contract_multiplier() {
        for venue in [TradingVenue::BinanceMargin, TradingVenue::OkexMargin] {
            let mut snapshot = sample_snapshot();
            snapshot.venue = venue.data_pub_slug().into();
            snapshot.execution_backend = "ltp".into();
            for rule in snapshot.symbols.values_mut() {
                rule.contract_multiplier = None;
                rule.status = if venue == TradingVenue::BinanceMargin {
                    "TRADING"
                } else {
                    "live"
                }
                .into();
            }
            let (kind, filters, multipliers, active) = snapshot.into_tables(venue).unwrap();
            assert!(matches!(kind, MarketType::Spot));
            assert!(!filters.is_empty());
            assert!(multipliers.is_empty());
            assert_eq!(active.len(), filters.len());
        }
    }

    #[test]
    fn native_okx_cash_rules_keep_base_units_and_inactive_symbols_blocked() {
        let mut snapshot = sample_snapshot();
        snapshot.venue = "okex-margin".into();
        snapshot.execution_backend = "native".into();
        snapshot.portfolio_id = None;
        for rule in snapshot.symbols.values_mut() {
            rule.status = "live".into();
            rule.contract_multiplier = None;
        }
        snapshot
            .validate_provenance(TradingVenue::OkexMargin, ExecBackend::Native, None)
            .unwrap();
        let (kind, filters, multipliers, active) =
            snapshot.into_tables(TradingVenue::OkexMargin).unwrap();
        assert!(matches!(kind, MarketType::Spot));
        assert!(multipliers.is_empty());
        assert_eq!(active.len(), filters.len());
        for rule in snapshot.symbols.values_mut() {
            rule.status = "suspend".into();
        }
        assert!(snapshot
            .into_tables(TradingVenue::OkexMargin)
            .unwrap()
            .3
            .is_empty());
        for rule in snapshot.symbols.values_mut() {
            rule.contract_multiplier = Some("0.01".into());
        }
        assert!(snapshot.into_tables(TradingVenue::OkexMargin).is_err());
    }

    #[test]
    fn startup_requires_recent_positive_rule_timestamp() {
        let mut snapshot = sample_snapshot();
        let now = 1_000_000_000;
        for offset in [-60_000_000, 0, 180_000_000] {
            snapshot.fetched_at_us = now - offset;
            snapshot.validate_startup_time(now).unwrap();
        }
        for timestamp in [0, now - 180_000_001, now + 60_000_001, i64::MIN] {
            snapshot.fetched_at_us = timestamp;
            assert!(snapshot.validate_startup_time(now).is_err());
        }
    }

    #[test]
    fn rapidx_okx_cache_preserves_contract_units_and_suspension() {
        let raw = r#"{"venue":"okex-futures","execution_backend":"ltp","portfolio_id":"123",
            "fetched_at_us":123,"symbols":{"ETHUSDT":{"status":"live","base_asset":"ETH",
            "quote_asset":"USDT","price_tick":"0.01","qty_step":"1","min_qty":"1",
            "min_notional":null,"contract_multiplier":"0.01"}}}"#;
        let mut snapshot: ManagerMarketRulesSnapshot = serde_json::from_str(raw).unwrap();
        snapshot
            .validate_provenance(TradingVenue::OkexFutures, ExecBackend::Ltp, Some("123"))
            .unwrap();
        let (_, rules, multipliers, tradable) =
            snapshot.into_tables(TradingVenue::OkexFutures).unwrap();
        assert_eq!(rules["ETHUSDT"].step_size, 1.0);
        assert_eq!(multipliers["ETHUSDT"], 0.01);
        assert!(tradable.contains("ETHUSDT"));
        snapshot.symbols.get_mut("ETHUSDT").unwrap().status = "suspend".into();
        let (_, rules, _, tradable) = snapshot.into_tables(TradingVenue::OkexFutures).unwrap();
        assert!(rules.contains_key("ETHUSDT"));
        assert!(tradable.is_empty());
    }

    #[test]
    fn cache_provenance_rejects_native_rules_and_other_portfolios_for_rapidx() {
        let mut snapshot = sample_snapshot();
        assert!(snapshot
            .validate_provenance(TradingVenue::BinanceFutures, ExecBackend::Native, None)
            .is_ok());
        assert!(snapshot
            .validate_provenance(TradingVenue::BinanceFutures, ExecBackend::Ltp, Some("123"))
            .is_err());
        snapshot.execution_backend = "ltp".into();
        snapshot.portfolio_id = Some("123".into());
        assert!(snapshot
            .validate_provenance(TradingVenue::BinanceFutures, ExecBackend::Ltp, Some("123"))
            .is_ok());
        assert!(snapshot
            .validate_provenance(TradingVenue::BinanceFutures, ExecBackend::Ltp, Some("456"))
            .is_err());
        assert!(snapshot
            .validate_provenance(TradingVenue::BinanceFutures, ExecBackend::Native, None)
            .is_err());
        snapshot
            .symbols
            .values_mut()
            .next()
            .unwrap()
            .contract_multiplier = None;
        assert!(snapshot.into_tables(TradingVenue::BinanceFutures).is_err());
    }

    #[test]
    fn old_cache_without_provenance_is_not_a_second_supported_format() {
        let raw = r#"{"venue":"okex-futures","fetched_at_us":1,"symbols":{}}"#;
        assert!(serde_json::from_str::<ManagerMarketRulesSnapshot>(raw).is_err());
    }

    fn sample_snapshot() -> ManagerMarketRulesSnapshot {
        ManagerMarketRulesSnapshot {
            venue: "binance-futures".to_string(),
            execution_backend: "native".into(),
            portfolio_id: None,
            fetched_at_us: 123,
            symbols: BTreeMap::from([(
                "牛来USDT".to_string(),
                ManagerMarketRule {
                    status: "TRADING".to_string(),
                    base_asset: "牛来".to_string(),
                    quote_asset: "USDT".to_string(),
                    price_tick: "0.0001".to_string(),
                    qty_step: "1".to_string(),
                    min_qty: "1".to_string(),
                    min_notional: Some("5".to_string()),
                    contract_multiplier: Some("1".to_string()),
                },
            )]),
        }
    }

    #[test]
    fn converts_manager_snapshot_to_atomic_tables() {
        let (market_type, filters, multipliers, tradable_symbols) = sample_snapshot()
            .into_tables(TradingVenue::BinanceFutures)
            .unwrap();
        assert_eq!(market_type, MarketType::Futures);
        assert_eq!(filters["牛来USDT"].price_tick, Some(0.0001));
        assert_eq!(multipliers["牛来USDT"], 1.0);
        assert!(tradable_symbols.contains("牛来USDT"));
    }

    #[test]
    fn rejects_wrong_venue() {
        assert!(sample_snapshot()
            .into_tables(TradingVenue::OkexFutures)
            .is_err());
    }

    #[test]
    fn preserves_binance_coin_futures_rule_key() {
        let mut snapshot = sample_snapshot();
        snapshot.venue = "binance-coin-futures".to_string();
        snapshot.symbols = BTreeMap::from([(
            "BTCUSD_PERP".to_string(),
            ManagerMarketRule {
                status: "TRADING".to_string(),
                base_asset: "BTC".to_string(),
                quote_asset: "USD".to_string(),
                price_tick: "0.1".to_string(),
                qty_step: "1".to_string(),
                min_qty: "1".to_string(),
                min_notional: None,
                contract_multiplier: Some("100".to_string()),
            },
        )]);

        let (market_type, filters, multipliers, tradable_symbols) = snapshot
            .into_tables(TradingVenue::BinanceCoinFutures)
            .unwrap();
        assert_eq!(market_type, MarketType::CoinFutures);
        assert!(filters.contains_key("BTCUSD_PERP"));
        assert_eq!(multipliers["BTCUSD_PERP"], 100.0);
        assert!(tradable_symbols.contains("BTCUSD_PERP"));
    }

    #[test]
    fn rejects_invalid_decimal_without_partial_apply() {
        let mut snapshot = sample_snapshot();
        snapshot.symbols.get_mut("牛来USDT").unwrap().qty_step = "0".to_string();
        assert!(snapshot.into_tables(TradingVenue::BinanceFutures).is_err());
    }

    #[test]
    fn deserializes_manager_wire_contract_without_version_dispatch() {
        let raw = r#"{
            "venue":"binance-futures",
            "execution_backend":"native",
            "portfolio_id":null,
            "fetched_at_us":123,
            "symbols":{
                "BTCUSDT":{
                    "status":"TRADING",
                    "base_asset":"BTC",
                    "quote_asset":"USDT",
                    "price_tick":"0.1",
                    "qty_step":"0.001",
                    "min_qty":"0.001",
                    "min_notional":"5",
                    "contract_multiplier":"1"
                }
            }
        }"#;
        let snapshot: ManagerMarketRulesSnapshot = serde_json::from_str(raw).unwrap();
        let (_, filters, _, tradable_symbols) =
            snapshot.into_tables(TradingVenue::BinanceFutures).unwrap();
        assert_eq!(filters["BTCUSDT"].step_size, 0.001);
        assert!(tradable_symbols.contains("BTCUSDT"));
    }

    #[test]
    fn retains_delisted_rules_but_excludes_symbol_from_tradable_set() {
        let mut snapshot = sample_snapshot();
        snapshot.symbols.get_mut("牛来USDT").unwrap().status = "SETTLING".to_string();

        let (_, filters, _, tradable_symbols) =
            snapshot.into_tables(TradingVenue::BinanceFutures).unwrap();

        assert!(filters.contains_key("牛来USDT"));
        assert!(!tradable_symbols.contains("牛来USDT"));
    }
}
