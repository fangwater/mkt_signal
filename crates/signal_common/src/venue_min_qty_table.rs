use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use log::info;
use reqwest::Client;

use crate::min_qty_table::{
    BinanceProvider, BitgetProvider, BybitProvider, GateProvider, HyperliquidProvider, MarketType,
    MinQtyEntry, OkexProvider,
};
use order_common::TradingVenue;
use runtime_common::exchange::Exchange;
use runtime_common::symbol_util::min_qty_symbol_key;

type EntryMap = HashMap<String, MinQtyEntry>;
type MultiplierMap = HashMap<String, f64>;

#[async_trait]
trait VenueInfoProvider: Send + Sync {
    async fn fetch(&self, client: &Client) -> Result<(EntryMap, MultiplierMap)>;
}

struct ExchangeVenueProvider {
    venue: TradingVenue,
    exchange: Exchange,
    market_type: MarketType,
}

impl ExchangeVenueProvider {
    fn new(venue: TradingVenue, exchange: Exchange, market_type: MarketType) -> Self {
        Self {
            venue,
            exchange,
            market_type,
        }
    }
}

#[async_trait]
impl VenueInfoProvider for ExchangeVenueProvider {
    async fn fetch(&self, client: &Client) -> Result<(EntryMap, MultiplierMap)> {
        match self.exchange {
            Exchange::Binance => {
                let provider = BinanceProvider::new();
                if self.market_type == MarketType::CoinFutures {
                    provider
                        .fetch_filters_with_multipliers(client, self.market_type)
                        .await
                } else {
                    let entries = provider.fetch_filters(client, self.market_type).await?;
                    Ok((entries, HashMap::new()))
                }
            }
            Exchange::Aster | Exchange::Cqg => Err(anyhow!(
                "exchange {} not supported yet for venue {:?}",
                self.exchange,
                self.venue
            )),
            Exchange::Gate => {
                let provider = GateProvider::new();
                provider
                    .fetch_filters_with_multipliers(client, self.market_type)
                    .await
            }
            Exchange::Bitget => {
                let provider = BitgetProvider::new();
                provider
                    .fetch_filters_with_multipliers(client, self.market_type)
                    .await
            }
            Exchange::Okex => {
                let provider = OkexProvider::new();
                provider
                    .fetch_filters_with_multipliers(client, self.market_type)
                    .await
            }
            Exchange::Bybit => {
                let provider = BybitProvider::new();
                provider
                    .fetch_filters_with_multipliers(client, self.market_type)
                    .await
            }
            Exchange::Hyperliquid => {
                let provider = HyperliquidProvider::new();
                let entries = provider.fetch_filters(client, self.market_type).await?;
                Ok((entries, HashMap::new()))
            }
        }
    }
}

fn provider_for_venue(venue: TradingVenue) -> Result<ExchangeVenueProvider> {
    let (exchange, market_type) = match venue {
        TradingVenue::BinanceMargin => (Exchange::Binance, MarketType::Margin),
        TradingVenue::BinanceFutures => (Exchange::Binance, MarketType::Futures),
        TradingVenue::BinanceCoinFutures => (Exchange::Binance, MarketType::CoinFutures),
        TradingVenue::OkexMargin => (Exchange::Okex, MarketType::Margin),
        TradingVenue::OkexFutures => (Exchange::Okex, MarketType::Futures),
        TradingVenue::BybitMargin => (Exchange::Bybit, MarketType::Margin),
        TradingVenue::BybitFutures => (Exchange::Bybit, MarketType::Futures),
        TradingVenue::BitgetMargin => (Exchange::Bitget, MarketType::Margin),
        TradingVenue::BitgetFutures => (Exchange::Bitget, MarketType::Futures),
        TradingVenue::BitgetCoinFutures => (Exchange::Bitget, MarketType::CoinFutures),
        TradingVenue::GateMargin => (Exchange::Gate, MarketType::Margin),
        TradingVenue::GateFutures => (Exchange::Gate, MarketType::Futures),
        TradingVenue::HyperliquidMargin => (Exchange::Hyperliquid, MarketType::Margin),
        TradingVenue::HyperliquidFutures => (Exchange::Hyperliquid, MarketType::Futures),
        TradingVenue::AsterMargin => (Exchange::Aster, MarketType::Margin),
        TradingVenue::AsterFutures => (Exchange::Aster, MarketType::Futures),
        TradingVenue::CmeFutures
        | TradingVenue::CbotFutures
        | TradingVenue::NymexFutures
        | TradingVenue::ComexFutures => {
            anyhow::bail!("CQG has no crypto REST rules provider");
        }
        order_common::domestic_venues!() => {
            unreachable!("domestic futures rules come from the native counter, not crypto filters")
        }
    };
    Ok(ExchangeVenueProvider::new(venue, exchange, market_type))
}

/// 以固定 TradingVenue 为维度的 min_qty/price_tick 查询表
#[derive(Debug)]
pub struct VenueMinQtyTable {
    venue: TradingVenue,
    client: Client,
    filters: EntryMap,
    contract_multipliers: MultiplierMap,
    tradable_symbols: HashSet<String>,
    snapshot_loaded: bool,
}

impl VenueMinQtyTable {
    pub fn new(venue: TradingVenue) -> Self {
        Self {
            venue,
            client: Client::new(),
            filters: HashMap::new(),
            contract_multipliers: HashMap::new(),
            tradable_symbols: HashSet::new(),
            snapshot_loaded: false,
        }
    }

    pub fn venue(&self) -> TradingVenue {
        self.venue
    }

    /// 刷新当前 venue 的交易对过滤器
    pub async fn refresh(&mut self) -> Result<()> {
        let provider = provider_for_venue(self.venue)?;
        let (entries, multipliers) = provider.fetch(&self.client).await?;
        info!(
            "刷新交易对过滤器: venue={:?} count={} multipliers={}",
            self.venue,
            entries.len(),
            multipliers.len()
        );
        self.filters = entries;
        self.contract_multipliers = multipliers;
        self.tradable_symbols = self.filters.keys().cloned().collect();
        self.snapshot_loaded = true;
        Ok(())
    }

    pub fn replace_snapshot(
        &mut self,
        filters: HashMap<String, MinQtyEntry>,
        contract_multipliers: HashMap<String, f64>,
        tradable_symbols: HashSet<String>,
    ) {
        self.filters = filters;
        self.contract_multipliers = contract_multipliers;
        self.tradable_symbols = tradable_symbols;
        self.snapshot_loaded = true;
    }

    pub fn snapshot_loaded(&self) -> bool {
        self.snapshot_loaded
    }

    fn get_entry(&self, symbol: &str) -> Option<&MinQtyEntry> {
        if self.venue.is_cqg() {
            return None;
        }
        let key = min_qty_symbol_key(self.venue, symbol);
        self.filters.get(&key)
    }

    pub fn contains_symbol(&self, symbol: &str) -> bool {
        self.get_entry(symbol).is_some()
    }

    /// Returns true only when the latest complete snapshot marks the symbol tradable.
    pub fn is_tradable_symbol(&self, symbol: &str) -> bool {
        let key = min_qty_symbol_key(self.venue, symbol);
        !self.venue.is_cqg() && self.tradable_symbols.contains(&key)
    }

    pub fn min_qty(&self, symbol: &str) -> Option<f64> {
        self.get_entry(symbol).map(|e| e.min_qty)
    }

    pub fn step_size(&self, symbol: &str) -> Option<f64> {
        self.get_entry(symbol)
            .map(|e| e.step_size)
            .filter(|v| *v > 0.0)
    }

    pub fn price_tick(&self, symbol: &str) -> Option<f64> {
        self.get_entry(symbol)
            .and_then(|e| e.price_tick)
            .filter(|v| *v > 0.0)
    }

    pub fn min_notional(&self, symbol: &str) -> Option<f64> {
        self.get_entry(symbol)
            .and_then(|e| e.min_notional)
            .filter(|v| *v > 0.0)
    }

    /// 返回合约面值（已将 ctVal × ctMult 合并为一个数），查不到则回退为 1
    pub fn contract_multiplier(&self, symbol: &str) -> Option<f64> {
        (!self.venue.is_cqg()).then(|| self.contract_multiplier_opt(symbol).unwrap_or(1.0))
    }

    /// 返回合约面值（ctVal × ctMult / quanto_multiplier）；若不存在则返回 None
    pub fn contract_multiplier_opt(&self, symbol: &str) -> Option<f64> {
        if self.venue.is_cqg() {
            return None;
        }
        let key = min_qty_symbol_key(self.venue, symbol);
        self.contract_multipliers.get(&key).copied()
    }
}

impl quote_plan::MinQtyLookup for VenueMinQtyTable {
    fn min_qty(&self, symbol: &str) -> Option<f64> {
        VenueMinQtyTable::min_qty(self, symbol)
    }

    fn step_size(&self, symbol: &str) -> Option<f64> {
        VenueMinQtyTable::step_size(self, symbol)
    }

    fn price_tick(&self, symbol: &str) -> Option<f64> {
        VenueMinQtyTable::price_tick(self, symbol)
    }

    fn min_notional(&self, symbol: &str) -> Option<f64> {
        VenueMinQtyTable::min_notional(self, symbol)
    }

    fn contract_multiplier_opt(&self, symbol: &str) -> Option<f64> {
        VenueMinQtyTable::contract_multiplier_opt(self, symbol)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl VenueMinQtyTable {
    pub fn set_entry_for_test(&mut self, entry: MinQtyEntry) {
        let symbol = entry.symbol.to_uppercase();
        self.filters.insert(symbol.clone(), entry);
        self.tradable_symbols.insert(symbol);
        self.snapshot_loaded = true;
    }

    pub fn set_contract_multiplier_for_test(&mut self, symbol: &str, multiplier: f64) {
        self.contract_multipliers
            .insert(symbol.to_uppercase(), multiplier);
    }
}

#[cfg(test)]
mod cqg_tests {
    use super::*;

    #[test]
    fn cqg_rejects_crypto_rules_and_contract_multipliers() {
        for code in 80..=83 {
            let venue = TradingVenue::from_u8(code).unwrap();
            assert!(provider_for_venue(venue).is_err());
            let table = VenueMinQtyTable::new(venue);
            assert!(!table.snapshot_loaded());
            assert_eq!(table.contract_multiplier("EPZ26"), None);
        }

        let table = crate::min_qty_table::MinQtyTable::new(Exchange::Cqg);
        assert_eq!(table.contract_multiplier("EPZ26"), None);
    }
}
