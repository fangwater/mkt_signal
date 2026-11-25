//! Stable listed-contract identity and the rules learned in a CQG session.

use crate::decimal::DecimalValue;
use crate::price::{PriceGrid, PriceScale};
use crate::proto::{
    metadata_2::{ContractMetadata, ContractMetadataRequest, ExchangeMetadata},
    shared_1::Text,
    web_api_2::InformationRequest,
};
use anyhow::{bail, ensure, Context, Result};
use std::{collections::HashMap, fmt, str::FromStr};
use symbol_utils::TradingVenue;

const LISTING_VENUES: [(TradingVenue, &str); 4] = [
    (TradingVenue::CmeFutures, "CME"),
    (TradingVenue::CbotFutures, "CBOT"),
    (TradingVenue::NymexFutures, "NYMEX"),
    (TradingVenue::ComexFutures, "COMEX"),
];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContractKey {
    venue: TradingVenue,
    symbol: String,
}

impl ContractKey {
    /// The caller supplies a concrete contract symbol resolved against the CQG catalog.
    pub fn new(venue: TradingVenue, symbol: impl Into<String>) -> Result<Self> {
        ensure!(venue.is_cqg(), "unsupported CQG listing venue {venue:?}");
        let symbol = symbol.into();
        ensure!(
            !symbol.is_empty()
                && !symbol.contains('?')
                && !symbol.chars().any(|c| c.is_control() || c.is_whitespace()),
            "invalid CQG contract symbol"
        );
        Ok(Self { venue, symbol })
    }

    /// Resolve identity independently of order-rule availability, including expired contracts.
    pub fn from_metadata(metadata: &ContractMetadata, exchanges: &ExchangeMap) -> Result<Self> {
        ensure!(
            is_listed_future(metadata),
            "CQG instrument is not a listed single-leg future"
        );
        let maturity = metadata
            .maturity_month_year
            .as_deref()
            .context("missing CQG maturity month")?;
        ensure!(
            matches!(maturity.as_bytes(), [b'F' | b'G' | b'H' | b'J' | b'K' | b'M' | b'N' | b'Q' | b'U' | b'V' | b'X' | b'Z', year @ ..]
                if year.len() == 2 && year.iter().all(u8::is_ascii_digit)),
            "invalid CQG maturity month"
        );
        let venue = exchanges.venue_for_id(
            metadata
                .exchange_id
                .context("missing contract exchange ID")?,
        )?;
        let symbol = metadata
            .contract_symbol
            .as_deref()
            .context("missing native CQG contract symbol")?;
        Self::new(venue, symbol)
    }

    pub fn venue(&self) -> TradingVenue {
        self.venue
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }
}

pub fn is_listed_future(metadata: &ContractMetadata) -> bool {
    metadata.cfi_code.starts_with('F')
        && metadata.strategy_definition.is_none()
        && !metadata.is_user_defined_instrument()
}

pub fn metadata_request(contract_id: u32, subscribe: bool) -> InformationRequest {
    InformationRequest {
        subscribe: Some(subscribe),
        contract_metadata_request: Some(ContractMetadataRequest { contract_id }),
        ..Default::default()
    }
}

impl FromStr for ContractKey {
    type Err = anyhow::Error;

    fn from_str(key: &str) -> Result<Self> {
        let (prefix, symbol) = key
            .split_once(':')
            .context("expected CQG key EXCHANGE:symbol")?;
        let venue = LISTING_VENUES
            .iter()
            .find_map(|&(venue, name)| (name == prefix).then_some(venue))
            .with_context(|| format!("unknown CQG listing venue {prefix}"))?;
        Self::new(venue, symbol)
    }
}

impl fmt::Display for ContractKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = LISTING_VENUES
            .iter()
            .find_map(|&(venue, name)| (venue == self.venue).then_some(name))
            .ok_or(fmt::Error)?;
        write!(f, "{prefix}:{}", self.symbol)
    }
}

/// Caller-configured identity. Exchange IDs and abbreviations come from the CQG catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeListing {
    pub exchange_id: i32,
    pub abbreviation: String,
    pub venue: TradingVenue,
}

#[derive(Debug, Default)]
pub struct ExchangeMap {
    by_id: HashMap<i32, ExchangeListing>,
    by_abbreviation: HashMap<String, TradingVenue>,
}

impl ExchangeMap {
    pub fn new(listings: impl IntoIterator<Item = ExchangeListing>) -> Result<Self> {
        let mut map = Self::default();
        for listing in listings {
            ensure!(
                listing.venue.is_cqg(),
                "unsupported CQG listing venue {:?}",
                listing.venue
            );
            ensure!(
                !listing.abbreviation.trim().is_empty(),
                "CQG exchange abbreviation is empty"
            );
            ensure!(
                !map.by_id.contains_key(&listing.exchange_id),
                "duplicate CQG exchange ID {}",
                listing.exchange_id
            );
            if let Some(venue) = map
                .by_abbreviation
                .insert(listing.abbreviation.clone(), listing.venue)
            {
                ensure!(
                    venue == listing.venue,
                    "ambiguous CQG exchange abbreviation {}",
                    listing.abbreviation
                );
            }
            map.by_id.insert(listing.exchange_id, listing);
        }
        Ok(map)
    }

    pub fn contains_venue(&self, venue: TradingVenue) -> bool {
        self.by_id.values().any(|listing| listing.venue == venue)
    }

    pub fn venue_for_id(&self, id: i32) -> Result<TradingVenue> {
        self.by_id
            .get(&id)
            .map(|listing| listing.venue)
            .with_context(|| format!("unconfigured CQG exchange ID {id}"))
    }

    pub fn venue_for_abbreviation(&self, abbreviation: &str) -> Result<TradingVenue> {
        self.by_abbreviation
            .get(abbreviation)
            .copied()
            .with_context(|| format!("unconfigured CQG exchange abbreviation {abbreviation}"))
    }

    pub fn validate_exchange_metadata(&self, metadata: &ExchangeMetadata) -> Result<TradingVenue> {
        ensure!(
            !metadata.deleted.unwrap_or(false),
            "CQG exchange was deleted"
        );
        let id = metadata.exchange_id.context("missing CQG exchange ID")?;
        let listing = self
            .by_id
            .get(&id)
            .with_context(|| format!("unconfigured CQG exchange ID {id}"))?;
        let abbreviation = metadata
            .abbreviation
            .as_deref()
            .context("missing CQG exchange abbreviation")?;
        ensure!(
            listing.abbreviation == abbreviation,
            "CQG exchange ID {id} and abbreviation disagree"
        );
        Ok(listing.venue)
    }
}

pub struct ContractRules {
    pub key: ContractKey,
    pub prices: PriceGrid,
    pub currency: String,
    trade_size_increment: u64,
    pub contract_size_in_units: Option<DecimalValue>,
    pub contract_size_unit: Option<Text>,
    pub quoted_in: Option<String>,
    pub display_price_scale: u32,
    pub expect_off_tick_prices: bool,
}

impl ContractRules {
    pub fn from_metadata(metadata: &ContractMetadata, exchanges: &ExchangeMap) -> Result<Self> {
        ensure!(!metadata.deleted(), "CQG contract was deleted");
        let key = ContractKey::from_metadata(metadata, exchanges)?;
        // The dialect spelling is a separate identity. It cannot replace the native key.
        if !metadata.dialect_contract_symbol.is_empty() {
            ContractKey::new(key.venue(), &metadata.dialect_contract_symbol)
                .context("invalid CQG dialect contract symbol")?;
        }
        ensure!(
            !metadata.currency.is_empty()
                && metadata
                    .currency
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase()),
            "invalid CQG contract currency"
        );
        let trade_size_increment =
            DecimalValue::from_optional(metadata.trade_size_increment.as_ref())
                .context("missing CQG contract quantity increment")?
                .to_contract_count()?;
        ensure!(
            trade_size_increment > 0,
            "CQG contract quantity increment must be positive"
        );
        let contract_size_in_units =
            DecimalValue::from_optional(metadata.contract_size_in_units.as_ref());
        if let Some(size) = contract_size_in_units {
            ensure!(size.significand > 0, "CQG contract size must be positive");
        }
        let prices = PriceGrid::new(
            PriceScale::new(metadata.correct_price_scale)?,
            metadata.tick_size,
            metadata.tick_value,
            &metadata.tick_sizes_by_price,
        )
        .with_context(|| format!("invalid rules for {key}"))?;
        Ok(Self {
            key,
            prices,
            currency: metadata.currency.clone(),
            trade_size_increment,
            contract_size_in_units,
            contract_size_unit: metadata.contract_size_unit.clone(),
            quoted_in: metadata.quoted_in.clone(),
            display_price_scale: metadata.display_price_scale,
            expect_off_tick_prices: metadata.expect_off_tick_prices(),
        })
    }

    pub fn trade_size_increment(&self) -> u64 {
        self.trade_size_increment
    }

    pub fn validate_order_qty(&self, quantity: DecimalValue) -> Result<u64> {
        let quantity = quantity.to_contract_count()?;
        ensure!(
            quantity > 0 && quantity.is_multiple_of(self.trade_size_increment),
            "invalid CQG order quantity for {}",
            self.key
        );
        Ok(quantity)
    }
}

/// A bijection scoped to one session. Clear it before applying a new session's metadata.
#[derive(Debug, Default)]
pub struct SessionContracts {
    by_id: HashMap<u32, ContractKey>,
    by_key: HashMap<ContractKey, u32>,
}

impl SessionContracts {
    pub fn bind(&mut self, id: u32, key: ContractKey) -> Result<()> {
        if let Some(existing) = self.by_id.get(&id) {
            ensure!(
                existing == &key,
                "CQG contract ID {id} conflicts with {existing}"
            );
            return Ok(());
        }
        if let Some(existing) = self.by_key.get(&key) {
            bail!("CQG contract {key} is already bound to {existing} in this session");
        }
        self.by_id.insert(id, key.clone());
        self.by_key.insert(key, id);
        Ok(())
    }

    pub fn key(&self, id: u32) -> Option<&ContractKey> {
        self.by_id.get(&id)
    }

    pub fn contract_id(&self, key: &ContractKey) -> Option<u32> {
        self.by_key.get(key).copied()
    }

    pub fn reset(&mut self) {
        self.by_id.clear();
        self.by_key.clear();
    }
}
