//! Account-bound current-state observation for CQG Exec.
use anyhow::{ensure, Context, Result};
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::resample::{ExecAccountRiskResampleEntry, ExecStrategyStateResampleEntry};

pub const CHANNEL: &str = "exec_cqg_observation";
pub const MAX_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_CONTRACTS: usize = 256;
pub const MAX_STRATEGIES: usize = 24;
pub const MAX_ORDERS: usize = 24;
pub const MAX_TEXT_BYTES: usize = 128;
pub const MAX_REASON_BYTES: usize = 256;
pub const MAX_FUND_FIELDS: usize = 64;
/// AccountSummaryStatus.purchasing_power.
pub const PURCHASING_POWER: u32 = 8;
pub const STALE_AFTER_MS: u64 = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamState {
    Unknown,
    Loading,
    Ready,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stream {
    pub state: StreamState,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionState {
    Unknown,
    Verified,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    pub state: PositionState,
    pub net_contracts: Option<i64>,
    pub observed_us: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reconciliation {
    AwaitingStreams,
    AwaitingPosition,
    AwaitingBaseline,
    AwaitingOrderFacts,
    AwaitingPositionUpdate,
    Mismatch,
    LedgerFault,
    Reconciled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyLots {
    pub strategy: String,
    pub target_contracts: Option<i64>,
    pub ledger_contracts: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderObservation {
    pub client_id: Option<String>,
    pub public_id: Option<String>,
    pub side: String,
    pub potential_contracts: u64,
    pub status: String,
    pub unconfirmed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketObservation {
    pub epoch: u64,
    pub generation: u64,
    pub rules_generation: u64,
    pub actions_known: u8,
    pub actions_allowed: u8,
    pub liveness_age_ms: Option<i64>,
    pub liveness_deadline_us: Option<i64>,
    pub bbo_usable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContractObservation {
    pub symbol: String,
    pub quote_currency: Option<String>,
    // Sum of per-strategy signed integer targets, including totals outside JS's exact range.
    pub target_contracts: Option<String>,
    pub position: Position,
    pub strategies: Vec<StrategyLots>,
    pub unallocated_contracts: i64,
    pub strategies_truncated: bool,
    pub orders: Vec<OrderObservation>,
    pub orders_truncated: bool,
    pub decision_code: Option<String>,
    pub decision_reason: Option<String>,
    pub decision_us: Option<i64>,
    pub place_backoff_ms: u64,
    pub cancel_backoff_ms: u64,
    pub reconciliation: Reconciliation,
    pub market: Option<MarketObservation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractUnit {
    Contracts,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CqgExecState {
    pub quantity_unit: ContractUnit,
    pub orders_stream: Stream,
    pub positions_stream: Stream,
    pub contracts_truncated: bool,
    pub contracts: Vec<ContractObservation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundsState {
    Unknown,
    Stale,
    Absent,
    Observed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundFieldState {
    Value,
    Cleared,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FundField {
    pub state: FundFieldState,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CqgExecRisk {
    pub funds_state: FundsState,
    pub funds_observed_us: Option<i64>,
    /// Original CQG AccountSummary currency. None means currency is unknown.
    pub funds_currency: Option<String>,
    pub funds_fields: BTreeMap<u32, FundField>,
    pub funds_fields_truncated: bool,
    pub usd_purchasing_power: Option<f64>,
    /// Present only when the entire venue position book is valued in verified USD.
    pub usd_notionals: Option<UsdNotionals>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsdNotionals {
    pub long: f64,
    pub short: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub account_id: i32,
    pub venue: String,
    pub observed_us: i64,
    pub publisher_epoch: u64,
    pub sequence: u64,
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub source: Source,
    pub state: ExecStrategyStateResampleEntry,
    pub risk: ExecAccountRiskResampleEntry,
}

// bincode's fixed-integer encoding uses the same length prefix for a byte
// string and a Vec<u8>. Writing the bytes in bulk avoids per-byte serialization.
struct EncodedRecord<'a>(&'a [u8]);

impl Serialize for EncodedRecord<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

impl Snapshot {
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let state = self.state.to_bytes()?;
        let risk = self.risk.to_bytes()?;
        Ok(codec().serialize(&(&self.source, EncodedRecord(&state), EncodedRecord(&risk)))?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() <= MAX_BYTES, "CQG observation too large");
        let (source, state, risk): (Source, &[u8], &[u8]) = codec().deserialize(bytes)?;
        let frame = Self {
            source,
            state: ExecStrategyStateResampleEntry::from_bytes(state)?,
            risk: ExecAccountRiskResampleEntry::from_bytes(risk)?,
        };
        frame.validate()?;
        Ok(frame)
    }

    fn validate(&self) -> Result<()> {
        let state = self.state.cqg.as_ref().context("missing CQG state")?;
        let risk = self.risk.cqg.as_ref().context("missing CQG risk")?;
        ensure!(
            self.source.account_id > 0
                && self.source.observed_us > 0
                && self.source.publisher_epoch > 0
                && self.source.sequence > 0
                && matches!(
                    self.source.venue.as_str(),
                    "cme-futures" | "cbot-futures" | "nymex-futures" | "comex-futures"
                )
                && self.source.venue == self.risk.venue
                && self.state.ts_ms == self.source.observed_us / 1000
                && self.risk.ts_ms == self.state.ts_ms
                && self.state.groups.is_empty(),
            "invalid CQG observation header"
        );
        ensure!(
            state.contracts.len() <= MAX_CONTRACTS && risk.funds_fields.len() <= MAX_FUND_FIELDS,
            "oversize CQG observation"
        );
        for row in &state.contracts {
            ensure!(
                (1..=MAX_TEXT_BYTES).contains(&row.symbol.len())
                    && !row.symbol.contains('?')
                    && !row
                        .symbol
                        .chars()
                        .any(|c| c.is_control() || c.is_whitespace())
                    && row
                        .target_contracts
                        .as_ref()
                        .is_none_or(|s| s.len() <= 40 && s.parse::<i128>().is_ok())
                    && row
                        .decision_code
                        .as_ref()
                        .is_none_or(|s| s.len() <= MAX_TEXT_BYTES)
                    && row.strategies.len() <= MAX_STRATEGIES
                    && row.orders.len() <= MAX_ORDERS
                    && row
                        .strategies
                        .iter()
                        .all(|s| s.strategy.len() <= MAX_TEXT_BYTES)
                    && row
                        .decision_reason
                        .as_ref()
                        .is_none_or(|s| s.len() <= MAX_REASON_BYTES)
                    && (row.position.state == PositionState::Verified)
                        == row.position.net_contracts.is_some()
                    && row.position.net_contracts.is_some() == row.position.observed_us.is_some(),
                "invalid CQG contract observation"
            );
        }
        ensure!(
            state
                .contracts
                .windows(2)
                .all(|rows| rows[0].symbol < rows[1].symbol),
            "CQG observation contracts must be unique and ordered"
        );
        ensure!(
            risk.funds_fields.values().all(|field| match field.state {
                FundFieldState::Value => field.value.is_some_and(f64::is_finite),
                _ => field.value.is_none(),
            }),
            "invalid CQG funds field"
        );
        ensure!(
            risk.usd_purchasing_power.is_none_or(|value| {
                risk.funds_state == FundsState::Observed
                    && risk.funds_currency.as_deref() == Some("USD")
                    && risk
                        .funds_fields
                        .get(&PURCHASING_POWER)
                        .and_then(|field| field.value)
                        == Some(value)
            }),
            "CQG USD purchasing power lacks a matching native field"
        );
        ensure!(
            risk.usd_notionals.as_ref().is_none_or(|value| {
                state.positions_stream.state == StreamState::Ready
                    && !state.contracts_truncated
                    && value.long >= 0.0
                    && value.short >= 0.0
                    && (value.long + value.short).is_finite()
                    && state
                        .contracts
                        .iter()
                        .all(|row| match row.position.net_contracts {
                            Some(0) => true,
                            Some(_) => row.quote_currency.as_deref() == Some("USD"),
                            None => false,
                        })
            }),
            "CQG USD notionals lack confirmed USD position coverage"
        );
        Ok(())
    }
}

pub(crate) fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_BYTES as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_frame() -> Snapshot {
        let source = Source {
            account_id: 21,
            venue: "comex-futures".into(),
            observed_us: 1_230_000,
            publisher_epoch: 24,
            sequence: 30,
        };
        let mut state = ExecStrategyStateResampleEntry::from_rows(1230, true, Vec::new()).unwrap();
        let stream = Stream {
            state: StreamState::Ready,
            generation: 3,
        };
        state.cqg = Some(CqgExecState {
            quantity_unit: ContractUnit::Contracts,
            orders_stream: stream,
            positions_stream: stream,
            contracts_truncated: false,
            contracts: vec![ContractObservation {
                symbol: "GCZ26".into(),
                quote_currency: Some("USD".into()),
                target_contracts: Some("18014398509481983".into()),
                position: Position {
                    state: PositionState::Verified,
                    net_contracts: Some(-7),
                    observed_us: Some(1_000_000),
                },
                strategies: vec![StrategyLots {
                    strategy: "alpha".into(),
                    target_contracts: Some(3),
                    ledger_contracts: -6,
                }],
                unallocated_contracts: -1,
                strategies_truncated: false,
                orders: vec![OrderObservation {
                    client_id: Some("9223372036854775806".into()),
                    public_id: None,
                    side: "BUY".into(),
                    potential_contracts: 3,
                    status: "pending_confirmation".into(),
                    unconfirmed: true,
                }],
                orders_truncated: false,
                decision_code: Some("local_order_pending".into()),
                decision_reason: Some("local FAK still reserves outstanding quantity".into()),
                decision_us: Some(1_230_000),
                place_backoff_ms: 200,
                cancel_backoff_ms: 0,
                reconciliation: Reconciliation::AwaitingOrderFacts,
                market: Some(MarketObservation {
                    epoch: 8,
                    generation: 7,
                    rules_generation: 6,
                    actions_known: 15,
                    actions_allowed: 2,
                    liveness_age_ms: Some(50),
                    liveness_deadline_us: Some(2_180_000),
                    bbo_usable: false,
                }),
            }],
        });
        let risk = ExecAccountRiskResampleEntry {
            ts_ms: 1230,
            venue: source.venue.clone(),
            equity_usdt: 0.0,
            long_notional_usdt: 0.0,
            short_notional_usdt: 0.0,
            net_notional_usdt: 0.0,
            gross_notional_usdt: 0.0,
            leverage: 0.0,
            cqg: Some(CqgExecRisk {
                funds_state: FundsState::Observed,
                funds_observed_us: Some(1_200_000),
                funds_currency: Some("EUR".into()),
                funds_fields: BTreeMap::from([
                    (
                        6,
                        FundField {
                            state: FundFieldState::Cleared,
                            value: None,
                        },
                    ),
                    (
                        7,
                        FundField {
                            state: FundFieldState::Failed,
                            value: None,
                        },
                    ),
                    (
                        8,
                        FundField {
                            state: FundFieldState::Value,
                            value: Some(0.0),
                        },
                    ),
                ]),
                funds_fields_truncated: false,
                usd_purchasing_power: None,
                usd_notionals: None,
            }),
        };
        Snapshot {
            source,
            state,
            risk,
        }
    }

    #[test]
    fn cqg_exec_state_and_risk_round_trip() {
        let frame = sample_frame();
        let bytes = frame.to_bytes().unwrap();
        let prior = codec()
            .serialize(&(
                &frame.source,
                frame.state.to_bytes().unwrap(),
                frame.risk.to_bytes().unwrap(),
            ))
            .unwrap();
        assert_eq!(bytes, prior);
        let decoded = Snapshot::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.source, frame.source);
        assert_eq!(decoded.state.cqg, frame.state.cqg);
        assert_eq!(decoded.risk.cqg, frame.risk.cqg);
        assert!(Snapshot::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        assert!(Snapshot::from_bytes(&[bytes.as_slice(), &[0]].concat()).is_err());

        let mut malformed = frame;
        malformed.state.cqg.as_mut().unwrap().contracts[0]
            .position
            .state = PositionState::Unknown;
        assert!(malformed.to_bytes().is_err());
    }

    #[test]
    fn cqg_exec_encode_timing() {
        use std::time::Instant;

        for (contracts, strategies, orders, name_width) in [
            (64, 4, 2, 24),
            (MAX_CONTRACTS, MAX_STRATEGIES, MAX_ORDERS, MAX_TEXT_BYTES),
        ] {
            let mut frame = sample_frame();
            let state = frame.state.cqg.as_mut().unwrap();
            let mut template = state.contracts.pop().unwrap();
            template.decision_reason = Some("x".repeat(MAX_REASON_BYTES));
            let strategy = template.strategies.pop().unwrap();
            template.strategies = (0..strategies)
                .map(|index| StrategyLots {
                    strategy: format!("{index:0>name_width$}"),
                    ..strategy.clone()
                })
                .collect();
            let order = template.orders.pop().unwrap();
            template.orders = (0..orders)
                .map(|index| OrderObservation {
                    client_id: Some((i64::MAX - index as i64).to_string()),
                    public_id: Some((i64::MAX - index as i64).to_string()),
                    ..order.clone()
                })
                .collect();
            state.contracts = (0..contracts)
                .map(|index| ContractObservation {
                    symbol: format!("GC{index:03}{}Z26", "X".repeat(name_width - 8)),
                    ..template.clone()
                })
                .collect();

            let bytes = frame.to_bytes().unwrap().len();
            assert!(bytes <= MAX_BYTES);
            let mut us = Vec::with_capacity(40);
            for _ in 0..40 {
                let start = Instant::now();
                let encoded = std::hint::black_box(&frame).to_bytes().unwrap();
                us.push(start.elapsed().as_micros());
                assert_eq!(encoded.len(), bytes);
            }
            us.sort_unstable();
            eprintln!(
                "CQG encode contracts={contracts} strategies_per_contract={strategies} orders_per_contract={orders} bytes={bytes} runs={} median_us={} p95_us={} max_us={}",
                us.len(),
                us[us.len() / 2],
                us[us.len() * 95 / 100 - 1],
                us[us.len() - 1],
            );
        }
    }
}
