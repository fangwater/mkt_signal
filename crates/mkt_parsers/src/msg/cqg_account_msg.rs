//! CQG account observations carried by the BasicAccountEvent envelope.

use super::basic_account_msg::{
    split_basic_account_event, BasicAccountEventMsg, BasicAccountEventType, BasicAccountScope,
};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use serde::{de, Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CqgAccountMsg {
    pub account_id: i32,
    /// Independently logged-on monitor publisher epoch.
    pub epoch: String,
    /// Increases across both scopes within this epoch.
    pub sequence: u64,
    pub observed_us: i64,
    #[serde(flatten)]
    pub event: CqgAccountEvent,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "scope", content = "update", rename_all = "snake_case")]
pub enum CqgAccountEvent {
    Positions(CqgPositionUpdate),
    AccountSummary(CqgSummaryUpdate),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CqgPositionUpdate {
    Invalidated,
    SnapshotBegin {
        venue: String,
    },
    SnapshotRow {
        contract: String,
        net_contracts: i64,
    },
    SnapshotComplete {
        missing_is_zero: bool,
    },
    Delta {
        contract: String,
        net_contracts: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CqgSummaryUpdate {
    Invalidated,
    Snapshot { summary: Option<CqgAccountSummary> },
    Delta { summary: CqgAccountSummary },
    Deleted,
}

/// Materialized fields of the current CQG summary. A missing currency means
/// that amounts have no proven currency and cannot be used as money.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CqgAccountSummary {
    pub currency: Option<String>,
    /// CQG AccountSummaryStatus field numbers. Missing entries are unknown.
    #[serde(deserialize_with = "deserialize_summary_fields")]
    pub fields: BTreeMap<u32, CqgSummaryField>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", content = "value", rename_all = "snake_case")]
pub enum CqgSummaryField {
    Value(f64),
    Cleared,
    Failed,
}

fn deserialize_summary_fields<'de, D: Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<u32, CqgSummaryField>, D::Error> {
    // Tagged events buffer the payload, so JSON object keys arrive as strings.
    BTreeMap::<String, CqgSummaryField>::deserialize(decoder)?
        .into_iter()
        .map(|(key, value)| Ok((key.parse().map_err(de::Error::custom)?, value)))
        .collect()
}

impl CqgAccountMsg {
    pub fn to_bytes(&self) -> Result<Bytes> {
        Ok(BasicAccountEventMsg::create(
            BasicAccountEventType::CqgAccount,
            BasicAccountScope::Unknown,
            serde_json::to_vec(self)?.into(),
        )
        .to_bytes())
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (event_type, scope, payload) =
            split_basic_account_event(bytes).context("invalid CQG account envelope")?;
        ensure!(
            event_type == BasicAccountEventType::CqgAccount && scope == BasicAccountScope::Unknown,
            "unexpected CQG account event type or scope"
        );
        Ok(serde_json::from_slice(payload)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_event_round_trip_preserves_exact_contract_counts_and_currency_states() {
        let events = [
            CqgAccountEvent::Positions(CqgPositionUpdate::Delta {
                contract: "CME:EPZ26".into(),
                net_contracts: -9_007_199_254_740_993,
            }),
            CqgAccountEvent::Positions(CqgPositionUpdate::SnapshotComplete {
                missing_is_zero: false,
            }),
            CqgAccountEvent::AccountSummary(CqgSummaryUpdate::Snapshot {
                summary: Some(CqgAccountSummary {
                    currency: Some("EUR".into()),
                    fields: BTreeMap::from([
                        (6, CqgSummaryField::Value(125.25)),
                        (8, CqgSummaryField::Failed),
                        (9, CqgSummaryField::Cleared),
                    ]),
                }),
            }),
            CqgAccountEvent::AccountSummary(CqgSummaryUpdate::Deleted),
        ];
        for (index, event) in events.into_iter().enumerate() {
            let msg = CqgAccountMsg {
                account_id: 9,
                epoch: "test".into(),
                sequence: index as u64 + 1,
                observed_us: 1_765_000_000_000_000,
                event,
            };
            let mut wire = msg.to_bytes().unwrap().to_vec();
            assert_eq!(&wire[..4], &4022_u32.to_le_bytes());
            assert!(CqgAccountMsg::from_bytes(&wire[..wire.len() - 1]).is_err());
            wire.resize(16_384, 0);
            assert_eq!(CqgAccountMsg::from_bytes(&wire).unwrap(), msg);
            wire[..4].copy_from_slice(&4021_u32.to_le_bytes());
            assert!(CqgAccountMsg::from_bytes(&wire).is_err());
        }
    }
}
