use anyhow::{ensure, Context, Result};
use cqg::{
    contract::{is_listed_future, ContractKey, ExchangeMap, SessionContracts},
    decimal::DecimalValue,
    proto::{
        metadata_2::ContractMetadata,
        trade_routing_2::{AccountSummaryStatus, PositionStatus},
    },
    trade_session::summary_field as field,
};
use mkt_parsers::msg::cqg_account_msg::{
    CqgAccountSummary, CqgSummaryField as Field, CqgSummaryUpdate,
};
use std::collections::{BTreeMap, HashSet};

const MAX_EARLY_UPDATES: usize = 4096;

struct Lot {
    qty: Option<DecimalValue>,
    is_short: bool,
}

#[derive(Default)]
pub(super) struct Positions {
    lots: BTreeMap<u32, BTreeMap<i32, Lot>>,
    early: Vec<(u32, Vec<(i32, Lot)>)>,
    early_lots: usize,
    contracts: SessionContracts,
    outside_scope: HashSet<u32>,
}

impl Positions {
    pub fn metadata(&mut self, metadata: &ContractMetadata, exchanges: &ExchangeMap) -> Result<()> {
        let Some(exchange_id) = metadata.exchange_id else {
            return Ok(());
        };
        let id = metadata.contract_id;
        if metadata.deleted() && self.knows(id) {
            return Ok(());
        }
        if exchanges.venue_for_id(exchange_id).is_err() || !is_listed_future(metadata) {
            ensure!(
                self.contracts.key(id).is_none(),
                "CQG contract left the position scope within the session"
            );
            self.outside_scope.insert(id);
            self.lots.remove(&id);
        } else {
            ensure!(
                !self.outside_scope.contains(&id),
                "CQG contract entered the position scope with a reused ID"
            );
            self.contracts
                .bind(id, ContractKey::from_metadata(metadata, exchanges)?)?;
        }
        Ok(())
    }

    pub fn knows(&self, id: u32) -> bool {
        self.outside_scope.contains(&id) || self.contracts.key(id).is_some()
    }

    pub fn missing_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.lots.keys().copied().filter(|id| !self.knows(*id))
    }

    pub fn ingest(&mut self, status: &PositionStatus, scope_complete: bool) -> Result<()> {
        ensure!(
            !scope_complete || !status.is_snapshot(),
            "unexpected CQG position snapshot after completion"
        );
        if self.outside_scope.contains(&status.contract_id) {
            return Ok(());
        }
        let updates: Vec<_> = status
            .open_positions
            .iter()
            .map(|lot| {
                (
                    lot.id,
                    Lot {
                        qty: DecimalValue::from_optional(lot.qty.as_ref()),
                        is_short: lot.is_short,
                    },
                )
            })
            .collect();
        if scope_complete || status.is_snapshot() {
            self.apply(status.contract_id, updates);
        } else {
            self.early_lots += updates.len().max(1);
            ensure!(
                self.early_lots <= MAX_EARLY_UPDATES,
                "CQG early position updates overflow"
            );
            self.early.push((status.contract_id, updates));
        }
        Ok(())
    }

    pub fn finish_snapshot(&mut self) {
        for (id, updates) in std::mem::take(&mut self.early) {
            self.apply(id, updates);
        }
        self.early_lots = 0;
    }

    fn apply(&mut self, id: u32, updates: Vec<(i32, Lot)>) {
        if self.outside_scope.contains(&id) {
            return;
        }
        let lots = self.lots.entry(id).or_default();
        for (id, update) in updates {
            if update.qty.is_some_and(|qty| qty.significand == 0) {
                lots.remove(&id);
            } else {
                let lot = lots.entry(id).or_insert(Lot {
                    qty: None,
                    is_short: update.is_short,
                });
                lot.qty = update.qty.or(lot.qty);
                lot.is_short = update.is_short;
            }
        }
    }

    /// Called only when every observed contract has known metadata.
    pub fn net(&self) -> Result<BTreeMap<String, i64>> {
        self.lots
            .iter()
            .filter_map(|(&id, lots)| self.contracts.key(id).map(|key| (key, lots)))
            .map(|(key, lots)| {
                let net = lots.values().try_fold(0_i128, |net, lot| {
                    let qty = i128::from(
                        lot.qty
                            .context("CQG open position missing qty")?
                            .to_contract_count()?,
                    );
                    Ok::<_, anyhow::Error>(if lot.is_short { net - qty } else { net + qty })
                })?;
                let qty = i64::try_from(net)
                    .with_context(|| format!("CQG net position out of i64 range for {key}"))?;
                Ok((key.to_string(), qty))
            })
            .collect()
    }
}

#[derive(Default)]
pub(super) struct Summary {
    current: Option<CqgAccountSummary>,
    early: Vec<AccountSummaryStatus>,
}

impl Summary {
    pub fn ingest(&mut self, status: AccountSummaryStatus, scope_complete: bool) -> Result<()> {
        ensure!(
            !scope_complete || !status.is_snapshot(),
            "unexpected CQG account summary snapshot after completion"
        );
        if scope_complete || status.is_snapshot() {
            self.apply(status);
        } else {
            ensure!(
                self.early.len() < MAX_EARLY_UPDATES,
                "CQG early summary updates overflow"
            );
            self.early.push(status);
        }
        Ok(())
    }

    pub fn finish_snapshot(&mut self) {
        for status in std::mem::take(&mut self.early) {
            self.apply(status);
        }
    }

    pub fn snapshot(&self) -> CqgSummaryUpdate {
        CqgSummaryUpdate::Snapshot {
            summary: self.current.clone(),
        }
    }

    pub fn delta(&self) -> CqgSummaryUpdate {
        match &self.current {
            Some(summary) => CqgSummaryUpdate::Delta {
                summary: summary.clone(),
            },
            None => CqgSummaryUpdate::Deleted,
        }
    }

    fn apply(&mut self, status: AccountSummaryStatus) {
        if status.deleted() {
            self.current = None;
            return;
        }
        let summary = self.current.get_or_insert_with(|| CqgAccountSummary {
            currency: None,
            fields: BTreeMap::new(),
        });
        let has_currency = status.currency.is_some()
            || status.cleared_fields.contains(&field::CURRENCY)
            || status.failed_fields.contains(&field::CURRENCY);
        let currency = status
            .currency
            .filter(|code| !code.trim().is_empty())
            .filter(|_| {
                !status.cleared_fields.contains(&field::CURRENCY)
                    && !status.failed_fields.contains(&field::CURRENCY)
            });
        if has_currency && summary.currency != currency {
            summary.currency = currency;
            summary.fields.clear();
        }
        if status.failed_fields.contains(&field::CURRENCY) {
            summary.fields.insert(field::CURRENCY, Field::Failed);
        } else if status.cleared_fields.contains(&field::CURRENCY) {
            summary.fields.insert(field::CURRENCY, Field::Cleared);
        } else if has_currency {
            summary.fields.remove(&field::CURRENCY);
        }
        for (id, value) in [
            (field::TOTAL_MARGIN, status.total_margin),
            (field::POSITION_MARGIN, status.position_margin),
            (field::PURCHASING_POWER, status.purchasing_power),
            (field::OTE, status.ote),
            (field::CURRENT_BALANCE, status.current_balance),
            (field::CASH_RESERVE, status.cash_reserve),
        ] {
            if status.failed_fields.contains(&id) {
                summary.fields.insert(id, Field::Failed);
            } else if status.cleared_fields.contains(&id) {
                summary.fields.insert(id, Field::Cleared);
            } else if let Some(value) = value {
                let state = if value.is_finite() {
                    Field::Value(value)
                } else {
                    Field::Failed
                };
                summary.fields.insert(id, state);
            }
        }
    }
}
