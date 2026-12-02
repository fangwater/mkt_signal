use anyhow::{ensure, Context, Result};
use cqg::{
    contract::{is_listed_future, ContractKey, ContractRules, ExchangeMap, SessionContracts},
    proto::{
        metadata_2::{ContractMetadata, OpenCloseType, PositionTrackingType},
        order_2::{order, OrderEntitlementReport},
    },
};
use std::{
    collections::{HashMap, HashSet},
    env,
    time::Duration,
};

pub(crate) fn absence_grace_from_env() -> Result<Option<Duration>> {
    env::var("CQG_NOT_RECEIVED_GRACE_SECS")
        .ok()
        .map(|value| -> Result<_> {
            let seconds = value
                .parse::<u64>()
                .context("invalid CQG_NOT_RECEIVED_GRACE_SECS")?;
            ensure!(
                (1..=86400).contains(&seconds),
                "CQG absence grace outside 1–86400 seconds"
            );
            Ok(Duration::from_secs(seconds))
        })
        .transpose()
}

#[derive(Default)]
pub(crate) struct Contracts {
    pub ids: SessionContracts,
    pub observed: HashMap<u32, Option<ContractRules>>,
    pub subscribed: HashSet<u32>,
    pub allowed: HashMap<u32, bool>,
    pub eligible: HashSet<u32>,
    pub native_close: HashSet<u32>,
}

impl Contracts {
    pub fn bind(&mut self, metadata: &ContractMetadata, exchanges: &ExchangeMap) -> Result<()> {
        let id = metadata.contract_id;
        let deleted = metadata.deleted();
        if deleted {
            self.eligible.remove(&id);
            self.native_close.remove(&id);
            if self.observed.contains_key(&id) {
                return Ok(());
            }
        }
        let Some(exchange_id) = metadata.exchange_id else {
            // Keep historical price/identity evidence, but an unverified listing
            // cannot authorize another placement.
            self.eligible.remove(&id);
            self.native_close.remove(&id);
            return Ok(());
        };
        if exchanges.venue_for_id(exchange_id).is_err() {
            ensure!(
                !self.observed.get(&id).is_some_and(Option::is_some),
                "CQG contract moved between listing venues"
            );
            self.observed.insert(id, None);
            return Ok(());
        }
        if !is_listed_future(metadata) {
            self.observed.insert(id, None);
            return Ok(());
        }
        let historical = if deleted {
            let mut historical = metadata.clone();
            historical.deleted = Some(false);
            Some(historical)
        } else {
            None
        };
        let rules =
            ContractRules::from_metadata(historical.as_ref().unwrap_or(metadata), exchanges)?;
        self.ids.bind(id, rules.key.clone())?;
        self.observed.insert(id, Some(rules));
        let can_send = !deleted
            && !metadata.is_synthetic()
            && !metadata.speculation_type_required()
            && metadata.position_tracking == Some(PositionTrackingType::NetPosition as u32)
            && metadata.open_close_type.is_some_and(|value| {
                value == OpenCloseType::NotUsed as u32 || value == OpenCloseType::Optional as u32
            });
        if can_send {
            self.eligible.insert(id);
        } else {
            self.eligible.remove(&id);
        }
        if can_send && metadata.open_close_type == Some(OpenCloseType::Optional as u32) {
            self.native_close.insert(id);
        } else {
            self.native_close.remove(&id);
        }
        Ok(())
    }

    pub fn rules(&self, key: &ContractKey) -> Option<(u32, &ContractRules)> {
        let id = self.ids.contract_id(key)?;
        Some((id, self.observed.get(&id)?.as_ref()?))
    }
}

pub(crate) fn permits_fak(report: &OrderEntitlementReport) -> bool {
    report.order_entitlements.iter().any(|item| {
        item.order_type == order::OrderType::Lmt as u32
            && item.duration == order::Duration::Fak as u32
            && item.exec_instruction == order::ExecInstruction::None as u32
            && !item.is_synthetic
            && !item.algo_strategy_required()
    })
}
