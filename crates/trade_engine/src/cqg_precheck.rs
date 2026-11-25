use anyhow::{ensure, Context, Result};
use cqg::{
    contract::{ContractKey, ContractRules, ExchangeListing, ExchangeMap, SessionContracts},
    proto::{
        metadata_2::{ContractMetadata, OpenCloseType, PositionTrackingType},
        order_2::{order, OrderEntitlementReport},
        web_api_2::ClientMsg,
    },
    session::{self, Credentials},
};
use std::{
    collections::{HashMap, HashSet},
    env,
    time::Duration,
};
use symbol_utils::TradingVenue;

pub(crate) struct Config {
    pub url: String,
    pub logon: ClientMsg,
    pub account: i32,
    pub namespace: String,
    pub venue: TradingVenue,
    pub exchange_id: i32,
    pub exchanges: ExchangeMap,
    pub absence_grace: Option<Duration>,
}

impl Config {
    pub fn from_env(venue: TradingVenue) -> Result<Self> {
        let required = |name| env::var(name).with_context(|| format!("missing {name}"));
        let namespace = required("IPC_NAMESPACE")?;
        ensure!(!namespace.trim().is_empty(), "empty IPC_NAMESPACE");
        let url = required("CQG_WSS_URL")?;
        let endpoint = url::Url::parse(&url).map_err(|_| anyhow::anyhow!("invalid CQG_WSS_URL"))?;
        ensure!(
            endpoint.scheme() == "wss"
                && endpoint.host().is_some()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.fragment().is_none()
                && endpoint.query().is_none(),
            "CQG_WSS_URL must be a WSS endpoint without embedded credentials or query"
        );
        let account: i32 = required("CQG_ACCOUNT_ID")?
            .parse()
            .context("invalid CQG_ACCOUNT_ID")?;
        ensure!(account > 0, "CQG_ACCOUNT_ID must be positive");
        let exchange_id = required("CQG_EXCHANGE_ID")?
            .parse()
            .context("invalid CQG_EXCHANGE_ID")?;
        let exchanges = ExchangeMap::new([ExchangeListing {
            exchange_id,
            abbreviation: required("CQG_EXCHANGE_ABBREVIATION")?,
            venue,
        }])?;
        let token = env::var("CQG_ACCESS_TOKEN").ok();
        let username = env::var("CQG_USERNAME").ok();
        let password = env::var("CQG_PASSWORD").ok();
        let otp = env::var("CQG_ONE_TIME_PASSWORD").ok();
        let app_id = env::var("CQG_CLIENT_APP_ID").ok();
        let label = env::var("CQG_PRIVATE_LABEL").ok();
        let logon = if let Some(token) = &token {
            ensure!(
                username.is_none() && password.is_none() && otp.is_none(),
                "CQG access token and password credentials are mutually exclusive"
            );
            session::logon(Credentials::AccessToken(token), env!("CARGO_PKG_VERSION"))?
        } else {
            session::logon(
                Credentials::Password {
                    username: username.as_deref().context("missing CQG_USERNAME")?,
                    password: password.as_deref().context("missing CQG_PASSWORD")?,
                    one_time_password: otp.as_deref(),
                    client_app_id: app_id.as_deref().context("missing CQG_CLIENT_APP_ID")?,
                    private_label: label.as_deref(),
                },
                env!("CARGO_PKG_VERSION"),
            )?
        };
        let absence_grace = env::var("CQG_NOT_RECEIVED_GRACE_SECS")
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
            .transpose()?;
        Ok(Self {
            url,
            namespace,
            logon,
            account,
            venue,
            exchange_id,
            exchanges,
            absence_grace,
        })
    }
}

#[derive(Default)]
pub(crate) struct Contracts {
    pub ids: SessionContracts,
    pub observed: HashMap<u32, Option<ContractRules>>,
    pub subscribed: HashSet<u32>,
    pub allowed: HashMap<u32, bool>,
    pub eligible: HashSet<u32>,
}

impl Contracts {
    pub fn bind(&mut self, metadata: &ContractMetadata, exchanges: &ExchangeMap) -> Result<()> {
        let id = metadata.contract_id;
        let deleted = metadata.deleted();
        if deleted {
            self.eligible.remove(&id);
            if self.observed.contains_key(&id) {
                return Ok(());
            }
        }
        let Some(exchange_id) = metadata.exchange_id else {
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
        if !metadata.cfi_code.starts_with('F')
            || metadata.strategy_definition.is_some()
            || metadata.is_user_defined_instrument()
        {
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
