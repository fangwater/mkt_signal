//! Configuration shared by independent CQG WebAPI connections.

use crate::{
    contract::{ExchangeListing, ExchangeMap},
    proto::web_api_2::ClientMsg,
    session::{self, Credentials},
};
use anyhow::{ensure, Context, Result};
use std::env;
use symbol_utils::TradingVenue;

pub struct Config {
    pub url: String,
    pub logon: ClientMsg,
    pub account: i32,
    pub namespace: String,
    pub venue: TradingVenue,
    pub exchange_id: i32,
    pub exchanges: ExchangeMap,
}

impl Config {
    pub fn from_env(venue: TradingVenue) -> Result<Self> {
        let required = |name| env::var(name).with_context(|| format!("missing {name}"));
        let ConnectionConfig {
            url,
            namespace,
            logon,
        } = ConnectionConfig::from_env()?;
        let account = account_id_from_env()?;
        let exchange_id = required("CQG_EXCHANGE_ID")?
            .parse()
            .context("invalid CQG_EXCHANGE_ID")?;
        let exchanges = ExchangeMap::new([ExchangeListing {
            exchange_id,
            abbreviation: required("CQG_EXCHANGE_ABBREVIATION")?,
            venue,
        }])?;
        Ok(Self {
            url,
            namespace,
            logon,
            account,
            venue,
            exchange_id,
            exchanges,
        })
    }
}

pub fn account_id_from_env() -> Result<i32> {
    let account: i32 = env::var("CQG_ACCOUNT_ID")
        .context("missing CQG_ACCOUNT_ID")?
        .parse()
        .context("invalid CQG_ACCOUNT_ID")?;
    ensure!(account > 0, "CQG_ACCOUNT_ID must be positive");
    Ok(account)
}

pub struct ConnectionConfig {
    pub url: String,
    pub logon: ClientMsg,
    pub namespace: String,
}

impl ConnectionConfig {
    pub fn from_env() -> Result<Self> {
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
        Ok(Self {
            url,
            namespace,
            logon,
        })
    }
}
