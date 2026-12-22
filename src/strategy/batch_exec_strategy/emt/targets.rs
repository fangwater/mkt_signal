//! Manager targets from Redis, and the saved attribution of positions.

use super::*;
use crate::pre_trade::{
    batch_exec_config::{
        validate_config_strategy_name, BatchExecRedisValue, POSITION_LEDGER_KEY, STRATEGY_NAMES_KEY,
    },
    batch_exec_reload_notify::BatchExecReloadNotify,
    exec_position_ledger::ExecPositionLedger,
};
use crate::strategy::pov::ExecAlgorithm;
use runtime_common::redis_client::RedisClient;
use serde::Deserialize;
use std::collections::BTreeSet;

/// The fields of a Batch document that apply here.
#[derive(Debug, Deserialize)]
struct Fields {
    targets: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    algorithm: ExecAlgorithm,
    #[serde(default = "paced::default_minutes")]
    twap_minutes: u32,
    #[serde(default)]
    updated_at_us: Option<i64>,
    /// ETFs whose target is reached by creation and redemption.
    #[serde(default)]
    convert: Vec<String>,
    #[serde(default)]
    symbol_overrides: serde_json::Map<String, serde_json::Value>,
}
#[derive(Debug, PartialEq)]
pub(super) struct Document {
    pub(super) revision: Option<i64>,
    pub(super) targets: BTreeMap<String, i64>,
    /// `None` takes at once.
    pub(super) minutes: Option<i64>,
    pub(super) convert: Vec<Key>,
}

/// Rejects a document as a whole: half a basket is worse than none.
pub(super) fn parse(raw: &str, desk: &Desk) -> Result<Document> {
    let fields: Fields = serde_json::from_str(raw)?;
    ensure!(
        fields.symbol_overrides.is_empty(),
        "symbol_overrides are not supported"
    );
    ensure!(
        fields.updated_at_us.is_none_or(|at| at > 0),
        "invalid updated_at_us"
    );
    let minutes = match fields.algorithm {
        ExecAlgorithm::Batch => None,
        ExecAlgorithm::PacedTwap => {
            ensure!(fields.twap_minutes > 0, "twap_minutes must be positive");
            Some(i64::from(fields.twap_minutes))
        }
        other => anyhow::bail!("algorithm {other:?} is not supported"),
    };
    let mut targets = BTreeMap::new();
    for (symbol, value) in fields.targets {
        let key = security(&symbol)?;
        ensure!(
            desk.account().rules(key).is_some(),
            "{symbol} is not in {}",
            plan::PATH
        );
        let shares = BatchExecRedisValue::whole_units(value)
            .with_context(|| format!("target of {symbol}"))?;
        ensure!(shares >= 0, "{symbol} cannot be sold short");
        targets.insert(symbol, shares);
    }
    let mut convert = Vec::new();
    for symbol in fields.convert {
        let key = security(&symbol)?;
        ensure!(desk.basket(key).is_some(), "{symbol} is not an ETF here");
        ensure!(targets.contains_key(&symbol), "{symbol} has no target");
        ensure!(!convert.contains(&key), "{symbol} is listed twice");
        convert.push(key);
    }
    Ok(Document {
        revision: fields.updated_at_us,
        targets,
        minutes,
        convert,
    })
}

pub(super) async fn reload(settings: RedisSettings, interval: Duration) -> Result<()> {
    // The universe is known once the baskets are.
    while !with_state(|state| state.started).unwrap_or(false) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let notify = BatchExecReloadNotify::try_open();
    let mut client = None;
    let mut initialized = false;
    let mut timer = tokio::time::interval(interval);
    let mut notification = tokio::time::interval(Duration::from_millis(100));
    let mut checkpoint = tokio::time::interval(Duration::from_secs(1));
    for clock in [&mut timer, &mut notification, &mut checkpoint] {
        clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    }
    loop {
        let save = tokio::select! {
            _ = timer.tick() => false,
            _ = checkpoint.tick(), if initialized => true,
            _ = notification.tick() => {
                if notify.as_ref().and_then(BatchExecReloadNotify::drain).is_none() {
                    continue;
                }
                false
            }
        };
        if client.is_none() {
            match RedisClient::connect(settings.clone()).await {
                Ok(connected) => client = Some(connected),
                Err(error) => {
                    warn!("EMT Redis connection failed: {error:#}");
                    continue;
                }
            }
        }
        let client = client.as_mut().expect("Redis client present");
        let result = if save {
            save_ledger(client).await
        } else {
            load(client, &mut initialized).await
        };
        if let Err(error) = result {
            warn!("EMT Redis access failed: {error:#}");
        }
    }
}

async fn save_ledger(client: &mut RedisClient) -> Result<()> {
    let unsaved = with_state(|state| state.exec.unsaved_ledger()).flatten();
    if let Some((generation, ledger)) = unsaved {
        client.set_json(POSITION_LEDGER_KEY, &ledger).await?;
        with_state(|state| state.exec.saved = generation);
    }
    Ok(())
}

async fn load(client: &mut RedisClient, initialized: &mut bool) -> Result<()> {
    if !*initialized {
        let saved: Option<ExecPositionLedger> = client.get_json(POSITION_LEDGER_KEY).await?;
        if let Some(saved) = saved {
            let ledgers = saved.into_lots(|symbol| security(symbol).map(|_| ()))?;
            with_state(|state| {
                for (symbol, ledger) in ledgers {
                    // A security outside the universe keeps its attribution.
                    let lane = state.exec.contracts.entry(symbol).or_default();
                    lane.ledger = ledger;
                    if let Some(net) = lane.position.net {
                        lane.ledger_fault |= lane.ledger.reconcile(net).is_err();
                    }
                }
            });
        }
        *initialized = true;
    }
    let names: Option<BTreeSet<String>> = client.get_json(STRATEGY_NAMES_KEY).await?;
    for name in names.unwrap_or_default() {
        validate_config_strategy_name(&name)?;
        let key = BatchExecConfigReloader::redis_key(&name);
        let Some(raw) = client.get_string(&key).await? else {
            warn!("EMT target key {key} is missing; keeping its targets");
            continue;
        };
        let document = with_state(|state| {
            let document = with_port(|port| parse(&raw, &port.desk))?;
            state.import(name, document);
            anyhow::Ok(())
        });
        if let Some(Err(error)) = document {
            warn!("EMT target document {key} rejected: {error:#}");
        }
    }
    Ok(())
}
