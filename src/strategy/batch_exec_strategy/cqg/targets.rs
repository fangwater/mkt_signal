use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use cqg::contract::ContractKey;
use log::warn;
use order_common::TradingVenue;
use runtime_common::{
    redis_client::{RedisClient, RedisSettings},
    time_util::get_timestamp_us,
};

use crate::pre_trade::{
    batch_exec_config::{
        validate_config_strategy_name, BatchExecConfigReloader, BatchExecRedisValue,
        UnsupportedCqgAlgorithm, POSITION_LEDGER_KEY, STRATEGY_NAMES_KEY,
    },
    batch_exec_reload_notify::BatchExecReloadNotify,
    exec_position_ledger::ExecPositionLedger,
    manager_market_rules::{cqg_market_rule, ManagerMarketRulesReloader},
};

use super::with_exec;

pub(super) async fn reload_manager(
    venue: TradingVenue,
    settings: RedisSettings,
    interval: Duration,
) -> Result<()> {
    let notify = BatchExecReloadNotify::try_open();
    let mut timer = tokio::time::interval(interval);
    let mut rules = None;
    let mut client = None;
    let mut initialized = false;
    let mut notification_clock = tokio::time::interval(Duration::from_millis(100));
    let mut checkpoint_clock = tokio::time::interval(Duration::from_secs(1));
    for clock in [&mut timer, &mut notification_clock, &mut checkpoint_clock] {
        clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    }
    loop {
        tokio::select! {
            _ = timer.tick() => {}
            _ = checkpoint_clock.tick(), if initialized => {
                if let Some(client) = &mut client {
                    save_ledger(client).await;
                }
                continue;
            }
            _ = notification_clock.tick() => {
                if notify.as_ref().and_then(BatchExecReloadNotify::drain).is_none() {
                    continue;
                }
            }
        }
        if rules.is_none() {
            match ManagerMarketRulesReloader::connect(settings.clone(), venue).await {
                Ok(reloader) => rules = Some(reloader),
                Err(_) => warn!("CQG Manager rules connection unavailable"),
            }
        }
        if let Some(reloader) = &mut rules {
            if let Err(error) = reloader.reload().await {
                warn!("CQG Manager rules refresh failed: {error:#}");
            }
        }
        if client.is_none() {
            match RedisClient::connect(settings.clone()).await {
                Ok(connected) => client = Some(connected),
                Err(_) => {
                    warn!("CQG Manager targets connection unavailable");
                    continue;
                }
            }
        }
        let client = client.as_mut().expect("Redis client present");
        if !initialized {
            match client
                .get_json::<serde_json::Value>(POSITION_LEDGER_KEY)
                .await
            {
                Ok(saved) => {
                    if let Some(saved) = saved {
                        let ledger =
                            serde_json::from_value::<ExecPositionLedger>(saved)?.into_cqg(venue)?;
                        with_exec(|exec| {
                            for (symbol, ledger) in ledger {
                                // Positions may already have arrived while Redis was connecting.
                                let state = exec.contracts.entry(symbol.clone()).or_default();
                                state.ledger = ledger;
                                if let Some(net) = state.position.net {
                                    if let Err(error) = state.ledger.reconcile(net) {
                                        state.ledger_fault = true;
                                        warn!("CQG saved ledger cannot reconcile symbol={symbol} error={error:#}");
                                    }
                                }
                            }
                        });
                    }
                }
                Err(error) => {
                    warn!("CQG ledger read failed: {error:#}");
                    continue;
                }
            }
        }
        if !reload_targets(client, venue, initialized).await? {
            continue;
        }
        initialized = true;
    }
}

async fn save_ledger(client: &mut RedisClient) {
    let snapshot = with_exec(|exec| {
        (exec.generation != exec.saved).then(|| {
            (
                exec.generation,
                ExecPositionLedger::from_cqg(
                    exec.contracts
                        .iter()
                        .map(|(symbol, state)| (symbol.as_str(), &state.ledger)),
                    get_timestamp_us(),
                ),
            )
        })
    })
    .flatten();
    if let Some((generation, ledger)) = snapshot {
        match client.set_json(POSITION_LEDGER_KEY, &ledger).await {
            Ok(()) => {
                with_exec(|exec| exec.saved = generation);
            }
            Err(error) => warn!("CQG Redis position snapshot write failed: {error:#}"),
        }
    }
}

async fn reload_targets(
    client: &mut RedisClient,
    venue: TradingVenue,
    initialized: bool,
) -> Result<bool> {
    let names = match client
        .get_json::<BTreeSet<String>>(STRATEGY_NAMES_KEY)
        .await
    {
        Ok(names) => names.unwrap_or_default(),
        Err(error) => {
            warn!("CQG Manager target index read failed: {error:#}");
            return Ok(false);
        }
    };
    match client
        .get_json::<BTreeSet<String>>("chase_exec:strategy_names")
        .await
    {
        Ok(Some(chase)) if !chase.is_empty() => {
            if !initialized {
                anyhow::bail!("CQG supports only Batch/taker; Chase index is nonempty");
            }
            warn!("CQG ignored unsupported Chase configuration");
        }
        Ok(_) => {}
        Err(error) => {
            warn!("CQG Manager Chase index read failed: {error:#}");
            return Ok(false);
        }
    }
    let mut documents = Vec::new();
    for name in names {
        if let Err(error) = validate_strategy_name(&name) {
            warn!("CQG Manager strategy name rejected name={name} error={error:#}");
            continue;
        }
        let key = BatchExecConfigReloader::redis_key(&name);
        let raw = match client.get_string(&key).await {
            Ok(Some(value)) => value,
            Ok(None) => {
                warn!("CQG Manager key missing key={key}; retaining standing targets");
                continue;
            }
            Err(error) => {
                warn!("CQG Manager target read failed key={key} error={error:#}");
                return Ok(false);
            }
        };
        if let Some((revision, targets)) =
            load_document(venue, &key, &raw, initialized, |symbol| {
                cqg_market_rule(venue, symbol).is_some()
            })?
        {
            documents.push((name, revision, targets));
        }
    }
    with_exec(|exec| exec.import_targets(documents));
    Ok(true)
}

fn validate_strategy_name(name: &str) -> Result<()> {
    validate_config_strategy_name(name)?;
    ensure!(
        cn_futures_target::valid_id(name),
        "CQG strategy name exceeds shared ledger limits"
    );
    Ok(())
}

type TargetDocument = (Option<i64>, BTreeMap<String, i64>);

pub(super) fn load_document(
    venue: TradingVenue,
    key: &str,
    raw: &str,
    initialized: bool,
    is_known: impl Fn(&str) -> bool,
) -> Result<Option<TargetDocument>> {
    match serde_json::from_str(raw)
        .map_err(anyhow::Error::from)
        .and_then(|value| parse_targets(venue, key, value, is_known))
    {
        Ok(document) => Ok(Some(document)),
        Err(error) if !initialized && error.is::<UnsupportedCqgAlgorithm>() => {
            Err(error).with_context(|| format!("CQG startup config {key}"))
        }
        Err(error) => {
            warn!("CQG Manager config rejected key={key} error={error:#}");
            Ok(None)
        }
    }
}

pub(super) fn parse_targets(
    venue: TradingVenue,
    key: &str,
    value: serde_json::Value,
    is_known: impl Fn(&str) -> bool,
) -> Result<TargetDocument> {
    let (payload, rows) = BatchExecRedisValue::cqg_redis_document(value)?;
    let mut targets = BTreeMap::new();
    for (symbol, value) in rows {
        let row = (|| -> Result<i64> {
            if symbol.contains(':') {
                let qualified: ContractKey = symbol.parse()?;
                ensure!(
                    qualified.venue() == venue,
                    "contract belongs to a different listing"
                );
                anyhow::bail!("expected native symbol within the venue scope");
            }
            ContractKey::new(venue, &symbol)?;
            ensure!(is_known(&symbol), "unknown CQG contract");
            BatchExecRedisValue::cqg_redis_contracts(value)
        })();
        match row {
            Ok(qty) => {
                targets.insert(symbol, qty);
            }
            Err(error) => {
                warn!("CQG Manager target rejected key={key} symbol={symbol} error={error:#}")
            }
        }
    }
    Ok((payload.updated_at_us, targets))
}
