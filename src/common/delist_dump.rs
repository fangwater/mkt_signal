//! Position-aware FR delist candidates and atomic Redis open-to-dump updates.

use anyhow::{bail, Context, Result};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use signal_common::delist_close::{self, DelistDumpEntry, DelistDumpList};
use std::collections::{BTreeMap, BTreeSet};

use crate::common::delist_accounts::{
    matched_symbols, redis_keys, AccountHitEvent, AccountSpec, RedisSite,
};
use crate::common::delist_risk::{normalize_symbol, RiskQueryResponse};
use crate::common::delist_snapshot::SnapshotClient;

/// Both venue legs below this notional are dust for symbol removal and flattening.
pub const POSITION_REMOVAL_THRESHOLD_USDT: f64 = 1.0;

#[derive(Debug, Clone, Serialize)]
pub struct PositionDumpCandidate {
    pub account_slug: String,
    pub exchange: String,
    pub redis_site: String,
    pub symbol: String,
    pub event: AccountHitEvent,
    pub snapshot_ms: i64,
    pub open_usdt: f64,
    pub hedge_usdt: f64,
    pub impacted_position_usdt: f64,
    pub threshold_usdt: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delist_utc: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct PositionCloseStatus {
    pub account_slug: String,
    pub symbol: String,
    pub snapshot_ms: i64,
    pub open_usdt: f64,
    pub hedge_usdt: f64,
    pub in_dump: bool,
    pub closed: bool,
    pub threshold_usdt: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RedisDumpChange {
    pub key: String,
    pub before_count: usize,
    pub after_count: usize,
    pub added_count: usize,
    pub removed_count: usize,
}

#[derive(Debug, Clone)]
pub struct RedisDumpPlan {
    mutations: Vec<RedisMutation>,
    pub changes: Vec<RedisDumpChange>,
}

#[derive(Debug, Clone)]
struct RedisMutation {
    key: String,
    expected: Option<String>,
    replacement: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DashboardSnapshot {
    entries: Vec<DashboardEntry>,
}

#[derive(Debug, Deserialize)]
struct DashboardEntry {
    channel: String,
    entry: Value,
}

#[derive(Debug, Clone, Copy)]
struct PositionRow {
    snapshot_ms: i64,
    open_usdt: f64,
    hedge_usdt: f64,
    has_unpriced_position: bool,
}

pub async fn position_dump_candidates(
    snapshots: &SnapshotClient,
    accounts: &[AccountSpec],
    risk: &RiskQueryResponse,
    threshold_usdt: f64,
    max_snapshot_age_ms: i64,
    ordinary_dump: &BTreeMap<String, BTreeSet<String>>,
) -> (Vec<PositionDumpCandidate>, Vec<String>) {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut candidates = Vec::new();
    let mut errors = Vec::new();

    let scans = accounts
        .iter()
        .filter(|spec| {
            spec.kind == "funding_rate"
                && matches!(
                    spec.exchange.as_str(),
                    "binance" | "bitget" | "gate" | "bybit"
                )
                && matches!(spec.site, RedisSite::Jp | RedisSite::Sg)
        })
        .filter_map(|spec| {
            let bucket = risk.exchanges.get(&spec.exchange)?;
            let (_keys, venues) = redis_keys(spec);
            let events: Vec<_> = bucket
                .items
                .iter()
                .filter(|event| {
                    venues.iter().any(|venue| venue == &event.venue)
                        && matches!(event.action.as_str(), "delist" | "disable_open")
                        && matches!(event.status.as_str(), "upcoming" | "due")
                        && !event.utc.is_empty()
                })
                .collect();
            (!events.is_empty()).then_some((spec, events))
        });
    let snapshots = join_all(scans.map(|(spec, events)| async move {
        (spec, events, fetch_snapshot(snapshots, &spec.slug).await)
    }))
    .await;

    for (spec, actionable_events, snapshot) in snapshots {
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(err) => {
                errors.push(format!("{}: {err:#}", spec.slug));
                continue;
            }
        };
        let Some((snapshot_ms, positions)) = positions_from_snapshot(&snapshot) else {
            errors.push(format!("{}: pre_trade_exposure missing", spec.slug));
            continue;
        };
        let age_ms = now_ms.saturating_sub(snapshot_ms);
        if age_ms.unsigned_abs() > max_snapshot_age_ms.max(0) as u64 {
            errors.push(format!(
                "{}: stale position snapshot clock_offset_ms={age_ms}",
                spec.slug
            ));
            continue;
        }
        let mut position_symbols = positions.keys().cloned().collect::<BTreeSet<_>>();
        if let Some(symbols) = ordinary_dump.get(&spec.slug) {
            position_symbols.extend(symbols.iter().cloned());
        }
        let mut events_by_symbol: BTreeMap<String, Vec<AccountHitEvent>> = BTreeMap::new();
        for event in actionable_events {
            for symbol in matched_symbols(event, &position_symbols) {
                events_by_symbol
                    .entry(symbol)
                    .or_default()
                    .push(AccountHitEvent {
                        venue: event.venue.clone(),
                        action: event.action.clone(),
                        utc: event.utc.clone(),
                        status: event.status.clone(),
                        listing: event.listing.clone(),
                        title: event.title.clone(),
                        url: event.url.clone(),
                    });
            }
        }

        for (symbol, mut actionable) in events_by_symbol {
            actionable.sort_by(|left, right| left.utc.cmp(&right.utc));
            let event = actionable.first().expect("group is non-empty");
            let delist_utc = actionable
                .iter()
                .filter(|event| event.action == "delist")
                .map(|event| event.utc.as_str())
                .min()
                .map(str::to_string);
            let position = positions.get(&symbol).copied().unwrap_or(PositionRow {
                snapshot_ms,
                open_usdt: 0.0,
                hedge_usdt: 0.0,
                has_unpriced_position: false,
            });
            let impacted_position_usdt = actionable.iter().fold(0.0_f64, |max, event| {
                let value = if event.venue.ends_with("-margin") {
                    position.open_usdt.abs()
                } else if event.venue.ends_with("-futures") {
                    position.hedge_usdt.abs()
                } else {
                    position.open_usdt.abs().max(position.hedge_usdt.abs())
                };
                max.max(value)
            });
            if !meets_position_threshold(impacted_position_usdt, threshold_usdt) {
                continue;
            }
            candidates.push(PositionDumpCandidate {
                account_slug: spec.slug.to_string(),
                exchange: spec.exchange.to_string(),
                redis_site: match spec.site {
                    RedisSite::Jp => "jp",
                    RedisSite::Sg => "sg",
                    RedisSite::Unsupported => continue,
                }
                .to_string(),
                symbol,
                event: event.clone(),
                snapshot_ms: position.snapshot_ms,
                open_usdt: position.open_usdt,
                hedge_usdt: position.hedge_usdt,
                impacted_position_usdt,
                threshold_usdt,
                delist_utc,
            });
        }
    }
    (candidates, errors)
}

/// A completed catalog delist may remove a symbol from Redis only after a fresh
/// account snapshot confirms neither FR leg retains material exposure.
pub async fn snapshot_symbol_is_flat(
    snapshots: &SnapshotClient,
    account_slug: &str,
    symbol: &str,
    max_snapshot_age_ms: i64,
    threshold_usdt: f64,
) -> Result<bool> {
    let snapshot = fetch_snapshot(snapshots, account_slug).await?;
    let (snapshot_ms, positions) =
        positions_from_snapshot(&snapshot).context("pre_trade_exposure missing")?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let age_ms = now_ms.saturating_sub(snapshot_ms);
    if age_ms.unsigned_abs() > max_snapshot_age_ms.max(0) as u64 {
        bail!("stale position snapshot clock_offset_ms={age_ms}");
    }
    let symbol = normalize_symbol(symbol);
    let Some(position) = positions.get(&symbol) else {
        return Ok(true);
    };
    Ok(!position.has_unpriced_position
        && position.open_usdt.abs() < threshold_usdt
        && position.hedge_usdt.abs() < threshold_usdt)
}

fn meets_position_threshold(position_usdt: f64, threshold_usdt: f64) -> bool {
    position_usdt.is_finite() && position_usdt >= 0.0 && position_usdt >= threshold_usdt.max(0.0)
}

pub fn position_close_statuses(
    positioned: &[PositionDumpCandidate],
    dump_symbols: &BTreeMap<String, Result<BTreeSet<String>, String>>,
    threshold_usdt: f64,
) -> Vec<PositionCloseStatus> {
    let mut statuses = positioned
        .iter()
        .map(|candidate| {
            let in_dump = dump_symbols
                .get(&candidate.account_slug)
                .and_then(|symbols| symbols.as_ref().ok())
                .is_some_and(|symbols| symbols.contains(&candidate.symbol));
            PositionCloseStatus {
                account_slug: candidate.account_slug.clone(),
                symbol: candidate.symbol.clone(),
                snapshot_ms: candidate.snapshot_ms,
                open_usdt: candidate.open_usdt,
                hedge_usdt: candidate.hedge_usdt,
                in_dump,
                closed: in_dump
                    && candidate.open_usdt.abs() < threshold_usdt
                    && candidate.hedge_usdt.abs() < threshold_usdt,
                threshold_usdt,
            }
        })
        .collect::<Vec<_>>();
    statuses.sort_by(|left, right| {
        left.account_slug
            .cmp(&right.account_slug)
            .then_with(|| left.symbol.cmp(&right.symbol))
    });
    statuses
}

async fn fetch_snapshot(snapshots: &SnapshotClient, slug: &str) -> Result<DashboardSnapshot> {
    serde_json::from_value(
        snapshots
            .fetch(slug, std::time::Duration::from_secs(10))
            .await?,
    )
    .with_context(|| format!("decode position snapshot failed: account={slug}"))
}

fn positions_from_snapshot(
    snapshot: &DashboardSnapshot,
) -> Option<(i64, BTreeMap<String, PositionRow>)> {
    let exposure = snapshot
        .entries
        .iter()
        .find(|entry| entry.channel == "pre_trade_exposure")?;
    let snapshot_ms = exposure.entry.get("ts_ms")?.as_i64()?;
    let mut positions = BTreeMap::new();
    for row in exposure.entry.get("rows")?.as_array()? {
        let Some(asset) = row.get("asset").and_then(Value::as_str) else {
            continue;
        };
        let asset = normalize_symbol(asset);
        if asset.is_empty() || asset == "TOTAL" {
            continue;
        }
        let Some(open_usdt) = row.get("open_usdt").and_then(Value::as_f64) else {
            continue;
        };
        let Some(hedge_usdt) = row.get("hedge_usdt").and_then(Value::as_f64) else {
            continue;
        };
        if !open_usdt.is_finite() || !hedge_usdt.is_finite() {
            continue;
        }
        let has_unpriced_position = [("open_qty", open_usdt), ("hedge_qty", hedge_usdt)]
            .into_iter()
            .any(|(key, usdt)| {
                usdt == 0.0
                    && row
                        .get(key)
                        .and_then(Value::as_f64)
                        .is_some_and(|qty| qty != 0.0)
            });
        positions.insert(
            format!("{asset}USDT"),
            PositionRow {
                snapshot_ms,
                open_usdt,
                hedge_usdt,
                has_unpriced_position,
            },
        );
    }
    Some((snapshot_ms, positions))
}

pub async fn prepare_redis_dump(
    redis_url: &str,
    candidate: &PositionDumpCandidate,
    delist_entry: Option<DelistDumpEntry>,
) -> Result<Option<RedisDumpPlan>> {
    let suffix = format!(
        "{}-margin_{}-futures",
        candidate.exchange, candidate.exchange
    );
    let keys = [
        format!("{}:fr_dump_symbols:{suffix}", candidate.account_slug),
        format!("{}:fr_fwd_trade_symbols:{suffix}", candidate.account_slug),
        format!("{}:fr_bwd_trade_symbols:{suffix}", candidate.account_slug),
        delist_close::redis_key(&candidate.account_slug, &suffix),
    ];
    let client = redis::Client::open(redis_url).context("open Redis for delist dump")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .context("connect Redis for delist dump")?;
    let values: Vec<Option<String>> = redis::cmd("MGET")
        .arg(&keys)
        .query_async(&mut conn)
        .await
        .context("read Redis FR symbol lists for delist dump")?;
    plan_redis_dump(keys, values, &candidate.symbol, delist_entry)
}

fn plan_redis_dump(
    keys: [String; 4],
    values: Vec<Option<String>>,
    symbol: &str,
    delist_entry: Option<DelistDumpEntry>,
) -> Result<Option<RedisDumpPlan>> {
    if values.len() != keys.len() || values[..3].iter().any(Option::is_none) {
        bail!("one or more FR dump/fwd/bwd Redis keys are missing");
    }
    let mut delist: DelistDumpList = values[3]
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .context("parse FR delist dump list")?
        .unwrap_or_default();
    let symbol = normalize_symbol(symbol);
    let current = delist.get(&symbol).copied();
    // A normal risk scan must never move a migrated symbol back to regular dump.
    if delist_entry.is_none() && current.is_some() {
        return Ok(None);
    }

    let mut changes = Vec::new();
    let mut mutations = Vec::new();
    for (index, (key, expected)) in keys.into_iter().zip(values).enumerate() {
        let replacement = if index < 3 {
            let add = index == 0 && delist_entry.is_none();
            let updated = update_symbol_list(expected.as_deref().unwrap(), &symbol, add)
                .with_context(|| format!("parse Redis symbol list key={key}"))?;
            updated.map(|(replacement, before_count, after_count)| {
                changes.push(RedisDumpChange {
                    key: key.clone(),
                    before_count,
                    after_count,
                    added_count: after_count.saturating_sub(before_count),
                    removed_count: before_count.saturating_sub(after_count),
                });
                replacement
            })
        } else if let Some(mut entry) = delist_entry {
            let before_count = delist.len();
            if let Some(current) = current {
                // Ownership stays with the script through retries and snapshot failures.
                entry.flatten_requested_us =
                    current.flatten_requested_us.or(entry.flatten_requested_us);
            }
            delist.insert(symbol.clone(), entry);
            if current.is_none_or(|previous| {
                previous.deadline_us != entry.deadline_us
                    || previous.flatten_requested_us != entry.flatten_requested_us
            }) {
                changes.push(RedisDumpChange {
                    key: key.clone(),
                    before_count,
                    after_count: delist.len(),
                    added_count: delist.len() - before_count,
                    removed_count: 0,
                });
            }
            Some(serde_json::to_string(&delist)?)
        } else {
            None
        };
        // Even unchanged keys participate in the comparison.
        mutations.push(RedisMutation {
            key,
            expected,
            replacement,
        });
    }
    Ok(mutations
        .iter()
        .any(|item| item.replacement.is_some())
        .then_some(RedisDumpPlan { mutations, changes }))
}

pub async fn apply_redis_dump(redis_url: &str, plan: &RedisDumpPlan) -> Result<()> {
    const CAS_SCRIPT: &str = r#"
for i = 1, #KEYS do
  local j = (i - 1) * 4
  local expected = ARGV[j + 1] == '1' and ARGV[j + 2] or false
  if redis.call('GET', KEYS[i]) ~= expected then
    return 0
  end
end
for i = 1, #KEYS do
  local j = (i - 1) * 4
  if ARGV[j + 3] == '1' then
    redis.call('SET', KEYS[i], ARGV[j + 4])
  end
end
return 1
"#;
    let client = redis::Client::open(redis_url).context("open Redis for delist dump")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .context("connect Redis for delist dump")?;
    let mut command = redis::cmd("EVAL");
    command.arg(CAS_SCRIPT).arg(plan.mutations.len());
    for mutation in &plan.mutations {
        command.arg(&mutation.key);
    }
    for mutation in &plan.mutations {
        command
            .arg(u8::from(mutation.expected.is_some()))
            .arg(mutation.expected.as_deref().unwrap_or_default())
            .arg(u8::from(mutation.replacement.is_some()))
            .arg(mutation.replacement.as_deref().unwrap_or_default());
    }
    let changed: i64 = command
        .query_async(&mut conn)
        .await
        .context("atomically update FR dump lists")?;
    if changed != 1 {
        bail!("Redis symbol lists changed concurrently; retry on next position scan");
    }
    Ok(())
}

pub async fn delist_script_requested(
    redis_url: &str,
    candidate: &PositionDumpCandidate,
    deadline_us: i64,
) -> Result<bool> {
    let suffix = format!(
        "{}-margin_{}-futures",
        candidate.exchange, candidate.exchange
    );
    let key = delist_close::redis_key(&candidate.account_slug, &suffix);
    let values = crate::common::delist_accounts::mget_strings(redis_url, &[key]).await?;
    let [Some(raw)] = values.as_slice() else {
        return Ok(false);
    };
    let list: DelistDumpList = serde_json::from_str(raw).context("parse FR delist dump list")?;
    Ok(list.get(&candidate.symbol).is_some_and(|entry| {
        entry.deadline_us == deadline_us && entry.flatten_requested_us.is_some()
    }))
}

fn update_symbol_list(
    raw: &str,
    target: &str,
    add: bool,
) -> Result<Option<(String, usize, usize)>> {
    let mut value: Value = serde_json::from_str(raw).context("invalid JSON")?;
    let items = value
        .as_array_mut()
        .context("expected a JSON array for FR symbol list")?;
    let before = items.len();
    let normalized_target = normalize_symbol(target);
    if add {
        if items.iter().any(|item| {
            item.as_str()
                .is_some_and(|item| normalize_symbol(item) == normalized_target)
        }) {
            return Ok(None);
        }
        items.push(Value::String(normalized_target));
    } else {
        items.retain(|item| {
            !item
                .as_str()
                .is_some_and(|item| normalize_symbol(item) == normalized_target)
        });
        if before == items.len() {
            return Ok(None);
        }
    }
    let after = items.len();
    Ok(Some((serde_json::to_string(&value)?, before, after)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::delist_risk::{ExchangeRisk, RiskEventView};

    #[test]
    fn delist_dump_migration_updates_regular_lists_and_keeps_script_ownership() {
        let keys = ["dump", "fwd", "bwd", "delist"].map(str::to_owned);
        let mut values = vec![
            Some(r#"["BTCUSDT","FIL_USDT"]"#.into()),
            Some(r#"["FILUSDT"]"#.into()),
            Some(r#"["FILUSDT","ETHUSDT"]"#.into()),
            None,
        ];
        let entry = DelistDumpEntry {
            deadline_us: 1_000,
            valid_until_us: 300,
            flatten_requested_us: None,
        };
        let plan = plan_redis_dump(keys.clone(), values.clone(), "FILUSDT", Some(entry))
            .unwrap()
            .unwrap();
        assert_eq!(plan.changes.len(), 4);
        for (value, update) in values.iter_mut().zip(plan.mutations) {
            *value = update.replacement;
        }
        assert_eq!(values[0].as_deref(), Some(r#"["BTCUSDT"]"#));
        assert_eq!(values[1].as_deref(), Some("[]"));
        assert_eq!(values[2].as_deref(), Some(r#"["ETHUSDT"]"#));
        assert!(
            plan_redis_dump(keys.clone(), values.clone(), "FILUSDT", None)
                .unwrap()
                .is_none()
        );

        let handoff = DelistDumpEntry {
            flatten_requested_us: Some(200),
            ..entry
        };
        let plan = plan_redis_dump(keys.clone(), values.clone(), "FILUSDT", Some(handoff))
            .unwrap()
            .unwrap();
        values[3] = plan.mutations[3].replacement.clone();
        let next = DelistDumpEntry {
            valid_until_us: 500,
            ..entry
        };
        let plan = plan_redis_dump(keys, values, "FILUSDT", Some(next))
            .unwrap()
            .unwrap();
        assert!(plan.changes.is_empty());
        let list: DelistDumpList =
            serde_json::from_str(plan.mutations[3].replacement.as_deref().unwrap()).unwrap();
        assert_eq!(list["FILUSDT"].flatten_requested_us, Some(200));
        assert_eq!(list["FILUSDT"].close_deadline(300), None);
    }
    use axum::{routing::get, Json, Router};

    fn gate_fr_account(slug: &str) -> AccountSpec {
        AccountSpec {
            slug: slug.to_string(),
            alias: slug.to_string(),
            exchange: "gate".to_string(),
            kind: "funding_rate".to_string(),
            host: "local".to_string(),
            site: RedisSite::Jp,
            config_url: String::new(),
        }
    }

    #[test]
    fn parses_position_by_symbol_base() {
        let snapshot: DashboardSnapshot = serde_json::from_value(serde_json::json!({
            "entries": [{
                "channel": "pre_trade_exposure",
                "entry": {"ts_ms": 123, "rows": [{
                    "asset": "TSLAX", "open_usdt": 1227.0, "hedge_usdt": -1232.0
                }]}
            }]
        }))
        .unwrap();
        let (_, positions) = positions_from_snapshot(&snapshot).unwrap();
        let row = positions.get("TSLAXUSDT").unwrap();
        assert_eq!(row.snapshot_ms, 123);
        assert_eq!(row.open_usdt, 1227.0);
        assert_eq!(row.hedge_usdt, -1232.0);
    }

    #[test]
    fn adds_to_dump_and_removes_from_open() {
        let (dump, before, after) = update_symbol_list(r#"["BTCUSDT"]"#, "TSLAXUSDT", true)
            .unwrap()
            .unwrap();
        assert_eq!((before, after), (1, 2));
        assert_eq!(dump, r#"["BTCUSDT","TSLAXUSDT"]"#);

        let (open, before, after) =
            update_symbol_list(r#"["BTCUSDT","TSLAX-USDT"]"#, "TSLAXUSDT", false)
                .unwrap()
                .unwrap();
        assert_eq!((before, after), (2, 1));
        assert_eq!(open, r#"["BTCUSDT"]"#);
    }

    #[test]
    fn includes_exact_threshold_and_zero_for_snapshot_status() {
        assert!(meets_position_threshold(50.0, 50.0));
        assert!(!meets_position_threshold(49.99, 50.0));
        assert!(!meets_position_threshold(0.0, 50.0));
        assert!(meets_position_threshold(0.0, 0.0));
    }

    #[test]
    fn close_status_requires_dump_and_both_legs_strictly_below_threshold() {
        let mut candidate = PositionDumpCandidate {
            account_slug: "gate_fr_arb01".to_string(),
            exchange: "gate".to_string(),
            redis_site: "jp".to_string(),
            symbol: "TSLAXUSDT".to_string(),
            event: AccountHitEvent {
                venue: "gate-futures".to_string(),
                action: "delist".to_string(),
                utc: "2026-09-09T08:00:00Z".to_string(),
                status: "upcoming".to_string(),
                listing: "listed".to_string(),
                title: "test".to_string(),
                url: String::new(),
            },
            snapshot_ms: 1,
            open_usdt: 99.99,
            hedge_usdt: -99.99,
            impacted_position_usdt: 99.99,
            threshold_usdt: 0.0,
            delist_utc: Some("2026-09-09T08:00:00Z".to_string()),
        };
        let dumps = BTreeMap::from([(
            candidate.account_slug.clone(),
            Ok(BTreeSet::from([candidate.symbol.clone()])),
        )]);

        assert!(position_close_statuses(&[candidate.clone()], &dumps, 100.0)[0].closed);
        candidate.hedge_usdt = -100.0;
        assert!(!position_close_statuses(&[candidate.clone()], &dumps, 100.0)[0].closed);
        assert!(!position_close_statuses(&[candidate], &BTreeMap::new(), 100.0)[0].closed);
    }

    #[tokio::test]
    async fn bybit_fr_uses_own_snapshot_and_rejects_stale_or_missing_exposure() {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let app = Router::new().route("/snapshot", get(move || async move {
            Json(serde_json::json!({"entries": [
                {"namespace":"bybit_fr_arb01", "channel":"pre_trade_exposure",
                    "entry":{"ts_ms":now_ms,"rows":[
                        {"asset":"HFT","open_usdt":75.0,"hedge_usdt":-80.0},
                        {"asset":"UNPRICED","open_qty":1000.0,"open_usdt":0.0,"hedge_qty":0.0,"hedge_usdt":0.0}
                    ]}},
                {"namespace":"bybit_fr_stale", "channel":"pre_trade_exposure",
                    "entry":{"ts_ms":now_ms-300_000,"rows":[]}},
                {"namespace":"bybit_fr_pending", "channel":"pre_trade_risk", "entry":{}}
            ]}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let event = RiskEventView {
            exchange: "bybit".into(),
            venue: "bybit-margin".into(),
            action: "delist".into(),
            utc: "2026-10-28T08:00:00Z".into(),
            status: "upcoming".into(),
            assets: vec!["HFT".into()],
            symbols: vec!["HFTUSDT".into()],
            note: String::new(),
            source: "test".into(),
            title: "test".into(),
            url: String::new(),
            announcement_id: "test".into(),
            listing: "listed".into(),
        };
        let risk = RiskQueryResponse {
            ok: true,
            as_of_ms: now_ms,
            abnormal: true,
            count: 1,
            exchanges: BTreeMap::from([(
                "bybit".into(),
                ExchangeRisk {
                    exchange: "bybit".into(),
                    abnormal: true,
                    count: 1,
                    items: vec![event],
                },
            )]),
        };
        let accounts =
            ["bybit_fr_arb01", "bybit_fr_stale", "bybit_fr_pending"].map(|slug| AccountSpec {
                slug: slug.into(),
                alias: slug.into(),
                exchange: "bybit".into(),
                kind: "funding_rate".into(),
                host: "sg".into(),
                site: RedisSite::Sg,
                config_url: String::new(),
            });
        let snapshots = SnapshotClient::from_urls(
            accounts
                .iter()
                .map(|a| (a.slug.clone(), format!("{base}/snapshot")))
                .collect(),
        )
        .unwrap();
        let (candidates, errors) = position_dump_candidates(
            &snapshots,
            &accounts,
            &risk,
            50.0,
            120_000,
            &BTreeMap::new(),
        )
        .await;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].account_slug, "bybit_fr_arb01");
        assert_eq!(candidates[0].redis_site, "sg");
        assert_eq!(candidates[0].impacted_position_usdt, 75.0);
        assert_eq!(errors.len(), 2);
        assert!(errors.iter().any(|e| e.contains("stale position snapshot")));
        assert!(errors
            .iter()
            .any(|e| e.contains("pre_trade_exposure missing")));
        assert!(
            !snapshot_symbol_is_flat(&snapshots, "bybit_fr_arb01", "HFTUSDT", 120_000, 1.0)
                .await
                .unwrap()
        );
        assert!(!snapshot_symbol_is_flat(
            &snapshots,
            "bybit_fr_arb01",
            "UNPRICEDUSDT",
            120_000,
            1.0
        )
        .await
        .unwrap());
        assert!(
            snapshot_symbol_is_flat(&snapshots, "bybit_fr_arb01", "ABSENTUSDT", 120_000, 1.0)
                .await
                .unwrap()
        );
        assert!(
            snapshot_symbol_is_flat(&snapshots, "bybit_fr_pending", "HFTUSDT", 120_000, 1.0)
                .await
                .is_err()
        );
        server.abort();
    }

    #[tokio::test]
    async fn finds_positioned_delist_without_a_redis_universe() {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let snapshot_ms = now_ms + 30_000;
        let app = Router::new().fallback(get(move || async move {
            Json(serde_json::json!({
                "entries": (["gate_fr_arb01", "gate_fr_arb02"].map(|namespace| serde_json::json!({
                    "namespace": namespace,
                    "channel": "pre_trade_exposure",
                    "entry": {"ts_ms": snapshot_ms, "rows": [{
                        "asset": "TSLAX", "open_usdt": 1227.0, "hedge_usdt": -1232.0
                    }]}
                })))
            }))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let event = RiskEventView {
            exchange: "gate".to_string(),
            venue: "gate-futures".to_string(),
            action: "delist".to_string(),
            utc: "2026-09-09T08:00:00Z".to_string(),
            status: "upcoming".to_string(),
            assets: Vec::new(),
            symbols: vec!["TSLAXUSDT".to_string()],
            note: String::new(),
            source: "test".to_string(),
            title: "test delist".to_string(),
            url: String::new(),
            announcement_id: "test".to_string(),
            listing: "listed".to_string(),
        };
        let risk = RiskQueryResponse {
            ok: true,
            as_of_ms: now_ms,
            abnormal: true,
            count: 1,
            exchanges: BTreeMap::from([(
                "gate".to_string(),
                ExchangeRisk {
                    exchange: "gate".to_string(),
                    abnormal: true,
                    count: 1,
                    items: vec![event],
                },
            )]),
        };
        let accounts = vec![
            gate_fr_account("gate_fr_arb01"),
            gate_fr_account("gate_fr_arb02"),
        ];
        let snapshots = SnapshotClient::from_urls(
            accounts
                .iter()
                .map(|a| (a.slug.clone(), format!("http://{address}/snapshot")))
                .collect(),
        )
        .unwrap();
        let (candidates, errors) = position_dump_candidates(
            &snapshots,
            &accounts,
            &risk,
            50.0,
            120_000,
            &BTreeMap::new(),
        )
        .await;
        assert!(errors.is_empty());
        assert_eq!(candidates.len(), 2);
        assert!(candidates
            .iter()
            .all(|candidate| candidate.symbol == "TSLAXUSDT"));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.impacted_position_usdt == 1232.0));
    }
}
