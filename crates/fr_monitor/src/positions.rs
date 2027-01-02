//! Detects CTA position targets that stop reaching an Exec account.
//!
//! The Exec copy of the target in Redis is the evidence, so a stopped worker, a paused
//! publication, a rejecting Manager and a missing binding all look the same: nothing arrives.
//! The worker's `state.json` only explains why.
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use serde::Serialize;
use serde_json::Value;

use crate::{
    checks::{Check, Issue},
    config::{Monitor, Position},
};

#[derive(Clone, Debug, Default, Serialize)]
pub struct PositionView {
    pub id: String,
    pub account: String,
    pub strategy: String,
    pub stale_secs: u64,
    pub checked_ts_ms: i64,
    /// When Exec last received a target.
    pub received_ts_ms: Option<i64>,
    pub healthy: Option<bool>,
}

impl PositionView {
    pub fn new(p: &Position) -> Self {
        Self {
            id: p.id.clone(),
            account: p.account.clone(),
            strategy: p.strategy.clone(),
            stale_secs: p.stale_secs,
            ..Self::default()
        }
    }
}

pub fn scope(p: &Position) -> String {
    format!("position/{}", p.id)
}

/// Blocking reads; every step is bounded by `timeout`.
pub fn read(p: &Position, redis_url: &str, timeout: Duration) -> (Result<Value>, Result<Value>) {
    let state = std::fs::read(&p.state_path)
        .context("state.json 不可读")
        .and_then(|raw| serde_json::from_slice(&raw).context("state.json 不是有效 JSON"));
    let target = || -> Result<Value> {
        let client = redis::Client::open(redis_url).context("invalid Redis URL")?;
        let mut connection = client
            .get_connection_with_timeout(timeout)
            .context("connect Redis")?;
        connection.set_read_timeout(Some(timeout))?;
        connection.set_write_timeout(Some(timeout))?;
        let raw: Option<String> = redis::cmd("GET")
            .arg(&p.exec_key)
            .query(&mut connection)
            .context("read Exec target")?;
        let raw = raw.with_context(|| format!("Exec 没有该策略的目标 {}", p.exec_key))?;
        serde_json::from_str(&raw).context("invalid Exec target")
    };
    (state, target())
}

/// Why the worker is not publishing, or `None` when it believes that it is.
fn blocked(state: &Value) -> Option<String> {
    if let Some(errors) = state["errors"].as_object().filter(|e| !e.is_empty()) {
        let all: Vec<_> = errors
            .iter()
            .map(|(k, v)| format!("{k}: {}", v.as_str().unwrap_or("unknown")))
            .collect();
        return Some(all.join("; "));
    }
    if state["live"] != true {
        return Some("策略进程还在回放历史，未进入实时".into());
    }
    if state["ready"] != true {
        return Some("仓位未就绪".into());
    }
    if state["publication"]["failed"] != false {
        return Some("Manager 拒绝或连不上".into());
    }
    (state["publication"]["pending"] != false).then(|| "Manager 尚未确认最新仓位".into())
}

/// An unchanged flat book is never resent, so its age proves nothing.
fn flat(state: &Value, target: &Value) -> bool {
    let worker = state["holdings"]
        .as_object()
        .is_some_and(|h| !h.is_empty() && h.values().all(|q| q.as_f64() == Some(0.0)));
    let exec = target["targets"].as_object().is_some_and(|t| {
        t.values()
            .all(|t| t["qty"] == "clear" || t["qty"].as_f64() == Some(0.0))
    });
    worker && exec
}

fn received_ms(target: &Value, now: i64) -> Result<i64> {
    let ts = target["updated_at_us"]
        .as_i64()
        .context("Exec 目标缺少 updated_at_us")?
        / 1000;
    ensure!(ts > 0 && ts <= now + 5_000, "Exec 目标时间无效");
    Ok(ts)
}

pub fn check(
    p: &Position,
    state: Result<Value>,
    target: Result<Value>,
    m: &Monitor,
    now: i64,
) -> (PositionView, Check) {
    let mut complete = true;
    let mut issues = Vec::new();
    let state = state.and_then(|s| {
        let updated = s["updated_ms"].as_i64().context("state.json 缺少时间")?;
        let age = now.saturating_sub(updated) / 1000;
        ensure!(
            updated <= now + 5_000 && age <= m.stale_secs as i64,
            "策略进程已 {age} 秒没有更新状态，可能已退出"
        );
        Ok(s)
    });
    let reason = match &state {
        Ok(s) => blocked(s),
        Err(e) => {
            complete = false;
            issues.push(Issue::warning("worker", format!("{}: {e:#}", p.strategy)));
            Some(format!("{e:#}"))
        }
    };
    let received = target.and_then(|t| Ok((received_ms(&t, now)?, t)));
    let received_ts_ms = match received {
        Ok((ts, target)) => {
            let age = now.saturating_sub(ts) / 1000;
            let idle = reason.is_none() && state.as_ref().is_ok_and(|s| flat(s, &target));
            if age > p.stale_secs as i64 && !idle {
                let mut issue = Issue::warning(
                    "stuck",
                    format!(
                        "{} 仓位推送卡住：{} 已 {} 分钟没收到新目标，仍按旧仓位执行。原因：{}",
                        p.account,
                        p.strategy,
                        age / 60,
                        reason.unwrap_or_else(|| "策略端推送正常，Manager 到 Exec 未送达".into())
                    ),
                );
                issue.severity = "critical".into();
                issues.push(issue);
            }
            Some(ts)
        }
        Err(e) => {
            complete = false;
            issues.push(Issue::warning("exec", format!("{}: {e:#}", p.account)));
            None
        }
    };
    let view = PositionView {
        checked_ts_ms: now,
        received_ts_ms,
        healthy: Some(issues.is_empty()),
        ..PositionView::new(p)
    };
    let check = Check {
        scope: scope(p),
        complete,
        issues,
    };
    (view, check)
}
