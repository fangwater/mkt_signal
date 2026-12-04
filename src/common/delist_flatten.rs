//! Final-24-hour FR delist flatten decisions and fixed-script execution.
//!
//! Inside the final 12 hours every positioned delisting is reduced by the
//! account's own clear-mode script in bounded taker chunks: each run caps every
//! leg at about `max_notional_usdt` and reports through its last stdout line
//! whether more position remains.

use anyhow::{bail, Context, Result};
use chrono::DateTime;
use serde::Serialize;
use std::path::PathBuf;
use std::time::Duration;
use tokio::process::Command;
use tokio::time;

use crate::common::delist_accounts::{AccountSpec, RedisSite};
use crate::common::delist_dump::{PositionDumpCandidate, POSITION_REMOVAL_THRESHOLD_USDT};
use crate::common::delist_risk::normalize_symbol;

const OUTPUT_LIMIT: usize = 8_000;
const CHUNK_REPORT_PREFIX: &str = "FLATTEN_CHUNK ";

/// One bounded taker run of a progressive delist flatten.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FlattenChunk {
    pub index: i32,
    pub max_notional_usdt: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct FlattenCandidate {
    pub account_slug: String,
    pub exchange: String,
    pub symbol: String,
    pub delist_utc: String,
    pub deadline_ms: i64,
    pub remaining_ms: i64,
    pub snapshot_ms: i64,
    pub open_usdt: f64,
    pub hedge_usdt: f64,
    pub position_usdt: f64,
    pub disposition: String,
}

impl FlattenCandidate {
    pub fn within_automatic_window(&self) -> bool {
        self.remaining_ms <= signal_common::delist_close::FLATTEN_WINDOW_MS
    }
}

pub fn delist_deadline_in_window(
    delist_utc: &str,
    now_ms: i64,
    window_ms: i64,
) -> Option<(i64, i64)> {
    let deadline_ms = DateTime::parse_from_rfc3339(delist_utc)
        .ok()?
        .timestamp_millis();
    let remaining_ms = deadline_ms.saturating_sub(now_ms);
    (remaining_ms > 0 && remaining_ms <= window_ms).then_some((deadline_ms, remaining_ms))
}

#[derive(Debug, Clone, Serialize)]
pub struct FlattenRunOutput {
    pub command: Vec<String>,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub success: bool,
    /// `capped` from the script's final `FLATTEN_CHUNK` line; `None` if absent.
    pub chunk_capped: Option<bool>,
}

fn chunk_capped(stdout: &str) -> Option<bool> {
    let line = stdout
        .lines()
        .rev()
        .find_map(|line| line.trim().strip_prefix(CHUNK_REPORT_PREFIX))?;
    serde_json::from_str::<serde_json::Value>(line)
        .ok()?
        .get("capped")?
        .as_bool()
}

#[derive(Debug, Clone)]
pub struct FlattenExecutor {
    env_root: PathBuf,
    timeout: Duration,
    sg_ssh_host: Option<String>,
}

impl FlattenExecutor {
    pub fn new(env_root: PathBuf, timeout: Duration) -> Self {
        Self {
            env_root,
            timeout,
            sg_ssh_host: None,
        }
    }

    pub fn with_sg_ssh_host(mut self, host: Option<String>) -> Result<Self> {
        if let Some(host) = &host {
            if host.is_empty()
                || host.starts_with('-')
                || !host
                    .bytes()
                    .all(|ch| ch.is_ascii_alphanumeric() || b".-_@".contains(&ch))
            {
                bail!("invalid SG flatten SSH host");
            }
        }
        self.sg_ssh_host = host;
        Ok(self)
    }

    pub fn maximum_wait(&self) -> Duration {
        self.timeout + Duration::from_secs(20)
    }

    pub async fn run(
        &self,
        candidate: &FlattenCandidate,
        account: &AccountSpec,
        chunk: Option<FlattenChunk>,
    ) -> Result<FlattenRunOutput> {
        let display = self.command(candidate, account, chunk)?;
        let mut command = Command::new(&display[0]);
        if account.site == RedisSite::Jp {
            let (cwd, script, _) = self.command_parts(candidate, account, chunk)?;
            if !cwd.is_dir() {
                bail!("flatten account directory is missing: {}", cwd.display());
            }
            if !script.is_file() {
                bail!("flatten script is missing: {}", script.display());
            }
            command.current_dir(cwd);
        }
        command
            .args(&display[1..])
            .env_remove("BINANCE_API_KEY")
            .env_remove("BINANCE_API_SECRET")
            .env_remove("BITGET_API_KEY")
            .env_remove("BITGET_API_SECRET")
            .env_remove("BITGET_PASSPHRASE")
            .env_remove("BITGET_API_PASSPHRASE")
            .env_remove("GATE_API_KEY")
            .env_remove("GATE_API_SECRET")
            .env_remove("BYBIT_API_KEY")
            .env_remove("BYBIT_API_SECRET")
            .env("PYTHONUNBUFFERED", "1")
            .kill_on_drop(true);

        // The remote timeout also terminates the Python process if SSH disconnects.
        // Allow SSH connection setup and timeout's TERM/KILL grace locally.
        let wait = if account.site == RedisSite::Sg {
            self.maximum_wait()
        } else {
            self.timeout
        };
        let output = time::timeout(wait, command.output())
            .await
            .with_context(|| {
                format!(
                    "flatten timed out after {}s account={} symbol={}",
                    self.timeout.as_secs(),
                    candidate.account_slug,
                    candidate.symbol
                )
            })?
            .with_context(|| {
                format!(
                    "start flatten account={} symbol={}",
                    candidate.account_slug, candidate.symbol
                )
            })?;
        Ok(FlattenRunOutput {
            command: display,
            exit_code: output.status.code(),
            chunk_capped: chunk_capped(&String::from_utf8_lossy(&output.stdout)),
            stdout: truncate_output(&output.stdout),
            stderr: truncate_output(&output.stderr),
            success: output.status.success(),
        })
    }

    pub fn command(
        &self,
        candidate: &FlattenCandidate,
        account: &AccountSpec,
        chunk: Option<FlattenChunk>,
    ) -> Result<Vec<String>> {
        let (cwd, script, args) = self.command_parts(candidate, account, chunk)?;
        if account.site == RedisSite::Sg {
            let host = self
                .sg_ssh_host
                .as_ref()
                .context("SG flatten SSH host is not configured")?;
            let remote = format!(
                "cd -- {} && exec timeout --signal=TERM --kill-after=5s {}s python3 {} {}",
                shell_quote(&cwd.to_string_lossy()),
                self.timeout.as_secs().max(1),
                shell_quote(&script.to_string_lossy()),
                args.iter()
                    .map(|arg| shell_quote(arg))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            return Ok(vec![
                "ssh".into(),
                "-T".into(),
                "-o".into(),
                "BatchMode=yes".into(),
                "-o".into(),
                "ConnectTimeout=10".into(),
                "--".into(),
                host.clone(),
                remote,
            ]);
        }
        let mut display = vec!["python3".to_string(), script.display().to_string()];
        display.extend(args);
        Ok(display)
    }

    fn command_parts(
        &self,
        candidate: &FlattenCandidate,
        spec: &AccountSpec,
        chunk: Option<FlattenChunk>,
    ) -> Result<(PathBuf, PathBuf, Vec<String>)> {
        let symbol = validate_symbol(&candidate.symbol)?;
        if spec.slug != candidate.account_slug
            || spec.kind != "funding_rate"
            || spec.exchange != candidate.exchange
            || !spec.slug.starts_with(&format!("{}_fr_", spec.exchange))
            || !spec
                .slug
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || b"_-".contains(&ch))
            || !matches!(
                (spec.site, spec.exchange.as_str()),
                (RedisSite::Jp, "binance" | "bitget" | "gate" | "bybit") | (RedisSite::Sg, "bybit")
            )
        {
            bail!("flatten account/exchange is not supported");
        }
        let cwd = self.env_root.join(&spec.slug);
        let script = cwd
            .join("scripts")
            .join(format!("flatten_{}_pm.py", spec.exchange));
        let mut args = vec![
            "--symbols".to_string(),
            symbol,
            "--mode".to_string(),
            "clear".to_string(),
        ];
        if let Some(chunk) = chunk {
            if !chunk.max_notional_usdt.is_finite() || chunk.max_notional_usdt <= 0.0 {
                bail!("invalid flatten chunk notional");
            }
            args.push("--max-notional-usdt".to_string());
            args.push(format!("{}", chunk.max_notional_usdt));
        }
        args.push("--execute".to_string());
        Ok((cwd, script, args))
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

pub fn flatten_candidates(
    positioned: &[PositionDumpCandidate],
    now_ms: i64,
    window_ms: i64,
) -> Vec<FlattenCandidate> {
    let mut out = Vec::new();
    for candidate in positioned {
        let Some(delist_utc) = candidate.delist_utc.as_deref() else {
            continue;
        };
        let Some((deadline_ms, remaining_ms)) =
            delist_deadline_in_window(delist_utc, now_ms, window_ms)
        else {
            continue;
        };
        let position_usdt = candidate.open_usdt.abs().max(candidate.hedge_usdt.abs());
        if !position_usdt.is_finite() || position_usdt < POSITION_REMOVAL_THRESHOLD_USDT {
            continue;
        }
        out.push(FlattenCandidate {
            account_slug: candidate.account_slug.clone(),
            exchange: candidate.exchange.clone(),
            symbol: candidate.symbol.clone(),
            delist_utc: delist_utc.to_string(),
            deadline_ms,
            remaining_ms,
            snapshot_ms: candidate.snapshot_ms,
            open_usdt: candidate.open_usdt,
            hedge_usdt: candidate.hedge_usdt,
            position_usdt,
            disposition: "auto".to_string(),
        });
    }
    out.sort_by(|left, right| {
        left.deadline_ms
            .cmp(&right.deadline_ms)
            .then_with(|| left.account_slug.cmp(&right.account_slug))
            .then_with(|| left.symbol.cmp(&right.symbol))
    });
    out.dedup_by(|left, right| {
        left.account_slug == right.account_slug
            && left.symbol == right.symbol
            && left.deadline_ms == right.deadline_ms
    });
    out
}

pub fn audit_dedup_key(candidate: &FlattenCandidate, trigger: &str) -> String {
    format!(
        "{trigger}:{}:{}:{}",
        candidate.account_slug, candidate.symbol, candidate.deadline_ms
    )
}

fn validate_symbol(symbol: &str) -> Result<String> {
    let normalized = normalize_symbol(symbol);
    if normalized != symbol
        || normalized.len() > 32
        || !normalized.ends_with("USDT")
        || !normalized.chars().all(|char| char.is_ascii_alphanumeric())
    {
        bail!("invalid flatten symbol");
    }
    Ok(normalized)
}

fn truncate_output(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if text.chars().count() <= OUTPUT_LIMIT {
        text.into_owned()
    } else {
        text.chars().take(OUTPUT_LIMIT).collect::<String>() + "..."
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::delist_accounts::AccountHitEvent;

    fn positioned(position: f64, deadline: &str) -> PositionDumpCandidate {
        PositionDumpCandidate {
            account_slug: "gate_fr_arb02".to_string(),
            exchange: "gate".to_string(),
            redis_site: "jp".to_string(),
            symbol: "TSLAXUSDT".to_string(),
            event: AccountHitEvent {
                venue: "gate-futures".to_string(),
                action: "disable_open".to_string(),
                utc: "2026-09-08T23:30:00Z".to_string(),
                status: "upcoming".to_string(),
                listing: "listed".to_string(),
                title: "test".to_string(),
                url: String::new(),
            },
            snapshot_ms: 1,
            open_usdt: position,
            hedge_usdt: -position,
            impacted_position_usdt: position,
            threshold_usdt: 0.0,
            delist_utc: Some(deadline.to_string()),
        }
    }

    #[test]
    fn selects_only_future_final_24h_regardless_of_size() {
        let now = DateTime::parse_from_rfc3339("2026-09-08T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        let positioned = vec![
            positioned(999.0, "2026-09-09T07:59:00Z"),
            positioned(1_000.0, "2026-09-09T07:57:00Z"),
            positioned(1_001.0, "2026-09-09T07:58:00Z"),
            positioned(500.0, "2026-09-09T08:01:00Z"),
            positioned(500.0, "2026-09-08T07:59:00Z"),
        ];
        let candidates = flatten_candidates(&positioned, now, 86_400_000);
        assert_eq!(candidates.len(), 3);
        assert_eq!(candidates[0].position_usdt, 1_000.0);
        assert!(candidates.iter().all(|c| c.disposition == "auto"));
    }

    #[test]
    fn selects_automatic_flatten_at_twelve_hours_for_any_size() {
        use signal_common::delist_close::{DELIST_DUMP_WINDOW_MS, FLATTEN_WINDOW_MS};
        let now = DateTime::parse_from_rfc3339("2026-09-08T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        for (amount, interval_ms, expected) in [
            (1_000.0, FLATTEN_WINDOW_MS + 1, false),
            (1_000.0, FLATTEN_WINDOW_MS, true),
            (1_000.01, FLATTEN_WINDOW_MS, true),
            (50_000.0, FLATTEN_WINDOW_MS + 1, false),
            (1.0, 1, true),
        ] {
            let deadline = DateTime::from_timestamp_millis(now + interval_ms)
                .unwrap()
                .to_rfc3339();
            let candidates =
                flatten_candidates(&[positioned(amount, &deadline)], now, DELIST_DUMP_WINDOW_MS);
            assert_eq!(candidates[0].within_automatic_window(), expected);
        }
    }

    #[test]
    fn excludes_dust_without_hiding_either_material_leg() {
        let now = DateTime::parse_from_rfc3339("2026-10-22T10:00:00Z")
            .unwrap()
            .timestamp_millis();
        for (open, hedge, expected) in [
            (0.0, 0.0, false),
            (0.0057, 0.0, false),
            (0.0, -0.0057, false),
            (0.999, -0.999, false),
            (1.0, 0.0, true),
            (0.0, -1.0, true),
            (5.0, -5.0, true),
        ] {
            let mut position = positioned(0.0, "2026-10-23T09:00:00Z");
            position.open_usdt = open;
            position.hedge_usdt = hedge;
            let candidates = flatten_candidates(&[position], now, 86_400_000);
            assert_eq!(
                !candidates.is_empty(),
                expected,
                "open={open} hedge={hedge}"
            );
        }
    }

    #[tokio::test]
    async fn executor_uses_fixed_account_script_and_clear_mode() {
        let root = std::env::temp_dir().join(format!("delist-flatten-test-{}", std::process::id()));
        let scripts = root.join("gate_fr_arb02/scripts");
        std::fs::create_dir_all(&scripts).unwrap();
        std::fs::write(
            scripts.join("flatten_gate_pm.py"),
            "import json,sys; print(json.dumps(sys.argv[1:]))\n",
        )
        .unwrap();
        let candidate = flatten_candidates(
            &[positioned(500.0, "2026-09-09T07:00:00Z")],
            DateTime::parse_from_rfc3339("2026-09-08T08:00:00Z")
                .unwrap()
                .timestamp_millis(),
            86_400_000,
        )
        .remove(0);
        let account = AccountSpec {
            slug: "gate_fr_arb02".to_string(),
            alias: "gate".to_string(),
            exchange: "gate".to_string(),
            kind: "funding_rate".to_string(),
            host: "local".to_string(),
            site: RedisSite::Jp,
            config_url: String::new(),
        };
        let executor = FlattenExecutor::new(root.clone(), Duration::from_secs(5));
        let output = executor.run(&candidate, &account, None).await.unwrap();
        assert!(output.success);
        assert!(output.stdout.contains("--symbols"));
        assert!(output.stdout.contains("TSLAXUSDT"));
        assert!(output.stdout.contains("--mode"));
        assert!(output.stdout.contains("clear"));
        assert!(output.stdout.contains("--execute"));
        assert!(!output.stdout.contains("--max-notional-usdt"));
        assert_eq!(output.chunk_capped, None);

        std::fs::write(
            scripts.join("flatten_gate_pm.py"),
            "import json,sys; print(json.dumps(sys.argv[1:])); \
             print('FLATTEN_CHUNK ' + json.dumps({'capped': True}))\n",
        )
        .unwrap();
        let chunk = FlattenChunk {
            index: 3,
            max_notional_usdt: 200.0,
        };
        let output = executor
            .run(&candidate, &account, Some(chunk))
            .await
            .unwrap();
        assert!(output
            .stdout
            .contains(r#""--max-notional-usdt", "200", "--execute""#));
        assert_eq!(output.chunk_capped, Some(true));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bybit_runs_locally_on_jp_or_through_bounded_sg_ssh() {
        let mut candidate = flatten_candidates(
            &[positioned(500.0, "2026-10-23T09:00:00Z")],
            DateTime::parse_from_rfc3339("2026-10-23T08:00:00Z")
                .unwrap()
                .timestamp_millis(),
            86_400_000,
        )
        .remove(0);
        candidate.account_slug = "bybit_fr_arb01".into();
        candidate.exchange = "bybit".into();
        let mut account = AccountSpec {
            slug: candidate.account_slug.clone(),
            alias: "Bybit".into(),
            exchange: "bybit".into(),
            kind: "funding_rate".into(),
            host: "sg".into(),
            site: RedisSite::Sg,
            config_url: String::new(),
        };
        let executor = FlattenExecutor::new("/home/ubuntu".into(), Duration::from_secs(300));
        assert!(executor
            .command(&candidate, &account, None)
            .unwrap_err()
            .to_string()
            .contains("not configured"));
        assert!(executor
            .clone()
            .with_sg_ssh_host(Some("sg;false".into()))
            .is_err());
        let executor = executor.with_sg_ssh_host(Some("sg".into())).unwrap();
        let command = executor.command(&candidate, &account, None).unwrap();
        assert_eq!(command[0], "ssh");
        assert_eq!(command[7], "sg");
        assert_eq!(command[8], "cd -- '/home/ubuntu/bybit_fr_arb01' && exec timeout --signal=TERM --kill-after=5s 300s python3 '/home/ubuntu/bybit_fr_arb01/scripts/flatten_bybit_pm.py' '--symbols' 'TSLAXUSDT' '--mode' 'clear' '--execute'");
        let chunked = executor
            .command(
                &candidate,
                &account,
                Some(FlattenChunk {
                    index: 0,
                    max_notional_usdt: 200.0,
                }),
            )
            .unwrap();
        assert!(chunked[8].ends_with("'--max-notional-usdt' '200' '--execute'"));
        account.kind = "intra_exchange".into();
        assert!(executor.command(&candidate, &account, None).is_err());
        account.kind = "funding_rate".into();
        // Bybit FR moved to JP on 2026-11-11 and runs its own local script.
        account.site = RedisSite::Jp;
        let local = executor.command(&candidate, &account, None).unwrap();
        assert_eq!(
            local,
            [
                "python3",
                "/home/ubuntu/bybit_fr_arb01/scripts/flatten_bybit_pm.py",
                "--symbols",
                "TSLAXUSDT",
                "--mode",
                "clear",
                "--execute"
            ]
        );
        account.site = RedisSite::Unsupported;
        assert!(executor.command(&candidate, &account, None).is_err());
        account.site = RedisSite::Jp;
        account.exchange = "okex".into();
        candidate.exchange = "okex".into();
        assert!(executor.command(&candidate, &account, None).is_err());
        account.exchange = "bybit".into();
        candidate.exchange = "bybit".into();
        account.site = RedisSite::Sg;
        account.slug = "bybit_fr_../../other".into();
        candidate.account_slug = account.slug.clone();
        assert!(executor.command(&candidate, &account, None).is_err());
    }

    #[test]
    fn reads_chunk_report_from_last_marker_line() {
        assert_eq!(
            chunk_capped("plan\nFLATTEN_CHUNK {\"capped\":true}\n"),
            Some(true)
        );
        assert_eq!(
            chunk_capped("FLATTEN_CHUNK {\"capped\":true}\nFLATTEN_CHUNK {\"capped\":false}"),
            Some(false)
        );
        assert_eq!(chunk_capped("no report"), None);
        assert_eq!(chunk_capped("FLATTEN_CHUNK not-json"), None);
    }

    #[test]
    fn rejects_non_symbol_input() {
        assert!(validate_symbol("TSLAXUSDT;rm").is_err());
        assert!(validate_symbol("../TSLAXUSDT").is_err());
        assert_eq!(validate_symbol("TSLAXUSDT").unwrap(), "TSLAXUSDT");
    }
}
