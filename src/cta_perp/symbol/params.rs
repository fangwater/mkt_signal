//! The only operator settings of a Perp strategy, shared through Redis by the
//! worker and the configuration page:
//!
//! - `{env}:cta_v4:symbol_max_pos_u`: `{"BTCUSDT": 1000, ...}`, the USDT held when a
//!   symbol's target is 1.0. Every symbol is required; 0 holds nothing.
//! - `{env}:cta_v4:thresholds`: rank-engine percentiles. Absent means the
//!   research values.
use anyhow::{ensure, Context, Result};
use redis::{Commands, Connection};
use runtime_common::redis_client::RedisSettings;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};

/// Percentiles at which RA2 and RA3 factors change position. All comparisons
/// are strict; closes apply before opens, so one bar can reverse.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Thresholds {
    pub open_long: f64,
    pub open_short: f64,
    pub close_long: f64,
    pub close_short: f64,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            open_long: 0.90,
            open_short: 0.10,
            close_long: 0.30,
            close_short: 0.70,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    pub symbol_max_pos_u: BTreeMap<String, f64>,
    pub thresholds: Thresholds,
}

impl Params {
    pub fn validate<'a>(&self, symbols: impl Iterator<Item = &'a String>) -> Result<()> {
        ensure!(
            self.symbol_max_pos_u.keys().eq(symbols),
            "symbol_max_pos_u 必须且只能包含本策略的全部品种"
        );
        for (symbol, u) in &self.symbol_max_pos_u {
            ensure!(
                u.is_finite() && *u >= 0.0,
                "{symbol} 的 symbol_max_pos_u 必须是大于等于 0 的数值"
            );
        }
        let t = &self.thresholds;
        ensure!(
            [t.open_long, t.open_short, t.close_long, t.close_short]
                .iter()
                .all(|v| (0.0..=1.0).contains(v)),
            "阈值必须在 0 到 1 之间"
        );
        ensure!(
            t.open_short < t.open_long
                && t.close_long < t.open_long
                && t.close_short > t.open_short,
            "阈值须满足：开空 < 开多，平多 < 开多，平空 > 开空"
        );
        Ok(())
    }
}

/// Stored strings exactly as read, so a save can detect a concurrent change.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Stored {
    pub symbol_max_pos_u: Option<String>,
    pub thresholds: Option<String>,
}

impl Stored {
    pub fn revision(&self) -> String {
        let text =
            serde_json::to_string(&(&self.symbol_max_pos_u, &self.thresholds)).unwrap_or_default();
        hex::encode(Sha256::digest(text.as_bytes()))
    }

    pub fn parse<'a>(&self, symbols: impl Iterator<Item = &'a String>) -> Result<Params> {
        let raw = self
            .symbol_max_pos_u
            .as_deref()
            .context("尚未配置 symbol_max_pos_u")?;
        let params = Params {
            symbol_max_pos_u: serde_json::from_str(raw)
                .context("Redis 中的 symbol_max_pos_u 格式错误")?,
            thresholds: match &self.thresholds {
                Some(raw) => serde_json::from_str(raw).context("Redis 中的阈值格式错误")?,
                None => Thresholds::default(),
            },
        };
        params.validate(symbols)?;
        Ok(params)
    }
}

/// `[symbol_max_pos_u, thresholds]` keys of one deployment.
pub fn keys(environment: &str) -> [String; 2] {
    ["symbol_max_pos_u", "thresholds"].map(|name| format!("{environment}:cta_v4:{name}"))
}

pub fn connect(settings: &RedisSettings) -> Result<Connection> {
    let connection = redis::Client::open(settings.connection_url())?
        .get_connection_with_timeout(Duration::from_secs(1))
        .context("connect Perp parameter Redis")?;
    connection.set_read_timeout(Some(Duration::from_secs(1)))?;
    connection.set_write_timeout(Some(Duration::from_secs(1)))?;
    Ok(connection)
}

pub fn read(connection: &mut Connection, environment: &str) -> Result<Stored> {
    let (symbol_max_pos_u, thresholds) = connection
        .mget(&keys(environment)[..])
        .context("read Perp parameters")?;
    Ok(Stored {
        symbol_max_pos_u,
        thresholds,
    })
}

/// Write both values together. Returns `false`, writing nothing, when the
/// stored values are no longer the ones the edit was based on.
pub fn replace(
    connection: &mut Connection,
    environment: &str,
    expected: &Stored,
    params: &Params,
) -> Result<bool> {
    let keys = keys(environment);
    let values = [
        serde_json::to_string(&params.symbol_max_pos_u)?,
        serde_json::to_string(&params.thresholds)?,
    ];
    redis::cmd("WATCH").arg(&keys[..]).query::<()>(connection)?;
    if read(connection, environment)? != *expected {
        redis::cmd("UNWATCH").query::<()>(connection)?;
        return Ok(false);
    }
    let written: Option<()> = redis::pipe()
        .atomic()
        .set(&keys[0], &values[0])
        .ignore()
        .set(&keys[1], &values[1])
        .ignore()
        .query(connection)?;
    Ok(written.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(symbol_max_pos_u: &str, thresholds: Option<&str>) -> Stored {
        Stored {
            symbol_max_pos_u: Some(symbol_max_pos_u.into()),
            thresholds: thresholds.map(Into::into),
        }
    }

    #[test]
    fn every_symbol_needs_an_amount_and_thresholds_default_to_research() {
        let symbols = ["BTCUSDT".to_string(), "ETHUSDT".to_string()];
        let parse = |s: &Stored| s.parse(symbols.iter());
        let good = r#"{"BTCUSDT":1000,"ETHUSDT":0}"#;
        let params = parse(&stored(good, None)).unwrap();
        assert_eq!(params.symbol_max_pos_u["BTCUSDT"], 1000.0);
        assert_eq!(params.thresholds, Thresholds::default());
        assert!(parse(&Stored::default()).is_err());
        for bad in [
            r#"{"BTCUSDT":1000}"#,
            r#"{"BTCUSDT":1000,"ETHUSDT":-1}"#,
            r#"{"BTCUSDT":1000,"ETHUSDT":1,"XRPUSDT":1}"#,
            "not json",
        ] {
            assert!(parse(&stored(bad, None)).is_err(), "{bad}");
        }
        let limits = |a, b, c, d| {
            format!(r#"{{"open_long":{a},"open_short":{b},"close_long":{c},"close_short":{d}}}"#)
        };
        assert!(parse(&stored(good, Some(&limits(0.8, 0.2, 0.4, 0.6)))).is_ok());
        for bad in [
            limits(1.1, 0.1, 0.3, 0.7),
            limits(0.1, 0.9, 0.0, 1.0),
            limits(0.9, 0.1, 0.9, 0.7),
            limits(0.9, 0.1, 0.3, 0.1),
        ] {
            assert!(parse(&stored(good, Some(&bad))).is_err(), "{bad}");
        }
        assert_ne!(
            stored(good, None).revision(),
            stored(good, Some("")).revision()
        );
    }
}
