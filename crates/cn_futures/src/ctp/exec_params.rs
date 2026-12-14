//! Exec parameters hot-reloaded from a Redis hash, like crypto Exec's
//! `pre_trade_risk_params`: one async connection on the business loop's
//! `IoLoop`, refreshed every 250 ms. Decisions read a thread-local value, so no
//! Redis I/O happens on the order path. A failed or invalid refresh keeps the
//! last valid values; a missing hash or invalid value at startup is an error.
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::cell::Cell;
use std::collections::HashMap;
use std::time::Duration;

/// Largest crossing distance; the daily price limit bounds every order anyway.
pub const MAX_CROSS_TICKS: u32 = 1_000;
const REFRESH_INTERVAL: Duration = Duration::from_millis(250);
const REDIS_TIMEOUT: Duration = Duration::from_secs(2);
const FIELDS: [&str; 1] = ["cross_ticks"];

thread_local! {
    static CROSS_TICKS: Cell<u32> = const { Cell::new(0) };
}

/// Ticks beyond the opposite touch for crossing FAK orders; 0 keeps the order
/// at the touch.
pub fn cross_ticks() -> u32 {
    CROSS_TICKS.with(Cell::get)
}

/// Where the hash lives. The password, if any, comes from an environment
/// variable so it never appears in the configuration file.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisSource {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default)]
    pub db: i64,
    #[serde(default)]
    pub password_env: Option<String>,
    /// Hash key, for example `cn_exec_params:ctp_chuangyuan01`.
    pub key: String,
}
fn default_host() -> String {
    "127.0.0.1".into()
}
const fn default_port() -> u16 {
    6379
}
impl RedisSource {
    fn client(&self) -> Result<redis::Client> {
        ensure!(
            !self.key.is_empty() && self.port > 0,
            "Exec params Redis needs a key and a port"
        );
        let password = self
            .password_env
            .as_deref()
            .map(|name| std::env::var(name).with_context(|| format!("{name} is not set")))
            .transpose()?;
        redis::Client::open(redis::ConnectionInfo {
            addr: redis::ConnectionAddr::Tcp(self.host.clone(), self.port),
            redis: redis::RedisConnectionInfo {
                db: self.db,
                password,
                ..Default::default()
            },
        })
        .context("Exec params Redis client")
    }
}

fn parse(fields: &HashMap<String, String>) -> Result<u32> {
    ensure!(!fields.is_empty(), "Exec params hash is missing or empty");
    for name in fields.keys() {
        ensure!(
            FIELDS.contains(&name.as_str()),
            "unknown Exec parameter `{name}`"
        );
    }
    let value = fields
        .get("cross_ticks")
        .context("cross_ticks missing from Exec params")?;
    let cross: u32 = value
        .trim()
        .parse()
        .context("cross_ticks must be a non-negative integer")?;
    ensure!(
        cross <= MAX_CROSS_TICKS,
        "cross_ticks must be at most {MAX_CROSS_TICKS}"
    );
    Ok(cross)
}

/// Validates the whole hash before changing anything.
pub(crate) fn apply(fields: &HashMap<String, String>) -> Result<()> {
    let next = parse(fields)?;
    CROSS_TICKS.with(|current| {
        if current.replace(next) != next {
            log::info!("Exec cross_ticks applied: {next}");
        }
    });
    Ok(())
}

/// Reads the hash once (blocking, before trading starts), then refreshes it
/// on the business loop's `IoLoop`.
pub fn start(source: &RedisSource, io: &cn_futures_target::IoLoop) -> Result<()> {
    let client = source.client()?;
    let mut connection = client
        .get_connection_with_timeout(REDIS_TIMEOUT)
        .context("Exec params Redis connection")?;
    connection.set_read_timeout(Some(REDIS_TIMEOUT))?;
    let fields: HashMap<String, String> = redis::cmd("HGETALL")
        .arg(&source.key)
        .query(&mut connection)
        .context("Exec params initial read")?;
    apply(&fields).with_context(|| format!("Exec params hash `{}`", source.key))?;
    log::info!(
        "Exec params started: key={} cross_ticks={} refresh_ms={}",
        source.key,
        cross_ticks(),
        REFRESH_INTERVAL.as_millis()
    );
    let key = source.key.clone();
    io.spawn(async move {
        let mut connection = None;
        let mut previous_error: Option<String> = None;
        loop {
            tokio::time::sleep(REFRESH_INTERVAL).await;
            let error = refresh(&client, &mut connection, &key)
                .await
                .err()
                .map(|error| format!("{error:#}"));
            if error != previous_error {
                match &error {
                    Some(error) => log::warn!(
                        "Exec params refresh failed; retaining cross_ticks={}: {error}",
                        cross_ticks()
                    ),
                    None => log::info!("Exec params refresh recovered"),
                }
                previous_error = error;
            }
        }
    });
    Ok(())
}

async fn refresh(
    client: &redis::Client,
    connection: &mut Option<redis::aio::MultiplexedConnection>,
    key: &str,
) -> Result<()> {
    let live = match connection {
        Some(live) => live,
        None => connection.insert(
            tokio::time::timeout(REDIS_TIMEOUT, client.get_multiplexed_async_connection())
                .await
                .context("Exec params Redis connect timed out")??,
        ),
    };
    let read = tokio::time::timeout(
        REDIS_TIMEOUT,
        redis::cmd("HGETALL")
            .arg(key)
            .query_async::<HashMap<String, String>>(live),
    )
    .await
    .context("Exec params refresh timed out")
    .and_then(|result| result.context("Exec params refresh"));
    match read {
        Ok(fields) => apply(&fields),
        Err(error) => {
            // Reconnect on the next pass.
            *connection = None;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn cross_ticks_hot_updates_and_invalid_hashes_keep_the_last_value() {
        apply(&hash(&[("cross_ticks", "2")])).unwrap();
        assert_eq!(cross_ticks(), 2);
        apply(&hash(&[("cross_ticks", " 1000 ")])).unwrap();
        assert_eq!(cross_ticks(), MAX_CROSS_TICKS);
        for bad in [
            hash(&[]),
            hash(&[("cross_ticks", "1001")]),
            hash(&[("cross_ticks", "-1")]),
            hash(&[("cross_ticks", "1.5")]),
            hash(&[("cross_ticks", "1"), ("cros_ticks", "2")]),
        ] {
            assert!(apply(&bad).is_err());
            assert_eq!(cross_ticks(), MAX_CROSS_TICKS);
        }
        apply(&hash(&[("cross_ticks", "0")])).unwrap();
        assert_eq!(cross_ticks(), 0);
    }
}
