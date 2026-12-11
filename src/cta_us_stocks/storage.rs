use super::engine::{InstrumentStatus, Position, PositionSnapshot, Targets};
use crate::cta_factor_calc::runtime::atomic_json;
use anyhow::{ensure, Context, Result};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_postgres::{Client, NoTls};

const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_secs(2);
const HISTORY_LIMIT: usize = 24;
const SCHEMA: &str = include_str!("position_schema.sql");

pub(super) struct MinuteWrite {
    pub positions: Option<Targets>,
    pub factors: BTreeMap<String, InstrumentStatus>,
    pub change: Option<Arc<PositionSnapshot>>,
}

#[derive(Clone, Default, Serialize)]
pub(super) struct PgStatus {
    pub configured: bool,
    pub connected: bool,
    pub pending_changes: usize,
    pub last_error: Option<String>,
    pub recent_changes: Vec<PositionSnapshot>,
}

pub(super) struct Outbox {
    directory: PathBuf,
    last_change: PathBuf,
    // PG cannot pick up an outbox entry until the local target ledger is durable.
    disk: Mutex<()>,
}

impl Outbox {
    pub fn open(data: &Path) -> Result<Self> {
        let directory = data.join("position_outbox");
        fs::create_dir_all(&directory)?;
        Ok(Self {
            directory,
            last_change: data.join("last_position_change.json"),
            disk: Mutex::new(()),
        })
    }

    fn guard(&self) -> Result<MutexGuard<'_, ()>> {
        self.disk
            .lock()
            .map_err(|_| anyhow::anyhow!("US stock outbox lock poisoned"))
    }

    fn files(&self) -> Result<Vec<PathBuf>> {
        let mut files = fs::read_dir(&self.directory)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        files.retain(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        });
        files.sort_unstable();
        Ok(files)
    }

    fn snapshot(path: &Path) -> Result<PositionSnapshot> {
        serde_json::from_slice(&fs::read(path)?).context("read pending position snapshot")
    }

    pub fn recover(&self, saved: &mut Targets) -> Result<(bool, BTreeMap<String, i64>)> {
        let mut latest = if self.last_change.exists() {
            Some(Self::snapshot(&self.last_change)?)
        } else {
            None
        };
        let mut recovered = false;
        if let Some(path) = self.files()?.last() {
            let snapshot = Self::snapshot(path)?;
            if latest
                .as_ref()
                .is_none_or(|prior| prior.bar_end_us < snapshot.bar_end_us)
            {
                latest = Some(snapshot);
            }
        }
        let mut quantities = BTreeMap::new();
        if let Some(snapshot) = latest {
            ensure!(
                snapshot.strategy_name == saved.strategy_name,
                "pending snapshot belongs to another strategy"
            );
            for row in snapshot.rows {
                if let (Some(target_shares), Some(decision_us)) =
                    (row.target_shares, row.decision_us)
                {
                    quantities.insert(row.instrument.clone(), target_shares);
                    let newer = saved
                        .positions
                        .get(&row.instrument)
                        .is_none_or(|prior| prior.decision_us < decision_us);
                    if newer {
                        saved.positions.insert(
                            row.instrument,
                            Position {
                                target_shares,
                                decision_us,
                            },
                        );
                        recovered = true;
                    }
                }
            }
        }
        Ok((recovered, quantities))
    }

    pub fn write(&self, data: &Path, mut jobs: mpsc::UnboundedReceiver<MinuteWrite>) -> Result<()> {
        while let Some(job) = jobs.blocking_recv() {
            {
                let _disk = self.guard()?;
                if let Some(snapshot) = &job.change {
                    let path = self
                        .directory
                        .join(format!("{:020}.json", snapshot.bar_end_us));
                    atomic_json(&path, snapshot.as_ref())
                        .context("stage position change for PostgreSQL")?;
                }
                if let Some(positions) = job.positions {
                    atomic_json(&data.join("targets.json"), &positions)
                        .context("persist US stock targets")?;
                }
                if let Some(snapshot) = &job.change {
                    atomic_json(&self.last_change, snapshot.as_ref())
                        .context("persist position change baseline")?;
                }
            }
            atomic_json(&data.join("factors.json"), &job.factors)
                .context("persist US stock factors")?;
        }
        Ok(())
    }

    fn head(&self) -> Result<(usize, Option<(PathBuf, PositionSnapshot)>)> {
        let _disk = self.guard()?;
        let files = self.files()?;
        let head = files
            .first()
            .map(|path| Self::snapshot(path).map(|snapshot| (path.clone(), snapshot)));
        Ok((files.len(), head.transpose()?))
    }

    fn acknowledge(&self, path: &Path) -> Result<()> {
        let _disk = self.guard()?;
        fs::remove_file(path)?;
        Ok(())
    }
}

pub(super) async fn connect(dsn: &str) -> Result<Client> {
    let (client, connection) =
        tokio::time::timeout(QUERY_TIMEOUT, tokio_postgres::connect(dsn, NoTls))
            .await
            .context("PostgreSQL connect timed out")?
            .map_err(|error| sql_error("connect to PostgreSQL", &error))?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            log::debug!("{}", sql_error("PostgreSQL connection closed", &error));
        }
    });
    tokio::time::timeout(QUERY_TIMEOUT, client.batch_execute(SCHEMA))
        .await
        .context("PostgreSQL schema setup timed out")?
        .map_err(|error| sql_error("prepare position snapshot table", &error))?;
    Ok(client)
}

pub(super) fn sql_error(action: &str, error: &tokio_postgres::Error) -> anyhow::Error {
    match error.code() {
        Some(code) => anyhow::anyhow!("{action}: SQLSTATE {}", code.code()),
        None => anyhow::anyhow!("{action} failed"),
    }
}

async fn read_history(client: &Client, strategy: &str) -> Result<Vec<PositionSnapshot>> {
    let records = tokio::time::timeout(
        QUERY_TIMEOUT,
        client.query(
            "SELECT snapshot::text FROM us_stocks_position_snapshots \
         WHERE strategy_name = $1 ORDER BY bar_end_us DESC LIMIT 24",
            &[&strategy],
        ),
    )
    .await
    .context("PostgreSQL history query timed out")?
    .map_err(|error| sql_error("read position history", &error))?;
    records
        .iter()
        .map(|record| {
            let json: &str = record.get(0);
            serde_json::from_str(json).context("decode position history")
        })
        .collect()
}

async fn insert(client: &Client, snapshot: &PositionSnapshot) -> Result<()> {
    let body = serde_json::to_string(snapshot)?;
    tokio::time::timeout(QUERY_TIMEOUT, async {
        let changed = client.execute(
            "INSERT INTO us_stocks_position_snapshots (strategy_name, bar_end_us, published_us, snapshot) \
             VALUES ($1, $2, $3, $4::text::jsonb) ON CONFLICT (strategy_name, bar_end_us) DO NOTHING",
            &[&snapshot.strategy_name, &snapshot.bar_end_us, &snapshot.published_us, &body],
        )
        .await
        .map_err(|error| sql_error("write position snapshot", &error))?;
        if changed == 0 {
            let record = client.query_one(
                "SELECT snapshot::text FROM us_stocks_position_snapshots WHERE strategy_name = $1 AND bar_end_us = $2",
                &[&snapshot.strategy_name, &snapshot.bar_end_us],
            )
            .await
            .map_err(|error| sql_error("check existing position snapshot", &error))?;
            let stored: PositionSnapshot = serde_json::from_str(record.get(0))?;
            ensure!(stored == *snapshot, "different PostgreSQL position snapshot already exists at {}", snapshot.bar_end_us);
        }
        Ok(())
    })
    .await
    .context("PostgreSQL snapshot write timed out")?
}

pub(super) async fn persist(
    outbox: Arc<Outbox>,
    strategy: String,
    dsn: Option<String>,
    status: watch::Sender<PgStatus>,
) {
    let mut client = None;
    let mut state = PgStatus {
        configured: dsn.is_some(),
        ..Default::default()
    };
    loop {
        let queue = outbox.clone();
        let result = tokio::task::spawn_blocking(move || queue.head()).await;
        let outcome = async {
            let (pending, next) = result??;
            state.pending_changes = pending;
            let Some(dsn) = dsn.as_deref() else {
                return Ok(false);
            };
            if client.is_none() {
                let connection = connect(dsn).await?;
                state.recent_changes = read_history(&connection, &strategy).await?;
                client = Some(connection);
            }
            state.connected = true;
            let Some((path, snapshot)) = next else {
                return Ok(false);
            };
            ensure!(
                snapshot.strategy_name == strategy,
                "outbox contains another strategy"
            );
            insert(
                client.as_ref().context("PostgreSQL client missing")?,
                &snapshot,
            )
            .await?;
            let queue = outbox.clone();
            tokio::task::spawn_blocking(move || queue.acknowledge(&path)).await??;
            state.pending_changes = pending - 1;
            state
                .recent_changes
                .retain(|existing| existing.bar_end_us != snapshot.bar_end_us);
            state.recent_changes.push(snapshot);
            state
                .recent_changes
                .sort_unstable_by_key(|entry| std::cmp::Reverse(entry.bar_end_us));
            state.recent_changes.truncate(HISTORY_LIMIT);
            Ok::<_, anyhow::Error>(true)
        }
        .await;
        let more = match outcome {
            Ok(more) => {
                state.last_error = None;
                more
            }
            Err(error) => {
                client = None;
                state.connected = false;
                let message = error.to_string();
                if state.last_error.as_deref() != Some(&message) {
                    log::warn!("US stock position storage: {message}");
                }
                state.last_error = Some(message);
                false
            }
        };
        status.send_replace(state.clone());
        if !more {
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cta_factor_calc::config::Interval;
    use crate::cta_us_stocks::engine::PositionRow;

    #[test]
    fn an_unflushed_change_restores_targets_and_the_comparison_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let outbox = Outbox::open(dir.path()).unwrap();
        let instrument = "NVDA.STK.SMART.USD".to_string();
        let mut targets = Targets {
            strategy_name: "us-stocks-01".into(),
            interval: Interval::Minute,
            position_unit: "share".into(),
            positions: BTreeMap::new(),
        };
        let mut snapshot = PositionSnapshot {
            strategy_name: targets.strategy_name.clone(),
            bar_end_us: 60_000_000,
            published_us: 61_000_000,
            ready: true,
            rows: vec![PositionRow {
                instrument: instrument.clone(),
                target_shares: Some(-4),
                decision_us: Some(60_000_000),
                ready: true,
            }],
        };
        atomic_json(&outbox.last_change, &snapshot).unwrap();
        snapshot.bar_end_us = 120_000_000;
        snapshot.rows[0].target_shares = Some(5);
        snapshot.rows[0].decision_us = Some(120_000_000);
        atomic_json(
            &outbox.directory.join("00000000000120000000.json"),
            &snapshot,
        )
        .unwrap();

        let (recovered, baseline) = outbox.recover(&mut targets).unwrap();
        assert!(recovered);
        assert_eq!(targets.positions[&instrument].target_shares, 5);
        assert_eq!(targets.positions[&instrument].decision_us, 120_000_000);
        assert_eq!(baseline[&instrument], 5);
    }
}
