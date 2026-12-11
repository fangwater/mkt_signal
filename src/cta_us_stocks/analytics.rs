//! Read-only US equities replay. Position signals and valuation share a time
//! convention with CTA Manager, with storage isolated in the US stocks service.
use super::engine::PositionSnapshot;
use anyhow::{ensure, Context, Result};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore};
use tokio_postgres::{Client, NoTls, Row};

pub(super) const MINUTE_US: i64 = 60_000_000;
const QUERY_TIMEOUT: Duration = Duration::from_secs(8);

pub(super) struct History {
    dsn: Option<String>,
    client: Mutex<Option<Arc<Client>>>,
    requests: Semaphore,
    pub strategy: String,
    pub instruments: Vec<String>,
    pub initial_equity_usd: f64,
    pub fee_bps: f64,
}

impl History {
    pub fn new(
        dsn: Option<String>,
        strategy: String,
        instruments: Vec<String>,
        initial_equity_usd: f64,
        fee_bps: f64,
    ) -> Self {
        Self {
            dsn,
            client: Mutex::new(None),
            requests: Semaphore::new(2),
            strategy,
            instruments,
            initial_equity_usd,
            fee_bps,
        }
    }

    async fn client(&self) -> Result<Arc<Client>> {
        let dsn = self
            .dsn
            .as_deref()
            .context("US stock PostgreSQL is not configured")?;
        let mut slot = self.client.lock().await;
        if let Some(client) = slot.as_ref().filter(|client| !client.is_closed()) {
            return Ok(client.clone());
        }
        let (client, connection) = tokio_postgres::connect(dsn, NoTls)
            .await
            .map_err(|error| super::storage::sql_error("connect US stock history", &error))?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                log::debug!(
                    "{}",
                    super::storage::sql_error("US stock history connection closed", &error)
                );
            }
        });
        client
            .batch_execute("SET statement_timeout TO '6s'")
            .await
            .map_err(|error| {
                super::storage::sql_error("set US stock history query timeout", &error)
            })?;
        let client = Arc::new(client);
        *slot = Some(client.clone());
        Ok(client)
    }

    pub async fn kline(&self, instrument: &str, from_us: i64, to_us: i64) -> Result<KlineView> {
        let _request = self
            .requests
            .try_acquire()
            .context("US stock history is busy")?;
        let scope = [instrument.to_string()];
        let (history, bars) = tokio::time::timeout(QUERY_TIMEOUT, async {
            let client = self.client().await?;
            tokio::try_join!(
                load_positions(&client, &self.strategy, from_us, to_us),
                load_bars(&client, &scope, from_us, to_us),
            )
        })
        .await
        .context("US stock Kline query timed out")??;
        let closes: BTreeMap<_, _> = bars.iter().map(|bar| (bar.bar_end_us, bar.close)).collect();
        let mut signals = changes(&history, &scope)?
            .remove(instrument)
            .unwrap_or_default();
        for signal in &mut signals {
            signal.signal_close = closes.get(&signal.bar_end_us).copied();
        }
        Ok(KlineView {
            instrument: instrument.into(),
            from_us,
            to_us,
            bars,
            signals: signals.into(),
        })
    }

    pub async fn nav(&self, from_us: i64, to_us: i64) -> Result<NavView> {
        let _request = self
            .requests
            .try_acquire()
            .context("US stock history is busy")?;
        let (history, bars, reference_marks) = tokio::time::timeout(QUERY_TIMEOUT, async {
            let client = self.client().await?;
            tokio::try_join!(
                load_positions(&client, &self.strategy, from_us, to_us),
                load_bars(&client, &self.instruments, from_us, to_us),
                load_anchor_marks(&client, &self.instruments, from_us),
            )
        })
        .await
        .context("US stock NAV query timed out")??;
        // Query and replay run independently of the market-data and PG write tasks.
        let instruments = self.instruments.clone();
        let initial_equity = self.initial_equity_usd;
        let fee_bps = self.fee_bps;
        tokio::task::spawn_blocking(move || {
            replay(
                &history,
                &instruments,
                &bars,
                &reference_marks,
                NavWindow {
                    from_us,
                    to_us,
                    initial_equity,
                    fee_bps,
                },
            )
        })
        .await?
    }
}

#[derive(Clone, Debug, Serialize)]
struct Candle {
    #[serde(skip_serializing)]
    instrument: String,
    bar_end_us: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: Option<f64>,
}

impl Candle {
    fn read(row: Row) -> Result<Self> {
        let candle = Self {
            instrument: row.try_get(0)?,
            bar_end_us: row.try_get(1)?,
            open: row.try_get(2)?,
            high: row.try_get(3)?,
            low: row.try_get(4)?,
            close: row.try_get(5)?,
            volume: row.try_get(6)?,
        };
        ensure!(
            candle.bar_end_us > 0
                && candle.bar_end_us % MINUTE_US == 0
                && candle.high.is_finite()
                && candle.low.is_finite()
                && candle.open.is_finite()
                && candle.close.is_finite()
                && candle.low > 0.0
                && candle.low <= candle.open.min(candle.close)
                && candle.high >= candle.open.max(candle.close),
            "invalid minute Kline for {} at {}",
            candle.instrument,
            candle.bar_end_us
        );
        Ok(candle)
    }
}

struct Positions {
    opening: BTreeMap<String, i64>,
    snapshots: Vec<PositionSnapshot>,
}

async fn load_positions(
    client: &Client,
    strategy: &str,
    from_us: i64,
    to_us: i64,
) -> Result<Positions> {
    let rows = client.query(
        "SELECT opening, snapshot FROM (
            (SELECT true AS opening, bar_end_us, snapshot::text
             FROM us_stocks_position_snapshots WHERE strategy_name = $1 AND bar_end_us <= $2 AND published_us <= $2
             ORDER BY bar_end_us DESC LIMIT 1)
            UNION ALL
            (SELECT false AS opening, bar_end_us, snapshot::text
             FROM us_stocks_position_snapshots WHERE strategy_name = $1 AND published_us > $2 AND bar_end_us <= $3)
         ) changes ORDER BY bar_end_us",
        &[&strategy, &from_us, &to_us],
    ).await.map_err(|error| super::storage::sql_error("read US stock position changes", &error))?;
    let mut view = Positions {
        opening: BTreeMap::new(),
        snapshots: Vec::new(),
    };
    for row in rows {
        let is_opening: bool = row.try_get(0)?;
        let serialized: &str = row.try_get(1)?;
        let snapshot: PositionSnapshot = serde_json::from_str(serialized)?;
        ensure!(
            snapshot.published_us >= snapshot.bar_end_us
                && snapshot.published_us <= i64::MAX - MINUTE_US,
            "invalid US stock snapshot publication time"
        );
        if is_opening {
            view.opening.extend(
                snapshot
                    .rows
                    .into_iter()
                    .filter_map(|row| row.target_shares.map(|qty| (row.instrument, qty))),
            );
        } else {
            view.snapshots.push(snapshot);
        }
    }
    Ok(view)
}

async fn load_bars(
    client: &Client,
    instruments: &[String],
    from_us: i64,
    to_us: i64,
) -> Result<Vec<Candle>> {
    client.query(
        "SELECT instrument, bar_end_us, open_price, high_price, low_price, close_price,
                COALESCE(volume_ib, volume_shares::double precision)
         FROM us_stocks_minute_klines WHERE instrument = ANY($1) AND bar_end_us > $2 AND bar_end_us <= $3
         ORDER BY bar_end_us, instrument",
        &[&instruments, &from_us, &to_us],
    ).await.map_err(|error| super::storage::sql_error("read US stock minute Klines", &error))?
        .into_iter().map(Candle::read).collect()
}

async fn load_anchor_marks(
    client: &Client,
    instruments: &[String],
    from_us: i64,
) -> Result<BTreeMap<String, f64>> {
    let rows = client
        .query(
            "SELECT id.instrument, mark.close_price FROM unnest($1::text[]) AS id(instrument)
         JOIN LATERAL (
             SELECT close_price FROM us_stocks_minute_klines
             WHERE instrument = id.instrument AND bar_end_us <= $2 ORDER BY bar_end_us DESC LIMIT 1
         ) AS mark ON true",
            &[&instruments, &from_us],
        )
        .await
        .map_err(|error| super::storage::sql_error("read US stock opening marks", &error))?;
    rows.into_iter()
        .map(|row| {
            let instrument: String = row.try_get(0)?;
            let close: f64 = row.try_get(1)?;
            ensure!(
                close.is_finite() && close > 0.0,
                "invalid opening mark for {instrument}"
            );
            Ok((instrument, close))
        })
        .collect()
}

#[derive(Clone, Debug, Serialize)]
struct Signal {
    bar_end_us: i64,
    published_us: i64,
    target_shares: i64,
    delta_shares: i64,
    signal_close: Option<f64>,
}

impl Signal {
    fn eligible_open(&self) -> i64 {
        let received = self.published_us.max(self.bar_end_us);
        let remainder = received.rem_euclid(MINUTE_US);
        if remainder == 0 {
            received
        } else {
            received + MINUTE_US - remainder
        }
    }
}

fn changes(history: &Positions, universe: &[String]) -> Result<BTreeMap<String, VecDeque<Signal>>> {
    let scope: BTreeSet<_> = universe.iter().map(String::as_str).collect();
    let mut previous = history.opening.clone();
    let mut signals: BTreeMap<String, VecDeque<Signal>> = BTreeMap::new();
    for snapshot in &history.snapshots {
        for row in &snapshot.rows {
            if !row.ready || !scope.contains(row.instrument.as_str()) {
                continue;
            }
            let Some(target) = row.target_shares else {
                continue;
            };
            let before = previous
                .insert(row.instrument.clone(), target)
                .unwrap_or_default();
            let delta = target
                .checked_sub(before)
                .context("US stock share delta overflow")?;
            if delta != 0 {
                signals
                    .entry(row.instrument.clone())
                    .or_default()
                    .push_back(Signal {
                        bar_end_us: snapshot.bar_end_us,
                        published_us: snapshot.published_us,
                        target_shares: target,
                        delta_shares: delta,
                        signal_close: None,
                    });
            }
        }
    }
    Ok(signals)
}

#[derive(Serialize)]
pub(super) struct KlineView {
    instrument: String,
    from_us: i64,
    to_us: i64,
    bars: Vec<Candle>,
    signals: Vec<Signal>,
}

#[derive(Serialize)]
struct NavPoint {
    bar_end_us: i64,
    nav_usd: Option<f64>,
    pnl_usd: Option<f64>,
    fees_usd: f64,
    missing_marks: Vec<String>,
}

#[derive(Serialize)]
pub(super) struct NavView {
    from_us: i64,
    to_us: i64,
    initial_equity_usd: f64,
    fee_bps: f64,
    points: Vec<NavPoint>,
    execution_count: usize,
    pending_instruments: Vec<String>,
    missing_open_marks: Vec<String>,
}

struct NavWindow {
    from_us: i64,
    to_us: i64,
    initial_equity: f64,
    fee_bps: f64,
}

fn replay(
    history: &Positions,
    universe: &[String],
    bars: &[Candle],
    reference_marks: &BTreeMap<String, f64>,
    window: NavWindow,
) -> Result<NavView> {
    let mut result = NavView {
        from_us: window.from_us,
        to_us: window.to_us,
        initial_equity_usd: window.initial_equity,
        fee_bps: window.fee_bps,
        points: Vec::new(),
        execution_count: 0,
        pending_instruments: Vec::new(),
        missing_open_marks: Vec::new(),
    };
    let mut holdings: BTreeMap<_, _> = universe
        .iter()
        .map(|instrument| {
            (
                instrument.as_str(),
                history.opening.get(instrument).copied().unwrap_or_default(),
            )
        })
        .collect();
    let mut cash = window.initial_equity;
    for (&instrument, &qty) in &holdings {
        if qty != 0 {
            if let Some(price) = reference_marks.get(instrument) {
                cash -= qty as f64 * price;
            } else {
                result.missing_open_marks.push(instrument.to_string());
            }
        }
    }
    if bars.is_empty() || !result.missing_open_marks.is_empty() {
        return Ok(result);
    }
    let mut orders = changes(history, universe)?;
    let mut fees = 0.0;
    result.points.push(NavPoint {
        bar_end_us: window.from_us,
        nav_usd: Some(window.initial_equity),
        pnl_usd: Some(0.0),
        fees_usd: 0.0,
        missing_marks: Vec::new(),
    });
    for minute in bars.chunk_by(|left, right| left.bar_end_us == right.bar_end_us) {
        let end = minute[0].bar_end_us;
        let open = end - MINUTE_US;
        let mut marks = BTreeMap::new();
        for bar in minute {
            let instrument = bar.instrument.as_str();
            let Some(held) = holdings.get_mut(instrument) else {
                continue;
            };
            if let Some(pending) = orders.get_mut(instrument) {
                let mut eligible = None;
                while pending
                    .front()
                    .is_some_and(|signal| signal.eligible_open() <= open)
                {
                    eligible = pending.pop_front();
                }
                if let Some(signal) = eligible {
                    let delta = signal
                        .target_shares
                        .checked_sub(*held)
                        .context("US stock fill delta overflow")?;
                    if delta != 0 {
                        let notional = delta as f64 * bar.open;
                        let fee = notional.abs() * window.fee_bps / 10_000.0;
                        cash -= notional + fee;
                        fees += fee;
                        *held = signal.target_shares;
                        result.execution_count += 1;
                    }
                }
            }
            marks.insert(instrument, bar.close);
        }
        let mut equity = cash;
        let mut missing_marks = Vec::new();
        for (&instrument, &qty) in &holdings {
            if qty != 0 {
                if let Some(price) = marks.get(instrument) {
                    equity += qty as f64 * price;
                } else {
                    missing_marks.push(instrument.to_string());
                }
            }
        }
        ensure!(
            equity.is_finite() && fees.is_finite(),
            "US stock theoretical NAV overflow"
        );
        result.points.push(NavPoint {
            bar_end_us: end,
            nav_usd: missing_marks.is_empty().then_some(equity),
            pnl_usd: missing_marks
                .is_empty()
                .then_some(equity - window.initial_equity),
            fees_usd: fees,
            missing_marks,
        });
    }
    result.pending_instruments = orders
        .into_iter()
        .filter_map(|(instrument, pending)| (!pending.is_empty()).then_some(instrument))
        .collect();
    Ok(result)
}

#[cfg(test)]
mod tests;
