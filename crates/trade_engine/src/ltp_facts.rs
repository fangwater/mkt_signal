//! RapidX settlement statements for `persist_manager`.
//!
//! Funding, interest and liquidation fees have no push channel. Trades do, and
//! reach `persist_manager` through the order events like on every other venue.
//!
//! Runs on its own thread, so neither JSON, hashing nor REST paging touches the
//! account stream. Nothing is written to disk here: `persist_manager` drops
//! duplicates by statement id, and every start fetches the recent history again.
use crate::ltp_persist::FactPublisher;
use crate::ltp_rest::LtpRestClient;
use crate::ltp_statement::STATEMENT_REQUEST_INTERVAL;
use anyhow::{ensure, Context, Result};
use persist_common::{
    rapidx_fact::{RapidXFact, ACK_BYTES},
    rapidx_statement::StatementRecord,
};
use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

const HOUR_MS: i64 = 3_600_000;
const OVERLAP_MS: i64 = 60_000;
const MAX_WAITING: usize = 4096;

#[derive(Clone, Default)]
pub struct StatementStatus {
    pub pending: usize,
    /// History handed over so far, not a promise about the database.
    pub history_end_ms: Option<i64>,
}

pub struct StatementFeed {
    stop: oneshot::Sender<()>,
    status: watch::Receiver<StatementStatus>,
    finished: oneshot::Receiver<()>,
}

/// How far back a start looks. Longer outages need a larger value once.
pub fn lookback_ms() -> Result<i64> {
    let hours = match std::env::var("RAPIDX_FACT_LOOKBACK_HOURS") {
        Ok(value) => value
            .trim()
            .parse::<i64>()
            .context("RAPIDX_FACT_LOOKBACK_HOURS must be whole hours")?,
        Err(_) => 24,
    };
    ensure!(
        (1..=90 * 24 - 1).contains(&hours),
        "RAPIDX_FACT_LOOKBACK_HOURS must stay inside the venue's 90 days"
    );
    Ok(hours * HOUR_MS)
}

impl StatementFeed {
    pub async fn start(rest: LtpRestClient, exchange: &'static str) -> Result<Self> {
        let begin = chrono::Utc::now().timestamp_millis() - lookback_ms()?;
        let (stop, stopped) = oneshot::channel();
        let (status_tx, status) = watch::channel(StatementStatus::default());
        let (ready_tx, ready) = oneshot::channel();
        let (finished_tx, finished) = oneshot::channel();
        std::thread::Builder::new()
            .name("rapidx-facts".into())
            .spawn(move || {
                runtime_common::hot_core::leave_hot_core();
                // IPC ports belong to the thread that creates them.
                let opened = (|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?;
                    Ok::<_, anyhow::Error>((runtime, Lane::new()?))
                })();
                let (runtime, lane) = match opened {
                    Ok(opened) => opened,
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                let _ = ready_tx.send(Ok(()));
                runtime.block_on(serve(lane, rest, exchange, begin, stopped, status_tx));
                let _ = finished_tx.send(());
            })?;
        ready.await.context("RapidX fact thread did not start")??;
        Ok(Self {
            stop,
            status,
            finished,
        })
    }

    pub fn status(&self) -> StatementStatus {
        self.status.borrow().clone()
    }

    /// Gives unacknowledged facts a few seconds; the next start resends the rest.
    pub async fn close(self) {
        drop(self.stop);
        let _ = tokio::time::timeout(Duration::from_secs(6), self.finished).await;
    }
}

struct Lane<R> {
    publisher: FactPublisher<R>,
    waiting: VecDeque<R>,
    unacknowledged: HashSet<[u8; ACK_BYTES]>,
}

impl<R: RapidXFact> Lane<R> {
    fn new() -> Result<Self> {
        Ok(Self {
            publisher: FactPublisher::new()?,
            waiting: VecDeque::new(),
            unacknowledged: HashSet::new(),
        })
    }

    /// False when there is no room; the caller must offer the fact again.
    fn push(&mut self, record: R) -> Result<bool> {
        let ack = record.ack()?;
        if self.unacknowledged.contains(&ack) {
            return Ok(true);
        }
        if self.waiting.len() >= MAX_WAITING {
            return Ok(false);
        }
        self.unacknowledged.insert(ack);
        self.waiting.push_back(record);
        Ok(true)
    }

    fn poll(&mut self) -> Result<()> {
        while self.publisher.has_capacity() {
            let Some(record) = self.waiting.pop_front() else {
                break;
            };
            self.publisher.enqueue(&record)?;
        }
        for ack in self.publisher.poll()? {
            self.unacknowledged.remove(&ack);
        }
        Ok(())
    }
}

/// One history window; the reply says whether all of it was taken over.
struct Window {
    end: i64,
    rows: Vec<StatementRecord>,
    accepted: oneshot::Sender<bool>,
}

/// Next window start: stay put until the whole window has been taken over.
fn next_begin(begin: i64, end: i64, accepted: bool) -> i64 {
    if accepted {
        (end - OVERLAP_MS).max(begin)
    } else {
        begin
    }
}

async fn follow_history(
    rest: LtpRestClient,
    exchange: &'static str,
    mut begin: i64,
    windows: mpsc::Sender<Window>,
) {
    let mut retry = Duration::from_secs(3);
    loop {
        let now = chrono::Utc::now().timestamp_millis();
        let end = (begin + HOUR_MS).min(now);
        let rows = match rest.fetch_statement_history(exchange, begin, end).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("RapidX statement history failed, retrying in {retry:?}: {error:#}");
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        retry = Duration::from_secs(3);
        let (accepted, reply) = oneshot::channel();
        let window = Window {
            end,
            rows,
            accepted,
        };
        if windows.send(window).await.is_err() {
            return;
        }
        let accepted = reply.await.unwrap_or(false);
        begin = next_begin(begin, end, accepted);
        tokio::time::sleep(if accepted && end < now {
            STATEMENT_REQUEST_INTERVAL
        } else {
            Duration::from_secs(30)
        })
        .await;
    }
}

async fn serve(
    mut lane: Lane<StatementRecord>,
    rest: LtpRestClient,
    exchange: &'static str,
    begin: i64,
    mut stopped: oneshot::Receiver<()>,
    status: watch::Sender<StatementStatus>,
) {
    let (window_tx, mut windows) = mpsc::channel(1);
    tokio::spawn(follow_history(rest, exchange, begin, window_tx));
    let mut current = StatementStatus::default();
    let mut tick = tokio::time::interval(Duration::from_millis(25));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut ipc_ok = true;
    let mut deadline = None;
    loop {
        tokio::select! {
            _ = &mut stopped, if deadline.is_none() => {
                deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
            }
            Some(window) = windows.recv() => {
                let mut complete = true;
                for row in window.rows {
                    match lane.push(row) {
                        Ok(accepted) => complete &= accepted,
                        Err(error) => {
                            complete = false;
                            log::error!("RapidX statement history row: {error:#}");
                        }
                    }
                }
                if complete {
                    current.history_end_ms = Some(window.end);
                }
                let _ = window.accepted.send(complete);
            }
            _ = tick.tick() => {
                let result = lane.poll();
                if let (Err(error), true) = (&result, ipc_ok) {
                    log::error!("RapidX fact IPC failed, retrying: {error:#}");
                }
                ipc_ok = result.is_ok();
            }
        }
        current.pending = lane.unacknowledged.len();
        status.send_replace(current.clone());
        if let Some(deadline) = deadline {
            if current.pending == 0 || tokio::time::Instant::now() >= deadline {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::prelude::*;

    fn row(id: &str) -> StatementRecord {
        let row = serde_json::json!({"portfolioId":123,"exchangeType":"BINANCE","statementId":id,
            "requestId":"r","coin":"USDT","sym":"BINANCE_PERP_BTC_USDT","statementType":"FUNDING_FEE",
            "businessType":"PERP","beforeAvailable":"0","afterAvailable":"0","beforeOverdraw":"0",
            "afterOverdraw":"0","beforeBorrow":"0","afterBorrow":"0","deltaAmount":"0",
            "createAt":1754398800000_i64});
        StatementRecord::parse(&row, "123", "BINANCE").unwrap()
    }

    #[test]
    fn a_window_is_repeated_until_it_was_taken_over() {
        assert_eq!(next_begin(0, HOUR_MS, false), 0);
        assert_eq!(next_begin(0, HOUR_MS, true), HOUR_MS - OVERLAP_MS);
        assert_eq!(next_begin(1_000, 2_000, true), 1_000);
    }

    #[test]
    fn unacknowledged_statements_are_kept_once_and_released_by_their_ack() {
        std::env::set_var(
            "IPC_NAMESPACE",
            format!("rapidx_facts_{}", std::process::id()),
        );
        let mut lane = Lane::new().unwrap();
        // The same history arrives every 30 seconds while nobody acknowledges.
        for _ in 0..3 {
            assert!(lane.push(row("a")).unwrap());
        }
        lane.poll().unwrap();
        assert_eq!(lane.unacknowledged.len(), 1);
        let name = runtime_common::ipc_service_name::build_service_name(&format!(
            "persist_acks/{}",
            StatementRecord::ACK_CHANNEL
        ));
        let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
        let publisher = node
            .service_builder(&ServiceName::new(&name).unwrap())
            .publish_subscribe::<[u8; ACK_BYTES]>()
            .open()
            .unwrap()
            .publisher_builder()
            .create()
            .unwrap();
        // A foreign ack releases nothing.
        publisher.send_copy([0; ACK_BYTES]).unwrap();
        lane.poll().unwrap();
        assert_eq!(lane.unacknowledged.len(), 1);
        publisher.send_copy(row("a").ack().unwrap()).unwrap();
        lane.poll().unwrap();
        assert!(lane.unacknowledged.is_empty());

        for id in 0..MAX_WAITING {
            assert!(lane.push(row(&format!("full-{id}"))).unwrap());
        }
        assert!(
            !lane.push(row("one-more")).unwrap(),
            "a full queue must keep the window open"
        );
    }
}
