//! RapidX executions and settlement statements for `persist_manager`.
//!
//! Runs on its own thread, so neither JSON, hashing nor REST paging touches the
//! account stream. Nothing is written to disk here: `persist_manager` owns the
//! facts and drops duplicates by exchange id, and every start fetches the recent
//! history again. Unacknowledged facts are only kept in memory and resent.
use crate::ltp_persist::FactPublisher;
use crate::ltp_rest::LtpRestClient;
use crate::ltp_statement::STATEMENT_REQUEST_INTERVAL;
use anyhow::{ensure, Context, Result};
use persist_common::{
    rapidx_execution::{ExecutionEvidence, ExecutionRecord},
    rapidx_fact::{RapidXFact, ACK_BYTES},
    rapidx_role::ExecutionRoleRecord,
    rapidx_statement::StatementRecord,
};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashSet, VecDeque},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

const HOUR_MS: i64 = 3_600_000;
const OVERLAP_MS: i64 = 60_000;
const MAX_WAITING: usize = 4096;
const PUSH_QUEUE: usize = 1024;
/// The venue allows 5 execution queries per 10 seconds.
const EXECUTION_REQUEST_INTERVAL: Duration = Duration::from_millis(2100);

#[derive(Clone, Default)]
pub struct FactStatus {
    pub executions_pending: usize,
    pub statements_pending: usize,
    /// History handed over so far, not a promise about the database.
    pub execution_history_end_ms: i64,
    pub statement_history_end_ms: Option<i64>,
}

pub struct FactFeed {
    trades: mpsc::Sender<Value>,
    symbols: mpsc::UnboundedReceiver<String>,
    status: watch::Receiver<FactStatus>,
    finished: oneshot::Receiver<()>,
}

/// How far back a start looks. Longer outages need a larger value once.
fn lookback_ms() -> Result<i64> {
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

impl FactFeed {
    pub async fn start(rest: LtpRestClient, exchange: &'static str) -> Result<Self> {
        let begin = chrono::Utc::now().timestamp_millis() - lookback_ms()?;
        let (trades, trade_rx) = mpsc::channel(PUSH_QUEUE);
        let (symbol_tx, symbols) = mpsc::unbounded_channel();
        let (status_tx, status) = watch::channel(FactStatus {
            execution_history_end_ms: begin,
            ..Default::default()
        });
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
                    Ok::<_, anyhow::Error>((runtime, Outbox::new()?))
                })();
                let (runtime, outbox) = match opened {
                    Ok(opened) => opened,
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                let _ = ready_tx.send(Ok(()));
                runtime.block_on(serve(
                    outbox, rest, exchange, begin, trade_rx, symbol_tx, status_tx,
                ));
                let _ = finished_tx.send(());
            })?;
        ready.await.context("RapidX fact thread did not start")??;
        Ok(Self {
            trades,
            symbols,
            status,
            finished,
        })
    }

    /// Never waits. A push that does not fit is picked up by the next history
    /// request, which always starts before the last one ended.
    pub fn trade(&self, data: Value) {
        if self.trades.try_send(data).is_err() {
            log::warn!("RapidX fact queue full; the trade will come from history");
        }
    }

    pub fn status(&self) -> FactStatus {
        self.status.borrow().clone()
    }

    /// Symbols traded in the recovered history, each reported once.
    pub async fn traded_symbol(&mut self) -> Option<String> {
        self.symbols.recv().await
    }

    /// Gives unacknowledged facts a few seconds; the next start resends the rest.
    pub async fn close(self) {
        drop(self.trades);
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

struct Outbox {
    executions: Lane<ExecutionRecord>,
    roles: Lane<ExecutionRoleRecord>,
    statements: Lane<StatementRecord>,
}

impl Outbox {
    fn new() -> Result<Self> {
        Ok(Self {
            executions: Lane::new()?,
            roles: Lane::new()?,
            statements: Lane::new()?,
        })
    }

    fn execution(
        &mut self,
        row: &Value,
        portfolio: &str,
        exchange: &str,
        rest: bool,
    ) -> Result<bool> {
        let record = ExecutionRecord {
            portfolio: portfolio.into(),
            exchange: exchange.into(),
            execution: ExecutionEvidence::parse(row, portfolio, exchange, rest)?,
        };
        let role = ExecutionRoleRecord::from_row(record.clone(), row)?;
        let mut accepted = self.executions.push(record)?;
        if let Some(role) = role {
            accepted &= self.roles.push(role)?;
        }
        Ok(accepted)
    }

    fn poll(&mut self) -> Result<()> {
        self.executions.poll()?;
        self.roles.poll()?;
        self.statements.poll()
    }

    fn pending(&self) -> (usize, usize) {
        (
            self.executions.unacknowledged.len() + self.roles.unacknowledged.len(),
            self.statements.unacknowledged.len(),
        )
    }
}

enum Rows {
    Executions(Vec<Value>),
    Statements(Vec<StatementRecord>),
}

/// One history window; the reply says whether all of it was taken over.
struct Window {
    end: i64,
    rows: Rows,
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
    statements: bool,
    windows: mpsc::Sender<Window>,
) {
    let name = if statements { "statement" } else { "execution" };
    let mut retry = Duration::from_secs(3);
    loop {
        let now = chrono::Utc::now().timestamp_millis();
        let end = (begin + HOUR_MS).min(now);
        let rows = if statements {
            rest.fetch_statement_history(exchange, begin, end)
                .await
                .map(Rows::Statements)
        } else {
            rest.fetch_transaction_history(exchange, begin, end)
                .await
                .map(Rows::Executions)
        };
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("RapidX {name} history failed, retrying in {retry:?}: {error:#}");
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
        tokio::time::sleep(match (accepted && end < now, statements) {
            (false, _) => Duration::from_secs(30),
            (true, true) => STATEMENT_REQUEST_INTERVAL,
            (true, false) => EXECUTION_REQUEST_INTERVAL,
        })
        .await;
    }
}

async fn serve(
    mut outbox: Outbox,
    rest: LtpRestClient,
    exchange: &'static str,
    begin: i64,
    mut trades: mpsc::Receiver<Value>,
    symbols: mpsc::UnboundedSender<String>,
    status: watch::Sender<FactStatus>,
) {
    let portfolio = rest.portfolio_id().to_string();
    let (window_tx, mut windows) = mpsc::channel(1);
    for statements in [false, true] {
        tokio::spawn(follow_history(
            rest.clone(),
            exchange,
            begin,
            statements,
            window_tx.clone(),
        ));
    }
    let mut reported = BTreeSet::new();
    let mut current = status.borrow().clone();
    let mut tick = tokio::time::interval(Duration::from_millis(25));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut ipc_ok = true;
    let mut deadline = None;
    loop {
        tokio::select! {
            row = trades.recv(), if deadline.is_none() => match row {
                Some(row) => {
                    if let Err(error) = outbox.execution(&row, &portfolio, exchange, false) {
                        log::error!("RapidX trade push not usable: {error:#}");
                    }
                }
                None => deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5)),
            },
            Some(window) = windows.recv() => {
                let mut complete = true;
                match window.rows {
                    Rows::Executions(rows) => {
                        for row in &rows {
                            match outbox.execution(row, &portfolio, exchange, true) {
                                Ok(accepted) => complete &= accepted,
                                Err(error) => {
                                    complete = false;
                                    log::error!("RapidX execution history row: {error:#}");
                                }
                            }
                            if let Some(symbol) = row["sym"].as_str() {
                                if !reported.contains(symbol) {
                                    reported.insert(symbol.to_string());
                                    let _ = symbols.send(symbol.to_string());
                                }
                            }
                        }
                        if complete {
                            current.execution_history_end_ms = window.end;
                        }
                    }
                    Rows::Statements(rows) => {
                        for row in rows {
                            match outbox.statements.push(row) {
                                Ok(accepted) => complete &= accepted,
                                Err(error) => {
                                    complete = false;
                                    log::error!("RapidX statement history row: {error:#}");
                                }
                            }
                        }
                        if complete {
                            current.statement_history_end_ms = Some(window.end);
                        }
                    }
                }
                let _ = window.accepted.send(complete);
            }
            _ = tick.tick() => {
                let result = outbox.poll();
                if let (Err(error), true) = (&result, ipc_ok) {
                    log::error!("RapidX fact IPC failed, retrying: {error:#}");
                }
                ipc_ok = result.is_ok();
            }
        }
        let pending = outbox.pending();
        (current.executions_pending, current.statements_pending) = pending;
        status.send_replace(current.clone());
        if let Some(deadline) = deadline {
            if pending == (0, 0) || tokio::time::Instant::now() >= deadline {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::prelude::*;

    fn row(id: &str) -> Value {
        serde_json::json!({"portfolioId":"123","exchangeType":"BINANCE","businessType":"PERP",
            "sym":"BINANCE_PERP_BTC_USDT","transactionId":id,"orderId":"o","clientOrderId":"7",
            "side":"BUY","quantity":"1","price":"2","createAt":"1000","rpnl":"0","execType":"MAKER",
            "tradingFee":"0","tradingFeeCoin":"","fee":"0","feeCoin":"","rebate":"0","rebateCoin":""})
    }

    #[test]
    fn a_window_is_repeated_until_it_was_taken_over() {
        assert_eq!(next_begin(0, HOUR_MS, false), 0);
        assert_eq!(next_begin(0, HOUR_MS, true), HOUR_MS - OVERLAP_MS);
        assert_eq!(next_begin(1_000, 2_000, true), 1_000);
    }

    #[test]
    fn unacknowledged_facts_are_kept_once_and_released_by_their_ack() {
        std::env::set_var(
            "IPC_NAMESPACE",
            format!("rapidx_facts_{}", std::process::id()),
        );
        let mut outbox = Outbox::new().unwrap();
        // The same history arrives every 30 seconds while nobody acknowledges.
        for _ in 0..3 {
            assert!(outbox.execution(&row("a"), "123", "BINANCE", true).unwrap());
        }
        assert_eq!(outbox.pending(), (2, 0), "one execution and its role");
        outbox.poll().unwrap();
        assert_eq!(outbox.pending(), (2, 0));

        let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
        for (channel, ack) in [
            (ExecutionRecord::ACK_CHANNEL, {
                let execution =
                    ExecutionEvidence::parse(&row("a"), "123", "BINANCE", true).unwrap();
                ExecutionRecord {
                    portfolio: "123".into(),
                    exchange: "BINANCE".into(),
                    execution,
                }
                .ack()
                .unwrap()
            }),
            (ExecutionRoleRecord::ACK_CHANNEL, [0; ACK_BYTES]),
        ] {
            let name = runtime_common::ipc_service_name::build_service_name(&format!(
                "persist_acks/{channel}"
            ));
            let publisher = node
                .service_builder(&ServiceName::new(&name).unwrap())
                .publish_subscribe::<[u8; ACK_BYTES]>()
                .open()
                .unwrap()
                .publisher_builder()
                .create()
                .unwrap();
            publisher.send_copy(ack).unwrap();
            outbox.poll().unwrap();
        }
        // A foreign ack releases nothing.
        assert_eq!(outbox.pending(), (1, 0));

        for id in 0..MAX_WAITING {
            assert!(outbox
                .execution(&row(&format!("full-{id}")), "123", "BINANCE", true)
                .unwrap());
        }
        assert!(
            !outbox
                .execution(&row("one-more"), "123", "BINANCE", true)
                .unwrap(),
            "a full queue must keep the window open"
        );
    }
}
