//! Single business loop. Evidence goes to persist_manager through
//! `PersistChannel`; no automatic order cancellation or cross-account routing is
//! performed on startup/recovery. Strategy attribution is restored from
//! persist_manager; fills recovered by query stay unallocated.
use crate::model::{Intent, OrderKey};
pub use crate::persist::PersistChannel;
#[cfg(feature = "ctp-sdk")]
use crate::restart::ColdRestartRequired;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::fs::{File, OpenOptions};
use std::path::Path;
#[cfg(feature = "ctp-sdk")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "ctp-sdk")]
use std::time::{Duration, Instant};

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    ExecTarget {
        target: crate::ctp::exec::Target,
    },
    Submit {
        intent: Intent,
    },
    Cancel {
        key: OrderKey,
        #[serde(default)]
        execution_route: Option<crate::model::ExecutionRoute>,
    },
    SubmitBatch {
        intents: Vec<Intent>,
    },
    CancelBatch {
        keys: Vec<OrderKey>,
        #[serde(default)]
        execution_route: Option<crate::model::ExecutionRoute>,
    },
    /// Cutover only: credit `lots` (signed) of the unallocated account
    /// position in `market` to `strategy` at cost `price`.
    AssignPosition {
        strategy: String,
        market: String,
        lots: i64,
        price: f64,
    },
    Connections {},
    /// Read-only: queue the account's commission and margin queries for these
    /// active futures ("VENUE:symbol"); results appear in `state` instruments.
    QueryRates {
        contracts: Vec<String>,
    },
    State {},
    Reconcile {},
    Shutdown {},
}

/// Upper bound on one `query_rates` command; CTP serves one rate query per
/// flow-control slot, so a large batch would stall trading prerequisites.
#[cfg(any(feature = "ctp-sdk", test))]
const MAX_RATE_QUERY_CONTRACTS: usize = 64;

/// Validates `query_rates` contracts: 1..=64 distinct native futures.
#[cfg(any(feature = "ctp-sdk", test))]
fn rate_query_contracts(contracts: &[String]) -> Result<Vec<(crate::model::Venue, &str)>> {
    anyhow::ensure!(
        (1..=MAX_RATE_QUERY_CONTRACTS).contains(&contracts.len()),
        "query_rates takes 1..={MAX_RATE_QUERY_CONTRACTS} contracts"
    );
    let mut parsed = Vec::with_capacity(contracts.len());
    for market in contracts {
        let (exchange, symbol) = market
            .split_once(':')
            .with_context(|| format!("query_rates contract without venue: {market}"))?;
        let venue = crate::model::Venue::parse(exchange)?;
        anyhow::ensure!(
            persist_common::cn_futures::is_future_symbol(venue, symbol),
            "query_rates contract is not a native future: {market}"
        );
        anyhow::ensure!(
            !parsed.contains(&(venue, symbol)),
            "duplicate query_rates contract: {market}"
        );
        parsed.push((venue, symbol));
    }
    Ok(parsed)
}

#[cfg(any(feature = "ctp-sdk", feature = "yida-sdk"))]
pub(crate) fn command_order_keys(command: &Command) -> Vec<OrderKey> {
    match command {
        Command::Cancel { key, .. } => vec![*key],
        Command::CancelBatch { keys, .. } => keys.clone(),
        _ => vec![],
    }
}

#[cfg(any(feature = "ctp-sdk", feature = "yida-sdk"))]
pub(crate) fn input_commands() -> Result<CommandInput> {
    CommandInput::stdin()
}

/// Operator JSON-line commands read from non-blocking stdin inside the business
/// loop. Polled at a bounded rate so idle spinning issues no per-iteration syscall.
#[cfg(any(feature = "ctp-sdk", feature = "yida-sdk"))]
pub(crate) struct CommandInput {
    pending: Vec<u8>,
    oversized: bool,
    closed: bool,
    next_read: std::time::Instant,
}
#[cfg(any(feature = "ctp-sdk", feature = "yida-sdk"))]
impl CommandInput {
    const MAX_LINE: usize = 16384;
    const READ_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

    fn stdin() -> Result<Self> {
        // SAFETY: fcntl on the process's own stdin descriptor.
        let flags = unsafe { libc::fcntl(libc::STDIN_FILENO, libc::F_GETFL) };
        anyhow::ensure!(flags >= 0, "read stdin flags");
        let set =
            unsafe { libc::fcntl(libc::STDIN_FILENO, libc::F_SETFL, flags | libc::O_NONBLOCK) };
        anyhow::ensure!(set >= 0, "make stdin non-blocking");
        Ok(Self {
            pending: Vec::with_capacity(Self::MAX_LINE),
            oversized: false,
            closed: false,
            next_read: std::time::Instant::now(),
        })
    }

    /// Same contract as a channel: `Empty` when no complete line is buffered,
    /// `Disconnected` once stdin has closed and every line was delivered.
    pub(crate) fn try_recv(
        &mut self,
    ) -> std::result::Result<Result<Command>, crossbeam_channel::TryRecvError> {
        if let Some(command) = self.next_line() {
            return Ok(command);
        }
        if self.closed {
            return Err(crossbeam_channel::TryRecvError::Disconnected);
        }
        let now = std::time::Instant::now();
        if now < self.next_read {
            return Err(crossbeam_channel::TryRecvError::Empty);
        }
        self.next_read = now + Self::READ_INTERVAL;
        let mut chunk = [0u8; 4096];
        // SAFETY: reads into a local buffer of the given length.
        let n = unsafe { libc::read(libc::STDIN_FILENO, chunk.as_mut_ptr().cast(), chunk.len()) };
        match n {
            0 => self.closed = true,
            n if n > 0 => self.pending.extend_from_slice(&chunk[..n as usize]),
            _ => {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::WouldBlock
                    && error.kind() != std::io::ErrorKind::Interrupted
                {
                    self.closed = true;
                    return Ok(Err(anyhow::anyhow!("command input error")));
                }
            }
        }
        self.next_line()
            .ok_or(crossbeam_channel::TryRecvError::Empty)
    }

    fn next_line(&mut self) -> Option<Result<Command>> {
        loop {
            let Some(end) = self.pending.iter().position(|b| *b == b'\n') else {
                if self.pending.len() > Self::MAX_LINE {
                    self.pending.clear();
                    self.oversized = true;
                }
                return None;
            };
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            if std::mem::take(&mut self.oversized) || line.len() > Self::MAX_LINE + 1 {
                return Some(Err(anyhow::anyhow!("command exceeds 16 KiB")));
            }
            let line = &line[..line.len() - 1];
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            return Some(
                serde_json::from_slice(line).map_err(|_| anyhow::anyhow!("invalid command schema")),
            );
        }
    }
}

pub fn lock_flow(path: &Path) -> Result<File> {
    std::fs::create_dir_all(path).context("create CN futures flow directory")?;
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(path.join(".cn_futures.lock"))
        .context("open CN futures flow lock")?;
    file.try_lock()
        .context("CN futures flow directory already in use")?;
    Ok(file)
}

#[cfg(feature = "ctp-sdk")]
pub fn run(config: crate::config::Config, execute: bool) -> Result<()> {
    anyhow::ensure!(
        config.exec.is_none(),
        "exec requires a combined MD/Trader runtime"
    );
    run_with_strategy(
        config,
        None,
        execute,
        crate::ctp::strategy::NoStrategy,
        &AtomicBool::new(false),
    )
}

/// Whether a factual fill belongs to an order this process submitted.
#[cfg(any(feature = "ctp-sdk", feature = "yida-sdk"))]
pub(crate) fn own_order(core: &crate::core::TradingCore, fill: &crate::model::Fill) -> bool {
    core.fill_order_key(fill)
        .and_then(|key| core.order(key))
        .is_some_and(|order| order.owned)
}

/// Time an SDK call with an unknown outcome gets to reach the venue before
/// an order query may treat its absence as never received.
#[cfg(feature = "ctp-sdk")]
const UNCONFIRMED_GRACE: Duration = Duration::from_secs(3);

#[cfg(feature = "ctp-sdk")]
fn prepare_ctp_contracts(
    session: &mut crate::ctp::session::Session,
    core: &crate::core::TradingCore,
    market_data: Option<&mut crate::ctp::market_data::Feed>,
    contracts: &[(crate::model::Venue, &str)],
    now: std::time::Instant,
) -> Result<()> {
    anyhow::ensure!(
        core.is_ready(),
        "CTP account recovery or settlement pending"
    );
    for &(venue, symbol) in contracts {
        session.require_active_future(venue, symbol)?;
    }
    for &(venue, symbol) in contracts {
        session.request_rates(venue, symbol, now)?;
    }
    if let Some(feed) = market_data {
        anyhow::ensure!(
            feed.subscribe_contracts(contracts, now)?,
            "CTP market data subscription acknowledgement pending"
        );
    }
    anyhow::ensure!(
        contracts
            .iter()
            .all(|&(venue, symbol)| core.instrument(venue, symbol).is_some()),
        "CTP account commission and margin query pending"
    );
    Ok(())
}

/// Requests rules and quotes for a target's contracts without waiting for
/// them: a pending contract waits on its own, never the whole target. Also
/// called periodically for the standing target, so a contract absent from the
/// catalogue or with a failed rate query is requested again.
#[cfg(feature = "ctp-sdk")]
fn request_ctp_target(
    settings: &crate::ctp::exec::Settings,
    target: &crate::ctp::exec::Target,
    strategy: &impl crate::ctp::strategy::Strategy,
    session: &mut crate::ctp::session::Session,
    core: &crate::core::TradingCore,
    feed: Option<&mut crate::ctp::market_data::Feed>,
    now: std::time::Instant,
) -> Result<()> {
    let contracts = crate::ctp::exec::validate_target(settings, target, core, false)?;
    // Held contracts outside the target are flattened to an implicit zero.
    let implicit = strategy.implicit_contracts(target, core);
    let mut known = Vec::with_capacity(contracts.len() + implicit.len());
    let implicit = implicit
        .iter()
        .map(|(venue, symbol)| (*venue, symbol.as_str(), true));
    for (venue, symbol, required) in contracts.into_iter().chain(implicit) {
        let wanted = required || strategy.attributes(&format!("{}:{symbol}", venue.as_str()));
        if wanted && session.require_active_future(venue, symbol).is_ok() {
            session.request_rates(venue, symbol, now)?;
            known.push((venue, symbol));
        }
    }
    if let Some(feed) = feed {
        feed.subscribe_contracts(&known, now)?;
    }
    Ok(())
}

/// Strategy hooks, feed consumption, risk and order submission share this caller thread.
#[cfg(feature = "ctp-sdk")]
pub fn run_with_strategy<S: crate::ctp::strategy::Strategy>(
    config: crate::config::Config,
    market_data: Option<crate::ctp::market_data::Config>,
    execute: bool,
    mut strategy: S,
    stop: &AtomicBool,
) -> Result<()> {
    use crate::core::{SingleLoop, TradingCore};
    use crate::ctp::strategy::{Actions, StrategyContext};
    use crate::ctp::{self, sdk::CtpTrader, session::Session};
    use serde_json::json;
    const WAITING_FOR_TRADER: &str = "CTP trader front offline; waiting for reconnection";
    const WAITING_FOR_MD: &str = "CTP market-data front offline; waiting for reconnection";
    const ACCOUNT_RECONCILIATION: &str = "CTP account query unavailable; reconciliation pending";
    let wait_for_front = market_data.is_some();
    config.validate()?;
    if let Some(ingress) = &config.position_target_ingress {
        if execute {
            anyhow::ensure!(
                config.exec.is_some() && market_data.is_some(),
                "executable target ingress requires exec and combined market data"
            );
        } else {
            ingress.validate_observer()?;
        }
    }
    if let Some(md) = &market_data {
        config.validate_market_data(md)?;
    }
    let placement = if let Some(md) = &market_data {
        crate::placement::Placement::enter_combined(&config.placement, &md.placement)?
    } else {
        crate::placement::Placement::enter(&config.placement)?
    };
    let _flow_lock = lock_flow(&config.flow_directory)?;
    let credentials = config.credentials()?;
    let redactions = [
        &credentials.password,
        &credentials.auth_code,
        &credentials.app_id,
    ]
    .into_iter()
    .map(|s| s.to_string_lossy().into_owned())
    .filter(|s| !s.is_empty())
    .collect();
    let database = config
        .persistence_directory
        .clone()
        .unwrap_or_else(|| config.flow_directory.join("persist_manager"));
    let account_hash = crate::persistence::account_hash(&[
        config.front.as_bytes(),
        credentials.broker.as_bytes(),
        credentials.investor.as_bytes(),
    ]);

    // Both publish inline from this thread; neither creates a worker.
    let mut position_ipc = config
        .position_ipc
        .as_ref()
        .map(|cfg| {
            cn_futures_state::publisher::Producer::start(
                cfg,
                cn_futures_state::Adapter::Ctp,
                &account_hash,
            )
        })
        .transpose()?;
    // Startup recovery opens RocksDB, whose flush/compaction pools outlive the
    // read; spawn them on the background CPUs, not the business CPU.
    let journal = placement.on_background(|| {
        PersistChannel::start(
            &database,
            redactions,
            PersistChannel::persist_manager_sink()?,
        )
    })?;
    let restored = journal.take_previous_ledger();
    let restored_markets = restored.len();
    strategy.restore_ledger(restored)?;
    journal.record(
        json!({"type":"strategy_ledger_restored","markets":restored_markets}),
        true,
    )?;
    let trader = placement.on_sdk(|| CtpTrader::new(&config, credentials, placement.callback()))?;
    let investor = trader
        .investor()
        .to_str()
        .context("invalid InvestorID")?
        .to_owned();
    let mut session = Session::new(config.clone(), investor.clone(), Instant::now());
    let mut core = TradingCore::new(config.risk.clone(), ctp::scope())?;
    core.reserve_orders(config.preallocated_orders)?;
    if wait_for_front {
        core.block(WAITING_FOR_TRADER);
    }
    let mut runtime = SingleLoop {
        core,
        trader,
        execute,
    };
    let mut input = input_commands()?;
    // Network I/O (Manager subscription, target listeners, dominant lookup) runs
    // as local tasks driven from this loop; no I/O thread exists.
    let mut io = cn_futures_target::IoLoop::new(placement.background_hook())?;
    if let Some(source) = config
        .exec
        .as_ref()
        .and_then(|exec| exec.params_redis.as_ref())
    {
        // The one blocking startup read runs off the business CPU.
        placement.on_background(|| ctp::exec_params::start(source, &io))?;
    }
    let mut idle = crate::poll::Idle::new(config.poll);
    let target_ingress = if let Some(cfg) = &config.position_target_ingress {
        Some(if execute {
            cn_futures_target::Ingress::start(cfg, &io)?
        } else {
            cn_futures_target::Ingress::start_observer(cfg, &io)?
        })
    } else {
        None
    };
    // Only the business thread may run on the business CPU; the logger joins
    // the background CPUs before trading.
    placement.pin_background_thread(async_log::thread_id())?;
    let sdk_version = placement.on_sdk(|| ctp::sdk::version(&config.sdk_library))?;
    journal.record(json!({"type":"runtime_start","execute":execute,"exchanges":crate::model::Venue::ALL.map(|v|v.as_str()),"production_mode":config.production_mode,"sdk":sdk_version}), true)?;
    crate::position_ipc::publish(
        &mut position_ipc,
        &runtime.core,
        false,
        false,
        cn_futures_state::RuntimeStatus::Running,
        true,
        crate::position_ipc::Observation::default(),
    );
    placement.on_sdk(|| {
        runtime.trader.start(
            &std::iter::once(config.front.as_str())
                .chain(config.fallback_fronts.iter().map(String::as_str))
                .collect::<Vec<_>>()
                .join(","),
        )
    })?;
    let mut feed = market_data
        .as_ref()
        .map(|md| ctp::market_data::Feed::new(md, &placement, io.spawner()))
        .transpose()?;
    let intruders = placement.business_intruders()?;
    if !intruders.is_empty() {
        log::warn!("threads may run on the business CPU: {intruders:?}");
    }
    journal.record(
        json!({"type":"placement_audit","business_cpu":config.placement.business_cpu,"intruders":intruders}),
        true,
    )?;
    let mut feed_failed = false;
    let mut actions = Actions::default();
    let mut spread_router = ctp::spread::route::Router::default();
    let mut md_latency = ctp::market_data::latency::LatencyStats::new(Instant::now());
    let mut stopping = false;
    let mut commands_open = true;
    let mut transport_online = false;
    let mut transport_progress = Instant::now();
    let mut reconcile_after_account_retry = false;
    // An order or trade report the OMS could not apply: requery the account.
    let mut reconcile_after_event = false;
    let mut next_contract_request = Instant::now();
    let mut order_check_cutoff: Option<Instant> = None;
    let outcome = (|| -> Result<()> {
        while !stopping && !stop.load(Ordering::Acquire) {
            if runtime.trader.placement_fault.load(Ordering::Acquire) {
                runtime.core.block("CTP SDK CPU/NUMA binding failed");
                anyhow::bail!("CTP SDK CPU/NUMA binding failed; no fallback is permitted");
            }
            if runtime.trader.fault.load(Ordering::Acquire) || journal.failed() {
                runtime.core.block(
                    "reliable event ingress/journal failed; stop and reconcile before resubmitting",
                );
                anyhow::bail!(
                "CTP reliable event pipeline failed; existing venue orders have not been cancelled"
            );
            }
            let mut work = false;
            let batch_now = Instant::now();
            io.drive(batch_now);
            for _ in 0..256 {
                let Ok(received) = runtime.trader.events.try_recv() else {
                    break;
                };
                work = true;
                let event = received.event;
                // Persist factual evidence before attempting any parser or strategy association.
                journal.ctp_event(&event, received.received_us, false)?;
                let owns = matches!(
                    event.kind,
                    ctp::ORDER | ctp::TRADE | ctp::QUERY_ORDER | ctp::QUERY_TRADE | ctp::POSITION
                ) && event.present != 0
                    && ctp::text_ref(&event.investor)? == investor
                    && crate::model::Venue::parse(ctp::text_ref(&event.exchange)?).is_ok();
                let mut decoded = if owns {
                    ctp::decode_event(&event)
                } else {
                    Ok(crate::model::DecodedUpdate::None)
                };
                if event.kind == ctp::CONNECTED {
                    journal.record(json!({"type":"trader_connected"}), true)?;
                    transport_online = true;
                    transport_progress = Instant::now();
                    reconcile_after_account_retry = false;
                    runtime.core.connected();
                }
                if event.kind == ctp::DISCONNECTED {
                    journal.record(
                        json!({"type":"trader_disconnected","reason":event.status}),
                        true,
                    )?;
                    transport_online = false;
                    transport_progress = Instant::now();
                    reconcile_after_account_retry = false;
                    runtime.core.disconnect();
                    if wait_for_front {
                        runtime.core.block(WAITING_FOR_TRADER);
                    }
                }
                if event.kind == ctp::INSTRUMENT_STATUS {
                    runtime.core.set_trading_status(
                        crate::model::Venue::parse(ctp::text_ref(&event.exchange)?)?,
                        ctp::text_ref(&event.symbol)?,
                        event.status == i32::from(b'2'),
                    );
                }
                let account_retry = event.kind == ctp::ERROR
                    && session.retries_account_query(event.request, event.error);
                if account_retry && runtime.core.is_ready() {
                    runtime.core.block(ACCOUNT_RECONCILIATION);
                    reconcile_after_account_retry = true;
                    journal.record(json!({"type":"account_query_recovery_pending"}), true)?;
                }
                let snapshot = match session.on_event(event.as_ref(), batch_now, &decoded) {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        let restart = error.downcast::<ColdRestartRequired>()?;
                        return Err(journal.restart_required(
                                &mut runtime.core,
                                restart,
                                json!({"request":event.request,"kind":event.kind,"stage":ctp::kind_name(event.kind),"error_code":event.error,"message":ctp::error_text(&event.message)}),
                            ));
                    }
                };
                if event.error == 0
                    && event.last != 0
                    && matches!(
                        event.kind,
                        ctp::AUTHENTICATED | ctp::LOGGED_IN | ctp::SETTLEMENT_STATUS | ctp::SETTLED
                    )
                {
                    journal.record(
                        json!({"type":"trader_bootstrap_step","stage":ctp::kind_name(event.kind),"request":event.request,"trading_day":ctp::text_ref(&event.trading_day).unwrap_or(""),"front":event.front,"session":event.session}),
                        true,
                    )?;
                }
                if let Some(snapshot) = snapshot {
                    reconcile_after_account_retry = false;
                    // A complete snapshot settles every unconfirmed order.
                    order_check_cutoff = None;
                    reconcile_after_event = false;
                    let trades = snapshot.trades.clone();
                    runtime.core.restore(snapshot)?;
                    strategy.on_recovered(&runtime.core);
                    if !session.settlement_confirmed() {
                        runtime
                            .core
                            .block("settlement not confirmed; read-only queries remain available");
                    }
                    if let Err(error) = journal.reconciled(&mut runtime.core, trades) {
                        runtime.core.block("durable recovery failed");
                        journal.record(
                            json!({"type":"trading_blocked","error":error.to_string()}),
                            true,
                        )?;
                    }
                }
                if let Some(available) = session.take_cash_update() {
                    if reconcile_after_account_retry {
                        session.restart_queries(batch_now)?;
                        reconcile_after_account_retry = false;
                    } else {
                        runtime.core.constrain_cash(available)?;
                    }
                }
                // A result superseded by a full reconciliation has no cutoff.
                if let (Some(rows), Some(marked_by)) =
                    (session.take_order_check(), order_check_cutoff)
                {
                    order_check_cutoff = None;
                    match runtime.core.resolve_unconfirmed(&rows, marked_by) {
                        Ok(resolved) => {
                            let keys: Vec<_> = resolved.iter().map(|r| r.key).collect();
                            journal.orders(&runtime.core, &keys)?;
                            for r in resolved {
                                journal.record(
                                    json!({"type":"unconfirmed_order_resolved","key":r.key,"call":r.call,"outcome":r.outcome}),
                                    true,
                                )?;
                            }
                        }
                        Err(error) => {
                            runtime
                                .core
                                .block("unconfirmed order unresolved; reconcile");
                            journal.record(
                                json!({"type":"trading_blocked","error":format!("{error:#}")}),
                                true,
                            )?;
                        }
                    }
                }
                if let Some(rules) = session.take_rule_update() {
                    for rule in &rules {
                        runtime.trader.prepare_contract(rule.venue, &rule.symbol)?;
                    }
                    runtime.core.replace_instruments(rules)?;
                }
                if session.ready() {
                    let mut new_fill = false;
                    let linked = if let (ctp::TRADE, Ok(crate::model::DecodedUpdate::Trade(fill))) =
                        (event.kind, &mut decoded)
                    {
                        session
                            .spread_orders
                            .link(fill, event.trade_type == ctp::COMBINATION_DERIVED)
                    } else {
                        Ok(())
                    };
                    let outcome = match event.kind {
                        ctp::ORDER | ctp::TRADE if owns => decoded
                            .as_ref()
                            .map_err(|error| anyhow::anyhow!(error.to_string()))
                            .and_then(|parsed| match parsed {
                                crate::model::DecodedUpdate::Order(order) => session
                                    .spread_orders
                                    .apply(&mut runtime.core, order, &event),
                                crate::model::DecodedUpdate::Trade(fill) => linked
                                    .and_then(|()| runtime.core.on_fill(fill))
                                    .map(|new| new_fill = new),
                                _ => Ok(()),
                            }),
                        ctp::INSERT_RESPONSE if event.error != 0 => runtime
                            .trader
                            .response_key(&event)
                            .and_then(|key| session.spread_orders.reject(key, &mut runtime.core)),
                        ctp::CANCEL_RESPONSE if event.error != 0 => runtime
                            .trader
                            .response_key(&event)
                            .map(|key| runtime.core.cancel_failed(&key)),
                        ctp::ERROR if event.error != 0 && !account_retry => Err(anyhow::anyhow!(
                            "uncorrelated CTP error response {}; query before resubmitting",
                            event.error
                        )),
                        _ => Ok(()),
                    };
                    // A fill the OMS could not apply is still a venue fact.
                    if let (true, Ok(crate::model::DecodedUpdate::Trade(fill))) =
                        (event.kind == ctp::TRADE && outcome.is_err(), &decoded)
                    {
                        journal.fill(&runtime.core, fill, None, received.received_us, None)?;
                    }
                    if outcome.is_ok()
                        && matches!(
                            event.kind,
                            ctp::ORDER | ctp::INSERT_RESPONSE | ctp::CANCEL_RESPONSE
                        )
                    {
                        let key = decoded
                            .as_ref()
                            .ok()
                            .and_then(|p| p.order())
                            .map(|o| o.key)
                            .or_else(|| runtime.trader.response_key(&event).ok());
                        if let Some(key) = key {
                            journal.orders(&runtime.core, &session.spread_orders.keys(key)?)?;
                        }
                    }
                    // A counter or venue rejection of our own order backs off its contract.
                    let rejected = match (&outcome, event.kind, &decoded) {
                        (Ok(()), ctp::ORDER, Ok(crate::model::DecodedUpdate::Order(order)))
                            if order.status == crate::model::OrderStatus::Rejected =>
                        {
                            Some(order.key)
                        }
                        (Ok(()), ctp::INSERT_RESPONSE, _) if event.error != 0 => {
                            runtime.trader.response_key(&event).ok()
                        }
                        _ => None,
                    };
                    if let Some(key) = rejected {
                        for child in session.spread_orders.keys(key)? {
                            if let Some(order) =
                                runtime.core.order(&child).filter(|order| order.owned)
                            {
                                strategy.on_rejected(
                                    order.request.venue,
                                    &order.request.symbol,
                                    crate::persistence::now_us(),
                                );
                            }
                        }
                    }
                    if let Err(error) = outcome {
                        reconcile_after_event |= matches!(event.kind, ctp::ORDER | ctp::TRADE);
                        runtime.core.block(
                        "native event could not be reconciled; factual event retained in journal",
                    );
                        journal.record(
                            json!({"type":"trading_blocked","error":error.to_string()}),
                            true,
                        )?;
                    } else if let Ok(update) = &decoded {
                        strategy.on_update(
                            update,
                            StrategyContext {
                                core: &runtime.core,
                                can_trade: execute
                                    && runtime.core.is_ready()
                                    && feed.as_ref().is_some_and(|md| md.ready())
                                    && runtime.trader.events.is_empty(),
                            },
                        )?;
                        if let (true, crate::model::DecodedUpdate::Trade(fill)) = (new_fill, update)
                        {
                            strategy.on_fill(fill, own_order(&runtime.core, fill));
                            journal.ledger(
                                &runtime.core,
                                &strategy.take_ledger_events(),
                                Some((fill, None, received.received_us)),
                            )?;
                        }
                    }
                }
            }
            let now = Instant::now();
            // Refused while another query is in flight; retried on the next pass.
            if reconcile_after_event
                && session.ready()
                && runtime.trader.events.is_empty()
                && session.restart_queries(now).is_ok()
            {
                reconcile_after_event = false;
                journal.record(json!({"type":"event_recovery_pending"}), true)?;
            }
            if runtime.trader.events.is_empty() {
                let control_timeout = session.timed_out(now);
                let front_timeout = !wait_for_front
                    && !transport_online
                    && now.saturating_duration_since(transport_progress)
                        >= Duration::from_millis(config.response_timeout_ms);
                if control_timeout || front_timeout {
                    let restart = if control_timeout && session.account_query_in_flight() {
                        ColdRestartRequired::AccountQuery("CTP account query timed out")
                    } else {
                        ColdRestartRequired::TransportOrControlTimeout
                    };
                    return Err(journal.restart_required(
                        &mut runtime.core,
                        restart,
                        json!({"transport_online":transport_online,"front_timeout":front_timeout,"control_timeout":control_timeout}),
                    ));
                }
                // An SDK call with an unknown outcome leaves only its order
                // unconfirmed; after a grace period one order query settles it.
                if order_check_cutoff.is_none() && session.ready() {
                    if let Some(oldest) = runtime.core.oldest_unconfirmed() {
                        if now.saturating_duration_since(oldest) >= UNCONFIRMED_GRACE {
                            order_check_cutoff =
                                Some(now.checked_sub(UNCONFIRMED_GRACE).unwrap_or(oldest));
                            session.request_order_check();
                            journal.record(json!({"type":"unconfirmed_order_query"}), true)?;
                        }
                    }
                }
                if let Some(kind) = session.request_due(now)? {
                    let id = runtime.trader.next_id()?;
                    let code = runtime.trader.control(kind, id, session.query_target())?;
                    session.sent(kind, id, code, Instant::now())?;
                    work = true;
                }
            }
            // Tick consumption, strategy, risk, OMS and the SDK call all use this thread.
            if let Some(md) = &mut feed {
                for _ in 0..256 {
                    if feed_failed {
                        break;
                    }
                    let queued = md.has_backlog();
                    let event = match md.poll(Instant::now()) {
                        Ok(event) => event,
                        Err(error) if !execute && !error.is::<ColdRestartRequired>() => {
                            // Keep the SDK owner until cold shutdown. Release/Init must not
                            // run on this business loop, and an MD failure must not hide funds.
                            feed_failed = true;
                            strategy.on_market_state(false, md.generation())?;
                            journal.record(
                                json!({"type":"md_unavailable","error":error.to_string(),"account_observation_continues":true}),
                                true,
                            )?;
                            break;
                        }
                        Err(error) => return Err(error),
                    };
                    work |= queued;
                    let Some(event) = event else {
                        if queued {
                            continue;
                        }
                        break;
                    };
                    match event {
                        ctp::market_data::FeedEvent::Tick(tick) => {
                            md_latency.observe(&tick, crate::persistence::now_us(), md.queued());
                            // Only a newer quote for this same contract supersedes this
                            // decision; other contracts' queued quotes are unrelated.
                            let can_trade = execute
                                && runtime.core.is_ready()
                                && md.ready()
                                && !md.newer_contract_quote_queued()
                                && runtime.trader.events.is_empty()
                                && ctp::text_ref(&tick.trading_day)? == runtime.core.trading_day();
                            let mut pair = None;
                            if can_trade && session.spread_age_us(tick.venue).is_some() {
                                let (proceed, selection) = spread_router.select(
                                    &tick,
                                    md.quote_sequence(),
                                    &mut session,
                                    &runtime.core,
                                    &strategy,
                                    crate::persistence::now_us(),
                                )?;
                                if !proceed {
                                    continue;
                                }
                                pair = selection;
                            }
                            let superseded = || {
                                md.newer_contract_quote_queued()
                                    || pair
                                        .as_ref()
                                        .is_some_and(|p| md.superseded(&p.other.symbol, p.sequence))
                            };
                            if pair.is_some() && superseded() {
                                continue;
                            }
                            for quote in
                                std::iter::once(&tick).chain(pair.as_ref().map(|p| &p.other))
                            {
                                strategy.on_tick(
                                    quote,
                                    pair.is_some(),
                                    StrategyContext {
                                        core: &runtime.core,
                                        can_trade,
                                    },
                                    &mut actions,
                                )?;
                                journal.ledger(
                                    &runtime.core,
                                    &strategy.take_ledger_events(),
                                    None,
                                )?;
                                if let Some(note) = strategy.take_wait_note() {
                                    journal.quote_decision(
                                        &note,
                                        quote.received_us,
                                        quote.connection_generation,
                                    )?;
                                }
                            }
                            use ctp::strategy::{ActionOutcome, CtpDispatchChecks};
                            let checks = |runtime: &SingleLoop<CtpTrader>| CtpDispatchChecks {
                                strategy_can_trade: can_trade,
                                execution_enabled: runtime.execute,
                                account_ready: runtime.core.is_ready(),
                                market_data_ready: md.ready(),
                                newer_contract_quote_queued: superseded(),
                                trade_event_backlog: !runtime.trader.events.is_empty(),
                                journal_failed: journal.failed(),
                                trade_ingress_failed: runtime.trader.fault.load(Ordering::Acquire),
                            };
                            if let Some(ref selected) = pair {
                                let gate = checks(&runtime);
                                if gate.can_dispatch() {
                                    if let Some(both) = actions.take_pair() {
                                        ctp::spread::route::dispatch(
                                            &mut runtime,
                                            &mut session.spread_orders,
                                            &journal,
                                            selected.rule,
                                            both,
                                            CtpTrader::insert_spread,
                                        )?;
                                    }
                                }
                                // A selected pair may only leave via a single native call.
                                // Record withheld actions if one algorithm or a gate waited.
                                if actions.remaining() != ctp::strategy::MAX_ACTIONS_PER_TICK {
                                    journal.record(json!({"type":"ctp_spread_withheld",
                                        "symbol":selected.rule.symbol,"checks":gate,
                                        "actions":ctp::strategy::MAX_ACTIONS_PER_TICK-actions.remaining()}),true)?;
                                    drop(actions.drain());
                                }
                                continue;
                            }
                            for action in actions.drain() {
                                let checks = checks(&runtime);
                                let allowed = checks.can_dispatch();
                                let outcome = if allowed {
                                    ctp::strategy::dispatch(&mut runtime, &journal, action, true)?
                                } else {
                                    ActionOutcome::CtpDispatchBlocked {
                                        action,
                                        checks,
                                        quote_received_us: tick.received_us,
                                        quote_generation: tick.connection_generation,
                                    }
                                };
                                // Every CTP order decision outcome belongs in the operator log.
                                journal.strategy_result(&outcome, true)?;
                            }
                        }
                        ctp::market_data::FeedEvent::Connected { generation } => {
                            strategy.on_market_state(false, generation)?;
                            journal.record(
                                json!({"type":"md_connected","generation":generation}),
                                true,
                            )?;
                        }
                        ctp::market_data::FeedEvent::Disconnected { reason } => {
                            strategy.on_market_state(false, md.generation())?;
                            journal.record(
                                json!({"type":"md_disconnected","reason":reason,"gap":true}),
                                true,
                            )?;
                        }
                        ctp::market_data::FeedEvent::Ready { generation } => {
                            strategy.on_market_state(true, generation)?;
                            journal
                                .record(json!({"type":"md_ready","generation":generation}), true)?;
                        }
                        ctp::market_data::FeedEvent::DominantSelected(list) => {
                            journal.record(
                                json!({"type":"md_dominant_selected","trading_day":list.trading_day,"latest_trading_day":list.latest_trading_day,"source":list.source,"calendar_verified":list.calendar_verified,"subscriptions":list.symbols,"generation":md.generation()}),
                                true,
                            )?;
                        }
                        ctp::market_data::FeedEvent::DominantUnavailable { error, trading_day } => {
                            journal.record(
                                json!({"type":"md_dominant_unavailable","trading_day":trading_day,"error":error.to_string(),"retrying":true}),
                                true,
                            )?;
                        }
                    }
                }
                if let Some(stats) = md_latency.take_due(Instant::now()) {
                    journal.record(stats, true)?;
                }
            }
            // Never submit an opening decision ahead of a known backlog of venue events.
            if runtime.trader.events.is_empty() {
                if execute && runtime.core.is_ready() && batch_now >= next_contract_request {
                    next_contract_request = batch_now + Duration::from_secs(1);
                    if let (Some(settings), Some(target)) =
                        (config.exec.as_ref(), strategy.standing_target())
                    {
                        strategy.refresh_scope(&runtime.core);
                        request_ctp_target(
                            settings,
                            &target,
                            &strategy,
                            &mut session,
                            &runtime.core,
                            feed.as_mut(),
                            batch_now,
                        )?;
                    }
                }
                if let Some(ingress) = &target_ingress {
                    anyhow::ensure!(!ingress.is_finished(), "position target ingress stopped");
                    let can_trade = !feed_failed
                        && execute
                        && runtime.core.is_ready()
                        && feed.as_ref().is_some_and(|md| md.ready());
                    let mut audit_error = None;
                    work |= ingress.poll(|target| {
                        let recorded = if execute {
                            anyhow::ensure!(
                                can_trade,
                                "exec target admission requires recovered account and ready MD"
                            );
                            request_ctp_target(
                                config
                                    .exec
                                    .as_ref()
                                    .context("target execution is not configured")?,
                                &target,
                                &strategy,
                                &mut session,
                                &runtime.core,
                                feed.as_mut(),
                                now,
                            )?;
                            let admitted = strategy.on_target(
                                target,
                                StrategyContext {
                                    core: &runtime.core,
                                    can_trade,
                                },
                            )?;
                            journal.target_accepted(&admitted)
                        } else {
                            journal.target_observed(&target)
                        };
                        if let Err(error) = recorded {
                            audit_error = Some(error);
                            anyhow::bail!("target audit unavailable; Exec is stopping");
                        }
                        Ok(())
                    });
                    if let Some(error) = audit_error {
                        return Err(error);
                    }
                }
            }
            if commands_open && runtime.trader.events.is_empty() {
                match input.try_recv() {
                    Ok(command) => {
                        work = true;
                        let day = runtime.core.trading_day().to_owned();
                        let cancel_keys = command
                            .as_ref()
                            .ok()
                            .map(command_order_keys)
                            .unwrap_or_default();
                        let result = match command {
                            Ok(Command::ExecTarget { target }) => {
                                let can_trade = execute
                                    && runtime.core.is_ready()
                                    && feed.as_ref().is_some_and(|md| md.ready());
                                let admit = |settings| {
                                    request_ctp_target(
                                        settings,
                                        &target,
                                        &strategy,
                                        &mut session,
                                        &runtime.core,
                                        feed.as_mut(),
                                        now,
                                    )
                                };
                                let prepared = if can_trade {
                                    config
                                        .exec
                                        .as_ref()
                                        .context("target execution is not configured")
                                        .and_then(admit)
                                } else {
                                    Err(anyhow::anyhow!("exec target admission requires recovered account and ready MD"))
                                };
                                prepared.and_then(|()| {
                                    strategy.on_target(
                                        target,
                                        StrategyContext { core: &runtime.core, can_trade },
                                    )
                                }).map(|target| json!({"type":"exec_target_accepted","target":target,"venue_accepted":false}))
                            }
                            Ok(Command::AssignPosition {
                                strategy: name,
                                market,
                                lots,
                                price,
                            }) => strategy
                                .assign_position(
                                    &runtime.core,
                                    &name,
                                    &market,
                                    lots,
                                    price,
                                    crate::persistence::now_us(),
                                )
                                .and_then(|()| {
                                    journal.ledger(&runtime.core, &strategy.take_ledger_events(), None)
                                })
                                .map(|()| json!({"type":"position_assigned","strategy":name,"market":market,"lots":lots,"price":price})),
                            Ok(Command::State {}) => Ok(
                                json!({"type":"state","state":runtime.core.view(),"account":session.account(),"settlement_confirmed":session.settlement_confirmed()}),
                            ),
                            Ok(Command::Shutdown {}) => {
                                stopping = true;
                                Ok(json!({"type":"shutdown","venue_orders_cancelled":false}))
                            }
                            Ok(Command::QueryRates { contracts }) => (|| {
                                let parsed = rate_query_contracts(&contracts)?;
                                for &(venue, symbol) in &parsed {
                                    session.require_active_future(venue, symbol)?;
                                }
                                for &(venue, symbol) in &parsed {
                                    session.request_rates(venue, symbol, now)?;
                                }
                                Ok(json!({"type":"rates_requested","contracts":contracts}))
                            })(),
                            Ok(Command::Reconcile {}) => {
                                session.restart_queries(Instant::now()).map(|_| {
                                    reconcile_after_account_retry = false;
                                    runtime.core.block("operator-requested reconciliation");
                                    json!({"type":"reconciling"})
                                })
                            }
                            Ok(Command::Submit { .. }) if config.exec.is_some() => {
                                Err(anyhow::anyhow!(
                                    "exec owns account targets; manual submits are disabled"
                                ))
                            }
                            Ok(Command::Submit { .. })
                                if market_data.is_some()
                                    && !feed.as_ref().is_some_and(|md| md.ready()) =>
                            {
                                Err(anyhow::anyhow!(
                                    "MD is not ready; opening decisions are blocked"
                                ))
                            }
                            Ok(Command::Submit { intent }) => (|| {
                                anyhow::ensure!(execute, "execution is disabled");
                                prepare_ctp_contracts(
                                    &mut session,
                                    &runtime.core,
                                    feed.as_mut(),
                                    &[(intent.venue, &intent.symbol)],
                                    now,
                                )?;
                                runtime.submit_planned_with(intent, |prepared| {
                                    journal.prepared(day, prepared, None)
                                }).map(|receipt| json!({"type":"submit_receipt","receipt":receipt}))
                            })(),
                            Ok(Command::Cancel { key, .. }) if session.spread_orders.keys(key)?.len()>1 || ctp::spread::second_leg(&key) =>
                                Err(anyhow::anyhow!("native spread IOC cannot be cancelled by leg")),
                            Ok(Command::Cancel {
                                key,
                                execution_route: None,
                            }) => runtime
                                .cancel_with(&key, |prepared| {
                                    journal.prepared_cancel(prepared)
                                })
                                .map(|_| json!({"type":"cancel_submitted_locally","key":key})),
                            Ok(
                                Command::SubmitBatch { .. }
                                | Command::CancelBatch { .. }
                                | Command::Connections {}
                                | Command::Cancel {
                                    execution_route: Some(_),
                                    ..
                                },
                            ) => Err(anyhow::anyhow!(
                                "native batch/seat commands are available on the Yida runtime only"
                            )),
                            Err(error) => Err(error),
                        };
                        journal.command_state(&runtime.core, &result, cancel_keys)?;
                        journal.record(
                        result.unwrap_or_else(
                            |error| json!({"type":"command_rejected","error":error.to_string()}),
                        ),
                        true,
                    )?;
                    }
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        commands_open = false;
                        stopping = market_data.is_none();
                    }
                    Err(crossbeam_channel::TryRecvError::Empty) => {}
                }
            }
            let md_ready = !feed_failed && feed.as_ref().is_none_or(|md| md.ready());
            let can_trade = runtime.execute
                && runtime.core.is_ready()
                && transport_online
                && md_ready
                && runtime.trader.events.is_empty();
            crate::position_ipc::publish(
                &mut position_ipc,
                &runtime.core,
                transport_online,
                can_trade,
                cn_futures_state::RuntimeStatus::Running,
                false,
                crate::position_ipc::Observation {
                    account: session.account_funds(),
                    position_costs: session.position_costs(),
                    reason: (runtime.core.is_ready()
                        && feed.as_ref().is_some_and(|md| md.waiting_for_front()))
                    .then_some(WAITING_FOR_MD),
                    ..Default::default()
                },
            );
            if work {
                idle.busy();
            } else if wait_for_front && !transport_online {
                std::thread::sleep(Duration::from_millis(10));
            } else {
                idle.wait(|select| {
                    select.recv(&runtime.trader.events);
                    if let Some(md) = &feed {
                        md.wake_on(select);
                    }
                });
            }
        }
        Ok(())
    })();
    let restart = outcome
        .as_ref()
        .err()
        .and_then(|error| error.downcast_ref::<ColdRestartRequired>());
    if let Some(restart) = restart {
        runtime.core.disconnect();
        runtime.core.block(restart.observation_reason());
    } else if outcome.is_err() {
        runtime
            .core
            .block("runtime failed; complete recovery required before trading");
    }
    // The active business loop has ended. SDK lifecycle calls below are cold shutdown work.
    drop(feed.take());
    // SDK Release joins callbacks; a cloned receiver retains the final delivered evidence.
    let tail = runtime.trader.events.clone();
    let fault = runtime.trader.fault.clone();
    let mut core = runtime.core;
    drop(runtime.trader);
    for received in tail.try_iter() {
        let event = received.event;
        journal.ctp_event(&event, received.received_us, true)?;
        if ctp::text_ref(&event.investor).is_ok_and(|v| v == investor)
            && ctp::text_ref(&event.exchange).is_ok_and(|v| crate::model::Venue::parse(v).is_ok())
        {
            if event.kind == ctp::TRADE {
                if let Ok(mut fill) = event.to_fill() {
                    match session
                        .spread_orders
                        .link(&mut fill, event.trade_type == ctp::COMBINATION_DERIVED)
                        .and_then(|()| core.on_fill(&fill))
                    {
                        Ok(false) => {}
                        Ok(true) => journal.fill(&core, &fill, None, received.received_us, None)?,
                        Err(_) => {
                            core.block("shutdown fill requires recovery");
                            journal.fill(&core, &fill, None, received.received_us, None)?;
                        }
                    }
                }
            }
            if event.kind == ctp::ORDER {
                if let Ok(update) = event.to_order() {
                    let key = update.key;
                    if session
                        .spread_orders
                        .apply(&mut core, &update, &event)
                        .is_ok()
                    {
                        journal.orders(&core, &session.spread_orders.keys(key)?)?;
                    } else {
                        core.block("shutdown order requires recovery");
                    }
                }
            }
        }
    }
    journal.state(&core)?;
    let shutdown_ok = !fault.load(Ordering::Acquire);
    crate::position_ipc::publish(
        &mut position_ipc,
        &core,
        false,
        false,
        if (outcome.is_ok() || restart.is_some()) && shutdown_ok {
            cn_futures_state::RuntimeStatus::Stopped
        } else {
            cn_futures_state::RuntimeStatus::Failed
        },
        true,
        crate::position_ipc::Observation::default(),
    );
    journal.record(
        serde_json::json!({
            "type":"runtime_stopped",
            "outcome":if outcome.is_ok() { "ok" } else if restart.is_some() { "cold_restart" } else { "failed" },
            "error":outcome.as_ref().err().map(|error| format!("{error:#}")),
            "exit_status":outcome.as_ref().err().map(crate::restart::exit_status).unwrap_or(0),
            "venue_orders_cancelled":false
        }),
        true,
    )?;
    journal.finish()?;
    if let Some(publisher) = position_ipc {
        publisher.finish()?;
    }
    anyhow::ensure!(
        shutdown_ok,
        "CTP callback pipeline failed on shutdown; evidence retained"
    );
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unknown_and_malformed_commands_fail() {
        assert!(serde_json::from_str::<Command>(r#"{"op":"flatten"}"#).is_err());
        assert!(serde_json::from_str::<Command>(r#"{"op":"state","password":"x"}"#).is_err());
        assert!(serde_json::from_str::<Command>(r#"{"op":"query_rates"}"#).is_err());
        assert!(matches!(
            serde_json::from_str::<Command>(r#"{"op":"query_rates","contracts":["SHFE:hc2705"]}"#),
            Ok(Command::QueryRates { contracts }) if contracts == ["SHFE:hc2705"]
        ));
    }
    #[test]
    fn rate_query_contracts_are_bounded_distinct_futures() {
        let ok = ["SHFE:hc2705", "CZCE:SA701", "DCE:j2701"].map(String::from);
        let parsed = rate_query_contracts(&ok).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[1].1, "SA701");
        assert!(rate_query_contracts(&[]).is_err());
        for bad in ["hc2705", "XXX:hc2705", "SHFE:hc2705-C-3000", "SHFE:"] {
            assert!(rate_query_contracts(&[bad.to_owned()]).is_err(), "{bad}");
        }
        let dup = ["SHFE:hc2705", "SHFE:hc2705"].map(String::from);
        assert!(rate_query_contracts(&dup).is_err());
        let many: Vec<String> = (0..=MAX_RATE_QUERY_CONTRACTS)
            .map(|i| format!("SHFE:rb{}", 2701 + i))
            .collect();
        assert!(rate_query_contracts(&many).is_err());
    }
    #[test]
    fn flow_directory_cannot_be_shared_concurrently() {
        let path =
            std::env::temp_dir().join(format!("cn-futures-flow-lock-{}", std::process::id()));
        let lock = lock_flow(&path).unwrap();
        assert!(lock_flow(&path).is_err());
        drop(lock);
        let lock = lock_flow(&path).unwrap();
        drop(lock);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[cfg(test)]
#[path = "runtime/projection_tests.rs"]
mod projection_tests;
