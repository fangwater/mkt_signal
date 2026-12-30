//! JP 限时运行。定价、策略、账本和 IPC 由同一线程推进，热路径不访问磁盘。
//! 盘前计划不含账户状态。独立 GET 建账只允许空仓，持仓及订单以私报和查单推进。
use super::{
    latency::Latency,
    ports::{self, Ports, State, NAMES},
    reports, FairPortfolio, Frame, Intent, Plan, RateLimits, StrategyManager,
};
use anyhow::{ensure, Context, Result};
#[path = "fair_funding.rs"]
mod funding;
use fair_cross::{
    decision::{Action, Role},
    sizing::{Account, FeeSnapshot, Native, ATOMS},
    DAY_US,
};
use iceoryx2::{port::publisher::Publisher, prelude::*};
use mkt_parsers::msg::basic_account_msg::{
    split_basic_account_event, BasicAccountEventType as Kind, BasicAccountRiskMsg,
};
use mkt_signal::{
    fair_runtime::pricing::{self, feed::Row},
    mkt_us_sip::msg::UsStockSipMsg,
    strategy::{
        fair_cross_strategy::{
            FairCrossStrategy, OpenLock, QueueWindow, ResidualStats, RiskChange,
            TRIAL_LIQUIDATION_LINE, TRIAL_MAX_ENTRY, TRIAL_RESIDUAL,
        },
        Strategy,
    },
    tf_mkt::msg::{TfMsg, KIND_TRADE},
};
use order_common::{
    QueryEngineResponse, QueryEngineResponseMessage, TradeEngineResponse, TradeRequestKind,
};
use runtime_common::{ipc_service_name::build_service_name, time_util::get_timestamp_us as now};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};
use trade_engine::trade_request::{PreparedTradeRequest, TradeRequestIpcPayload};
#[derive(clap::Args)]
pub(super) struct Args {
    #[command(flatten)]
    execution: super::ExecutionArgs,
    #[arg(long)]
    directory: PathBuf,
    #[arg(long,default_value_t=900,value_parser=clap::value_parser!(u32).range(1..=900))]
    seconds: u32,
    /// 本次运行最多完成的配对归零次数，只允许缩小限时预算。
    #[arg(long, default_value_t=3, value_parser=clap::value_parser!(u64).range(1..=3))]
    max_episodes: u64,
    /// 用实时行情走相同策略，只在进程内模拟零成交 ACK，无订单或查询发布端。
    #[arg(long, conflicts_with = "execute")]
    preview: bool,
    /// 明确授权发送。无此开关永不创建委托发布端。
    #[arg(long)]
    execute: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    kind: String,
    day: String,
    run: u64,
    fee_as_of: String,
    #[serde(default)]
    apply_execution_models: bool,
    plan: Plan,
    mapping: Vec<Mapping>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    id: u16,
    asset: String,
    ticks: [Option<f64>; 3],
    peers: Vec<(String, i8)>,
}

/// 实盘包只接受已核验的合约和持仓方向。研究用的双向推演不能随计划直接进入交易。
fn verified_rx_small_ioc(a: &fair_cross::sizing::Instrument, tick: Option<f64>) -> bool {
    use fair_cross::sizing::{RxSmallIoc, BINANCE};
    let c = &a.contracts[BINANCE];
    a.rx_small_ioc == RxSmallIoc::Disabled
        || (a.rx_small_ioc == RxSmallIoc::Long
            && a.symbol == "XAUUSDT"
            && tick == Some(0.01)
            && c.native_step_atoms == 100_000
            && c.native_atoms_per_lot == a.base_atoms_per_lot
            && c.native_atoms_per_lot.checked_mul(i64::from(c.min_lots)) == Some(100_000)
            && c.min_notional == 5.)
}
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Balance {
    venue: String,
    equity: f64,
    collateral: f64,
    available: f64,
}
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct PairProof {
    asset: usize,
    base_atoms: [i64; 3],
    maintenance: [f64; 3],
    uni_mmr: f64,
}
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Attestation {
    pair: Option<PairProof>,
    kind: String,
    run: u64,
    observed_us: i64,
    started_us: i64,
    gate_refresh_us: i64,
    accounts: [Balance; 3],
}
impl Attestation {
    /// 每帧必须来自当前进程配套的 GET 核验。订阅状态取自 IPC，绝不从账户文件导入。
    fn frame(&self, run: u64, t: i64, after: i64, state: State, seq: u64) -> Option<Frame> {
        let from = self.started_us.min(self.gate_refresh_us);
        if self.kind
            != if self.pair.is_some() {
                "verified_pair"
            } else {
                "verified_flat"
            }
            || self.run != run
            || from <= 0
            || self.started_us <= after
            || self.gate_refresh_us <= after
            || self.started_us.max(self.gate_refresh_us) > self.observed_us
            || self.observed_us > t
            || !state.ready()
        {
            return None;
        }
        for (i, b) in self.accounts.iter().enumerate() {
            if b.venue != ["bitget", "gate", "binance_rx"][i]
                || [b.equity, b.collateral, b.available]
                    .iter()
                    .any(|v| !v.is_finite() || *v <= 0.)
            {
                return None;
            }
        }
        if let Some(p) = &self.pair {
            if !p.uni_mmr.is_finite()
                || p.uni_mmr <= 2.
                || p.base_atoms[2] == 0
                || p.maintenance.iter().enumerate().any(|(i, &m)| {
                    !m.is_finite()
                        || m < 0.
                        || (m > 0.) != (p.base_atoms[i] != 0)
                        || 2. * m >= self.accounts[i].collateral
                })
            {
                return None;
            }
        }
        let accounts = std::array::from_fn(|i| {
            let b = &self.accounts[i];
            let maintenance = self.pair.as_ref().map_or(0., |p| p.maintenance[i]);
            let native = match i {
                0 => Native::BitgetUTA {
                    effective_equity: b.collateral,
                },
                1 => Native::GateUA {
                    r_percent: if maintenance > 0. {
                        100. * b.collateral / maintenance
                    } else {
                        0.
                    },
                },
                _ => Native::BinanceRXPM {
                    uni_mmr: self.pair.as_ref().map_or(0., |p| p.uni_mmr),
                },
            };
            Account {
                ts_us: self.observed_us,
                reconciled_us: from,
                ws_healthy: state.orders[i],
                recovery_ready: state.orders[i],
                native,
                verified_one_way: true,
                equity: b.equity,
                collateral: b.collateral,
                available: b.available,
                maintenance,
                zero_mm_verified: maintenance == 0.,
                other_gross: 0.,
                stress: 0.,
                extra_debit: 0.,
                max_gross: 60.,
                max_leverage: 1.,
                open_above: 2.,
                liquidate_at: TRIAL_LIQUIDATION_LINE,
                warning: false,
                takeover: false,
                buy_open: true,
                sell_open: true,
                reduce: true,
            }
        });
        Some(Frame {
            ts_us: self.observed_us,
            valid_until_us: None,
            fill_seq: seq,
            reconciled: true,
            transfer_pending: false,
            accounts,
        })
    }
}
fn read<T: serde::de::DeserializeOwned>(p: &Path) -> Result<T> {
    serde_json::from_slice(&fs::read(p)?).with_context(|| format!("invalid {}", p.display()))
}
type Pub<T> = Publisher<ipc::Service, T, ()>;
struct Tx {
    orders: Pub<TradeRequestIpcPayload>,
    queries: Pub<ports::Query>,
}
fn publish_port<T: std::fmt::Debug + ZeroCopySend + 'static>(
    service: &str,
    exclusive: bool,
) -> Result<Pub<T>> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let f = node
        .service_builder(&ServiceName::new(&build_service_name(service))?)
        .publish_subscribe::<T>()
        .open()?;
    ensure!(
        f.static_config().history_size() == 0 && f.dynamic_config().number_of_subscribers() == 1,
        "wrong request subscriber count"
    );
    let tx = f.publisher_builder().create()?;
    ensure!(
        !exclusive || f.dynamic_config().number_of_publishers() == 1,
        "competing order writer"
    );
    Ok(tx)
}
impl Tx {
    fn open(v: usize) -> Result<Self> {
        let name = NAMES[v];
        Ok(Self {
            orders: publish_port(&format!("order_reqs/{name}"), true)?,
            queries: publish_port(&format!("query_reqs/{name}"), false)?,
        })
    }
    fn order(&self, packet: &PreparedTradeRequest) -> Result<()> {
        let mut s = self.orders.loan_uninit()?;
        packet
            .write_to_uninit_slot(s.payload_mut())
            .context("invalid trial order length")?;
        // SAFETY: 与 TradeEngHub 相同，write_to_uninit_slot 已初始化长度和已用前缀。
        ensure!(
            unsafe { s.assume_init() }.send()? == 1,
            "uncertain order delivery"
        );
        Ok(())
    }
    fn query(&self, p: &[u8]) -> Result<()> {
        let mut out: ports::Query = [0; ipc_common::iceoryx_publisher::QUERY_REQ_PAYLOAD];
        ensure!(
            !p.is_empty() && p.len() <= out.len(),
            "invalid query length"
        );
        out[..p.len()].copy_from_slice(p);
        ensure!(self.queries.send_copy(out)? == 1, "query not delivered");
        Ok(())
    }
}
#[derive(Clone, Copy, Default, Serialize)]
struct Counters {
    frames: u64,
    prices: u64,
    priced: u64,
    kline_ready: [u64; 2],
    public_trades: [u64; 2],
    queue_checks: u64,
    queue_windows: u64,
    queue_dropped: u64,
    // 限时运行同时只聚焦一个标的。每所仅记录已完整写入的 New 对应的指令号。
    #[serde(skip)]
    queue_prefix: [Option<u64>; 2],
    public_bbo: [u64; 2],
    amplitude_ready: [u64; 2],
    two_sided: [u64; 2],
    place: [u64; 3],
    amend: [u64; 3],
    cancel: [u64; 3],
    private: [u64; 3],
    account_risk: [u64; 3],
    replies: [u64; 3],
    queries: [u64; 3],
    confirmed_cancel_races: u64,
    pair_frames: u64,
    prior_gate_reports: u64,
    paired_episodes: u64,
    completed_episodes: u64,
    errors: u64,
}
#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum Trace {
    Preview {
        intent: Intent,
        evidence: Row,
        funding: funding::Snapshot,
    },
    Intent {
        at: i64,
        intent: Intent,
        evidence: Row,
        funding: funding::Snapshot,
        delivered: bool,
    },
    PriceThrough {
        evidence: fair_cross::order_value::Through,
    },
    QueueFill {
        evidence: mkt_signal::strategy::fair_cross_strategy::FillCheck,
    },
    QueueWindow {
        evidence: QueueWindow,
        offset: usize,
        #[serde(serialize_with = "queue_events")]
        events: [Option<fair_cross::queue::EntryEvent>; CHUNK],
    },
    Response {
        at: i64,
        venue: usize,
        order: i64,
        action: Option<Action>,
        code: i32,
        description: Option<&'static str>,
        confirmed_race: bool,
        success: bool,
    },
    Private {
        at: i64,
        venue: usize,
        #[serde(flatten)]
        receipt: reports::PrivateReceipt,
        seq: u64,
    },
    Query {
        at: i64,
        venue: usize,
        seq: u64,
    },
    Risk {
        at: i64,
        change: RiskChange,
    },
    Audit {
        at: i64,
        seq: u64,
    },
    Inventory {
        at: i64,
        seq: u64,
        asset: usize,
        venue: usize,
        decision: Option<u64>,
        base_atoms: [i64; 3],
        paired_atoms: u64,
        net_atoms: i64,
        via_query: bool,
    },
    Progress {
        at: i64,
        start: i64,
        until: i64,
        open_lock: OpenLock,
        health: State,
        counts: Counters,
        fill_seq: u64,
        active: bool,
        gross: f64,
        locked: bool,
        residual: ResidualStats,
    },
}
// 每批固定大小，不放大原有 Intent 消息。只在冷线程去掉最后一批的空槽。
const CHUNK: usize = 8;
fn queue_events<S: serde::Serializer>(
    events: &[Option<fair_cross::queue::EntryEvent>; CHUNK],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(events.iter().flatten())
}

/// 每个版本在 New 和首张后续盘口分别交付一个前缀和一个增量。保留一半通道给交易日志。
fn record_window(
    strategy: &mut FairCrossStrategy,
    venue: usize,
    writer: &mut rtrb::Producer<Trace>,
    counts: &mut Counters,
) {
    let Some(evidence) = strategy.take_queue_window(venue) else {
        return;
    };
    write_window(strategy, evidence, writer, counts);
}

fn write_window(
    strategy: &FairCrossStrategy,
    evidence: QueueWindow,
    writer: &mut rtrb::Producer<Trace>,
    counts: &mut Counters,
) {
    let w = evidence.window;
    // 若 New 当时因拥堵跳过了整个前缀，恢复后不能输出没有起点的增量。
    let prefix = &mut counts.queue_prefix[usize::from(evidence.key.venue)];
    let previous = prefix.take();
    let start = if w.supplement { w.at_ack } else { 0 };
    let chunks = (w.count - start).div_ceil(CHUNK).max(1);
    if (w.supplement && previous != Some(evidence.key.decision))
        || writer.slots() < writer.buffer().capacity() / 2 + chunks
        || (w.count > 0 && strategy.queue_event(&evidence, w.count - 1).is_none())
    {
        counts.queue_dropped += 1;
        return;
    }
    for part in 0..chunks {
        let offset = start + part * CHUNK;
        let events = std::array::from_fn(|i| strategy.queue_event(&evidence, offset + i));
        if writer
            .push(Trace::QueueWindow {
                evidence,
                offset,
                events,
            })
            .is_err()
        {
            counts.queue_dropped += 1;
            return;
        }
    }
    if !w.supplement && w.after.is_none() {
        *prefix = Some(evidence.key.decision);
    }
    counts.queue_windows += 1;
}

/// 自动停止文件与账户快照由冷线程轮询。订单归因序列化只在此处发生。
fn journal(
    path: &Path,
    mut input: rtrb::Consumer<Trace>,
    mut out: rtrb::Producer<Option<Attestation>>,
) -> Result<()> {
    let mut w = std::io::BufWriter::new(std::io::stdout());
    let mut next = Instant::now();
    let mut last = 0;
    loop {
        while let Ok(ev) = input.pop() {
            if matches!(ev, Trace::Audit { .. }) {
                // 空文件只能唤醒只读进程，不能传递账户状态或交易授权。
                if let Err(e) = fs::write(path.join("audit.request"), []) {
                    eprintln!("account audit unavailable: {e}");
                }
            }
            match ev {
                Trace::Preview {
                    intent,
                    evidence,
                    funding,
                } => writeln!(
                    w,
                    "{}",
                    serde_json::json!({"event":"preview","intent":intent,"evidence":evidence,"funding":funding,
                    "simulated_ack":true,"fills":0,"delivered":false,"from_key":hex::encode(intent.key.encode())})
                )?,
                Trace::Intent {
                    at,
                    intent,
                    evidence,
                    funding,
                    delivered,
                } => writeln!(
                    w,
                    "{}",
                    serde_json::json!({"event":"intent","at":at,"intent":intent,"evidence":evidence,"funding":funding,"delivered":delivered,"from_key":hex::encode(intent.key.encode())})
                )?,
                _ => {
                    serde_json::to_writer(&mut w, &ev)?;
                    w.write_all(b"\n")?;
                }
            }
            w.flush()?;
        }
        if input.is_abandoned() && input.is_empty() {
            return Ok(());
        }
        if Instant::now() >= next {
            next = Instant::now() + Duration::from_millis(100);
            if path.join("STOP").exists() {
                let _ = out.push(None);
            } else if let Ok(a) = read::<Attestation>(&path.join("flat.json")) {
                if a.observed_us > last {
                    let ts = a.observed_us;
                    if out.push(Some(a)).is_ok() {
                        last = ts;
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
}
#[derive(Default, Serialize)]
struct Preview {
    place: [u64; 3],
    amend: [u64; 3],
    cancel: [u64; 3],
    ioc: [u64; 3],
    acknowledgements: u64,
}
impl Preview {
    fn record(&mut self, a: &Intent) -> Result<()> {
        let v = a.key.venue as usize;
        ensure!(v < 3 && a.key.source == 2, "unbound preview intent");
        match a.key.action {
            Action::Place => {
                self.place[v] += 1;
                self.ioc[v] += u64::from(a.is_ioc());
            }
            Action::Amend => self.amend[v] += 1,
            Action::Cancel => self.cancel[v] += 1,
            _ => anyhow::bail!("unexpected preview action"),
        }
        self.acknowledgements += 1;
        Ok(())
    }
}
struct Driver {
    run: u64,
    execute: bool,
    preview: Option<Preview>,
    seconds: u32,
    max_episodes: u64,
    risk: FairPortfolio,
    mgr: StrategyManager,
    ids: Vec<i32>,
    map: Vec<Mapping>,
    indexes: Vec<Option<usize>>,
    funding: funding::Inputs,
    last: Vec<Option<Row>>,
    writer: rtrb::Producer<Trace>,
    tx: Option<[Tx; 3]>,
    fresh: Option<Attestation>,
    health: State,
    counts: Counters,
    latency: Latency,
    clock_audit: Option<Box<super::latency::ClockAudit>>,
    first_priced_us: Option<i64>,
    has_pair: bool,
    start: i64,
    until: i64,
    checked: i64,
    after: i64,
    audit_pending: bool,
    focus: Option<usize>,
    halt: bool,
}
impl Driver {
    fn log(&mut self, ev: Trace) {
        if self.writer.push(ev).is_err() {
            self.halt = true;
            self.risk.stop();
            self.counts.errors += 1;
        }
    }
    fn stop(&mut self) {
        self.halt = true;
        self.risk.stop();
    }
    fn flat(&self) -> bool {
        self.risk.gross() == 0. && !self.risk.has_working() && !self.risk.needs_reconciliation()
    }
    fn progress(&mut self, t: i64) {
        self.log(Trace::Progress {
            at: t,
            start: self.start,
            until: self.until,
            open_lock: self.risk.open_lock(),
            health: self.health,
            counts: self.counts,
            fill_seq: self.risk.fill_seq(),
            active: self.risk.has_working(),
            gross: self.risk.gross(),
            locked: self.risk.locked(),
            residual: self.risk.residual_stats(),
        });
    }
    fn refresh(&mut self, t: i64, begin: bool) -> Result<()> {
        if self.halt
            || !self.health.ready()
            || self.risk.has_working()
            || self.risk.needs_reconciliation()
        {
            return Ok(());
        }
        let Some(a) = self.fresh.as_ref().filter(|a| a.observed_us > self.checked) else {
            return Ok(());
        };
        // 实单只在首次就绪之后独立核空一次。持仓期核账不授予交易时长。
        if self.start == 0
            && self
                .first_priced_us
                .is_none_or(|first| a.started_us <= first)
        {
            return Ok(());
        }
        let Some(f) = a.frame(self.run, t, self.after, self.health, self.risk.fill_seq()) else {
            return Ok(());
        };
        if let Some(p) = &a.pair {
            if self.start == 0
                || self.risk.locked()
                || self.focus != Some(p.asset)
                || self.risk.position_atoms(p.asset) != Some(p.base_atoms)
            {
                return Ok(());
            }
            ensure!(
                self.risk.refresh_pair_trial(t, p.asset, p.base_atoms, f),
                "inconsistent pair account state"
            );
            self.counts.pair_frames += 1;
        } else {
            if !self.flat() {
                return Ok(());
            }
            if self.start == 0 {
                if !begin || !self.execute {
                    return Ok(());
                }
                self.start = t;
                self.until = t + i64::from(self.seconds) * 1_000_000;
                self.risk.bound_trial(self.until, TRIAL_MAX_ENTRY)?;
                self.risk.budget_residuals(true)?;
                ensure!(self.tx.is_some(), "missing preallocated trial ports");
            }
            ensure!(
                self.risk.refresh_flat_trial(t, f),
                "inconsistent trial account state"
            );
        }
        self.checked = f.ts_us;
        self.counts.frames += 1;
        Ok(())
    }
    fn inventory(&mut self, at: i64, venue: usize, via_query: bool) -> Result<()> {
        let asset = self.focus.context("missing inventory owner")?;
        let a = self
            .risk
            .position_atoms(asset)
            .context("position overflow")?;
        let net_atoms = a[0]
            .checked_add(a[1])
            .and_then(|n| n.checked_add(a[2]))
            .context("net overflow")?;
        let paired_atoms = if a[2] == 0 {
            0
        } else {
            a[2].unsigned_abs().min(
                a[..2]
                    .iter()
                    .filter(|v| v.signum() == -a[2].signum())
                    .map(|v| v.unsigned_abs())
                    .sum(),
            )
        };
        let decision = self
            .mgr
            .fair_cross_mut(self.ids[asset])
            .and_then(|s| s.last_fill_key())
            .map(|k| k.decision);
        if paired_atoms > 0 && net_atoms == 0 && !self.has_pair {
            self.has_pair = true;
            self.counts.paired_episodes += 1;
        }
        if self.has_pair && a == [0; 3] {
            self.has_pair = false;
            self.counts.completed_episodes += 1;
        }
        self.audit_pending = net_atoms == 0;
        self.log(Trace::Inventory {
            at,
            seq: self.risk.fill_seq(),
            asset,
            venue,
            decision,
            base_atoms: a,
            paired_atoms,
            net_atoms,
            via_query,
        });
        Ok(())
    }
    /// 只读观察使用启动时的独立核空。真实发送仍须在首个可定价时刻后重新核空。
    fn begin_preview(&mut self, t: i64) -> Result<()> {
        ensure!(
            self.preview.is_some() && !self.execute && self.tx.is_none() && self.start == 0,
            "invalid preview mode"
        );
        if self.halt || t >= self.until || !self.flat() {
            return Ok(());
        }
        let Some(f) = self
            .fresh
            .as_ref()
            .filter(|a| a.pair.is_none())
            .and_then(|a| a.frame(self.run, t, 0, self.health, 0))
        else {
            return Ok(());
        };
        self.risk.bound_trial(self.until, TRIAL_MAX_ENTRY)?;
        self.risk.budget_residuals(false)?;
        ensure!(
            self.risk.refresh_flat_trial(t, f),
            "preview missing flat account"
        );
        self.start = t;
        self.counts.frames += 1;
        Ok(())
    }
    fn dispatch(&mut self) -> Result<()> {
        while let Some(a) = self.risk.pop() {
            let i = a.key.asset as usize;
            let v = a.key.venue as usize;
            // 只有实单持有发送端。Shadow 和实单共用委托构造、价格网格与限额。
            let bound = if self.execute {
                a.key.source == 3 && self.tx.is_some() && self.preview.is_none()
            } else {
                a.key.source == 2 && self.tx.is_none() && self.preview.is_some()
            };
            ensure!(
                bound && a.key.run == self.run && v < 3,
                "unbound trial decision"
            );
            let row = self.last[i].context("missing trial price evidence")?;
            let packet = self
                .mgr
                .fair_cross_mut(self.ids[i])
                .context("missing order owner")?
                .prepare_intent(&a)?;
            if a.key.action != Action::Cancel {
                let tick = self.map[i].ticks[v].context("unmapped order")?;
                ensure!(
                    (a.price / tick - (a.price / tick).round()).abs() < 1e-6,
                    "off-tick trial price"
                );
                if a.key.role == Role::Entry {
                    ensure!(
                        a.price * a.sizing.base_atoms as f64 <= TRIAL_MAX_ENTRY * ATOMS as f64
                            && a.key.time_us < self.until
                            && !self.halt,
                        "unapproved trial entry"
                    );
                }
            }
            self.focus = Some(i);
            if let Some(preview) = &mut self.preview {
                // 原生报文只在本地解码核查，模拟 ACK 只回到当前进程的订单簿。
                super::wire_check(&a, &packet)?;
                super::shadow::acknowledge_empty(&self.risk, &mut self.mgr, &a, a.key.time_us)?;
                preview.record(&a)?;
                self.log(Trace::Preview {
                    intent: a,
                    evidence: row,
                    funding: self.funding.snapshot(i),
                });
                if let Some(s) = self.mgr.fair_cross_mut(self.ids[i]) {
                    record_window(s, v, &mut self.writer, &mut self.counts);
                }
                continue;
            }
            match a.key.action {
                Action::Place => self.counts.place[v] += 1,
                Action::Amend => self.counts.amend[v] += 1,
                Action::Cancel => self.counts.cancel[v] += 1,
                _ => anyhow::bail!("unexpected action"),
            }
            let at = now();
            let sent = self.tx.as_ref().context("missing order port")?[v].order(&packet);
            self.log(Trace::Intent {
                at,
                intent: a,
                evidence: row,
                funding: self.funding.snapshot(i),
                delivered: sent.is_ok(),
            });
            if sent.is_err() {
                self.counts.errors += 1;
                self.stop();
            }
        }
        if self.focus.is_some() && self.flat() {
            self.focus = None;
            if self.counts.completed_episodes >= self.max_episodes {
                self.stop();
            }
        }
        Ok(())
    }
    // 只有入队补算和同价逐笔可推进本序号，序列化继续交给原有冷线程。
    fn record_queue_check(&mut self) {
        if let Some(evidence) = self.risk.fill_check_since(self.counts.queue_checks) {
            self.counts.queue_checks = evidence.seq;
            if self.writer.slots() <= self.writer.buffer().capacity() / 2
                || self.writer.push(Trace::QueueFill { evidence }).is_err()
            {
                self.counts.queue_dropped += 1;
            }
        }
    }
    fn observe_flow(
        &mut self,
        asset: usize,
        t: i64,
        flow: Option<pricing::feed::PublicFlow>,
    ) -> Result<()> {
        use pricing::feed::PublicFlow;
        if self.indexes.get(asset).is_some_and(Option::is_some) {
            match flow {
                Some(PublicFlow::Level(v, _)) => self.counts.public_bbo[v] += 1,
                Some(PublicFlow::Print(v, ..)) => self.counts.public_trades[v] += 1,
                _ => {}
            }
        }
        let Some(i) = self.focus else { return Ok(()) };
        if self.indexes.get(asset).copied().flatten() != Some(i) {
            return Ok(());
        }
        let s = self
            .mgr
            .fair_cross_mut(self.ids[i])
            .context("missing FIFO owner")?;
        let evidence = match flow {
            Some(PublicFlow::Level(v, b)) => {
                let e = s.observe_bbo(t, v, b);
                record_window(s, v, &mut self.writer, &mut self.counts);
                e
            }
            Some(PublicFlow::Print(v, at, side, px, qty)) => {
                s.observe_print(t, v, at, side, px, qty)
            }
            Some(PublicFlow::Reset) => {
                s.reset_fifo();
                None
            }
            None => None,
        };
        if let Some(evidence) = evidence {
            self.log(Trace::PriceThrough { evidence });
        }
        if matches!(flow, Some(PublicFlow::Print(..))) {
            self.record_queue_check();
        }
        if evidence.is_some() || matches!(flow, Some(PublicFlow::Print(..))) {
            self.dispatch()?;
        }
        Ok(())
    }
    fn observe_market(&mut self, m: &TfMsg, t: i64) {
        // 迟到的同区间成交只使缓存失效。既不重放原决策，也不因成交单独启动定价。
        if m.kind == KIND_TRADE && matches!(m.venue, 0 | 2) {
            if let Some(i) = self
                .indexes
                .get(m.asset as usize)
                .copied()
                .flatten()
                .filter(|i| Some(*i) == self.focus)
            {
                let pulse = self.last[i]
                    .as_ref()
                    .and_then(|r| r.price.discovery.as_ref())
                    .and_then(|d| if m.venue == 0 { d.binance } else { d.bitget });
                if pulse.is_some_and(|b| {
                    m.match_us / 1000 <= b.source_us / 1000 && t - b.source_us < 100_000
                }) {
                    if let Some(s) = self.mgr.fair_cross_mut(self.ids[i]) {
                        s.clear_discovery(m.venue == 0);
                    }
                }
            }
        }
        if self.start > 0
            && t >= self.start
            && t < self.until
            && !self.halt
            && self
                .indexes
                .get(m.asset as usize)
                .is_some_and(Option::is_some)
        {
            self.latency.observe(m, t);
        }
    }
    fn price(&mut self, row: Row) -> Result<()> {
        let emitted = now();
        let t = row.price.decision_us;
        self.counts.prices += 1;
        let i = self
            .indexes
            .get(row.asset as usize)
            .copied()
            .flatten()
            .context("price symbol outside the order plan")?;
        let ready = row.price.status == "ok"
            && [row.price.bitget, row.price.gate]
                .iter()
                .flatten()
                .any(|l| l.status == "ok" && l.fair_price.is_some());
        for (v, leg) in [row.price.bitget.as_ref(), row.price.gate.as_ref()]
            .into_iter()
            .enumerate()
        {
            if let Some(l) = leg {
                self.counts.kline_ready[v] += u64::from(l.slow_bp.is_some());
                if let Some(day) = l.intraday {
                    self.counts.amplitude_ready[v] += u64::from(day.width_bp.is_some());
                    self.counts.two_sided[v] +=
                        u64::from(day.regime() == fair_cross::spread::Regime::TwoSided);
                }
            }
        }
        if let Some(a) = &mut self.clock_audit {
            a.price(&row, emitted, ready);
        }
        if ready {
            if self.first_priced_us.is_none() {
                self.first_priced_us = Some(t);
                if self.execute {
                    self.log(Trace::Audit { at: t, seq: 0 });
                }
            }
            self.counts.priced += 1;
            if self.start > 0
                && !self.halt
                && t < self.until
                && matches!(row.close, "binance" | "same_ms")
            {
                self.latency
                    .read_decision
                    .add(emitted.saturating_sub(row.visible_us));
                self.latency
                    .match_decision
                    .add(emitted.saturating_sub(row.price.bn.source_us));
            }
        }
        if self.start == 0 && ready {
            if self.preview.is_some() {
                self.begin_preview(t)?;
            } else if self.execute {
                self.refresh(t, true)?;
            }
        }
        // 预热及单组占用期间，其他标的持续更新信号历史，不审批新单。
        if self.start == 0 || self.focus.is_some_and(|active| active != i) {
            self.mgr
                .fair_cross_mut(self.ids[i])
                .context("missing observer")?
                .observe_signals(&row.price, row.signal_terms());
            return Ok(());
        }
        if self.halt && self.focus.is_none() {
            return Ok(());
        }
        let ahead = self.last.get_mut(i).context("unexpected target")?;
        *ahead = Some(row);
        self.mgr
            .fair_cross_mut(self.ids[i])
            .context("missing owner")?
            .handle_row_price(&row.price, row.signal_terms());
        self.dispatch()
    }
    fn clock(&mut self, t: i64) -> Result<()> {
        if self.start == 0 {
            return Ok(());
        }
        if t >= self.until {
            self.stop();
        }
        if self.execute && !self.halt {
            self.refresh(t, false)?;
            // 仅净量归零且委托已终态时请求一次独立对账，不以 GET 成败控制持仓。
            if self.audit_pending && !self.risk.has_working() && !self.risk.needs_reconciliation() {
                self.audit_pending = false;
                self.log(Trace::Audit {
                    at: t,
                    seq: self.risk.fill_seq(),
                });
            }
        }
        ensure!(self.risk.advance(t), "trial clock rollback");
        if let Some(i) = self.focus {
            let s = self
                .mgr
                .fair_cross_mut(self.ids[i])
                .context("missing trial owner")?;
            s.handle_period_clock(t);
            if !self.execute {
                ensure!(!self.risk.needs_reconciliation(), "simulated ACK pending");
                return self.dispatch();
            }
            if let Some((name, packet)) = s.take_due_query()? {
                let v = NAMES
                    .iter()
                    .position(|&s| s == name)
                    .context("unknown query venue")?;
                self.counts.queries[v] += 1;
                if self.tx.as_ref().context("missing query port")?[v]
                    .query(&packet)
                    .is_err()
                {
                    self.stop();
                    self.counts.errors += 1;
                }
            }
            self.dispatch()?;
        }
        Ok(())
    }
}
impl Driver {
    fn incoming(&mut self, p: &mut Ports) -> Result<()> {
        p.private(|v, k, b| {
            let at = now();
            if k == Kind::AccountRisk {
                let (_, _, data) = split_basic_account_event(b).context("bad risk header")?;
                let a = BasicAccountRiskMsg::from_bytes(data)?;
                self.counts.account_risk[v] += 1;
                if let Some(change) = self.risk.account_risk(v, &a) {
                    self.log(Trace::Risk { at, change });
                    if self.execute && change.liquidation_risk {
                        self.stop();
                    }
                    if let Some(i) = self.focus {
                        self.mgr
                            .fair_cross_mut(self.ids[i])
                            .context("missing trial owner")?
                            .handle_period_clock(at);
                        self.dispatch()?;
                    }
                }
                return Ok(());
            }
            if !self.execute || self.start == 0 {
                return Ok(());
            }
            if k == Kind::OrderUpdate {
                ensure!(self.risk.advance(at), "private clock rollback");
                let old = self.risk.fill_seq();
                let receipt = reports::apply_private_since(
                    &self.risk,
                    &mut self.mgr,
                    b,
                    at,
                    Some(self.start),
                )?;
                if receipt.prior_flat {
                    self.counts.prior_gate_reports += 1;
                } else {
                    self.counts.private[v] += 1;
                }
                if old != self.risk.fill_seq() {
                    self.after = at;
                }
                self.log(Trace::Private {
                    at,
                    venue: v,
                    receipt,
                    seq: self.risk.fill_seq(),
                });
                if let Some(s) = self
                    .focus
                    .and_then(|i| self.mgr.fair_cross_mut(self.ids[i]))
                {
                    record_window(s, v, &mut self.writer, &mut self.counts);
                }
                self.record_queue_check();
                if old != self.risk.fill_seq() {
                    self.inventory(at, v, false)?;
                }
                self.dispatch()?;
            }
            Ok(())
        })?;
        for (i, v) in p.venues.iter().enumerate() {
            for _ in 0..64 {
                let Some(r) = v.responses.receive()? else {
                    break;
                };
                if !self.execute || self.start == 0 {
                    continue;
                }
                let at = now();
                let response = mkt_signal::pre_trade::trade_eng_channel::decode_trade_response(
                    r.payload(),
                    false,
                );
                ensure!(self.risk.advance(at), "response clock rollback");
                reports::apply_transport(&self.risk, &mut self.mgr, r.payload())?;
                self.counts.replies[i] += 1;
                let confirmed_race =
                    !response.is_request_success() && self.risk.confirmed_cancel_race(i, &response);
                self.log(Trace::Response {
                    at,
                    venue: i,
                    order: response.client_order_id(),
                    action: match response.request_kind() {
                        TradeRequestKind::Open => Some(Action::Place),
                        TradeRequestKind::Modify => Some(Action::Amend),
                        TradeRequestKind::Cancel => Some(Action::Cancel),
                        TradeRequestKind::Other => None,
                    },
                    code: response.error_code(),
                    description: (!response.is_request_success())
                        .then(|| {
                            response.exchange_enum().and_then(|ex| {
                                order_common::trade_error_code::describe_trade_error_code(
                                    ex,
                                    response.error_code(),
                                )
                            })
                        })
                        .flatten(),
                    confirmed_race,
                    success: response.is_request_success(),
                });
                if !response.is_request_success() {
                    if confirmed_race {
                        self.counts.confirmed_cancel_races += 1;
                    } else {
                        self.stop();
                        self.counts.errors += 1;
                    }
                }
                self.dispatch()?;
            }
            for _ in 0..64 {
                let Some(r) = v.queries.receive()? else { break };
                let q = QueryEngineResponseMessage::from_payload(r.payload())?;
                // 面板补查 Gate 权益共用 query_resps，不能按订单推进。
                if !self.execute || self.start == 0 || q.client_query_id() <= 0 {
                    continue;
                }
                let at = now();
                let old = self.risk.fill_seq();
                ensure!(self.risk.advance(at), "query clock rollback");
                reports::apply_query(&self.risk, &mut self.mgr, r.payload())?;
                if old != self.risk.fill_seq() {
                    self.after = at;
                }
                self.log(Trace::Query {
                    at,
                    venue: i,
                    seq: self.risk.fill_seq(),
                });
                if old != self.risk.fill_seq() {
                    self.inventory(at, i, true)?;
                }
                self.dispatch()?;
            }
        }
        Ok(())
    }
}
fn load(args: &Args, tx: rtrb::Producer<Trace>) -> Result<(Driver, pricing::feed::Engine)> {
    let dir = &args.directory;
    let mut c: Config = read(&dir.join("session.json"))?;
    let start = fair_cross::midnight(&c.day)?;
    let t = now();
    ensure!(
        c.kind == "bounded_trial" && c.run > 0 && t >= start && t + 2_400_000_000 < start + DAY_US,
        "invalid trial window"
    );
    let fees: FeeSnapshot = read(&dir.join("fees.json"))?;
    let fee_time = chrono::DateTime::parse_from_rfc3339(&c.fee_as_of)?.timestamp_micros();
    ensure!(
        c.fee_as_of == fees.as_of_utc && (start..=t).contains(&fee_time),
        "wrong fee day"
    );
    fees.apply(&mut c.plan)?;
    let n = c.mapping.len();
    let table = mkt_signal::tf_mkt::symbols::SymbolTable::load(&dir.join("symbols.json"))?;
    let engine = pricing::load(&dir.join("online.json"), false, t)?;
    let mut indexes = vec![None; engine.peers.len()];
    ensure!(
        engine.day == start
            && n == c.plan.assets.len()
            && table.assets.len() == engine.peers.len()
            && n == (0..engine.peers.len())
                .filter(|&id| engine.online_asset(id).is_some())
                .count(),
        "unexpected pricing configuration"
    );
    for (i, (m, a)) in c.mapping.iter().zip(&c.plan.assets).enumerate() {
        ensure!(
            a.contracts
                .iter()
                .all(|k| !k.enabled || k.funding.is_some()),
            "missing funding timestamp"
        );
        let id = m.id as usize;
        let source = table.assets.get(id).context("invalid symbol id")?;
        ensure!(
            indexes[id].replace(i).is_none()
                && a.symbol == format!("{}USDT", m.asset)
                && a.initial_positions == [0; 3]
                && verified_rx_small_ioc(a, m.ticks[2])
                && source.bn == a.symbol
                && source.peers == m.peers
                && engine.online_asset(id) == Some(a.symbol.as_str())
                && (!a.contracts[0].enabled
                    || (source.bitget.as_deref() == Some(a.symbol.as_str())
                        && engine.has_leg(id, fair_cross::Venue::Bitget)))
                && (!a.contracts[1].enabled
                    || (source
                        .gate
                        .as_ref()
                        .is_some_and(|s| fair_cross::sizing::gate_symbol_matches(&a.symbol, s))
                        && engine.has_leg(id, fair_cross::Venue::Gate)))
                && a.contracts[2].enabled
                && a.contracts[..2].iter().any(|v| v.enabled)
                && (start..=t).contains(&a.valid_from_us)
                && a.valid_until_us < start + DAY_US
                && a.valid_until_us > t + 2_400_000_000
                && a.contracts
                    .iter()
                    .zip(m.ticks)
                    .all(|(x, p)| x.enabled == p.is_some()
                        && p.is_none_or(|x| x.is_finite() && x > 0.)
                        && x.im_rate == 1.
                        && x.mm_rate == 1.),
            "invalid or unverified instrument {}",
            i
        );
    }
    let limits: RateLimits = read(&dir.join("rate_limits.json"))?;
    ensure!(
        c.plan.limits.reconcile_ttl_us == 0
            && c.plan.limits.book_ttl_us == 500_000
            && c.plan.limits.capital <= 6000.
            && c.plan.limits.entry_fraction <= 0.01
            && c.plan.limits.slice_fraction <= 0.75,
        "unexpected trial limits"
    );
    ensure!(
        c.apply_execution_models == args.execution.apply_execution_models
            && (!c.apply_execution_models
                || args.execution.execution_models.as_ref()
                    == Some(&dir.join("execution-models.json")))
            && args.execution.decision_plan.as_ref()
                == dir
                    .join("decision-plan.json")
                    .is_file()
                    .then(|| dir.join("decision-plan.json"))
                    .as_ref()
            && args.execution.spread_plan.as_ref()
                == dir
                    .join("spread-plan.json")
                    .is_file()
                    .then(|| dir.join("spread-plan.json"))
                    .as_ref(),
        "execution models must match the dated trial package"
    );
    let funding = funding::Inputs::new(&table, &c.plan)?;
    let risk = FairPortfolio::with_limits(c.plan, c.run, 1, 100_000, limits)?;
    args.execution.install(&risk)?;
    let mut mgr = StrategyManager::new();
    let ids = (0..n)
        .map(|i| risk.register(&mut mgr, i))
        .collect::<Result<Vec<_>>>()?;
    let driver = Driver {
        run: c.run,
        execute: args.execute,
        preview: args.preview.then(Preview::default),
        seconds: args.seconds,
        max_episodes: args.max_episodes,
        risk,
        mgr,
        ids,
        map: c.mapping,
        clock_audit: (!args.execute).then(Box::default),
        indexes,
        funding,
        last: vec![None; n],
        writer: tx,
        tx: None,
        fresh: None,
        health: State::default(),
        counts: Counters::default(),
        latency: Latency::default(),
        first_priced_us: None,
        has_pair: false,
        start: 0,
        until: 0,
        checked: 0,
        after: 0,
        audit_pending: false,
        focus: None,
        halt: false,
    };
    Ok((driver, engine))
}

pub(super) fn run(args: Args) -> Result<()> {
    ensure!(
        std::env::var("TRADE_ENGINE_READ_ONLY").as_deref()
            == Ok(if args.execute { "0" } else { "1" }),
        "trial permission mismatch"
    );
    ensure!(
        !(args.preview && args.execute),
        "preview cannot send orders"
    );
    let (tx, reader) = rtrb::RingBuffer::new(1024);
    let (feed, mut cold) = rtrb::RingBuffer::new(16);
    let (mut d, mut engine) = load(&args, tx)?;
    let mut p = Ports::open()?;
    // IPC 创建和共享内存初始化只走冷端。首个已就绪价不能跨越端口创建过程。
    let init = Instant::now();
    if args.execute {
        d.tx = Some([Tx::open(0)?, Tx::open(1)?, Tx::open(2)?]);
    }
    let tx_init_us = args.execute.then(|| init.elapsed().as_micros() as u64);
    let bn = ports::subscribe::<TfMsg>("tf_mkt/bn", 8192)?;
    let cross = ports::subscribe::<TfMsg>("tf_mkt/cross", 8192)?;
    let funding = ports::subscribe::<mkt_signal::tf_mkt::funding::FundingMsg>(
        mkt_signal::tf_mkt::funding::SERVICE,
        8192,
    )?;
    // 仅盘前显式启用的 SIP 订阅现有发布端。缺路时继续使用 Binance 和 Spot。
    let mut sip = if engine.us.is_some() {
        match ports::subscribe::<UsStockSipMsg>("mkt_us_sip", 16384) {
            Ok(sub) => Some(sub),
            Err(e) => {
                eprintln!("SIP unavailable: {e:#}");
                engine.us = None;
                None
            }
        }
    } else {
        None
    };
    let directory = args.directory.clone();
    let writer = thread::Builder::new()
        .name("fair-report".into())
        .spawn(move || journal(&directory, reader, feed))?;
    let mut last = now();
    let begin = last;
    if args.preview {
        d.until = begin + i64::from(args.seconds) * 1_000_000;
    }
    let mut log = last;
    let mut stopped_at = None;
    let mut fault = None;
    let mut last_warn = 0;
    let mut health_tick = 0;
    let mut dry_verified = false;
    let deadline = Instant::now()
        + Duration::from_secs(if args.execute {
            1200 + u64::from(args.seconds)
        } else {
            u64::from(args.seconds)
        });
    loop {
        let at = now();
        if Instant::now() >= deadline
            || (d.start == 0 && at - begin >= 1_200_000_000)
            || (d.start > 0 && at >= d.until)
        {
            d.stop();
        }
        if d.writer.is_abandoned() {
            d.stop();
            fault = Some("journal unavailable".to_owned());
        }
        while let Ok(event) = cold.pop() {
            if let Some(a) = event {
                d.fresh = Some(a);
            } else {
                d.stop();
            }
        }
        let step = (|| -> Result<bool> {
            d.incoming(&mut p)?;
            // 费率仅在周期复核前有界消费。不能把一批结算更新插到每条 BBO 前。
            let mut t = now();
            if t - last >= 1000 {
                for _ in 0..16 {
                    let Some(sample) = funding.receive()? else {
                        break;
                    };
                    d.funding.accept(&sample, now(), &d.indexes, &d.risk);
                }
                t = now();
            }
            if t - health_tick >= 10_000 {
                health_tick = t;
                d.health = p.state()?;
                if d.start > 0 && !d.health.ready() {
                    d.stop();
                    ensure!(d.risk.advance(t), "health clock rollback");
                    for i in 0..3 {
                        d.risk.set_ws_health(i, d.health.orders[i]);
                    }
                }
                if !args.execute
                    && d.health.ready()
                    && d.fresh
                        .as_ref()
                        .and_then(|a| a.frame(d.run, t, 0, d.health, 0))
                        .is_some()
                {
                    dry_verified = true;
                }
            }
            if t - last >= 1000 {
                d.clock(t)?;
                last = t;
            }
            let mut data = false;
            let generation = engine.fifo_generation;
            if let Some(s) = bn.receive()? {
                engine.publisher(0, s.origin());
                let read = now();
                if let Some(row) = engine.tf(read, false, &s)? {
                    d.price(row)?;
                }
                d.observe_market(&s, read);
                data = true;
            }
            if let Some(s) = cross.receive()? {
                engine.publisher(1, s.origin());
                let read = now();
                let row = engine.tf(read, true, &s)?;
                if generation == engine.fifo_generation {
                    d.observe_flow(s.asset as usize, read, engine.take_flow())?;
                    if let Some(r) = row {
                        d.price(r)?;
                    }
                }
                d.observe_market(&s, read);
                data = true;
            }
            if generation != engine.fifo_generation {
                if let Some(i) = d.focus {
                    d.mgr
                        .fair_cross_mut(d.ids[i])
                        .context("missing FIFO owner")?
                        .reset_fifo();
                }
            }
            // 单次轮询最多处理一帧 SIP，让报撤和私报始终先行。
            if let Some(q) = &sip {
                let failed = match q.receive() {
                    Ok(Some(s)) => {
                        engine.publisher(2, s.origin());
                        engine.sip(now(), &s)?;
                        data = true;
                        false
                    }
                    Ok(None) => false,
                    Err(_) => true,
                };
                if failed {
                    sip = None;
                    engine.us = None;
                }
            }
            Ok(data)
        })();
        match step {
            Err(e) => {
                d.stop();
                if fault.is_none() {
                    fault = Some(format!("{e:#}"));
                }
                d.counts.errors += 1;
                if at - last_warn > 1_000_000 {
                    eprintln!("trial fault: {e:#}");
                    last_warn = at;
                }
                let _ = d.clock(now());
            }
            Ok(false) => thread::sleep(Duration::from_micros(40)),
            Ok(true) => {}
        }
        if at - log >= 5_000_000 {
            d.progress(at);
            log = at;
        }
        if d.halt && (d.flat() || at - *stopped_at.get_or_insert(at) > 25_000_000) {
            break;
        }
    }
    d.progress(now());
    let flat = d.flat();
    let complete = flat
        && fault.is_none()
        && d.counts.errors == 0
        && if args.execute {
            d.start > 0 && (now() >= d.until || d.counts.completed_episodes >= d.max_episodes)
        } else {
            dry_verified
                && d.health.ready()
                && d.counts.prices > 0
                && (!args.preview
                    || (d.start > 0
                        && d.tx.is_none()
                        && d.risk.fill_seq() == 0
                        && d.counts.queries == [0; 3]))
        };
    let ended = now();
    let latency_us = std::mem::take(&mut d.latency).finish();
    let mut result = serde_json::json!({"pricing_begin_us":begin,"first_priced_us":d.first_priced_us,"tx_init_us":tx_init_us,"basis_min_periods":engine.basis_min_periods(),"latency_us":latency_us,"mode":"trial","trading":args.execute,"max_entry":TRIAL_MAX_ENTRY,"max_episodes":d.max_episodes,"run":d.run,"complete":complete,"start":d.start,"until":d.until,"ended":ended,"health":d.health,"open_lock":d.risk.open_lock(),"counts":d.counts,"filled_increments":d.risk.fill_seq(),"final_reserved":d.risk.gross(),"flat_local":flat,"requires_query":d.risk.needs_reconciliation(),"residual_limit":TRIAL_RESIDUAL,"residual":d.risk.residual_stats(),"dry_verified":dry_verified});
    if let Some(preview) = &d.preview {
        result["preview"] = serde_json::to_value(preview)?;
    }
    if let Some(a) = d.clock_audit.take() {
        result["clock_audit_us"] = a.finish();
    }
    result["funding_ipc"] = d.funding.report(ended);
    result["optional_pricing"] = engine.optional_pricing();
    args.execution.report(&d.risk, &mut result);
    drop(d);
    writer
        .join()
        .map_err(|_| anyhow::anyhow!("journal failed"))??;
    println!("{result}");
    if let Some(error) = fault {
        anyhow::bail!("trial stopped: {error}");
    }
    ensure!(
        complete,
        "incomplete trial, independently verify positions and orders"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn small_rx_ioc_rejects_research_scope_and_changed_contracts() {
        use fair_cross::sizing::RxSmallIoc;
        let mut plan: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        let a = &mut plan.assets[0];
        assert!(verified_rx_small_ioc(a, None));
        a.rx_small_ioc = RxSmallIoc::Long;
        assert!(!verified_rx_small_ioc(a, Some(0.01)));
        a.base_atoms_per_lot = 10_000;
        let c = &mut a.contracts[2];
        c.native_atoms_per_lot = 10_000;
        c.native_step_atoms = 100_000;
        c.min_lots = 10;
        c.min_notional = 5.;
        assert!(verified_rx_small_ioc(a, Some(0.01)));
        assert!(!verified_rx_small_ioc(a, Some(0.1)));
        for scope in [RxSmallIoc::Short, RxSmallIoc::Both] {
            a.rx_small_ioc = scope;
            assert!(!verified_rx_small_ioc(a, Some(0.01)));
        }
        a.rx_small_ioc = RxSmallIoc::Long;
        a.symbol = "XAGUSDT".into();
        assert!(!verified_rx_small_ioc(a, Some(0.01)));
    }

    #[test]
    fn trial_start_requires_independent_flat_after_last_fill_and_both_channels() {
        let mut a = Attestation {
            kind: "verified_flat".into(),
            pair: None,
            run: 12,
            started_us: 100,
            gate_refresh_us: 98,
            observed_us: 105,
            accounts: ["bitget", "gate", "binance_rx"].map(|n| Balance {
                venue: n.into(),
                equity: 2000.,
                collateral: 1950.,
                available: 1900.,
            }),
        };
        let h = State {
            orders: [true; 3],
            execution: [true; 3],
            ..State::default()
        };
        let f = a.frame(12, 110, 90, h, 4).unwrap();
        assert_eq!((f.valid_until_us, f.fill_seq), (None, 4));
        assert!(a.frame(12, 110, 98, h, 4).is_none());
        assert!(a.frame(12, 110, 0, State::default(), 4).is_none());
        assert!(a.frame(13, 110, 0, h, 4).is_none());
        assert!(a.frame(12, 104, 0, h, 4).is_none());
        assert!(a.frame(12, 600_000_099, 0, h, 4).is_some());
        a.kind = "flat_shadow".into();
        assert!(a.frame(12, 110, 0, h, 4).is_none());
    }
    #[test]
    fn preview_and_real_order_permissions_are_mutually_exclusive() {
        use clap::Parser;
        let parse = |options: &[&str]| {
            super::super::Args::try_parse_from(
                ["pre_trade", "--fair-cross", "trial", "--directory", "/tmp"]
                    .into_iter()
                    .chain(options.iter().copied()),
            )
        };
        assert!(parse(&["--preview"]).is_ok());
        assert_eq!(
            parse(&["--preview", "--execute"]).err().unwrap().kind(),
            clap::error::ErrorKind::ArgumentConflict
        );
        let super::super::Mode::Trial(a) = parse(&[]).unwrap().command else {
            panic!()
        };
        assert!(!a.execute && !a.preview);
        assert_eq!((a.seconds, a.max_episodes), (900, 3));
        for n in ["0", "4"] {
            assert!(parse(&["--execute", "--max-episodes", n]).is_err());
        }
        let super::super::Mode::Trial(a) =
            parse(&["--execute", "--seconds", "800", "--max-episodes", "2"])
                .unwrap()
                .command
        else {
            panic!()
        };
        assert_eq!((a.seconds, a.max_episodes), (800, 2));
    }

    #[test]
    fn preview_routes_only_local_acks_and_releases_all_reservations() {
        use super::super::{shadow::acknowledge_empty, Quote, Top};
        let plan: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        let row: serde_json::Value = serde_json::from_str(
            include_str!("../../../scripts/fair_cross/sizing_tape.jsonl")
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        let f: Frame = serde_json::from_value(row["input"]["frame"].clone()).unwrap();
        let t = f.ts_us;
        let port = FairPortfolio::new(plan, 12, 1, 100_000).unwrap();
        let mut mgr = StrategyManager::new();
        let id = port.register(&mut mgr, 0).unwrap();
        port.bound_trial(t + 1_000_000, TRIAL_MAX_ENTRY).unwrap();
        port.budget_residuals(false).unwrap();
        assert!(port.reconcile(t, f));
        let quote = |bid, fair| {
            Some(Quote {
                top: Top {
                    bid,
                    ask: bid + 0.02,
                    bid_size: 3.,
                    ask_size: 3.,
                    source_us: t,
                },
                buy: fair,
                sell: fair,
            })
        };
        mgr.fair_cross_mut(id)
            .unwrap()
            .handle_quotes(t, [quote(99.97, 100.), None, quote(100., 100.01)]);
        let mut counts = Preview::default();
        let a = port.pop().unwrap();
        let mut live = a;
        live.key.source = 3;
        assert!(counts.record(&live).is_err());
        assert!(acknowledge_empty(&port, &mut mgr, &live, t).is_err());
        acknowledge_empty(&port, &mut mgr, &a, t).unwrap();
        let (mut tx, mut rx) = rtrb::RingBuffer::new(16);
        let mut traces = Counters::default();
        let owner = mgr.fair_cross_mut(id).unwrap();
        record_window(owner, 0, &mut tx, &mut traces);
        record_window(owner, 0, &mut tx, &mut traces);
        let prefix = rx.pop().unwrap();
        let first = serde_json::to_value(&prefix).unwrap();
        assert_eq!(first["event"], "queue_window");
        assert_eq!(first["offset"], 0);
        assert_eq!(first["evidence"]["key"]["decision"], a.key.decision);
        assert_eq!(first["events"].as_array().unwrap().len(), 1);
        assert_eq!(first["events"][0]["kind"], "submit");
        assert!(rx.pop().is_err());
        // 留给交易日志的通道空间不足时丢弃整个前缀，之后再恢复通道。
        let mut congested = Counters::default();
        let Trace::QueueWindow { evidence, .. } = &prefix else {
            panic!()
        };
        let (mut slow_tx, mut slow_rx) = rtrb::RingBuffer::new(4);
        for _ in 0..2 {
            assert!(slow_tx.push(Trace::Audit { at: t, seq: 0 }).is_ok());
        }
        write_window(owner, *evidence, &mut slow_tx, &mut congested);
        assert!(slow_rx.pop().is_ok() && slow_rx.pop().is_ok() && slow_rx.pop().is_err());
        for i in 0..10 {
            owner.observe_trade(t + 1_000 + i, 0, t + 1_000, 1, 99.99, 0.1);
        }
        let mut top = quote(99.97, 100.).unwrap().top;
        top.source_us = t + 2_000;
        owner.observe_bbo(t + 3_000, 0, top);
        record_window(owner, 0, &mut tx, &mut traces);
        for (offset, len) in [(1, 8), (9, 3)] {
            let batch = rx.pop().unwrap();
            if offset == 1 {
                let Trace::QueueWindow { evidence, .. } = &batch else {
                    panic!()
                };
                write_window(owner, *evidence, &mut slow_tx, &mut congested);
                assert!(slow_rx.pop().is_err());
                assert_eq!((congested.queue_windows, congested.queue_dropped), (0, 2));
            }
            let part = serde_json::to_value(batch).unwrap();
            assert_eq!(part["offset"], offset);
            assert_eq!(part["events"].as_array().unwrap().len(), len);
            assert_eq!(part["evidence"]["window"]["after"], 11);
        }
        assert_eq!((traces.queue_windows, traces.queue_dropped), (2, 0));
        counts.record(&a).unwrap();
        assert!(port.has_working() && port.fill_seq() == 0);
        port.stop();
        mgr.fair_cross_mut(id)
            .unwrap()
            .handle_period_clock(t + 4_000);
        let cancel = port.pop().unwrap();
        acknowledge_empty(&port, &mut mgr, &cancel, t + 4_000).unwrap();
        counts.record(&cancel).unwrap();
        assert_eq!(
            (counts.place, counts.cancel, counts.acknowledgements),
            ([1, 0, 0], [1, 0, 0], 2)
        );
        assert_eq!(port.position_atoms(0), Some([0; 3]));
        assert!(!port.has_working() && port.gross() == 0. && port.fill_seq() == 0);
    }
}
