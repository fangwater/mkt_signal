//! JP 限时运行。定价、策略、账本和 IPC 由同一线程推进，热路径不访问磁盘。
//! 盘前计划不含账户状态。独立 GET 建账只允许空仓，持仓及订单以私报和查单推进。
use super::{
    latency::Latency,
    ports::{self, Ports, State, NAMES},
    reports, FairPortfolio, Frame, Intent, Plan, RateLimits, StrategyManager,
};
use anyhow::{ensure, Context, Result};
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
    strategy::{
        fair_cross_strategy::{ResidualStats, TRIAL_MAX_ENTRY, TRIAL_RESIDUAL},
        Strategy,
    },
    tf_mkt::msg::TfMsg,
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
    #[arg(long)]
    directory: PathBuf,
    #[arg(long,default_value_t=900,value_parser=clap::value_parser!(u32).range(1..=900))]
    seconds: u32,
    /// 明确授权发送。无此开关仅检查定价和账户输入，永不创建委托发布端。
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
        let end = from.checked_add(60_000_000)?;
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
            || t - from > 25_000_000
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
                liquidate_at: 1.05,
                warning: false,
                takeover: false,
                buy_open: true,
                sell_open: true,
                reduce: true,
            }
        });
        Some(Frame {
            ts_us: self.observed_us,
            valid_until_us: end,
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
    place: [u64; 3],
    amend: [u64; 3],
    cancel: [u64; 3],
    private: [u64; 3],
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
    Intent {
        at: i64,
        intent: Intent,
        evidence: Row,
        delivered: bool,
    },
    Response {
        at: i64,
        venue: usize,
        order: i64,
        action: Option<Action>,
        code: i32,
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
    Renew {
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
        valid_until: i64,
        health: State,
        counts: Counters,
        fill_seq: u64,
        active: bool,
        gross: f64,
        locked: bool,
        residual: ResidualStats,
    },
}
/// 净量归零时催促冷端核验。Gate 的账户刷新可能落后于成交，最多补两次；
/// 即使所有请求都丢失，也不会改变核验截止时间、成交水位或仓位。
#[derive(Default)]
struct Renewal {
    next_us: i64,
    left: u8,
}
impl Renewal {
    fn inventory(&mut self, at: i64, net_atoms: i64) {
        self.next_us = at;
        self.left = if net_atoms == 0 { 3 } else { 0 };
    }
    fn due(&mut self, at: i64, idle: bool) -> bool {
        if self.left == 0 || at < self.next_us || !idle {
            return false;
        }
        self.next_us = at.saturating_add(5_000_000);
        self.left -= 1;
        true
    }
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
            if matches!(ev, Trace::Renew { .. }) {
                // 空文件只能唤醒只读进程，不能传递账户状态或交易授权。
                fs::write(path.join("renew.request"), [])?;
            }
            match ev {
                Trace::Intent {
                    at,
                    intent,
                    evidence,
                    delivered,
                } => writeln!(
                    w,
                    "{}",
                    serde_json::json!({"event":"intent","at":at,"intent":intent,"evidence":evidence,"delivered":delivered,"from_key":hex::encode(intent.key.encode())})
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
struct Driver {
    run: u64,
    execute: bool,
    seconds: u32,
    risk: FairPortfolio,
    mgr: StrategyManager,
    ids: Vec<i32>,
    map: Vec<Mapping>,
    indexes: Vec<Option<usize>>,
    last: Vec<Option<Row>>,
    writer: rtrb::Producer<Trace>,
    tx: Option<[Tx; 3]>,
    fresh: Option<Attestation>,
    health: State,
    counts: Counters,
    latency: Latency,
    first_priced_us: Option<i64>,
    has_pair: bool,
    start: i64,
    until: i64,
    expiry: i64,
    checked: i64,
    after: i64,
    renewal: Renewal,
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
            valid_until: self.expiry,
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
        self.expiry = f.valid_until_us;
        self.renewal = Renewal::default();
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
        self.renewal.inventory(at, net_atoms);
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
    fn dispatch(&mut self) -> Result<()> {
        while let Some(a) = self.risk.pop() {
            let i = a.key.asset as usize;
            let v = a.key.venue as usize;
            ensure!(
                a.key.source == 3 && a.key.run == self.run && v < 3 && self.execute,
                "unbound live decision"
            );
            let row = self.last[i].context("missing live price evidence")?;
            let packet = self
                .mgr
                .fair_cross_mut(self.ids[i])
                .context("missing order owner")?
                .prepare_intent(&a)?;
            if a.key.action != Action::Cancel {
                let tick = self.map[i].ticks[v].context("unmapped order")?;
                ensure!(
                    (a.price / tick - (a.price / tick).round()).abs() < 1e-6,
                    "off-tick live price"
                );
                if a.key.role == Role::Entry {
                    ensure!(
                        a.price * a.sizing.base_atoms as f64 <= TRIAL_MAX_ENTRY * ATOMS as f64
                            && a.key.time_us < self.until
                            && !self.halt,
                        "unapproved live entry"
                    );
                }
            }
            match a.key.action {
                Action::Place => self.counts.place[v] += 1,
                Action::Amend => self.counts.amend[v] += 1,
                Action::Cancel => self.counts.cancel[v] += 1,
                _ => anyhow::bail!("unexpected action"),
            }
            self.focus = Some(i);
            let at = now();
            let sent = self.tx.as_ref().context("missing order port")?[v].order(&packet);
            self.log(Trace::Intent {
                at,
                intent: a,
                evidence: row,
                delivered: sent.is_ok(),
            });
            if sent.is_err() {
                self.counts.errors += 1;
                self.stop();
            }
        }
        if self.focus.is_some() && self.flat() {
            self.focus = None;
            if self.counts.completed_episodes >= 3 {
                self.stop();
            }
        }
        Ok(())
    }
    fn observe_market(&mut self, m: &TfMsg, t: i64) {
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
        if ready {
            self.first_priced_us.get_or_insert(t);
            self.counts.priced += 1;
            if self.start > 0 && !self.halt && t < self.until {
                self.latency
                    .read_decision
                    .add(t.saturating_sub(row.visible_us));
                self.latency
                    .match_decision
                    .add(t.saturating_sub(row.price.bn.source_us));
            }
        }
        if self.start == 0 && ready {
            self.refresh(t, true)?;
        }
        if self.start == 0
            || (self.focus.is_some() && self.focus != Some(i))
            || (self.halt && self.focus.is_none())
        {
            return Ok(());
        }
        let ahead = self.last.get_mut(i).context("unexpected target")?;
        *ahead = Some(row);
        self.mgr
            .fair_cross_mut(self.ids[i])
            .context("missing owner")?
            .handle_price(&row.price);
        self.dispatch()
    }
    fn clock(&mut self, t: i64) -> Result<()> {
        if self.start == 0 {
            return Ok(());
        }
        if t >= self.until {
            self.stop();
        }
        if self.expiry - t <= 15_000_000 {
            self.risk.drain_trial();
        }
        if !self.halt {
            self.refresh(t, false)?;
            if self.renewal.left > 0
                && self.renewal.due(
                    t,
                    !self.risk.has_working() && !self.risk.needs_reconciliation(),
                )
            {
                self.log(Trace::Renew {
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
            if self.start == 0 {
                return Ok(());
            }
            let at = now();
            if k == Kind::AccountRisk {
                let (_, _, data) = split_basic_account_event(b).context("bad risk header")?;
                let a = BasicAccountRiskMsg::from_bytes(data)?;
                if a.margin_ratio.is_finite() && a.margin_ratio > 0. && a.margin_ratio <= 2.
                    || a.maintenance_margin_usd > 0.
                        && (!a.margin_ratio.is_finite() || a.margin_ratio <= 2.)
                    || a.available_margin_usd.is_finite() && a.available_margin_usd <= 0.
                {
                    self.stop();
                }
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
                if self.start == 0 {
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
                    success: response.is_request_success(),
                });
                if !response.is_request_success() {
                    if self.risk.confirmed_cancel_race(i, &response) {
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
                if self.start == 0 || q.client_query_id() <= 0 {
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
            && engine.us.is_none()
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
                && source.bn == a.symbol
                && source.peers == m.peers
                && engine.online_asset(id) == Some(a.symbol.as_str())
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
        c.plan.limits.reconcile_ttl_us == 60_000_000
            && c.plan.limits.book_ttl_us == 500_000
            && c.plan.limits.capital <= 6000.
            && c.plan.limits.entry_fraction <= 0.01
            && c.plan.limits.slice_fraction <= 0.75,
        "unexpected trial limits"
    );
    let risk = FairPortfolio::with_limits(c.plan, c.run, 1, 100_000, limits)?;
    let mut mgr = StrategyManager::new();
    let ids = (0..n)
        .map(|i| risk.register(&mut mgr, i))
        .collect::<Result<Vec<_>>>()?;
    let driver = Driver {
        run: c.run,
        execute: args.execute,
        seconds: args.seconds,
        risk,
        mgr,
        ids,
        map: c.mapping,
        indexes,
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
        expiry: 0,
        checked: 0,
        after: 0,
        renewal: Renewal::default(),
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
    let directory = args.directory.clone();
    let writer = thread::Builder::new()
        .name("fair-report".into())
        .spawn(move || journal(&directory, reader, feed))?;
    let mut last = now();
    let begin = last;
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
            let t = now();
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
            let t = now();
            while let Some(row) = engine.due(t, false)? {
                d.price(row)?;
                data = true;
            }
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
                engine.tf(read, true, &s)?;
                d.observe_market(&s, read);
                data = true;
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
            d.start > 0 && (now() >= d.until || d.counts.completed_episodes >= 3)
        } else {
            dry_verified && d.health.ready() && d.counts.prices > 0
        };
    let ended = now();
    let latency_us = std::mem::take(&mut d.latency).finish();
    let result = serde_json::json!({"pricing_begin_us":begin,"first_priced_us":d.first_priced_us,"tx_init_us":tx_init_us,"basis_min_periods":engine.basis_min_periods(),"latency_us":latency_us,"mode":"trial","trading":args.execute,"max_entry":TRIAL_MAX_ENTRY,"run":d.run,"complete":complete,"start":d.start,"until":d.until,"ended":ended,"health":d.health,"counts":d.counts,"filled_increments":d.risk.fill_seq(),"final_reserved":d.risk.gross(),"flat_local":flat,"requires_query":d.risk.needs_reconciliation(),"residual_limit":TRIAL_RESIDUAL,"residual":d.risk.residual_stats(),"dry_verified":dry_verified});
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
    fn renew_only_after_balancing_and_order_terminal_with_bounded_retries() {
        let mut w = Renewal::default();
        assert!(!w.due(1, true));
        w.inventory(10, -1);
        assert!(!w.due(10, true));
        w.inventory(20, 0);
        assert!(!w.due(20, false));
        assert!(w.due(53, true));
        assert!(!w.due(5_000_052, true));
        assert!(w.due(5_000_053, true));
        assert!(w.due(10_000_053, true));
        assert!(!w.due(15_000_053, true));
        w.inventory(16_000_000, 0);
        assert!(w.due(16_000_000, true));
        w.inventory(16_000_010, 1);
        assert!(!w.due(22_000_000, true));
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
        assert_eq!((f.valid_until_us, f.fill_seq), (60_000_098, 4));
        assert!(a.frame(12, 110, 98, h, 4).is_none());
        assert!(a.frame(12, 110, 0, State::default(), 4).is_none());
        assert!(a.frame(13, 110, 0, h, 4).is_none());
        assert!(a.frame(12, 104, 0, h, 4).is_none());
        assert!(a.frame(12, 25_000_099, 0, h, 4).is_none());
        a.kind = "flat_shadow".into();
        assert!(a.frame(12, 110, 0, h, 4).is_none());
    }
}
