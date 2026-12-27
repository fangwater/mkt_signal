//! 现有 account_pubs 的独立旁路。只读已有服务，不持有交易密钥或任何策略发送端。
#[path = "fair_gate_equity.rs"]
mod gate;
use account_common::pm_ipc::{
    PM_HISTORY_SIZE, PM_MAX_BYTES, PM_MAX_SUBSCRIBERS, PM_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use anyhow::{ensure, Context, Result};
use iceoryx2::{port::subscriber::Subscriber, prelude::*};
use mkt_parsers::msg::{
    basic_account_msg::{
        split_basic_account_event, BasicAccountEventType as Kind, BasicAccountRiskMsg,
        BasicAccountScope as Scope, BasicPositionMsg, BinanceBasicOrderMsg, GateBasicOrderMsg,
    },
    bitget_account_msg::BitgetBasicOrderMsg,
};
use order_common::OrderUpdate;
use runtime_common::{
    exchange::Exchange,
    execution_backend::{account_stream_slug, rapidx_portfolio_id, ExecBackend},
    ipc_service_name::build_service_name,
    time_util::get_timestamp_us,
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

pub(super) type Sub = Subscriber<ipc::Service, [u8; PM_MAX_BYTES], ()>;
const NAMES: [&str; 3] = ["Bitget", "Gate", "Binance"];
const MAX_AGE_MS: i64 = 60_000;
pub(super) const SCOPES: [Scope; 3] = [
    Scope::BitgetUnified,
    Scope::GateUnified,
    Scope::BinanceUnified,
];

pub(super) fn open(ex: Exchange) -> Result<Sub> {
    let backend = ExecBackend::for_exchange(ex)?;
    ensure!(
        backend
            == if ex == Exchange::Binance {
                ExecBackend::Ltp
            } else {
                ExecBackend::Native
            },
        "unexpected account backend"
    );
    let name = build_service_name(&format!("account_pubs/{}_pm", account_stream_slug(ex)?));
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let b = node
        .service_builder(&ServiceName::new(&name)?)
        .publish_subscribe::<[u8; PM_MAX_BYTES]>()
        .max_publishers(1)
        .max_subscribers(PM_MAX_SUBSCRIBERS)
        .history_size(PM_HISTORY_SIZE)
        .subscriber_max_buffer_size(PM_SUBSCRIBER_MAX_BUFFER_SIZE);
    let b = if backend == ExecBackend::Ltp {
        b.enable_safe_overflow(false)
    } else {
        b
    };
    let service = b
        .open()
        .map_err(|_| anyhow::anyhow!("{} account publisher unavailable", ex.as_str()))?;
    Ok(service
        .subscriber_builder()
        .buffer_size(PM_SUBSCRIBER_MAX_BUFFER_SIZE)
        .create()?)
}
#[derive(Serialize)]
struct Position {
    venue: &'static str,
    symbol: String,
    side: char,
    amount: f32,
    received_ms: i64,
    ts: i64,
}
#[derive(Serialize)]
struct OrderRow {
    venue: &'static str,
    symbol: String,
    id: String,
    side: &'static str,
    price: f64,
    quantity: f64,
    filled: f64,
    status: String,
    terminal: bool,
    ts: i64,
}
// 仅供参考净值。账户风险发布端可能在借贷权限受限时只给 ratio_only。
pub(super) struct Financial {
    pub(super) published: i64,
    observed: Option<i64>,
    equity: Option<f64>,
    pub(super) recovery_ready: bool,
}
pub(super) fn rx_equity(data: &[u8], selector: &str) -> Result<Financial> {
    #[derive(serde::Deserialize)]
    struct Wire<'a> {
        portfolio: &'a str,
        exchange: &'a str,
        published_ms: i64,
        accounts_observed_ms: Option<i64>,
        equity_usdt: Option<&'a str>,
        recovery_ready: bool,
    }
    let f: Wire =
        serde_json::from_slice(data).map_err(|_| anyhow::anyhow!("invalid financial event"))?;
    ensure!(
        f.exchange == "BINANCE" && f.portfolio == selector && f.published_ms > 0,
        "unexpected financial source"
    );
    let observed = f
        .accounts_observed_ms
        .filter(|&t| t > 0 && t <= f.published_ms);
    let equity = f
        .equity_usdt
        .and_then(|e| e.parse::<f64>().ok())
        .filter(|e| e.is_finite() && *e > 0.);
    Ok(Financial {
        published: f.published_ms,
        observed,
        equity,
        recovery_ready: f.recovery_ready,
    })
}
enum Update {
    Financial(Financial),
    Risk(BasicAccountRiskMsg),
    Position(Position),
    Order(OrderRow),
    Reset,
}
fn millis(ts: i64) -> i64 {
    if ts >= 100_000_000_000_000 {
        ts / 1000
    } else {
        ts
    }
}
fn canonical(v: usize, native: String) -> String {
    if v == fair_cross::sizing::GATE {
        fair_cross::sizing::gate_canonical(&native)
    } else {
        native
    }
}
fn order(v: usize, m: &dyn OrderUpdate) -> Result<Update> {
    ensure!(
        m.trading_venue() == super::VENUES[v]
            && m.order_id() > 0
            && m.symbol().len() <= 64
            && m.price().is_finite()
            && m.quantity().is_finite()
            && m.cumulative_filled_quantity().is_finite()
            && m.cumulative_filled_quantity() >= 0.
            && m.cumulative_filled_quantity() <= m.quantity(),
        "invalid order"
    );
    Ok(Update::Order(OrderRow {
        venue: NAMES[v],
        symbol: canonical(v, m.symbol().to_owned()),
        id: m.order_id().to_string(),
        side: if m.side() == order_common::Side::Buy {
            "BUY"
        } else {
            "SELL"
        },
        price: m.price(),
        quantity: m.quantity(),
        filled: m.cumulative_filled_quantity(),
        status: m.status().as_str().to_string(),
        terminal: m.status().is_finished(),
        ts: millis(m.event_time()),
    }))
}

fn parse(v: usize, bytes: &[u8], selector: &str) -> Result<Option<Update>> {
    let (kind, scope, b) = split_basic_account_event(bytes).context("bad account event")?;
    if scope != SCOPES[v] {
        return Ok(None);
    }
    Ok(Some(match kind {
        Kind::AccountRisk => Update::Risk(BasicAccountRiskMsg::from_bytes(b)?),
        Kind::RapidXFinancial if v == 2 => Update::Financial(rx_equity(b, selector)?),
        Kind::PositionUpdate => {
            let p = BasicPositionMsg::from_bytes(b)?;
            ensure!(
                p.inst_id.len() <= 64 && p.position_amount.is_finite(),
                "invalid position"
            );
            Update::Position(Position {
                venue: NAMES[v],
                symbol: canonical(v, p.inst_id),
                amount: p.position_amount,
                received_ms: get_timestamp_us() / 1000,
                side: p.position_side,
                ts: millis(p.timestamp),
            })
        }
        Kind::OrderUpdate => match v {
            0 => order(v, &BitgetBasicOrderMsg::from_bytes(b)?)?,
            1 => order(v, &GateBasicOrderMsg::from_bytes(b)?)?,
            _ => order(v, &BinanceBasicOrderMsg::from_bytes(b)?)?,
        },
        // TradeLite 不是第二份累计回报。
        _ => return Ok(None),
    }))
}

#[derive(Default)]
struct Observed {
    risk: Option<BasicAccountRiskMsg>,
    financial: Option<Financial>,
    gate: Option<gate::Reading>,
    positions: BTreeMap<(String, char), Position>,
    orders: BTreeMap<(String, String), OrderRow>,
    evicted: u64,
}
impl Observed {
    fn update(&mut self, u: Update) {
        match u {
            Update::Reset => {
                *self = Self::default();
            }
            Update::Financial(f) => {
                if self
                    .financial
                    .as_ref()
                    .is_none_or(|old| f.published >= old.published)
                {
                    self.financial = Some(f);
                }
            }
            Update::Risk(r) => {
                if self
                    .risk
                    .as_ref()
                    .is_none_or(|p| millis(r.timestamp) >= millis(p.timestamp))
                {
                    self.risk = Some(r);
                }
            }
            Update::Position(p) => {
                let key = (p.symbol.clone(), p.side);
                if self.positions.get(&key).is_some_and(|old| old.ts > p.ts) {
                    return;
                }
                if self.positions.len() >= 512 && !self.positions.contains_key(&key) {
                    self.evicted += 1;
                    return;
                }
                self.positions.insert(key, p);
            }
            Update::Order(o) => {
                let key = (o.symbol.clone(), o.id.clone());
                if self.orders.get(&key).is_some_and(|old| {
                    old.ts > o.ts || old.filled > o.filled || (old.terminal && !o.terminal)
                }) {
                    return;
                }
                if self.orders.len() >= 256 && !self.orders.contains_key(&key) {
                    let Some(k) = self
                        .orders
                        .iter()
                        .filter(|(_, x)| x.terminal)
                        .min_by_key(|(_, x)| x.ts)
                        .map(|(k, _)| k.clone())
                    else {
                        self.evicted += 1;
                        return;
                    };
                    self.orders.remove(&k);
                    self.evicted += 1;
                }
                self.orders.insert(key, o);
            }
        }
    }
}
fn snapshot(now: i64, reference: f64, state: &[Observed; 3]) -> serde_json::Value {
    let mut equity = Some(0.);
    let mut accounts = Vec::new();
    let mut positions = Vec::new();
    let mut orders = Vec::new();
    for (v, s) in state.iter().enumerate() {
        let r = s.risk.as_ref();
        let risk_ts = r.map(|a| millis(a.timestamp));
        let live =
            r.filter(|a| (0..=MAX_AGE_MS).contains(&(now.saturating_sub(millis(a.timestamp)))));
        // 缺字段不能自动认作零；旧版解析器在缺权益时也可能给出零。
        let risk_value = live
            .map(|a| a.actual_equity_usd)
            .filter(|a| a.is_finite() && *a > 0.);
        // 心跳不刷新 Accounts 的源时间。财务权益永远不能代填保证金或打开交易。
        let financial = s
            .financial
            .as_ref()
            .filter(|f| f.published <= now && v == 2);
        let observed = financial.and_then(|f| f.observed);
        // RecoveryReadiness 只证明上游完成了回补。收到 ratio_only、过期账户
        // 或缺失可用保证金时，即使财务心跳继续，面板也不能显示已恢复。
        let rx_recovery = financial
            .filter(|f| now.saturating_sub(f.published) <= MAX_AGE_MS)
            .map(|f| {
                f.recovery_ready
                    && observed.is_some_and(|t| (0..=MAX_AGE_MS).contains(&now.saturating_sub(t)))
                    && risk_value.is_some()
                    && live.is_some_and(|a| {
                        a.adj_equity_usd.is_finite()
                            && a.available_margin_usd.is_finite()
                            && a.maintenance_margin_usd.is_finite()
                            && a.maintenance_margin_usd >= 0.
                            && a.margin_ratio.is_finite()
                    })
            });
        let use_rx = risk_value.is_none() && financial.is_some();
        // 仅面板选择较新的同所快照。来源互斥，各保证金字段不能跨快照拼接。
        let fallback = s.gate.as_ref().filter(|g| {
            v == 1
                && (0..=MAX_AGE_MS).contains(&now.saturating_sub(g.ts))
                && risk_ts.is_none_or(|t| g.ts > t)
        });
        let (ts, value) = if let Some(g) = fallback {
            (Some(g.ts), Some(g.equity))
        } else if use_rx {
            (
                observed,
                financial
                    .filter(|_| {
                        observed.is_some_and(|t| (0..=MAX_AGE_MS).contains(&now.saturating_sub(t)))
                    })
                    .and_then(|f| f.equity),
            )
        } else {
            (risk_ts, risk_value)
        };
        equity = equity.zip(value).map(|(a, b)| a + b);
        let (mm, cover, available) = if let Some(g) = fallback {
            (g.mm, g.cover, g.available)
        } else if v == 2 && rx_recovery != Some(true) {
            (None, None, None)
        } else {
            (
                live.map(|a| a.maintenance_margin_usd),
                live.filter(|a| a.maintenance_margin_usd > 0.)
                    .map(|a| a.margin_ratio),
                live.map(|a| a.available_margin_usd),
            )
        };
        accounts.push(json!({"venue":NAMES[v],"ts":ts,"equity":value,"mm":mm,
            "gate_query":fallback.is_some(),
            "rx_equity":use_rx && value.is_some(),
            "rx_recovery":rx_recovery,
            "cover":cover,"available":available,"omitted":s.evicted}));
        positions.extend(s.positions.values());
        orders.extend(s.orders.values());
    }
    orders.sort_unstable_by_key(|o| std::cmp::Reverse(o.ts));
    json!({"schema":"fair_cross","mode":"observe","ts":now,"trading":false,"reconciled":false,
        "reference":reference,"equity":equity,"nav":equity.map(|e|e/reference),"accounts":accounts,
        "positions":positions,"orders":orders})
}

fn write(path: &Path, data: &serde_json::Value) -> Result<()> {
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    let result = (|| -> Result<()> {
        file.write_all(&serde_json::to_vec(data)?)?;
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}
pub(super) fn run(
    path: PathBuf,
    reference: f64,
    seconds: Option<u64>,
    gate_equity_query: bool,
) -> Result<()> {
    ensure!(
        reference.is_finite() && reference > 0. && seconds != Some(0),
        "invalid observer settings"
    );
    ensure!(
        std::env::var("IPC_NAMESPACE").as_deref() == Ok("cross_tradfi")
            && std::env::var("TRADE_ENGINE_READ_ONLY").as_deref() == Ok("1"),
        "expected read-only cross_tradfi"
    );
    let selector = rapidx_portfolio_id()?;
    let subs = [
        open(Exchange::Bitget)?,
        open(Exchange::Gate)?,
        open(Exchange::Binance)?,
    ];
    let (mut tx, mut rx) = rtrb::RingBuffer::<(usize, Update)>::new(16384);
    let start = Instant::now();
    let writer =
        thread::Builder::new()
            .name("fair-state".into())
            .spawn(move || -> Result<()> {
                let mut state: [Observed; 3] = Default::default();
                let mut gate_poll = gate_equity_query.then(gate::Poll::default);
                let mut last = start;
                loop {
                    for _ in 0..16384 {
                        let Ok((v, update)) = rx.pop() else { break };
                        state[v].update(update);
                    }
                    let done = rx.is_abandoned() && rx.is_empty();
                    if last.elapsed() >= Duration::from_secs(1) || done {
                        let now = get_timestamp_us();
                        if !done {
                            if let Some(poll) = &mut gate_poll {
                                let g = &mut state[1];
                                if let Some(row) =
                                    poll.tick(now, g.risk.as_ref().map(|a| millis(a.timestamp)))
                                {
                                    if g.gate.as_ref().is_none_or(|old| row.ts >= old.ts) {
                                        g.gate = Some(row);
                                    }
                                }
                            }
                        }
                        write(&path, &snapshot(now / 1000, reference, &state))?;
                        last = Instant::now();
                    }
                    if done {
                        return Ok(());
                    }
                    thread::sleep(Duration::from_millis(5));
                }
            })?;
    let mut origins = [None; 3];
    while seconds.is_none_or(|t| start.elapsed().as_secs() < t) {
        ensure!(!tx.is_abandoned(), "snapshot writer stopped");
        let mut any = false;
        for (v, sub) in subs.iter().enumerate() {
            for _ in 0..256 {
                let Some(sample) = sub.receive()? else {
                    break;
                };
                any = true;
                if origins[v]
                    .replace(sample.origin())
                    .is_some_and(|id| id != sample.origin())
                {
                    tx.push((v, Update::Reset))
                        .map_err(|_| anyhow::anyhow!("account ring full"))?;
                }
                if let Some(u) = parse(v, &sample[..], &selector)? {
                    tx.push((v, u))
                        .map_err(|_| anyhow::anyhow!("account ring full"))?;
                }
            }
        }
        if !any {
            thread::sleep(Duration::from_millis(1));
        }
    }
    drop(tx);
    writer
        .join()
        .map_err(|_| anyhow::anyhow!("snapshot writer terminated"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::msg::basic_account_msg::BasicAccountEventMsg;
    const T: i64 = 1_800_000_000_000;

    fn risk(now: i64, value: f64) -> BasicAccountRiskMsg {
        BasicAccountRiskMsg::create(now, value, value, 10., 0., 20., 0., 0.)
    }

    #[test]
    fn account_scope_is_checked_before_publishing() {
        let b = BasicAccountEventMsg::create(
            Kind::AccountRisk,
            Scope::GateUnified,
            risk(T, 2000.).to_bytes(),
        )
        .to_bytes();
        assert!(parse(0, &b, "123").unwrap().is_none());
        assert!(matches!(
            parse(1, &b, "123").unwrap(),
            Some(Update::Risk(_))
        ));
        assert!(parse(2, &b[..8], "123").is_err());
    }

    #[test]
    fn require_three_current_accounts_and_discard_old_or_missing_values() {
        let mut state: [Observed; 3] = Default::default();
        for s in &mut state {
            s.update(Update::Risk(risk(T * 1000, 2000.)));
        }
        state[0].update(Update::Risk(risk(T - 1, 1200.)));
        assert_eq!(snapshot(T, 6000., &state)["nav"], 1.);
        assert!(snapshot(T + 60_001, 6000., &state)["nav"].is_null());
        state[0].update(Update::Risk(BasicAccountRiskMsg::ratio_only(T + 1, 22.)));
        assert!(snapshot(T + 1, 6000., &state)["nav"].is_null());
        state[0].update(Update::Risk(risk(T + 2, 2006.)));
        assert_eq!(snapshot(T + 2, 6000., &state)["nav"], 1.001);
        state[2].update(Update::Reset);
        assert!(snapshot(T + 3, 6000., &state)["equity"].is_null());
    }

    #[test]
    fn rx_account_observation_is_independent_of_trading_and_heartbeats() {
        let raw = |t| {
            serde_json::to_vec(&json!({"portfolio":"123","exchange":"BINANCE",
            "published_ms":t,"accounts_observed_ms":T,"equity_usdt":"2000.0","recovery_ready":false})).unwrap()
        };
        let mut s: [Observed; 3] = Default::default();
        for state in &mut s[..2] {
            state.update(Update::Risk(risk(T + 2, 2000.)));
        }
        s[2].update(Update::Risk(BasicAccountRiskMsg::ratio_only(T + 1, 0.)));
        assert!(rx_equity(&raw(T + 1), "456").is_err());
        s[2].update(Update::Financial(rx_equity(&raw(T + 1), "123").unwrap()));
        let data = snapshot(T + 2, 6000., &s);
        assert_eq!(data["nav"], 1.);
        assert_eq!(data["accounts"][2]["rx_recovery"], false);
        assert!(data["accounts"][2]["mm"].is_null());
        assert!(!data.to_string().contains("portfolio"));
        s[2].update(Update::Financial(
            rx_equity(&raw(T + 60_001), "123").unwrap(),
        ));
        assert!(snapshot(T + 60_001, 6000., &s)["nav"].is_null());
    }

    #[test]
    fn rx_requires_fresh_account_and_native_risk_on_the_same_scope() {
        let mut state: [Observed; 3] = Default::default();
        let financial = |at, ready| {
            Update::Financial(Financial {
                published: at,
                observed: Some(T),
                equity: Some(2000.),
                recovery_ready: ready,
            })
        };
        let view = |s: &[Observed; 3], now| snapshot(now, 6000., s)["accounts"][2].clone();
        let mut native = risk(T, 2000.);
        native.maintenance_margin_usd = 0.;
        native.margin_ratio = 999_999.;
        state[2].update(financial(T, true));
        state[2].update(Update::Risk(native.clone()));
        assert_eq!(view(&state, T)["rx_recovery"], false);
        native.available_margin_usd = 1900.;
        state[2].update(Update::Risk(native.clone()));
        let row = view(&state, T);
        assert_eq!(row["rx_recovery"], true);
        assert_eq!(row["rx_equity"], false);
        assert_eq!(row["available"], 1900.);
        assert_eq!(row["mm"], 0.);
        assert!(row["cover"].is_null());
        state[2].update(financial(T + 1, false));
        let row = view(&state, T + 1);
        assert_eq!(row["rx_recovery"], false);
        assert!(row["available"].is_null());
        state[2].update(financial(T + 2, true));
        state[2].update(Update::Risk(BasicAccountRiskMsg::ratio_only(T + 2, 0.)));
        let row = view(&state, T + 2);
        assert_eq!(row["rx_recovery"], false);
        assert_eq!(row["rx_equity"], true);
        assert!(row["mm"].is_null());
        native.timestamp = T + 60_001;
        state[2].update(Update::Risk(native));
        state[2].update(financial(T + 60_001, true));
        assert_eq!(view(&state, T + 60_001)["rx_recovery"], false);
        state[2].update(Update::Reset);
        assert!(view(&state, T + 60_002)["rx_recovery"].is_null());
    }

    #[test]
    fn newer_gate_snapshot_only_without_changing_order_permission() {
        let mut state: [Observed; 3] = Default::default();
        for s in &mut state {
            s.update(Update::Risk(risk(T, 2000.)));
        }
        state[1].gate = Some(gate::Reading {
            ts: T + 10,
            equity: 2012.,
            mm: None,
            available: None,
            cover: None,
        });
        let d = snapshot(T + 10, 6000., &state);
        assert_eq!(d["equity"], 6012.);
        assert_eq!(d["accounts"][1]["gate_query"], true);
        assert!(d["accounts"][1]["mm"].is_null());
        assert_eq!(d["trading"], false);
        assert!(snapshot(T + 60011, 6000., &state)["accounts"][1]["equity"].is_null());
        state[1].update(Update::Risk(risk(T + 11, 2001.)));
        let d = snapshot(T + 12, 6000., &state);
        assert_eq!(d["equity"], 6001.);
        assert_eq!(d["accounts"][1]["gate_query"], false);
        state[1].update(Update::Reset);
        assert!(snapshot(T + 13, 6000., &state)["equity"].is_null());
    }

    #[test]
    fn stale_partial_does_not_reopen_a_completed_order() {
        let mut s = Observed::default();
        let report = |ts, terminal| {
            Update::Order(OrderRow {
                venue: NAMES[0],
                symbol: "XAUUSDT".into(),
                id: "1122".into(),
                side: "BUY",
                price: 100.,
                quantity: 3.,
                filled: 2.,
                status: if terminal {
                    "CANCELED"
                } else {
                    "PARTIALLY_FILLED"
                }
                .into(),
                terminal,
                ts,
            })
        };
        s.update(report(T, true));
        s.update(report(T + 1, false));
        assert!(s.orders.values().next().unwrap().terminal);
    }
}
