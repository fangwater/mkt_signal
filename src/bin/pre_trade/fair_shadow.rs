//! 只读 Shadow。消费已闭合定价流和有截止时间的空仓检查，不能发布到交易/查询服务。
//! 合成挂单回报只用于校对订单状态、数量、费率和归因。没有成交模型或收益统计。
use super::{
    wire_check, FairPortfolio, Frame, OrderStatus, Plan, RateLimits, StrategyManager, TimeInForce,
    Top, WsOrderUpdate,
};
use anyhow::{ensure, Context, Result};
use fair_cross::{
    decision::{Action, Role},
    sizing::FeeSnapshot,
    Inputs, IntradayShadow, MAX_AGE,
};
use mkt_signal::strategy::{
    fair_cross_strategy::{Quote, TRIAL_MAX_ENTRY},
    Strategy,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub(super) struct Args {
    #[command(flatten)]
    execution: super::ExecutionArgs,
    #[arg(long)]
    plan: PathBuf,
    #[arg(long)]
    prices: PathBuf,
    #[arg(long)]
    market_log: PathBuf,
    #[arg(long)]
    fees: PathBuf,
    #[arg(long)]
    rate_limits: PathBuf,
    #[arg(long)]
    run_id: u64,
    /// 仅在缺少先验时显式启用当日在线校对。不能冒充盘前发布。
    #[arg(long)]
    intraday: bool,
    /// 启用与试跑一致的单组约束。从本次首个可定价且核验有效的时刻开始计时。
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..=3600))]
    trial_seconds: Option<u32>,
    #[arg(long, requires = "trial_seconds")]
    trial_max_entry: Option<f64>,
    #[arg(long, requires = "trial_seconds")]
    require_exit_grid: bool,
    /// 使用与限时实单相同的小额敞口预算。不能与历史逐格退出对照同时启用。
    #[arg(long, requires = "trial_seconds", conflicts_with = "require_exit_grid")]
    budget_residuals: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    kind: String,
    day: String,
    fee_as_of: String,
    plan: Plan,
    mapping: Vec<Mapping>,
    frames: Vec<Frame>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    id: u16,
    asset: String,
    ticks: [Option<f64>; 3],
    peers: Vec<(String, i8)>,
}
#[derive(Deserialize)]
struct Summary {
    asset: u16,
    summary: String,
    peers: Vec<(String, i8)>,
    decisions: u64,
    output_lost: u64,
    streams: Streams,
}
#[derive(Deserialize)]
struct Streams {
    bn: State,
    cross: State,
}
#[derive(Deserialize)]
struct State {
    gaps: u64,
    resets: u64,
    invalid: u64,
    #[serde(default)]
    late_resets: u64,
}
fn read<T: serde::de::DeserializeOwned>(p: &Path) -> Result<T> {
    Ok(serde_json::from_reader(BufReader::new(File::open(p)?))?)
}
fn audit(path: &Path, map: &[Mapping]) -> Result<BTreeMap<u16, u64>> {
    let mut rows = BTreeMap::new();
    for l in BufReader::new(File::open(path)?).lines() {
        let l = l?;
        if !l.starts_with('{') {
            continue;
        }
        let s: Summary = serde_json::from_str(&l)?;
        let a = map
            .iter()
            .find(|a| a.id == s.asset)
            .context("unmapped price summary")?;
        ensure!(
            s.summary == a.asset
                && s.peers == a.peers
                && rows.insert(s.asset, s.decisions).is_none(),
            "price roster mismatch"
        );
        ensure!(
            s.output_lost == 0
                && s.streams.bn.gaps == 0
                && s.streams.cross.gaps == 0
                && s.streams.bn.resets == 0
                && s.streams.bn.invalid == 0
                && s.streams.bn.late_resets == 0
                && s.streams.cross.resets == 0,
            "market continuity check failed"
        );
    }
    ensure!(rows.len() == map.len(), "incomplete market manifest");
    Ok(rows)
}
#[derive(Deserialize)]
struct Record {
    asset: u16,
    close: String,
    trigger_source_us: Option<i64>,
    bn_visible_us: Option<i64>,
    bn_seq: Option<u64>,
    seq: u64,
    recv_us: i64,
    publish_us: i64,
    visible_us: i64,
    online_terms_bp: Option<[f64; 14]>,
    price: Observed,
}
#[derive(Deserialize)]
struct Observed {
    discovery: Option<fair_cross::discovery::Snapshot>,
    shared: Option<fair_cross::shared::SharedPrice>,
    decision_us: i64,
    bn: Top,
    status: String,
    inputs: Option<Factors>,
    fair_price_100ms: Option<Forecast>,
    fair_price_16ms: Option<Forecast>,
    bitget: Option<Leg>,
    gate: Option<Leg>,
}
#[derive(Deserialize)]
struct Factors {
    micro_trend: [f32; 12],
    bn_basket_imbalance: f32,
    bn_basket_momentum: f32,
}
impl Factors {
    fn checked(&self) -> Result<Inputs> {
        let mut v = [0.; 14];
        v[..12].copy_from_slice(&self.micro_trend);
        v[12] = self.bn_basket_imbalance;
        v[13] = self.bn_basket_momentum;
        Inputs::checked(&v).context("bad factor value")
    }
}
#[derive(Deserialize)]
struct Forecast {
    fair: f64,
    horizon_ms: i64,
}
#[derive(Deserialize)]
struct RefPrice {
    fair: f64,
}
#[derive(Deserialize)]
struct Leg {
    transmission: Option<[Option<fair_cross::Forecast>; 7]>,
    quote: Option<Top>,
    basis_bp: Option<f64>,
    slow_bp: Option<f64>,
    intraday: Option<fair_cross::spread::Intraday>,
    status: String,
    fair_price: Option<f64>,
    decision_fair: Option<[RefPrice; 2]>,
}

#[derive(Default, Serialize)]
struct Counts {
    rows: u64,
    inputs: u64,
    center: u64,
    center_16ms: u64,
    basis: [u64; 2],
    priced: [u64; 2],
    eligible: [u64; 2],
    place: [u64; 2],
    amend: [u64; 2],
    cancel: [u64; 2],
    shutdown_cancel: [u64; 2],
}
fn aligned(q: Top, tick: f64) -> bool {
    q.valid()
        && tick.is_finite()
        && tick > 0.
        && [q.bid, q.ask].into_iter().all(|p| {
            let x = p / tick;
            (x - x.round()).abs() <= 1e-6
        })
}
// 只随离线行情覆盖，定时风控撤单可以回指最后一次观察，不能伪装成刚收到行情。
#[derive(Clone, Copy)]
struct Evidence {
    discovery: Option<fair_cross::discovery::Snapshot>,
    shared: Option<fair_cross::shared::SharedPrice>,
    at: i64,
    seq: u64,
    bn: Top,
    local: [Option<Top>; 2],
    inputs: Option<Inputs>,
    terms: Option<[f64; 14]>,
    basis: [Option<f64>; 2],
}
struct Driver {
    last: Vec<Option<Evidence>>,
    risk: FairPortfolio,
    mgr: StrategyManager,
    ids: Vec<i32>,
    mapping: Vec<Mapping>,
    stats: Vec<Counts>,
    out: BufWriter<std::io::Stdout>,
    peak: f64,
    acked: u64,
}
/// 文件和实时 Shadow 只确认本地意图，不假设成交。真实订单不能进入本方法。
pub(super) fn acknowledge_empty(
    risk: &FairPortfolio,
    mgr: &mut StrategyManager,
    a: &super::Intent,
    t: i64,
) -> Result<()> {
    ensure!(
        a.key.source == 2 && risk.fill_seq() == 0,
        "unexpected live order in shadow"
    );
    let order = risk.order(a.key.order as i64).context("unknown owner")?;
    let status = if a.key.action == Action::Cancel || a.is_ioc() {
        OrderStatus::Canceled
    } else {
        OrderStatus::New
    };
    let update = WsOrderUpdate::new(
        t,
        order.symbol.clone(),
        a.key.order as i64,
        a.key.order as i64,
        order.side,
        order.order_type,
        if a.is_ioc() {
            TimeInForce::IOC
        } else {
            TimeInForce::GTX
        },
        a.price,
        order.quantity,
        0.,
        status,
        order.venue,
    );
    let frame = super::reports::encode(&update)?;
    super::reports::apply_private(risk, mgr, &frame, t)?;
    ensure!(
        !risk.needs_reconciliation(),
        "shadow acknowledgement failed"
    );
    Ok(())
}
impl Driver {
    fn drain(&mut self, t: i64, from_book: Option<usize>, stop: bool) -> Result<()> {
        while let Some(a) = self.risk.pop() {
            let i = a.key.asset as usize;
            let v = a.key.venue as usize;
            ensure!(
                v < 2 && a.key.role == Role::Entry && a.key.time_us == t,
                "unexpected hedge or time"
            );
            let s = self
                .mgr
                .fair_cross_mut(self.ids[i])
                .context("strategy missing")?;
            let packet = s.prepare_intent(&a)?;
            let wire = wire_check(&a, &packet)?;
            let key = hex::encode(a.key.encode());
            let c = &mut self.stats[i];
            match a.key.action {
                Action::Place => c.place[v] += 1,
                Action::Amend => c.amend[v] += 1,
                Action::Cancel if stop => c.shutdown_cancel[v] += 1,
                Action::Cancel => c.cancel[v] += 1,
                _ => anyhow::bail!("unexpected action"),
            };
            let tick = self.mapping[i].ticks[v].context("disabled venue")?;
            ensure!(
                (a.price / tick - (a.price / tick).round()).abs() < 1e-6,
                "off tick intent"
            );
            let e = self.last[i].context("missing shadow source")?;
            let evidence = json!({
                "seq":e.seq,"decision_us":e.at,"from_book":from_book==Some(i),
                "inputs":e.inputs,"terms_bp":e.terms,"basis_bp":e.basis[v],
                "binance":e.bn,"local":e.local[v],"discovery":e.discovery,"shared":e.shared
            });
            writeln!(
                self.out,
                "{}",
                json!({"mode":"shadow","symbol":format!("{}USDT",self.mapping[i].asset),
                "intent":a,"from_key":key,"wire":wire,"evidence":evidence,
                "shutdown":stop,"simulated_ack":true,"fills":0})
            )?;
            self.peak = self.peak.max(self.risk.gross());
            acknowledge_empty(&self.risk, &mut self.mgr, &a, t)?;
            self.acked += 1;
        }
        Ok(())
    }
    fn clock(&mut self, t: i64, stop: bool) -> Result<()> {
        ensure!(self.risk.advance(t), "clock rollback");
        for id in &self.ids {
            let s = self.mgr.fair_cross_mut(*id).context("strategy missing")?;
            if s.active_orders().next().is_some() {
                s.handle_period_clock(t);
            }
        }
        self.drain(t, None, stop)
    }
}
pub(super) fn run(args: Args) -> Result<()> {
    let mut spec: Session = read(&args.plan)?;
    let start = fair_cross::midnight(&spec.day)?;
    let stop = start + fair_cross::DAY_US;
    let fees: FeeSnapshot = read(&args.fees)?;
    ensure!(
        spec.kind == "flat_shadow"
            && fees.as_of_utc == spec.fee_as_of
            && !spec.frames.is_empty()
            && spec.mapping.len() == spec.plan.assets.len()
            && spec.frames.windows(2).all(|x| x[0].ts_us < x[1].ts_us)
            && spec.frames.iter().all(|f| f.ts_us >= start
                && f.ts_us < stop
                && f.valid_until_us
                    .is_some_and(|end| end >= f.ts_us && end - f.ts_us <= 60_000_000)
                && f.fill_seq == 0
                && f.reconciled
                && !f.transfer_pending
                && f.accounts.iter().all(|a| a.maintenance == 0.
                    && a.zero_mm_verified
                    && a.other_gross == 0.
                    && a.verified_one_way)),
        "expected timestamped flat shadow checks"
    );
    let mut counts = audit(&args.market_log, &spec.mapping)?;
    let mut indexes = BTreeMap::new();
    for (i, (a, m)) in spec.plan.assets.iter().zip(&spec.mapping).enumerate() {
        ensure!(
            indexes.insert(m.id, i).is_none()
                && a.symbol == format!("{}USDT", m.asset)
                && a.initial_positions == [0; 3]
                && m.ticks[2].is_some()
                && m.ticks[..2].iter().any(Option::is_some)
                && a.contracts
                    .iter()
                    .zip(m.ticks)
                    .all(|(c, t)| c.enabled == t.is_some()
                        && t.is_none_or(|v| v.is_finite() && v > 0.)),
            "invalid shadow mapping"
        );
    }
    fees.apply(&mut spec.plan)?;
    let limits: RateLimits = read(&args.rate_limits)?;
    let risk = FairPortfolio::with_limits(spec.plan, args.run_id, 1, 100_000, limits)?;
    args.execution.install(&risk)?;
    let mut mgr = StrategyManager::new();
    let n = spec.mapping.len();
    let ids = (0..n)
        .map(|i| risk.register(&mut mgr, i))
        .collect::<Result<_>>()?;
    let mut models = (0..n)
        .map(|_| IntradayShadow::new(&spec.day))
        .collect::<Result<Vec<_>>>()?;
    let mut d = Driver {
        last: vec![None; n],
        risk,
        mgr,
        ids,
        mapping: spec.mapping,
        stats: (0..n).map(|_| Counts::default()).collect(),
        out: BufWriter::new(std::io::stdout()),
        peak: 0.,
        acked: 0,
    };
    let mut trial_window = None;
    let max_entry = args.trial_max_entry.unwrap_or(15.);
    ensure!(
        max_entry > 0. && max_entry <= TRIAL_MAX_ENTRY,
        "invalid trial cap"
    );
    let mut last = 0;
    let mut expiry = 0;
    let mut clock = 0;
    let mut checked = 0;
    let mut anchors = vec![None; n];
    let mut inferred = vec![None; n];
    let mut frames = spec.frames.into_iter().peekable();
    for line in BufReader::new(File::open(args.prices)?).lines() {
        let r: Record = serde_json::from_str(&line?)?;
        let i = *indexes.get(&r.asset).context("unexpected symbol id")?;
        let left = counts.get_mut(&r.asset).context("missing price manifest")?;
        *left = left.checked_sub(1).context("surplus market record")?;
        let p = r.price;
        let t = p.decision_us;
        let refresh = matches!(r.close.as_str(), "bitget" | "gate" | "spot" | "bybit");
        let revision = r.close == "same_ms";
        let raw = r.trigger_source_us.unwrap_or(p.bn.source_us);
        let a = r.bn_visible_us.unwrap_or(r.visible_us);
        let seq = r.bn_seq.unwrap_or(r.seq);
        let this = (
            seq,
            a,
            p.bn.source_us,
            p.bn.bid,
            p.bn.ask,
            p.bn.bid_size,
            p.bn.ask_size,
        );
        let valid = if refresh {
            anchors[i] == Some(this)
        } else {
            let allowed = anchors[i].map_or(!revision, |(old, _, ts, _, _, _, _)| {
                seq > old
                    && if revision {
                        p.bn.source_us == ts
                    } else {
                        p.bn.source_us > ts
                    }
            });
            anchors[i] = Some(this);
            allowed && raw == p.bn.source_us && a == r.visible_us
        };
        ensure!(
            (start..stop).contains(&t)
                && r.visible_us <= t
                && last <= t
                && valid
                && p.bn.source_us <= a
                && a <= r.visible_us
                && raw > 0
                && raw <= r.recv_us
                && r.recv_us <= r.publish_us
                && r.publish_us <= r.visible_us
                && d.last[i].is_none_or(|e| e.seq < r.seq && e.bn.source_us <= p.bn.source_us),
            "invalid decision clock"
        );
        last = t;
        while let Some(f) = frames.next_if(|f| f.ts_us <= t) {
            if expiry > 0 && expiry < f.ts_us {
                d.clock(expiry + 1, false)?;
            }
            ensure!(d.risk.reconcile(f.ts_us, f), "risk snapshot failed");
            expiry = f
                .valid_until_us
                .context("missing recorded account coverage")?;
            checked += 1;
            d.clock(f.ts_us, false)?;
        }
        if expiry > 0 && expiry < t {
            d.clock(expiry + 1, false)?;
            expiry = 0;
        }
        let x = p.inputs.as_ref().map(Factors::checked).transpose()?;
        let bn = p.bn;
        let ready = bn.fresh(t, MAX_AGE) && aligned(bn, d.mapping[i].ticks[2].unwrap());
        let mut terms = r.online_terms_bp;
        let (center, guard) = if args.intraday {
            ensure!(
                p.fair_price_100ms.is_none() && p.fair_price_16ms.is_none(),
                "intraday mode cannot override released prices"
            );
            let input = x.filter(|_| ready && p.status == "missing_prior");
            let [main, guard] = if refresh {
                let cache = inferred[i].context("missing Binance origin")?;
                let mut scores: [Option<fair_cross::Prediction>; 2] = cache;
                for score in &mut scores {
                    if score.is_some_and(|z| t - a >= z.horizon_ms * 1000 || !ready) {
                        *score = None;
                    }
                }
                scores
            } else {
                let h = models[i].mark(t, bn, input, revision)?;
                inferred[i] = Some(h);
                h
            };
            terms = main.zip(input).map(|(_, z)| models[i].terms(z));
            (main.map(|p| p.fair), guard.is_some())
        } else {
            (
                p.fair_price_100ms
                    .filter(|z| p.status == "ok" && ready && z.horizon_ms == 100 && z.fair > 0.)
                    .map(|z| z.fair),
                p.fair_price_16ms.is_some_and(|z| {
                    p.status == "ok" && ready && z.horizon_ms == 16 && z.fair > 0.
                }),
            )
        };
        let mut quotes = [None; 3];
        let mut basis = [None; 2];
        let mut slow = [fair_cross::spread::Center::default(); 2];
        let mut transmission = [None; 2];
        let c = &mut d.stats[i];
        c.rows += 1;
        c.inputs += u64::from(x.is_some());
        c.center += u64::from(center.is_some());
        c.center_16ms += u64::from(guard);
        if let Some(fair) = center {
            quotes[2] = Some(Quote {
                top: bn,
                buy: fair,
                sell: fair,
            });
        }
        for (v, leg) in [p.bitget, p.gate].into_iter().enumerate() {
            let (Some(l), Some(tick)) = (leg, d.mapping[i].ticks[v]) else {
                continue;
            };
            let Some(b) = l.basis_bp else { continue };
            basis[v] = Some(b);
            slow[v] = fair_cross::spread::Center {
                slow_bp: l.slow_bp,
                intraday: l.intraday,
            };
            if !args.intraday {
                transmission[v] = l.transmission;
            }
            c.basis[v] += 1;
            let (Some(fair), Some(q)) = (
                center,
                l.quote.filter(|q| q.fresh(t, MAX_AGE) && aligned(*q, tick)),
            ) else {
                continue;
            };
            let (buy, sell) = if args.intraday {
                if l.status != "missing_prior" {
                    continue;
                }
                let leg = bn.mid() * ((fair / bn.mid()) + b * 1e-4);
                (leg, leg)
            } else {
                if l.status != "ok" {
                    continue;
                }
                let Some(f) = l.fair_price else { continue };
                l.decision_fair.map_or((f, f), |a| (a[0].fair, a[1].fair))
            };
            quotes[v] = Some(Quote { top: q, buy, sell });
            c.priced[v] += 1;
            c.eligible[v] += u64::from(t <= expiry && !d.risk.locked());
        }
        if let Some(seconds) = args.trial_seconds {
            if trial_window.is_none()
                && t <= expiry
                && !d.risk.locked()
                && quotes[..2].iter().any(Option::is_some)
            {
                let end = t + i64::from(seconds) * 1_000_000;
                d.risk.bound_trial(end, max_entry)?;
                if args.require_exit_grid {
                    d.risk.require_exit_grid()?;
                } else if args.budget_residuals {
                    d.risk.budget_residuals(false)?;
                }
                trial_window = Some((t, end));
            }
        }
        if t - clock >= 10_000 || trial_window.is_some_and(|(_, end)| clock < end && end <= t) {
            d.clock(t, false)?;
            clock = t;
        }
        // 重建中心价的回放不借用另一条预测路径的增量。
        let discovery = if args.intraday { None } else { p.discovery };
        d.last[i] = Some(Evidence {
            discovery,
            shared: if args.intraday { None } else { p.shared },
            at: t,
            seq: r.seq,
            bn,
            local: [quotes[0].map(|q| q.top), quotes[1].map(|q| q.top)],
            inputs: x,
            terms,
            basis,
        });
        d.mgr
            .fair_cross_mut(d.ids[i])
            .context("missing owner")?
            .set_action_terms(terms);
        d.mgr
            .fair_cross_mut(d.ids[i])
            .context("missing strategy")?
            .handle_market(
                t,
                quotes,
                std::array::from_fn(|v| fair_cross::execution_models::Observation {
                    basis_bp: basis[v],
                    transmission: transmission[v].as_ref().map(|s| s.as_slice()),
                }),
                slow,
                discovery.as_ref(),
            );
        d.drain(t, Some(i), false)?;
    }
    ensure!(
        counts.values().all(|n| *n == 0) && last > 0,
        "incomplete price tape"
    );
    d.risk.stop();
    d.clock(last, true)?;
    ensure!(
        d.risk.gross() == 0.
            && d.risk.fill_seq() == 0
            && !d.risk.needs_reconciliation()
            && d.ids.iter().all(|id| d
                .mgr
                .fair_cross_mut(*id)
                .is_some_and(|s| s.active_orders().next().is_none())),
        "unclosed shadow reservations"
    );
    let by_asset: BTreeMap<_, _> = d
        .mapping
        .iter()
        .zip(&d.stats)
        .map(|(m, c)| (&m.asset, c))
        .collect();
    let (_, throttled) = d.risk.take_throttles();
    let mut report = json!({"mode":"shadow","complete":true,"intraday":args.intraday,"fee_as_of":spec.fee_as_of,
        "residual":d.risk.residual_stats(), "require_exit_grid":args.require_exit_grid, "grid_rejections":d.risk.grid_rejections(),
        "trial_seconds":args.trial_seconds,"trial_window_us":trial_window,
        "trial_max_entry":args.trial_seconds.map(|_|max_entry),"last_event_us":last,"limits_blocked":throttled,"run":args.run_id,"accounts_checked":checked,"by_asset":by_asset,
        "peak_reserved":d.peak,"acks":d.acked,"final_reserved":d.risk.gross(),"fills":0,"trading":false});
    args.execution.report(&d.risk, &mut report);
    writeln!(d.out, "{report}")?;
    d.out.flush()?;
    Ok(())
}
