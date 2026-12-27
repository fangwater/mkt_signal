//! 只注册 FairCrossStrategy。仅 trial --execute 在三所核验和预热通过后创建委托发布端。
use anyhow::{ensure, Context, Result};
use clap::{Parser, Subcommand};
use fair_cross::{
    sizing::{Frame, Plan, ATOMS},
    Top,
};
use mkt_signal::strategy::{
    fair_cross_strategy::{FairPortfolio, Intent, Quote, RateLimits, VENUES},
    ws_order_update::WsOrderUpdate,
    StrategyManager,
};
use order_common::{OrderStatus, TimeInForce};
use serde::Deserialize;
use serde_json::json;
use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::PathBuf,
};

#[path = "fair_latency.rs"]
mod latency;
#[path = "fair_observer.rs"]
mod observer;
#[path = "fair_ports.rs"]
mod ports;
#[path = "fair_reports.rs"]
mod reports;
#[path = "fair_shadow.rs"]
mod shadow;
#[path = "fair_trial.rs"]
mod trial;

#[derive(Parser)]
struct Args {
    #[arg(long, required = true)]
    fair_cross: bool,
    #[command(subcommand)]
    command: Mode,
}
#[derive(Subcommand)]
enum Mode {
    /// JP 限时联调。缺省只读，不允许历史行情或演练账户放行。
    Trial(trial::Args),
    /// 仅读取现有订单路由、账户私报和交易连接状态，不能发布订单。
    Readiness {
        #[arg(long,default_value_t=10,value_parser=clap::value_parser!(u64).range(2..=60))]
        seconds: u64,
    },
    /// 只读闭合行情与空仓核验。仅产生隔离意图及模拟 ACK。
    Shadow(shadow::Args),
    /// 本地交易意图与回报演练。输入和账户服务完全隔离。
    Replay {
        #[arg(long)]
        plan: PathBuf,
        #[arg(long)]
        tape: PathBuf,
        #[arg(long)]
        run_id: u64,
        #[arg(long, default_value_t = 100_000)]
        ack_us: i64,
        /// 按账户与交易场所配置 1s / 10s / 60s 滑窗，默认使用仓库参考值。
        #[arg(long)]
        rate_limits: Option<PathBuf>,
        /// 显式加载盘前费率文件，离线回放不连接账户。
        #[arg(long)]
        fees: Option<PathBuf>,
    },
    /// 订阅现有三所账户流，独立为面板生成低频状态。
    Observe {
        #[arg(long)]
        snapshot: PathBuf,
        #[arg(long)]
        reference_capital: f64,
        #[arg(long)]
        seconds: Option<u64>,
        /// 仅用已有 Query IPC 补查停更的 Gate 统一账户权益。
        #[arg(long)]
        gate_equity_query: bool,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    now_us: i64,
    input: Event,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Level {
    source_us: i64,
    bid: f64,
    ask: f64,
    bid_size: f64,
    ask_size: f64,
    fair: f64,
    sell_fair: Option<f64>,
}
impl Level {
    fn quote(self) -> Quote {
        Quote {
            top: Top {
                source_us: self.source_us,
                bid: self.bid,
                ask: self.ask,
                bid_size: self.bid_size,
                ask_size: self.ask_size,
            },
            buy: self.fair,
            sell: self.sell_fair.unwrap_or(self.fair),
        }
    }
}
#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
enum Event {
    Risk {
        frame: Box<Frame>,
    },
    /// 私有流健康事件只改变连接状态，不能延长风险证据的有效期。
    Ws {
        venue: usize,
        healthy: bool,
    },
    Book {
        #[serde(default)]
        asset: usize,
        bitget: Option<Level>,
        gate: Option<Level>,
        binance: Option<Level>,
    },
    Private {
        frame_hex: String,
    },
    TradeResult {
        payload_hex: String,
    },
    QueryResult {
        payload_hex: String,
    },
    Report {
        id: usize,
        filled: Option<u32>,
        /// 不能整除盘前单位时，以 10^-8 原生单位传累计量。二选一。
        filled_native_atoms: Option<i64>,
        state: State,
        price: Option<f64>,
        exchange_id: Option<i64>,
    },
    Clock,
    Protect,
}
#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum State {
    Accepted,
    Live,
    Done,
    Reconciled,
}
struct Sent {
    id: i64,
    tif: TimeInForce,
    unit_atoms: i64,
    terminal: Option<i64>,
}
/// JSON 沿用原盘前份数，保留精细成交和原生整数。转换仅发生在离线演练写出端。
fn plan_units(v: &mut serde_json::Value, scale: u32) {
    if scale == 1 {
        return;
    }
    if let Some(raw) = v.as_i64() {
        let k = i64::from(scale);
        *v = if raw % k == 0 {
            json!(raw / k)
        } else {
            json!(raw as f64 / k as f64)
        };
    } else if let Some(rows) = v.as_array_mut() {
        for item in rows {
            plan_units(item, scale);
        }
    } else if let Some(row) = v.as_object_mut() {
        for (name, item) in row {
            match name.as_str() {
                "sizing" | "last_sizing" | "orders" | "positions" | "remaining" | "filled"
                | "requested" | "depth_left" | "lots" => plan_units(item, scale),
                "notional_per_lot" => {
                    if let Some(n) = item.as_f64() {
                        *item = json!(n * f64::from(scale));
                    }
                }
                key if key.ends_with("_lots") => plan_units(item, scale),
                _ => {}
            }
        }
    }
}

/// 仅在离线演练中做一次与交易引擎相同的解码和 WS 编码。没有发送端。
fn wire_check(
    a: &Intent,
    packet: &trade_engine::trade_request::PreparedTradeRequest,
) -> Result<serde_json::Value> {
    use fair_cross::decision::{Action, Role};
    use trade_engine::{bitget_ws, gate_ws, ltp_ws, trade_request::TradeRequestMsg};
    let msg = TradeRequestMsg::parse(&packet.to_bytes()).context("invalid order IPC")?;
    ensure!(
        msg.client_order_id == a.key.order as i64,
        "order identity mismatch"
    );
    let v = a.key.venue as usize;
    let raw = match v {
        0 => bitget_ws::build_order_payload(&msg, 1)?,
        1 => gate_ws::build_api_payload(&msg, 1)?,
        2 => ltp_ws::build_order_payload(runtime_common::exchange::Exchange::Binance, &msg, 1)?,
        _ => anyhow::bail!("unknown order route"),
    };
    let body: serde_json::Value = serde_json::from_str(&raw)?;
    let kind = msg.req_type as u32;
    if a.key.action != Action::Place {
        return Ok(json!({"req_type":kind}));
    }
    let n = |x: &serde_json::Value| -> Result<f64> {
        x.as_str()
            .context("missing price or quantity")?
            .parse()
            .context("invalid decimal")
    };
    let (tif, price, native, reduce, buy) = match v {
        0 => {
            let p = &body["args"][0];
            (
                &p["timeInForce"],
                n(&p["price"])?,
                n(&p["qty"])?,
                p["reduceOnly"] == "YES",
                p["side"] == "buy",
            )
        }
        1 => {
            let p = &body["payload"]["req_param"];
            let size = n(&p["size"])?;
            (
                &p["tif"],
                n(&p["price"])?,
                size.abs(),
                p["reduce_only"] == true,
                size > 0.,
            )
        }
        _ => {
            let p = &body["args"];
            (
                &p["timeInForce"],
                n(&p["limitPrice"])?,
                n(&p["orderQty"])?,
                p["reduceOnly"] == "true",
                p["side"] == "BUY",
            )
        }
    };
    let native_symbol = [
        &body["args"][0]["symbol"],
        &body["payload"]["req_param"]["contract"],
        &body["args"]["sym"],
    ][v]
        .as_str()
        .filter(|value| !value.is_empty())
        .context("missing WS symbol")?;
    let expected = if a.key.role == Role::Protect {
        ["ioc", "ioc", "IOC"]
    } else {
        ["post_only", "poc", "GTX"]
    };
    ensure!(
        tif == expected[v]
            && reduce == a.sizing.reduce_only
            && buy == (a.key.side == 1)
            && (native * ATOMS as f64).round() as i64 == a.sizing.native_atoms
            && (price - a.price).abs() <= 1e-12 * a.price,
        "WS payload differs from the approved order"
    );
    Ok(
        json!({"req_type":kind,"time_in_force":tif,"price":price,"native_qty":native,"reduce_only":reduce,"native_symbol":native_symbol}),
    )
}

pub(super) fn run() -> Result<()> {
    match Args::parse().command {
        Mode::Trial(args) => trial::run(args),
        Mode::Readiness { seconds } => ports::check(seconds),
        Mode::Shadow(args) => shadow::run(args),
        Mode::Observe {
            snapshot,
            reference_capital,
            seconds,
            gate_equity_query,
        } => observer::run(snapshot, reference_capital, seconds, gate_equity_query),
        Mode::Replay {
            plan,
            tape,
            run_id,
            ack_us,
            rate_limits,
            fees,
        } => {
            let mut plan: Plan = serde_json::from_reader(File::open(plan)?)?;
            let fee_as_of = if let Some(path) = fees {
                let snapshot: fair_cross::sizing::FeeSnapshot =
                    serde_json::from_reader(File::open(path)?)?;
                snapshot.apply(&mut plan)?;
                Some(snapshot.as_of_utc)
            } else {
                None
            };
            let limits = if let Some(path) = rate_limits {
                serde_json::from_reader(File::open(path)?)?
            } else {
                RateLimits::reference()?
            };
            let count = plan.assets.len();
            let risk = FairPortfolio::with_limits(plan, run_id, 1, ack_us, limits)?;
            let mut mgr = StrategyManager::new();
            let ids = (0..count)
                .map(|i| risk.register(&mut mgr, i))
                .collect::<Result<Vec<_>>>()?;
            let mut sent = Vec::<Sent>::new();
            // 只供文件回放。终态会移除订单，完全相同的终态包重传不能再推进账本。
            let mut terminal_packets = std::collections::BTreeSet::new();
            for (n, line) in BufReader::new(File::open(tape)?).lines().enumerate() {
                let Row { now_us, input } =
                    serde_json::from_str(&line?).with_context(|| format!("bad event {}", n + 1))?;
                ensure!(risk.advance(now_us), "time rollback");
                match input {
                    Event::Risk { frame } => {
                        risk.reconcile(now_us, *frame);
                        mgr.handle_period_clock(now_us);
                    }
                    Event::Ws { venue, healthy } => {
                        ensure!(risk.set_ws_health(venue, healthy), "invalid WS venue");
                        mgr.handle_period_clock(now_us);
                    }
                    Event::Clock => {
                        mgr.handle_period_clock(now_us);
                    }
                    Event::Protect => {
                        risk.stop();
                        mgr.handle_period_clock(now_us);
                    }
                    Event::Book {
                        asset,
                        bitget,
                        gate,
                        binance,
                    } => {
                        let id = *ids.get(asset).context("invalid asset index")?;
                        mgr.fair_cross_mut(id)
                            .context("missing strategy")?
                            .handle_quotes(
                                now_us,
                                [bitget, gate, binance].map(|v| v.map(Level::quote)),
                            );
                    }
                    Event::Private { frame_hex } => {
                        let bytes = hex::decode(frame_hex)?;
                        if !terminal_packets.contains(&bytes)
                            && reports::apply_private(&risk, &mut mgr, &bytes, now_us)?.terminal
                        {
                            terminal_packets.insert(bytes);
                        }
                    }
                    Event::TradeResult { payload_hex } => {
                        reports::apply_transport(&risk, &mut mgr, &hex::decode(payload_hex)?)?
                    }
                    Event::QueryResult { payload_hex } => {
                        reports::apply_query(&risk, &mut mgr, &hex::decode(payload_hex)?)?
                    }
                    Event::Report {
                        id,
                        filled,
                        filled_native_atoms,
                        state,
                        price,
                        exchange_id,
                    } => {
                        let sent = sent
                            .get_mut(id.checked_sub(1).context("invalid order")?)
                            .context("unknown order")?;
                        let filled = match (filled, filled_native_atoms) {
                            (Some(n), None) => i64::from(n)
                                .checked_mul(sent.unit_atoms)
                                .context("quantity overflow")?,
                            (None, Some(n)) if n >= 0 => n,
                            _ => anyhow::bail!("specify exactly one cumulative fill quantity"),
                        };
                        if let Some(old) = sent.terminal {
                            ensure!(
                                old == filled && state == State::Done,
                                "changed terminal report"
                            );
                        } else if state != State::Accepted {
                            let order = risk
                                .order(sent.id)
                                .context("order missing from OrderManager")?;
                            let qty = filled as f64 / ATOMS as f64;
                            let status = if state == State::Done {
                                if (order.quantity * ATOMS as f64).round() as i64 == filled {
                                    OrderStatus::Filled
                                } else {
                                    OrderStatus::Canceled
                                }
                            } else if filled > 0 {
                                OrderStatus::PartiallyFilled
                            } else {
                                OrderStatus::New
                            };
                            let update = WsOrderUpdate::new(
                                now_us,
                                order.symbol.clone(),
                                exchange_id.or(order.exchange_order_id).unwrap_or(sent.id),
                                sent.id,
                                order.side,
                                order.order_type,
                                sent.tif,
                                price.unwrap_or(order.price),
                                order.quantity,
                                qty,
                                status,
                                order.venue,
                            );
                            if state == State::Reconciled {
                                let mut strategy =
                                    mgr.take(order.get_strategy_id()).context("no strategy")?;
                                ensure!(
                                    strategy.is_strategy_order(sent.id)
                                        && strategy.apply_live_order_query(&update, false),
                                    "reconciliation failed"
                                );
                                mgr.insert(strategy);
                            } else {
                                let frame = reports::encode(&update)?;
                                reports::apply_private(&risk, &mut mgr, &frame, now_us)?;
                            }
                            if status.is_finished() {
                                sent.terminal = Some(filled);
                            }
                        } else {
                            ensure!(filled == 0, "ack cannot change fills");
                        }
                    }
                }
                let mut actions = vec![];
                while let Some(a) = risk.pop() {
                    let scale = risk
                        .lots_per_unit(a.key.asset as usize)
                        .context("unknown instrument")?;
                    let packet = mgr
                        .fair_cross_mut(ids[a.key.asset as usize])
                        .context("missing order owner")?
                        .prepare_intent(&a)?;
                    let wire = wire_check(&a, &packet)?;
                    if a.key.action == fair_cross::decision::Action::Place {
                        let unit_atoms = (a.sizing.native_atoms / i64::from(a.sizing.lots))
                            .checked_mul(i64::from(scale))
                            .context("quantity scale overflow")?;
                        sent.push(Sent {
                            id: a.key.order as i64,
                            unit_atoms,
                            tif: if a.key.role == fair_cross::decision::Role::Protect {
                                TimeInForce::IOC
                            } else {
                                TimeInForce::GTX
                            },
                            terminal: None,
                        });
                    }
                    let mut intent = json!(a);
                    plan_units(&mut intent, scale);
                    actions.push(json!({"intent":intent,"wire":wire,"venue":VENUES[a.key.venue as usize].trade_engine_exchange(),
                        "from_key":hex::encode(a.key.encode())}));
                }
                let mut queries = vec![];
                let mut assets = Vec::with_capacity(ids.len());
                for (i, &id) in ids.iter().enumerate() {
                    let s = mgr.fair_cross_mut(id).context("resident strategy")?;
                    while let Some((venue, bytes)) = s.take_due_query()? {
                        let req = trade_engine::query_request::QueryRequestMsg::parse(&bytes)
                            .context("invalid local order query")?;
                        queries.push(json!({"venue":venue,"client_order_id":req.client_query_id,
                            "req_type":req.req_type as u32}));
                    }
                    let scale = risk.lots_per_unit(i).context("missing grid")?;
                    let mut asset = json!({"asset":i,"positions":risk.positions(i),"lots_per_unit":scale,
                        "orders":s.active_orders().collect::<Vec<_>>(),
                        "last_fill":s.last_fill_key(),"last_sizing":s.last_sizing()});
                    plan_units(&mut asset, scale);
                    assets.push(asset);
                }
                let (blocked, blocked_count) = risk.take_throttles();
                println!(
                    "{}",
                    json!({"throttles":blocked.into_iter().flatten().collect::<Vec<_>>(),"throttled_total":blocked_count,"fee_as_of":fee_as_of,"event":n+1,"mode":"replay","actions":actions,"queries":queries,"assets":assets,
                    "locked":risk.locked(),"reconcile":risk.needs_reconciliation(),"gross":risk.gross(),"fill_seq":risk.fill_seq()})
                );
            }
            ensure!(!risk.needs_reconciliation(), "unresolved order facts");
            Ok(())
        }
    }
}
