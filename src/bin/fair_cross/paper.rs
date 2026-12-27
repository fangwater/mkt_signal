//! Offline order lifecycle test for one instrument. The caller normalizes all
//! quantities to a common integer unit and supplies approved, on-tick prices.
use super::supervisor::VENUES;
use anyhow::{ensure, Context, Result};
use mkt_signal::pre_trade::order_manager::{
    BinanceAccountMode, Order, OrderQuantizedValue, OrderType, PreTradeOrderRequestExt, Side,
};
use serde::Deserialize;
use serde_json::{json, Value};
use signal_common::tick_math::QuantizedValue;
use std::{
    fs::File,
    io::{BufRead, BufReader, Cursor},
    path::PathBuf,
};
use trade_engine::trade_request::TradeRequestMsg;

const DEMO: &str = include_str!("example.jsonl");
const BN: usize = 2;
use fair_cross::decision::{LiveReview, Outcome, Reason, Role, Test, BUFFER_BP, MAKER_BP};
#[path = "paper_account.rs"]
mod paper_account;
#[path = "paper_audit.rs"]
mod paper_audit;
use paper_audit::Trace;
#[path = "paper_size.rs"]
mod paper_size;
use fair_cross::sizing::{Purpose, ATOMS};
use paper_size::{Allocation, Control, Timed};

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Quote {
    bid: f64,
    ask: f64,
    fair: f64,
    source_us: Option<i64>,
    bid_size: Option<f64>,
    ask_size: Option<f64>,
    #[serde(skip)]
    sell_fair: Option<f64>,
}
impl Quote {
    fn px(self, s: i64) -> f64 {
        if s > 0 {
            self.bid
        } else {
            self.ask
        }
    }
    fn fair_for(self, s: i64) -> f64 {
        if s < 0 {
            self.sell_fair.unwrap_or(self.fair)
        } else {
            self.fair
        }
    }
    fn edge(self, s: i64) -> f64 {
        let fair = self.fair_for(s);
        s as f64 * 1e4 * (fair - self.px(s)) / fair - MAKER_BP
    }
    fn test(self, s: i64, anchor: Self) -> Test {
        Test::evaluate(
            s as i8,
            self.fair_for(s),
            self.px(s),
            self.px(-s),
            anchor.px(-s),
        )
    }
    fn eligible(self, s: i64, anchor: Self) -> bool {
        self.test(s, anchor).allowed()
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum State {
    Accepted,
    Live,
    Reconciled,
    Done,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    id: usize,
    filled: u32,
    state: State,
    price: Option<f64>,
    exchange_id: Option<i64>,
}
#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
enum Event {
    Book {
        bitget: Quote,
        gate: Quote,
        binance: Quote,
    },
    /// 有模型证据的原始 --pricing 行。价格由该行派生，调用方不能另给 fair。
    PricedBook {
        row: Box<Value>,
    },
    Risk {
        frame: Box<fair_cross::sizing::Frame>,
    },
    Ws {
        venue: usize,
        healthy: bool,
    },
    Clock,
    Report(Update),
    Account(paper_account::Frame),
    Batch {
        reports: Vec<Update>,
    },
    /// Stop opening. The next fresh book after maker terminals may protect the residual.
    Protect,
}
#[derive(PartialEq, Clone, Copy)]
enum Pending {
    New,
    Live,
    Amend,
    Cancel,
    Done,
}
struct Resting {
    v: usize,
    s: i64,
    qty: i64,
    filled: i64,
    price: f64,
    exchange_id: i64,
    state: Pending,
    purpose: Purpose,
    allocation: Option<Allocation>,
}
impl Resting {
    fn left(&self) -> i64 {
        if self.state == Pending::Done {
            0
        } else {
            self.qty - self.filled
        }
    }
    // Exercise the same typed order codec as pre_trade, without creating IPC.
    fn request(&self, id: usize, symbol: &str) -> Result<Value> {
        ensure!(
            self.purpose != Purpose::Protect,
            "IOC cannot use the maker codec"
        );
        ensure!(
            self.v != BN || self.purpose == Purpose::Hedge,
            "Binance maker must hedge"
        );
        let purpose = if self.purpose == Purpose::Hedge {
            "hedge"
        } else {
            "entry"
        };
        let side = if self.s == 1 { Side::Buy } else { Side::Sell };
        let sized = self.allocation.as_ref().map(|a| a.original);
        let native = sized.map_or(self.qty as f64, |d| d.native_atoms as f64 / ATOMS as f64);
        let mut order = Order::new(
            VENUES[self.v],
            id as i64,
            OrderType::Limit,
            symbol.to_owned(),
            side,
            native,
            self.price,
            sized.is_some_and(|d| d.reduce_only),
            1.,
            Some(if sized.is_some() {
                BinanceAccountMode::Unified
            } else {
                BinanceAccountMode::Standard
            }),
            true,
        );
        if let Some(d) = sized {
            order.set_quantity_qv(OrderQuantizedValue::new(d.native_atoms, -8, 1));
        }
        if self.exchange_id > 0 {
            order.set_exchange_order_id(self.exchange_id);
        }
        let (action, bytes) = match self.state {
            Pending::New => ("maker", order.get_order_request_bytes()),
            Pending::Amend => (
                "amend",
                order.get_order_modify_bytes(
                    QuantizedValue::from_decimal(self.price).context("invalid price")?,
                ),
            ),
            Pending::Cancel => ("cancel", order.get_order_cancel_bytes()),
            _ => anyhow::bail!("no action for this order"),
        };
        let request = TradeRequestMsg::parse(&bytes.map_err(anyhow::Error::msg)?)
            .context("bad order encoding")?;
        ensure!(request.client_order_id == id as i64, "order ID mismatch");
        self.check_wire(&request)?;
        let mut out = json!({"action":action,"purpose":purpose,"id":id,"venue":VENUES[self.v].trade_engine_exchange(),"signed_qty":self.s*self.left(),
            "price":self.price,"request":format!("{:?}",request.req_type)});
        self.describe(&mut out);
        Ok(out)
    }
}

/// Per-cycle credit is never recycled by an ACK, cancel request or duplicate fill.
/// A second small-venue fill adds only the newly uncovered hedge quantity.
struct Cycle {
    symbol: String,
    budget: i64,
    orders: Vec<Resting>,
    positions: [i64; 3],
    book: Option<[Quote; 3]>,
    stopping: bool,
    trace: Option<Trace>,
    risk: Option<Control>,
}
impl Cycle {
    fn net(&self) -> i64 {
        self.positions.iter().sum()
    }
    fn check(&self) -> Result<()> {
        let net = self.net();
        let mut committed = 0;
        for o in &self.orders {
            if o.purpose == Purpose::Entry {
                ensure!(o.v != BN, "Binance entry prohibited");
            } else if o.left() > 0 {
                ensure!(net * o.s < 0, "hedge must offset reported exposure");
                committed += o.left();
            }
        }
        ensure!(committed <= net.abs(), "excess hedge reservation");
        if let Some(c) = &self.risk {
            ensure!(
                c.book.positions(0) == Some(self.positions),
                "portfolio positions diverged"
            );
            return Ok(());
        }
        for s in [-1, 1] {
            let open: i64 = self
                .orders
                .iter()
                .filter(|o| o.s == s)
                .map(Resting::left)
                .sum();
            ensure!(
                self.net() * s + open <= self.budget,
                "worst-case exposure exceeds budget"
            );
        }
        Ok(())
    }
    // One slice per small venue per cycle. A second slice may join on a later
    // quote, as long as no fill has been reported and the direction agrees.
    fn entries(&mut self, book: &[Quote; 3], actions: &mut Vec<Value>) -> Result<()> {
        let mut side = self.orders.first().map(|o| o.s);
        let mut candidates = Vec::with_capacity(2);
        for (v, &q) in book[..BN].iter().enumerate() {
            if self.orders.iter().any(|o| o.v == v) {
                continue;
            }
            for s in [1, -1] {
                if q.eligible(s, book[BN]) {
                    candidates.push((v, s, q));
                }
            }
        }
        if let Some(control) = &mut self.risk {
            candidates.retain(|&(v, s, q)| {
                let d = control.test(Control::request(v, s, Purpose::Entry, q.px(s), u32::MAX));
                d.lots > 0
            });
        }
        // In a conflict keep just the larger local edge. Same-direction quotes
        // retain their venue order, so neither has to wait for the other.
        if side.is_none() {
            side = candidates
                .iter()
                .max_by(|a, b| a.2.edge(a.1).total_cmp(&b.2.edge(b.1)))
                .map(|c| c.1);
        }
        candidates.retain(|&(_, s, _)| side == Some(s));
        if self.risk.is_some() {
            candidates.sort_unstable_by(|a, b| b.2.edge(b.1).total_cmp(&a.2.edge(a.1)));
        }
        let split = candidates.len() > 1;
        for (index, (v, s, q)) in candidates.into_iter().enumerate() {
            let allocation = if let Some(control) = &mut self.risk {
                let mut r = Control::request(v, s, Purpose::Entry, q.px(s), u32::MAX);
                let d = control.book.preview(r);
                self.budget = i64::from(d.unit_lots);
                if split && index == 0 {
                    let shared = d.slice_lots.min(d.depth_left).min(d.entry_cap_lots);
                    let half = if d.limited_at == Some(v) {
                        shared
                    } else {
                        d.lots
                    }
                    .div_ceil(2);
                    let probe = control
                        .book
                        .preview(fair_cross::sizing::Request { lots: half, ..r });
                    if probe.lots > 0 {
                        r.lots = half;
                    }
                }
                let Some(approval) = control.commit(r) else {
                    continue;
                };
                Some(approval)
            } else {
                None
            };
            let o = Resting {
                v,
                s,
                qty: allocation
                    .as_ref()
                    .map_or(self.budget / 2, |a| i64::from(a.original.lots)),
                allocation,
                filled: 0,
                price: q.px(s),
                exchange_id: 0,
                state: Pending::New,
                purpose: Purpose::Entry,
            };
            let mut a = o.request(self.orders.len() + 1, &self.symbol)?;
            let state = (self.net(), self.budget);
            if let Some(t) = &mut self.trace {
                t.action(&o, book, state, Reason::EntryEdge.bit(), None, &mut a)?;
            }
            actions.push(a);
            self.orders.push(o);
        }
        Ok(())
    }
    // A pending amendment may still be resting at the old price.
    fn crosses(&self, v: usize, s: i64, px: f64) -> bool {
        self.orders.iter().any(|o| {
            o.v == v
                && o.s != s
                && o.left() > 0
                && (o.state == Pending::Amend || (px - o.price) * s as f64 >= 0.)
        })
    }
    // The demo has precomputed venue fairs but no trained fill or queue model.
    // Compare net maker edges and use the anchor as a deterministic tie-break.
    fn passive_route(&mut self, book: &[Quote; 3], s: i64, n: u32) -> Option<usize> {
        let mut best = None;
        let mut edge = BUFFER_BP;
        for v in [BN, 0, 1] {
            let q = book[v];
            if self.crosses(v, s, q.px(s)) {
                continue;
            }
            if q.edge(s) > edge
                && self.risk.as_mut().is_none_or(|c| {
                    c.test(Control::request(v, s, Purpose::Hedge, q.px(s), n))
                        .lots
                        > 0
                })
            {
                best = Some(v);
                edge = q.edge(s);
            }
        }
        best
    }
    fn apply(&mut self, update: Update, meta: Option<paper_account::Meta>) -> Result<()> {
        let Update {
            id,
            filled,
            state,
            price,
            exchange_id,
        } = update;
        let o = self
            .orders
            .get_mut(id.checked_sub(1).context("zero id")?)
            .context("unknown id")?;
        let filled = i64::from(filled);
        ensure!(
            filled >= o.filled && filled <= o.qty,
            "invalid cumulative fill"
        );
        if let Some(exchange_id) = exchange_id {
            ensure!(
                exchange_id > 0 && (o.exchange_id == 0 || o.exchange_id == exchange_id),
                "mismatched exchange id"
            );
            o.exchange_id = exchange_id;
        }
        if o.state == Pending::Done {
            ensure!(
                filled == o.filled,
                "fill changed after final reconciliation"
            );
            return Ok(());
        }
        let delta = filled - o.filled;
        if let Some(c) = &mut self.risk {
            let a = o.allocation.as_mut().context("missing ticket")?;
            ensure!(
                c.book
                    .report(&mut a.ticket, update.filled, state == State::Done),
                "invalid reservation update"
            );
        }
        let was = o.state;
        self.positions[o.v] += o.s * delta;
        o.filled = filled;
        if o.qty == filled || state == State::Done {
            o.state = Pending::Done;
        } else if state == State::Live || state == State::Reconciled {
            exchange_id.context("live report needs exchange_id")?;
            let actual = price.context("live report needs price")?;
            ensure!(actual > 0. && actual.is_finite(), "invalid order price");
            if state == State::Reconciled || (o.state != Pending::Cancel && actual == o.price) {
                o.price = actual;
                o.state = Pending::Live;
            }
        }
        if let Some(t) = &mut self.trace {
            t.report(&update, o, delta, was, meta)?;
        }
        Ok(())
    }
    fn step(&mut self, event: Event) -> Result<Vec<Value>> {
        let mut actions = Vec::new();
        let fresh = matches!(event, Event::Book { .. } | Event::PricedBook { .. });
        if let Some(t) = &mut self.trace {
            t.advance(fresh);
        }
        match event {
            Event::Risk { frame } => {
                let c = self
                    .risk
                    .as_mut()
                    .context("risk snapshot requires --sizing")?;
                let valid = c.book.reconcile(*frame);
                c.checks.push(json!({"stage":"account","reconciled":valid}));
            }
            Event::Ws { venue, healthy } => {
                let c = self.risk.as_mut().context("ws requires --sizing")?;
                ensure!(c.book.set_ws_health(venue, healthy), "invalid WS venue");
                c.checks
                    .push(json!({"stage":"ws","venue":venue,"healthy":healthy}));
            }
            Event::Clock => {
                ensure!(self.risk.is_some(), "clock requires --sizing");
            }
            Event::Book {
                bitget,
                gate,
                binance,
            } => {
                let book = [bitget, gate, binance];
                ensure!(
                    book.iter().all(|q| q.bid > 0.
                        && q.ask > q.bid
                        && q.fair > 0.
                        && q.ask.is_finite()
                        && q.fair.is_finite()),
                    "invalid book"
                );
                self.book = Some(book);
            }
            Event::PricedBook { row } => {
                if let Some(c) = &self.risk {
                    ensure!(
                        row["price"]["decision_us"]
                            .as_i64()
                            .is_some_and(|t| t <= c.now),
                        "pricing not yet visible"
                    );
                }
                let trace = self
                    .trace
                    .as_mut()
                    .context("priced_book requires --audit-dir")?;
                self.book = Some(trace.priced(&row, &self.symbol)?);
            }
            Event::Protect => self.stopping = true,
            Event::Report(update) => self.apply(update, None)?,
            Event::Account(frame) => {
                let trace = self
                    .trace
                    .as_mut()
                    .context("account frames need --audit-dir")?;
                if let Some(c) = &self.risk {
                    ensure!(frame.recv_us <= c.now, "account not yet visible");
                }
                let spec = self.risk.as_ref().and_then(|c| c.book.spec(0));
                let Some((report, meta)) = trace.account(frame, &self.orders, spec)? else {
                    // 成交明细既不改变仓位，也不触发报撤。
                    return Ok(actions);
                };
                self.apply(report, Some(meta))?;
            }
            Event::Batch { reports } => {
                ensure!(!reports.is_empty(), "empty report batch");
                for report in reports {
                    self.apply(report, None)?;
                }
            }
        }
        self.check()?;
        let Some(book) = self.book else {
            return Ok(actions);
        };
        if let Some(c) = &mut self.risk {
            if fresh {
                c.book.update_book(0, book.map(Quote::top));
            }
            self.budget = i64::from(c.book.unit_lots(0));
        }
        let net = self.net();
        let entry_filled = self
            .orders
            .iter()
            .any(|o| o.purpose == Purpose::Entry && o.filled > 0);
        if fresh && !entry_filled && !self.stopping {
            self.entries(&book, &mut actions)?;
        }
        for index in 0..self.orders.len() {
            let o = &self.orders[index];
            if o.state != Pending::Live || o.purpose == Purpose::Protect {
                continue;
            }
            let quote = book[o.v];
            let test = quote.test(o.s, book[BN]);
            let mut constraints = 0;
            let role = if o.purpose == Purpose::Hedge {
                if net * o.s >= 0 {
                    constraints |= Reason::ExposureCovered.bit()
                }
                Role::Hedge
            } else {
                if o.filled > 0 {
                    constraints |= Reason::PartialFill.bit()
                } else if entry_filled && o.price != quote.px(o.s) {
                    constraints |= Reason::OtherFilledOffTouch.bit()
                }
                Role::Entry
            };
            if self.stopping {
                constraints |= Reason::RiskStop.bit()
            }
            if self.crosses(o.v, o.s, quote.px(o.s)) {
                constraints |= Reason::SelfCross.bit()
            }
            let old = o.price;
            let state = (net, self.budget);
            let policy = self.trace.as_ref().map(|t| t.policy()).unwrap_or_default();
            let o = &mut self.orders[index];
            if let Some(c) = &mut self.risk {
                let price = if fresh { quote.px(o.s) } else { o.price };
                if !c.review(o, price)? {
                    constraints |= Reason::RiskStop.bit();
                }
            }
            let reasons = match policy.review(LiveReview {
                side: o.s as i8,
                role,
                price: old,
                candidate: test,
                constraints,
                may_amend: fresh,
            }) {
                Outcome::Keep => {
                    if let Some(t) = &mut self.trace {
                        t.pass(index, test);
                    }
                    continue;
                }
                Outcome::Retain(at_rest) => {
                    if let Some(t) = &mut self.trace {
                        t.retain(index, o, &book, state, at_rest)?;
                    }
                    continue;
                }
                Outcome::Cancel(bits) => {
                    o.state = Pending::Cancel;
                    bits
                }
                Outcome::Amend => {
                    o.state = Pending::Amend;
                    o.price = quote.px(o.s);
                    Reason::TouchChanged.bit()
                }
            };
            let mut a = o.request(index + 1, &self.symbol)?;
            if let Some(t) = &mut self.trace {
                t.action(o, &book, (net, self.budget), reasons, Some(old), &mut a)?;
            }
            actions.push(a);
        }
        if net != 0 {
            let s = -net.signum();
            let reserved: i64 = self
                .orders
                .iter()
                .filter(|o| o.s == s)
                .map(Resting::left)
                .sum();
            let qty = net.abs() - reserved;
            ensure!(qty >= 0, "hedge reserved twice");
            if self.stopping && fresh && self.orders.iter().all(|o| o.left() == 0) {
                // Limit IOC intent only. No fallback to a live unrestricted market order.
                let n = u32::try_from(qty)?;
                let Some(v) = (0..3)
                    .filter(|&v| {
                        self.risk.as_mut().is_none_or(|c| {
                            c.test(Control::request(v, s, Purpose::Protect, book[v].px(-s), n))
                                .lots
                                > 0
                        })
                    })
                    .min_by(|&a, &b| {
                        (s as f64 * book[a].px(-s)).total_cmp(&(s as f64 * book[b].px(-s)))
                    })
                else {
                    return Ok(actions);
                };
                let price = book[v].px(-s);
                let allocation = self
                    .risk
                    .as_mut()
                    .map(|c| {
                        c.commit(Control::request(v, s, Purpose::Protect, price, n))
                            .context("protection changed")
                    })
                    .transpose()?;
                let qty = allocation
                    .as_ref()
                    .map_or(qty, |a| i64::from(a.original.lots));
                self.orders.push(Resting {
                    v,
                    s,
                    qty,
                    filled: 0,
                    price,
                    exchange_id: 0,
                    state: Pending::New,
                    purpose: Purpose::Protect,
                    allocation,
                });
                let mut a = json!({"action":"protect_ioc","venue":VENUES[v].trade_engine_exchange(),"id":self.orders.len(),"price":price,"signed_qty":qty*s});
                self.orders.last().context("missing IOC")?.describe(&mut a);
                if let Some(t) = &mut self.trace {
                    t.action(
                        self.orders.last().context("missing IOC")?,
                        &book,
                        (net, self.budget),
                        Reason::ProtectiveIoc.bit(),
                        None,
                        &mut a,
                    )?;
                }
                actions.push(a);
            } else if !self.stopping && qty > 0 {
                let n = u32::try_from(qty)?;
                let Some(v) = self.passive_route(&book, s, n) else {
                    self.check()?;
                    return Ok(actions);
                };
                let allocation = self
                    .risk
                    .as_mut()
                    .map(|c| {
                        c.commit(Control::request(v, s, Purpose::Hedge, book[v].px(s), n))
                            .context("hedge changed")
                    })
                    .transpose()?;
                let o = Resting {
                    v,
                    s,
                    qty: allocation
                        .as_ref()
                        .map_or(qty, |a| i64::from(a.original.lots)),
                    allocation,
                    filled: 0,
                    price: book[v].px(s),
                    exchange_id: 0,
                    state: Pending::New,
                    purpose: Purpose::Hedge,
                };
                let mut a = o.request(self.orders.len() + 1, &self.symbol)?;
                if let Some(t) = &mut self.trace {
                    t.action(
                        &o,
                        &book,
                        (net, self.budget),
                        Reason::PassiveHedge.bit(),
                        None,
                        &mut a,
                    )?;
                }
                actions.push(a);
                self.orders.push(o);
            }
        }
        self.check()?;
        Ok(actions)
    }
}

fn run(
    reader: impl BufRead,
    symbol: String,
    budget: u32,
    audit: Option<(PathBuf, super::audit::Identity)>,
    sizing: Option<PathBuf>,
) -> Result<Cycle> {
    ensure!(
        budget >= 2 && symbol.ends_with("USDT") && symbol.len() > 4,
        "expected USDT symbol and at least two common lots"
    );
    let risk = sizing
        .as_deref()
        .map(|p| Control::load(p, &symbol))
        .transpose()?;
    let positions = risk
        .as_ref()
        .and_then(|c| c.book.positions(0))
        .unwrap_or_default();
    let mut cycle = Cycle {
        risk,
        trace: audit
            .map(|(path, id)| Trace::new(path, id, symbol.clone()))
            .transpose()?,
        symbol,
        budget: i64::from(budget),
        orders: Vec::new(),
        positions,
        book: None,
        stopping: false,
    };
    for (n, line) in reader.lines().enumerate() {
        let line = line?;
        let event = if let Some(c) = &mut cycle.risk {
            let row: Timed =
                serde_json::from_str(&line).with_context(|| format!("timed event {}", n + 1))?;
            ensure!(
                c.book.advance(row.now_us),
                "clock rollback at event {}",
                n + 1
            );
            c.checks.clear();
            c.now = row.now_us;
            row.input
        } else {
            serde_json::from_str(&line).with_context(|| format!("event {}", n + 1))?
        };
        let actions = cycle
            .step(event)
            .with_context(|| format!("event {}", n + 1))?;
        let mut out =
            json!({"event":n+1,"actions":actions,"net":cycle.net(),"positions":cycle.positions});
        if let Some(c) = &cycle.risk {
            out["risk"] = json!({"checks":c.checks,"gross":c.book.gross(),"fill_seq":c.book.fill_seq(),
                "balances":c.book.balances(),"now_us":c.now});
        }
        println!("{out}");
    }
    ensure!(cycle.book.is_some(), "empty replay");
    if let Some(t) = cycle.trace.take() {
        t.finish()?
    }
    Ok(cycle)
}

pub fn replay(
    file: Option<PathBuf>,
    symbol: String,
    budget: u32,
    audit: Option<(PathBuf, super::audit::Identity)>,
    sizing: Option<PathBuf>,
) -> Result<()> {
    let cycle = match file {
        Some(path) => run(
            BufReader::new(File::open(path)?),
            symbol,
            budget,
            audit,
            sizing,
        )?,
        None => run(Cursor::new(DEMO), "XAUUSDT".to_owned(), 10, audit, None)?,
    };
    println!(
        "{}",
        json!({"offline":true,"symbol":cycle.symbol,"net":cycle.net(),"live_or_pending":cycle.orders.iter().filter(|o|o.left()>0).count()})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn cycle() -> Cycle {
        Cycle {
            trace: None,
            risk: None,
            symbol: "XAUUSDT".into(),
            budget: 11,
            orders: Vec::new(),
            positions: [0; 3],
            book: None,
            stopping: false,
        }
    }
    fn event(line: usize) -> Event {
        serde_json::from_str(DEMO.lines().nth(line - 1).unwrap()).unwrap()
    }
    fn done(id: usize, filled: u32) -> Event {
        Event::Report(Update {
            id,
            filled,
            state: State::Done,
            price: None,
            exchange_id: None,
        })
    }
    fn live(id: usize, price: f64) -> Event {
        Event::Report(Update {
            id,
            filled: 0,
            state: State::Live,
            price: Some(price),
            exchange_id: Some(1000 + id as i64),
        })
    }
    #[test]
    fn same_batch_nets_both_fills_in_one_hedge() {
        let mut c = cycle();
        let open = c.step(event(1)).unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(open[0]["signed_qty"], 5);
        assert_eq!(open[1]["signed_qty"], 5);
        for n in [2, 3] {
            assert!(c.step(event(n)).unwrap().is_empty());
        }
        let amend = c.step(event(4)).unwrap();
        assert_eq!(amend[0]["request"], "BitgetModifyUMOrder");
        assert_eq!(amend[1]["request"], "GateFuturesModifyOrder");
        assert!(c.step(event(5)).unwrap().is_empty());
        assert!(c.orders[0].state == Pending::Amend);
        assert!(c.step(event(4)).unwrap().is_empty());
        for n in [6, 7] {
            assert!(c.step(event(n)).unwrap().is_empty());
        }
        let hedge = c.step(event(8)).unwrap();
        assert_eq!(hedge.len(), 1);
        assert_eq!(hedge[0]["signed_qty"], -10);
        assert_eq!(hedge[0]["venue"], "binance");
        assert!(c.step(event(9)).unwrap().is_empty());
        assert_eq!(c.net(), 0);
        assert_eq!(c.positions, [5, 5, -10]);
    }
    #[test]
    fn fill_during_cancel_and_duplicate_only_add_uncovered_quantity() {
        let mut c = cycle();
        for n in [1, 2, 3] {
            c.step(event(n)).unwrap();
        }
        let first = c.step(done(1, 5)).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["signed_qty"], -5);
        assert!(c.orders[1].state == Pending::Live);
        let mut book = event(1);
        if let Event::Book { ref mut gate, .. } = book {
            gate.fair = gate.ask;
        }
        let pull = c.step(book).unwrap();
        assert_eq!(pull[0]["action"], "cancel");
        assert_eq!(pull[0]["venue"], "gate");
        assert!(c.step(done(1, 5)).unwrap().is_empty());
        let second = c.step(done(2, 2)).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0]["signed_qty"], -2);
        assert!(c.step(done(2, 3)).is_err());
        c.step(done(3, 5)).unwrap();
        c.step(done(4, 2)).unwrap();
        assert_eq!(c.net(), 0);
    }
    #[test]
    fn take_only_after_all_passive_terminations_and_a_fresh_quote() {
        let mut c = cycle();
        for n in [1, 2, 3] {
            c.step(event(n)).unwrap();
        }
        c.step(done(1, 5)).unwrap();
        c.step(live(3, 100.02)).unwrap();
        let stop = c.step(Event::Protect).unwrap();
        assert_eq!(stop.len(), 2);
        assert!(stop.iter().all(|a| a["action"] == "cancel"));
        assert!(c.step(event(1)).unwrap().is_empty());
        c.step(done(2, 1)).unwrap();
        assert!(c.step(done(3, 3)).unwrap().is_empty());
        let ioc = c.step(event(1)).unwrap();
        assert_eq!(ioc[0]["action"], "protect_ioc");
        assert_eq!(ioc[0]["signed_qty"], -3);
        assert!(c.step(event(1)).unwrap().is_empty());
        c.step(done(4, 3)).unwrap();
        assert_eq!(c.net(), 0);
    }
    #[test]
    fn independently_add_a_peer_and_route_the_hedge_by_fair() {
        let mut c = cycle();
        let mut only = event(1);
        if let Event::Book { ref mut gate, .. } = only {
            gate.fair = gate.ask;
        }
        let one = c.step(only).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0]["venue"], "bitget");
        let next = c.step(event(1)).unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0]["venue"], "gate");
        for n in [2, 3] {
            c.step(event(n)).unwrap();
        }
        let mut better = event(1);
        if let Event::Book { ref mut bitget, .. } = better {
            bitget.fair = 99.95;
        }
        let out = c.step(better).unwrap();
        assert_eq!(out[0]["action"], "cancel");
        c.step(done(1, 0)).unwrap();
        let hedge = c.step(done(2, 5)).unwrap();
        assert_eq!(hedge[0]["venue"], "bitget");
        assert_eq!(hedge[0]["purpose"], "hedge");
        assert_eq!(hedge[0]["signed_qty"], -5);
        assert!(c.step(done(3, 5)).unwrap().is_empty());
        assert_eq!(c.positions, [-5, 5, 0]);
    }
    #[test]
    fn no_anchor_initiated_order_and_no_duplicate_reservations() {
        let mut c = cycle();
        let bad = Resting {
            v: BN,
            s: 1,
            qty: 1,
            filled: 0,
            price: 100.,
            exchange_id: 0,
            state: Pending::New,
            purpose: Purpose::Entry,
            allocation: None,
        };
        assert!(bad.request(1, "XAUUSDT").is_err());
        c.orders.push(bad);
        assert!(c.check().is_err());
        c.orders[0].purpose = Purpose::Hedge;
        assert!(c.check().is_err());
        c.positions = [-1, 0, 0];
        c.check().unwrap();
        c.orders[0].state = Pending::Cancel;
        c.orders[0].qty = 2;
        assert!(c.check().is_err());
    }
    #[test]
    fn partial_fill_and_repriced_hedge_keep_the_same_reservation() {
        let mut c = cycle();
        for n in [1, 2, 3] {
            c.step(event(n)).unwrap();
        }
        let first = c.step(done(1, 5)).unwrap();
        assert_eq!(first[0]["venue"], "binance");
        c.step(live(3, 100.02)).unwrap();
        let mut book = event(1);
        if let Event::Book {
            ref mut binance, ..
        } = book
        {
            binance.ask = 100.03;
        }
        let amended = c.step(book).unwrap();
        assert_eq!(amended[0]["action"], "amend");
        assert_eq!(amended[0]["purpose"], "hedge");
        let more = c.step(done(2, 3)).unwrap();
        assert_eq!(more.len(), 1);
        assert_eq!(more[0]["signed_qty"], -3);
        assert!(c.step(done(3, 5)).unwrap().is_empty());
        assert!(c.step(done(4, 3)).unwrap().is_empty());
        assert_eq!(c.net(), 0);
    }
    #[test]
    fn avoid_normal_spread_and_mirror_the_short_side() {
        let mut c = cycle();
        let binance = Quote {
            sell_fair: None,
            source_us: None,
            bid_size: None,
            ask_size: None,
            bid: 100.,
            ask: 100.02,
            fair: 100.01,
        };
        let high = Quote {
            sell_fair: None,
            source_us: None,
            bid_size: None,
            ask_size: None,
            bid: 100.02,
            ask: 100.04,
            fair: 100.01,
        };
        let low = Quote {
            sell_fair: None,
            source_us: None,
            bid_size: None,
            ask_size: None,
            bid: 99.98,
            ask: 100.,
            fair: 100.01,
        };
        for (bitget, gate) in [
            (binance, binance),
            (
                Quote {
                    fair: low.ask,
                    ..low
                },
                binance,
            ),
        ] {
            assert!(c
                .step(Event::Book {
                    bitget,
                    gate,
                    binance
                })
                .unwrap()
                .is_empty());
        }
        let offers = c
            .step(Event::Book {
                bitget: high,
                gate: high,
                binance,
            })
            .unwrap();
        assert_eq!(offers[1]["signed_qty"], -5);
        let hedge = c.step(event(8)).unwrap();
        assert_eq!(hedge[0]["signed_qty"], 10);
        assert_eq!(hedge[0]["price"], 100.);
        let mut conflicting = cycle();
        assert_eq!(
            conflicting
                .step(Event::Book {
                    bitget: low,
                    gate: high,
                    binance
                })
                .unwrap()
                .len(),
            1
        );
    }
}
