//! Offline order lifecycle test for one instrument. The caller normalizes all
//! quantities to a common integer unit and supplies approved, on-tick prices.
use super::supervisor::VENUES;
use anyhow::{ensure, Context, Result};
use mkt_signal::pre_trade::order_manager::{
    BinanceAccountMode, Order, OrderType, PreTradeOrderRequestExt, Side,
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
const BUFFER_BP: f64 = 0.4;
const MAKER_BP: f64 = -0.5;

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Quote {
    bid: f64,
    ask: f64,
    fair: f64,
}
impl Quote {
    fn px(self, s: i64) -> f64 {
        if s > 0 {
            self.bid
        } else {
            self.ask
        }
    }
    fn edge(self, s: i64) -> f64 {
        s as f64 * 1e4 * (self.fair - self.px(s)) / self.fair - MAKER_BP
    }
    fn eligible(self, s: i64, anchor: Self) -> bool {
        let px = self.px(s);
        let hedge = anchor.px(-s);
        // Require the venue's fair to clear its opposite touch, not just its midpoint.
        s as f64 * (self.fair - self.px(-s)) > self.fair * 8. * f64::EPSILON
            && self.edge(s) > BUFFER_BP
            && s as f64 * 1e4 * (hedge - px) / px - MAKER_BP * (1. + hedge / px) > BUFFER_BP
    }
}

#[derive(Deserialize, PartialEq)]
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
    Report(Update),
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
#[derive(Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Entry,
    Hedge,
    Protect,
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
        let mut order = Order::new(
            VENUES[self.v],
            id as i64,
            OrderType::Limit,
            symbol.to_owned(),
            side,
            self.qty as f64,
            self.price,
            false,
            1.,
            Some(BinanceAccountMode::Standard),
            true,
        );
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
        Ok(
            json!({"action":action,"purpose":purpose,"id":id,"venue":VENUES[self.v].trade_engine_exchange(),"signed_qty":self.s*self.left(),
            "price":self.price,"request":format!("{:?}",request.req_type)}),
        )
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
        // In a conflict keep just the larger local edge. Same-direction quotes
        // retain their venue order, so neither has to wait for the other.
        if side.is_none() {
            side = candidates
                .iter()
                .max_by(|a, b| a.2.edge(a.1).total_cmp(&b.2.edge(b.1)))
                .map(|c| c.1);
        }
        for (v, s, q) in candidates {
            if side != Some(s) {
                continue;
            }
            let o = Resting {
                v,
                s,
                qty: self.budget / 2,
                filled: 0,
                price: q.px(s),
                exchange_id: 0,
                state: Pending::New,
                purpose: Purpose::Entry,
            };
            actions.push(o.request(self.orders.len() + 1, &self.symbol)?);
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
    fn passive_route(&self, book: &[Quote; 3], s: i64) -> Option<usize> {
        let mut best = None;
        let mut edge = BUFFER_BP;
        for v in [BN, 0, 1] {
            let q = book[v];
            if self.crosses(v, s, q.px(s)) {
                continue;
            }
            if q.edge(s) > edge {
                best = Some(v);
                edge = q.edge(s);
            }
        }
        best
    }
    fn apply(&mut self, update: Update) -> Result<()> {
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
        if o.state == Pending::Done {
            ensure!(
                filled == o.filled,
                "fill changed after final reconciliation"
            );
            return Ok(());
        }
        self.positions[o.v] += o.s * (filled - o.filled);
        o.filled = filled;
        if o.qty == filled || state == State::Done {
            o.state = Pending::Done;
        } else if state == State::Live || state == State::Reconciled {
            let exchange_id = exchange_id.context("live report needs exchange_id")?;
            ensure!(
                exchange_id > 0 && (o.exchange_id == 0 || o.exchange_id == exchange_id),
                "mismatched exchange id"
            );
            o.exchange_id = exchange_id;
            let actual = price.context("live report needs price")?;
            ensure!(actual > 0. && actual.is_finite(), "invalid order price");
            if state == State::Reconciled || (o.state != Pending::Cancel && actual == o.price) {
                o.price = actual;
                o.state = Pending::Live;
            }
        }
        Ok(())
    }
    fn step(&mut self, event: Event) -> Result<Vec<Value>> {
        let mut actions = Vec::new();
        let fresh = matches!(event, Event::Book { .. });
        match event {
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
            Event::Protect => self.stopping = true,
            Event::Report(update) => self.apply(update)?,
            Event::Batch { reports } => {
                ensure!(!reports.is_empty(), "empty report batch");
                for report in reports {
                    self.apply(report)?;
                }
            }
        }
        self.check()?;
        let Some(book) = self.book else {
            return Ok(actions);
        };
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
            let keep = if o.purpose == Purpose::Hedge {
                net * o.s < 0 && quote.edge(o.s) > BUFFER_BP
            } else {
                let can_retain = !entry_filled || (o.filled == 0 && o.price == quote.px(o.s));
                can_retain && quote.eligible(o.s, book[BN])
            };
            let cancel = self.stopping || !keep || self.crosses(o.v, o.s, quote.px(o.s));
            let o = &mut self.orders[index];
            if cancel {
                o.state = Pending::Cancel;
            } else if fresh && o.price != quote.px(o.s) {
                o.state = Pending::Amend;
                o.price = quote.px(o.s);
            } else {
                continue;
            }
            actions.push(o.request(index + 1, &self.symbol)?);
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
                let v = (0..3)
                    .min_by(|&a, &b| {
                        (s as f64 * book[a].px(-s)).total_cmp(&(s as f64 * book[b].px(-s)))
                    })
                    .unwrap();
                let price = book[v].px(-s);
                self.orders.push(Resting {
                    v,
                    s,
                    qty,
                    filled: 0,
                    price,
                    exchange_id: 0,
                    state: Pending::New,
                    purpose: Purpose::Protect,
                });
                actions.push(json!({"action":"protect_ioc","venue":VENUES[v].trade_engine_exchange(),"id":self.orders.len(),"price":price,"signed_qty":qty*s}));
            } else if !self.stopping && qty > 0 {
                let Some(v) = self.passive_route(&book, s) else {
                    self.check()?;
                    return Ok(actions);
                };
                let o = Resting {
                    v,
                    s,
                    qty,
                    filled: 0,
                    price: book[v].px(s),
                    exchange_id: 0,
                    state: Pending::New,
                    purpose: Purpose::Hedge,
                };
                actions.push(o.request(self.orders.len() + 1, &self.symbol)?);
                self.orders.push(o);
            }
        }
        self.check()?;
        Ok(actions)
    }
}

fn run(reader: impl BufRead, symbol: String, budget: u32) -> Result<Cycle> {
    ensure!(
        budget >= 2 && symbol.ends_with("USDT") && symbol.len() > 4,
        "expected USDT symbol and at least two common lots"
    );
    let mut cycle = Cycle {
        symbol,
        budget: i64::from(budget),
        orders: Vec::new(),
        positions: [0; 3],
        book: None,
        stopping: false,
    };
    for (n, line) in reader.lines().enumerate() {
        let event = serde_json::from_str(&line?).with_context(|| format!("event {}", n + 1))?;
        let actions = cycle
            .step(event)
            .with_context(|| format!("event {}", n + 1))?;
        println!(
            "{}",
            json!({"event":n+1,"actions":actions,"net":cycle.net(),"positions":cycle.positions})
        );
    }
    ensure!(cycle.book.is_some(), "empty replay");
    Ok(cycle)
}

pub fn replay(file: Option<PathBuf>, symbol: String, budget: u32) -> Result<()> {
    let cycle = match file {
        Some(path) => run(BufReader::new(File::open(path)?), symbol, budget)?,
        None => run(Cursor::new(DEMO), "XAUUSDT".to_owned(), 10)?,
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
            bid: 100.,
            ask: 100.02,
            fair: 100.01,
        };
        let high = Quote {
            bid: 100.02,
            ask: 100.04,
            fair: 100.01,
        };
        let low = Quote {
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
