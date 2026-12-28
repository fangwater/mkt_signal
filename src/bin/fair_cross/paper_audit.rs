//! 仅用于单周期演练。没有定价输入的旧样例如实记录外部 fair，不反推因子。
use super::paper_account::{Frame, Meta, Tape};
use super::{Pending, Purpose, Quote, Resting, State, Update, BN};
use crate::audit::{self, Journal, Paper, Snapshot};
use anyhow::{ensure, Context, Result};
use fair_cross::{
    decision::{Action, Evidence, Key, Role, Test, Version, REASONS},
    lifecycle::{Ack, OrderLink},
};
use serde_json::Value;
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
};

struct History {
    link: OrderLink,
    last_pass: Option<Test>,
    pass_seq: Option<u64>,
    retaining: bool,
}
pub(super) struct Trace {
    journal: Journal,
    path: PathBuf,
    symbol: String,
    accounts: Tape,
    orders: Vec<History>,
    reports: BufWriter<File>,
    event: u64,
    quote_seq: u64,
    origins: BufWriter<File>,
    priced: bool,
    last_source: Option<(u64, u64, i64)>,
}
impl Trace {
    pub fn new(path: PathBuf, id: audit::Identity, symbol: String) -> Result<Self> {
        let journal = Journal::start(path.clone(), id, vec![symbol.clone()], "paper")?;
        let reports = BufWriter::new(File::create(path.join("reports.jsonl"))?);
        let origins = BufWriter::new(File::create(path.join("origins.jsonl"))?);
        Ok(Self {
            journal,
            path,
            symbol,
            accounts: Tape::default(),
            orders: Vec::new(),
            reports,
            event: 0,
            quote_seq: 0,
            origins,
            priced: false,
            last_source: None,
        })
    }
    pub fn advance(&mut self, fresh: bool) {
        self.event += 1;
        if fresh {
            self.quote_seq = self.event;
            self.priced = false;
        }
    }
    // 只接受同一运行和盘前版本的原始定价行。与纸面回报分开按事件号关联。
    pub fn priced(&mut self, row: &Value, symbol: &str) -> Result<[Quote; 3]> {
        let origin = &row["origin"];
        let run = origin["run"]
            .as_u64()
            .context("pricing row missing audit origin")?;
        let seq = row["seq"].as_u64().context("missing source sequence")?;
        let name: [u8; 16] = serde_json::from_value(origin["symbol"].clone())?;
        let _: [f64; 14] = serde_json::from_value(origin["terms_bp"].clone())?;
        let _: [f64; 14] = serde_json::from_value(origin["coefficients"].clone())?;
        let p = &row["price"];
        let now = p["decision_us"].as_i64().context("missing pricing time")?;
        ensure!(
            run != 0
                && run != self.journal.id.run
                && origin["revision"] == self.journal.id.revision
                && name == mkt_signal::tf_mkt::msg::symbol_bytes(symbol)
                && symbol.len() <= 16
                && now > 0
                && self
                    .last_source
                    .is_none_or(|(r, s, t)| run == r && seq > s && now >= t),
            "wrong symbol, release or clock"
        );
        let quote = |q: &Value, base: &Value, adjust: &Value| -> Result<Quote> {
            let top: fair_cross::Top = serde_json::from_value(q.clone())?;
            ensure!(
                top.valid() && top.fresh(now, fair_cross::MAX_AGE),
                "stale book"
            );
            let base = base.as_f64().context("missing price")?;
            let [fair, sell] = if adjust.is_null() {
                [base, base]
            } else {
                [
                    adjust[0]["fair"].as_f64().context("missing buy fair")?,
                    adjust[1]["fair"].as_f64().context("missing sell fair")?,
                ]
            };
            ensure!(fair > 0. && sell > 0., "invalid fair");
            Ok(Quote {
                source_us: Some(top.source_us),
                bid_size: Some(top.bid_size),
                ask_size: Some(top.ask_size),
                bid: top.bid,
                ask: top.ask,
                fair,
                sell_fair: Some(sell),
            })
        };
        let leg = |l: &Value| quote(&l["quote"], &l["fair_price"], &l["decision_fair"]);
        let book = [
            leg(&p["bitget"])?,
            leg(&p["gate"])?,
            quote(&p["bn"], &p["fair_price_100ms"]["fair"], &Value::Null)?,
        ];
        serde_json::to_writer(
            &mut self.origins,
            &serde_json::json!({"event":self.event,"row":row}),
        )?;
        writeln!(self.origins)?;
        self.priced = true;
        self.last_source = Some((run, seq, now));
        Ok(book)
    }
    pub fn policy(&self) -> fair_cross::decision::Policy {
        self.journal.id.policy
    }
    pub fn retain(
        &mut self,
        index: usize,
        o: &Resting,
        book: &[Quote; 3],
        state: (i64, i64),
        at_rest: Test,
    ) -> Result<()> {
        // 只在进入保留状态时写决策。继续复核原挂价，无需发单、预留或重置版本。
        if !self.orders[index].retaining {
            self.record(
                (index + 1) as u64,
                o,
                book,
                state,
                fair_cross::decision::Reason::HedgeEdge.bit(),
                Some(o.price),
            )?;
        }
        self.pass(index, at_rest);
        self.orders[index].retaining = true;
        Ok(())
    }
    pub fn pass(&mut self, index: usize, t: Test) {
        self.orders[index].retaining = false;
        self.orders[index].last_pass = Some(t);
        self.orders[index].pass_seq = Some(self.quote_seq);
    }
    pub fn account(
        &mut self,
        frame: Frame,
        orders: &[Resting],
        spec: Option<&fair_cross::sizing::Instrument>,
    ) -> Result<Option<(Update, Meta)>> {
        let update = self.accounts.ingest(frame, orders, &self.symbol)?;
        if let Some(spec) = spec {
            self.accounts.verify_lots(spec)?;
        }
        if let Some((r, _)) = &update {
            let current = self.orders[r.id - 1].link.price();
            ensure!(
                r.price == Some(current) || r.price == Some(orders[r.id - 1].price),
                "unknown order price"
            );
        }
        Ok(update)
    }
    pub fn report(
        &mut self,
        r: &Update,
        order: &Resting,
        delta: i64,
        was: Pending,
        meta: Option<Meta>,
    ) -> Result<()> {
        let h = &mut self.orders[r.id - 1];
        // 改单确认同帧有增量时，缺成交回报不能猜成交属于新价还是旧价。
        let ack = match order.state {
            Pending::Done => Ack::Done,
            Pending::Live => Ack::Live(order.price),
            _ => Ack::Pending,
        };
        let receipt = h.link.report(ack, delta > 0)?;
        if was == Pending::Amend && order.state == Pending::Live {
            h.last_pass = None;
            h.pass_seq = None;
        }
        if let Some(m) = meta.filter(|_| delta > 0) {
            self.accounts.delta(
                self.event,
                r.id,
                delta,
                order.qty,
                m,
                (receipt.price_key, h.link.price()),
            );
        }
        let v = receipt.effective;
        let status = match r.state {
            State::Accepted => "accepted",
            State::Done => "done",
            State::Live => "live",
            State::Reconciled => "reconciled",
        };
        let row = serde_json::json!({"event":self.event,"order":r.id,"state":status,"terminal":order.state==Pending::Done,
            "account":meta,"reported_price":r.price,"effective_price":h.link.price(),"version_before":receipt.before.number,"version":v.number,"version_by":v.since,
            "from_key":receipt.price_key.map(audit::token),"exchange_id":r.exchange_id.unwrap_or(order.exchange_id),
            "cum_qty":r.filled,"delta_qty":delta,"cancel_pending":receipt.cancel.map(|k|k.decision),
            "ambiguous_version":receipt.price_key.is_none()});
        serde_json::to_writer(&mut self.reports, &row)?;
        writeln!(self.reports)?;
        Ok(())
    }
    pub fn action(
        &mut self,
        o: &Resting,
        book: &[Quote; 3],
        state: (i64, i64),
        reasons: u32,
        old: Option<f64>,
        out: &mut Value,
    ) -> Result<()> {
        let id = out["id"].as_u64().context("missing order ID")?;
        let key = self.record(id, o, book, state, reasons, old)?;
        out["from_key"] = Value::String(audit::token(key));
        out["reason"] = serde_json::to_value(key.primary)?;
        Ok(())
    }
    fn record(
        &mut self,
        id: u64,
        o: &Resting,
        book: &[Quote; 3],
        state: (i64, i64),
        reasons: u32,
        old: Option<f64>,
    ) -> Result<Key> {
        let action = match o.state {
            Pending::New => Action::Place,
            Pending::Live => Action::Retain,
            Pending::Cancel => Action::Cancel,
            Pending::Amend => Action::Amend,
            _ => anyhow::bail!("unexpected audit action"),
        };
        let role = match o.purpose {
            Purpose::Entry | Purpose::Sweep => Role::Entry,
            Purpose::Hedge | Purpose::PreHedge => Role::Hedge,
            Purpose::Protect | Purpose::PairExit => Role::Protect,
        };
        let j = &mut self.journal;
        j.seq += 1;
        let v = if action == Action::Place {
            ensure!(id == self.orders.len() as u64 + 1, "paper order sequence");
            Version::first(id, j.seq)
        } else {
            self.orders[id as usize - 1].link.version()
        };
        let key = Key {
            action,
            venue: o.v as u8,
            side: o.s as i8,
            role,
            run: j.id.run,
            decision: j.seq,
            order: id,
            opened_by: v.opened_by,
            time_us: 0,
            version: v.number,
            asset: 0,
            primary: *REASONS
                .get(reasons.trailing_zeros() as usize)
                .context("missing action reason")?,
            source: 2,
            reasons,
            revision: j.id.revision,
        };
        if action == Action::Place {
            self.orders.push(History {
                link: OrderLink::open(key, o.price)?,
                last_pass: None,
                pass_seq: None,
                retaining: false,
            });
        } else {
            self.orders[id as usize - 1]
                .link
                .command(key, (action == Action::Amend).then_some(o.price))?;
        }
        let h = &mut self.orders[id as usize - 1];
        h.retaining = false;
        let test = (role != Role::Protect).then(|| book[o.v].test(o.s, book[BN]));
        let evidence = Evidence {
            key,
            version_by: v.since,
            quote_seq: self.quote_seq,
            old_price: old,
            proposed_price: matches!(action, Action::Place | Action::Amend).then_some(o.price),
            test,
            queue_before: None,
            previous_pass: h.last_pass,
            previous_pass_seq: h.pass_seq,
        };
        if action == Action::Place {
            h.last_pass = test;
            h.pass_seq = test.map(|_| self.quote_seq);
        }
        let paper = Paper {
            event: self.event,
            priced: self.priced,
            remaining: o.left(),
            net: state.0,
            budget: state.1,
            sizing: o.allocation.as_ref().map(|a| a.check),
            books: book.map(|q| [q.bid, q.ask, q.fair_for(o.s)]),
        };
        j.publish(Snapshot {
            evidence,
            model: None,
            paper: Some(paper),
        })?;
        Ok(key)
    }
    pub fn finish(mut self) -> Result<()> {
        self.accounts.finish(&self.path, &self.symbol)?;
        self.origins.flush()?;
        self.origins.get_ref().sync_data()?;
        self.reports.flush()?;
        self.reports.get_ref().sync_data()?;
        self.journal.finish()
    }
}
