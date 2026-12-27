//! 离线适配层。所有额度计算与预留都委托给 fair_cross::sizing。
use super::{Event, Pending, Quote, Resting, BN};
use anyhow::{ensure, Context, Result};
use fair_cross::{
    sizing::{Decision, Plan, Portfolio, Purpose, Request, Ticket, ATOMS},
    Top,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs::File, path::Path};
use trade_engine::trade_request::{
    BinanceNewOrderParams, BitgetNewOrderParams, GateNewOrderParams, TradeRequestMsg,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Timed {
    pub now_us: i64,
    pub input: Event,
}

pub(super) struct Control {
    pub book: Portfolio,
    pub checks: Vec<Value>,
    pub now: i64,
}
pub(super) struct Allocation {
    pub ticket: Ticket,
    pub original: Decision,
    pub check: Decision,
}

impl Quote {
    pub(super) fn top(self) -> Option<Top> {
        Some(Top {
            source_us: self.source_us?,
            bid: self.bid,
            ask: self.ask,
            bid_size: self.bid_size?,
            ask_size: self.ask_size?,
        })
    }
}

impl Control {
    pub fn load(path: &Path, symbol: &str) -> Result<Self> {
        let plan: Plan = serde_json::from_reader(File::open(path).context("read sizing plan")?)?;
        ensure!(
            plan.assets.len() == 1 && plan.assets[0].symbol == symbol,
            "paper replay needs one matching contract"
        );
        Ok(Self {
            book: Portfolio::new(plan)?,
            now: 0,
            checks: Vec::new(),
        })
    }
    pub fn request(v: usize, s: i64, purpose: Purpose, price: f64, lots: u32) -> Request {
        Request {
            venue: v,
            side: s as i8,
            purpose,
            price,
            lots,
            asset: 0,
        }
    }
    pub fn test(&mut self, r: Request) -> Decision {
        let d = self.book.preview(r);
        self.note("preview", r, d);
        d
    }
    pub fn commit(&mut self, r: Request) -> Option<Allocation> {
        let (d, ticket) = self.book.reserve(r);
        self.note("reserve", r, d);
        ticket.map(|ticket| Allocation {
            ticket,
            original: d,
            check: d,
        })
    }
    fn note(&mut self, stage: &str, r: Request, d: Decision) {
        self.checks
            .push(json!({"stage":stage,"venue":r.venue,"side":r.side,
            "purpose":r.purpose,"price":r.price,"sizing":d}));
    }
    pub fn review(&mut self, o: &mut Resting, px: f64) -> Result<bool> {
        let n = u32::try_from(o.left())?;
        let a = o.allocation.as_mut().context("missing risk reservation")?;
        let mut d = self.book.review(&a.ticket, o.price);
        if d.lots == n && px != o.price {
            d = self.book.review(&a.ticket, px);
        }
        a.check = d;
        self.note("review", Self::request(o.v, o.s, o.purpose, px, n), d);
        Ok(d.lots == n)
    }
}
impl Resting {
    pub(super) fn describe(&self, out: &mut Value) {
        if let Some(a) = &self.allocation {
            out["sizing"] = json!(a.check);
            out["native_quantity"] = json!(a.original.native_atoms as f64 / ATOMS as f64);
            out["reduce_only"] = json!(a.original.reduce_only);
        }
    }
    pub(super) fn check_wire(&self, msg: &TradeRequestMsg) -> Result<()> {
        let Some(a) = &self.allocation else {
            return Ok(());
        };
        if self.state != Pending::New {
            return Ok(());
        }
        let bytes = msg.params_bytes();
        let decoded = match self.v {
            0 => BitgetNewOrderParams::from_bytes(&bytes).map(|x| (x.quantity_qv, x.reduce_only)),
            1 => GateNewOrderParams::from_bytes(&bytes).map(|x| (x.quantity_qv, x.reduce_only)),
            BN => BinanceNewOrderParams::from_bytes(&bytes).map(|x| (x.quantity_qv, x.reduce_only)),
            _ => None,
        }
        .context("decode sized order")?;
        ensure!(
            (decoded.0.get_val() * ATOMS as f64).round() as i64 == a.original.native_atoms
                && decoded.1 == a.original.reduce_only,
            "native quantity / reduce-only encoding mismatch"
        );
        Ok(())
    }
}
