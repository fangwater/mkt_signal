//! Public funding only. Keep source clocks separate from the account and BBO clocks.
use super::FairPortfolio;
use anyhow::Result;
use fair_cross::sizing::{Funding, Plan};
use mkt_signal::tf_mkt::{
    funding::{routes, FundingMsg, Routes, LIVE},
    symbols::SymbolTable,
};
use serde::Serialize;

#[derive(Clone, Copy, Serialize)]
pub(super) struct Point {
    source_us: i64,
    next_us: i64,
    rate_bp: f64,
    // 0 = startup plan, 1 = derivatives, 2 = public Gate contract snapshot.
    source: u8,
}
pub(super) type Snapshot = [Option<Point>; 3];

pub(super) struct Inputs {
    names: Routes,
    points: Vec<Snapshot>,
    live: Vec<[bool; 3]>,
    accepted: [u64; 3],
    changed: [u64; 3],
    rollover: [u64; 3],
    invalid: u64,
    ignored: u64,
}

impl Inputs {
    pub fn new(table: &SymbolTable, plan: &Plan) -> Result<Self> {
        let points = plan
            .assets
            .iter()
            .map(|a| {
                a.contracts.map(|c| {
                    c.funding.filter(|_| c.enabled).map(|f| Point {
                        source_us: 0,
                        next_us: f.next_us,
                        rate_bp: f.rate_bp,
                        source: 0,
                    })
                })
            })
            .collect();
        Ok(Self {
            names: routes(table)?,
            points,
            live: vec![[false; 3]; plan.assets.len()],
            accepted: [0; 3],
            changed: [0; 3],
            rollover: [0; 3],
            invalid: 0,
            ignored: 0,
        })
    }
    #[inline]
    pub fn snapshot(&self, i: usize) -> Snapshot {
        self.points[i]
    }
    #[inline]
    pub fn accept(
        &mut self,
        m: &FundingMsg,
        t: i64,
        indexes: &[Option<usize>],
        risk: &FairPortfolio,
    ) {
        if !m.valid(t) || !m.matches(&self.names) {
            self.invalid += 1;
            return;
        }
        let v = m.venue as usize;
        // The public table also includes peers that do not trade in this session.
        let Some(i) = indexes.get(m.asset as usize).copied().flatten() else {
            self.ignored += 1;
            return;
        };
        let Some(old) = self.points[i][v] else {
            self.ignored += 1;
            return;
        };
        let rate = Funding {
            rate_bp: m.rate_bp,
            next_us: m.next_us,
        };
        let Some(changed) = risk.update_funding(i, v, t, m.source_us, rate) else {
            self.invalid += 1;
            return;
        };
        self.points[i][v] = Some(Point {
            source_us: m.source_us,
            source: m.source,
            rate_bp: m.rate_bp,
            next_us: m.next_us,
        });
        self.live[i][v] |= m.source == LIVE;
        self.accepted[v] += 1;
        self.changed[v] += u64::from(changed);
        self.rollover[v] += u64::from(old.next_us <= t && m.next_us > t);
    }
    pub fn report(&self, t: i64) -> serde_json::Value {
        let counts = |test: fn(Point, i64) -> bool| -> [usize; 3] {
            std::array::from_fn(|v| {
                self.points
                    .iter()
                    .filter(|r| r[v].is_some_and(|p| test(p, t)))
                    .count()
            })
        };
        let live: [usize; 3] = std::array::from_fn(|v| self.live.iter().filter(|r| r[v]).count());
        serde_json::json!({
            "venues":["bitget","gate","binance_rx"],"enabled":counts(|_,_|true),
            "from_ipc":counts(|p,_|p.source!=0),"seen_live":live,
            "expired":counts(|p,t|p.next_us<=t),"accepted":self.accepted,"changed":self.changed,
            "rolled":self.rollover, "invalid_or_old":self.invalid,"out_of_plan":self.ignored
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_signal::tf_mkt::funding::{native, VERSION};
    #[test]
    fn feed_asset_number_is_not_the_order_plan_index() {
        let mut plan: Plan =
            serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json"))
                .unwrap();
        let start = plan.assets[0].valid_from_us;
        let next = start + 1_000_000;
        plan.assets[0].contracts[1].funding = Some(Funding {
            next_us: start,
            rate_bp: 0.,
        });
        let table: SymbolTable = serde_json::from_str(
            r#"{"generated_ms":1,"assets":[
            {"asset":"AAA","bn":"AAAUSDT"},
            {"asset":"XAU","bn":"XAUUSDT","gate":"XAU_USDT","gate_size":1}
        ]}"#,
        )
        .unwrap();
        let mut f = Inputs::new(&table, &plan).unwrap();
        let x = FairPortfolio::new(plan, 21, 1, 100_000).unwrap();
        let mut event = FundingMsg {
            version: VERSION,
            source: LIVE,
            asset: 1,
            venue: 1,
            reserved: 0,
            symbol: native("XAG_USDT").unwrap(),
            source_us: start + 1,
            next_us: next,
            rate_bp: -2.,
        };
        let ids = [None, Some(0)];
        f.accept(&event, start + 2, &ids, &x);
        assert_eq!(f.invalid, 1);
        event.symbol = native("XAU_USDT").unwrap();
        f.accept(&event, start + 2, &ids, &x);
        f.accept(&event, start + 3, &ids, &x);
        assert_eq!(f.invalid, 2);
        assert_eq!(f.accepted, [0, 1, 0]);
        assert_eq!(f.rollover, [0, 1, 0]);
        assert_eq!(f.snapshot(0)[1].unwrap().rate_bp, -2.);
        assert_eq!(f.report(start + 4)["seen_live"][1], 1);
        event.asset = 0;
        event.venue = 2;
        event.symbol = native("AAAUSDT").unwrap();
        f.accept(&event, start + 3, &ids, &x);
        assert_eq!(f.ignored, 1);
    }
}
