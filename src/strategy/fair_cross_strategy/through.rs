//! Price Through 只处理按资产和场所核过序的公开流。生命周期、成交量和 PnL 均以私报为准。
use super::*;
use fair_cross::sizing::PreHedgeBlock;
use fair_cross::{order_value::Through, MAX_AGE};

#[derive(Default)]
pub(super) struct Passage {
    watermark: i64,
    gap: bool,
    crossed: Option<(i64, f64)>,
    print_us: Option<i64>,
    decided: bool,
    pub(super) used: bool,
}
impl Passage {
    pub(super) fn accepted(now: i64) -> Self {
        Self {
            watermark: now,
            ..Self::default()
        }
    }
    pub(super) fn gap(&mut self) {
        self.gap = true;
        self.print_us = None;
        if self.crossed() {
            self.decided = true;
        }
    }
    pub(super) fn crossed(&self) -> bool {
        self.crossed.is_some()
    }
}
impl FairCrossStrategy {
    /// 时间水位从私报确认的订单版本起算，不以历史 BBO 或本地报单时刻回填。
    pub fn observe_bbo(&mut self, now: i64, v: usize, b: Top) -> Option<Through> {
        if v >= BINANCE || !b.valid() || !b.fresh(now, MAX_AGE) {
            return None;
        }
        self.observe_level(now, v, b);
        let w = self.slots[v].as_mut()?;
        if !Self::can_observe(w) || b.source_us <= w.passage.watermark || w.passage.crossed() {
            return None;
        }
        let touch = if w.side == 1 { b.bid } else { b.ask };
        let d = f64::from(w.side) * (touch - w.link.price());
        w.passage.watermark = b.source_us;
        if d >= 0. {
            w.passage.print_us = None;
            if d == 0. {
                w.passage.gap = false;
            }
            return None;
        }
        if w.passage.gap {
            return None;
        }
        w.passage.crossed = Some((b.source_us, touch));
        self.through_decision(now, v, true)
    }
    fn can_observe(w: &Working) -> bool {
        matches!(w.stage, Stage::Live | Stage::Cancelling)
            && w.exchange_id.is_some()
            && !w.is_ioc
            && w.role == Role::Entry
            && w.pair.action == PairAction::Build
            && w.filled < w.lots
    }
    /// 撤单在途时，只有先于发撤毫秒的反向穿价成交才可消除撤单歧义。支持逐笔先到和盘口先到。
    pub fn observe_print(
        &mut self,
        now: i64,
        v: usize,
        t: i64,
        side: i8,
        px: f64,
        qty: f64,
    ) -> Option<Through> {
        if v >= BINANCE
            || t <= 0
            || t > now
            || now - t > MAX_AGE
            || !matches!(side, 1 | -1)
            || !(px.is_finite() && px > 0. && qty.is_finite() && qty > 0.)
        {
            return None;
        }
        let w = self.slots[v].as_mut()?;
        if Self::can_observe(w)
            && !w.passage.gap
            && !w.passage.decided
            && t > w.started_us
            && w.side == -side
            && f64::from(w.side) * (px - w.link.price()) < 0.
        {
            self.entry_buffers[v].trade(now, t, side, px, qty);
            if w.passage.crossed.is_none() && t < w.passage.watermark {
                return None;
            }
            w.passage.print_us = Some(t);
            w.fifo = None;
            if w.passage.crossed() {
                return self.through_decision(now, v, false);
            }
        } else {
            self.observe_trade(now, v, t, side, px, qty);
        }
        None
    }
    fn through_decision(&mut self, now: i64, v: usize, first: bool) -> Option<Through> {
        let w = self.slots[v].as_mut()?;
        let (source_us, touch) = w.passage.crossed?;
        let cancel_us = (w.stage == Stage::Cancelling).then_some(w.sent_us);
        let mut e = Through {
            venue: v,
            parent: w.link.effective().decision,
            version: w.link.version().number,
            order_price: w.link.price(),
            touch,
            source_us,
            visible_us: now,
            print_us: w.passage.print_us,
            cancel_us,
            remaining: w.lots - w.filled,
            outcome: "observed",
        };
        let shared = self.portfolio.clone();
        let mut x = shared.0.borrow_mut();
        if !x.advance(now) || !x.decisions() {
            return None;
        }
        if first {
            let st = &mut x.models.as_mut()?.actions;
            st.price_through[v] += 1;
            st.through_cancelling[v] += u64::from(cancel_us.is_some());
        }
        if cancel_us.is_some_and(|sent| {
            !e.print_us
                .is_some_and(|p| p <= source_us && p / 1000 < sent / 1000 && now - p <= MAX_AGE)
        }) {
            e.outcome = "cancel_uncertain";
            return first.then_some(e);
        }
        w.passage.decided = true;
        let h = -w.side;
        let active = w.filled == 0 && !w.rate_deferred && !w.passage.used;
        e.outcome = if !active
            || self.slots.iter().flatten().count() != 1
            || x.book.positions(self.asset) != Some([0; 3])
        {
            "existing_exposure"
        } else if x.locked()
            || x.risk.locks.blocked()
            || x.book.hedge_risk_breached()
            || x.trial.is_some_and(|b| b.until_us <= now + 100_000)
            || now - source_us > MAX_AGE
        {
            "risk_lock"
        } else {
            self.through_maker(&mut x, h, e)
        };
        Some(e)
    }
    fn through_maker(&mut self, x: &mut Shared, h: i8, mut e: Through) -> &'static str {
        let Some(bn) = self.quotes[BINANCE].filter(|b| b.top.fresh(x.now, MAX_AGE)) else {
            return "no_rx";
        };
        let Some(size) = x.book.rx_prehedge(self.asset, e.remaining, h) else {
            return "no_rx";
        };
        let lots = match size {
            // 越价保护沿用原先整份审批，不能从 FIFO 的缩量校准获得额外发单权限。
            Ok(n) if n.clipped() => return "budget",
            Ok(n) => n.lots(),
            Err(PreHedgeBlock::Depth | PreHedgeBlock::OrderCap) => return "budget",
            Err(PreHedgeBlock::BelowStep) => return "below_step",
            Err(PreHedgeBlock::BelowMinimum) => return "below_minimum",
            Err(PreHedgeBlock::OrphanGrid) => return "orphan_grid",
        };
        let (price, _) = bn.level(h);
        let target = bn.test(h, bn, x, self.asset, BINANCE);
        if target.failed & (Role::Hedge.price_checks() | Reason::PriceUnavailable.bit()) != 0 {
            return "rx_edge";
        }
        let r = Request {
            asset: self.asset,
            venue: BINANCE,
            side: h,
            purpose: Purpose::PreHedge,
            price,
            lots,
        };
        if x.book.preview(r).lots != lots {
            return "budget";
        }
        if !x.apply_actions() {
            return "observe_only";
        }
        if !x.permitted(
            self.asset,
            BINANCE,
            Action::Place,
            Role::Entry,
            None,
            Reason::PriceThrough.bit(),
        ) {
            return "rate";
        }
        e.outcome = "maker";
        let signals = DecisionEvidence {
            factors: self.factors,
            through: Some(e),
            parent_decision: Some(e.parent),
            ..Default::default()
        };
        self.place(x, r, Some(target), None, None, Some(signals));
        if self.slots[BINANCE].is_none() {
            return "not_approved";
        }
        self.slots[e.venue].as_mut().unwrap().passage.used = true;
        x.models.as_mut().unwrap().actions.through_sent[e.venue] += 1;
        "maker"
    }
}
