//! 仅使用已经送达的行情。非成交预测、撤改请求和 ACK 永远不能写仓位。
use super::*;
use fair_cross::order_value::{Candidate, Profile, Sweep, Value};
use fair_cross::queue::Checkpoint;
use fair_cross::sizing::{Limit, PreHedgeBlock, PreHedgeSize};
use fair_cross::MAX_AGE;

/// 独立父单样本。检查序号在组合内单调增加，不占用下单序号。
#[derive(Clone, Copy, Debug, Serialize)]
pub struct FillCheck {
    pub seq: u64,
    pub asset: usize,
    pub venue: usize,
    pub order: i64,
    pub version: u32,
    pub side: i8,
    pub visible_us: i64,
    pub entry_us: i64,
    pub anchor_us: i64,
    pub initial_ahead: f64,
    pub ack_us: i64,
    pub trade_us: i64,
    pub level_us: i64,
    pub parent: f64,
    pub ahead: f64,
    pub traded: f64,
    pub past_front: f64,
    pub checkpoint: Checkpoint,
}

/// 预挂动作的复核记录。父单样本另由 FillCheck 记录。
#[derive(Clone, Copy, Debug, Serialize)]
pub struct QueueCheck {
    pub order: i64,
    pub version: u32,
    pub side: i8,
    pub venue: usize,
    pub visible_us: i64,
    pub parent: f64,
    pub queue: Fifo,
    pub adverse: Option<bool>,
    /// 仅表示该时点的 RX 数量规则，未包含父单复核、模型和最终风控。
    pub rx_block: Option<PreHedgeBlock>,
    pub rx_size: Option<PreHedgeSize>,
    /// 只在复核过父单、申请组合预览后记录预算拦截。
    pub rx_veto: Option<Limit>,
    /// 缺校准或在查表前拦截时保持空值。
    pub fifo_cell: Option<usize>,
}
#[derive(Clone, Copy, Debug, Serialize, Default)]
pub struct ActionStats {
    pub priced: u64,
    pub peer_ready: u64,
    pub ivp_symbols: usize,
    pub ivp_sessions: usize,
    pub ivp_ready: u64,
    pub ivp_applied: u64,
    pub ivp_proxy: u64,
    pub joint_probability: f64,
    pub maker: [u64; 2],
    pub negative: [u64; 2],
    pub hedge_forecasts: [u64; 2],
    pub additional_risk: [u64; 2],
    pub discovery_zero_crossings: [u64; 2],
    pub spectrum_ready: [u64; 2],
    pub localized_ready: [u64; 2],
    pub localized_penalized: [u64; 2],
    pub localized_zero_crossings: [u64; 2],
    pub spectrum_penalized: [u64; 2],
    pub spectrum_zero_crossings: [u64; 2],
    pub sparse: [u64; 2],
    pub joint: [u64; 2],
    pub peer_checks: [u64; 2],
    pub peer_alerts: [u64; 2],
    pub prints: [u64; 2],
    pub fifo_entered: [u64; 2],
    pub fifo_unresolved: [u64; 2],
    pub fifo_overflow: [u64; 2],
    pub fill_checks: [u64; 2],
    pub last_fill_check: Option<FillCheck>,
    pub near: [u64; 2],
    pub queue_progress: [u64; 2],
    pub queue_withdrawn: [u64; 2],
    pub queue_priced: [u64; 2],
    pub queue_clipped: [u64; 2],
    pub queue_unpriced: [u64; 2],
    pub last_queue: Option<QueueCheck>,
    pub price_through: [u64; 2],
    pub through_cancelling: [u64; 2],
    pub through_sent: [u64; 2],
    pub early_allowed: [u64; 2],
    pub early_sent: [u64; 2],
    pub sweep_checks: [u64; 2],
    pub sweep_allowed: [u64; 2],
    pub sweep_sent: [u64; 2],
    pub early_rx_first: u64,
    pub rx_small_ioc_sent: u64,
    pub last_value: Option<Value>,
}
impl FairPortfolio {
    pub fn configure_decisions(&self, profile: Profile) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(
            x.seq == 0
                && x.owners.iter().all(Option::is_none)
                && x.models.as_ref().is_some_and(|m| m.tables.is_none()),
            "decision profile already bound or missing execution model"
        );
        let start = (0..x.owners.len())
            .map(|i| x.book.spec(i).unwrap().valid_from_us)
            .min()
            .unwrap();
        let symbols = (0..x.owners.len())
            .map(|i| x.book.spec(i).unwrap().symbol.as_str())
            .collect::<Vec<_>>();
        ensure!(
            !profile.apply_discovery || x.models.as_ref().is_some_and(|m| m.apply),
            "applying discovery requires active execution models"
        );
        let tables = profile.prepare(&symbols, start)?;
        let m = x.models.as_mut().unwrap();
        (m.actions.ivp_symbols, m.actions.ivp_sessions, _) = tables.coverage();
        m.actions.joint_probability = tables.joint_probability;
        m.tables = Some(tables);
        Ok(())
    }
    pub fn action_stats(&self) -> Option<ActionStats> {
        let x = self.0.borrow();
        let m = x.models.as_ref()?;
        m.tables.as_ref()?;
        Some(m.actions)
    }
    /// 单写者在处理完一条逐笔后提取增量。没有变化时不复制整组动作统计。
    pub fn fill_check_since(&self, seq: u64) -> Option<FillCheck> {
        let x = self.0.borrow();
        let check = x.models.as_ref()?.actions.last_fill_check.as_ref()?;
        (check.seq > seq).then(|| *check)
    }
}
impl Shared {
    pub(super) fn record_fill_check(
        &mut self,
        asset: usize,
        v: usize,
        w: &mut Working,
        now: i64,
        parent: f64,
    ) {
        // 队列只看本所已到达的事件。独立采样，持仓、锁仓和预挂资格不能筛掉负样本。
        let Some(q) = w.fifo.as_mut() else { return };
        if let Some(checkpoint) = q.fill_checkpoint(parent) {
            let stats = &mut self.models.as_mut().unwrap().actions;
            stats.fill_checks[v] += 1;
            stats.last_fill_check = Some(FillCheck {
                seq: stats.fill_checks[0] + stats.fill_checks[1],
                asset,
                venue: v,
                order: w.id,
                version: w.link.version().number,
                side: w.side,
                visible_us: now,
                entry_us: q.entry_us,
                anchor_us: q.anchor_us,
                initial_ahead: q.initial_ahead,
                ack_us: q.ack_us,
                trade_us: q.trade_us,
                level_us: q.level_us,
                parent,
                ahead: q.ahead,
                traded: q.traded,
                past_front: q.past_front,
                checkpoint,
            });
        }
    }
    pub(super) fn decisions(&self) -> bool {
        self.models.as_ref().is_some_and(|m| m.tables.is_some())
    }
    pub(super) fn apply_actions(&self) -> bool {
        self.models
            .as_ref()
            .is_some_and(|m| m.apply && m.tables.is_some())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn maker_value(
        &mut self,
        asset: usize,
        v: usize,
        s: i8,
        quotes: [Option<Quote>; 3],
        t: Test,
        lots: u32,
        other: u32,
        review: bool,
        factors: Factors,
    ) -> Option<Value> {
        let m = self.models.as_mut()?;
        let tab = m.tables.as_ref()?;
        let unit = self.book.unit_lots(asset);
        if unit == 0 || v >= BINANCE || lots == 0 {
            return None;
        }
        let spec = self.book.spec(asset)?;
        let c = &spec.contracts;
        let sat = quotes[v]?;
        let bn = quotes[BINANCE]?;
        let ratio = bn.level(s).0 / t.touch;
        let cover_bp =
            1e4 * f64::from(s) * (ratio - 1.) - c[v].maker_fee_bp - ratio * c[BINANCE].taker_fee_bp;
        let qty = f64::from(lots) * spec.base_atoms_per_lot as f64 / ATOMS as f64;
        let waiting = m.discovery[asset][v].and_then(|d| d.cost(self.now, s));
        let val = tab.revalue(
            factors,
            Candidate {
                venue: v,
                side: s,
                cover_bp,
                width_bp: 1e4 * (sat.top.ask - sat.top.bid) / sat.top.mid(),
                queue_ratio: sat.level(s).1 / qty,
                weight: f64::from(lots) / f64::from(unit),
                other_weight: f64::from(other) / f64::from(unit),
                review,
                margin_bp: t.local_bp.min(t.hedge_bp) - t.buffer_bp,
                buffer_bp: c[v].maker_buffer_bp,
            },
            waiting,
        )?;
        let st = &mut m.actions;
        st.maker[v] += 1;
        st.hedge_forecasts[v] += u64::from(waiting.is_some());
        st.additional_risk[v] += u64::from(val.discovery_penalty_bp > 0.);
        let after_discovery = val.edge_bp
            + if val.spectrum_applied {
                val.spectrum_penalty_bp
            } else {
                0.
            };
        st.discovery_zero_crossings[v] += u64::from(
            m.apply
                && val.discovery_applied
                && after_discovery <= 0.
                && after_discovery + val.discovery_penalty_bp > 0.,
        );
        st.spectrum_ready[v] += u64::from(
            val.support >= 200
                && waiting
                    .and_then(|w| w.spectral)
                    .is_some_and(|s| s.validated),
        );
        st.spectrum_penalized[v] += u64::from(val.spectrum_penalty_bp > 0.);
        if waiting.is_some_and(|w| w.local_selected) && val.support >= 200 {
            st.localized_ready[v] += 1;
            st.localized_penalized[v] += u64::from(val.spectrum_penalty_bp > 0.);
            st.localized_zero_crossings[v] += u64::from(
                m.apply && val.spectrum_applied && val.edge_bp <= 0. && after_discovery > 0.,
            );
        }
        st.spectrum_zero_crossings[v] +=
            u64::from(m.apply && val.spectrum_applied && val.edge_bp <= 0. && after_discovery > 0.);
        st.sparse[v] += u64::from(val.support < 200);
        st.joint[v] += u64::from(other > 0);
        st.negative[v] += u64::from(val.value_bp <= 0.);
        st.last_value = Some(val);
        Some(val)
    }
}
impl FairCrossStrategy {
    pub fn set_action_terms(&mut self, terms: Option<[f64; 14]>) {
        self.terms = terms.map(|a| [a[..12].iter().sum(), a[12] + a[13]]);
    }
    pub fn handle_row_price(&mut self, price: &Price, terms: Option<[f64; 14]>) {
        self.set_action_terms(terms);
        self.handle_price(price);
    }
    pub(super) fn other_live(&self, v: usize, s: i8) -> u32 {
        self.slots[1 - v]
            .as_ref()
            .filter(|o| o.side == s && o.pair.action == PairAction::Build)
            .map_or(0, |o| o.lots - o.filled)
    }
    /// 成交晚于同毫秒报价到达时清除依赖该行为的缓存。等待下一档重算，不产生报撤。
    pub fn clear_discovery(&mut self, binance: bool) {
        if let Some(m) = self.portfolio.0.borrow_mut().models.as_mut() {
            m.discovery[self.asset][0] = None;
            if binance {
                m.discovery[self.asset][1] = None;
            }
        }
    }
    pub fn reset_fifo(&mut self) {
        self.clear_discovery(true);
        for buffer in &mut self.entry_buffers {
            buffer.gap();
        }
        for o in self.slots.iter_mut().flatten() {
            o.fifo = None;
            o.passage.gap();
        }
    }
    pub(super) fn observe_level(&mut self, now: i64, v: usize, b: Top) {
        let Some(w) = self.slots.get_mut(v).and_then(Option::as_mut) else {
            return;
        };
        if v < BINANCE && matches!(w.stage, Stage::New | Stage::Amending) && !w.is_ioc {
            self.entry_buffers[v].level(now, b);
            return;
        }
        if v < BINANCE && !w.is_ioc {
            if let Some(window) = self.entry_buffers[v].follow(now, b) {
                self.entry_windows[v] = Some(QueueWindow::new(w, window));
            }
        }
        let Some(q) = w.fifo.as_mut() else { return };
        let (px, size) = if w.side == 1 {
            (b.bid, b.bid_size)
        } else {
            (b.ask, b.ask_size)
        };
        if !b.valid() || px != w.link.price() || !q.level(b.source_us, size) {
            w.fifo = None
        } else if b.source_us < q.entry_us {
            w.queue = QueueL1::join(px, size, b.source_us);
        }
    }
    /// 同价反向成交持续更新前量。接近队尾或状态推进时先复核父单，预挂与保护共用一次容量。
    pub fn observe_trade(&mut self, now: i64, v: usize, t: i64, side: i8, px: f64, qty: f64) {
        if v >= BINANCE
            || !matches!(side, -1 | 1)
            || t > now
            || t <= 0
            || now - t > MAX_AGE
            || !(px > 0. && px.is_finite())
        {
            return;
        }
        let Some(w) = self.slots[v].as_mut() else {
            return;
        };
        if !w.is_ioc {
            self.entry_buffers[v].trade(now, t, side, px, qty);
        }
        if w.stage != Stage::Live
            || w.rate_deferred
            || w.filled != 0
            || w.side != -side
            || w.is_ioc
            || w.pair.action != PairAction::Build
        {
            return;
        }
        let Some(q) = w.fifo.as_mut() else { return };
        if t / 1000 <= q.entry_us / 1000 {
            return;
        }
        if f64::from(w.side) * (px - w.link.price()) < 0. {
            w.fifo = None;
            return;
        }
        if px != w.link.price() || !q.print(t, qty) {
            return;
        }
        let shared = self.portfolio.clone();
        let mut x = shared.0.borrow_mut();
        if !x.decisions() {
            return;
        }
        let spec = x.book.spec(self.asset).unwrap();
        let unit = spec.base_atoms_per_lot as f64 / ATOMS as f64;
        let parent = unit * f64::from(w.lots);
        x.record_fill_check(self.asset, v, w, now, parent);
        let Some(q) = w.fifo.as_mut() else { return };
        if w.passage.used || !x.advance(now) || x.locked() || x.risk.locks.blocked() {
            return;
        }
        x.models.as_mut().unwrap().actions.prints[v] += 1;
        if !q.checkpoint(parent) {
            return;
        }
        let q = *q;
        let h = -w.side;
        let decision = w.link.effective().decision;
        let p = w.link.price();
        let parent_lots = w.lots;
        let quantity = self.quotes[BINANCE]
            .filter(|b| b.top.fresh(now, MAX_AGE))
            .and_then(|_| x.book.rx_prehedge(self.asset, parent_lots, h));
        let adverse = self.factors.move10_bp.map(|m| f64::from(h) * m >= 1.);
        let stats = &mut x.models.as_mut().unwrap().actions;
        if q.progress {
            stats.queue_progress[v] += 1;
        } else {
            stats.near[v] += 1;
        }
        stats.last_queue = Some(QueueCheck {
            order: w.id,
            version: w.link.version().number,
            side: w.side,
            venue: v,
            visible_us: now,
            parent,
            queue: q,
            adverse,
            rx_block: quantity.and_then(Result::err),
            rx_size: quantity.and_then(Result::ok),
            rx_veto: None,
            fifo_cell: None,
        });
        if x.book.positions(self.asset) != Some([0; 3]) {
            return;
        }
        // 仅复核原价上的这一张父单。逐笔不触发重新入场，也不能续期过时的报价。
        if x.apply_actions()
            && self.quotes[v].is_some_and(|b| b.top.fresh(now, MAX_AGE) && b.level(-h).0 == p)
            && self.quotes[BINANCE].is_some_and(|b| b.top.fresh(now, MAX_AGE))
        {
            self.review(&mut x, v, true, None);
            if !self.slots[v].as_ref().is_some_and(|o| {
                o.stage == Stage::Live
                    && !o.rate_deferred
                    && o.fifo.is_some()
                    && o.link.effective().decision == decision
            }) {
                x.models.as_mut().unwrap().actions.queue_withdrawn[v] += 1;
                return;
            }
        }
        let Some(Ok(size)) = quantity else {
            return;
        };
        if x.locked()
            || x.risk.locks.blocked()
            || self.slots.iter().flatten().count() != 1
            || x.trial.is_some_and(|b| b.until_us <= now + 100_000)
            || x.book.hedge_risk_breached()
        {
            return;
        }
        let Some(bn) = self.quotes[BINANCE].filter(|b| b.top.fresh(now, MAX_AGE)) else {
            return;
        };
        let Some(local) = self.quotes[v].filter(|b| b.top.fresh(now, MAX_AGE)) else {
            return;
        };
        let (test, pair) = x.pair_test(self.asset, v, -h, local, bn, parent_lots);
        if !test.allowed() || test.touch != p || pair.signal_cap < parent_lots {
            return;
        }
        let Some(adverse) = adverse else {
            return;
        };
        let target = bn.test(h, bn, &x, self.asset, BINANCE);
        if target.failed & (Role::Hedge.price_checks() | Reason::PriceUnavailable.bit()) != 0 {
            return;
        }
        let r = Request {
            asset: self.asset,
            venue: BINANCE,
            side: h,
            purpose: Purpose::PreHedge,
            price: bn.level(h).0,
            lots: size.lots(),
        };
        if !size.matches(r) {
            return;
        }
        // 盘口只决定候选量。组合约束可否决，不能按被拒的量查表或转发别的量。
        let approval = x.book.preview(r);
        let m = x.models.as_mut().unwrap();
        if approval.lots != r.lots {
            m.actions.last_queue.as_mut().unwrap().rx_veto = Some(approval.limit);
            return;
        }
        let Some(pred) = m
            .tables
            .as_ref()
            .unwrap()
            .ahead(v, q, parent, size, adverse)
        else {
            m.actions.queue_unpriced[v] += 1;
            return;
        };
        m.actions.last_queue.as_mut().unwrap().fifo_cell = Some(pred.cell);
        m.actions.queue_priced[v] += 1;
        m.actions.queue_clipped[v] += u64::from(size.clipped());
        if !pred.allow {
            return;
        }
        m.actions.early_allowed[v] += 1;
        if !m.apply
            || !x.permitted(
                self.asset,
                BINANCE,
                Action::Place,
                Role::Entry,
                None,
                Reason::EarlyMaker.bit(),
            )
        {
            return;
        }
        let signals = DecisionEvidence {
            factors: self.factors,
            fifo: Some(pred),
            parent_decision: Some(decision),
            ..Default::default()
        };
        self.place(&mut x, r, Some(target), None, None, Some(signals));
        if self.slots[BINANCE].is_some() {
            self.slots[v].as_mut().unwrap().passage.used = true;
            x.models.as_mut().unwrap().actions.early_sent[v] += 1;
        }
    }
    /// 卫星所 IOC 与 RX 反向 IOC 同时有一档承接，按各自名义计费。正常升贴水不能变成虚假利润。
    pub(super) fn sweep(&mut self, x: &mut Shared, bn: Quote) -> bool {
        if !x.decisions()
            || self.slots.iter().any(Option::is_some)
            || x.book.positions(self.asset) != Some([0; 3])
            || x.risk.locks.blocked()
            || (x.trial.is_some() && x.book.gross() > 0.)
        {
            return false;
        }
        let mut best = None;
        for v in 0..2 {
            let Some(q) = self.quotes[v] else { continue };
            if self.last_sweep[v] >= q.top.source_us {
                continue;
            }
            for s in [1i8, -1] {
                let (_, pair) = x.pair_test(self.asset, v, s, q, bn, 0);
                let spec = x.book.spec(self.asset).unwrap();
                let c = &spec.contracts;
                if [v, BINANCE]
                    .iter()
                    .any(|&k| c[k].funding.is_none_or(|f| f.next_us <= x.now))
                {
                    continue;
                }
                let (p, depth) = q.level(-s);
                let (h, hedge) = bn.level(s);
                let fee = c[v].taker_fee_bp + c[BINANCE].taker_fee_bp * h / p;
                let dir = f64::from(s);
                let cash = dir * 1e4 * (h / p - 1.) - fee;
                let floor = [7.5, 3.][v];
                let m = x.models.as_mut().unwrap();
                m.actions.sweep_checks[v] += 1;
                if cash < floor {
                    continue;
                }
                let fair = q.fair(s);
                let basis = fair - bn.fair(s);
                let adjusted = cash + dir * 1e4 * basis / p;
                let local = dir * 1e4 * (fair - p) / fair - fee;
                let buffer = c[v]
                    .ioc_buffer_bp
                    .max(c[BINANCE].ioc_buffer_bp)
                    .max(c[v].maker_buffer_bp);
                let margin = cash.min(adjusted).min(local) - buffer - pair.funding_cost_bp.max(0.);
                if adjusted < floor || margin <= 0. {
                    continue;
                }
                let unit = spec.base_atoms_per_lot as f64 / ATOMS as f64;
                let max = x.trial.map_or(f64::INFINITY, |b| b.max_entry / p);
                let cap = pair::inventory_target(pair.capacity, margin) as u32;
                let lots = cap.min((depth.min(hedge / 2.).min(max) / unit).floor() as u32);
                if lots == 0
                    || x.trial.is_some_and(|b| {
                        b.require_exit_grid && !spec.can_exit_each_fill(v, q.top.bid, bn.top.bid)
                    })
                {
                    continue;
                }
                let r = Request {
                    asset: self.asset,
                    venue: v,
                    side: s,
                    price: p,
                    lots,
                    purpose: Purpose::Sweep,
                };
                let d = x.book.preview(r);
                if d.lots == 0 || d.reduce_only || d.anchor_reduce_only {
                    continue;
                }
                let value_bp = margin * f64::from(d.lots) / f64::from(d.unit_lots.max(1));
                let mut t = Test::with_fees(
                    s,
                    fair,
                    p,
                    p,
                    h,
                    [c[v].taker_fee_bp, c[BINANCE].taker_fee_bp],
                    buffer + pair.funding_cost_bp.max(0.),
                );
                t.local_bp = local;
                if !t.allowed() {
                    continue;
                }

                m.actions.sweep_allowed[v] += 1;
                if m.apply
                    && best
                        .as_ref()
                        .is_none_or(|&(_, _, _, old): &(_, _, _, Sweep)| value_bp > old.value_bp)
                {
                    best = Some((
                        r,
                        t,
                        pair,
                        Sweep {
                            cash_bp: cash,
                            adjusted_bp: adjusted,
                            local_bp: local,
                            threshold_bp: floor,
                            value_bp,
                        },
                    ));
                }
            }
        }
        let Some((r, t, _, edge)) = best else {
            return false;
        };
        if !x.permitted(
            self.asset,
            r.venue,
            Action::Place,
            Role::Entry,
            None,
            Reason::TakerFirst.bit(),
        ) || !x.permitted(
            self.asset,
            BINANCE,
            Action::Place,
            Role::Protect,
            None,
            Reason::ProtectiveIoc.bit(),
        ) {
            return false;
        }
        let sig = DecisionEvidence {
            factors: self.factors,
            sweep: Some(edge),
            ..Default::default()
        };
        self.place(x, r, Some(t), None, None, Some(sig));
        if self.slots[r.venue].is_some() {
            self.last_sweep[r.venue] = self.quotes[r.venue].unwrap().top.source_us;
            x.models.as_mut().unwrap().actions.sweep_sent[r.venue] += 1;
            return true;
        }
        false
    }
}
impl FairCrossStrategy {
    /// 只读模式只消费模型的行情输入。无账户、订单、成交推断或资金预留。
    pub fn observe_signals(&mut self, p: &Price, terms: Option<[f64; 14]>) {
        if p.status != "ok" || p.fair_price_100ms.is_none() {
            return;
        }
        self.set_action_terms(terms);
        let mut x = self.portfolio.0.borrow_mut();
        let Some(m) = x.models.as_mut() else { return };
        let Some(tab) = m.tables.as_ref() else { return };
        let f = self
            .history
            .observe(tab, self.asset, p.decision_us, p.bn, self.terms.take());
        m.actions.priced += 1;
        m.actions.peer_ready += u64::from(f.peer_z.is_some());
        m.actions.ivp_ready += u64::from(f.ivp_bp.is_some());
        m.actions.ivp_proxy += u64::from(f.proxy);
    }
}
