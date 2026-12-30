use super::*;

fn request(
    asset: usize,
    venue: usize,
    side: i8,
    purpose: Purpose,
    price: f64,
    lots: u32,
) -> Request {
    Request {
        asset,
        venue,
        side,
        purpose,
        price,
        lots,
    }
}

impl FairCrossStrategy {
    pub(super) fn evaluate(&mut self, x: &mut Shared, fresh: bool) {
        let Some(pos) = x.book.positions(self.asset) else {
            x.broken = true;
            return;
        };
        let net = pos.iter().sum::<i64>();
        if net == 0 {
            self.force_rx = false
        }
        let exposure = self.review_exposure(x, net);
        for o in self.slots.iter_mut().flatten() {
            // IOC 即使收到 Live 也必须等终态，超时只能查单，严禁重复对冲。
            let awaiting = o.stage != Stage::Reconcile && (o.stage != Stage::Live || o.is_ioc);
            if awaiting && x.now - o.sent_us >= x.ack_us {
                o.stage = Stage::Reconcile;
                o.next_query_us = 0;
                x.unresolved += 1;
            }
        }
        for v in 0..3 {
            self.review(x, v, fresh, exposure);
        }
        if x.broken || x.unresolved > 0 {
            return;
        }
        if let Some(review) = exposure {
            let protect = review.reason().is_some();
            if !protect && !x.locked() && x.book.accumulating(self.asset).is_some() {
                // 只等原单继续成交。撤成后只能由下一次同标的的真实入场信号重新申请额度。
                if fresh && self.slots.iter().all(Option::is_none) {
                    self.enter(x);
                }
                return;
            }
            // 每次回报都复核方向和余量。撤单在途不能用旧信号提前吃单。
            if protect && self.slots.iter().any(Option::is_some) {
                return;
            }
            if !protect && self.slots.iter().flatten().any(|o| o.is_ioc) {
                return;
            }
            if x.stopped
                && x.trial.is_some_and(|t| t.residual.budget > 0.)
                && pos[BINANCE] != 0
                && pos[..BINANCE].iter().any(|&p| p != 0)
            {
                self.exit_pair(x, pos);
                if self.slots.iter().any(Option::is_some) {
                    return;
                }
            }
            self.hedge(x, review, net.unsigned_abs().min(u32::MAX as u64) as u32);
        } else if x.trial.is_some()
            && x.stopped
            && pos[BINANCE] != 0
            && self.slots.iter().all(Option::is_none)
        {
            self.exit_pair(x, pos);
        } else if fresh
            && !x.locked()
            && self.slots.iter().flatten().all(|o| {
                !o.rate_deferred
                    && o.role == Role::Entry
                    && !o.is_ioc
                    && matches!(o.stage, Stage::Live | Stage::New)
            })
        {
            self.enter(x);
        }
    }

    pub(super) fn review(
        &mut self,
        x: &mut Shared,
        v: usize,
        fresh: bool,
        exposure: Option<HedgeReview>,
    ) {
        let sibling = if v < BINANCE {
            self.slots[1 - v]
                .as_ref()
                .map(|o| (o.side, o.lots - o.filled))
        } else {
            None
        };
        let parent_ok =
            self.slots[v]
                .as_ref()
                .and_then(|o| o.parent)
                .is_none_or(|(parent, version)| {
                    self.slots[parent].as_ref().is_some_and(|w| {
                        let through = self.slots[v].as_ref().is_some_and(|child| {
                            child.link.effective().reasons & Reason::PriceThrough.bit() != 0
                        });
                        !w.rate_deferred
                            && w.filled == 0
                            && w.link.effective().decision == version
                            && if through {
                                w.passage.crossed()
                                    && matches!(w.stage, Stage::Live | Stage::Cancelling)
                            } else {
                                w.stage == Stage::Live && w.fifo.is_some()
                            }
                    })
                });
        let Some(o) = self.slots[v].as_mut() else {
            return;
        };
        if o.stage != Stage::Live || o.is_ioc {
            return;
        }
        // 限频未发出时不进入在途态。到下次行情或时钟重新决策，不补发旧指令。
        let can_reprice = std::mem::take(&mut o.rate_deferred) || fresh;
        let p = o.link.price();
        let left = o.lots - o.filled;
        let decision = self.quotes[v]
            .zip(self.quotes[BINANCE])
            .map(|(q, b)| x.pair_test(self.asset, v, o.side, q, b, left));
        let test = decision.map(|d| d.0);
        if fresh {
            o.queue = self.quotes[v].and_then(|q| {
                let (price, size) = q.level(o.side);
                o.queue?.update(price, size, q.top.source_us)
            });
        }
        let mut d = x.book.review(&o.ticket, p);
        // 盘口越过挂价后只能撤回核实，禁止把可能已成交的旧版本追改到新一档。
        let mut constraints = if o.passage.crossed() {
            Reason::PriceThrough.bit()
        } else {
            0
        };
        if o.parent.is_some()
            && (!parent_ok
                || x.risk.locks.blocked()
                || exposure.is_some()
                || x.now.saturating_sub(o.started_us) >= 100_000
                || test.is_none_or(|t| t.touch != p))
        {
            constraints |= Reason::ParentChanged.bit();
        }
        if fresh {
            if let Some(q) = self.quotes[v] {
                let (px, sz) = q.level(o.side);
                if px != p
                    || o.fifo.as_mut().is_some_and(|f| {
                        q.top.source_us >= f.level_us && !f.level(q.top.source_us, sz)
                    })
                {
                    o.fifo = None;
                }
            } else {
                o.fifo = None;
            }
        }
        // Open Lock 只撤回增加库存的首腿。保留已有配对的双腿减仓和真实净量对冲。
        if o.pair.action == PairAction::Build && x.risk.locks.blocked() {
            constraints |= Reason::RiskStop.bit();
        }
        let partial = o.filled > 0 && x.trial.is_some_and(|t| t.residual.budget > 0.);
        if o.filled > 0
            && o.role == Role::Entry
            && x.book.accumulating(self.asset) != Some((v, o.side))
        {
            constraints |= Reason::PartialFill.bit();
        }
        if let Some(t) = test {
            if partial && p != t.touch {
                // 余量可能小于最小新单。离开一档时只撤，不把原单剩余量当作可改单数量。
                constraints |= Reason::TouchChanged.bit();
            } else if can_reprice && d.lots == left && p != t.touch {
                d = x.book.review(&o.ticket, t.touch);
            }
            if partial && o.role == Role::Entry {
                constraints |= t.failed;
            }
        }
        self.last_decision[v] = Some(d);
        if o.role == Role::Entry
            && x.trial.is_some_and(|trial| {
                let spec = x.book.spec(self.asset).expect("registered asset");
                let px = test.filter(|_| can_reprice).map_or(p, |q| q.touch);
                px * f64::from(o.lots) * spec.base_atoms_per_lot as f64
                    > trial.max_entry * ATOMS as f64
            })
        {
            constraints |= Reason::RiskStop.bit();
        }
        if o.role == Role::Entry
            && x.trial.is_some_and(|b| b.require_exit_grid)
            && !self.quotes[v]
                .zip(self.quotes[BINANCE])
                .is_some_and(|(q, b)| {
                    x.book
                        .spec(self.asset)
                        .is_some_and(|a| a.can_exit_each_fill(v, q.top.bid, b.top.bid))
                })
        {
            constraints |= Reason::RiskStop.bit();
        }
        // 价格复核只读价格位。额度归零时 pair_test 已置 RiskStop，须显式带入约束。
        if o.role == Role::Entry
            && decision.is_some_and(|(test, p)| {
                test.failed & Reason::RiskStop.bit() != 0 || (test.allowed() && left > p.signal_cap)
            })
        {
            constraints |= Reason::RiskStop.bit();
        }
        if d.lots != left || x.locked() {
            constraints |= Reason::RiskStop.bit();
        }
        if let Some(reason) = exposure.and_then(HedgeReview::reason) {
            constraints |= reason.bit();
        }
        // 只对有效的新增库存候选复核。平仓队列、RX 和应急通道均不受模型干预。
        let execution = if fresh
            && constraints == 0
            && o.pair.action == PairAction::Build
            && o.filled == 0
            && x.models.is_some()
        {
            decision
                .filter(|(t, pair)| t.allowed() && pair.action == PairAction::Build)
                .and_then(|(t, pair)| {
                    x.execution_score(
                        self.asset,
                        v,
                        o.side,
                        left,
                        self.quotes,
                        self.execution_state[v],
                        t,
                        pair,
                        true,
                    )
                })
        } else {
            None
        };
        if execution.is_some_and(|s| s.applied) {
            constraints |= Reason::RiskStop.bit();
        }
        let mut signals = None;
        if fresh
            && constraints == 0
            && o.pair.action == PairAction::Build
            && o.filled == 0
            && x.decisions()
        {
            if let Some((t, _)) =
                decision.filter(|(t, pair)| t.allowed() && pair.action == PairAction::Build)
            {
                let same = t.touch == p;
                let other = sibling.filter(|q| q.0 == o.side).map_or(0, |q| q.1);
                let due = same && x.now.saturating_sub(o.last_peer_us) >= 10_000;
                if due {
                    o.last_peer_us = x.now
                }
                if let Some(val) = x.maker_value(
                    self.asset,
                    v,
                    o.side,
                    self.quotes,
                    t,
                    left,
                    other,
                    same,
                    self.factors,
                ) {
                    let mut reason = 0;
                    if due && self.factors.peer_z.is_some() {
                        let stats = &mut x.models.as_mut().unwrap().actions;
                        stats.peer_checks[v] += 1;
                        if val.peer_cancel {
                            reason |= Reason::PeerCancel.bit();
                            stats.peer_alerts[v] += 1;
                        }
                    }
                    if val.value_bp <= 0.
                        && (!same || (o.fifo.is_some() && x.now - o.started_us >= 50_000))
                    {
                        reason |= if val.joint_bp > 0. && val.edge_bp + val.joint_bp > 0. {
                            Reason::JointFill.bit()
                        } else {
                            Reason::MakerValue.bit()
                        };
                    }
                    if x.apply_actions() {
                        constraints |= reason;
                    }
                    signals = Some(DecisionEvidence {
                        factors: self.factors,
                        maker: Some(val),
                        ..Default::default()
                    });
                }
            }
        }
        let outcome = match test {
            None => Outcome::Cancel(constraints | Reason::FeedGap.bit()),
            Some(candidate) => Policy::default().review(LiveReview {
                side: o.side,
                role: o.role,
                price: p,
                candidate,
                constraints,
                may_amend: can_reprice,
            }),
        };
        let (mut action, mut proposed, reasons) = match outcome {
            Outcome::Keep | Outcome::Retain(_) => return,
            Outcome::Amend => (
                Action::Amend,
                test.map(|t| t.touch),
                Reason::TouchChanged.bit(),
            ),
            Outcome::Cancel(bits) => (Action::Cancel, None, bits),
        };
        // 改价限频时原单已离开一档，沿独立撤单通道撤回，不能伪造改成。
        if action == Action::Amend
            && !x.permitted(self.asset, v, action, o.role, Some(o.id), reasons)
        {
            action = Action::Cancel;
            proposed = None;
        }
        if action == Action::Cancel
            && !x.permitted(self.asset, v, action, o.role, Some(o.id), reasons)
        {
            o.rate_deferred = true;
            return;
        }
        if !x.room() {
            return;
        }
        x.seq += 1;
        let key = Key {
            action,
            decision: x.seq,
            time_us: x.now,
            version: o.link.version().number,
            reasons,
            primary: REASONS[reasons.trailing_zeros() as usize],
            ..o.link.effective()
        };
        if o.link.command(key, proposed).is_err() {
            x.broken = true;
            return;
        }
        o.stage = if proposed.is_some() {
            Stage::Amending
        } else {
            Stage::Cancelling
        };
        o.desired = proposed.unwrap_or(p);
        o.sent_us = x.now;
        if v < BINANCE && proposed.is_some() {
            self.entry_buffers[v].start(x.now, o.desired, o.side, self.quotes[v].map(|q| q.top));
        }
        if v < BINANCE && reasons & Reason::PeerCancel.bit() != 0 {
            self.withdrawn[v] = Some((o.side, p));
        }
        x.emit(Intent {
            key,
            price: o.desired,
            remaining: left,
            pair: decision.map(|t| t.1).unwrap_or(PairDecision {
                open_lock: x.risk.locks,
                ..o.pair
            }),
            sizing: d,
            test,
            queue: o.queue,
            hedge_review: exposure,
            signals: signals.or_else(|| {
                x.decisions().then_some(DecisionEvidence {
                    factors: self.factors,
                    parent_decision: o.parent.map(|p| p.1),
                    ..Default::default()
                })
            }),
            execution,
        });
    }

    fn enter(&mut self, x: &mut Shared) {
        if x.trial.is_some() && x.orders.active_orders().next().is_some() {
            return;
        }
        let Some(bn) = self.quotes[BINANCE] else {
            return;
        };
        if self.sweep(x, bn) {
            return;
        }
        let mut values = [None; 2];
        let fixed = self.slots.iter().flatten().next().map(|o| o.side);
        let carry = x.book.accumulating(self.asset);
        let pos = x.book.positions(self.asset).expect("registered asset");
        let mut choices = [None; 2];
        let mut preferences = [None; 2];
        for (v, choice) in choices.iter_mut().enumerate() {
            let Some(q) = self.quotes[v].filter(|_| self.slots[v].is_none()) else {
                continue;
            };
            let first = if pos[v] > 0 { -1 } else { 1 };
            for s in [first, -first] {
                if fixed.is_some_and(|a| a != s) || carry.is_some_and(|pair| pair != (v, s)) {
                    continue;
                }
                let (test, pair) = x.pair_test(self.asset, v, s, q, bn, 0);
                if let Some(m) = x.models.as_mut() {
                    let stats = &mut m.stats[v];
                    if let Some(rt) = pair.round_trip {
                        stats.round_trip_checked += 1;
                        stats.round_trip_extra += u64::from(
                            rt.clears && (rt.applied || test.failed == Reason::HedgeEdge.bit()),
                        );
                        stats.round_trip_passed += u64::from(rt.applied);
                    }
                }
                if !test.allowed() {
                    continue;
                }
                let lots = x.trial.map_or(u32::MAX, |trial| {
                    let unit = x
                        .book
                        .spec(self.asset)
                        .expect("registered asset")
                        .base_atoms_per_lot;
                    (trial.max_entry * ATOMS as f64 / (test.touch * unit as f64)).floor() as u32
                });
                let req = request(
                    self.asset,
                    v,
                    s,
                    Purpose::Entry,
                    test.touch,
                    lots.min(pair.signal_cap),
                );
                let d = x.book.preview(req);
                self.last_decision[v] = Some(d);
                if pair.round_trip.is_some_and(|r| r.applied)
                    && !(d.reduce_only && d.anchor_reduce_only)
                {
                    continue;
                }
                if d.limit == fair_cross::sizing::Limit::ResidualBudget {
                    if let Some(t) = &mut x.trial {
                        t.residual.rejected_checks[v] += 1;
                    }
                }
                // 限时只运行一组。已有配对只接受原卫星所的反向机会，同方向余量不能越过本组总额。
                if x.trial.is_some()
                    && x.book.gross() > 0.
                    && carry != Some((v, s))
                    && !(d.reduce_only && d.anchor_reduce_only)
                {
                    continue;
                }
                if d.lots > 0 && x.trial.is_some_and(|b| b.require_exit_grid) {
                    let spec = x.book.spec(self.asset).expect("registered asset");
                    if !spec.can_exit_each_fill(v, q.top.bid, bn.top.bid) {
                        if let Some(trial) = &mut x.trial {
                            trial.grid_rejections[v] += 1;
                        }
                        continue;
                    }
                }
                if d.lots > 0 {
                    if !x.permitted(
                        self.asset,
                        v,
                        Action::Place,
                        Role::Entry,
                        None,
                        Reason::EntryEdge.bit(),
                    ) {
                        break;
                    }
                    if !x.permitted(
                        self.asset,
                        BINANCE,
                        Action::Place,
                        Role::Hedge,
                        None,
                        Reason::PassiveHedge.bit(),
                    ) {
                        return;
                    }
                    let score = if x.models.is_some() {
                        x.execution_score(
                            self.asset,
                            v,
                            s,
                            d.lots,
                            self.quotes,
                            self.execution_state[v],
                            test,
                            pair,
                            false,
                        )
                    } else {
                        None
                    };
                    if score.is_some_and(|s| s.applied) {
                        continue;
                    }
                    if pair.action == PairAction::Build {
                        preferences[v] = pair.spread.and_then(|p| p.priority(s));
                        if let Some(m) = x.models.as_mut() {
                            m.stats[v].spread_known += u64::from(preferences[v].is_some());
                            m.stats[v].spread_preferred +=
                                u64::from(preferences[v].is_some_and(|p| p.1 > 0.));
                        }
                    }
                    if pair.action == PairAction::Build && x.decisions() {
                        // 已被截面撤回的同方向同价单，风险未消退时不得反复重新入队。
                        if self.withdrawn[v] == Some((s, test.touch)) && x.apply_actions() {
                            if x.maker_value(
                                self.asset,
                                v,
                                s,
                                self.quotes,
                                test,
                                d.lots,
                                self.other_live(v, s),
                                true,
                                self.factors,
                            )
                            .is_some_and(|r| r.peer_cancel)
                            {
                                continue;
                            }
                        }
                        self.withdrawn[v] = None;
                        values[v] = x.maker_value(
                            self.asset,
                            v,
                            s,
                            self.quotes,
                            test,
                            d.lots,
                            self.other_live(v, s),
                            false,
                            self.factors,
                        );
                        if x.apply_actions() && values[v].is_some_and(|a| a.value_bp <= 0.) {
                            continue;
                        }
                    }
                    *choice = Some((req, test, d, score));
                    break;
                }
            }
        }
        let rank = |c: &(Request, Test, Decision, Option<Score>)| {
            (
                c.2.reduce_only,
                values[c.0.venue]
                    .filter(|_| {
                        x.apply_actions()
                            && !c.2.reduce_only
                            && values.iter().all(|z| z.is_some_and(|a| a.support >= 200))
                    })
                    .map_or(c.1.local_bp.min(c.1.hedge_bp) - c.1.buffer_bp, |a| {
                        a.value_bp
                    }),
            )
        };
        let mut swap = choices[0].as_ref().map(rank) < choices[1].as_ref().map(rank);
        // 只在同向建仓价值接近且两边都有历史时调整顺序，沿用两侧较小的基础缓冲。
        if let ([Some(a), Some(b)], [Some(pa), Some(pb)]) = (&choices, preferences) {
            let c = &x.book.spec(self.asset).expect("registered asset").contracts;
            let tolerance = c[0].maker_buffer_bp.min(c[1].maker_buffer_bp);
            if !a.2.reduce_only
                && !b.2.reduce_only
                && a.0.side == b.0.side
                && pa.0 == pb.0
                && pa.1 != pb.1
                && ((a.1.local_bp.min(a.1.hedge_bp) - a.1.buffer_bp)
                    - (b.1.local_bp.min(b.1.hedge_bp) - b.1.buffer_bp))
                    .abs()
                    <= tolerance
                && swap != (pb.1 > pa.1)
            {
                if let Some(m) = x.models.as_mut() {
                    m.stats[usize::from(pb.1 > pa.1)].priority_changes += 1;
                    if m.apply {
                        swap = pb.1 > pa.1;
                    }
                }
            }
        }
        if swap {
            choices.swap(0, 1);
        }
        let Some((mut req, t, d, score)) = choices[0] else {
            return;
        };
        let mut second =
            choices[1].filter(|(other, _, _, _)| x.trial.is_none() && other.side == req.side);
        if let Some((other, _, _, _)) = second {
            let common = if d.limited_at == Some(req.venue) {
                d.slice_lots.min(d.entry_cap_lots).min(d.depth_left)
            } else {
                d.lots
            };
            let spec = x.book.spec(self.asset).expect("registered asset");
            let step = spec.order_step(req.venue, true);
            let half = common
                .div_ceil(2)
                .div_ceil(step)
                .saturating_mul(step)
                .min(common);
            let lead = x.book.preview(Request { lots: half, ..req }).lots;
            if lead > 0
                && x.book
                    .preview(Request {
                        lots: common.saturating_sub(lead),
                        ..other
                    })
                    .lots
                    > 0
            {
                let n2 = x
                    .book
                    .preview(Request {
                        lots: common - lead,
                        ..other
                    })
                    .lots;
                let mut split = true;
                if x.apply_actions() && !d.reduce_only {
                    if let Some((_, t2, _, _)) = second {
                        let a = x.maker_value(
                            self.asset,
                            req.venue,
                            req.side,
                            self.quotes,
                            t,
                            lead,
                            n2,
                            false,
                            self.factors,
                        );
                        let b = x.maker_value(
                            self.asset,
                            other.venue,
                            other.side,
                            self.quotes,
                            t2,
                            n2,
                            lead,
                            false,
                            self.factors,
                        );
                        split = a
                            .zip(b)
                            .is_some_and(|(a, b)| a.value_bp > 0. && b.value_bp > 0.);
                    }
                }
                if split {
                    req.lots = half
                } else {
                    second = None
                }
            }
        }
        let companion = second
            .filter(|_| x.decisions())
            .map_or(0, |(other, _, _, _)| {
                x.book
                    .preview(Request {
                        lots: d.lots.saturating_sub(x.book.preview(req).lots),
                        ..other
                    })
                    .lots
            });
        let ev = if companion > 0 && !d.reduce_only {
            x.maker_value(
                self.asset,
                req.venue,
                req.side,
                self.quotes,
                t,
                x.book.preview(req).lots,
                companion,
                false,
                self.factors,
            )
            .map(|val| DecisionEvidence {
                factors: self.factors,
                maker: Some(val),
                ..Default::default()
            })
        } else {
            None
        };
        self.place(x, req, Some(t), None, score, ev);
        if let Some((mut r, _, _, _)) = second {
            if let Some(q) = self.quotes[r.venue] {
                let (t, pair) = x.pair_test(self.asset, r.venue, r.side, q, bn, 0);
                r.lots = r.lots.min(pair.signal_cap);
                if t.allowed() && r.lots > 0 {
                    // 第一家预留会改变第二家的库存门槛，即使报单量不变也要重算。
                    self.place(x, r, Some(t), None, None, None);
                }
            }
        }
    }
    fn exit_pair(&mut self, x: &mut Shared, pos: [i64; 3]) {
        let Some(local) =
            (0..BINANCE).find(|&v| pos[v] != 0 && pos[v].signum() == -pos[BINANCE].signum())
        else {
            return;
        };
        let v = if pos[local].abs() >= pos[BINANCE].abs() {
            local
        } else {
            BINANCE
        };
        let side = -pos[v].signum() as i8;
        let Some(q) = x.book.execution_top(self.asset, v) else {
            return;
        };
        if self.last_ioc[v].is_some_and(|ts| ts >= q.source_us) {
            return;
        }
        let price = if side == 1 { q.ask } else { q.bid };
        let req = request(
            self.asset,
            v,
            side,
            Purpose::PairExit,
            price,
            pos[v].unsigned_abs() as u32,
        );
        let d = x.book.preview(req);
        self.last_decision[v] = Some(d);
        if d.lots > 0
            && d.reduce_only
            && d.anchor_reduce_only
            && x.permitted(
                self.asset,
                v,
                Action::Place,
                Role::Protect,
                None,
                Reason::RiskStop.bit() | Reason::ProtectiveIoc.bit(),
            )
        {
            self.place(x, req, None, None, None, None);
        }
    }
    fn hedge(&mut self, x: &mut Shared, review: HedgeReview, n: u32) {
        let s = review.side;
        let protect = review.reason().is_some();
        // 正常周期和经济止损都只能通过 RX 配对。停机、强风控、数据故障只准真实减仓。
        let emergency = review.emergency();
        let mut best = None;
        for v in [BINANCE, 0, 1] {
            if self.slots[v].is_some()
                || (!emergency && v != BINANCE)
                || (v == BINANCE && !x.rx_hedge_allowed(self.asset, s))
            {
                continue;
            }
            let (purpose, price, test, score) = if protect {
                let Some((px, net)) = self.ioc_price(x, v, review) else {
                    continue;
                };
                (Purpose::Protect, px, None, -f64::from(s) * net)
            } else {
                let Some((q, bn)) = self.quotes[v].zip(self.quotes[BINANCE]) else {
                    continue;
                };
                let t = q.test(s, bn, x, self.asset, v);
                if t.failed & Role::Hedge.price_checks() != 0 {
                    continue;
                }
                (Purpose::Hedge, t.touch, Some(t), t.local_bp)
            };
            let r = request(self.asset, v, s, purpose, price, n);
            let d = x.book.preview(r);
            self.last_decision[v] = Some(d);
            if emergency && !d.reduce_only {
                continue;
            }
            if d.lots > 0 && best.is_none_or(|(_, _, old)| score > old) {
                let (role, bits) = if let Some(why) = review.reason() {
                    (Role::Protect, Reason::ProtectiveIoc.bit() | why.bit())
                } else {
                    (Role::Hedge, Reason::PassiveHedge.bit())
                };
                if !x.permitted(self.asset, v, Action::Place, role, None, bits) {
                    continue;
                }
                best = Some((r, test, score));
            }
        }
        if let Some((r, t, _)) = best {
            self.place(x, r, t, Some(review), None, None);
        }
    }
    pub(super) fn place(
        &mut self,
        x: &mut Shared,
        r: Request,
        test: Option<Test>,
        hedge_review: Option<HedgeReview>,
        mut execution: Option<Score>,
        mut signals: Option<DecisionEvidence>,
    ) {
        if x.broken || !x.room() || self.counter == u32::MAX {
            x.broken = true;
            return;
        }
        let v = r.venue;
        let pair = if r.purpose == Purpose::Sweep {
            let Some((q, bn)) = self.quotes[v].zip(self.quotes[BINANCE]) else {
                return;
            };
            let (_, mut pair) = x.pair_test(self.asset, v, r.side, q, bn, 0);
            let Some(t) = test.filter(|t| t.allowed()) else {
                return;
            };
            if pair.action != PairAction::Build
                || pair.open_lock.blocked()
                || signals.and_then(|a| a.sweep).is_none()
            {
                return;
            }
            pair.signal_cap = r.lots;
            pair.required_bp = t.buffer_bp;
            pair
        } else if r.purpose == Purpose::Entry {
            let Some((q, bn)) = self.quotes[v].zip(self.quotes[BINANCE]) else {
                return;
            };
            let (t, meta) = x.pair_test(self.asset, v, r.side, q, bn, 0);
            if !t.allowed() || meta.signal_cap < r.lots {
                return;
            }
            meta
        } else {
            let (positions, capacity, occupied) =
                x.book
                    .pair_budget(self.asset, v, r.side, 0, x.trial.map(|t| t.max_entry));
            let hard =
                r.purpose == Purpose::PairExit || hedge_review.is_some_and(|h| h.emergency());
            if !hard && v != BINANCE {
                return;
            }
            let action = if hard {
                PairAction::EmergencyReduce
            } else if positions[v] * i64::from(r.side) < 0 {
                PairAction::HedgeClose
            } else {
                PairAction::HedgeOpen
            };
            PairDecision {
                action,
                positions,
                capacity,
                occupied,
                utilization: (occupied as f64 / f64::from(capacity.max(1))).min(1.),
                funding_cost_bp: 0.,
                required_bp: test.map_or(0., |t| t.buffer_bp),
                signal_cap: r.lots,
                open_lock: x.risk.locks,
                spread: None,
                round_trip: None,
            }
        };
        // 同向两所拆量后深度比改变，按最终可批量再算一次，拦截不得占用 Ticket。
        if r.purpose == Purpose::Entry && x.models.is_some() {
            let d = x.book.preview(r);
            if d.lots == 0
                || (pair.round_trip.is_some_and(|r| r.applied)
                    && !(d.reduce_only && d.anchor_reduce_only))
            {
                self.last_decision[v] = Some(d);
                return;
            }
            let qty = d.base_atoms as f64 / ATOMS as f64;
            if execution.is_none_or(|s| s.qty != qty) {
                execution = test.and_then(|t| {
                    x.execution_score(
                        self.asset,
                        v,
                        r.side,
                        d.lots,
                        self.quotes,
                        self.execution_state[v],
                        t,
                        pair,
                        false,
                    )
                });
            }
            if execution.is_some_and(|s| s.applied) {
                return;
            }
        }
        if x.decisions() && r.purpose == Purpose::Entry && pair.action == PairAction::Build {
            if signals.is_none() {
                let n = x.book.preview(r).lots;
                signals = test
                    .and_then(|t| {
                        x.maker_value(
                            self.asset,
                            v,
                            r.side,
                            self.quotes,
                            t,
                            n,
                            self.other_live(v, r.side),
                            false,
                            self.factors,
                        )
                    })
                    .map(|val| DecisionEvidence {
                        factors: self.factors,
                        maker: Some(val),
                        ..Default::default()
                    });
            }
            if x.apply_actions()
                && signals
                    .and_then(|s| s.maker)
                    .is_some_and(|v| v.value_bp <= 0.)
            {
                return;
            }
        }
        if signals.is_none() && x.decisions() {
            signals = Some(DecisionEvidence {
                factors: self.factors,
                ..Default::default()
            });
        }
        let through = signals.and_then(|s| s.through);
        let parent = signals
            .and_then(|s| s.parent_decision)
            .and_then(|decision| {
                (0..BINANCE)
                    .find(|&i| {
                        self.slots[i].as_ref().is_some_and(|o| {
                            o.link.effective().decision == decision
                                && (o.stage == Stage::Live
                                    || (through.is_some() && o.stage == Stage::Cancelling))
                                && o.filled == 0
                                && o.side == -r.side
                        })
                    })
                    .map(|i| (i, decision))
            });
        if r.purpose == Purpose::PreHedge
            && (parent.is_none()
                || x.risk.locks.blocked()
                || (through.is_none()
                    && signals
                        .and_then(|s| s.fifo)
                        .is_none_or(|f| !f.allow || !f.size.matches(r))))
        {
            return;
        }
        let (d, ticket) = x.book.reserve(r);
        self.last_decision[v] = Some(d);
        let Some(ticket) = ticket else { return };
        if d.rx_small_ioc {
            if let Some(m) = &mut x.models {
                m.actions.rx_small_ioc_sent += 1;
            }
        }
        if r.purpose == Purpose::Entry && d.portfolio_net_lots != 0 {
            if let Some(t) = &mut x.trial {
                t.residual.carry_orders[v] += 1;
            }
        }
        self.counter += 1;
        x.seq += 1;
        let id = (i64::from(self.id) << 32) | i64::from(self.counter);
        let (role, action_reason) = match r.purpose {
            Purpose::Entry => (Role::Entry, Reason::EntryEdge),
            Purpose::Sweep => (Role::Entry, Reason::TakerFirst),
            Purpose::PreHedge if through.is_some() => (Role::Hedge, Reason::PriceThrough),
            Purpose::PreHedge => (Role::Hedge, Reason::EarlyMaker),
            Purpose::Hedge => (Role::Hedge, Reason::PassiveHedge),
            Purpose::Protect | Purpose::PairExit => (Role::Protect, Reason::ProtectiveIoc),
        };
        let primary = if r.purpose == Purpose::PairExit {
            Reason::RiskStop
        } else {
            hedge_review
                .and_then(HedgeReview::reason)
                .unwrap_or(action_reason)
        };
        let key = Key {
            action: Action::Place,
            venue: v as u8,
            side: r.side,
            role,
            run: x.run,
            decision: x.seq,
            order: id as u64,
            opened_by: x.seq,
            time_us: x.now,
            version: 1,
            asset: self.asset as u16,
            primary,
            source: if x.trial.is_some_and(|b| b.live) {
                3
            } else {
                2
            },
            reasons: primary.bit() | action_reason.bit(),
            revision: x.revision,
        };
        let Ok(link) = OrderLink::open(key, r.price) else {
            x.broken = true;
            return;
        };
        let side = if r.side == 1 { Side::Buy } else { Side::Sell };
        let is_ioc = role == Role::Protect || r.purpose == Purpose::Sweep;
        let mut o = Order::new(
            VENUES[v],
            id,
            OrderType::Limit,
            self.order_symbol(v).to_owned(),
            side,
            d.native_atoms as f64 / ATOMS as f64,
            r.price,
            d.reduce_only,
            d.base_atoms as f64 / d.native_atoms as f64,
            Some(BinanceAccountMode::Unified),
            !is_ioc,
        );
        o.set_quantity_qv(OrderQuantizedValue::new(d.native_atoms, -8, 1));
        x.orders.insert(o);
        // 只有实际的限价挂单可排队，IOC 不参加队列估计。
        let queue = self.quotes[v]
            .filter(|_| !is_ioc)
            .and_then(|q| QueueL1::join(r.price, q.level(r.side).1, q.top.source_us));
        if v < BINANCE && !is_ioc {
            self.entry_buffers[v].start(x.now, r.price, r.side, self.quotes[v].map(|q| q.top));
        }
        if role == Role::Protect {
            self.last_ioc[v] = x.book.execution_top(self.asset, v).map(|q| q.source_us);
        }
        self.slots[v] = Some(Working {
            is_ioc,
            fifo: None,
            passage: Default::default(),
            parent,
            started_us: x.now,
            last_peer_us: 0,
            id,
            side: r.side,
            stage: Stage::New,
            role,
            link,
            pair,
            ticket,
            desired: r.price,
            sent_us: x.now,
            next_query_us: 0,
            rate_deferred: false,
            lots: d.lots,
            filled: 0,
            exchange_id: None,
            queue,
        });
        x.emit(Intent {
            key,
            price: r.price,
            remaining: d.lots,
            pair,
            sizing: d,
            test,
            queue,
            hedge_review,
            signals,
            execution,
        });
    }
}
