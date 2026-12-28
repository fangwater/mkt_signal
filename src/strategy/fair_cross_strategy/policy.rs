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
        let exposure = self.review_exposure(x, net);
        for o in self.slots.iter_mut().flatten() {
            // IOC 即使收到 Live 也必须等终态，超时只能查单，严禁重复对冲。
            let awaiting =
                o.stage != Stage::Reconcile && (o.stage != Stage::Live || o.role == Role::Protect);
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
            if !protect && self.slots.iter().flatten().any(|o| o.role == Role::Protect) {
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
                    && matches!(o.stage, Stage::Live | Stage::New)
            })
        {
            self.enter(x);
        }
    }

    fn review(&mut self, x: &mut Shared, v: usize, fresh: bool, exposure: Option<HedgeReview>) {
        let Some(o) = self.slots[v].as_mut() else {
            return;
        };
        if o.stage != Stage::Live || o.role == Role::Protect {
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
        let mut constraints = 0;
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
        });
    }

    fn enter(&mut self, x: &mut Shared) {
        if x.trial.is_some() && x.orders.active_orders().next().is_some() {
            return;
        }
        let Some(bn) = self.quotes[BINANCE] else {
            return;
        };
        let fixed = self.slots.iter().flatten().next().map(|o| o.side);
        let carry = x.book.accumulating(self.asset);
        let pos = x.book.positions(self.asset).expect("registered asset");
        let mut choices = [None; 2];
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
                    *choice = Some((req, test, d));
                    break;
                }
            }
        }
        let rank = |c: &(Request, Test, Decision)| {
            (
                c.2.reduce_only,
                c.1.local_bp.min(c.1.hedge_bp) - c.1.buffer_bp,
            )
        };
        if choices[0].as_ref().map(rank) < choices[1].as_ref().map(rank) {
            choices.swap(0, 1);
        }
        let Some((mut req, t, d)) = choices[0] else {
            return;
        };
        let second = choices[1].filter(|(other, _, _)| x.trial.is_none() && other.side == req.side);
        if let Some((other, _, _)) = second {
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
                req.lots = half;
            }
        }
        self.place(x, req, Some(t), None);
        if let Some((mut r, _, _)) = second {
            if let Some(q) = self.quotes[r.venue] {
                let (t, pair) = x.pair_test(self.asset, r.venue, r.side, q, bn, 0);
                r.lots = r.lots.min(pair.signal_cap);
                if t.allowed() && r.lots > 0 {
                    self.place(x, r, Some(t), None);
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
            self.place(x, req, None, None);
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
            self.place(x, r, t, Some(review));
        }
    }
    fn place(
        &mut self,
        x: &mut Shared,
        r: Request,
        test: Option<Test>,
        hedge_review: Option<HedgeReview>,
    ) {
        if x.broken || !x.room() || self.counter == u32::MAX {
            x.broken = true;
            return;
        }
        let v = r.venue;
        let pair = if r.purpose == Purpose::Entry {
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
            }
        };
        let (d, ticket) = x.book.reserve(r);
        self.last_decision[v] = Some(d);
        let Some(ticket) = ticket else { return };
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
            role != Role::Protect,
        );
        o.set_quantity_qv(OrderQuantizedValue::new(d.native_atoms, -8, 1));
        x.orders.insert(o);
        // 只有实际的限价挂单可排队，IOC 不参加队列估计。
        let queue = self.quotes[v]
            .filter(|_| role != Role::Protect)
            .and_then(|q| QueueL1::join(r.price, q.level(r.side).1, q.top.source_us));
        if role == Role::Protect {
            self.last_ioc[v] = x.book.execution_top(self.asset, v).map(|q| q.source_us);
        }
        self.slots[v] = Some(Working {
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
        });
    }
}
