use super::*;
use order_common::TradeRequestType as Kind;
use symbol_utils::Exchange;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum UpdateSource {
    Private,
    Amendment,
    Query,
}

fn transport_route(v: usize) -> (Exchange, [Kind; 3]) {
    [
        (
            Exchange::Bitget,
            [
                Kind::BitgetNewUMOrder,
                Kind::BitgetModifyUMOrder,
                Kind::BitgetCancelUMOrder,
            ],
        ),
        (
            Exchange::Gate,
            [
                Kind::GateFuturesNewOrder,
                Kind::GateFuturesModifyOrder,
                Kind::GateFuturesCancelOrder,
            ],
        ),
        (
            Exchange::Binance,
            [
                Kind::BinanceNewUMOrder,
                Kind::BinanceModifyUMOrder,
                Kind::BinanceCancelUMOrder,
            ],
        ),
    ][v]
}

/// 只在订单已离开 OrderManager 时倒查，常规私报无额外搜索、分配或锁。
#[derive(Clone, Copy)]
pub(super) struct Terminal {
    id: i64,
    pub(super) exchange_id: i64,
    pub(super) venue: usize,
    asset: usize,
    side: Side,
    pub(super) quantity: f64,
    pub(super) filled: f64,
    cancel_resolved: bool,
}

impl FairPortfolio {
    pub(super) fn closed(&self, id: i64) -> Option<Terminal> {
        self.0
            .borrow()
            .closed
            .iter()
            .rev()
            .find(|c| c.id == id)
            .copied()
    }

    pub fn closed_private_matches(&self, u: &dyn OrderUpdate) -> bool {
        let Some(c) = self.closed(u.client_order_id()) else {
            return false;
        };
        let x = self.0.borrow();
        let Some(spec) = x.book.spec(c.asset) else {
            return false;
        };
        let native = if c.venue == fair_cross::sizing::GATE {
            fair_cross::sizing::gate_symbol_matches(&spec.symbol, u.symbol())
        } else {
            spec.symbol == u.symbol()
        };
        let n = u.cumulative_filled_quantity();
        native
            && u.trading_venue() == VENUES[c.venue]
            && u.order_id() == c.exchange_id
            && u.side() == c.side
            && u.order_type() == OrderType::Limit
            && u.quantity() == c.quantity
            && n.is_finite()
            && n >= 0.0
            && if u.status().is_finished() {
                n == c.filled && (u.status() == OrderStatus::Filled) == (n == c.quantity)
            } else {
                u.status().is_active() && n <= c.filled
            }
    }

    pub fn closed_transport_matches(&self, r: &dyn TradeEngineResponse) -> bool {
        let Some(c) = self.closed(r.client_order_id()) else {
            return false;
        };
        let (venue, types) = transport_route(c.venue);
        r.exchange() == venue as u32
            && types.iter().any(|t| *t as u32 == r.req_type())
            && r.order_id().is_none_or(|id| id == c.exchange_id)
    }

    /// 撤单请求的结果未知不改变先到的订单终态。限已发撤的同一单，不能据此推断成交。
    pub fn confirmed_cancel_race(&self, venue: usize, r: &dyn TradeEngineResponse) -> bool {
        let code = r.error_code();
        let (exchange, kind, matched) = match venue {
            fair_cross::sizing::BITGET => {
                (Exchange::Bitget, Kind::BitgetCancelUMOrder, code == 25204)
            }
            BINANCE => (
                Exchange::Binance,
                Kind::BinanceCancelUMOrder,
                code == order_common::trade_error_code::ACTION_RESULT_UNKNOWN
                    || order_common::trade_error_code::rapidx::cancel_needs_lifecycle(code),
            ),
            _ => return false,
        };
        if r.req_type() != kind as u32 || r.exchange() != exchange as u32 || !matched {
            return false;
        }
        self.closed(r.client_order_id()).is_some_and(|c| {
            c.venue == venue
                && c.cancel_resolved
                && r.order_id().is_none_or(|id| id == c.exchange_id)
        })
    }
}

impl FairCrossStrategy {
    /// ACK 不能替代累计成交私报。按场所和当前动作核验，晚到的旧 ACK 不覆盖新版本。
    pub(super) fn on_transport(&mut self, r: &dyn TradeEngineResponse) {
        let id = r.client_order_id();
        let Some((v, o)) = self
            .slots
            .iter()
            .enumerate()
            .find_map(|(v, slot)| slot.as_ref().filter(|o| o.id == id).map(|o| (v, o)))
        else {
            return;
        };
        let Some(key) = o.link.pending_key() else {
            return;
        };
        let (exchange, types) = transport_route(v);
        let i = match key.action {
            Action::Place => 0,
            Action::Amend => 1,
            Action::Cancel => 2,
            _ => return,
        };
        if r.exchange() != exchange as u32 || r.req_type() != types[i] as u32 {
            return;
        }
        // 异步受理等待私报。失败、互相矛盾的订单号或结果不明必须对账，保留原有额度。
        if !r.is_request_success() || o.exchange_id.zip(r.order_id()).is_some_and(|(a, b)| a != b) {
            self.quarantine(id);
        }
    }

    pub(super) fn quarantine(&mut self, id: i64) {
        if let Some(o) = self
            .slots
            .iter_mut()
            .flatten()
            .find(|o| o.id == id && o.stage != Stage::Reconcile)
        {
            o.stage = Stage::Reconcile;
            o.next_query_us = 0;
            self.portfolio.0.borrow_mut().unresolved += 1;
        }
    }

    /// 处理普通私报与明确查单结果。TradeLite 没有累计水位，不能再次改变持仓。
    pub(super) fn on_update(&mut self, u: &dyn OrderUpdate, source: UpdateSource) -> bool {
        let reconciled = source != UpdateSource::Private;
        let Some(v) = self
            .slots
            .iter()
            .position(|s| s.as_ref().is_some_and(|o| o.id == u.client_order_id()))
        else {
            return false;
        };
        let shared = self.portfolio.clone();
        let mut x = shared.0.borrow_mut();
        let Some(o) = self.slots[v].as_mut() else {
            return false;
        };
        let spec = x.book.spec(self.asset).expect("registered symbol");
        let contract = spec.contracts[v];
        let unit = contract.native_atoms_per_lot as f64 / ATOMS as f64;
        // 先按该所原生最小成交步长验证，再转换为整数记账格。绝不凑整成可报的对冲单。
        let cumulative = u.cumulative_filled_quantity() / unit;
        let filled = cumulative.round() as u32;
        let status = u.status();
        let done = status.is_finished();
        // RapidX 的逐笔成交可先于订单终态送达。OrderStream 在两者之间将成交标为
        // PARTIALLY_FILLED，即使累计量已满。只确认数量，保留订单归属到明确终态。
        let rx_waiting_terminal =
            v == BINANCE && status == OrderStatus::PartiallyFilled && filled == o.lots;
        let matches_symbol = if v == fair_cross::sizing::GATE {
            fair_cross::sizing::gate_symbol_matches(&self.symbol, u.symbol())
        } else {
            u.symbol() == self.symbol
        };
        if !matches_symbol
            || u.trading_venue() != VENUES[v]
            || u.order_id() <= 0
            || o.exchange_id.is_some_and(|id| id != u.order_id())
            || u.side() != if o.side == 1 { Side::Buy } else { Side::Sell }
            || u.order_type() != OrderType::Limit
            || !u.quantity().is_finite()
            || (u.quantity() / unit - f64::from(o.lots)).abs() > 1e-6
            || !cumulative.is_finite()
            || cumulative < 0.
            || (cumulative - f64::from(filled)).abs() > 1e-6
            || filled % contract.step_lots() != 0
            || filled > o.lots
            || (!rx_waiting_terminal && (status == OrderStatus::Filled) != (filled == o.lots))
            || (status == OrderStatus::New && filled > 0)
            || (status == OrderStatus::PartiallyFilled && filled == 0)
            || (!done && u.price() != o.link.price() && u.price() != o.desired)
        {
            x.broken = true;
            return false;
        }
        if filled < o.filled {
            if done || reconciled {
                x.broken = true;
            }
            return false;
        }
        let pending = matches!(o.stage, Stage::Cancelling | Stage::Reconcile)
            || (o.stage == Stage::Amending && u.price() == o.link.price());
        let ack = if done {
            Ack::Done
        } else if rx_waiting_terminal || (pending && !reconciled) {
            Ack::Pending
        } else {
            Ack::Live(u.price())
        };
        let cancel_pending = o
            .link
            .pending_key()
            .is_some_and(|k| k.action == Action::Cancel);
        let delta = filled > o.filled;
        let Ok(receipt) = o.link.report(ack, delta) else {
            x.broken = true;
            return false;
        };
        if !x.book.report(&mut o.ticket, filled, done) {
            x.broken = true;
            return false;
        }
        if delta {
            self.last_fill_key = receipt.price_key;
            if o.role == Role::Entry && o.is_ioc {
                self.force_rx = true;
            }
            if o.parent.is_some()
                && x.book
                    .positions(self.asset)
                    .is_some_and(|p| p[0] == 0 && p[1] == 0)
            {
                self.force_rx = true;
                if let Some(m) = x.models.as_mut() {
                    m.actions.early_rx_first += 1;
                }
            }
            if x.models.is_some() {
                let pos = x.book.positions(self.asset).expect("registered asset");
                let c = x.book.spec(self.asset).expect("registered asset").contracts[v];
                let fee = if o.is_ioc {
                    c.taker_fee_bp
                } else {
                    c.maker_fee_bp
                };
                // 仅按本次累计成交增量入账，改单竞态缺唯一版本时禁用成本判定。
                let fill = receipt.price_key.map(|_| (o.link.price(), fee));
                let lots = i64::from(filled - o.filled) * i64::from(o.side);
                x.models.as_mut().unwrap().costs[self.asset].update(v, lots, pos, fill);
            }
            // 单一卫星腿的 PostOnly 成交以成交回报对应限价作保守边界。
            // 无法唯一确认版本时保留常规对冲逻辑，不估算可锁定收益。
            if o.role == Role::Entry && !o.is_ioc && x.trial.is_some() {
                let cost = o.pair.funding_cost_bp.max(0.);
                self.paired_cost = receipt.price_key.and_then(|_| {
                    hedge::EntryBound::merge(self.paired_cost, v, o.side, u.price(), cost)
                });
            }
        }
        if ack != Ack::Pending && o.stage == Stage::Reconcile {
            x.unresolved -= 1;
        }
        if rx_waiting_terminal && o.stage != Stage::Reconcile {
            o.stage = Stage::Reconcile;
            o.next_query_us = x.now.saturating_add(x.ack_us);
            x.unresolved += 1;
        }
        o.exchange_id = Some(u.order_id());
        o.filled = filled;
        if let Ack::Live(price) = ack {
            if receipt.before.number != receipt.effective.number {
                o.queue = self.quotes[v].and_then(|q| {
                    let (px, sz) = q.level(o.side);
                    (px == price)
                        .then(|| QueueL1::join(px, sz, q.top.source_us))
                        .flatten()
                });
            }
            let new_version =
                o.stage == Stage::New || receipt.before.number != receipt.effective.number;
            if !o.is_ioc && new_version {
                let now = x.now;
                if x.decisions() {
                    o.started_us = now;
                    o.passage = through::Passage::accepted(now);
                    o.last_peer_us = 0;
                }
                o.fifo = None;
                // 只有私报 New 和已确认改价能定位入队。查单快照和部分成交不提供此时间。
                if v < BINANCE
                    && source != UpdateSource::Query
                    && o.stage != Stage::Reconcile
                    && o.filled == 0
                    && status == OrderStatus::New
                {
                    let buffer = &mut self.entry_buffers[v];
                    let state = buffer.confirm(u.event_time(), now);
                    self.entry_windows[v] = buffer.window().map(|w| QueueWindow::new(o, w));
                    o.queue = state.as_ref().ok().map(|(_, book)| *book);
                    if x.decisions() && o.pair.action == PairAction::Build {
                        let stats = &mut x.models.as_mut().unwrap().actions;
                        match state {
                            Ok((fifo, _)) => {
                                stats.fifo_entered[v] += 1;
                                o.fifo = Some(fifo);
                                if fifo.traded > 0. {
                                    let unit = x.book.spec(self.asset).unwrap().base_atoms_per_lot
                                        as f64
                                        / ATOMS as f64;
                                    // 收报时只生成一次观察，不在过去的逐笔时间补发动作。
                                    x.record_fill_check(
                                        self.asset,
                                        v,
                                        o,
                                        now,
                                        unit * f64::from(o.lots),
                                    );
                                }
                            }
                            Err(e) => {
                                stats.fifo_unresolved[v] += 1;
                                stats.fifo_overflow[v] +=
                                    u64::from(e == fair_cross::queue::EntryError::Overflow);
                            }
                        }
                    }
                }
            }
            o.desired = price;
            o.stage = Stage::Live;
            if reconciled {
                o.sent_us = x.now;
            }
        }
        if !x.orders.apply_remote_update(o.id, |actual| {
            actual.set_exchange_order_id(u.order_id());
            actual.price = o.link.price();
            actual.cumulative_filled_quantity = u.cumulative_filled_quantity();
            actual.status = if status == OrderStatus::Filled {
                OrderExecutionStatus::Filled
            } else if done {
                OrderExecutionStatus::Cancelled
            } else {
                OrderExecutionStatus::Create
            };
        }) {
            x.broken = true;
            return false;
        }
        if done {
            if x.closed.len() == x.closed.capacity() {
                x.closed.pop_front();
            }
            x.closed.push_back(Terminal {
                id: o.id,
                cancel_resolved: cancel_pending
                    && matches!(status, OrderStatus::Filled | OrderStatus::Canceled),
                exchange_id: u.order_id(),
                venue: v,
                asset: self.asset,
                side: u.side(),
                quantity: u.quantity(),
                filled: u.cumulative_filled_quantity(),
            });
            x.orders.remove(o.id);
            self.slots[v] = None;
        }
        self.evaluate(&mut x, false);
        true
    }
}
