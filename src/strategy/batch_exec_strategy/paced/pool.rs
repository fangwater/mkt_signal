//! A pooled child has a single transport owner (order id, watchdog, cancel and
//! uniform report) and one *local* batch reservation per parent. All callbacks
//! run on the same executor. Never borrow the strategy registry across dispatch.
use super::*;
use crate::pre_trade::paced_journal::Journal;
use crate::pre_trade::reduce_only_lock::{exec_child_decision, ReduceOnlyDecision};
use crate::strategy::StrategyManager;
use persist_common::paced::{Leg, Partition, PREFIX};
use std::{
    cell::{Cell, RefCell},
    rc::{Rc, Weak},
};

struct Shared {
    registry: Weak<RefCell<StrategyManager>>,
    plan: Partition,
    ids: Vec<i32>, // first id is the transport, in frozen leg order
    unit: f64,     // base per lot, or face per lot for inverse
    progress: Cell<i64>,
    cancel: Cell<bool>,
    orphan: Cell<bool>,
    invalid: Cell<bool>,
}
#[derive(Default)]
pub(in crate::strategy::batch_exec_strategy) struct PoolState {
    journal: Option<Journal>,
    held: bool,
    live: BTreeMap<i64, (u64, Rc<Shared>)>,
}
impl PoolState {
    pub(in crate::strategy::batch_exec_strategy) fn has_reservation(&self, order: i64) -> bool {
        self.live.contains_key(&order)
    }

    pub(in crate::strategy::batch_exec_strategy) fn blocked(&self) -> bool {
        self.held
            || self.journal.as_ref().is_some_and(|j| j.borrow().failed)
            || self
                .live
                .values()
                .any(|(_, s)| s.orphan.get() || s.invalid.get() || s.cancel.get())
    }
    pub(in crate::strategy::batch_exec_strategy) fn invalid(&self, order: i64) -> bool {
        self.live.get(&order).is_some_and(|(_, s)| s.invalid.get())
    }
    pub(in crate::strategy::batch_exec_strategy) fn active(&self) -> bool {
        !self.live.is_empty()
    }
}
impl BatchExecStrategy {
    pub(crate) fn set_paced_gate(&mut self, journal: Journal, held: bool) {
        self.pool.journal = Some(journal);
        self.pool.held = held;
    }
    pub(crate) fn is_paced(&self) -> bool {
        self.config.algorithm == ExecAlgorithm::PacedTwap
    }
    pub(crate) fn paced_wait_limit(&self) -> Option<i64> {
        if !self.is_paced() {
            return None;
        }
        let (start, target) = if let Some(t) = &self.pending_target {
            (t.generation_time, t.target)
        } else {
            let t = self.active_target.as_ref()?;
            (t.generation_time, t.target)
        };
        if self
            .virtual_position_qty()
            .is_some_and(|p| (target.qty - p).abs() <= QTY_EPS)
        {
            return None;
        }
        Some(if target.uses_taker_only() || target.clear {
            start
        } else {
            start
                .saturating_add(i64::from(self.config.twap_minutes) * MINUTE_US)
                .saturating_sub(RELEASE_US)
        })
    }
    pub(crate) fn paced_held(&self) -> bool {
        self.is_paced() && self.pool.blocked()
    }
    pub(in crate::strategy::batch_exec_strategy) fn shared_live_qty(&self) -> f64 {
        self.pool
            .live
            .values()
            .filter_map(|(seq, _)| self.batches.get(seq))
            .map(|b| signed_qty_from_side(b.side, b.remaining_base_qty))
            .sum()
    }
    pub(crate) fn paced_reserved(&self) -> f64 {
        if self.is_paced() || self.pool.active() {
            self.committed_batch_signed_qty()
        } else {
            0.
        }
    }
    pub(crate) fn free_cross_gap(&self, gap: f64) -> f64 {
        let reserved = self.paced_reserved();
        if reserved.abs() <= QTY_EPS {
            return gap;
        }
        if gap.signum() != reserved.signum() {
            return 0.;
        }
        (gap.abs() - reserved.abs()).max(0.).copysign(gap)
    }
    pub(crate) fn cancel_paced_reservations(&mut self, mut quantity: f64) {
        let ids: Vec<_> = self
            .batches
            .iter()
            .rev()
            .map(|(&seq, b)| (seq, b.remaining_base_qty))
            .collect();
        for (seq, qty) in ids {
            if quantity <= QTY_EPS {
                break;
            }
            self.begin_cancel_batch(seq, BatchPhase::CancellingForTarget);
            quantity -= qty;
        }
    }
    fn pool_leg(&self, lots: i64) -> Option<Leg> {
        let t = self.active_target.as_ref()?;
        if self
            .strategy_name
            .eq_ignore_ascii_case(BATCH_EXEC_POSITION_CLOSE_STRATEGY_NAME)
            || t.from_key != format!("batch_exec:{}", self.strategy_name).as_bytes()
        {
            return None;
        }
        Some(Leg(
            String::from_utf8(t.from_key.clone()).ok()?,
            t.generation_time,
            lots,
            0,
        ))
    }
    fn peer_offer(
        &mut self,
        leader: &Self,
        now: i64,
        quote: Quote,
        leader_offer: Offer,
    ) -> Option<Offer> {
        if !self.is_paced()
            || self.exec_venue != leader.exec_venue
            || self.symbol != leader.symbol
            || !self.alive_flag
            || self.pending_target.is_some()
            || self.config_transition_in_progress
            || self.borrow_unavailable()
            || !self.orphaned_child_orders.is_empty()
            || !self.position_allocation_ready()
            || self.pool.blocked()
            || !Rc::ptr_eq(self.pool.journal.as_ref()?, leader.pool.journal.as_ref()?)
            || (self.next_batch_at_us > now && self.next_batch_at_us != i64::MAX)
        {
            return None;
        }
        if self.exec_venue.is_inverse_futures() {
            self.revalue_inverse_orders(self.mark_price()?, now);
        }
        let target = self.active_target.as_ref()?.target;
        let delta = target.qty - self.virtual_position_qty()?;
        let price =
            self.inverse_reference_price
                .unwrap_or(if delta > 0. { quote.bid } else { quote.ask });
        if delta.abs() * price <= target.tolerance_usdt(self.config.target_tolerance_usdt)
            || (delta > 0.) != (leader_offer.side == Side::Buy)
        {
            return None;
        }
        let offer = self.paced_offer(now, quote, target.qty)?;
        (offer.side == leader_offer.side
            && offer.taking == leader_offer.taking
            && offer.lot == leader_offer.lot
            && offer.lots >= offer.minimum)
            .then_some(offer)
    }
    pub(super) fn try_pool(&mut self, now: i64, quote: Quote, offer: Offer) -> bool {
        let Some(first) = self.pool_leg(offer.lots) else {
            return false;
        };
        if self.pool.journal.is_none() || offer.lots >= offer.maximum {
            return false;
        }
        let Some(registry) = MonitorChannel::try_strategy_mgr() else {
            return false;
        };
        let mut peers = Vec::new();
        registry
            .borrow()
            .copy_ids_for_normalized_symbol_into(&self.symbol, &mut peers);
        if peers.is_empty() {
            return false;
        }
        let cap = match exec_child_decision(self.exec_venue, &self.symbol, offer.side) {
            ReduceOnlyDecision::Hold { .. } => return false,
            ReduceOnlyDecision::Normal => offer.maximum,
            ReduceOnlyDecision::ReduceOnly { max_base, .. } => {
                offer.maximum.min(floor_lots(max_base, offer.lot))
            }
        };
        let mut plan = Partition(vec![first]);
        let mut ids = vec![self.strategy_id];
        let mut retries = vec![offer.retry];
        for id in peers {
            if plan.total() >= cap {
                break;
            }
            // Remove before any price/risk lookups, as on the ordinary clock.
            let Some(mut strategy) = registry.borrow_mut().take(id) else {
                continue;
            };
            let candidate = strategy.as_any_mut().downcast_mut::<Self>().and_then(|p| {
                let o = p.peer_offer(self, now, quote, offer)?;
                if o.lots > cap - plan.total() {
                    return None;
                }
                Some((p.pool_leg(o.lots)?, o.retry))
            });
            registry.borrow_mut().insert(strategy);
            let Some((leg, retry)) = candidate else {
                continue;
            };
            plan.0.push(leg);
            if plan.validate().is_err() || plan.fill_key(0, plan.total()).is_err() {
                plan.0.pop();
                break;
            }
            ids.push(id);
            retries.push(retry);
        }
        if ids.len() < 2 {
            return false;
        }
        let Ok(key) = plan.key() else {
            return false;
        };
        let unit = offer.lot * self.inverse_reference_price.unwrap_or(1.);
        let last_send = self.paced.schedule.as_ref().and_then(|s| s.last_maker_send);
        let seq = self.send_paced_batch(
            now,
            offer.side,
            plan.total() as f64 * offer.lot,
            offer.taking,
            Some(key),
        );
        if offer.retry.is_some() {
            if let Some(s) = &mut self.paced.schedule {
                s.last_maker_send = last_send;
            }
        }
        let Some(template) = self.batches.get(&seq) else {
            return true;
        };
        let Some(&order) = template.child_order_ids.first() else {
            return true;
        };
        let shared = Rc::new(Shared {
            registry: Rc::downgrade(&registry),
            plan,
            ids,
            unit,
            progress: Cell::new(0),
            cancel: Cell::new(false),
            orphan: Cell::new(false),
            invalid: Cell::new(false),
        });
        self.install_shared(
            &mut registry.borrow_mut(),
            shared,
            &retries,
            now,
            seq,
            order,
        );
        true
    }
    fn install_shared(
        &mut self,
        mgr: &mut StrategyManager,
        shared: Rc<Shared>,
        retries: &[Option<u64>],
        now: i64,
        seq: u64,
        order: i64,
    ) {
        let template = self.batches[&seq].clone();
        for (i, &id) in shared.ids.iter().enumerate() {
            let parent = if i == 0 {
                &mut *self
            } else {
                mgr.batch_mut(id).expect("synchronous reservation owner")
            };
            if let Some(retry) = retries[i] {
                parent.batches.remove(&retry);
            }
            let local_seq = if i == 0 { seq } else { parent.next_batch_seq() };
            let mut batch = template.clone();
            let leg = &shared.plan.0[i];
            batch.from_key = leg.0.as_bytes().to_vec();
            batch.target_generation = leg.1;
            batch.remaining_base_qty =
                leg.2 as f64 * shared.unit / parent.inverse_reference_price.unwrap_or(1.);
            for qty in batch.remaining_qty_by_level.values_mut() {
                *qty = batch.remaining_base_qty;
            }
            parent.completion_reason = None;
            parent.batches.insert(local_seq, batch);
            parent.pool.live.insert(order, (local_seq, shared.clone()));
            if !template.use_taker && retries[i].is_none() {
                if let Some(s) = &mut parent.paced.schedule {
                    s.last_maker_send = Some(now);
                }
            }
            if i > 0 {
                parent.next_batch_at_us =
                    now.saturating_add(i64::from(parent.config.batch_interval_ms) * 1000);
            }
        }
    }
    pub(in crate::strategy::batch_exec_strategy) fn prepare_pool(
        &mut self,
        order: i64,
        key: &[u8],
        plan: &BatchChildOrderPlan,
        step: f64,
        quote_ts: i64,
    ) -> bool {
        if !key.starts_with(PREFIX) {
            return true;
        }
        let Some(journal) = &self.pool.journal else {
            return false;
        };
        let Ok(owners) = Partition::parse(key) else {
            return false;
        };
        let lots = owners.total();
        if owners.lots(plan.qty_venue, lots as f64 * step).ok() != Some(lots) {
            return false;
        }
        let unit = signed_qty_from_side(
            plan.side,
            step * plan.qty_multiplier * self.inverse_reference_price.unwrap_or(1.),
        );
        let mut journal = journal.borrow_mut();
        if let Err(e) = journal.prepare(order, &self.symbol, owners, unit) {
            journal.failed = true;
            log::error!("paced order not dispatched: {e:#}");
            return false;
        }
        // A slow durable write cannot turn an expired maker or stale quote
        // into a new reservation. No exchange request has been made yet.
        let now = get_timestamp_us();
        if now.saturating_sub(quote_ts) > MAX_QUOTE_AGE_US
            || (plan.order_type.is_limit() && self.paced_deadline().is_none_or(|end| end <= now))
        {
            journal.finish(order);
            return false;
        }
        true
    }
    pub(in crate::strategy::batch_exec_strategy) fn finish_manifest(&self, order: i64) {
        if let Some(j) = &self.pool.journal {
            j.borrow_mut().finish(order);
        }
    }
    pub(in crate::strategy::batch_exec_strategy) fn peer_cancel(&self, order: i64) -> bool {
        let Some((_, s)) = self.pool.live.get(&order) else {
            return false;
        };
        s.cancel.set(true);
        self.strategy_id != s.ids[0] || s.orphan.get()
    }
    pub(in crate::strategy::batch_exec_strategy) fn poll_peer_cancel(&mut self) {
        if self.pool.live.is_empty() {
            return;
        }
        let requests: Vec<_> = self
            .pool
            .live
            .values()
            .filter_map(|(seq, s)| {
                (s.ids[0] == self.strategy_id
                    && s.cancel.get()
                    && !s.orphan.get()
                    && self
                        .batches
                        .get(seq)
                        .is_some_and(|b| b.phase == BatchPhase::Live))
                .then_some(*seq)
            })
            .collect();
        for seq in requests {
            self.begin_cancel_batch(seq, BatchPhase::CancellingForTarget);
        }
    }
    pub(in crate::strategy::batch_exec_strategy) fn pool_orphan(&self, order: i64) {
        if let Some((_, s)) = self.pool.live.get(&order) {
            s.orphan.set(true);
        }
    }
    pub(in crate::strategy::batch_exec_strategy) fn shared_progress(
        &mut self,
        order: i64,
        qty: f64,
        total: f64,
        level: u32,
    ) -> bool {
        let Some((_, s)) = self.pool.live.get(&order).cloned() else {
            return false;
        };
        if s.invalid.get() {
            return true;
        }
        let mut update = || -> anyhow::Result<()> {
            let next = s.plan.lots(qty, total)?;
            let prev = s.progress.get();
            if next <= prev {
                return Ok(());
            }
            let registry = s
                .registry
                .upgrade()
                .ok_or_else(|| anyhow::anyhow!("no strategy registry"))?;
            let mut mgr = registry.try_borrow_mut()?;
            anyhow::ensure!(s.ids[0] == self.strategy_id, "wrong paced transport");
            for (&id, leg) in s.ids.iter().zip(&s.plan.0) {
                let p = if id == self.strategy_id {
                    &*self
                } else {
                    mgr.get(id)
                        .and_then(|p| p.as_any().downcast_ref::<Self>())
                        .ok_or_else(|| anyhow::anyhow!("missing paced participant {id}"))?
                };
                let valid = p.pool.live.get(&order).is_some_and(|(seq, shared)| {
                    Rc::ptr_eq(shared, &s)
                        && p.batches.get(seq).is_some_and(|b| {
                            b.target_generation == leg.1 && b.from_key == leg.0.as_bytes()
                        })
                });
                anyhow::ensure!(
                    valid
                        && p.virtual_position_qty.is_some()
                        && (!p.exec_venue.is_inverse_futures()
                            || p.inverse_position_notional.is_some()),
                    "invalid paced reservation {id}"
                );
            }
            let before = s.plan.cumulative(prev);
            let after = s.plan.cumulative(next);
            for (i, &id) in s.ids.iter().enumerate() {
                let p = if i == 0 {
                    &mut *self
                } else {
                    mgr.batch_mut(id).expect("checked participant")
                };
                let seq = p.pool.live[&order].0;
                let amount = (after[i] - before[i]) as f64 * s.unit;
                let side = p.batches[&seq].side;
                p.book_inverse_fill(side, amount);
                p.apply_fill_delta(
                    order,
                    seq,
                    level,
                    amount / p.inverse_reference_price.unwrap_or(1.),
                );
            }
            s.progress.set(next);
            if let Some(j) = &self.pool.journal {
                j.borrow_mut().progress(order, next);
            }
            Ok(())
        };
        if let Err(e) = update() {
            s.invalid.set(true);
            if let Some(j) = &self.pool.journal {
                j.borrow_mut().failed = true;
            }
            log::error!("paced accounting frozen order={order}: {e:#}");
        }
        true
    }
    pub(in crate::strategy::batch_exec_strategy) fn finish_shared(&mut self, order: i64) {
        // A waiting opposite target may use the newly free lots as soon as
        // this callback returns, including terminals for unpooled children.
        if let Some(journal) = &self.pool.journal {
            journal.borrow().terminal.notify_one();
        }
        let Some((seq, s)) = self.pool.live.get(&order).cloned() else {
            return;
        };
        if s.invalid.get() {
            return;
        }
        let retry = self
            .batches
            .get(&seq)
            .map(|b| b.phase)
            .filter(|phase| matches!(phase, BatchPhase::PacedPostOnlyRetry { .. }));
        let Some(registry) = s.registry.upgrade() else {
            return;
        };
        let mut mgr = registry.borrow_mut();
        if !s.ids[1..].iter().all(|&id| {
            mgr.batch_mut(id).is_some_and(|p| {
                p.pool
                    .live
                    .get(&order)
                    .is_some_and(|(_, other)| Rc::ptr_eq(other, &s))
            })
        }) {
            s.invalid.set(true);
            if let Some(j) = &self.pool.journal {
                j.borrow_mut().failed = true;
            }
            log::error!("missing paced participant at terminal order={order}");
            return;
        }
        for &id in &s.ids[1..] {
            let p = mgr.batch_mut(id).expect("validated participant");
            let (local, _) = p.pool.live.remove(&order).expect("validated reservation");
            if self.borrow_unavailable() {
                p.borrow_unavailable_generation =
                    p.active_target.as_ref().map(|t| t.generation_time);
            }
            if let Some(phase) = retry.filter(|_| {
                !s.cancel.get() && p.pending_target.is_none() && !p.config_transition_in_progress
            }) {
                if let Some(b) = p.batches.get_mut(&local) {
                    b.child_order_ids.clear();
                    b.phase = phase;
                    p.next_batch_at_us = 0;
                }
            } else {
                p.batches.remove(&local);
            }
        }
        self.pool.live.remove(&order);
        self.finish_manifest(order);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parent(id: i32, name: &str) -> BatchExecStrategy {
        let mut p = BatchExecStrategy::new(
            id,
            name,
            "ETHUSDT",
            TradingVenue::BinanceFutures,
            BatchExecConfig {
                algorithm: ExecAlgorithm::PacedTwap,
                ..Default::default()
            },
        );
        p.virtual_position_qty = Some(0.);
        p.position_allocation_ready = true;
        p.active_target = Some(ActiveTarget {
            target: BatchExecTarget::new(1., 0).unwrap(),
            generation_time: id as i64,
            from_key: format!("batch_exec:{name}").into_bytes(),
            effective_single_order_usdt: None,
        });
        p
    }

    #[test]
    fn hourly_parent_releases_across_the_full_hour() {
        let mut p = parent(1, "hourly");
        p.config.twap_minutes = 60;
        p.config.validate().unwrap();
        let start = RELEASE_US;
        p.active_target.as_mut().unwrap().generation_time = start;
        let end = p.paced_deadline().unwrap();
        assert_eq!(end - start, 3_600_000_000);
        assert_eq!(p.paced_wait_limit(), Some(end - RELEASE_US));

        let mut plan = Schedule::new(start, end, 360, 1, 100).unwrap();
        assert_eq!(plan.slots, 360);
        for i in 0..360 {
            plan.grant(start + i * RELEASE_US);
            assert_eq!(plan.allowance(), i + 1);
        }
        assert_eq!(plan.maker_lots(end, 360, 360, 0, 1, 100), 0);
    }

    #[test]
    fn duration_or_algorithm_switch_restarts_only_unfinished_work() {
        let config = |algorithm, twap_minutes| BatchExecConfig {
            algorithm,
            twap_minutes,
            ..Default::default()
        };
        let paced = |minutes| config(ExecAlgorithm::PacedTwap, minutes);
        let mut p = parent(1, "dynamic");
        p.update_config(paced(60)).unwrap();
        let received = get_timestamp_us() - 10 * MINUTE_US;
        p.active_target.as_mut().unwrap().generation_time = received;
        assert!(!p.paced_clock_restarts(&paced(60)));
        assert!(!p.paced_clock_restarts(&config(ExecAlgorithm::Batch, 5)));
        assert!(p.paced_clock_restarts(&paced(5)));
        p.update_config(paced(5)).unwrap();
        // Without a new generation the shorter window has already expired.
        let now = get_timestamp_us();
        assert!(p.paced_deadline().unwrap() < now);
        p.update_target(
            p.current_target().unwrap(),
            now,
            b"batch_exec:dynamic".to_vec(),
        );
        assert_eq!(p.paced_wait_limit(), Some(now + 5 * MINUTE_US - RELEASE_US));
        p.update_config(config(ExecAlgorithm::Batch, 5)).unwrap();
        assert!(p.paced_clock_restarts(&paced(5)));
        p.virtual_position_qty = Some(1.);
        assert!(!p.paced_clock_restarts(&paced(5)));
    }

    fn working() -> (BatchExecStrategy, Rc<RefCell<StrategyManager>>) {
        let mut leader = parent(1, "a");
        let peer = parent(2, "b");
        let registry = Rc::new(RefCell::new(StrategyManager::new()));
        let plan = Partition(vec![
            leader.pool_leg(20).unwrap(),
            peer.pool_leg(10).unwrap(),
        ]);
        registry.borrow_mut().insert(Box::new(peer));
        let id = leader.next_batch_seq();
        leader.batches.insert(
            id,
            BatchState {
                target_generation: 1,
                side: Side::Buy,
                remaining_base_qty: 0.30,
                maker_requotes: 0,
                use_taker: false,
                phase: BatchPhase::Live,
                child_order_ids: [77].into(),
                remaining_qty_by_level: [(0, 0.30)].into(),
                expires_at_us: 0,
                from_key: plan.key().unwrap(),
                saw_open_reject: false,
                stale_paused: false,
            },
        );
        leader.child_orders.insert(
            77,
            ChildOrderMeta {
                batch_seq: id,
                level_index: 0,
                order_base_qty: 0.30,
                accounted_fill_base_qty: 0.,
                accounted_fill_notional: 0.,
                qty_multiplier: 0.01,
                signal_ts: 100,
                signal_bbo: None,
                price_offset: 0.,
                from_key: plan.key().unwrap(),
                cancel_requested: false,
            },
        );
        let shared = Rc::new(Shared {
            registry: Rc::downgrade(&registry),
            plan,
            ids: vec![1, 2],
            unit: 0.01,
            progress: Cell::new(0),
            cancel: Cell::new(false),
            orphan: Cell::new(false),
            invalid: Cell::new(false),
        });
        leader.install_shared(
            &mut registry.borrow_mut(),
            shared,
            &[None, None],
            100,
            id,
            77,
        );
        (leader, registry)
    }
    #[test]
    fn paced_peer_retarget_keeps_old_reservation_through_cancel_and_late_partial() {
        let (mut leader, registry) = working();
        assert_eq!(leader.live_order_signed_qty(), 0.2);
        assert_eq!(leader.child_orders.len(), 1);
        assert!(registry
            .borrow_mut()
            .batch_mut(2)
            .unwrap()
            .child_orders
            .is_empty());
        leader.account_fill_progress(77, 0., 12., 100.);
        leader.account_fill_progress(77, 12., 12., 100.);
        assert_eq!(leader.child_orders[&77].accounted_fill_base_qty, 0.12);
        {
            let mut mgr = registry.borrow_mut();
            let p = mgr.batch_mut(2).unwrap();
            assert_eq!(p.virtual_position_qty(), Some(0.04));
            assert!((p.live_order_signed_qty() - 0.06).abs() < QTY_EPS);
            p.update_target(BatchExecTarget::ZERO, 200, b"batch_exec:b".to_vec());
            p.update_target(
                BatchExecTarget::new(-1., -1).unwrap(),
                201,
                b"batch_exec:b".to_vec(),
            );
            assert_eq!(p.pending_target.as_ref().unwrap().generation_time, 201);
            assert_eq!(p.active_target.as_ref().unwrap().generation_time, 2);
            assert!(p.has_execution_in_flight());
        }
        assert!(leader.pool.blocked());
        leader.pool_orphan(77);
        let meta = leader.child_orders.remove(&77).unwrap();
        leader.orphaned_child_orders.insert(77, meta);
        leader.batches.get_mut(&1).unwrap().child_order_ids.clear();
        assert!(leader.apply_exec_orphan_terminal(&ExecOrphanTerminal {
            client_order_id: 77,
            source_kind: OrphanSourceKind::Hedge,
            side: Side::Buy,
            terminal_ts: 202,
            order_base_qty: 0.30,
            filled_base_qty: 0.21,
            price: 100.
        }));
        assert!((leader.virtual_position_qty().unwrap() - 0.14).abs() < QTY_EPS);
        assert_eq!(leader.live_order_signed_qty(), 0.);
        assert!(!leader.has_execution_in_flight());
        assert!(!leader.pool.active());
        let mut mgr = registry.borrow_mut();
        let p = mgr.batch_mut(2).unwrap();
        assert!(!p.has_execution_in_flight());
        assert!((p.virtual_position_qty().unwrap() - 0.07).abs() < QTY_EPS);
        assert_eq!(p.target_qty(), Some(-1.));
    }
    #[test]
    fn paced_unknown_generation_freezes_all_before_touching_either_ledger() {
        let (mut leader, registry) = working();
        registry
            .borrow_mut()
            .batch_mut(2)
            .unwrap()
            .batches
            .get_mut(&1)
            .unwrap()
            .target_generation = 999;
        leader.account_fill_progress(77, 0., 3., 100.);
        assert!(leader.pool.invalid(77));
        assert_eq!(leader.virtual_position_qty(), Some(0.));
        let mut mgr = registry.borrow_mut();
        let peer = mgr.batch_mut(2).unwrap();
        assert!(peer.pool.blocked());
        assert_eq!(peer.virtual_position_qty(), Some(0.));
    }
    #[test]
    fn paced_shared_post_only_reject_restores_only_each_owners_retry() {
        let (mut leader, registry) = working();
        let retry = BatchPhase::PacedPostOnlyRetry {
            rejected_id: 77,
            rejected_at_us: 150,
        };
        leader.batches.get_mut(&1).unwrap().phase = retry;
        leader.finish_shared(77);
        let mut mgr = registry.borrow_mut();
        let p = mgr.batch_mut(2).unwrap();
        assert_eq!(p.batches[&1].phase, retry);
        assert_eq!(p.batches[&1].from_key, b"batch_exec:b");
        assert_eq!(p.paced_retry_lots(1, Side::Buy, 100, 0.01), 10);
        assert_eq!(leader.paced_retry_lots(1, Side::Buy, 100, 0.01), 20);
        assert!(!p.pool.active());
    }
}
