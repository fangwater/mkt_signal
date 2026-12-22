//! Fill-paced L1 execution. One integer-lot allowance per due timer.
use super::*;
mod pool;
pub(super) use pool::PoolState;

use crate::paced_cdf::{MAX_QUOTE_AGE_US, PERIOD_US as REVIEW_US};
use crate::pre_trade::exec_paced_cdf;

pub(crate) const RELEASE_US: i64 = 10_000_000;
const MINUTE_US: i64 = 60_000_000;

pub(super) const fn default_minutes() -> u32 {
    5
}

pub(super) fn cap_usdt(symbol: &str) -> f64 {
    let asset = ["USDT", "USDC", "USD"]
        .iter()
        .find_map(|suffix| symbol.strip_suffix(suffix))
        .unwrap_or(symbol);
    match asset {
        "BTC" | "ETH" => 20_000.0,
        "BNB" | "DOGE" | "SOL" | "XRP" => 10_000.0,
        _ => 5_000.0,
    }
}

fn floor_lots(qty: f64, step: f64) -> i64 {
    let lots = qty / step;
    if !lots.is_finite() || !(0.0..=4_503_599_627_370_496.0).contains(&lots) {
        return 0;
    }
    (lots + (lots * f64::EPSILON * 2.0).min(1e-6)).floor() as i64
}

fn ceil_div(a: i64, b: i64) -> i64 {
    a / b + i64::from(a % b != 0)
}

struct Schedule {
    start: i64,
    end: i64,
    lots: i64,
    slots: i64,
    count: i64,
    granted: i64,
    last_grant: Option<i64>,
    last_maker_send: Option<i64>,
    lead_us: i64,
}

impl Schedule {
    fn new(start: i64, end: i64, lots: i64, minimum: i64, maximum: i64) -> Option<Self> {
        if start >= end || minimum < 1 || maximum < minimum || lots < minimum {
            return None;
        }
        let required = ceil_div(lots, maximum);
        if required > lots / minimum {
            return None;
        }
        let slots = ceil_div(end - start, RELEASE_US).max(required);
        if slots > end - start {
            return None;
        }
        Some(Self {
            start,
            end,
            lots,
            slots,
            count: slots.min(lots / minimum),
            granted: 0,
            last_grant: None,
            last_maker_send: None,
            lead_us: 0,
        })
    }

    fn grid_duration(&self) -> i64 {
        let duration = self.end - self.start;
        if self.slots == ceil_div(duration, RELEASE_US) {
            self.slots * RELEASE_US
        } else {
            duration
        }
    }
    fn slot_time(&self, index: i64) -> i64 {
        let slot =
            (2 * i128::from(index) + 1) * i128::from(self.slots) / (2 * i128::from(self.count));
        self.start + (slot * i128::from(self.grid_duration()) / i128::from(self.slots)) as i64
    }

    fn grant(&mut self, now: i64) {
        if now >= self.end || self.granted == self.count {
            return;
        }
        let base = self.slot_time(self.granted);
        let next = if self.granted + 1 == self.count {
            self.end
        } else {
            self.slot_time(self.granted + 1)
        };
        let mut due = base + self.lead_us.min((next - base).min(REVIEW_US) / 2);
        if let Some(last) = self.last_grant {
            due = due
                .max(last.saturating_add(((base - self.slot_time(self.granted - 1)) / 2).max(1)));
        }
        if now >= due {
            self.granted += 1;
            self.last_grant = Some(now);
            self.lead_us = 0;
        }
    }

    fn allowance(&self) -> i64 {
        (i128::from(self.granted) * i128::from(self.lots) / i128::from(self.count)) as i64
    }

    /// Inverse of a time slot's floor-rounded start; called within [start, end).
    fn current_slot(&self, now: i64) -> i64 {
        let elapsed = i128::from(now - self.start);
        (((elapsed + 1) * i128::from(self.slots) - 1) / i128::from(self.grid_duration())) as i64
    }

    /// Pool confirmed uncommitted quantity across the remaining time slots. The
    /// cumulative parent allowance still decides how much may actually be posted.
    fn maker_lots(
        &self,
        now: i64,
        budget: i64,
        remaining: i64,
        reserved: i64,
        minimum: i64,
        maximum: i64,
    ) -> i64 {
        let free = remaining - reserved;
        let available = (budget - reserved).min(maximum);
        if !(self.start..self.end).contains(&now) || available < minimum || free < minimum {
            return 0;
        }
        let slot = self.current_slot(now);
        let half_spacing = (self.end - self.start) / self.slots / 2;
        if self
            .last_maker_send
            .is_some_and(|last| self.current_slot(last) >= slot || now - last < half_spacing)
        {
            return 0;
        }
        let slices = (self.slots - slot).min(free / minimum);
        let size = ceil_div(free, slices).min(available);
        // Leave a legal last order when possible. If the whole balance fits in
        // just one order, wait for the parent to release the rest of its allowance.
        if size < free && free - size < minimum {
            if free / minimum >= 2 {
                return free - minimum;
            }
            if free <= maximum {
                return 0;
            }
        }
        size
    }

    fn progress_time(&self, completed: i64) -> i64 {
        self.start
            + (i128::from(completed.clamp(0, self.lots)) * i128::from(self.end - self.start)
                / i128::from(self.lots)) as i64
    }
}

#[derive(Default)]
pub(super) struct PacedState {
    schedule: Option<Schedule>,
    last_review: Option<i64>,
    last_completed: i64,
}

impl PacedState {
    pub(super) fn reset_parent(&mut self) {
        self.schedule = None;
        self.last_completed = 0;
        self.last_review = None;
    }

    /// Unfilled allowance before subtracting outstanding orders, including pending cancels.
    pub(super) fn maker_budget(
        &mut self,
        now: i64,
        end: i64,
        remaining: i64,
        minimum: i64,
        maximum: i64,
        last_fill_us: i64,
    ) -> Option<(i64, bool)> {
        if now >= end {
            return None;
        }
        if self.schedule.is_none() {
            let start = ceil_div(now, RELEASE_US).saturating_mul(RELEASE_US);
            self.schedule = Schedule::new(start, end, remaining, minimum, maximum);
        }
        let schedule = self.schedule.as_mut()?;
        let completed = (schedule.lots - remaining).clamp(0, schedule.lots);
        if completed > self.last_completed {
            schedule.lead_us =
                (schedule.progress_time(completed) - last_fill_us.max(schedule.start)).max(0);
        }
        self.last_completed = completed;
        schedule.grant(now);
        let review =
            schedule.progress_time(completed) < now && self.last_review != Some(now / REVIEW_US);
        Some((
            (schedule.allowance() - completed).clamp(0, remaining),
            review,
        ))
    }

    pub(super) fn has_plan(&self) -> bool {
        self.schedule.is_some()
    }

    pub(super) fn remaining_batches(&self) -> u32 {
        self.schedule
            .as_ref()
            .map_or(0, |p| (p.count - p.granted).min(u32::MAX.into()) as u32)
    }
}

pub(super) fn fresh(quote: &Quote, now: i64) -> bool {
    quote.ts > 0
        && quote.ts <= now
        && now - quote.ts <= MAX_QUOTE_AGE_US
        && quote.ask.is_finite()
        && quote.ask > quote.bid
        && quote.bid > 0.0
}

#[derive(Clone, Copy)]
struct Offer {
    side: Side,
    lots: i64,
    lot: f64,
    minimum: i64,
    maximum: i64,
    taking: bool,
    review: bool,
    retry: Option<u64>,
    top: f64,
    opposite: f64,
    limits: BatchOrderLimits,
}
impl BatchExecStrategy {
    pub(crate) fn paced_review_due(&self, venue: TradingVenue, now: i64) -> bool {
        self.exec_venue == venue
            && self.config.algorithm == ExecAlgorithm::PacedTwap
            && self.alive_flag
            && !self.batches.is_empty()
            && self.paced.last_review != Some(now / REVIEW_US)
            && self
                .paced_deadline()
                .is_some_and(|end| end - now >= REVIEW_US)
    }

    pub(super) fn paced_deadline(&self) -> Option<i64> {
        let target = self.active_target.as_ref()?;
        Some(
            target
                .generation_time
                .saturating_add(if target.target.uses_taker_only() {
                    0
                } else {
                    i64::from(self.config.twap_minutes) * MINUTE_US
                }),
        )
    }

    // This barrier also runs while quotes, account quota or orphan queries are pending.
    pub(super) fn drain_paced_makers(&mut self, now: i64) {
        if self.paced_deadline().is_none_or(|end| now < end) {
            return;
        }
        let ids: Vec<_> = self
            .batches
            .iter()
            .filter_map(|(&id, b)| {
                (!b.use_taker && b.phase != BatchPhase::CancellingForTarget).then_some(id)
            })
            .collect();
        for id in ids {
            self.begin_cancel_batch(id, BatchPhase::CancellingForTarget);
        }
    }

    fn paced_offer(&mut self, now: i64, quote: Quote, target_qty: f64) -> Option<Offer> {
        if self.pool.blocked() {
            return None;
        }
        let Some(end) = self.paced_deadline() else {
            return None;
        };
        if !fresh(&quote, now) {
            return None;
        }
        let taking = now >= end;
        if (taking && !self.batches.is_empty())
            || self
                .batches
                .values()
                .any(|batch| batch.phase == BatchPhase::CancellingForTarget)
        {
            return None;
        }
        let Some(pos) = self.virtual_position_qty() else {
            return None;
        };
        let delta = target_qty - pos;
        let side = if delta > 0.0 { Side::Buy } else { Side::Sell };
        let top = if side == Side::Buy {
            quote.bid
        } else {
            quote.ask
        };
        let opposite = if side == Side::Buy {
            quote.ask
        } else {
            quote.bid
        };
        let price = if taking { opposite } else { top };
        let Ok(limits) = self.load_order_limits(price) else {
            return None;
        };
        let sizing = self.inverse_reference_price.unwrap_or(price);
        let lot = limits.qty_multiplier * limits.qty_step;
        if !lot.is_finite() || lot <= 0.0 {
            return None;
        }
        let limits =
            limits.with_notional_waiver(self.waives_min_notional(limits, side, delta.abs()));
        let Ok(min_qty) = minimum_executable_base_qty(sizing, limits) else {
            return None;
        };
        let minimum = (min_qty / lot).round().max(1.0) as i64;
        let maximum = floor_lots(cap_usdt(&self.symbol) / sizing, lot);
        let remaining = floor_lots(delta.abs(), lot);
        // This slice already consumed a release slot. Retry it before granting
        // another, even if its previous send was within the current slot.
        if !taking {
            if let Some(seq) = self.batches.iter().find_map(|(&seq, b)| {
                matches!(b.phase, BatchPhase::PacedPostOnlyRetry { .. }).then_some(seq)
            }) {
                let lots = self
                    .paced_retry_lots(seq, side, remaining, lot)
                    .min(maximum);
                if lots < minimum {
                    self.batches.remove(&seq);
                } else {
                    return Some(Offer {
                        side,
                        lots,
                        lot,
                        minimum,
                        maximum,
                        taking,
                        review: false,
                        retry: Some(seq),
                        top,
                        opposite,
                        limits,
                    });
                }
                return None;
            }
        }
        if remaining < minimum {
            if self.batches.is_empty() {
                self.record_exchange_minimum();
            }
            return None;
        }
        let (lots, review) = if taking {
            (remaining.min(maximum), false)
        } else {
            let Some((budget, review)) = self.paced.maker_budget(
                now,
                end,
                remaining,
                minimum,
                maximum,
                self.last_position_fill_at_us,
            ) else {
                return None;
            };
            // Cancel-pending orders stay reserved; every terminal and actual fill is
            // reflected here before constructing one new L1 order for this time slot.
            let reserved = (self.committed_batch_signed_qty().abs() / lot).round() as i64;
            let schedule = self
                .paced
                .schedule
                .as_ref()
                .expect("maker budget requires a schedule");
            (
                schedule.maker_lots(now, budget, remaining, reserved, minimum, maximum),
                review,
            )
        };
        Some(Offer {
            side,
            lots,
            lot,
            minimum,
            maximum,
            taking,
            review,
            retry: None,
            top,
            opposite,
            limits,
        })
    }

    pub(super) fn paced_tick(&mut self, now: i64, quote: Quote, target_qty: f64) {
        let Some(offer) = self.paced_offer(now, quote, target_qty) else {
            return;
        };
        let Offer {
            side,
            lots,
            lot,
            minimum,
            taking,
            review,
            retry,
            top,
            opposite,
            limits,
            ..
        } = offer;
        let end = self.paced_deadline().unwrap_or(now);
        // A due release still has priority over discretionary cancellation.
        if lots >= minimum && !self.order_rate_limited() && !self.try_pool(now, quote, offer) {
            if let Some(seq) = retry {
                self.batches.get_mut(&seq).unwrap().remaining_base_qty = lots as f64 * lot;
                self.submit_batch(seq, now);
            } else {
                self.send_paced_batch(now, side, lots as f64 * lot, taking, None);
            }
        }
        if review && end - now >= REVIEW_US {
            // The shared publisher closes each bar after the slot boundary. A clock
            // before its arrival must not consume this slot's review opportunity.
            let candidates = exec_paced_cdf::with_cdf(self.exec_venue, &self.symbol, now, |cdf| {
                let manager = MonitorChannel::instance().order_manager();
                let orders = manager.borrow();
                self.paced_requote_candidates(
                    &orders,
                    side,
                    top,
                    opposite,
                    limits.price_tick,
                    |distance| cdf.cross_probabilities(side, distance, limits.price_tick),
                )
            });
            if let Some(candidates) = candidates {
                self.paced.last_review = Some(now / REVIEW_US);
                for seq in candidates {
                    if self.order_rate_limited() {
                        break;
                    }
                    self.begin_cancel_batch(seq, BatchPhase::CancellingForRequote);
                }
            }
        }
    }

    /// A confirmed post-only reject never rested. Preserve the original release
    /// until it can be posted again or its parent is retired.
    pub(super) fn mark_paced_post_only_retry(&mut self, rejected_id: i64, now: i64) -> bool {
        if self.pending_target.is_some()
            || self.config_transition_in_progress
            || self.paced_deadline().is_none_or(|end| now >= end)
        {
            return false;
        }
        let Some(meta) = self.child_orders.get(&rejected_id) else {
            return false;
        };
        let Some(batch) = self.batches.get_mut(&meta.batch_seq) else {
            return false;
        };
        let unfilled =
            (meta.order_base_qty - meta.accounted_fill_base_qty).min(batch.remaining_base_qty);
        if meta.cancel_requested
            || batch.use_taker
            || batch.phase != BatchPhase::Live
            || batch.child_order_ids.len() != 1
            || unfilled <= QTY_EPS
            || self
                .active_target
                .as_ref()
                .is_none_or(|t| t.generation_time != batch.target_generation)
        {
            return false;
        }
        batch.remaining_base_qty = unfilled;
        batch
            .remaining_qty_by_level
            .insert(meta.level_index, unfilled);
        batch.phase = BatchPhase::PacedPostOnlyRetry {
            rejected_id,
            rejected_at_us: now,
        };
        true
    }

    pub(super) fn paced_retry_lots(&self, seq: u64, side: Side, remaining: i64, lot: f64) -> i64 {
        let batch = &self.batches[&seq];
        if batch.side != side {
            return 0;
        }
        let reserved_elsewhere: f64 = self
            .batches
            .iter()
            .filter(|(id, b)| **id != seq && b.side == side)
            .map(|(_, b)| b.remaining_base_qty)
            .sum();
        let free = remaining - (reserved_elsewhere / lot).round() as i64;
        floor_lots(batch.remaining_base_qty, lot).min(free.max(0))
    }

    fn send_paced_batch(
        &mut self,
        now: i64,
        side: Side,
        quantity: f64,
        taking: bool,
        pooled_key: Option<Vec<u8>>,
    ) -> u64 {
        let target = self
            .active_target
            .as_ref()
            .expect("active target supplies deadline");
        let batch = BatchState {
            target_generation: target.generation_time,
            side,
            remaining_base_qty: quantity,
            maker_requotes: 0,
            use_taker: taking,
            phase: BatchPhase::ReadyToSubmit,
            child_order_ids: BTreeSet::new(),
            remaining_qty_by_level: BTreeMap::new(),
            expires_at_us: 0,
            from_key: pooled_key.unwrap_or_else(|| target.from_key.clone()),
            saw_open_reject: false,
            stale_paused: false,
        };
        let seq = self.next_batch_seq();
        self.batches.insert(seq, batch);
        self.completion_reason = None;
        self.submit_batch(seq, now);
        // Failed dispatch has no exchange reservation. Re-size on the next clock.
        if let Some(batch) = self.batches.get(&seq) {
            if batch.phase == BatchPhase::ReadyToSubmit {
                self.batches.remove(&seq);
            } else if !taking && batch.phase == BatchPhase::Live {
                self.paced
                    .schedule
                    .as_mut()
                    .expect("maker order requires a schedule")
                    .last_maker_send = Some(now);
            }
        }
        seq
    }

    fn paced_requote_candidates(
        &self,
        orders: &OrderManager,
        side: Side,
        top: f64,
        opposite: f64,
        tick: f64,
        mut probabilities: impl FnMut(f64) -> (f64, f64),
    ) -> Vec<u64> {
        let mut by_price = BTreeMap::new();
        self.batches
            .iter()
            .filter_map(|(&seq, batch)| {
                if batch.phase != BatchPhase::Live || batch.side != side || batch.use_taker {
                    return None;
                }
                let order = orders.get(*batch.child_order_ids.first()?)?;
                let old = order.price;
                let distance = if side == Side::Buy {
                    top - old
                } else {
                    old - top
                };
                if order.status.is_terminal()
                    || !old.is_finite()
                    || old <= 0.0
                    || distance < tick * 0.5
                {
                    return None;
                }
                let reprice = by_price.entry(old.to_bits()).or_insert_with(|| {
                    let (keep, replace) = probabilities((distance / tick).round());
                    worthwhile_requote(side, old, top, opposite, keep, replace)
                });
                reprice.then_some(seq)
            })
            .collect()
    }
}

/// Per unit of base quantity. A move that would have crossed the old price also
/// crosses L1. Repricing gives up the old price on exactly that subset.
fn worthwhile_requote(
    side: Side,
    old: f64,
    top: f64,
    opposite: f64,
    keep: f64,
    replace: f64,
) -> bool {
    const MAKER: f64 = 0.0001;
    const TAKER: f64 = 0.0003;
    let sign = if side == Side::Buy { 1.0 } else { -1.0 };
    let saving_at_top = sign * (opposite - top) + TAKER * opposite - MAKER * top;
    let price_concession = (sign + MAKER) * (top - old);
    let edge = (replace - keep) * saving_at_top - keep * price_concession;
    replace > keep && edge > 4.0 * f64::EPSILON * opposite
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_scores_each_live_price_once_and_finds_all_worthwhile_batches() {
        let venue = TradingVenue::BinanceFutures;
        let mut strategy = BatchExecStrategy::new(
            7,
            "test",
            "ETHUSDT",
            venue,
            BatchExecConfig {
                algorithm: ExecAlgorithm::PacedTwap,
                ..Default::default()
            },
        );
        let mut orders = OrderManager::new(None);
        let live = BatchPhase::Live;
        // The oldest candidate has no gain. Other batches at repeated prices
        // must still be evaluated even while a previous cancel is outstanding.
        for (seq, old, phase, taking, side) in [
            (1, 99.98, live, false, Side::Buy),
            (2, 99.95, live, false, Side::Buy),
            (3, 99.95, live, false, Side::Buy),
            (4, 99.96, BatchPhase::CancellingForRequote, false, Side::Buy),
            (5, 99.94, live, false, Side::Buy),
            (6, 99.99, live, false, Side::Buy),
            (7, 99.93, live, true, Side::Buy),
            (8, 99.92, live, false, Side::Sell),
        ] {
            let id = seq as i64;
            orders.create_order(
                venue,
                id,
                OrderType::Limit,
                "ETHUSDT".into(),
                side,
                1.,
                old,
                false,
                1.,
            );
            strategy.batches.insert(
                seq,
                BatchState {
                    target_generation: 1,
                    side,
                    remaining_base_qty: 1.,
                    maker_requotes: 0,
                    use_taker: taking,
                    phase,
                    child_order_ids: [id].into(),
                    remaining_qty_by_level: Default::default(),
                    expires_at_us: 0,
                    from_key: Vec::new(),
                    saw_open_reject: false,
                    stale_paused: false,
                },
            );
        }
        let mut checked = Vec::new();
        let result =
            strategy.paced_requote_candidates(&orders, Side::Buy, 99.99, 100.01, 0.01, |ticks| {
                checked.push(ticks);
                (if ticks == 1. { 0.5 } else { 0.1 }, 0.5)
            });
        assert_eq!(result, [2, 3, 5]);
        assert_eq!(checked, [1., 4., 5.]);
    }

    #[test]
    fn confirmed_requote_remainders_share_future_slots_and_late_fills_reduce_budget() {
        let second = 1_000_000;
        let mut plan = Schedule::new(0, 300 * second, 300, 1, 100).unwrap();
        for slot in 0..=12 {
            plan.grant(slot * 10 * second);
        }
        let t = 120 * second;
        assert_eq!(plan.allowance(), 130);
        // 100 filled, 30 awaiting cancel. Five fill before terminal reports.
        assert_eq!(plan.maker_lots(t, 30, 200, 30, 1, 100), 0);
        assert_eq!(plan.maker_lots(t, 25, 195, 25, 1, 100), 0);
        // Confirmations arrive together: only 25 lots are authorized. The
        // uncovered 195 lots have 18 remaining slots, so this order is 11.
        let lots = plan.maker_lots(t, 25, 195, 0, 1, 100);
        assert_eq!(lots, 11);
        plan.last_maker_send = Some(t);
        assert_eq!(plan.maker_lots(t + 200_000, 25, 195, lots, 1, 100), 0);
        let mut remaining = 195 - lots;
        for i in 13..30 {
            let now = i * 10 * second;
            plan.grant(now);
            let budget = plan.allowance() - (300 - remaining);
            let next = plan.maker_lots(now, budget, remaining, 0, 1, 100);
            assert!((10..=11).contains(&next));
            remaining -= next;
            plan.last_maker_send = Some(now);
        }
        assert_eq!(remaining, 0);
        // A late send either side of a slot boundary must not produce a burst.
        plan.last_maker_send = Some(129 * second + 900_000);
        assert_eq!(plan.maker_lots(130 * second, 30, 170, 0, 1, 100), 0);
        assert_eq!(plan.maker_lots(135 * second, 30, 170, 0, 1, 100), 10);
    }

    #[test]
    fn maker_sizing_preserves_normal_partitions_minima_and_fast_cap_slots() {
        let end = 300_000_007;
        for (minimum, maximum) in [(1, 100), (10, 12), (15, 200)] {
            for lots in minimum..1000 {
                let Some(mut plan) = Schedule::new(0, end, lots, minimum, maximum) else {
                    continue;
                };
                let mut posted = 0;
                for j in 0..plan.count {
                    let now = plan.slot_time(j);
                    plan.grant(now);
                    let slice =
                        plan.maker_lots(now, plan.allowance(), lots, posted, minimum, maximum);
                    assert!(
                        (minimum..=maximum).contains(&slice),
                        "lots={lots}, j={j}, slice={slice}"
                    );
                    posted += slice;
                    plan.last_maker_send = Some(now);
                }
                assert_eq!(posted, lots);
            }
        }
        let plan = Schedule::new(0, end, 60, 10, 12).unwrap();
        assert_eq!(plan.maker_lots(end - 1, 20, 20, 0, 10, 11), 10);
        assert_eq!(plan.maker_lots(end - 1, 10, 12, 0, 10, 12), 0);
        assert_eq!(plan.maker_lots(end - 1, 12, 12, 0, 10, 12), 12);
    }

    #[test]
    fn crossing_gain_must_cover_the_old_price_concession() {
        for (side, old, top, opposite) in [
            (Side::Buy, 99.95, 99.99, 100.01),
            (Side::Sell, 100.05, 100.01, 99.99),
        ] {
            assert!(worthwhile_requote(side, old, top, opposite, 0.20, 0.55));
            assert!(!worthwhile_requote(side, old, top, opposite, 0.20, 0.35));
            assert!(!worthwhile_requote(side, old, top, opposite, 0.20, 0.20));
            assert!(!worthwhile_requote(side, old, top, opposite, 0.00, 0.00));
        }
        // Buy-side incremental saving and price concession are both 0.040004 per unit.
        assert!(!worthwhile_requote(
            Side::Buy,
            99.95,
            99.99,
            100.01,
            0.20,
            0.40
        ));
    }

    #[test]
    fn partitions_only_legal_lots_and_spreads_sparse_targets() {
        let end = 300_000_000;
        for lots in 10..1000 {
            let mut plan = Schedule::new(0, end, lots, 10, 500).unwrap();
            let mut previous = 0;
            for j in 0..plan.count {
                let time = plan.slot_time(j);
                plan.grant(time);
                let slice = plan.allowance() - previous;
                assert!((10..=500).contains(&slice));
                previous += slice;
            }
            assert_eq!(previous, lots);
        }
        assert!(Schedule::new(0, end, 9, 10, 500).is_none());
        assert!(Schedule::new(0, end, 15, 10, 12).is_none());
        assert_eq!(
            Schedule::new(0, end, 12, 10, 500).unwrap().slot_time(0),
            end / 2
        );
        assert_eq!(Schedule::new(0, end, 10_000, 10, 100).unwrap().count, 100);
        assert_eq!(
            [
                cap_usdt("BTCUSDT"),
                cap_usdt("XRPUSDT"),
                cap_usdt("NEARUSDT")
            ],
            [20_000.0, 10_000.0, 5_000.0]
        );
    }

    #[test]
    fn feedback_delays_next_grant_and_skipped_clocks_do_not_burst() {
        let mut p = PacedState::default();
        let end = 300_000_000;
        let budget = |p: &mut PacedState, t, remaining| {
            p.maker_budget(t, end, remaining, 1, 100, 1_000_000)
                .unwrap()
                .0
        };
        assert_eq!(budget(&mut p, 0, 300), 10);
        assert_eq!(budget(&mut p, 10_000_000, 290), 0);
        assert_eq!(budget(&mut p, 15_000_000, 290), 10);
        assert_eq!(budget(&mut p, 15_000_000, 290), 10);
        assert_eq!(budget(&mut p, 20_000_000, 290), 20);
        assert_eq!(budget(&mut p, end - 1, 290), 30);
        assert_eq!(budget(&mut p, end - 1, 290), 30);
        assert!(p.maker_budget(end, end, 290, 1, 100, 0).is_none());
    }

    #[test]
    fn paced_jittered_parents_share_the_grid_without_sharing_a_deadline() {
        let mut a = Schedule::new(10_000_000, 301_000_000, 300, 1, 100).unwrap();
        let mut b = Schedule::new(10_000_000, 307_000_000, 600, 1, 100).unwrap();
        for n in 0..30 {
            let now = (n + 1) * RELEASE_US;
            assert_eq!((a.slot_time(n), b.slot_time(n)), (now, now));
            a.grant(now);
            b.grant(now);
            assert_eq!((a.allowance(), b.allowance()), ((n + 1) * 10, (n + 1) * 20));
        }
        assert_ne!(a.end, b.end);
    }
    #[test]
    fn replay_btc_parent_731346_schedule_and_partial_deadline() {
        // Observed parent in the 100-share, 10s-release ledger: BTC moved 991 -> 998 lots.
        let mut p = Schedule::new(1791984015000000, 1791984300000000, 7, 1, 242).unwrap();
        assert_eq!((p.slots, p.count), (29, 7));
        for i in 0..7 {
            p.grant(p.slot_time(i));
        }
        assert_eq!(p.allowance(), 7);
        assert_eq!(998 - 991 - 6, p.allowance() - 6);
    }

    #[test]
    fn config_and_order_plans_use_the_selected_horizon_and_l1() {
        let c = BatchExecConfig {
            algorithm: ExecAlgorithm::PacedTwap,
            ..Default::default()
        };
        for k in [1, 3, 4, 5, 12, 30, 60, 97, 1440, i32::MAX as u32] {
            let overrides: BatchExecConfigOverride =
                serde_json::from_value(serde_json::json!({"twap_minutes":k})).unwrap();
            let config = overrides.apply_to(&c);
            config.validate().unwrap();
            assert_eq!(config.twap_minutes, k);
        }
        for twap_minutes in [0, i32::MAX as u32 + 1] {
            assert!(BatchExecConfig {
                twap_minutes,
                ..c.clone()
            }
            .validate()
            .is_err());
        }
        let strategy =
            BatchExecStrategy::new(7, "test", "ETHUSDT", TradingVenue::BinanceFutures, c);
        let mut batch = BatchState {
            target_generation: 1,
            side: Side::Buy,
            remaining_base_qty: 15.,
            maker_requotes: u32::MAX,
            use_taker: false,
            phase: BatchPhase::ReadyToSubmit,
            child_order_ids: Default::default(),
            remaining_qty_by_level: Default::default(),
            expires_at_us: 0,
            from_key: Vec::new(),
            saw_open_reject: false,
            stale_paused: false,
        };
        let limits = BatchOrderLimits {
            price_tick: 0.1,
            qty_step: 0.01,
            min_qty: 0.01,
            min_notional: 0.,
            qty_multiplier: 1.,
            inverse_contract_size: None,
        };
        for (side, price) in [(Side::Buy, 1900.), (Side::Sell, 1900.1)] {
            batch.side = side;
            let plans = strategy
                .build_child_orders(&batch, 1900., 1900.1, limits)
                .unwrap();
            assert_eq!(plans.len(), 1);
            assert!((plans[0].price - price).abs() < 1e-8);
            assert_eq!(plans[0].order_type, OrderType::Limit);
            assert!(plans[0].qty_base * price <= 20_000.);
        }
        batch.use_taker = true;
        batch.remaining_base_qty = 0.34;
        let plans = strategy
            .build_child_orders(&batch, 1900., 1900.1, limits)
            .unwrap();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].order_type, OrderType::Market);
        assert!((plans[0].qty_base - 0.34).abs() < 1e-10);
    }
}
