//! Fill-paced L1 execution. One integer-lot allowance per due timer.
use super::*;

use crate::pre_trade::exec_paced_kline::{self, RecentBars, PERIOD_US as REVIEW_US};

const RELEASE_US: i64 = 10_000_000;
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
            lead_us: 0,
        })
    }

    fn slot_time(&self, index: i64) -> i64 {
        let slot =
            (2 * i128::from(index) + 1) * i128::from(self.slots) / (2 * i128::from(self.count));
        self.start + (slot * i128::from(self.end - self.start) / i128::from(self.slots)) as i64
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
    fn maker_budget(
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

fn fresh(quote: &Quote, now: i64) -> bool {
    quote.ts > 0
        && quote.ts <= now
        && now - quote.ts <= exec_paced_kline::MAX_QUOTE_AGE_US
        && quote.ask.is_finite()
        && quote.ask > quote.bid
        && quote.bid > 0.0
}

impl BatchExecStrategy {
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

    pub(super) fn paced_tick(&mut self, now: i64, quote: Quote, target_qty: f64) {
        let Some(end) = self.paced_deadline() else {
            return;
        };
        if !fresh(&quote, now) {
            return;
        }
        let taking = now >= end;
        if (taking && !self.batches.is_empty())
            || self
                .batches
                .values()
                .any(|batch| batch.phase == BatchPhase::CancellingForTarget)
        {
            return;
        }
        let Some(pos) = self.virtual_position_qty() else {
            return;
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
            return;
        };
        let sizing = self.inverse_reference_price.unwrap_or(price);
        let lot = limits.qty_multiplier * limits.qty_step;
        if !lot.is_finite() || lot <= 0.0 {
            return;
        }
        let limits =
            limits.with_notional_waiver(self.waives_min_notional(limits, side, delta.abs()));
        let Ok(min_qty) = minimum_executable_base_qty(sizing, limits) else {
            return;
        };
        let minimum = (min_qty / lot).round().max(1.0) as i64;
        let maximum = floor_lots(cap_usdt(&self.symbol) / sizing, lot);
        let remaining = floor_lots(delta.abs(), lot);
        if remaining < minimum {
            if self.batches.is_empty() {
                self.record_exchange_minimum();
            }
            return;
        }
        let mut available = remaining;
        if !taking {
            let Some((budget, review)) = self.paced.maker_budget(
                now,
                end,
                remaining,
                minimum,
                maximum,
                self.last_position_fill_at_us,
            ) else {
                return;
            };
            available = budget;
            if review && end - now >= REVIEW_US {
                // The shared publisher closes each bar after the slot boundary. A clock
                // before its arrival must not consume this slot's review opportunity.
                let decision =
                    exec_paced_kline::with_window(self.exec_venue, &self.symbol, now, |bars| {
                        self.paced_requote_candidate(bars, side, top, opposite, limits.price_tick)
                    });
                if let Some(candidate) = decision {
                    self.paced.last_review = Some(now / REVIEW_US);
                    if let Some(seq) = candidate {
                        self.begin_cancel_batch(seq, BatchPhase::CancellingForRequote);
                    }
                }
            }
            // Reservations include cancelling orders until their terminal reports.
            available -= (self.committed_batch_signed_qty().abs() / lot).round() as i64;
        }
        let lots = available.min(maximum);
        if lots < minimum || self.order_rate_limited() {
            return;
        }
        let target = self
            .active_target
            .as_ref()
            .expect("active target supplies deadline");
        let batch = BatchState {
            target_generation: target.generation_time,
            side,
            remaining_base_qty: lots as f64 * lot,
            maker_requotes: 0,
            use_taker: taking,
            phase: BatchPhase::ReadyToSubmit,
            child_order_ids: BTreeSet::new(),
            remaining_qty_by_level: BTreeMap::new(),
            expires_at_us: 0,
            from_key: target.from_key.clone(),
            saw_open_reject: false,
            stale_paused: false,
        };
        let seq = self.next_batch_seq();
        self.batches.insert(seq, batch);
        self.completion_reason = None;
        self.submit_batch(seq, now);
        // Failed dispatch has no exchange reservation. Re-size on the next clock.
        if self
            .batches
            .get(&seq)
            .is_some_and(|b| b.phase == BatchPhase::ReadyToSubmit)
        {
            self.batches.remove(&seq);
        }
    }

    fn paced_requote_candidate(
        &self,
        bars: &RecentBars,
        side: Side,
        top: f64,
        opposite: f64,
        tick: f64,
    ) -> Option<u64> {
        if self.batches.values().any(|b| b.phase != BatchPhase::Live) {
            return None;
        }
        let manager = MonitorChannel::instance().order_manager();
        let (seq, old) = self.batches.iter().find_map(|(&seq, b)| {
            let id = b.child_order_ids.first()?;
            let order = manager.borrow().get(*id)?;
            let distance = if side == Side::Buy {
                top - order.price
            } else {
                order.price - top
            };
            (b.side == side && !b.use_taker && distance >= tick * 0.5).then_some((seq, order.price))
        })?;
        let distance_ticks = ((top - old).abs() / tick).round();
        let (keep, replace) = bars.cross_probabilities(side, distance_ticks, tick);
        worthwhile_requote(side, old, top, opposite, keep, replace).then_some(seq)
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
        for k in [3, 5, 12, 30] {
            let overrides: BatchExecConfigOverride =
                serde_json::from_value(serde_json::json!({"twap_minutes":k})).unwrap();
            let config = overrides.apply_to(&c);
            config.validate().unwrap();
            assert_eq!(config.twap_minutes, k);
        }
        assert!(BatchExecConfig {
            twap_minutes: 4,
            ..c.clone()
        }
        .validate()
        .is_err());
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
