//! Cross the tradable gap at the opposite touch with one IOC in flight
//! per contract. The strategy chooses FAK or FOK before risk reservations.
use super::{Command, Commands, Step};
use crate::model::TimeInForce;

pub(crate) struct Ctaker {
    retry_us: u64,
    spread_fok: bool,
    pub(super) next_attempt_us: u64,
}
impl Ctaker {
    pub fn new(retry_us: u64, spread_fok: bool) -> Self {
        Self {
            retry_us,
            spread_fok,
            next_attempt_us: 0,
        }
    }
    pub fn on_target(&mut self) {
        self.next_attempt_us = 0;
    }
    pub fn step(&mut self, s: &Step<'_>, out: &mut Commands) -> &'static str {
        if !s.live.is_empty() {
            return "working_order_unresolved";
        }
        if s.delta == 0 {
            return "target_reached";
        }
        if self.next_attempt_us > s.now_us {
            return "retry_interval";
        }
        if s.tradable == 0 {
            return "lots_below_minimum";
        }
        let side = s.side();
        out.push(Command::Place {
            side,
            lots: s.tradable,
            price_ticks: s.aggressive(side),
            time_in_force: if self.spread_fok
                && s.spread_venue
                    .is_some_and(super::super::spread::supports_fok)
            {
                TimeInForce::Fok
            } else {
                TimeInForce::Fak
            },
        });
        self.next_attempt_us = s.now_us.saturating_add(self.retry_us);
        "order_action_emitted"
    }
}
