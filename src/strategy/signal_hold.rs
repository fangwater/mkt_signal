//! Lazy hedging of `arb_spread_1min` fills, with the rule that opened a fill
//! as its model: hold while the rule keeps its position, take when it left or
//! when its last update is too old.
//!
//! A fill that is to be taken moves into the ordinary pending queue of
//! `ArbHedgeStrategy`, where it nets against opposite work before it is sent.
use crate::strategy::net_qty_queue::NET_QTY_EPS;
use signal_common::signal_hold::{parse_signal_open_from_key, RuleId, SignalHoldMsg, RULE_ID_LEN};
use std::sync::OnceLock;

/// How long a fill waits for the first update of its rule.
pub const MODEL_GRACE_US: i64 = 180_000_000;

/// Whether this process keeps signal opens unhedged. Without the feed they are
/// hedged like any other open.
pub fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    cfg!(test)
        || *ENABLED.get_or_init(|| {
            matches!(
                ipc_common::signal_hold_feed::strategy_from_env(),
                Ok(Some(_))
            )
        })
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Lot {
    rule: RuleId,
    qty: f64,
    bar_ts_us: i64,
    wait_until_us: i64,
}

/// Rules and held fills of one symbol.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SignalHold {
    models: Vec<SignalHoldMsg>,
    lots: Vec<Lot>,
}

impl SignalHold {
    pub fn update_model(&mut self, msg: &SignalHoldMsg) {
        match self.models.iter_mut().find(|m| m.rule == msg.rule) {
            Some(model) => *model = *msg,
            None => self.models.push(*msg),
        }
    }

    /// A fill whose rule is unknown is taken at the next release.
    pub fn add_fill(&mut self, from_key: &[u8], qty: f64, now_us: i64) {
        let (rule, bar_ts_us, wait_until_us) = match parse_signal_open_from_key(from_key) {
            Some((rule, bar_ts_us)) => (rule, bar_ts_us, now_us.saturating_add(MODEL_GRACE_US)),
            None => ([0; RULE_ID_LEN], 0, 0),
        };
        self.lots.push(Lot {
            rule,
            qty,
            bar_ts_us,
            wait_until_us,
        });
    }

    pub fn held(&self) -> f64 {
        self.lots.iter().map(|lot| lot.qty).sum()
    }

    /// Take out every fill that is to be hedged now; returns their net quantity
    /// and whether there were any.
    pub fn release(&mut self, now_us: i64) -> Option<f64> {
        if self.lots.is_empty() {
            return None;
        }
        let models = &self.models;
        let (before, mut net) = (self.lots.len(), 0.0);
        self.lots.retain(|lot| {
            let hold = holds(models, lot, now_us);
            if !hold {
                net += lot.qty;
            }
            hold
        });
        if net.abs() <= NET_QTY_EPS {
            net = 0.0;
        }
        (self.lots.len() < before).then_some(net)
    }
}

fn holds(models: &[SignalHoldMsg], lot: &Lot, now_us: i64) -> bool {
    match models.iter().find(|m| m.rule == lot.rule) {
        // An update from before the entry says nothing about this fill.
        Some(model) if model.bar_ts_us >= lot.bar_ts_us => {
            now_us < model.valid_until_us && model.qty * lot.qty > 0.0
        }
        _ => now_us < lot.wait_until_us,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use signal_common::signal_hold::signal_open_from_key;

    const BAR: i64 = 60;

    fn model(rule: &str, qty: f64, bar_ts: i64) -> SignalHoldMsg {
        SignalHoldMsg::new("FILUSDT", rule, qty, bar_ts + 1_000, 1, bar_ts).unwrap()
    }

    fn fill(hold: &mut SignalHold, rule: &str, qty: f64, bar_ts: i64) {
        let key = signal_open_from_key(1, &model(rule, qty, bar_ts));
        hold.add_fill(key.as_bytes(), qty, bar_ts);
    }

    #[test]
    fn every_fill_follows_its_own_rule() {
        let mut hold = SignalHold::default();
        for (rule, qty) in [("a", 10.0), ("b", -4.0), ("c", 3.0)] {
            hold.update_model(&model(rule, qty, BAR));
            fill(&mut hold, rule, qty, BAR);
        }
        assert_eq!(hold.release(BAR), None);
        assert_eq!(hold.held(), 9.0);
        // "b" leaves: only its fill is taken, although the net is long.
        hold.update_model(&model("b", 0.0, 2 * BAR));
        assert_eq!(hold.release(BAR), Some(-4.0));
        // "a" reverses: the old side is taken and the new one is kept.
        hold.update_model(&model("a", -10.0, 3 * BAR));
        fill(&mut hold, "a", -10.0, 3 * BAR);
        assert_eq!(hold.release(BAR), Some(10.0));
        assert_eq!(hold.held(), -7.0);
        assert_eq!(hold.release(BAR), None);
    }

    #[test]
    fn an_update_older_than_the_entry_does_not_take_the_fill() {
        let mut hold = SignalHold::default();
        hold.update_model(&model("a", 0.0, BAR));
        fill(&mut hold, "a", 10.0, 2 * BAR);
        assert_eq!(hold.release(2 * BAR), None);
        hold.update_model(&model("a", 10.0, 2 * BAR));
        assert_eq!(hold.release(2 * BAR), None);
        hold.update_model(&model("a", 0.0, 3 * BAR));
        assert_eq!(hold.release(2 * BAR), Some(10.0));
    }

    #[test]
    fn a_model_that_is_not_ready_means_taker() {
        let mut stale = SignalHold::default();
        stale.update_model(&model("a", 10.0, BAR));
        fill(&mut stale, "a", 10.0, BAR);
        assert_eq!(stale.release(BAR + 999), None);
        assert_eq!(stale.release(BAR + 1_000), Some(10.0));

        let mut silent = SignalHold::default();
        fill(&mut silent, "a", 10.0, BAR);
        assert_eq!(silent.release(BAR + MODEL_GRACE_US - 1), None);
        assert_eq!(silent.release(BAR + MODEL_GRACE_US), Some(10.0));

        let mut unknown = SignalHold::default();
        unknown.add_fill(b"", -2.0, BAR);
        assert_eq!(unknown.release(BAR), Some(-2.0));
    }
}
