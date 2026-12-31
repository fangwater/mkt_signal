//! Publishes the position of every rule of one Spread table.
//!
//! The rules are unchanged: an entry buys or sells on OKX and an exit adds the
//! opposite Binance leg, so `qty` of a rule is its unhedged position.
use super::{rule_names, Ledger, Table};
use anyhow::{Context, Result};
use ipc_common::signal_hold_feed::{strategy_from_env, SignalHoldPublisher};
use signal_common::signal_hold::SignalHoldMsg;

/// A rule decides once per bar and accepts input up to two bars old, so three
/// bars without a decision mean a stopped factor: 3 minutes for 1-minute bars.
const STALE_BARS: i64 = 3;

/// One message per rule and symbol, including rules that never had a position:
/// their entry is only recognised as a change.
fn messages(table: &Table, now_us: i64) -> Result<Vec<SignalHoldMsg>> {
    let Ledger::Spread(rows) = &table.ledger else {
        anyhow::bail!("signal hold needs a Spread position table");
    };
    let max_age_us = STALE_BARS * table.combination.interval.millis() * 1000;
    let config = table.combination.signal_config()?;
    let mut out = Vec::new();
    for (symbol, row) in table.combination.signal_table()? {
        for rule in rule_names(&config, &symbol, &row) {
            let position = rows.get(&rule).and_then(|r| r.get(&symbol));
            let bar_ts_us = table
                .clock
                .get(&format!("{rule}:{symbol}"))
                .map_or(0, |ms| ms * 1000);
            let msg = SignalHoldMsg::new(
                &symbol,
                &rule,
                position.map_or(0.0, |p| p.qty),
                bar_ts_us + max_age_us,
                now_us,
                bar_ts_us,
            )
            .with_context(|| format!("rule cannot be published: {rule} {symbol}"))?;
            out.push(msg);
        }
    }
    Ok(out)
}

pub(super) struct SignalHoldOutput {
    strategy: String,
    publisher: SignalHoldPublisher,
}

impl SignalHoldOutput {
    pub fn from_env() -> Result<Option<Self>> {
        strategy_from_env()?
            .map(|strategy| {
                Ok(Self {
                    publisher: SignalHoldPublisher::new(&strategy)?,
                    strategy,
                })
            })
            .transpose()
    }

    pub fn strategy(&self) -> &str {
        &self.strategy
    }

    pub fn publish(&self, table: &Table, now_us: i64) -> Result<()> {
        messages(table, now_us)?
            .iter()
            .try_for_each(|msg| self.publisher.publish(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{spread, TS};
    use super::*;
    use crate::cta_factor_calc::config::Interval;
    use crate::cta_spread::positions::StrategyPosition;

    fn only(table: &Table) -> SignalHoldMsg {
        let messages = messages(table, TS * 1000).unwrap();
        assert_eq!(messages.len(), 1);
        messages[0]
    }

    #[test]
    fn a_rule_reports_its_open_position_and_zero_before_and_after_it() {
        let mut table = Table::new(spread(), 0);
        let idle = only(&table);
        assert_eq!(
            (idle.symbol_str(), idle.qty, idle.bar_ts_us),
            ("ETHUSDT", 0.0, 0)
        );

        let rule = idle.rule_str().to_string();
        table.clock.insert(format!("{rule}:ETHUSDT"), TS);
        let mut position = StrategyPosition::default();
        for (step, qty) in [("enter", -0.5), ("exit", 0.0)] {
            match step {
                "enter" => position.enter_cash(-1, 50.0, 100.0).unwrap(),
                _ => position.exit(),
            }
            let Ledger::Spread(rows) = &mut table.ledger else {
                unreachable!()
            };
            rows.entry(rule.clone())
                .or_default()
                .insert("ETHUSDT".into(), position.clone());
            let msg = only(&table);
            assert_eq!((msg.qty, msg.bar_ts_us), (qty, TS * 1000), "{step}");
            assert_eq!(msg.valid_until_us, TS * 1000 + 180_000_000);
        }

        table.combination.interval = Interval::Hour;
        assert_eq!(only(&table).valid_until_us, TS * 1000 + 3 * 3_600_000_000);
    }
}
