//! Entries of the rules of the bar signal.
//!
//! Only an entry or a reversal opens. Exits are hedged by pre_trade, which
//! reads the same feed; an entry that did not fill is not repeated.
use super::common::{FactorMode, Quote, VenuePair};
use super::taker_order::{build_taker_order, take_price, TakerOrderInput};
use anyhow::{anyhow, Result};
use ipc_common::signal_hold_feed::SignalHoldSubscriber;
use order_common::Side;
use signal_common::open_signal::ArbOpenCtx;
use signal_common::signal_hold::{signal_open_from_key, RuleId, SignalHoldMsg};
use signal_common::venue_min_qty_table::VenueMinQtyTable;
use std::collections::HashMap;

/// A change seen later than this is recorded, but no longer opened.
const MAX_ENTRY_DELAY_US: i64 = 5_000_000;
const MIN_ENTRY_USDT: f64 = 10.0;

/// Direction of every rule per symbol, as last seen.
#[derive(Default)]
struct Rules(HashMap<([u8; 32], RuleId), i8>);

impl Rules {
    fn is_entry(&mut self, msg: &SignalHoldMsg, now_us: i64) -> bool {
        let flag = if msg.qty > 0.0 {
            1
        } else if msg.qty < 0.0 {
            -1
        } else {
            0
        };
        let previous = self.0.insert((msg.symbol, msg.rule), flag);
        // The first message after a start may be an old position: no entry.
        flag != 0
            && previous.is_some_and(|previous| previous != flag)
            && now_us < msg.valid_until_us
            && now_us - msg.publish_ts_us <= MAX_ENTRY_DELAY_US
    }
}

pub(crate) struct SignalOpenEntries {
    feed: SignalHoldSubscriber,
    rules: Rules,
}

impl SignalOpenEntries {
    pub fn from_env() -> Result<Option<Self>> {
        Ok(SignalHoldSubscriber::from_env()?.map(|feed| Self {
            feed,
            rules: Rules::default(),
        }))
    }

    /// Next entry; `None` when the feed is drained.
    pub fn next(&mut self, now_us: i64) -> Option<SignalHoldMsg> {
        while let Some(msg) = self.feed.next() {
            if self.rules.is_entry(&msg, now_us) {
                return Some(msg);
            }
        }
        None
    }
}

pub(crate) struct OpenInput<'a> {
    pub entry: &'a SignalHoldMsg,
    pub symbol: &'a str,
    pub now: i64,
    pub order_ttl_us: i64,
    pub factor_mode: FactorMode,
    /// Open and hedge side, here and below.
    pub venues: VenuePair,
    pub quotes: (&'a Quote, &'a Quote),
    pub tables: (&'a VenueMinQtyTable, &'a VenueMinQtyTable),
}

/// One market order; `None` when the entry is too small.
pub(crate) fn build_open(input: OpenInput<'_>) -> Result<Option<ArbOpenCtx>> {
    let side = if input.entry.qty > 0.0 {
        Side::Buy
    } else {
        Side::Sell
    };
    let order_amount_u = input.entry.qty.abs() * take_price(side, input.quotes.0);
    if order_amount_u < MIN_ENTRY_USDT {
        return Ok(None);
    }
    build_taker_order(TakerOrderInput {
        symbols: (input.symbol, input.symbol),
        venues: input.venues,
        quotes: input.quotes,
        tables: input.tables,
        side,
        order_amount_u,
        now: input.now,
        from_key: &signal_open_from_key(input.now, input.entry),
        order_ttl_us: input.order_ttl_us,
        factor_mode: input.factor_mode,
    })
    .map(Some)
    .map_err(|err| anyhow!(err))
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_common::{OrderType, TradingVenue};
    use signal_common::min_qty_table::MinQtyEntry;

    fn table(venue: TradingVenue, contract: Option<f64>) -> VenueMinQtyTable {
        let mut table = VenueMinQtyTable::new(venue);
        table.set_entry_for_test(MinQtyEntry {
            symbol: "FILUSDT".into(),
            base_asset: "FIL".into(),
            quote_asset: "USDT".into(),
            min_qty: 1.0,
            step_size: if contract.is_some() { 1.0 } else { 0.1 },
            price_tick: Some(0.001),
            min_notional: None,
        });
        if let Some(contract) = contract {
            table.set_contract_multiplier_for_test("FILUSDT", contract);
        }
        table
    }

    #[test]
    fn an_entry_is_one_market_order_in_contracts_priced_at_the_far_touch() {
        let venues = (TradingVenue::OkexFutures, TradingVenue::BinanceFutures);
        let tables = (table(venues.0, Some(0.1)), table(venues.1, None));
        let quote = Quote {
            bid: 5.0,
            ask: 5.001,
            ts: NOW,
            ..Default::default()
        };
        let build = |signed_qty| {
            build_open(OpenInput {
                entry: &msg("a", signed_qty),
                symbol: "FILUSDT",
                now: NOW,
                order_ttl_us: 1_000,
                factor_mode: FactorMode::MM,
                venues,
                quotes: (&quote, &quote),
                tables: (&tables.0, &tables.1),
            })
            .unwrap()
        };
        for (qty, side, price) in [(10.0, Side::Buy, 5.001), (-10.0, Side::Sell, 5.0)] {
            let ctx = build(qty).unwrap();
            assert_eq!(ctx.get_side(), Some(side));
            assert_eq!(ctx.get_order_type(), Some(OrderType::Market));
            assert!((ctx.price_value() - price).abs() < 1e-9);
            // 10 FIL are 100 contracts; rounding may take one off.
            assert!(
                (99.0..=100.0).contains(&ctx.amount_value()),
                "{}",
                ctx.amount_value()
            );
            assert_eq!(ctx.exp_time, NOW + 1_000);
            assert!(signal_common::signal_hold::is_signal_open_from_key(
                &ctx.from_key
            ));
        }
        assert!(build(1.9).is_none(), "below 10U");
    }

    const NOW: i64 = 1_000_000_000;

    fn msg(rule: &str, qty: f64) -> SignalHoldMsg {
        SignalHoldMsg::new("FILUSDT", rule, qty, i64::MAX, NOW, 60).unwrap()
    }

    #[test]
    fn a_rule_opens_on_entry_and_reversal_whatever_other_rules_do() {
        let mut rules = Rules::default();
        for (rule, qty, entry) in [
            ("a", 10.0, false), // position from before the start
            ("b", 0.0, false),
            ("a", 10.0, false),
            ("b", -10.0, true),
            ("b", 0.0, false), // the net grows, but nothing entered
            ("a", 0.0, false),
            ("a", -10.0, true),
            ("a", 10.0, true),
        ] {
            assert_eq!(rules.is_entry(&msg(rule, qty), NOW), entry, "{rule} {qty}");
        }
    }

    #[test]
    fn stale_and_late_entries_never_open_later() {
        for stale in [true, false] {
            let mut rules = Rules::default();
            assert!(!rules.is_entry(&msg("a", 0.0), NOW));
            let mut entry = msg("a", 5.0);
            if stale {
                entry.valid_until_us = NOW;
                assert!(!rules.is_entry(&entry, NOW));
            } else {
                assert!(!rules.is_entry(&entry, NOW + MAX_ENTRY_DELAY_US + 1));
            }
            // The factor is back and the rule still holds: not an entry.
            assert!(!rules.is_entry(&msg("a", 5.0), NOW));
        }
    }
}
