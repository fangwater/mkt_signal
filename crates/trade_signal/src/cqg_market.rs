use std::{cell::RefCell, collections::HashMap, rc::Rc};

use anyhow::{ensure, Context, Result};
use iceoryx2::{prelude::*, service::ipc};
use mkt_parsers::msg::{
    cqg_market_data_msg::{
        cqg_bbo_digest, CqgMarketDataMsg, BBO_VALID, CANCEL, CQG_MD_CONTROL_BYTES,
        CQG_MD_SYMBOL_BYTES, DELAYED, MATCHING, PLACE,
    },
    mkt_msg::{AskBidSpreadMsg, MktMsgType},
};

use crate::common::Quote;
use crate::mkt_channel::{open_market_data_service, ASKBID_HISTORY_SIZE};

const DEFAULT_MAX_AGE_MS: i64 = 1_000;

pub(crate) fn max_age_us_from_env() -> Result<i64> {
    match std::env::var("CQG_PRE_TRADE_MARKET_MAX_AGE_MS") {
        Ok(value) => parse_max_age_us(&value),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_MAX_AGE_MS * 1_000),
        Err(error) => Err(error).context("read CQG_PRE_TRADE_MARKET_MAX_AGE_MS"),
    }
}

fn parse_max_age_us(value: &str) -> Result<i64> {
    let ms = value
        .parse::<i64>()
        .context("invalid CQG_PRE_TRADE_MARKET_MAX_AGE_MS")?;
    ensure!(
        (1..=60_000).contains(&ms),
        "CQG_PRE_TRADE_MARKET_MAX_AGE_MS must be in 1..=60000"
    );
    Ok(ms * 1_000)
}

#[derive(Debug, Clone, Copy)]
pub struct CqgMarketState {
    pub epoch: u64,
    pub generation: u64,
    pub rules_generation: u64,
    pub liveness_us: Option<i64>,
    pub bbo_receive_us: Option<i64>,
    pub correct_price_scale: Option<f64>,
    pub actions_known: u8,
    pub actions_allowed: u8,
    pub flags: u16,
    control_seq: u64,
    bbo_digest: [u8; 16],
}

impl CqgMarketState {
    pub fn can_place(self) -> bool {
        self.actions_allowed & (PLACE | MATCHING) == (PLACE | MATCHING)
    }

    fn is_live(self, now_us: i64, max_age_us: i64) -> bool {
        self.liveness_us
            .is_some_and(|at| at > 0 && (0..=max_age_us).contains(&now_us.saturating_sub(at)))
    }

    /// Unknown permissions let the connected trade engine and CQG decide.
    /// A known denial takes precedence even if the book is stale.
    pub fn can_cancel(self) -> bool {
        self.actions_known & CANCEL == 0 || self.actions_allowed & CANCEL != 0
    }
}

#[derive(Default)]
pub(crate) struct ContractMarket {
    state: Option<CqgMarketState>,
    quote: Option<([u8; 16], Quote)>,
}

pub(crate) type Markets = Rc<RefCell<HashMap<String, ContractMarket>>>;

impl ContractMarket {
    pub(crate) fn state(&self) -> Option<CqgMarketState> {
        self.state
    }

    pub(crate) fn quote(&self, now_us: i64, max_age_us: i64) -> Option<Quote> {
        let state = self.state?;
        let (digest, quote) = self.quote?;
        (state.flags & (BBO_VALID | DELAYED) == BBO_VALID
            && state.is_live(now_us, max_age_us)
            && state.bbo_digest == digest)
            .then_some(quote)
    }

    fn control(&mut self, msg: &CqgMarketDataMsg<'_>) {
        if self.state.is_some_and(|current| {
            current.epoch == msg.epoch
                && (msg.seq.control <= current.control_seq || msg.generation < current.generation)
        }) {
            return;
        }
        self.state = Some(CqgMarketState {
            epoch: msg.epoch,
            generation: msg.generation,
            rules_generation: msg.rules_generation,
            liveness_us: msg.liveness_us,
            bbo_receive_us: msg.bbo_receive_us,
            correct_price_scale: msg.price_scale_bits.map(f64::from_bits),
            actions_known: msg.actions_known,
            actions_allowed: msg.actions_allowed,
            flags: msg.flags,
            control_seq: msg.seq.control,
            bbo_digest: msg.bbo_digest,
        });
    }
}

fn apply_control_sample(
    cache: &mut HashMap<String, ContractMarket>,
    payload: &[u8],
    decode_failures: &mut u64,
    publisher_changed: bool,
) -> bool {
    match CqgMarketDataMsg::from_bytes(payload) {
        Ok(msg) => {
            if publisher_changed {
                cache.values_mut().for_each(|entry| entry.state = None);
            }
            cache.entry(msg.symbol.into()).or_default().control(&msg);
            true
        }
        Err(error) => {
            let symbol = CqgMarketDataMsg::symbol_from_header(payload);
            if let Some(entry) = symbol.and_then(|symbol| cache.get_mut(symbol)) {
                // Keep sequence high-water and cancel permission for this contract.
                if let Some(state) = &mut entry.state {
                    state.flags &= !BBO_VALID;
                }
            }
            *decode_failures = decode_failures.saturating_add(1);
            if decode_failures.is_power_of_two() {
                log::warn!("CQG market state decode failed: symbol={symbol:?} count={decode_failures} error={error:#}");
            }
            false
        }
    }
}

fn decode_bbo(payload: &[u8]) -> Option<(&str, [u8; 16], Quote)> {
    let message_type = u32::from_le_bytes(payload.get(..4)?.try_into().ok()?);
    if message_type != MktMsgType::AskBidSpread as u32 {
        return None;
    }
    let len = u32::from_le_bytes(payload.get(4..8)?.try_into().ok()?) as usize;
    if !(1..=CQG_MD_SYMBOL_BYTES).contains(&len) {
        return None;
    }
    let wire = payload.get(..48 + len)?;
    let symbol = std::str::from_utf8(&wire[8..8 + len]).ok()?;
    let quote = Quote {
        bid: AskBidSpreadMsg::get_bid_price(wire),
        bid_qty: AskBidSpreadMsg::get_bid_amount(wire),
        ask: AskBidSpreadMsg::get_ask_price(wire),
        ask_qty: AskBidSpreadMsg::get_ask_amount(wire),
        ts: AskBidSpreadMsg::get_timestamp(wire),
    };
    (quote.bid.is_finite()
        && quote.ask.is_finite()
        && quote.bid <= quote.ask
        && quote.bid_qty.is_finite()
        && quote.ask_qty.is_finite()
        && quote.bid_qty > 0.0
        && quote.ask_qty > 0.0)
        .then(|| (symbol, cqg_bbo_digest(wire), quote))
}

pub(crate) fn subscribe(slug: &str, bbo_service: &str, markets: Markets) -> Result<()> {
    let node = NodeBuilder::new()
        .name(&NodeName::new(&format!("pre_trade_{slug}_market"))?)
        .create::<ipc::Service>()?;
    let bbo = open_market_data_service(&node, bbo_service, ASKBID_HISTORY_SIZE)?;
    let bbo_sub = bbo.subscriber_builder().create()?;
    let control = node
        .service_builder(&ServiceName::new(&format!(
            "dat_pbs/{slug}/cqg_market_state"
        ))?)
        .publish_subscribe::<[u8; CQG_MD_CONTROL_BYTES]>()
        .max_publishers(1)
        .max_subscribers(10)
        .subscriber_max_buffer_size(1024)
        .history_size(512)
        .open_or_create()?;
    let control_sub = control.subscriber_builder().create()?;
    let fast = crate::runtime_flags::enable_ipc_fast_poll();
    tokio::task::spawn_local(async move {
        let mut bbo_origin = None;
        let mut control_origin = None;
        let mut decode_failures = 0;
        loop {
            let mut received = false;
            for _ in 0..128 {
                match bbo_sub.receive() {
                    Ok(Some(sample)) => {
                        received = true;
                        let mut cache = markets.borrow_mut();
                        if bbo_origin.replace(sample.origin()) != Some(sample.origin()) {
                            cache.values_mut().for_each(|entry| entry.quote = None);
                        }
                        if let Some((symbol, digest, quote)) = decode_bbo(sample.payload()) {
                            cache.entry(symbol.into()).or_default().quote = Some((digest, quote));
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        log::warn!("CQG BBO IPC receive failed: {error}");
                        bbo_origin = None;
                        markets
                            .borrow_mut()
                            .values_mut()
                            .for_each(|entry| entry.quote = None);
                        break;
                    }
                }
            }
            for _ in 0..128 {
                match control_sub.receive() {
                    Ok(Some(sample)) => {
                        received = true;
                        let mut cache = markets.borrow_mut();
                        if apply_control_sample(
                            &mut cache,
                            sample.payload(),
                            &mut decode_failures,
                            control_origin != Some(sample.origin()),
                        ) {
                            control_origin = Some(sample.origin());
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        log::warn!("CQG market-state IPC receive failed: {error}");
                        control_origin = None;
                        markets
                            .borrow_mut()
                            .values_mut()
                            .for_each(|entry| entry.state = None);
                        break;
                    }
                }
            }
            if bbo.dynamic_config().number_of_publishers() == 0 && bbo_origin.take().is_some() {
                markets
                    .borrow_mut()
                    .values_mut()
                    .for_each(|entry| entry.quote = None);
            }
            if control.dynamic_config().number_of_publishers() == 0
                && control_origin.take().is_some()
            {
                markets
                    .borrow_mut()
                    .values_mut()
                    .for_each(|entry| entry.state = None);
            }
            if received {
                tokio::task::yield_now().await;
            } else {
                crate::runtime_flags::idle_poll_wait(fast).await;
            }
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::msg::cqg_market_data_msg::CqgStreamSequences;

    fn control(symbol: &str) -> CqgMarketDataMsg<'_> {
        CqgMarketDataMsg {
            symbol,
            reason: 3,
            flags: BBO_VALID,
            actions_known: PLACE | CANCEL | MATCHING,
            actions_allowed: CANCEL,
            subscription_level: None,
            dom_type: None,
            collapsing_level: 0,
            exchange_state: None,
            epoch: 1,
            generation: 1,
            rules_generation: 1,
            seq: CqgStreamSequences {
                control: 3,
                bbo: 2,
                ..Default::default()
            },
            last_source_us: None,
            liveness_us: Some(90),
            bbo_receive_us: Some(80),
            dom_receive_us: None,
            trade_gap_from_us: None,
            bbo_digest: [1; 16],
            price_scale_bits: Some(0.25_f64.to_bits()),
        }
    }

    #[test]
    fn cqg_stalled_publisher_blocks_quote_after_liveness_budget_without_blocking_cancel() {
        let bytes = AskBidSpreadMsg::create("CL-Z26".into(), 0, -0.25, 5.0, 0.0, 2.0).to_bytes();
        let (_, digest, quote) = decode_bbo(&bytes).unwrap();
        let mut market = ContractMarket {
            quote: Some((digest, quote)),
            ..Default::default()
        };
        let mut state = control("CL-Z26");
        state.bbo_digest = digest;
        state.actions_allowed |= PLACE | MATCHING;
        let max_age = parse_max_age_us("1").unwrap();
        state.liveness_us = Some(1_000);
        state.bbo_receive_us = Some(100);
        market.control(&state);
        assert!(market.quote(2_000, max_age).is_some());
        assert!(market.quote(2_001, max_age).is_none());
        // Periodic IPC controls may continue while the WSS link is silent.
        state.seq.control += 1;
        market.control(&state);
        assert!(market.quote(2_001, max_age).is_none());
        assert!(market.state().unwrap().can_cancel());
        assert!(market.quote(999, max_age).is_none());
        assert!(parse_max_age_us("0").is_err());
    }

    #[test]
    fn cqg_quiet_quote_is_eligible_after_sixty_seconds_of_confirmed_session_liveness() {
        let bytes = AskBidSpreadMsg::create("CL-Z26".into(), 100, -0.25, 5.0, 0.0, 2.0).to_bytes();
        let (_, digest, quote) = decode_bbo(&bytes).unwrap();
        let mut market = ContractMarket {
            quote: Some((digest, quote)),
            ..Default::default()
        };
        let mut state = control("CL-Z26");
        state.bbo_digest = digest;
        state.actions_allowed |= PLACE | MATCHING;
        let now = 60_000_100;
        state.bbo_receive_us = Some(100);
        state.liveness_us = Some(now - 250_000);
        market.control(&state);
        assert!(market.state().unwrap().can_place());
        assert_eq!(
            market.quote(now, DEFAULT_MAX_AGE_MS * 1_000).unwrap().ts,
            100
        );
        state.seq.control += 1;
        state.liveness_us = None;
        state.flags &= !BBO_VALID;
        state.actions_allowed = CANCEL;
        market.control(&state);
        assert!(!market.state().unwrap().can_place());
        assert!(market.quote(now, DEFAULT_MAX_AGE_MS * 1_000).is_none());
    }

    #[test]
    fn cqg_malformed_control_invalidates_only_an_identifiable_contract() {
        let mut cache = HashMap::new();
        let mut count = 0;
        for symbol in ["CL-Z26", "CL-H27"] {
            let mut msg = control(symbol);
            let bytes = AskBidSpreadMsg::create(symbol.into(), 0, -0.25, 5.0, 0.0, 2.0).to_bytes();
            let (_, digest, quote) = decode_bbo(&bytes).unwrap();
            msg.bbo_digest = digest;
            cache.insert(
                symbol.into(),
                ContractMarket {
                    quote: Some((digest, quote)),
                    ..Default::default()
                },
            );
            apply_control_sample(&mut cache, &msg.to_bytes().unwrap(), &mut count, false);
        }
        apply_control_sample(&mut cache, &[0; 12], &mut count, true);
        assert!(cache.values().all(|entry| entry.quote(100, 50).is_some()));
        let mut bad = control("CL-Z26").to_bytes().unwrap();
        bad[7] = 128; // action allowed without being known
        apply_control_sample(&mut cache, &bad, &mut count, false);
        assert_eq!(count, 2);
        assert!(cache["CL-Z26"].quote(100, 50).is_none());
        assert!(cache["CL-Z26"].state().unwrap().can_cancel());
        assert!(cache["CL-H27"].quote(100, 50).is_some());
    }

    #[test]
    fn cqg_quote_requires_matching_control_and_cancel_survives_invalid_bbo() {
        let bytes = AskBidSpreadMsg::create("CL-Z26".into(), 0, -0.25, 5.0, 0.0, 2.0).to_bytes();
        let (_, digest, quote) = decode_bbo(&bytes).unwrap();
        let mut market = ContractMarket {
            state: None,
            quote: Some((digest, quote)),
        };
        assert!(market.quote(100, 50).is_none());
        let mut state = control("CL-Z26");
        market.control(&state);
        assert!(market.quote(100, 50).is_none());
        state.seq.control += 1;
        state.bbo_digest = digest;
        market.control(&state);
        assert_eq!(market.quote(100, 50).unwrap().bid, -0.25);
        assert_eq!(market.quote(100, 50).unwrap().ask, 0.0);
        assert!(!market.state().unwrap().can_place());
        let prior = state.clone();
        state.seq.control += 1;
        state.generation += 1;
        state.flags = 0;
        market.control(&state);
        market.control(&prior);
        assert!(market.quote(100, 50).is_none());
        assert!(market.state().unwrap().can_cancel());
        state.seq.control += 1;
        state.actions_allowed = 0;
        market.control(&state);
        assert!(!market.state().unwrap().can_cancel());
    }
}
