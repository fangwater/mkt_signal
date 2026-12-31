use crate::pre_trade::PersistChannel;
use log::warn;
use order_common::OrderStatus;
use order_common::{Order, OrderManager};
use order_common::{OrderUpdate, TradeUpdate};
use persist_common::{FillLiquidity, SignalBbo, SignalBboLeg, UnifiedOrderRecord};
use signal_common::common::TradingLeg;

#[derive(Debug, Clone, PartialEq)]
pub struct UniformPublishCtx {
    pub signal_ts: i64,
    pub from_key: Vec<u8>,
    pub signal_bbo: Option<SignalBbo>,
    pub price_offset: f64,
}

impl UniformPublishCtx {
    /// Signal `from_key` of an open whose fills are kept unhedged, else empty.
    /// The stored key is `{open client_order_id}|{signal from_key}`.
    pub fn held_open_from_key(&self) -> &[u8] {
        self.from_key
            .iter()
            .position(|byte| *byte == b'|')
            .map(|at| &self.from_key[at + 1..])
            .filter(|key| signal_common::signal_hold::is_signal_open_from_key(key))
            .unwrap_or_default()
    }
}

pub fn signal_bbo_from_legs(
    open: Option<&TradingLeg>,
    hedge: Option<&TradingLeg>,
) -> Option<SignalBbo> {
    let to_bbo = |leg: &TradingLeg| {
        SignalBboLeg::checked(
            leg.venue,
            leg.ts,
            leg.bid0,
            leg.bid_qty0,
            leg.ask0,
            leg.ask_qty0,
        )
    };
    SignalBbo::new(open.and_then(to_bbo), hedge.and_then(to_bbo))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UniformOrderEventKind {
    New,
    Terminal,
    Trade,
}

fn compute_uniform_amount_update(
    order: &Order,
    incoming_cum: f64,
    prev_cumulative_filled_qty: f64,
    status: OrderStatus,
    strategy_label: &str,
    strategy_id: i32,
) -> f64 {
    match OrderManager::compute_uniform_amount_update_from_cumulative(
        prev_cumulative_filled_qty,
        incoming_cum,
    ) {
        Some(delta) => delta,
        None => {
            warn!(
                "{}: strategy_id={} uniform {:?} amount_update rollback detected: client_order_id={} prev={:.8} incoming={:.8}",
                strategy_label,
                strategy_id,
                status,
                order.client_order_id,
                prev_cumulative_filled_qty,
                incoming_cum
            );
            0.0
        }
    }
}

pub fn build_uniform_order_record(
    order: &Order,
    create_ts: i64,
    update_ts: i64,
    status: OrderStatus,
    signal_ts: i64,
    from_key: Vec<u8>,
    signal_bbo: Option<SignalBbo>,
    price: f64,
    price_offset: f64,
    amount_update: f64,
    fill_liquidity: FillLiquidity,
) -> UnifiedOrderRecord {
    let from_key = if from_key.starts_with(persist_common::paced::PREFIX) && amount_update > 0. {
        let result = persist_common::paced::Partition::parse(&from_key).and_then(|plan| {
            let end = plan.lots(order.cumulative_filled_quantity, order.quantity)?;
            let count = plan.lots(amount_update, order.quantity)?;
            plan.fill_key(end - count, end)
        });
        result.unwrap_or_else(|e| {
            // Retain the physical fact, but with no invented allocation. Manager
            // rejects a nonzero shared fill with an empty partition.
            log::error!("invalid shared fill id={}: {e:#}", order.client_order_id);
            from_key
        })
    } else {
        from_key
    };
    let mut record = UnifiedOrderRecord {
        symbol_len: 0,
        symbol: order.symbol.as_bytes().to_vec(),
        create_ts,
        update_ts,
        signal_ts,
        submit_ts: order.timestamp.submit_t,
        local_ts: order.timestamp.local_t,
        mkt_ts: order.timestamp.mkt_t,
        client_order_id: order.client_order_id,
        venue: order.venue as u8,
        ttype: order.order_type.to_u8(),
        side: order.side.to_u8(),
        price,
        price_offset,
        amount_init: order.quantity,
        amount_update,
        status: status.to_u8(),
        from_key_len: 0,
        from_key,
        signal_bbo,
        fill_liquidity: if amount_update > 0.0 || (order.venue.is_cqg() && amount_update < 0.0) {
            fill_liquidity
        } else {
            FillLiquidity::Unknown
        },
        extension: None,
    };
    record.refresh_lengths();
    record
}

pub fn publish_uniform_order_event(
    order: &Order,
    event_kind: UniformOrderEventKind,
    event_ts: i64,
    status: OrderStatus,
    signal_ts: i64,
    from_key: Vec<u8>,
    signal_bbo: Option<SignalBbo>,
    price_override: Option<f64>,
    price_offset: f64,
    amount_update: f64,
    fill_liquidity: FillLiquidity,
) {
    let create_ts = match (order.timestamp.create_t > 0, event_kind) {
        (true, _) => order.timestamp.create_t,
        (
            false,
            UniformOrderEventKind::New
            | UniformOrderEventKind::Terminal
            | UniformOrderEventKind::Trade,
        ) => event_ts,
    };
    let price = price_override
        .filter(|p| p.is_finite() && *p > 0.0)
        .unwrap_or(order.price);

    let record = build_uniform_order_record(
        order,
        create_ts,
        event_ts,
        status,
        signal_ts,
        from_key,
        signal_bbo,
        price,
        price_offset,
        amount_update,
        fill_liquidity,
    );

    PersistChannel::with(|ch| ch.publish_uniform_order(&record));
}

pub fn publish_uniform_new_order(
    order_update: &dyn OrderUpdate,
    order: &Order,
    prev_cumulative_filled_qty: f64,
    ctx: &UniformPublishCtx,
    strategy_label: &str,
    strategy_id: i32,
) {
    let amount_update = compute_uniform_amount_update(
        order,
        order.cumulative_filled_quantity,
        prev_cumulative_filled_qty,
        order_update.status(),
        strategy_label,
        strategy_id,
    );

    publish_uniform_order_event(
        order,
        UniformOrderEventKind::New,
        order_update.event_time(),
        order_update.status(),
        ctx.signal_ts,
        ctx.from_key.clone(),
        ctx.signal_bbo,
        None,
        ctx.price_offset,
        amount_update,
        FillLiquidity::Unknown,
    );
}

pub fn publish_uniform_terminal_order(
    order_update: &dyn OrderUpdate,
    order: &Order,
    prev_cumulative_filled_qty: f64,
    ctx: &UniformPublishCtx,
    strategy_label: &str,
    strategy_id: i32,
) {
    let amount_update = compute_uniform_amount_update(
        order,
        order.cumulative_filled_quantity,
        prev_cumulative_filled_qty,
        order_update.status(),
        strategy_label,
        strategy_id,
    );

    publish_uniform_order_event(
        order,
        UniformOrderEventKind::Terminal,
        order_update.event_time(),
        order_update.status(),
        ctx.signal_ts,
        ctx.from_key.clone(),
        ctx.signal_bbo,
        None,
        ctx.price_offset,
        amount_update,
        FillLiquidity::Unknown,
    );
}

pub fn publish_uniform_trade_order(
    trade: &dyn TradeUpdate,
    order: &Order,
    prev_cumulative_filled_qty: f64,
    status: OrderStatus,
    ctx: &UniformPublishCtx,
    strategy_label: &str,
    strategy_id: i32,
) {
    if !matches!(status, OrderStatus::PartiallyFilled | OrderStatus::Filled) {
        return;
    }

    let amount_update = if order.venue.is_cqg() {
        let Some(delta) = trade.last_filled_quantity() else {
            return;
        };
        delta
    } else {
        compute_uniform_amount_update(
            order,
            trade.cumulative_filled_quantity(),
            prev_cumulative_filled_qty,
            status,
            strategy_label,
            strategy_id,
        )
    };

    publish_uniform_order_event(
        order,
        UniformOrderEventKind::Trade,
        trade.event_time(),
        status,
        ctx.signal_ts,
        ctx.from_key.clone(),
        ctx.signal_bbo,
        Some(trade.price()),
        ctx.price_offset,
        amount_update,
        uniform_trade_liquidity(trade, amount_update),
    );
}

fn uniform_trade_liquidity(trade: &dyn TradeUpdate, amount_update: f64) -> FillLiquidity {
    // A cumulative update may cover missed fills with different roles. The
    // latest fill's role applies only when its quantity covers the whole delta.
    if let Some(last_fill) = trade.last_filled_quantity() {
        let roundoff = 4.0 * f64::EPSILON * trade.cumulative_filled_quantity().abs();
        if (amount_update - last_fill).abs() > roundoff {
            return FillLiquidity::Unknown;
        }
    }
    FillLiquidity::from_is_maker(trade.factual_is_maker())
}

pub fn publish_uniform_trade_order_from_order_update(
    order_update: &dyn OrderUpdate,
    order: &Order,
    prev_cumulative_filled_qty: f64,
    ctx: &UniformPublishCtx,
    strategy_label: &str,
    strategy_id: i32,
) {
    let status = order_update.status();
    if !matches!(status, OrderStatus::PartiallyFilled | OrderStatus::Filled) {
        return;
    }

    let amount_update = compute_uniform_amount_update(
        order,
        order.cumulative_filled_quantity,
        prev_cumulative_filled_qty,
        status,
        strategy_label,
        strategy_id,
    );

    publish_uniform_order_event(
        order,
        UniformOrderEventKind::Trade,
        order_update.event_time(),
        status,
        ctx.signal_ts,
        ctx.from_key.clone(),
        ctx.signal_bbo,
        None,
        ctx.price_offset,
        amount_update,
        FillLiquidity::Unknown,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_parsers::account_event::okex_account_event_parser::OkexAccountEventParser;
    use mkt_parsers::account_event::{AccountEventSink, Parser};
    use mkt_parsers::msg::basic_account_msg::{split_basic_account_event, OkexOrderMsg};
    use order_common::TradingVenue;

    #[test]
    fn paced_uniform_physical_partial_and_cancel_preserve_per_event_lot_evidence() {
        use order_common::{OrderType, Side};
        use persist_common::paced::{Leg, Partition};
        let plan = Partition(vec![
            Leg("batch_exec:a".into(), 123, 20, 0),
            Leg("batch_exec:b".into(), 125, 10, 0),
        ]);
        let mut order = Order::new(
            TradingVenue::BinanceFutures,
            77,
            OrderType::Limit,
            "ETHUSDT".into(),
            Side::Buy,
            0.30,
            100.,
            false,
            1.,
            None,
            true,
        );
        for (prev, next, status, role) in [
            (0, 12, OrderStatus::PartiallyFilled, FillLiquidity::Maker),
            (12, 21, OrderStatus::Canceled, FillLiquidity::Taker),
        ] {
            order.cumulative_filled_quantity = next as f64 * 0.01;
            let qty = (next - prev) as f64 * 0.01;
            let record = build_uniform_order_record(
                &order,
                1,
                2,
                status,
                1,
                plan.key().unwrap(),
                None,
                100.,
                0.,
                qty,
                role,
            );
            assert_eq!(record.from_key, plan.fill_key(prev, next).unwrap());
            assert_eq!(record.from_key.len(), record.from_key_len as usize);
            assert_eq!(record.amount_init, 0.30);
            assert_eq!(record.amount_update, qty);
            assert_eq!(record.fill_liquidity, role);
        }
    }

    #[test]
    fn signal_bbo_from_legs_preserves_slots_and_quantities() {
        let open =
            TradingLeg::new_with_qty(TradingVenue::BinanceMargin, 100.0, 2.0, 100.1, 3.0, 11);
        let hedge =
            TradingLeg::new_with_qty(TradingVenue::BinanceFutures, 99.9, 4.0, 100.0, 5.0, 12);

        let dual = signal_bbo_from_legs(Some(&open), Some(&hedge)).unwrap();
        assert_eq!(dual.open.unwrap().bid_qty, 2.0);
        assert_eq!(dual.open.unwrap().ask_qty, 3.0);
        assert_eq!(dual.hedge.unwrap().bid_qty, 4.0);
        assert_eq!(dual.hedge.unwrap().ask_qty, 5.0);

        let hedge_only = signal_bbo_from_legs(None, Some(&hedge)).unwrap();
        assert!(hedge_only.open.is_none());
        assert_eq!(hedge_only.hedge.unwrap().ts, 12);

        let missing_qty = TradingLeg::new(TradingVenue::BinanceMargin, 100.0, 100.1, 13);
        assert!(signal_bbo_from_legs(Some(&missing_qty), None).is_none());
    }

    #[test]
    fn okx_order_role_applies_only_to_a_single_fill_delta() {
        #[derive(Default)]
        struct Sink(std::cell::RefCell<Option<bytes::Bytes>>);

        impl AccountEventSink for Sink {
            fn emit(&self, msg: bytes::Bytes) -> bool {
                self.0.replace(Some(msg));
                true
            }
        }

        let parser = OkexAccountEventParser::new();
        let sink = Sink::default();
        let message = bytes::Bytes::from_static(
            br#"{
            "arg":{"channel":"orders","instType":"SWAP"},
            "data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","ordId":"42",
                     "clOrdId":"43","tradeId":"7","state":"partially_filled",
                     "side":"buy","ordType":"limit","fillPx":"70000","fillSz":"0.1",
                     "accFillSz":"0.3","execType":"T"}]
        }"#,
        );
        assert_eq!(parser.parse(message, &sink), 1);
        let event = sink.0.into_inner().unwrap();
        let (_, _, payload) = split_basic_account_event(&event).unwrap();
        let update = OkexOrderMsg::from_bytes(payload).unwrap();

        let cumulative = TradeUpdate::cumulative_filled_quantity(&update);
        let delta =
            OrderManager::compute_uniform_amount_update_from_cumulative(0.2, cumulative).unwrap();
        assert_eq!(
            uniform_trade_liquidity(&update, delta),
            FillLiquidity::Taker
        );
        assert_eq!(
            uniform_trade_liquidity(&update, cumulative),
            FillLiquidity::Unknown
        );
    }
}
