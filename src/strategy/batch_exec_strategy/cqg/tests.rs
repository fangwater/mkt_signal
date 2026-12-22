use super::targets::parse_targets;
use super::*;
use crate::pre_trade::batch_exec_config::BatchExecRedisValue;
use crate::pre_trade::{
    cqg_account::OrderInput,
    manager_market_rules::{CqgListingStatus, CqgPriceBand},
};
use crate::strategy::batch_exec_strategy::lot_exec::{
    strategy_key, BASELINE_FILL_LIMIT, CLOSED_ORDER_LIMIT, QUERY_ATTEMPTS,
};
use cqg::{
    price::{PriceGrid, PriceScale},
    proto::metadata_2::TickSizeByPrice,
};
use mkt_parsers::msg::basic_account_msg::BasicAccountEventType as Event;
use order_common::{
    cqg_updates::{encode_fact_payload, trade_fact_id, Identity},
    ExecutionType, OrderQuantizedValue, OrderStatus, OrderType, TimeInForce, TradeRequestType,
};
use persist_common::{FillLiquidity, UNIFORM_ORDER_TYPE_INTERNAL_CROSS};
use serde_json::json;
use trade_engine::{cqg_ws::NewOrderParams, trade_request::PreparedTradeRequest};
use trade_signal::common::Quote;

type LocalOrder = lot_exec::LocalOrder<Cqg>;
const CME: TradingVenue = TradingVenue::CmeFutures;
const SYMBOL: &str = "EP-Z26";
const NEXT: &str = "EP-H27";
const NOW: i64 = 100 * SECOND;

fn config() -> Config {
    toml::from_str(&format!(
        r#"
        [defaults]
        max_order_contracts = 4
        max_position_contracts = 8
        max_slippage_ticks = 1

        [contracts."{SYMBOL}".margin]
        currency = "USD"
        per_contract = 2000
        budget = 16000

        [contracts."{NEXT}".margin]
        currency = "USD"
        per_contract = 2000
        budget = 16000
        "#
    ))
    .unwrap()
}

fn rule() -> CqgMarketRule {
    CqgMarketRule {
        status: CqgListingStatus::Trading,
        expires_at_us: NOW + 600 * SECOND,
        trade_size_increment: 1,
        max_order_qty: 3,
        quote_currency: "USD".into(),
        amount_multiplier: 50.0,
        prices: PriceGrid::new(
            PriceScale::new(0.25).unwrap(),
            0.25,
            12.5,
            &[
                TickSizeByPrice {
                    boundary_price: -10.0,
                    tick_size: 0.5,
                    tick_value: 25.0,
                },
                TickSizeByPrice {
                    boundary_price: 0.0,
                    tick_size: 0.25,
                    tick_value: 12.5,
                },
                TickSizeByPrice {
                    boundary_price: 10.0,
                    tick_size: 0.5,
                    tick_value: 25.0,
                },
            ],
        )
        .unwrap(),
        price_band: Some(CqgPriceBand {
            lower: -48,
            upper: 48,
            valid_until_us: NOW + 600 * SECOND,
        }),
    }
}

fn market(bid: f64, ask: f64) -> Market {
    Market {
        can_place: true,
        scale: Some(0.25),
        deadline: NOW + 600 * SECOND,
        generation: [1, 1, 1],
        quote: Some(Quote {
            bid,
            ask,
            bid_qty: 15.0,
            ask_qty: 15.0,
            ts: NOW,
        }),
    }
}

fn position(net_contracts: i64, observed_us: i64) -> CqgPosition {
    CqgPosition::Verified {
        net_contracts,
        observed_us,
    }
}

fn round(net: i64) -> Round<'static> {
    Round {
        venue: CME,
        symbol: SYMBOL,
        now: NOW,
        observation: position(net, NOW - 1),
        ready: true,
        reserved: Reservations::default(),
    }
}

fn funds(available: f64) -> BuyingPower<'static> {
    BuyingPower {
        currency: Some("USD"),
        remaining: Some(available),
        observed_us: NOW - 1,
    }
}

fn standing(target: i64, net: i64) -> Contract {
    let mut state = Contract::default();
    state.set_target("alpha", target);
    state.observe_position(SYMBOL, position(net, NOW - 1), true, false, 1);
    state
}

fn order_from_plan(plan: &Plan, id: i64) -> Order {
    let mut order = Order::new(
        CME,
        id,
        OrderType::Limit,
        SYMBOL.to_owned(),
        plan.side,
        plan.qty as f64,
        plan.price,
        plan.native_close,
        1.0,
        None,
        false,
    );
    order.set_create_time(NOW);
    order.set_quantity_qv(OrderQuantizedValue::new(1, 0, plan.qty as i64));
    order
}

fn identity(client_order_id: i64) -> Identity {
    Identity {
        account_id: 9,
        venue: CME,
        symbol: SYMBOL.to_owned(),
        public_order_id: 53,
        client_order_id,
        chain_order_id: "chain1".to_owned(),
        order_id: "o1".to_owned(),
        original_cl_id: None,
    }
}

fn trade(client_order_id: i64, delta: i64, filled: u64) -> TradeFact {
    let identity = identity(client_order_id);
    let trade_id = "exchange-trade".to_owned();
    TradeFact {
        fact_id: trade_fact_id(&identity, &trade_id, 7, None),
        identity,
        trade_id,
        received_us: NOW + 3,
        event_us: NOW + 2,
        trade_us: NOW + 2,
        trans_id: 7,
        reversal_trans_id: None,
        side: Side::Buy,
        price: -0.25,
        native: Default::default(),
        delta,
        filled,
        maker: Some(false),
        commission: None,
    }
}

fn wire(event: Event, sequence: u64, fact: &impl serde::Serialize) -> OrderInput {
    CqgAccount::replay_test_order(
        event,
        &encode_fact_payload(sequence, &serde_json::to_vec(fact).unwrap()),
        NOW + SECOND,
    )
    .unwrap()
    .unwrap()
}

#[test]
fn cqg_batch_fak_partial_terminal_requires_facts_then_plans_residual() {
    CqgAccount::install_test_account();
    let mut state = standing(3, 0);
    let market = Some(market(-0.50, -0.25));
    let rule = rule();
    let config = config();
    let funds = funds(10_000.0);
    let round = round(0);
    let (plan, _) = state
        .place_plan(round, Some(&rule), market, &funds, &config)
        .unwrap();
    assert_eq!((plan.side, plan.qty, plan.price), (Side::Buy, 3, 0.0));
    let order = order_from_plan(&plan, 49);
    let request = prepare_new_order(&order, NOW, plan.valid_until_us).unwrap();
    let request = PreparedTradeRequest::from_bytes(&request.to_bytes()).unwrap();
    let params: NewOrderParams = serde_json::from_slice(request.params_slice()).unwrap();
    assert_eq!(request.req_type(), TradeRequestType::CqgNewOrder);
    assert_eq!(params.contract, format!("CME:{SYMBOL}"));
    assert_eq!(params.qty, 3);
    state.orders.insert(49, LocalOrder::new(order, NOW));
    state.pending_orders.insert(49);

    let terminal = OrderFact {
        identity: identity(49),
        event_us: NOW + 5,
        received_us: NOW + 6,
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::IOC,
        post_only: false,
        price: params.limit_price,
        qty: 3,
        filled: 1,
        remaining: Some(0),
        status: OrderStatus::Canceled,
        execution: ExecutionType::Canceled,
        native_status: 7,
        native: Default::default(),
        amendment: None,
        reconciling: false,
    };
    let OrderInput::Lifecycle(terminal) = wire(Event::OrderUpdate, 1, &terminal) else {
        panic!("lifecycle")
    };
    let local = state.orders.get_mut(&49).unwrap();
    local.terminal = Some((terminal.filled, !terminal.reconciling));
    local.finish_if_complete(NOW + 6);
    assert!(local.finished_us.is_none());
    assert!(state
        .place_plan(round, Some(&rule), market, &funds, &config)
        .is_err());

    let fill = trade(49, 1, 1);
    let OrderInput::Fill(fill) = wire(Event::TradeUpdateLite, 2, &fill) else {
        panic!("fill")
    };
    let (allocations, _) = state.apply_fill(&fill).unwrap();
    assert_eq!(allocations, [("alpha".to_owned(), 1)]);
    assert!(state.orders[&49].finished_us.is_some());
    state.archive(49);
    assert_eq!(state.ledger.net(), 1);
    state.observe_position(SYMBOL, round.observation, true, false, 1);
    assert!(state.position.mismatch);
    assert!(state
        .place_plan(round, Some(&rule), market, &funds, &config)
        .is_err());
    let verified = position(1, NOW + 9);
    state.observe_position(SYMBOL, verified, true, false, 1);
    let (plan, _) = state
        .place_plan(
            Round {
                observation: verified,
                ..round
            },
            Some(&rule),
            market,
            &funds,
            &config,
        )
        .unwrap();
    assert_eq!(plan.qty, 2);
    assert_eq!(state.position.net, Some(1));
    assert_eq!(state.ledger.net(), 1);
}

#[test]
fn cqg_batch_cross_uses_valid_mid_and_publishes_two_zero_sum_legs() {
    let mut state = standing(4, 0);
    state.set_target("beta", -4);
    let mut rows = Vec::new();
    assert!(!state
        .cross(round(0), None, |_| panic!("no midpoint"))
        .unwrap());
    assert_eq!(state.ledger.net(), 0);
    assert!(state
        .cross(round(0), Some((-0.125, NOW - 1)), |rec| {
            rows.push(rec);
            Ok(())
        })
        .unwrap());
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].from_key, b"batch_exec:alpha");
    assert_eq!(rows[1].from_key, b"batch_exec:beta");
    assert_eq!(
        (rows[0].side, rows[1].side),
        (Side::Buy.to_u8(), Side::Sell.to_u8())
    );
    assert!(rows
        .iter()
        .all(|row| row.ttype == UNIFORM_ORDER_TYPE_INTERNAL_CROSS
            && row.amount_update == 4.0
            && row.price == -0.125));
    assert_eq!(state.ledger.lots("alpha"), 4);
    assert_eq!(state.ledger.lots("beta"), -4);
    assert_eq!(state.ledger.net(), 0);

    CqgAccount::install_test_account();
    let local = local_order_extension(None).unwrap().cqg.unwrap();
    assert_eq!(local.account_id, 9);
    assert_eq!(local.liquidity, FillLiquidity::Unknown as u8);
    assert_eq!(local.trade_id, None);
}

#[test]
fn cqg_batch_backoff_is_contract_local_and_resets_only_on_net_change_or_owned_fill() {
    let mut exec = Exec::new(CME, config());
    exec.import_targets(vec![(
        "alpha".into(),
        Some(1),
        BTreeMap::from([(SYMBOL.to_owned(), 3), (NEXT.to_owned(), 2)]),
    )]);
    for expected in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
        let state = exec.contracts.get_mut(SYMBOL).unwrap();
        state.backoff.reject(NOW);
        assert_eq!(state.backoff.until, NOW + expected * SECOND);
    }
    assert_eq!(exec.contracts[NEXT].backoff.until, 0);
    exec.import_targets(vec![(
        "alpha".into(),
        Some(2),
        BTreeMap::from([(SYMBOL.to_owned(), 3)]),
    )]);
    assert_eq!(exec.contracts[SYMBOL].backoff.delay, 300 * SECOND);
    exec.import_targets(vec![
        (
            "alpha".into(),
            Some(3),
            BTreeMap::from([(SYMBOL.to_owned(), 4)]),
        ),
        (
            "beta".into(),
            Some(3),
            BTreeMap::from([(SYMBOL.to_owned(), -1)]),
        ),
    ]);
    assert_eq!(exec.contracts[SYMBOL].backoff.delay, 300 * SECOND);

    let state = exec.contracts.get_mut(SYMBOL).unwrap();
    state.observe_position(SYMBOL, position(0, NOW - 1), true, false, 1);
    state.apply_fill(&trade(0, 1, 1)).unwrap();
    assert_eq!(state.backoff.delay, 300 * SECOND);
    state.orders.insert(
        7,
        LocalOrder::new(
            order_from_plan(
                &Plan {
                    side: Side::Buy,
                    qty: 1,
                    price: 0.0,
                    valid_until_us: NOW + SECOND,
                    native_close: false,
                    expands: true,
                    quote_stamp: risk::QuoteStamp {
                        generation: [1, 1, 1],
                        book: [0; 4],
                    },
                },
                7,
            ),
            NOW,
        ),
    );
    state.apply_fill(&trade(7, 1, 1)).unwrap();
    assert_eq!(state.backoff.delay, 0);
    state.backoff.reject(NOW);
    exec.import_targets(vec![(
        "alpha".into(),
        Some(4),
        BTreeMap::from([(SYMBOL.to_owned(), 5)]),
    )]);
    assert_eq!(exec.contracts[SYMBOL].backoff.delay, 0);
}

#[test]
fn cqg_batch_waits_for_control_bbo_rules_and_ready_without_dropping_target() {
    let mut state = standing(3, 0);
    let original = round(0);
    let rule = rule();
    let quote = market(2.0, 2.25);
    let cfg = config();
    let funds = funds(12_000.0);
    for (round, market, rule, expected) in [
        (
            Round {
                ready: false,
                ..original
            },
            Some(quote),
            Some(&rule),
            "ORDERS",
        ),
        (
            original,
            Some(Market {
                can_place: false,
                ..quote
            }),
            Some(&rule),
            "PLACE",
        ),
        (
            original,
            Some(Market {
                quote: None,
                ..quote
            }),
            Some(&rule),
            "stale",
        ),
        (
            original,
            Some(Market {
                deadline: NOW,
                ..quote
            }),
            Some(&rule),
            "expired",
        ),
        (original, Some(quote), None, "rules"),
    ] {
        let error = state
            .place_plan(round, rule, market, &funds, &cfg)
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(state.target(), 3);
    }
    assert_eq!(
        state
            .place_plan(original, Some(&rule), Some(quote), &funds, &cfg)
            .unwrap()
            .0
            .qty,
        3
    );
}

#[test]
fn cqg_batch_cross_zero_unknown_position_and_quantity_caps() {
    let mut state = standing(-8, 2);
    let mut rule = rule();
    let market = Some(market(0.5, 0.75));
    let cfg = config();
    let round = round(2);
    let plan = state
        .place_plan(round, Some(&rule), market, &BuyingPower::default(), &cfg)
        .unwrap()
        .0;
    assert_eq!(
        (plan.side, plan.qty, plan.expands, plan.native_close),
        (Side::Sell, 2, false, false)
    );
    let unknown = Round {
        observation: CqgPosition::Stale,
        ..round
    };
    assert!(
        state
            .place_plan(unknown, Some(&rule), market, &BuyingPower::default(), &cfg)
            .unwrap()
            .0
            .native_close
    );
    state.position.apply(-2).unwrap();
    state.ledger.reconcile(0).unwrap();
    assert!(state
        .place_plan(unknown, Some(&rule), market, &funds(20_000.0), &cfg)
        .is_err());
    assert!(state
        .place_plan(round, Some(&rule), market, &BuyingPower::default(), &cfg)
        .is_err());
    assert_eq!(
        state
            .place_plan(round, Some(&rule), market, &funds(20_000.0), &cfg)
            .unwrap()
            .0
            .qty,
        3
    );
    rule.max_order_qty = 10;
    rule.trade_size_increment = 2;
    assert_eq!(
        state
            .place_plan(round, Some(&rule), market, &funds(20_000.0), &cfg)
            .unwrap()
            .0
            .qty,
        4
    );

    let no_baseline = &mut Contract::default();
    no_baseline.set_target("alpha", -2);
    assert!(no_baseline
        .place_plan(unknown, Some(&rule), market, &funds(20_000.0), &cfg)
        .is_err());
}

#[test]
fn cqg_batch_conservative_ticks_price_bands_and_working_reservations() {
    let mut state = standing(8, 0);
    let mut rule = rule();
    let cfg = config();
    let cash = funds(10_000.0);
    let mut round = round(0);
    // Ask 10.0 starts the half-point tick band. The 0.25 cap cannot reach 10.5.
    let plan = state
        .place_plan(round, Some(&rule), Some(market(9.75, 10.0)), &cash, &cfg)
        .unwrap()
        .0;
    assert_eq!(plan.price, 10.0);
    rule.price_band.as_mut().unwrap().upper = 39;
    assert!(state
        .place_plan(round, Some(&rule), Some(market(9.75, 10.0)), &cash, &cfg)
        .is_err());
    rule.price_band.as_mut().unwrap().upper = 48;
    round.reserved.add(Side::Buy, 4);
    let cash_with_pending = funds(2_000.0);
    let plan = state
        .place_plan(
            round,
            Some(&rule),
            Some(market(-10.0, -9.75)),
            &cash_with_pending,
            &cfg,
        )
        .unwrap()
        .0;
    assert_eq!(plan.qty, 1);
    assert_eq!(plan.price, -9.5);
    round.reserved.reconciling = true;
    assert!(state
        .place_plan(round, Some(&rule), Some(market(-10.0, -9.75)), &cash, &cfg)
        .is_err());

    let mut sell = standing(-8, 0);
    let r = Round {
        reserved: Reservations::default(),
        ..round
    };
    let plan = sell
        .place_plan(r, Some(&rule), Some(market(-10.0, -9.75)), &cash, &cfg)
        .unwrap()
        .0;
    assert_eq!(plan.price, -10.0);
    rule.price_band.as_mut().unwrap().lower = -39;
    assert!(sell
        .place_plan(r, Some(&rule), Some(market(-10.0, -9.75)), &cash, &cfg)
        .is_err());
}

#[test]
fn cqg_manager_requires_native_scope_integer_and_explicit_roll_zero() {
    let mut exec = Exec::new(CME, config());
    let key = "batch_exec:alpha";
    let is_known = |symbol: &str| [SYMBOL, NEXT, "THIRD"].contains(&symbol);
    let (revision, targets) = parse_targets(
        CME,
        key,
        json!({
            "updated_at_us": 1, "targets": {(SYMBOL): {"qty": 3}}
        }),
        is_known,
    )
    .unwrap();
    exec.import_targets(vec![("alpha".into(), revision, targets)]);
    let (revision, targets) = parse_targets(CME, key, json!({
        "updated_at_us": 2, "targets": {(NEXT): {"qty": -4}, "THIRD": 1.5, "UNKNOWN": 1, "NYMEX:CLZ26": 7}
    }), is_known).unwrap();
    assert_eq!(targets, BTreeMap::from([(NEXT.to_owned(), -4)]));
    exec.import_targets(vec![("alpha".into(), revision, targets)]);
    assert_eq!(exec.contracts[SYMBOL].target(), 3);
    assert_eq!(exec.contracts[NEXT].target(), -4);
    let (revision, targets) = parse_targets(CME, key, json!({
        "updated_at_us": 3, "targets": {(SYMBOL): {"qty": 0}, (NEXT): {"qty": 9_007_199_254_740_993_i64}}
    }), is_known).unwrap();
    exec.import_targets(vec![("alpha".into(), revision, targets)]);
    assert_eq!(exec.contracts[SYMBOL].target(), 0);
    assert_eq!(exec.contracts[NEXT].target(), -4);
    assert!(BatchExecRedisValue::cqg_scoped_target(CME, "CBOT:EP-Z26", 0, is_known).is_err());
    assert_eq!(
        BatchExecRedisValue::cqg_scoped_target(CME, "CME:EP-Z26", -7, is_known).unwrap(),
        (SYMBOL.to_owned(), -7)
    );
}

#[test]
fn cqg_manager_rejects_chase_grid_pov_and_other_algorithms() {
    for algorithm in ["chase", "grid", "pov", "ctaker"] {
        let error = parse_targets(
            CME,
            "batch_exec:alpha",
            json!({
                "algorithm": algorithm, "targets": {(SYMBOL): 1}
            }),
            |_| true,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("only Batch/taker"), "{error}");
    }
    assert!(parse_targets(
        CME,
        "batch_exec:alpha",
        json!({
            "targets": {(SYMBOL): 1}, "symbol_overrides": {(SYMBOL): {"algorithm": "grid"}}
        }),
        |_| true
    )
    .is_err());
}

#[test]
fn cqg_batch_one_lot_fills_close_sorted_strategy_gaps_and_reverse_original_owner() {
    let mut state = standing(-3, 0);
    state.set_target("beta", -1);
    let (plan, _) = state
        .place_plan(
            round(0),
            Some(&rule()),
            Some(market(0.0, 0.25)),
            &funds(12_000.0),
            &config(),
        )
        .unwrap();
    let mut order = order_from_plan(&plan, 7);
    order.quantity = 4.0;
    state.orders.insert(7, LocalOrder::new(order, NOW));
    for (index, owner) in ["alpha", "alpha", "alpha", "beta"].into_iter().enumerate() {
        let mut fill = trade(7, 1, (index + 1) as u64);
        fill.side = Side::Sell;
        fill.trans_id = 7 + index as u64;
        let (changes, _) = state.apply_fill(&fill).unwrap();
        assert_eq!(changes, [(owner.to_owned(), -1)]);
    }
    assert_eq!(state.ledger.net(), -4);
    assert_eq!(state.ledger.lots(CQG_UNALLOCATED), 0);
    assert_eq!(state.ledger.lots("alpha"), -3);
    assert_eq!(state.ledger.lots("beta"), -1);
    state.set_target("alpha", 0);
    let mut reversal = trade(7, -1, 3);
    reversal.side = Side::Sell;
    reversal.reversal_trans_id = Some(7);
    let (changes, _) = state.apply_fill(&reversal).unwrap();
    assert_eq!(changes, [("alpha".to_owned(), 1)]);
    assert_eq!(state.ledger.net(), -3);
}

#[test]
fn cqg_batch_action_rejection_keeps_other_contract_eligible_and_deferral_separate() {
    use order_common::TradeEngineResponseMessage;
    use runtime_common::exchange::Exchange;

    let plan = Plan {
        side: Side::Buy,
        qty: 1,
        price: 0.0,
        valid_until_us: NOW + SECOND,
        native_close: false,
        expands: true,
        quote_stamp: risk::QuoteStamp {
            generation: [1, 1, 1],
            book: [0; 4],
        },
    };
    let order = order_from_plan(&plan, 59);
    let mut state = standing(4, 0);
    state.orders.insert(59, LocalOrder::new(order.clone(), NOW));
    let mut exec = Exec::new(CME, config());
    exec.contracts.insert(SYMBOL.into(), state);
    exec.contracts.insert(NEXT.into(), standing(2, 0));
    EXEC.with(|owner| *owner.borrow_mut() = Some(exec));
    let rejected = TradeEngineResponseMessage::new(
        422,
        TradeRequestType::CqgNewOrder as u32,
        Exchange::Cqg as u32,
        order.client_order_id,
        901,
    );
    action_response(&order, CqgAction::Place, true, &rejected);
    action_response(&order, CqgAction::Place, true, &rejected);
    with_exec(|exec| {
        assert_eq!(exec.contracts[SYMBOL].backoff.delay, SECOND);
        assert_eq!(exec.contracts[NEXT].backoff.delay, 0);
        let next = exec.contracts.get_mut(NEXT).unwrap();
        assert_eq!(
            next.place_plan(
                Round {
                    symbol: NEXT,
                    ..round(0)
                },
                Some(&rule()),
                Some(market(0.25, 0.5)),
                &funds(10_000.0),
                &exec.config
            )
            .unwrap()
            .0
            .qty,
            2
        );
    });
    let quota = TradeEngineResponseMessage::new(
        429,
        TradeRequestType::CqgNewOrder as u32,
        Exchange::Cqg as u32,
        order.client_order_id,
        0,
    );
    action_response(&order, CqgAction::Place, false, &quota);
    with_exec(|exec| assert_eq!(exec.contracts[SYMBOL].backoff.delay, SECOND));
    EXEC.with(|owner| *owner.borrow_mut() = None);
}

#[test]
fn cqg_batch_position_recovery_preserves_confirmed_fills_and_redis_contracts() {
    let mut state = standing(0, 2);
    let fill = trade(0, 1, 1);
    state.apply_fill(&fill).unwrap();
    assert_eq!(state.ledger.net(), 3);
    // An account update can race ahead of the trade stream. Expansion
    // remains blocked during the disagreement and resumes when the fact arrives.
    state.observe_position(SYMBOL, position(4, NOW + 2), true, true, 1);
    assert!(state.position.mismatch);
    assert_eq!(
        state.position.risk_position(position(4, NOW + 2)),
        Some((3, false))
    );
    state.apply_fill(&fill).unwrap();
    assert_eq!(state.ledger.net(), 4);
    assert!(!state.position.mismatch);

    // A delayed recovery snapshot cannot rewind the trade projection.
    state.observe_position(SYMBOL, position(2, NOW + 1), true, true, 2);
    assert_eq!(state.position.net, Some(4));
    state.observe_position(SYMBOL, position(0, NOW + 10), true, false, 3);
    assert_eq!(state.ledger.net(), 0);
    state
        .ledger
        .apply(&[("alpha".to_owned(), -2), (CQG_UNALLOCATED.to_owned(), 1)])
        .unwrap();
    let snapshot = crate::pre_trade::exec_position_ledger::ExecPositionLedger::from_lots(
        [(SYMBOL, &state.ledger)].into_iter(),
        NOW,
    );
    let disk_value = serde_json::to_value(snapshot).unwrap();
    assert!(disk_value["positions"]["alpha"][SYMBOL] == -2.0);
    let restored = serde_json::from_value::<
        crate::pre_trade::exec_position_ledger::ExecPositionLedger,
    >(disk_value)
    .unwrap()
    .into_cqg(CME)
    .unwrap();
    assert_eq!(restored[SYMBOL].net(), -1);
}

#[test]
fn cqg_batch_cross_recovers_unallocated_and_retired_short_lots() {
    // Same transfer cases as the shared ledger's
    // unallocated_account_position_moves_to_matching_strategies_first and
    // strategy_missing_from_targets_is_flattened.
    let mut state = standing(-4, -4);
    state
        .ledger
        .apply(&[("retired".into(), -2), (CQG_UNALLOCATED.into(), 2)])
        .unwrap();
    let mut from_keys = Vec::new();
    assert!(state
        .cross(round(-4), Some((0.0, NOW)), |row| {
            assert_eq!(row.ttype, UNIFORM_ORDER_TYPE_INTERNAL_CROSS);
            from_keys.push(row.from_key);
            Ok(())
        })
        .unwrap());
    assert_eq!(
        from_keys,
        [
            strategy_key(CQG_UNALLOCATED),
            strategy_key("alpha"),
            strategy_key("retired"),
            strategy_key("alpha")
        ]
    );
    assert_eq!(state.ledger.lots("alpha"), -4);
    assert_eq!(state.ledger.lots("retired"), 0);
    assert_eq!(state.ledger.lots(CQG_UNALLOCATED), 0);
    assert_eq!(state.ledger.net(), -4);
}

#[test]
fn cqg_batch_bad_fill_applies_no_effects_and_same_generation_recovers() {
    let mut state = standing(-CQG_MAX_CONTRACTS, 0);
    state
        .ledger
        .apply(&[
            ("alpha".into(), -CQG_MAX_CONTRACTS),
            (CQG_UNALLOCATED.into(), CQG_MAX_CONTRACTS),
        ])
        .unwrap();
    let plan = Plan {
        side: Side::Buy,
        qty: 1,
        price: 0.0,
        valid_until_us: NOW + SECOND,
        expands: true,
        native_close: false,
        quote_stamp: risk::QuoteStamp {
            generation: [1, 1, 1],
            book: [0; 4],
        },
    };
    state
        .orders
        .insert(70, LocalOrder::new(order_from_plan(&plan, 70), NOW));
    state.pending_orders.insert(70);
    let mut exec = Exec::new(CME, config());
    exec.contracts.insert(SYMBOL.to_owned(), state);
    let fill = trade(70, 1, 1);
    // No target gap can absorb the buy, and the remainder would exceed the
    // exact integer limit. The persistence caller must see no accepted fill.
    assert!(exec.accept_fill(&fill).is_none());
    let state = exec.contracts.get_mut(SYMBOL).unwrap();
    assert_eq!(state.position.net, Some(0));
    assert_eq!(state.ledger.lots(CQG_UNALLOCATED), CQG_MAX_CONTRACTS);
    assert_eq!(state.orders[&70].fills.filled, 0);
    assert!(state.orders[&70].fills.attribution.is_empty());
    assert!(state.ledger_fault);
    assert_eq!(exec.generation, 0);

    let mut wrong_symbol = trade(70, 1, 1);
    wrong_symbol.identity.symbol = NEXT.to_owned();
    assert!(exec.accept_fill(&wrong_symbol).is_none());
    assert!(!exec.contracts.contains_key(NEXT));
    let state = exec.contracts.get_mut(SYMBOL).unwrap();
    state.archive(70);
    state.observe_position(SYMBOL, position(-1, NOW + 7), true, false, 1);
    assert!(!state.ledger_fault);
    assert_eq!(state.position.net, Some(-1));
    assert_eq!(state.ledger.net(), -1);
}

#[test]
fn cqg_batch_skipped_cross_and_ledger_fault_still_allow_native_reduction() {
    let mut state = standing(0, 3);
    state.set_target("beta", -2);
    state.set_target("gamma", 1);
    let stale = Round {
        observation: CqgPosition::Stale,
        ..round(3)
    };
    assert!(!state
        .cross(stale, Some((0.125, NOW)), |_| panic!("unverified cross"))
        .unwrap());
    assert!(!state
        .cross(round(3), None, |_| panic!("missing mid"))
        .unwrap());
    state.ledger_fault = true;
    let (plan, _) = state
        .place_plan(
            stale,
            Some(&rule()),
            Some(market(0.0, 0.25)),
            &BuyingPower::default(),
            &config(),
        )
        .unwrap();
    assert_eq!(
        (plan.side, plan.qty, plan.native_close),
        (Side::Sell, 3, true)
    );
    let mut unverified = standing(4, 3);
    unverified.ledger_fault = true;
    assert!(unverified
        .place_plan(
            round(3),
            Some(&rule()),
            Some(market(0.0, 0.25)),
            &funds(30_000.0),
            &config()
        )
        .is_err());
}

#[test]
fn cqg_batch_account_buying_power_is_shared_by_plans_working_and_unconfirmed_orders() {
    let cfg = config();
    let mut power = funds(6_000.0);
    let mut alpha = standing(3, 0);
    let mut older = Outstanding::default();
    older.risk.add(Side::Buy, 1);
    alpha.reserve_buying_power(&mut older, &mut power, cfg.margin(SYMBOL));
    let round_alpha = Round {
        reserved: older.risk,
        ..round(0)
    };
    let quote = Some(market(0.0, 0.25));
    let (first, _) = alpha
        .place_plan(round_alpha, Some(&rule()), quote, &power, &cfg)
        .unwrap();
    assert_eq!(first.qty, 2);
    power.reserve(i128::from(first.qty), cfg.margin(SYMBOL));

    let round_beta = Round {
        symbol: NEXT,
        ..round(0)
    };
    let mut beta = standing(2, 0);
    assert!(beta
        .place_plan(round_beta, Some(&rule()), quote, &power, &cfg)
        .is_err());

    // On the next round the first order is still unknown to the venue;
    // reserve it from local intent before planning any contract again.
    let mut power = funds(6_000.0);
    alpha
        .orders
        .insert(71, LocalOrder::new(order_from_plan(&first, 71), NOW));
    alpha.reserve_buying_power(&mut older, &mut power, cfg.margin(SYMBOL));
    assert_eq!(power.remaining, Some(0.0));
    assert!(beta
        .place_plan(round_beta, Some(&rule()), quote, &power, &cfg)
        .is_err());
    let mut reduce = standing(0, 2);
    assert_eq!(
        reduce
            .place_plan(
                Round {
                    symbol: NEXT,
                    ..round(2)
                },
                Some(&rule()),
                quote,
                &power,
                &cfg
            )
            .unwrap()
            .0
            .qty,
        2
    );
}

#[test]
fn cqg_batch_late_baseline_fill_is_not_counted_twice_and_repeated_position_flags_mismatch() {
    let mut state = standing(4, 0);
    state.observe_position(SYMBOL, position(1, NOW + 9), true, false, 2);
    let covered = trade(0, 1, 1);
    assert_eq!(
        state.apply_fill(&covered).unwrap(),
        (vec![(CQG_UNALLOCATED.to_owned(), 1)], false)
    );
    assert_eq!(state.position.net, Some(1));
    assert_eq!(state.ledger.net(), 1);

    let mut later = trade(0, 1, 1);
    later.event_us = NOW + 20;
    state.apply_fill(&later).unwrap();
    let unchanged = position(1, NOW + 9);
    state.observe_position(SYMBOL, unchanged, true, false, 2);
    assert!(state.position.mismatch);
    assert_eq!(state.position.net, Some(2));
    assert_eq!(state.position.risk_position(unchanged), Some((1, false)));
    // Same generation, new authoritative account observation.
    state.observe_position(SYMBOL, position(3, NOW + 30), true, false, 2);
    assert!(!state.position.mismatch);
    assert_eq!(state.position.net, Some(3));
    assert_eq!(state.ledger.net(), 3);
}

fn zero_terminal(id: i64, price: f64) -> OrderFact {
    OrderFact {
        identity: identity(id),
        event_us: NOW + 1,
        received_us: NOW + 1,
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::IOC,
        post_only: false,
        price,
        qty: 1,
        filled: 0,
        remaining: Some(0),
        status: OrderStatus::Expired,
        execution: ExecutionType::Expired,
        native_status: 4,
        native: Default::default(),
        amendment: None,
        reconciling: false,
    }
}

#[test]
fn cqg_batch_zero_fill_waits_for_changed_quote_or_retry_and_compacts_terminal_orders() {
    let mut state = standing(1, 0);
    let cfg = config();
    let quote = market(0.0, 0.25);
    let cash = funds(10_000.0);
    let r = round(0);
    let (first, _) = state
        .place_plan(r, Some(&rule()), Some(quote), &cash, &cfg)
        .unwrap();
    let id = 73;
    let mut order = LocalOrder::new(order_from_plan(&first, id), NOW);
    order.decision = Some(Decision::new(1, &first));
    order.terminal = Some((0, true));
    order.finish_if_complete(NOW);
    state.no_fill = order.zero_fill_retry(
        &zero_terminal(id, first.price),
        NOW,
        cfg.limits(SYMBOL).retry_interval_ms,
    );
    state.orders.insert(id, order);
    state.pending_orders.insert(id);
    state.archive(id);
    assert!(state.orders.is_empty());
    assert!(state.pending_orders.is_empty());
    assert!(state.closed.contains_key(&id));
    assert!(state
        .place_plan(r, Some(&rule()), Some(quote), &cash, &cfg)
        .is_err());
    assert!(state
        .place_plan(r, Some(&rule()), Some(market(0.25, 0.5)), &cash, &cfg)
        .is_ok());
    let new_generation = Market {
        generation: [1, 2, 1],
        ..quote
    };
    assert!(state
        .place_plan(r, Some(&rule()), Some(new_generation), &cash, &cfg)
        .is_ok());
    assert!(state
        .place_plan(
            Round {
                now: NOW + SECOND,
                ..r
            },
            Some(&rule()),
            Some(quote),
            &cash,
            &cfg
        )
        .is_ok());
    for next in 100..100 + CLOSED_ORDER_LIMIT as i64 {
        state
            .orders
            .insert(next, LocalOrder::new(order_from_plan(&first, next), NOW));
        state.archive(next);
    }
    assert_eq!(state.closed.len(), CLOSED_ORDER_LIMIT);
    assert!(!state.closed.contains_key(&id));
}

#[test]
fn cqg_batch_publishes_raw_fills_before_the_position_baseline() {
    let mut exec = Exec::new(CME, config());
    let mut published = Vec::new();
    for id in 1..=BASELINE_FILL_LIMIT + 1 {
        let fact = trade(id as i64, 1, 1);
        exec.fill(fact, |row| {
            published.push(row.identity.client_order_id);
            Ok(())
        });
    }
    let contract = &exec.contracts[SYMBOL];
    assert_eq!(
        published,
        (1..=BASELINE_FILL_LIMIT as i64 + 1).collect::<Vec<_>>()
    );
    assert_eq!(contract.before_baseline.len(), BASELINE_FILL_LIMIT);
    assert!(contract.position.net.is_none());
    assert_eq!(contract.ledger.net(), 0);
    assert!(exec
        .check_evidence()
        .unwrap_err()
        .to_string()
        .contains("attribution buffer exhausted"));
}

#[test]
fn cqg_batch_raw_publication_failure_precedes_attribution() {
    let mut exec = Exec::new(CME, config());
    exec.fill(trade(1, 1, 1), |_| Err("raw publisher unavailable".into()));
    assert!(exec
        .check_evidence()
        .unwrap_err()
        .to_string()
        .contains("raw publisher unavailable"));
    assert!(exec.contracts.is_empty());
}

#[test]
fn cqg_batch_evidence_failure_latches_first_error_and_stops_drive() {
    let mut exec = Exec::new(CME, config());
    assert!(exec.check_evidence().is_ok());
    exec.retain_evidence(Err("publisher unavailable".to_owned()));
    exec.retain_evidence(Err("second failure".to_owned()));
    let error = exec.drive(NOW).unwrap_err().to_string();
    assert_eq!(
        error,
        "CQG evidence publication failed: publisher unavailable"
    );
}

#[test]
fn cqg_batch_terminal_bust_is_booked_and_exhausted_queries_reconcile() {
    let mut state = standing(1, 0);
    let (first, _) = state
        .place_plan(
            round(0),
            Some(&rule()),
            Some(market(0.0, 0.25)),
            &funds(20_000.0),
            &config(),
        )
        .unwrap();
    state
        .orders
        .insert(74, LocalOrder::new(order_from_plan(&first, 74), NOW));
    state.apply_fill(&trade(74, 1, 1)).unwrap();
    state.orders.get_mut(&74).unwrap().terminal = Some((1, true));
    state.orders.get_mut(&74).unwrap().finish_if_complete(NOW);
    state.archive(74);

    let mut bust = trade(74, -1, 0);
    bust.event_us = NOW + 4;
    bust.trans_id = 8;
    bust.reversal_trans_id = Some(7);
    let (changes, _) = state.apply_fill(&bust).unwrap();
    assert_eq!(changes, [("alpha".into(), -1)]);
    assert_eq!(state.ledger.net(), 0);
    assert!(state.pending_orders.is_empty());
    assert!(state.orders.is_empty());
    assert_eq!(state.closed[&74].filled, 0);

    // A terminal lifecycle with missing facts exhausts its query window.
    // Its venue terminal proof can release working risk, and a position
    // observation in the current generation is enough to reconcile it.
    let mut local = LocalOrder::new(order_from_plan(&first, 75), NOW);
    local.query_attempts = QUERY_ATTEMPTS;
    local.terminal = Some((1, false));
    local.terminal_us = NOW + 5;
    state.orders.insert(75, local);
    state.pending_orders.insert(75);
    assert!(state.escalate_terminal_queries(SYMBOL, NOW).is_empty());
    assert_eq!(state.escalate_terminal_queries(SYMBOL, NOW + SECOND), [75]);
    assert!(state.ledger_fault);
    state.observe_position(SYMBOL, position(0, NOW - 1), true, false, 1);
    assert!(state.ledger_fault);
    state.observe_position(SYMBOL, position(1, NOW + SECOND), true, false, 1);
    assert!(!state.ledger_fault);
    assert!(state.pending_orders.is_empty());
    assert_eq!(state.ledger.net(), 1);

    let mut late_bust = trade(75, -1, 0);
    late_bust.event_us = NOW + SECOND + 1;
    late_bust.reversal_trans_id = Some(99);
    assert_eq!(
        state.apply_fill(&late_bust).unwrap().0,
        [(CQG_UNALLOCATED.to_owned(), -1)]
    );
    assert_eq!(state.ledger.net(), 0);
    assert!(state.pending_orders.is_empty());
}

#[test]
fn cqg_manager_bad_startup_document_is_local_but_non_batch_selection_is_fatal() {
    use super::targets::load_document;
    let mut exec = Exec::new(CME, config());
    let good = format!(r#"{{"targets":{{"{SYMBOL}":2}}}}"#);
    let docs = [
        ("broken", r#"{"targets": "#),
        ("shape", r#"{"targets":[]}"#),
        ("alpha", good.as_str()),
    ];
    let mut accepted = Vec::new();
    for (name, raw) in docs {
        if let Some((revision, targets)) = load_document(CME, name, raw, false, |_| true).unwrap() {
            accepted.push((name.to_string(), revision, targets));
        }
    }
    exec.import_targets(accepted);
    assert_eq!(exec.contracts[SYMBOL].target(), 2);
    assert!(load_document(
        CME,
        "wrong",
        r#"{"algorithm":"pov","targets":[]}"#,
        false,
        |_| true
    )
    .is_err());
    assert!(load_document(
        CME,
        "wrong",
        r#"{"algorithm":"pov","targets":[]}"#,
        true,
        |_| true
    )
    .unwrap()
    .is_none());
}
