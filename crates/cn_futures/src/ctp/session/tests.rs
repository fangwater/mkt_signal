use super::*;

#[test]
fn background_cash_and_complete_rule_queries_keep_business_session_ready() {
    let (mut session, mut now) = begin();
    for id in 1..=20 {
        let (_, event) = dispatch(&mut session, &mut now, id);
        if session.on_raw_event(&event, now).unwrap().is_some() {
            break;
        }
    }
    assert!(session.ready());
    now += Duration::from_secs(6);
    assert_eq!(session.request_due(now).unwrap(), Some(ACCOUNT));
    session.sent(ACCOUNT, 100, 0, now).unwrap();
    let mut account = response(ACCOUNT, 100);
    account.available = 123.0;
    assert!(session.on_raw_event(&account, now).unwrap().is_none());
    assert_eq!(session.take_cash_update(), Some(123.0));
    assert!(session.ready());
    let refreshed_at = now;
    now += Duration::from_secs(60);
    assert_eq!(
        session.request_due(now).unwrap(),
        Some(ACCOUNT),
        "the full catalogue is not re-queried every minute"
    );
    session.sent(ACCOUNT, 102, 0, now).unwrap();
    let mut account = response(ACCOUNT, 102);
    account.available = 124.0;
    assert!(session.on_raw_event(&account, now).unwrap().is_none());
    now = refreshed_at + RULE_REFRESH_INTERVAL;
    assert_eq!(session.request_due(now).unwrap(), Some(INSTRUMENT));
    session.sent(INSTRUMENT, 101, 0, now).unwrap();
    let mut absent = response(INSTRUMENT, 101);
    absent.present = 0;
    assert!(session.on_raw_event(&absent, now).unwrap().is_none());
    assert!(session.take_rule_update().unwrap().is_empty());
    assert!(session.ready());
}

#[test]
fn background_order_check_runs_first_and_returns_its_rows_without_reconciliation() {
    let (mut session, mut now) = begin();
    for id in 1..=20 {
        let (_, event) = dispatch(&mut session, &mut now, id);
        if session.on_raw_event(&event, now).unwrap().is_some() {
            break;
        }
    }
    assert!(session.ready());
    now += Duration::from_secs(6);
    session.request_order_check();
    assert!(session.order_check_pending());
    assert_eq!(session.request_due(now).unwrap(), Some(QUERY_ORDER));
    session.sent(QUERY_ORDER, 200, 0, now).unwrap();
    let mut empty = response(QUERY_ORDER, 200);
    empty.present = 0;
    assert!(session.on_raw_event(&empty, now).unwrap().is_none());
    assert!(!session.order_check_pending());
    assert_eq!(session.take_order_check(), Some(vec![]));
    assert!(session.ready());
    now += Duration::from_secs(2);
    assert_eq!(session.request_due(now).unwrap(), Some(ACCOUNT));
}

#[test]
fn account_not_ready_retries_are_correlated_bounded_and_keep_old_funds_time() {
    let (mut s, mut now) = begin();
    for id in 1..=20 {
        let (_, e) = dispatch(&mut s, &mut now, id);
        if s.on_raw_event(&e, now).unwrap().is_some() {
            break;
        }
    }
    let previous = *s.account_funds().unwrap();
    now += Duration::from_secs(6);
    let mut error = response(ERROR, 100);
    error.error = 90;
    for id in 100..=103 {
        assert_eq!(s.request_due(now).unwrap(), Some(ACCOUNT));
        s.sent(ACCOUNT, id, 0, now).unwrap();
        error.request = id;
        assert!(!s.retries_account_query(id + 1, 90));
        assert!(!s.retries_account_query(id, 3));
        assert!(s.retries_account_query(id, 90));
        if id == 103 {
            let failure = s.on_raw_event(&error, now).unwrap_err();
            assert!(matches!(
                failure.downcast_ref::<ColdRestartRequired>(),
                Some(ColdRestartRequired::AccountQuery(_))
            ));
        } else {
            s.on_raw_event(&error, now).unwrap();
            assert!(s
                .request_due(now + Duration::from_millis(1000))
                .unwrap()
                .is_none());
            assert_eq!(s.account_funds().unwrap().observed_us, previous.observed_us);
            now += Duration::from_secs(2);
        }
    }
}

#[test]
fn account_retry_success_resets_limit_and_other_errors_still_fail() {
    let (mut s, mut now) = begin();
    for id in 1..=20 {
        let (kind, e) = dispatch(&mut s, &mut now, id);
        if kind == ACCOUNT {
            let mut error = response(ERROR, id);
            error.error = 90;
            s.on_raw_event(&error, now).unwrap();
            now += Duration::from_secs(2);
            s.sent(ACCOUNT, 100, 0, now).unwrap();
            s.on_raw_event(&response(ACCOUNT, 100), now).unwrap();
            assert_eq!(s.account_not_ready_retries, 0);
            break;
        }
        s.on_raw_event(&e, now).unwrap();
    }
    let (kind, mut e) = dispatch(&mut s, &mut now, 101);
    assert_ne!(kind, ACCOUNT);
    e.error = 90;
    let error = s.on_raw_event(&e, now).unwrap_err();
    assert_eq!(crate::restart::exit_status(&error), 75);
}

fn config() -> Config {
    toml::from_str(include_str!("../../../../../config/ctp_trade.example.toml")).unwrap()
}
fn set<const N: usize>(out: &mut [u8; N], value: &str) {
    out[..value.len()].copy_from_slice(value.as_bytes());
}
fn response(kind: i32, id: i32) -> RawEvent {
    let mut e = RawEvent {
        hot: HotEvent {
            kind,
            request: id,
            last: 1,
            ..(RawEvent::default()).hot
        },

        ..RawEvent::default()
    };
    match kind {
        LOGGED_IN => {
            e.present = 1;
            e.front = 7;
            e.session = 11;
            set(&mut e.trading_day, "20261109");
            set(&mut e.max_order_ref, "100");
        }
        INSTRUMENT => {
            e.present = 1;
            set(&mut e.symbol, "IF2612");
            set(&mut e.exchange, "CFFEX");
            e.price_tick = 0.2;
            e.contract_multiple = 300;
            e.expiry = 20261218;
            set(&mut e.product, "IF");
            e.minimum = 1;
            e.maximum = 100;
            e.active = 1;
            e.product_class = i32::from(b'1');
        }
        SETTLEMENT_STATUS => {
            e.present = 1;
            set(&mut e.investor, "TEST");
            set(&mut e.trading_day, "20261109");
        }
        COMMISSION | MARGIN | EXCHANGE_MARGIN => {
            e.present = 1;
            set(&mut e.symbol, "IF2612");
            set(&mut e.exchange, "CFFEX");
            set(&mut e.investor, "TEST");
            e.investor_range = 51;
            e.hedge = 49;
            e.commission_rates = [0.000023, 0.0, 0.000023, 0.0, 0.00023, 0.0];
            e.margin_rates = [0.12, 0.0, 0.12, 0.0];
        }
        ACCOUNT => {
            e.present = 1;
            set(&mut e.investor, "TEST");
            set(&mut e.exchange, "CNY");
            e.available = 1_000_000.0;
        }
        POSITION => {
            e.present = 1;
            set(&mut e.symbol, "IF2612");
            set(&mut e.exchange, "CFFEX");
            set(&mut e.investor, "TEST");
            e.hedge = 49;
            e.position_direction = 50;
            e.position_date = 49;
            e.volume = 3;
            e.today = 1;
            e.yesterday = 100;
        }
        _ => {}
    }
    e
}
fn begin() -> (Session, Instant) {
    let now = Instant::now();
    let mut s = Session::new(config(), "TEST".into(), now);
    s.on_raw_event(
        &RawEvent {
            hot: HotEvent {
                kind: CONNECTED,
                ..(RawEvent::default()).hot
            },

            ..RawEvent::default()
        },
        now,
    )
    .unwrap();
    (s, now)
}
fn dispatch(s: &mut Session, now: &mut Instant, id: i32) -> (i32, RawEvent) {
    *now += Duration::from_secs(2);
    let kind = s.request_due(*now).unwrap().unwrap();
    s.sent(kind, id, 0, *now).unwrap();
    (kind, response(kind, id))
}

#[test]
fn bootstrap_requires_two_quiet_matching_passes_and_normalizes_yesterday() {
    let (mut s, mut now) = begin();
    let mut output = None;
    let mut counts = HashMap::new();
    for id in 1..=20 {
        let (kind, e) = dispatch(&mut s, &mut now, id);
        *counts.entry(kind).or_insert(0) += 1;
        output = s.on_raw_event(&e, now).unwrap();
        if output.is_some() {
            break;
        }
    }
    let image = output.unwrap();
    assert!(s.ready());
    assert_eq!(counts[&ACCOUNT], 2);
    assert_eq!(counts[&QUERY_TRADE], 2);
    assert_eq!(
        (image.positions[0].today, image.positions[0].yesterday),
        (1, 2)
    );
    assert_eq!(image.max_order_ref, 100);
}
#[test]
fn late_response_cannot_complete_a_different_request() {
    let (mut s, mut now) = begin();
    let (kind, mut e) = dispatch(&mut s, &mut now, 42);
    e.request = 41;
    assert!(s.on_raw_event(&e, now).unwrap().is_none());
    assert!(s.request_due(now).unwrap().is_none());
    e.request = 42;
    s.on_raw_event(&e, now).unwrap();
    assert_eq!(kind, AUTHENTICATED);
    assert_eq!(
        s.request_due(now + Duration::from_secs(2)).unwrap(),
        Some(LOGGED_IN)
    );
}
#[test]
fn rate_limit_rejection_retries_without_an_inflight_request() {
    let (mut s, now) = begin();
    s.sent(AUTHENTICATED, 1, -3, now).unwrap();
    assert!(s.request_due(now).unwrap().is_none());
    assert_eq!(
        s.request_due(now + Duration::from_secs(2)).unwrap(),
        Some(AUTHENTICATED)
    );
}
#[test]
fn partial_query_error_and_timeout_do_not_create_ready_state() {
    let (mut s, mut now) = begin();
    let (_, mut e) = dispatch(&mut s, &mut now, 1);
    e.error = 7;
    e.last = 0;
    assert!(s.on_raw_event(&e, now).is_err());
    assert!(!s.ready());
    assert!(s.request_due(now + Duration::from_secs(60)).is_err());
}
#[test]
fn unrelated_catalogue_rows_do_not_trigger_rate_queries() {
    let (mut session, mut now) = begin();
    let mut snapshot = None;
    for id in 1..=16 {
        let (kind, e) = dispatch(&mut session, &mut now, id);
        assert!(!matches!(kind, COMMISSION | MARGIN | EXCHANGE_MARGIN));
        if kind == INSTRUMENT {
            let mut unrelated = e;
            unrelated.product_class = i32::from(b'2');
            unrelated.last = 0;
            session.on_raw_event(&unrelated, now).unwrap();
        }
        if let Some(value) = session.on_raw_event(&e, now).unwrap() {
            snapshot = Some(value);
            break;
        }
    }
    let snapshot = snapshot.unwrap();
    assert!(snapshot.instruments.is_empty());
    let mut core = crate::core::TradingCore::new(config().risk, super::super::scope()).unwrap();
    core.set_trading_status(Venue::Cffex, "IF", true);
    core.restore(snapshot).unwrap();
    assert!(core.is_ready());
    assert_eq!(core.position(Venue::Cffex, "IF2612", Side::Buy).total(), 3);
    let open = Intent {
        venue: Venue::Cffex,
        symbol: "IF2612".into(),
        side: Side::Buy,
        offset: Offset::Open,
        lots: 1,
        price_type: PriceType::Limit,
        price_ticks: 20_000,
        time_in_force: TimeInForce::Day,
        execution_route: None,
    };
    assert_eq!(
        core.prepare(open).unwrap_err().to_string(),
        "symbol absent from complete rule snapshot"
    );
    session
        .require_active_future(Venue::Cffex, "IF2612")
        .unwrap();
    assert!(session
        .require_active_future(Venue::Shfe, "sn2612")
        .is_err());
}
#[test]
fn concurrent_live_event_invalidates_snapshot_pass() {
    let (mut s, mut now) = begin();
    let mut account_queries = 0;
    let mut ready = false;
    for id in 1..=30 {
        let (kind, e) = dispatch(&mut s, &mut now, id);
        if kind == ACCOUNT {
            account_queries += 1;
            if account_queries == 1 {
                let mut live = RawEvent {
                    hot: HotEvent {
                        kind: ORDER,
                        ..(RawEvent::default()).hot
                    },

                    ..RawEvent::default()
                };
                set(&mut live.exchange, "CFFEX");
                set(&mut live.investor, "TEST");
                s.on_raw_event(&live, now).unwrap();
            }
        }
        if s.on_raw_event(&e, now).unwrap().is_some() {
            ready = true;
            break;
        }
    }
    assert!(ready);
    assert_eq!(account_queries, 3);
}
#[test]
fn unsupported_hedge_inventory_is_not_ignored() {
    let (mut s, mut now) = begin();
    for id in 1..=10 {
        let (kind, mut e) = dispatch(&mut s, &mut now, id);
        if kind == POSITION {
            e.hedge = 51;
            assert!(s.on_raw_event(&e, now).is_err());
            break;
        } else {
            s.on_raw_event(&e, now).unwrap();
        }
    }
    assert!(!s.ready());
}
#[test]
fn disconnect_abandons_old_correlation_and_requires_new_login() {
    let (mut s, mut now) = begin();
    let (_, e) = dispatch(&mut s, &mut now, 1);
    s.on_raw_event(
        &RawEvent {
            hot: HotEvent {
                kind: DISCONNECTED,
                ..(RawEvent::default()).hot
            },

            ..RawEvent::default()
        },
        now,
    )
    .unwrap();
    assert!(s.on_raw_event(&e, now).unwrap().is_none());
    assert!(s
        .request_due(now + Duration::from_secs(10))
        .unwrap()
        .is_none());
    s.on_raw_event(
        &RawEvent {
            hot: HotEvent {
                kind: CONNECTED,
                ..(RawEvent::default()).hot
            },

            ..RawEvent::default()
        },
        now,
    )
    .unwrap();
    assert_eq!(s.request_due(now).unwrap(), Some(AUTHENTICATED));
}

#[test]
fn relative_margin_adds_the_exchange_base_and_preserves_full_account_fields() {
    let (mut session, mut now) = begin();
    for id in 1..=20 {
        let (kind, mut e) = dispatch(&mut session, &mut now, id);
        if kind == ACCOUNT {
            e.account_values[17] = 1_200_000.0;
            e.account_values[18] = e.available;
            e.account_values[14] = 52.5;
        }
        if session.on_raw_event(&e, now).unwrap().is_some() {
            break;
        }
    }
    assert!(session.ready());
    session.request_rates(Venue::Cffex, "IF2612", now).unwrap();
    session.request_rates(Venue::Cffex, "IF2612", now).unwrap();
    for (id, expected) in [(91, COMMISSION), (92, MARGIN), (93, EXCHANGE_MARGIN)] {
        let (kind, mut e) = dispatch(&mut session, &mut now, id);
        assert_eq!(kind, expected);
        assert_eq!(session.query_target(), Some((Venue::Cffex, "IF2612")));
        if kind == MARGIN {
            e.relative = 1;
            e.margin_rates = [0.02, 2.0, 0.03, 3.0];
        }
        if kind == EXCHANGE_MARGIN {
            e.margin_rates = [0.10, 1.0, 0.11, 1.0];
        }
        session.on_raw_event(&e, now).unwrap();
    }
    assert!(session.query_target().is_none());
    let rules = session.take_rule_update().unwrap();
    let rule = &rules[0];
    assert_eq!(rule.cash_budget_per_open_lot, 0.0);
    let rate = rule.margin.unwrap();
    assert!((rate.long_by_money - 0.12).abs() < 1e-12);
    assert!((rate.short_by_money - 0.14).abs() < 1e-12);
    assert_eq!(rate.long_by_volume, 3.0);
    assert_eq!(rate.short_by_volume, 4.0);
    assert_eq!(rule.contract_multiple, 300);
    assert_eq!(rule.expiry_date, 20261218);
    assert_eq!(session.account().unwrap().balance, 1_200_000.0);
    assert_eq!(session.account().unwrap().commission, 52.5);
    let funds = *session.account_funds().unwrap();
    assert_eq!(funds.balance, 1_200_000.0);
    assert_eq!(funds.commission, 52.5);
    assert!(funds.observed_us > 0);
    // A late response must not refresh the displayed query time.
    session.on_raw_event(&response(ACCOUNT, 999), now).unwrap();
    assert_eq!(
        session.account_funds().unwrap().observed_us,
        funds.observed_us
    );
    session
        .on_raw_event(&response(DISCONNECTED, 1000), now)
        .unwrap();
    assert!(session.account().is_none());
    assert!(session.account_funds().is_none());
}

#[test]
fn read_only_bootstrap_never_confirms_an_unconfirmed_settlement() {
    let (mut session, mut now) = begin();
    let mut complete = false;
    for id in 1..=30 {
        let (kind, mut e) = dispatch(&mut session, &mut now, id);
        assert_ne!(kind, SETTLED);
        if kind == SETTLEMENT_STATUS {
            e.present = 0;
        }
        if session.on_raw_event(&e, now).unwrap().is_some() {
            complete = true;
            break;
        }
    }
    assert!(complete);
    assert!(!session.settlement_confirmed());
}

#[test]
fn missing_fee_rows_do_not_release_trading_and_late_rates_cannot_match() {
    let (mut session, mut now) = begin();
    for id in 1..=20 {
        let (_, e) = dispatch(&mut session, &mut now, id);
        if session.on_raw_event(&e, now).unwrap().is_some() {
            break;
        }
    }
    session.request_rates(Venue::Cffex, "IF2612", now).unwrap();
    let (kind, mut e) = dispatch(&mut session, &mut now, 100);
    assert_eq!(kind, COMMISSION);
    let mut late = e;
    late.request -= 1;
    session.on_raw_event(&late, now).unwrap();
    e.present = 0;
    session.on_raw_event(&e, now).unwrap();
    assert!(session.take_rule_update().unwrap().is_empty());
    assert!(session.ready());
    session.request_rates(Venue::Cffex, "IF2612", now).unwrap();
    assert!(session.query_target().is_none());
}

impl Session {
    fn on_raw_event(&mut self, e: &RawEvent, now: Instant) -> Result<Option<Snapshot>> {
        self.on_event(e, now, &super::super::decode_event(e))
    }
}

#[test]
fn counter_not_initialized_during_bootstrap_requires_cold_restart() {
    let (mut s, mut now) = begin();
    let (_, mut e) = dispatch(&mut s, &mut now, 1);
    e.error = 7;
    let failure = s.on_raw_event(&e, now).unwrap_err();
    assert!(matches!(
        failure.downcast_ref::<ColdRestartRequired>(),
        Some(ColdRestartRequired::VenueNotInitialized)
    ));
    assert_eq!(crate::restart::exit_status(&failure), 75);
}

#[test]
fn other_bootstrap_errors_still_stop_for_an_operator() {
    let (mut s, mut now) = begin();
    let (_, mut e) = dispatch(&mut s, &mut now, 1);
    e.error = 3;
    let failure = s.on_raw_event(&e, now).unwrap_err();
    assert!(failure.downcast_ref::<ColdRestartRequired>().is_none());
    assert_eq!(crate::restart::exit_status(&failure), 1);
}

fn ready_session() -> (Session, Instant) {
    let (mut s, mut now) = begin();
    for id in 1..=20 {
        let (_, e) = dispatch(&mut s, &mut now, id);
        if s.on_raw_event(&e, now).unwrap().is_some() {
            break;
        }
    }
    assert!(s.ready());
    (s, now)
}

#[test]
fn background_position_query_sums_open_costs_by_side_without_reconciliation() {
    let (mut s, mut now) = ready_session();
    assert!(s.position_costs().is_none());
    now += COST_POLL_INTERVAL + Duration::from_secs(1);
    assert_eq!(s.request_due(now).unwrap(), Some(ACCOUNT));
    s.sent(ACCOUNT, 300, 0, now).unwrap();
    s.on_raw_event(&response(ACCOUNT, 300), now).unwrap();
    now += Duration::from_secs(2);
    assert_eq!(s.request_due(now).unwrap(), Some(POSITION));
    s.sent(POSITION, 301, 0, now).unwrap();
    let mut today = response(POSITION, 301);
    today.last = 0;
    today.volume = 1;
    today.position_values = [1_200_000.0, 1_200_000.0, 600.0];
    let mut history = response(POSITION, 301);
    history.last = 0;
    history.position_date = 50;
    history.volume = 2;
    history.position_values = [2_300_000.0, 2_350_000.0, -900.0];
    let mut short = response(POSITION, 301);
    short.position_direction = 51;
    short.volume = 1;
    short.position_values = [1_190_000.0, 1_190_000.0, -300.0];
    for row in [&today, &history, &short] {
        assert!(s.on_raw_event(row, now).unwrap().is_none());
    }
    assert!(s.ready(), "a valuation query is not a reconciliation pass");
    let costs = s.position_costs().unwrap();
    assert!(costs.observed_us > 0);
    costs.validate().unwrap();
    assert_eq!(costs.rows.len(), 2);
    let long = &costs.rows[0];
    assert_eq!((long.side, long.lots), (Side::Buy, 3));
    assert_eq!(long.open_cost, 3_500_000.0);
    assert_eq!(long.position_cost, 3_550_000.0);
    assert_eq!(long.position_profit, -300.0);
    assert_eq!((costs.rows[1].side, costs.rows[1].lots), (Side::Sell, 1));
    assert_eq!(
        s.request_due(now + Duration::from_secs(1)).unwrap(),
        None,
        "the next valuation waits for its interval"
    );
}

#[test]
fn failed_or_undecodable_position_query_keeps_session_and_previous_costs() {
    let (mut s, mut now) = ready_session();
    now += COST_POLL_INTERVAL + Duration::from_secs(1);
    let kind = s.request_due(now).unwrap().unwrap();
    s.sent(kind, 400, 0, now).unwrap();
    s.on_raw_event(&response(ACCOUNT, 400), now).unwrap();
    now += Duration::from_secs(2);
    assert_eq!(s.request_due(now).unwrap(), Some(POSITION));
    s.sent(POSITION, 401, 0, now).unwrap();
    let mut row = response(POSITION, 401);
    row.position_values = [3_000_000.0, 3_000_000.0, 0.0];
    s.on_raw_event(&row, now).unwrap();
    let previous = s.position_costs().unwrap().clone();

    now += COST_POLL_INTERVAL + Duration::from_secs(1);
    let kind = s.request_due(now).unwrap().unwrap();
    s.sent(kind, 402, 0, now).unwrap();
    s.on_raw_event(&response(ACCOUNT, 402), now).unwrap();
    now += Duration::from_secs(2);
    let kind = s.request_due(now).unwrap().unwrap();
    s.sent(kind, 403, 0, now).unwrap();
    let mut broken = response(POSITION, 403);
    broken.position_values[0] = f64::NAN;
    s.on_raw_event(&broken, now).unwrap();
    assert!(s.ready());
    assert_eq!(
        s.position_costs().unwrap().observed_us,
        previous.observed_us
    );

    now += COST_POLL_INTERVAL + Duration::from_secs(1);
    let kind = s.request_due(now).unwrap().unwrap();
    s.sent(kind, 404, 0, now).unwrap();
    s.on_raw_event(&response(ACCOUNT, 404), now).unwrap();
    now += Duration::from_secs(2);
    let kind = s.request_due(now).unwrap().unwrap();
    s.sent(kind, 405, 0, now).unwrap();
    let mut error = response(ERROR, 405);
    error.error = 3;
    s.on_raw_event(&error, now).unwrap();
    assert!(s.ready());
    assert_eq!(
        s.position_costs().unwrap().observed_us,
        previous.observed_us
    );
    assert_eq!(s.request_due(now + Duration::from_secs(1)).unwrap(), None);
}

fn dce_position(id: i32, symbol: &str, direction: u8, combined: i32) -> RawEvent {
    let mut e = response(POSITION, id);
    e.symbol.fill(0);
    e.exchange.fill(0);
    set(&mut e.symbol, symbol);
    set(&mut e.exchange, "DCE");
    e.position_direction = direction.into();
    e.volume = 1;
    e.today = 0;
    e.comb_position = combined;
    e.last = 0;
    e
}

#[test]
fn dce_spc_bootstrap_counts_only_outrights_in_both_passes() {
    let (mut s, mut now) = begin();
    let mut passes = 0;
    for id in 1..=20 {
        let (kind, e) = dispatch(&mut s, &mut now, id);
        if kind != POSITION {
            s.on_raw_event(&e, now).unwrap();
            continue;
        }
        passes += 1;
        let mut rows = [
            dce_position(id, "SPC j2701&jm2701", b'2', 0),
            dce_position(id, "jm2701", b'3', 1),
            dce_position(id, "j2701", b'2', 1),
        ];
        // An outright can also have unpaired lots.
        rows[2].volume = 2;
        rows[2].today = 1;
        if passes == 2 {
            rows.reverse();
        }
        rows[2].last = 1;
        for row in &rows {
            if let Some(image) = s.on_raw_event(row, now).unwrap() {
                assert_eq!(passes, 2);
                crate::model::validate_snapshot(&image, &scope()).unwrap();
                let legs: Vec<_> = image
                    .positions
                    .iter()
                    .map(|p| (p.symbol.as_str(), p.side, p.today, p.yesterday))
                    .collect();
                assert_eq!(
                    legs,
                    [("j2701", Side::Buy, 1, 1), ("jm2701", Side::Sell, 0, 1)]
                );
                return;
            }
        }
    }
    panic!("DCE snapshot did not converge");
}

#[test]
fn dce_spc_requires_both_legs_and_matching_combined_lots() {
    for bad in [
        "SPC j2701",
        "SPC j2701&j2705",
        "SPC j2701&jm2713",
        "SPC j2701&jm2701&v2701",
        "SP j2701&jm2705",
    ] {
        assert!(MarginCombinations::default()
            .record_position(Venue::Dce, Symbol::new(bad).unwrap(), Side::Buy, 1, 0)
            .is_err());
    }
    let mut c = MarginCombinations::default();
    let spread = Symbol::new("SPC j2701&jm2701").unwrap();
    assert!(c
        .record_position(Venue::Dce, spread, Side::Sell, 1, 0)
        .unwrap());
    assert!(c
        .record_position(Venue::Dce, spread, Side::Sell, 1, 0)
        .is_err());
    let j = Symbol::new("j2701").unwrap();
    let jm = Symbol::new("jm2701").unwrap();
    assert!(c.record_position(Venue::Dce, j, Side::Sell, 1, 2).is_err());
    c.record_position(Venue::Dce, j, Side::Sell, 1, 1).unwrap();
    assert!(c.validate().is_err());
    c.record_position(Venue::Dce, jm, Side::Buy, 1, 1).unwrap();
    c.validate().unwrap();
    c.record_position(
        Venue::Dce,
        Symbol::new("SPC j2701&jm2705").unwrap(),
        Side::Sell,
        1,
        0,
    )
    .unwrap();
    c.record_position(Venue::Dce, Symbol::new("jm2705").unwrap(), Side::Buy, 1, 1)
        .unwrap();
    assert!(c.validate().is_err(), "one j lot cannot back two spreads");
}

#[test]
fn dce_spc_wrong_direction_blocks_bootstrap_even_with_empty_last_response() {
    let (mut s, mut now) = begin();
    for id in 1..=20 {
        let (kind, mut e) = dispatch(&mut s, &mut now, id);
        if kind != POSITION {
            s.on_raw_event(&e, now).unwrap();
            continue;
        }
        for row in [
            dce_position(id, "SPC j2701&jm2701", b'2', 0),
            dce_position(id, "j2701", b'2', 1),
            dce_position(id, "jm2701", b'2', 1),
        ] {
            s.on_raw_event(&row, now).unwrap();
        }
        e.present = 0;
        assert!(s
            .on_raw_event(&e, now)
            .unwrap_err()
            .to_string()
            .contains("DCE spread leg mismatch"));
        assert!(!s.ready());
        return;
    }
    panic!("missing position query");
}

#[test]
fn dce_spc_valuation_keeps_only_leg_costs_and_rejects_partial_refresh() {
    let (mut s, mut now) = ready_session();
    for id in [600, 602] {
        now += COST_POLL_INTERVAL + Duration::from_secs(1);
        let (kind, e) = dispatch(&mut s, &mut now, id);
        assert_eq!(kind, ACCOUNT);
        s.on_raw_event(&e, now).unwrap();
        let (kind, _) = dispatch(&mut s, &mut now, id + 1);
        assert_eq!(kind, POSITION);
        let mut first = dce_position(id + 1, "j2701", b'2', 1);
        first.position_values = [219450.0, 217050.0, -2400.0];
        s.on_raw_event(&first, now).unwrap();
        if id == 600 {
            let mut second = dce_position(id + 1, "jm2701", b'3', 1);
            second.position_values = [91770.0, 89280.0, 2490.0];
            s.on_raw_event(&second, now).unwrap();
        }
        let mut summary = dce_position(id + 1, "SPC j2701&jm2701", b'2', 0);
        summary.last = 1;
        summary.position_values = [f64::NAN; 3];
        s.on_raw_event(&summary, now).unwrap();
        let costs = s.position_costs().unwrap();
        costs.validate().unwrap();
        assert_eq!(costs.rows.len(), 2);
        assert_eq!(costs.rows[0].open_cost, 219450.0);
        assert_eq!(costs.rows[1].open_cost, 91770.0);
        assert!(s.ready());
    }
}

#[test]
fn spread_catalogue_queries_legs_only_for_enabled_and_unexpired_ctaker_routes() {
    for (venue, leg, name, options, expiry, enabled) in [
        (Venue::Dce, "j2701", "SP j2701&j2705", "", 0, true),
        (
            Venue::Dce,
            "j2701",
            "SP j2701&j2705",
            "dce_spreads=false",
            0,
            false,
        ),
        (
            Venue::Dce,
            "j2701",
            "SP j2701&j2705",
            "algorithm='chase'",
            0,
            false,
        ),
        (
            Venue::Shfe,
            "cu2702",
            "SP cu2702&cu2703",
            "shfe_spread_tif='fok'",
            20270129,
            true,
        ),
        (
            Venue::Shfe,
            "cu2702",
            "SP cu2702&cu2703",
            "",
            20261108,
            false,
        ),
        (Venue::Ine, "sc2702", "SP sc2702&sc2703", "", 20261231, true),
        (Venue::Czce, "TA705", "IPS TA705&PF705", "", 0, true),
        (Venue::Gfex, "si2701", "SP si2701&si2703", "", 0, true),
        (
            Venue::Gfex,
            "si2701",
            "SP si2701&si2703",
            "native_spreads=false",
            0,
            false,
        ),
        (Venue::Cffex, "IF2701", "SP IF2701&IF2703", "", 0, false),
    ] {
        let (mut s, mut now) = begin();
        s.config.exec = Some(
            toml::from_str(&format!(
                "source_id='test'\nquote_max_age_ms=1000\nretry_interval_ms=500\n{options}"
            ))
            .unwrap(),
        );
        for id in 1..=20 {
            let (kind, e) = dispatch(&mut s, &mut now, id);
            if kind == INSTRUMENT {
                for symbol in [leg, name] {
                    let mut row = e;
                    row.last = 0;
                    row.exchange.fill(0);
                    set(&mut row.exchange, venue.as_str());
                    row.symbol.fill(0);
                    set(&mut row.symbol, symbol);
                    if symbol == name {
                        row.product_class = 51;
                        row.expiry = expiry;
                    }
                    s.on_raw_event(&row, now).unwrap();
                }
            }
            if s.on_raw_event(&e, now).unwrap().is_some() {
                break;
            }
        }
        assert!(s.ready());
        assert!(s.require_active_future(venue, name).is_err());
        s.request_rates(venue, leg, now).unwrap();
        if enabled {
            let (kind, mut row) = dispatch(&mut s, &mut now, 101);
            assert_eq!(kind, COMB_LEG);
            assert_eq!(s.query_target(), Some((venue, leg)));
            row.present = 1;
            row.volume = 1;
            row.direction = 48;
            set(&mut row.symbol, name);
            set(&mut row.product, leg);
            s.on_raw_event(&row, now).unwrap();
        }
        assert_eq!(dispatch(&mut s, &mut now, 102).0, COMMISSION);
    }
}

#[test]
fn dce_spread_query_recovers_two_outrights_even_with_order_entry_disabled() {
    let (mut s, mut now) = begin();
    for id in 1..=20 {
        let (kind, mut e) = dispatch(&mut s, &mut now, id);
        if matches!(kind, QUERY_ORDER | QUERY_TRADE) {
            e.present = 1;
            e.front = 7;
            e.session = 11;
            e.volume = 1;
            e.traded = 1;
            e.hedge = 49;
            e.second_hedge = b'1';
            e.offset = 48;
            e.second_offset = b'0';
            e.time_condition = 49;
            e.volume_condition = 49;
            e.status = 48;
            set(&mut e.exchange, "DCE");
            set(&mut e.investor, "TEST");
            set(&mut e.trading_day, "20261109");
            set(&mut e.order_ref, "22");
            set(&mut e.system_id, "123");
            if kind == QUERY_ORDER {
                set(&mut e.symbol, "SP j2701&j2705");
                e.price = -1.;
                e.direction = 48;
            } else {
                e.trade_type = COMBINATION_DERIVED;
                set(&mut e.trade_id, "77");
                let mut first = e;
                first.last = 0;
                first.price = 100.;
                first.direction = 48;
                set(&mut first.symbol, "j2701");
                s.on_raw_event(&first, now).unwrap();
                e.price = 101.;
                e.direction = 49;
                set(&mut e.symbol, "j2705");
            }
        } else if kind == POSITION {
            for row in [
                dce_position(id, "SP j2701&j2705", b'2', 0),
                dce_position(id, "j2701", b'2', 1),
            ] {
                s.on_raw_event(&row, now).unwrap();
            }
            e = dce_position(id, "j2705", b'3', 1);
            e.last = 1;
        }
        if let Some(snapshot) = s.on_raw_event(&e, now).unwrap() {
            assert_eq!(
                (
                    snapshot.orders.len(),
                    snapshot.trades.len(),
                    snapshot.positions.len()
                ),
                (2, 2, 2)
            );
            crate::model::validate_snapshot(&snapshot, &scope()).unwrap();
            for f in &snapshot.trades {
                assert!(snapshot
                    .orders
                    .iter()
                    .any(|o| o.symbol == f.identity.symbol && Some(o.key) == f.order_key));
            }
            return;
        }
    }
    panic!("DCE spread snapshot did not converge")
}

#[test]
fn gfex_combination_balances_cannot_consume_another_venues_holdings() {
    let mut c = MarginCombinations::default();
    assert!(c
        .record_position(Venue::Gfex, "SP si2701&si2703".into(), Side::Buy, 2, 0)
        .unwrap());
    c.record_position(Venue::Gfex, "si2701".into(), Side::Buy, 2, 2)
        .unwrap();
    let mut wrong = MarginCombinations {
        balance: c.balance.clone(),
        spreads: c.spreads.clone(),
    };
    wrong
        .record_position(Venue::Dce, "si2703".into(), Side::Sell, 2, 2)
        .unwrap();
    assert!(wrong.validate().is_err());
    c.record_position(Venue::Gfex, "si2703".into(), Side::Sell, 2, 2)
        .unwrap();
    c.validate().unwrap();
}
