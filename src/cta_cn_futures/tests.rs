use super::{
    config::Config,
    engine::{Bars, Engine, Ledger},
    history::Dominant,
};
use cn_market_proto::{Book5, BookLevel, MinuteBar, SizeBuckets};
use std::collections::BTreeMap;
fn config() -> Config {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/cta_cn_futures_legacy.json"
    ))
    .unwrap()
}
#[test]
fn hourly_product_rule_files_build_through_the_factor_configuration_api() {
    let base = config();
    let cases: &[(&str, &[&str], usize)] = &[
        (
            include_str!("../../config/cta_cn_futures_rules/A_B_M_Y_OI_RM.json"),
            &["A", "B", "M", "Y", "OI", "RM"],
            13,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/RU_NR_BR.json"),
            &["RU", "NR", "BR"],
            2,
        ),
    ];
    for &(body, symbols, rule_count) in cases {
        let request: super::api::FactorsRequest = serde_json::from_str(body).unwrap();
        assert!(request.dry_run);
        for symbol in symbols {
            let product = base.new_product(symbol).unwrap();
            let candidate = super::api::build(&product, &request.frequencies, false).unwrap();
            assert_eq!(candidate.rules.len(), rule_count);
            assert!(candidate.rules.iter().all(|r| r.symbol == *symbol));
            Engine::new(&candidate, Ledger::default()).unwrap();
        }
    }
}

fn minute(i: i64) -> MinuteBar {
    let close = 200_000. + (i as f64 * 0.13).sin() * 500. + i as f64 * 0.1;
    MinuteBar {
        open_time_ms: (1_000_000 + i) * 60_000,
        trading_day: 20261116,
        open: close - 3.,
        high: close + 10.,
        low: close - 12.,
        close,
        snapshot_high: close + 10.,
        snapshot_low: close - 12.,
        volume_lots: 10.,
        turnover_cny: 1000.,
        snapshot_trades: 10,
        buy_volume_lots: 5.,
        sell_volume_lots: 5.,
        buy_turnover_cny: 500.,
        sell_turnover_cny: 500.,
        buy_snapshot_trades: 5.,
        sell_snapshot_trades: 5.,
        size_buckets: Some(SizeBuckets {
            large_turnover_cny: 300. + (i % 7) as f64,
            medium_turnover_cny: 300.,
            small_turnover_cny: 400. - (i % 7) as f64,
            large_buy_cny: 150.,
            large_sell_cny: 150.,
            medium_buy_cny: 150.,
            medium_sell_cny: 150.,
            small_buy_cny: 200.,
            small_sell_cny: 200.,
            ..SizeBuckets::default()
        }),
        mid_price: Some(close + 1.),
        book: Some(Book5 {
            bids: (0..5)
                .map(|k| BookLevel {
                    price: Some(close - 1. - f64::from(k)),
                    volume_lots: Some(10. + ((i + i64::from(k)) % 11) as f64),
                })
                .collect(),
            asks: (0..5)
                .map(|k| BookLevel {
                    price: Some(close + 1. + f64::from(k)),
                    volume_lots: Some(12. + ((i + i64::from(k)) % 13) as f64),
                })
                .collect(),
        }),
        ..MinuteBar::default()
    }
}
fn hour(i: i64) -> super::engine::Bar {
    let mut h = Bars::default();
    h.push(minute(i * 60), 1.).unwrap();
    h.finish(1.).unwrap().unwrap()
}
#[test]
fn native_hour_aggregation_keeps_last_book_and_mid_and_sums_turnover() {
    let mut h = Bars::default();
    for i in 0..59 {
        assert!(h.push(minute(i), 1.).unwrap().is_empty());
    }
    let rows = h.push(minute(59), 1.).unwrap();
    assert_eq!(rows.len(), 1);
    let out = &rows[0];
    assert_eq!(out.minutes, 60);
    assert_eq!(out.trade[5], 60_000.);
    assert_eq!(out.trade[4], 600.);
    assert_eq!(out.mid, minute(59).mid_price.unwrap());
    assert_eq!(out.book, minute(59).book.unwrap());
    assert_eq!(out.end_ms, minute(59).open_time_ms + 60_000);
}

#[test]
fn hfq_hour_preserves_quoted_vwap_and_native_turnover() {
    let mut bars = Bars::default();
    let mut first = minute(0);
    first.vwap = 100.;
    first.buy_vwap = Some(110.);
    first.sell_vwap = Some(90.);
    let mut second = minute(1);
    second.vwap = 200.;
    second.buy_vwap = Some(210.);
    second.sell_vwap = Some(190.);
    assert!(bars.push_hfq(first, 1.).unwrap().is_empty());
    assert!(bars.push_hfq(second, 1.).unwrap().is_empty());
    let bar = bars.finish(1.).unwrap().unwrap();
    assert_eq!(bar.trade[5], 2000.);
    assert_eq!(&bar.trade[23..26], &[150., 160., 140.]);
}
#[test]
fn session_gap_keeps_short_tail_without_inventing_minutes() {
    let mut h = Bars::default();
    h.push(minute(0), 1.).unwrap();
    h.push(minute(1), 1.).unwrap();
    let rows = h.push(minute(17), 1.).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].minutes, 2);
    assert_eq!(rows[0].end_ms, minute(1).open_time_ms + 60_000);
}

#[test]
fn live_hour_and_session_tail_wait_for_their_end_before_advancing() {
    let (_dir, cfg, main) = live_fixture();
    let session_end = night_open() + 4 * 3_600_000;
    for (start, count) in [(night_open(), 60), (session_end - 15 * 60_000, 15)] {
        let end = start + count * 60_000;
        let mut input = super::live::Input::new(live_context(), 1., start);
        input.live_after_ms = start;
        input.last_received_us = (end * 1_000 - 438_000) as u64;
        let mut stream = super::Stream {
            aligned: true,
            input: Some(input),
            extras: Some(super::extras::Extras::new(&cfg).unwrap()),
            ..Default::default()
        };
        let rows = (0..count)
            .map(|i| MinuteBar {
                open_time_ms: start + i * 60_000,
                trading_day: main.trading_day,
                ..minute(i)
            })
            .collect();
        let mut engine = warmed_engine(&cfg);
        let old_hours = engine.hours;
        let old_end = engine.last_end_ms;
        let old_decision = engine.ledger.last_decision_ms;

        stream
            .accept(rows, &mut Bars::default(), &main, true)
            .unwrap();
        let pending = &stream.closed_hours.front().unwrap().bar;
        assert_eq!((pending.start_ms, pending.end_ms), (start, end));
        assert_eq!(pending.minutes, count as usize);
        stream
            .advance_hours(&mut engine, &main, true, end * 1_000 - 1)
            .unwrap();
        assert_eq!(engine.hours, old_hours);
        assert_eq!(engine.last_end_ms, old_end);
        assert_eq!(engine.ledger.last_decision_ms, old_decision);

        for now in [end * 1_000, end * 1_000 + 100_000] {
            stream.advance_hours(&mut engine, &main, true, now).unwrap();
            assert_eq!(engine.hours, old_hours + 1);
            assert_eq!(engine.last_end_ms, end);
            assert_eq!(engine.ledger.last_decision_ms, end);
        }
    }
}

#[test]
fn interruption_before_the_hour_end_invalidates_its_minute_for_repair() {
    let (_dir, cfg, main) = live_fixture();
    let end = night_open() + 4 * 3_600_000;
    let last_minute = end - 60_000;
    let mut input = super::live::Input::new(live_context(), 1., last_minute);
    input.live_after_ms = last_minute;
    input.last_received_us = (end * 1_000 - 438_000) as u64;
    let mut stream = super::Stream {
        aligned: true,
        input: Some(input),
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        ..Default::default()
    };
    let mut hours = Bars::default();
    stream
        .accept(
            vec![MinuteBar {
                open_time_ms: last_minute,
                trading_day: main.trading_day,
                ..minute(0)
            }],
            &mut hours,
            &main,
            true,
        )
        .unwrap();
    assert_eq!(stream.closed_hours.len(), 1);
    assert_eq!(stream.last_closed, Some(last_minute));
    stream
        .observe(super::live::Event::Reset, &mut hours, &main, true)
        .unwrap();
    assert!(stream.closed_hours.is_empty());
    assert_eq!(stream.gap_start, Some(last_minute));
}

#[test]
fn missing_or_invalid_mid_is_rejected_without_using_close() {
    for mid in [None, Some(0.), Some(f64::NAN)] {
        let mut r = minute(0);
        r.mid_price = mid;
        let mut h = Bars::new(crate::cta_factor_calc::config::Interval::Minute);
        assert!(h
            .push(r, 1.)
            .err()
            .unwrap()
            .to_string()
            .contains("mid_price"));
    }
}
#[test]
fn hourly_nq_falls_back_to_close_only_when_mid_is_missing_or_invalid() {
    for mid in [None, Some(0.), Some(f64::NAN)] {
        let mut r = minute(0);
        r.mid_price = mid;
        let mut h = Bars::default();
        h.push(r.clone(), 1.).unwrap();
        assert_eq!(h.finish(1.).unwrap().unwrap().mid, r.close);
    }
}

#[test]
fn hourly_cn_transform_uses_120_and_forward_fills_without_changing_prep() {
    use crate::cta_factor_calc::{config::Interval, engine::Transform};
    let cn = super::engine::parameters(Interval::Hour, false);
    let prep = crate::cta_factor_calc::config::Parameters::for_interval(Interval::Hour, false);
    assert_eq!((cn.normalize_window, cn.normalize_min_periods), (120, 60));
    assert_eq!(
        (prep.normalize_window, prep.normalize_min_periods),
        (24, 16)
    );
    let mut domestic = Transform::new(&cn, Interval::Hour);
    let mut ordinary = Transform::new(&prep, Interval::Hour);
    let mut twin = Transform::new(&cn, Interval::Hour);
    for i in 0..100 {
        domestic.observe_with_forward_fill(Some(i as f64));
        twin.observe_with_forward_fill(Some(i as f64));
        ordinary.observe(Some(i as f64), true);
    }
    // A missing raw value repeats the newest finite one inside the window.
    let carried = domestic.observe_with_forward_fill(None);
    assert_eq!(carried.raw, None);
    assert_eq!(
        carried.value,
        twin.observe_with_forward_fill(Some(99.0)).value
    );
    assert!(carried.ready);
    assert!(!ordinary.observe(None, true).ready);
    // Before any finite raw value nothing is carried.
    assert_eq!(
        Transform::new(&cn, Interval::Hour)
            .observe_with_forward_fill(None)
            .value,
        None
    );
}

#[test]
fn hourly_entry_is_strict_and_exit_includes_the_boundary() {
    use super::engine::{hourly_entry, hourly_exit};
    assert_eq!(hourly_entry(0.9, 0.9, 0.1), 0.);
    assert_eq!(hourly_entry(0.901, 0.9, 0.1), 1.);
    assert_eq!(hourly_entry(0.1, 0.9, 0.1), 0.);
    assert_eq!(hourly_entry(0.099, 0.9, 0.1), -1.);
    assert!(hourly_exit(1, 0.3, 0.3, 0.7));
    assert!(!hourly_exit(1, 0.301, 0.3, 0.7));
    assert!(hourly_exit(-1, 0.7, 0.3, 0.7));
    assert!(!hourly_exit(-1, 0.699, 0.3, 0.7));
}
#[test]
fn bookless_or_unclassified_history_is_rejected_instead_of_zero_filled() {
    for bookless in [false, true] {
        let mut r = minute(0);
        if bookless {
            r.book = None
        } else {
            r.size_buckets = None
        };
        let mut h = Bars::default();
        h.push(r, 1.).unwrap();
        assert!(h.finish(1.).is_err());
    }
}
#[test]
fn preheat_keeps_factual_positions_and_decision_clock() {
    let cfg = config();
    let old = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 123,
        lots_per_rule: 1,
        flags: BTreeMap::from([("baseline_076".into(), 1)]),
        ..Ledger::default()
    };
    let mut e = Engine::new(&cfg, old.clone()).unwrap();
    for i in 0..400 {
        e.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert_eq!(e.ledger.flags, old.flags);
    assert_eq!(e.ledger.last_decision_ms, 123);
    assert_eq!(e.ledger.contract, old.contract);
    assert_eq!(e.latest.len(), 12);
    assert!(e.latest.iter().all(|r| r.target_lots.abs() <= 1));
}
#[test]
fn targets_are_absolute_integer_lots_and_retain_old_contract_clears() {
    let cfg = config();
    let e = Engine::new(
        &cfg,
        Ledger {
            contract: "sn2701".into(),
            last_decision_ms: 1,
            lots_per_rule: 1,
            flags: BTreeMap::from([
                ("baseline_076".into(), 1),
                ("baseline_110".into(), 1),
                ("baseline_037".into(), -1),
            ]),
            retired_contracts: vec!["sn2612".into()],
            ..Ledger::default()
        },
    )
    .unwrap();
    let a = e.targets();
    assert_eq!(a, e.targets());
    assert_eq!(a["targets"][0]["target_lots"], 0);
    assert_eq!(a["targets"][1]["symbol"], "sn2701");
    assert_eq!(a["targets"][1]["target_lots"], 1);
}
#[test]
fn next_trading_day_uses_explicit_scheduled_main_once_then_requires_rest_refresh() {
    let d = Dominant {
        contract: "sn2612".into(),
        trading_day: 20261116,
        source_trading_day: 20261116,
        scheduled_next: "sn2701".into(),
        secondary: None,
        secondary_next: None,
    };
    assert_eq!(d.for_day(20261116).unwrap().contract, "sn2612");
    let next = d.for_day(20261117).unwrap();
    assert_eq!(next.contract, "sn2701");
    assert!(next.for_day(20261118).is_err());
    assert!(d.for_day(20261113).is_err());
}

#[test]
fn zero_trade_minutes_preserve_a_single_complete_hour() {
    let mut h = Bars::default();
    let mut out = Vec::new();
    for i in 0..60 {
        let mut row = minute(i);
        if i % 2 == 0 {
            row.volume_lots = 0.;
            row.turnover_cny = 0.;
            row.snapshot_trades = 0;
            row.buy_volume_lots = 0.;
            row.sell_volume_lots = 0.;
            row.buy_turnover_cny = 0.;
            row.sell_turnover_cny = 0.;
            row.buy_snapshot_trades = 0.;
            row.sell_snapshot_trades = 0.;
            row.size_buckets = Some(SizeBuckets::default());
        }
        out.extend(h.push(row, 1.).unwrap());
    }
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].minutes, 60);
    assert_eq!(out[0].trade[4], 300.);
    assert!(h.finish(1.).unwrap().is_none());
}

#[test]
fn live_rollover_clears_old_contract_and_duplicate_hour_cannot_advance_state() {
    let cfg = config();
    let mut e = Engine::new(
        &cfg,
        Ledger {
            contract: "sn2612".into(),
            flags: BTreeMap::from([("removed_factor".into(), 1)]),
            ..Ledger::default()
        },
    )
    .unwrap();
    for i in 0..1000 {
        e.observe(&hour(i), "sn2701", 1., false).unwrap();
    }
    assert!(e.ready());
    assert_eq!(e.targets()["targets"][0]["target_lots"], 1);
    assert!(e.observe(&hour(1000), "sn2701", 1., true).unwrap());
    assert!(!e.ledger.flags.contains_key("removed_factor"));
    let targets = e.targets();
    assert_eq!(targets["targets"][0]["symbol"], "sn2612");
    assert_eq!(targets["targets"][0]["target_lots"], 0);
    assert_eq!(targets["targets"][1]["symbol"], "sn2701");
    assert!(targets["targets"][1]["target_lots"].as_i64().unwrap().abs() <= 1);
    assert!(!e.observe(&hour(1000), "sn2701", 1., true).unwrap());
    assert_eq!(targets, e.targets());
    let restored: Ledger = serde_json::from_slice(&serde_json::to_vec(&e.ledger).unwrap()).unwrap();
    let restarted = Engine::new(&cfg, restored).unwrap();
    assert_eq!(restarted.targets(), targets);
}

fn live_fixture() -> (tempfile::TempDir, Config, Dominant) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.data_directory = dir.path().into();
    (
        dir,
        cfg,
        Dominant {
            contract: "sn2612".into(),
            trading_day: 20261117,
            source_trading_day: 20261116,
            scheduled_next: "sn2612".into(),
            secondary: None,
            secondary_next: None,
        },
    )
}
fn quote(ms: i64, volume: u64) -> super::live::Event {
    use cn_futures_pbs::msg::{Level, MarketDataMsg};
    let mut q = MarketDataMsg {
        exchange_ts_us: ms * 1000,
        received_us: (ms * 1000) as u64,
        trading_day: 20261117,
        action_day: 20261116,
        source_sequence: ms as u64,
        volume,
        turnover: volume as f64 * 200000.,
        last_price: 200000.,
        open_interest: 1000.,
        bid: std::array::from_fn(|i| Level {
            price: 199990. - i as f64 * 10.,
            quantity: 10,
        }),
        ask: std::array::from_fn(|i| Level {
            price: 200010. + i as f64 * 10.,
            quantity: 10,
        }),
        ..MarketDataMsg::default()
    };
    q.set_symbol(b"sn2612").unwrap();
    q.set_venue("SHFE").unwrap();
    super::live::Event::Quote(Box::new(q))
}
fn night_open() -> i64 {
    chrono::DateTime::parse_from_rfc3339("2026-11-16T21:00:00+08:00")
        .unwrap()
        .timestamp_millis()
}
#[test]
fn native_live_assembly_includes_empty_minutes_and_rejects_continuity_loss() {
    let (_dir, _cfg, main) = live_fixture();
    let start = night_open();
    let mut input = super::live::Input::new(live_context(), 1., start - 1000);
    input.observe(quote(start - 1000, 89), &main).unwrap();
    let mut hours = Vec::new();
    let mut aggregate = Bars::default();
    let mut volume = 89;
    for i in 0..=60 {
        if i != 30 {
            volume += 1;
        }
        for row in input
            .observe(quote(start + i * 60000, volume), &main)
            .unwrap()
        {
            hours.extend(aggregate.push(row, 1.).unwrap());
        }
    }
    assert_eq!(hours.len(), 1);
    assert_eq!(hours[0].minutes, 60);
    assert_eq!(hours[0].start_ms, start);
    assert_eq!(hours[0].end_ms, start + 3600000);
    assert_eq!(hours[0].trade[4], 59.);
    assert_eq!(hours[0].mid, 200000.);
    assert!(input.observe(super::live::Event::Reset, &main).is_err());
}
#[test]
fn partial_first_minute_and_stale_source_cannot_become_closed_minutes() {
    let (_dir, _cfg, main) = live_fixture();
    let start = night_open();
    let quotes = [
        quote(start + 10_000, 100),
        quote(start + 60_000, 101),
        quote(start + 90_000, 102),
    ];
    let raw = quotes
        .into_iter()
        .map(|e| match e {
            super::live::Event::Quote(q) => *q,
            _ => unreachable!(),
        })
        .collect();
    let (mut input, rows) =
        super::live::Input::from_quotes(live_context(), 1., raw, &main).unwrap();
    assert!(rows.is_empty()); // 21:00 was partial; 21:01 is still in progress.
                              // A stale source has no venue clock either: nothing closes by time.
    assert!(input.clock(start + 600_000, 0, &main).unwrap().is_empty());
    let rows = input.observe(quote(start + 120_000, 103), &main).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].open_time_ms, start + 60_000);
    assert_eq!(rows[0].volume_lots, 2.);
}

#[test]
fn input_pause_keeps_status_available_and_cannot_be_cleared_by_rest_recovery() {
    let (_dir, cfg, main) = live_fixture();
    let mut engine = Engine::new(
        &cfg,
        Ledger {
            contract: "sn2612".into(),
            last_decision_ms: 123,
            flags: BTreeMap::from([("baseline_076".into(), 1)]),
            ..Ledger::default()
        },
    )
    .unwrap();
    for i in 0..1000 {
        engine.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    let targets = engine.targets();
    let mut health = super::Health {
        dominant: Some("REST unavailable".into()),
        ..super::Health::default()
    };
    health.pause("missing native interval".into());
    health.dominant = None;
    assert_eq!(health.error(), Some("missing native interval"));
    let state = super::status(&cfg, &main, &engine, health.error(), false);
    assert_eq!(state["phase"], "paused");
    assert_eq!(state["factor_ready"], true);
    assert_eq!(state["live_ready"], false);
    assert_eq!(state["positions"], targets);
    assert_eq!(engine.ledger.last_decision_ms, 123);
}

#[test]
fn reset_reopens_capture_without_losing_frequency_ledgers() {
    let (_dir, cfg, _) = live_fixture();
    let extras = super::extras::Extras::new(&cfg).unwrap();
    let ledgers = extras.ledgers();
    let mut stream = super::Stream {
        aligned: true,
        extras: Some(extras),
        ..Default::default()
    };
    stream.reset();
    assert!(stream.needs_restart);
    stream.begin_recovery();
    assert!(!stream.needs_restart);
    assert!(!stream.aligned);
    assert!(stream.input.is_none());
    assert!(stream.extras.as_ref().unwrap().ledgers() == ledgers);
}

fn warmed_engine(cfg: &Config) -> Engine {
    let mut engine = Engine::new(
        cfg,
        Ledger {
            contract: "sn2612".into(),
            last_decision_ms: 123,
            flags: BTreeMap::from([("baseline_076".into(), 1)]),
            ..Ledger::default()
        },
    )
    .unwrap();
    for i in 0..1000 {
        engine.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(engine.ready());
    engine
}
#[test]
fn a_v1_direction_is_published_with_lots_per_rule() {
    let mut cfg = config();
    cfg.lots_per_rule = 2;
    cfg.validate().unwrap();
    let mut engine = warmed_engine(&cfg);
    for (direction, lots) in [(-1, -2), (0, 0), (1, 2)] {
        engine.ledger.target_direction = Some(direction);
        assert_eq!(engine.targets()["targets"][0]["target_lots"], lots);
        let positions = engine.publication_positions().unwrap();
        let position = positions.values().next().unwrap();
        assert_eq!(
            position.targets.values().copied().collect::<Vec<_>>(),
            [lots]
        );
    }
    cfg.lots_per_rule = 0;
    assert!(cfg.validate().is_err());
}
#[test]
fn panel_changes_keep_factual_lots_until_a_new_live_decision() {
    use crate::cta_perp::config::PositionAlgorithm;
    let cfg = config();
    let mut engine = warmed_engine(&cfg);
    engine.ledger.lots_per_rule = 2;
    let targets = engine.targets();
    assert_eq!(targets["targets"][0]["target_lots"], 2);
    let mut changed = cfg.clone();
    changed.enabled = false;
    changed.position_algorithm = PositionAlgorithm::V1;
    changed.entry.factor_long_quantile = 0.5;
    changed.entry.factor_short_quantile = -0.5;
    changed.exits.factor_exit_quantile_long = -0.2;
    changed.exits.factor_exit_quantile_short = 0.2;
    changed.rules.remove(0);
    let mut next = engine.reconfigure(&changed).unwrap();
    assert_eq!(next.targets(), targets);
    assert_eq!(next.ledger.last_decision_ms, 123);
    assert!(!next.observe(&hour(1000), "sn2612", 1., true).unwrap());
    assert_eq!(next.targets(), targets);
    changed.enabled = true;
    let mut next = next.reconfigure(&changed).unwrap();
    assert!(next.observe(&hour(1001), "sn2612", 1., true).unwrap());
    assert!(matches!(next.ledger.target_direction, Some(-1..=1)));
    assert_eq!(next.ledger.position_algorithm, PositionAlgorithm::V1);
    let restored: Ledger =
        serde_json::from_value(serde_json::to_value(&next.ledger).unwrap()).unwrap();
    assert_eq!(
        Engine::new(&changed, restored).unwrap().targets(),
        next.targets()
    );
    let targets = next.targets();
    let mut back = next.reconfigure(&cfg).unwrap();
    assert_eq!(back.targets(), targets);
    assert!(back.observe(&hour(1002), "sn2612", 1., true).unwrap());
    assert_eq!(back.ledger.position_algorithm, PositionAlgorithm::V0);
    assert!(matches!(back.ledger.target_direction, Some(-1..=1)));
}

#[test]
fn repeated_formula_keeps_independent_signals_and_drops_removed_rules() {
    let mut cfg: Config =
        serde_json::from_str(include_str!("../../config/cta_cn_futures_01.json")).unwrap();
    let publication = cfg.publication.as_mut().unwrap();
    publication.enabled = true;
    publication.products = None;
    publication.retire_hourly_factor_members = false;
    cfg.rules.retain(|rule| rule.factor == "td_pr_012");
    cfg.validate().unwrap();
    let mut ledger = Ledger {
        contract: "sn2612".into(),
        ..Ledger::default()
    };
    ledger.flags.insert("baseline_101".into(), 1);
    ledger.flags.insert("td_pr_012_negative".into(), -1);
    ledger.flags.insert("td_pr_012_positive".into(), 1);
    let mut engine = Engine::new(&cfg, ledger.clone()).unwrap();
    for i in 0..200 {
        engine.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(engine.ready());
    assert_eq!(engine.latest[0].raw, engine.latest[1].raw);
    assert_eq!((engine.latest[0].flag, engine.latest[1].flag), (-1, 1));
    assert!(engine.ledger == ledger);
    assert!(engine.observe(&hour(200), "sn2612", 1., true).unwrap());
    let restored = Engine::new(&cfg, engine.ledger.clone()).unwrap();
    assert!(!restored.ledger.flags.contains_key("baseline_101"));
    assert_eq!(restored.ledger.flags.len(), 2);
    assert_eq!(restored.publication_positions().unwrap().len(), 1);
}
#[test]
fn saving_lots_per_rule_changes_published_targets_at_once() {
    use crate::cta_perp::config::PositionAlgorithm;
    let (_dir, mut cfg, _) = live_fixture();
    cfg.position_algorithm = PositionAlgorithm::V1;
    let path = cfg.data_directory.join("config.json");
    super::atomic(&path, &cfg).unwrap();
    let audit = cfg.data_directory.join("audit");
    let mut engine = warmed_engine(&cfg);
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    engine.ledger.position_algorithm = PositionAlgorithm::V1;
    engine.ledger.target_direction = Some(-1);
    assert_eq!(engine.targets()["targets"][0]["target_lots"], -1);
    let mut spec = frequency_spec(&cfg, usize::MAX);
    spec.lots_per_rule = Some(2);
    let next = super::api::build(
        &cfg,
        &BTreeMap::from([("1h".to_owned(), Some(spec.clone()))]),
        false,
    )
    .unwrap();
    super::api::apply(
        next,
        true,
        None,
        &path,
        &mut cfg,
        &mut engine,
        &mut extras,
        &audit,
    )
    .unwrap();
    assert_eq!(Config::load(&path).unwrap().lots_per_rule, 2);
    assert_eq!(engine.targets()["targets"][0]["target_lots"], -2);
    spec.lots_per_rule = Some(0);
    assert!(super::api::build(
        &cfg,
        &BTreeMap::from([("1h".to_owned(), Some(spec))]),
        false
    )
    .is_err());
}
#[test]
fn configuration_writes_are_audited_and_never_move_the_ledger_by_themselves() {
    let (_dir, mut cfg, _) = live_fixture();
    let path = cfg.data_directory.join("config.json");
    super::atomic(&path, &cfg).unwrap();
    let audit = cfg.data_directory.join("audit");
    let mut engine = warmed_engine(&cfg);
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    let factual = engine.targets();
    let mut spec = frequency_spec(&cfg, usize::MAX);
    spec.entry.as_mut().unwrap().factor_long_quantile = 0.95;
    spec.rules[0].nq = "关闭".into();
    let next = super::api::build(
        &cfg,
        &BTreeMap::from([("1h".to_owned(), Some(spec))]),
        false,
    )
    .unwrap();
    for _ in 0..2 {
        super::api::apply(
            next.clone(),
            true,
            None,
            &path,
            &mut cfg,
            &mut engine,
            &mut extras,
            &audit,
        )
        .unwrap();
    }
    assert_eq!(
        Config::load(&path).unwrap().entry.factor_long_quantile,
        0.95
    );
    assert_eq!(engine.targets(), factual);
    // An unchanged write records nothing new.
    assert_eq!(
        crate::common::parameter_audit::read_batch(&audit, 0)
            .unwrap()
            .records
            .len(),
        1
    );
    // A configuration that cannot run is refused; file and ledger stay.
    let saved = std::fs::read(&path).unwrap();
    let mut invalid = cfg.clone();
    invalid.rules[0].factor = "no_such_factor".into();
    assert!(super::api::apply(
        invalid,
        true,
        None,
        &path,
        &mut cfg,
        &mut engine,
        &mut extras,
        &audit,
    )
    .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), saved);
    assert_eq!(engine.targets(), factual);
}
#[tokio::test]
async fn the_page_and_reads_are_open_but_every_write_needs_the_access_token() {
    use super::api::{Group, Handle};
    use std::sync::{Arc, RwLock};
    let (_dir, cfg, _) = live_fixture();
    let digest = super::panel::access_digest(&cfg).unwrap();
    let token = std::fs::read_to_string(cfg.data_directory.join("config-access-token")).unwrap();
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let group = Group {
        access_digest: digest,
        primary: "SN".into(),
        // A held contract, the dominant's latest close and the multiplier.
        reports: Arc::new(RwLock::new(BTreeMap::from([(
            "SN".to_owned(),
            Arc::new(RwLock::new(serde_json::json!({
                "summary": {"contract": "sn2701"},
                "valuation": {"contract": "sn2702", "price": 250000.0,
                    "price_ms": 1, "multiplier": 1.0},
            }))),
        )]))),
        products: Arc::new(RwLock::new(BTreeMap::from([(
            "SN".to_owned(),
            Handle {
                tx,
                stored: Arc::new(RwLock::new(cfg.clone())),
            },
        )]))),
        writes: Arc::default(),
        binder: None,
        spawner: None,
        config_directory: std::path::PathBuf::new(),
    };
    let app = super::panel::router().merge(super::api::router(group));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::new();
    let get = |path: &str| client.get(format!("{url}{path}")).send();
    let page = get("/").await.unwrap().text().await.unwrap();
    assert!(page.contains("data-native-futures=\"true\""));
    assert!(page.contains("CTA 配置中心"));
    let whole = get("/api/config").await.unwrap().text().await.unwrap();
    assert!(!whole.contains("redis_endpoint"));
    let whole: serde_json::Value = serde_json::from_str(&whole).unwrap();
    assert_eq!(
        whole["products"]["SN"]["frequencies"]["1h"]["position_algorithm"],
        "v0"
    );
    let index: serde_json::Value = get("/api/products").await.unwrap().json().await.unwrap();
    assert_eq!(index["products"][0]["symbol"], "SN");
    assert_eq!(index["products"][0]["path"], "");
    let lots = cfg.product_lots();
    assert_eq!(
        index["products"][0]["valuation"],
        serde_json::json!({"lots": lots, "max_lots": lots, "min_lots": 1, "contract": "sn2701", "price": 250000.0,
            "price_ms": 1, "multiplier": 1.0, "max_notional": f64::from(lots) * 250000.0})
    );
    let response = get("/api/products/sn").await.unwrap();
    assert_eq!(response.status(), 200);
    let detail: serde_json::Value = response.json().await.unwrap();
    assert_eq!(detail["frequencies"].as_object().unwrap().len(), 5);
    assert_eq!(
        detail["frequencies"]["day"],
        serde_json::json!({"enabled":false, "rules":[]})
    );
    assert_eq!(detail["configured"], serde_json::json!(["1h"]));
    assert!(detail["window_parameters"]["1h"]["factor"].is_object());
    let writes = [
        ("/api/config", serde_json::json!({"products":{}})),
        (
            "/api/products/SN/factors",
            serde_json::json!({"frequencies":{}}),
        ),
        ("/api/products/switch", serde_json::json!({"products":{}})),
        ("/api/recompute", serde_json::json!({})),
    ];
    for (path, body) in &writes {
        let status = client
            .post(format!("{url}{path}"))
            .json(body)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, 401, "{path}");
    }
    let status = client
        .post(format!("{url}/api/products/SN/factors"))
        .bearer_auth(&token)
        .header("origin", "http://other.test")
        .json(&writes[1].1)
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, 403);
    // The page's 校验 button validates exactly like a save and changes nothing.
    let checked: serde_json::Value = client
        .post(format!("{url}/api/products/SN/factors"))
        .bearer_auth(&token)
        .json(&serde_json::json!({"frequencies":{"1h":detail["frequencies"]["1h"]},"dry_run":true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(checked["valid"], true);
    // Malformed requests say what is wrong and show a well-formed example.
    for (body, detail) in [
        ("{\"frequency\":{}}", "unknown field `frequency`"),
        ("{\"frequencies\":", "EOF while parsing"),
        (
            "{\"frequencies\":{\"1h\":{\"enabled\":\"yes\",\"rules\":[]}}}",
            "invalid type",
        ),
    ] {
        let response = client
            .post(format!("{url}/api/products/SN/factors"))
            .bearer_auth(&token)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{body}");
        let reply: serde_json::Value = response.json().await.unwrap();
        assert!(
            reply["detail"].as_str().unwrap().contains(detail),
            "{reply}"
        );
        assert_eq!(reply["endpoint"], "POST /api/products/:symbol/factors");
        assert!(reply["expected"]["body"]["frequencies"]["1h"]["rules"].is_array());
    }
    let response = get("/api/recompute").await.unwrap();
    assert_eq!(response.status(), 405);
    let reply: serde_json::Value = response.json().await.unwrap();
    assert_eq!(reply["error"], "use POST /api/recompute");
    assert!(reply["expected"]["body"]["products"].is_array());
    let response = get("/api/no-such-thing").await.unwrap();
    assert_eq!(response.status(), 404);
    let reply: serde_json::Value = response.json().await.unwrap();
    assert!(reply["endpoints"]["POST /api/config"]["body"].is_object());
    let endpoints: serde_json::Value = get("/api").await.unwrap().json().await.unwrap();
    assert!(endpoints["POST /api/products/switch"]["body"]["products"].is_object());
    let unauthorized: serde_json::Value = client
        .post(format!("{url}/api/products/switch"))
        .json(&serde_json::json!({"products":{}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(unauthorized["hint"].as_str().unwrap().contains("Bearer"));
    server.abort();
}

fn live_context() -> super::live::Context {
    session_context(&[(21 * 3600, 3600)])
}

fn session_context(windows: &[(u32, u32)]) -> super::live::Context {
    market_context(windows, "2026-11-01", 202611)
}

fn market_context(
    windows: &[(u32, u32)],
    snapshot: &str,
    applies_month: u32,
) -> super::live::Context {
    use cn_market_proto::*;
    super::live::Context::new(
        cn_futures_core::session::Exchange::Xsge,
        "SN",
        GetSizeThresholdsResponse {
            products: vec![ProductThresholds {
                product: "SN".into(),
                thresholds: vec![SizeThreshold {
                    applies_month,
                    p50_turnover_cny: 100000.,
                    p90_turnover_cny: 500000.,
                }],
            }],
        },
        GetTradingSessionsResponse {
            snapshot_as_of: snapshot.into(),
            products: vec![ProductSessions {
                product: "SN".into(),
                windows: windows
                    .iter()
                    .map(|&(begin_sec, end_sec)| SessionWindow { begin_sec, end_sec })
                    .collect(),
            }],
        },
    )
    .unwrap()
}

fn shanghai_ms(local: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(&format!("{local}+08:00"))
        .unwrap()
        .timestamp_millis()
}

#[test]
fn month_roll_uses_previous_threshold_until_live_parameters_refresh() {
    let windows = [(21 * 3600, 3600)];
    let mut context = session_context(&windows);
    // Monday 30 November's day session is November's trading day; its night
    // session already trades for 1 December.
    let november = shanghai_ms("2026-11-30T14:59:59") * 1000;
    let december = shanghai_ms("2026-11-30T21:00:00") * 1000;
    assert_eq!(context.threshold(december).unwrap().applies_month, 202611);
    assert!(context
        .threshold(shanghai_ms("2026-10-29T10:00:00") * 1000)
        .is_err());

    let mut stream = super::Stream {
        aligned: true,
        input: Some(super::live::Input::new(
            context.clone(),
            10.,
            november / 1000,
        )),
        ..super::Stream::default()
    };
    stream.refresh_parameters(&mut context, market_context(&windows, "2026-11-26", 202612));
    assert!(stream.aligned);
    assert_eq!(context.snapshot_as_of, "2026-11-26");
    let input = stream.input.as_ref().unwrap();
    assert_eq!(input.context.snapshot_as_of, "2026-11-26");
    assert_eq!(
        input.context.threshold(november).unwrap().applies_month,
        202611
    );
    assert_eq!(
        input.context.threshold(december).unwrap().applies_month,
        202612
    );
    // One trading day uses one month on both sides of midnight.
    for local in [
        "2026-11-30T23:59:59",
        "2026-12-01T00:00:00",
        "2026-12-01T14:59:00",
    ] {
        assert_eq!(
            input
                .context
                .threshold(shanghai_ms(local) * 1000)
                .unwrap()
                .applies_month,
            202612
        );
    }

    stream.refresh_parameters(
        &mut context,
        market_context(&[(21 * 3600, 2 * 3600)], "2026-11-27", 202612),
    );
    assert!(!stream.aligned);
    assert!(stream.needs_restart);
}

#[test]
fn weekend_session_times_are_not_trading_minutes() {
    let context = session_context(&[(9 * 3600, 10 * 3600 + 900), (21 * 3600, 3600)]);
    // Friday night and its after-midnight tail on Saturday trade.
    assert!(context.allows(shanghai_ms("2026-11-20T21:30:00")));
    assert!(context.allows(shanghai_ms("2026-11-21T00:30:00")));
    // Saturday day/night and Sunday's night tail on Monday do not.
    assert!(!context.allows(shanghai_ms("2026-11-21T09:00:00")));
    assert!(!context.allows(shanghai_ms("2026-11-21T21:30:00")));
    assert!(!context.allows(shanghai_ms("2026-11-22T09:30:00")));
    assert!(!context.allows(shanghai_ms("2026-11-23T00:30:00")));
    // Monday day and night trade again.
    assert!(context.allows(shanghai_ms("2026-11-23T09:00:00")));
    assert!(context.allows(shanghai_ms("2026-11-23T21:30:00")));
}

#[test]
fn friday_night_close_has_no_overdue_minute_over_the_weekend() {
    let context = session_context(&[(9 * 3600, 10 * 3600 + 900), (21 * 3600, 3600)]);
    let main = Dominant {
        contract: "sn2612".into(),
        trading_day: 20261123,
        source_trading_day: 20261120,
        scheduled_next: "sn2612".into(),
        secondary: None,
        secondary_next: None,
    };
    let start = shanghai_ms("2026-11-21T00:58:00");
    let mut input = super::live::Input::new(context, 1., start);
    let mut volume = 100;
    // Snapshots every 500 ms through the 01:00 close of Friday's night session.
    for slot in 1..=240 {
        volume += 1;
        let super::live::Event::Quote(mut q) = quote(start + slot * 500, volume) else {
            unreachable!()
        };
        q.trading_day = 20261123;
        q.action_day = 20261120;
        input.observe(super::live::Event::Quote(q), &main).unwrap();
    }
    // Saturday 09:00 used to be reported missing after the close grace period.
    assert_eq!(
        input.overdue_minute(shanghai_ms("2026-11-21T10:30:00")),
        None
    );
    assert_eq!(
        input.overdue_minute(shanghai_ms("2026-11-22T23:30:00")),
        None
    );
    // Monday morning belongs to the same trading day and is due again.
    assert_eq!(
        input.overdue_minute(shanghai_ms("2026-11-23T09:02:00")),
        Some(shanghai_ms("2026-11-23T09:00:00"))
    );
}

#[test]
fn day_close_has_no_overdue_minute_in_the_next_trading_day() {
    let context = session_context(&[(9 * 3600, 10 * 3600 + 900), (21 * 3600, 3600)]);
    let main = Dominant {
        contract: "sn2612".into(),
        trading_day: 20261120,
        source_trading_day: 20261119,
        scheduled_next: "sn2612".into(),
        secondary: None,
        secondary_next: None,
    };
    let start = shanghai_ms("2026-11-20T10:13:00");
    let mut input = super::live::Input::new(context, 1., start);
    let mut volume = 100;
    for slot in 1..=240 {
        volume += 1;
        let super::live::Event::Quote(mut q) = quote(start + slot * 500, volume) else {
            unreachable!()
        };
        q.trading_day = 20261120;
        q.action_day = 20261120;
        input.observe(super::live::Event::Quote(q), &main).unwrap();
    }
    // Friday 21:00 opens trading day 20261123 (also the case before a holiday);
    // it starts with that day's first quote, not as this day's overdue minute.
    assert_eq!(
        input.overdue_minute(shanghai_ms("2026-11-20T21:30:00")),
        None
    );
}

#[test]
fn loaded_history_reports_closed_session_before_live_alignment() {
    let context = live_context();
    let stream = super::Stream::default();
    let before_open = night_open() - 3_600_000;
    assert_eq!(
        stream.phase(true, Some(&context), before_open, "waiting_live"),
        "market_closed"
    );
    assert_eq!(
        stream.phase(true, Some(&context), night_open(), "waiting_live"),
        "waiting_live"
    );
    assert_eq!(
        stream.phase(false, Some(&context), night_open(), "waiting_live"),
        "warming"
    );
}

fn metadata() -> cn_market_proto::Contract {
    cn_market_proto::Contract {
        exchange: cn_market_proto::Exchange::Shfe as i32,
        product: "SN".into(),
        native_code: "sn2612".into(),
        canonical_code: "sn2612".into(),
        volume_multiple: 1.,
        price_tick: 10.,
        price_tick_source: "instrument".into(),
    }
}
#[test]
fn fixed_first_minute_handoff_succeeds_while_grpc_still_lags_the_local_tail() {
    use super::{history::History, recovery};
    let (_dir, cfg, main) = live_fixture();
    let ledger = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 123,
        flags: BTreeMap::from([("baseline_078".into(), 1)]),
        ..Ledger::default()
    };
    let mut history = History {
        contract: Some(metadata()),
        session_snapshot: "2026-11-01".into(),
        ..History::default()
    };
    for i in 0..1100 {
        let r = minute(i * 60);
        history.minutes.insert(r.open_time_ms, r);
    }
    let prefix_count = history.minutes.len();
    let market = live_context();
    let local: Vec<_> = (0..10)
        .map(|i| {
            let mut r = minute(1100 * 60 + i);
            r.open_time_ms = night_open() + (i + 1) * 60_000;
            r.trading_day = main.trading_day;
            r
        })
        .collect();
    let anchor = local[0].open_time_ms;
    let attempt = |history: &History| {
        recovery::recover(&cfg, &main, history, ledger.clone(), &market, &local)
    };
    assert!(attempt(&history).unwrap().engine.ready());
    history
        .minutes
        .insert(local[5].open_time_ms, local[5].clone());
    let mut first = local[0].clone();
    first.provisional = true;
    history.minutes.insert(anchor, first.clone());
    history.through_ms = anchor + 59_999;
    assert_eq!(attempt(&history).unwrap().anchor_ms, anchor);
    history.through_ms = anchor + 60_000;
    let mut out = attempt(&history).unwrap();
    assert_eq!(out.anchor_ms, anchor);
    assert_eq!(out.history_rows, prefix_count + local.len());
    assert_eq!(
        out.hours.last_minute_ms(),
        Some(local.last().unwrap().open_time_ms)
    );
    assert!(out.engine.ledger == ledger);
    assert!(out.engine.ready());
    let mut completed = Vec::new();
    for i in 10..60 {
        let mut r = minute(1100 * 60 + i);
        r.open_time_ms = night_open() + (i + 1) * 60_000;
        r.trading_day = main.trading_day;
        completed.extend(out.hours.push(r, 1.).unwrap());
    }
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].minutes, 60);
    assert_eq!(completed[0].start_ms, anchor);
    // A conflicting completed historical boundary leaves the captured live minute authoritative.
    first.buy_volume_lots += 1.;
    history.minutes.insert(anchor, first);
    let recovered = attempt(&history).unwrap();
    assert_eq!(recovered.anchor_ms, anchor);
    assert!(recovered.engine.ledger == ledger);
}
#[test]
fn equality_requires_complete_baseline_fields_not_just_a_timestamp() {
    let a = minute(0);
    for change in 0..4 {
        let mut b = a.clone();
        match change {
            0 => b.turnover_cny += 10.,
            1 => b.size_buckets.as_mut().unwrap().large_buy_cny += 1.,
            2 => b.book.as_mut().unwrap().bids[4].volume_lots = Some(100.),
            _ => b.size_buckets = None,
        }
        assert!(!super::recovery::same_minute(&a, &b));
    }
    assert!(super::recovery::same_minute(&a, &a));
}
#[test]
fn repeated_provisional_ranges_replace_revisions_and_removed_rows() {
    use cn_market_proto::{DataState, GetMinuteBarsResponse};
    let (_dir, _cfg, main) = live_fixture();
    let mut history = super::history::History::default();
    let mut r = minute(0);
    r.provisional = true;
    let ts = r.open_time_ms;
    let response = |bars| GetMinuteBarsResponse {
        contract: Some(metadata()),
        bars,
        data_state: Some(DataState {
            latest_trading_day: main.source_trading_day,
            session_snapshot_as_of: "2026-11-01".into(),
            ..DataState::default()
        }),
    };
    history
        .merge(&config(), &main, response(vec![r.clone()]), ts, ts + 60_000)
        .unwrap();
    r.close += 10.;
    history
        .merge(&config(), &main, response(vec![r.clone()]), ts, ts + 60_000)
        .unwrap();
    assert_eq!(history.minutes[&ts].close, r.close);
    history
        .merge(&config(), &main, response(vec![]), ts, ts + 60_000)
        .unwrap();
    assert!(history.minutes.is_empty());
}
#[test]
fn reconnect_clears_the_first_minute_and_cached_tail_but_keeps_targets() {
    let (_dir, cfg, main) = live_fixture();
    let engine = warmed_engine(&cfg);
    let targets = engine.targets();
    let mut stream = super::Stream {
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        ..Default::default()
    };
    let mut hours = Bars::default();
    stream
        .observe(quote(night_open(), 100), &mut hours, &main, true)
        .unwrap();
    stream.prepare(live_context(), 1., &main).unwrap();
    for i in 1..=4 {
        stream
            .observe(
                quote(night_open() + i * 60_000, 100 + i as u64),
                &mut hours,
                &main,
                true,
            )
            .unwrap();
    }
    assert_eq!(
        stream.minutes.first().unwrap().open_time_ms,
        night_open() + 60_000
    );
    assert_eq!(stream.minutes.len(), 3);
    assert_eq!(engine.targets(), targets);
    assert!(stream
        .observe(super::live::Event::Reset, &mut hours, &main, true)
        .is_ok());
    assert!(stream.minutes.is_empty());
    assert!(!stream.aligned);
    assert!(stream.input.is_none());
    assert_eq!(engine.targets(), targets);
}
#[test]
fn live_minutes_stay_classified_through_midnight_without_the_new_threshold() {
    let (_dir, _cfg, mut main) = live_fixture();
    main.trading_day = 20261201;
    let midnight = shanghai_ms("2026-12-01T00:00:00");
    let start = midnight - 60_000;
    let mut input = super::live::Input::new(live_context(), 1., start);
    let mut rows = Vec::new();
    for slot in 0..=240 {
        let ts = start + slot * 500;
        let super::live::Event::Quote(mut q) = quote(ts, 100 + slot as u64) else {
            unreachable!()
        };
        q.trading_day = 20261201;
        q.action_day = if ts < midnight { 20261130 } else { 20261201 };
        rows.extend(input.observe(super::live::Event::Quote(q), &main).unwrap());
    }
    let row = rows
        .iter()
        .find(|row| row.open_time_ms == midnight)
        .unwrap();
    let sizes = row.size_buckets.as_ref().unwrap();
    assert!(row.turnover_cny > 0.);
    assert_eq!(sizes.medium_turnover_cny, row.turnover_cny);
}
#[test]
fn duplicate_snapshots_are_ignored_and_conflicting_identities_block() {
    let (_dir, _cfg, main) = live_fixture();
    let mut input = super::live::Input::new(live_context(), 1., night_open());
    input.observe(quote(night_open(), 100), &main).unwrap();
    input.observe(quote(night_open(), 100), &main).unwrap();
    assert!(input
        .observe(quote(night_open(), 101), &main)
        .err()
        .unwrap()
        .to_string()
        .contains("duplicate"));
}

#[test]
fn initialized_stream_releases_startup_cache_and_stays_warm_after_source_loss() {
    let (_dir, cfg, main) = live_fixture();
    let engine = warmed_engine(&cfg);
    let factual = engine.targets();
    let mut stream = super::Stream {
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        ..Default::default()
    };
    let mut hours = Bars::default();
    stream
        .observe(quote(night_open(), 100), &mut hours, &main, true)
        .unwrap();
    stream.prepare(live_context(), 1., &main).unwrap();
    for i in 1..=4 {
        stream
            .observe(
                quote(night_open() + i * 60_000, 100 + i as u64),
                &mut hours,
                &main,
                true,
            )
            .unwrap();
    }
    assert!(!stream.minutes.is_empty());
    stream.activate();
    assert_eq!(stream.minutes.capacity(), 0);
    assert!(!stream.pending.has());
    assert!(stream.prepare(live_context(), 1., &main).is_err());
    stream
        .observe(
            quote(night_open() + 5 * 60_000, 105),
            &mut hours,
            &main,
            true,
        )
        .unwrap();
    assert!(stream.minutes.is_empty());
    stream
        .observe(super::live::Event::Reset, &mut hours, &main, true)
        .unwrap();
    assert!(!stream.needs_restart);
    assert!(!stream.ready());
    stream
        .observe(
            quote(night_open() + 6 * 60_000, 106),
            &mut hours,
            &main,
            true,
        )
        .unwrap();
    assert!(!stream.pending.has());
    assert!(stream.prepare(live_context(), 1., &main).is_err());
    assert_eq!(engine.targets(), factual);
}

#[test]
fn ordinary_next_day_reuses_initialized_parameters_and_keeps_factor_windows() {
    let (_dir, cfg, main) = live_fixture();
    let engine = warmed_engine(&cfg);
    let factual = engine.targets();
    let mut stream = super::Stream {
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        ..Default::default()
    };
    let mut hours = Bars::default();
    stream
        .observe(quote(night_open(), 100), &mut hours, &main, true)
        .unwrap();
    stream.prepare(live_context(), 1., &main).unwrap();
    stream.activate();
    let next = Dominant {
        trading_day: 20261118,
        ..main.clone()
    };
    let start = night_open() + 86_400_000;
    stream.next_day(&main, &next, start, &mut hours).unwrap();
    for i in 0..=2 {
        let super::live::Event::Quote(mut q) = quote(start + i * 60_000, i as u64) else {
            unreachable!()
        };
        q.trading_day = next.trading_day;
        q.action_day = 20261117;
        stream
            .observe(super::live::Event::Quote(q), &mut hours, &next, true)
            .unwrap();
    }
    assert!(stream.aligned);
    assert!(!stream.needs_restart);
    assert!(stream.minutes.is_empty());
    assert!(engine.ready());
    assert_eq!(engine.targets(), factual);
    assert_eq!(hours.last_minute_ms(), Some(start + 60_000));
}

#[test]
fn displayed_windows_are_the_prep_parameters_at_each_frequency() {
    let windows = super::panel::window_parameters();
    for (name, norm, norm_min, rank, rank_min) in [
        ("1min", 1440, 1000, 2880, 1440),
        ("5min", 288, 200, 576, 288),
        ("15min", 96, 67, 192, 96),
        ("1h", 120, 60, 48, 24),
    ] {
        let p = &windows[name];
        assert_eq!(p["factor"]["normalize_window"], norm);
        assert_eq!(p["factor"]["normalize_min_periods"], norm_min);
        assert_eq!(p["factor"]["rank_window"], rank);
        assert_eq!(p["factor"]["rank_min_periods"], rank_min);
        assert_eq!(p["factor"]["clip_zscore"], 3.0);
        assert_eq!(
            p["factor_rank_ties"],
            if name == "1h" {
                "inclusive"
            } else {
                "midpoint"
            }
        );
        assert_eq!(p["nq"]["lookback"], 120);
        assert_eq!(p["nq"]["rank_window"], 120);
        assert_eq!(p["nq"]["rank_min_periods"], 60);
    }
}

#[test]
fn minute_frequencies_use_clock_aligned_bars_and_keep_hourly_convention() {
    use crate::cta_factor_calc::config::Interval;
    for (interval, expected, minutes_per_bar) in [
        (Interval::Minute, 30, 1),
        (Interval::FiveMinutes, 6, 5),
        (Interval::FifteenMinutes, 2, 15),
        (Interval::Hour, 0, 60),
    ] {
        let mut aggregate = Bars::new(interval);
        let mut output = Vec::new();
        // 1,000,005 is divisible by both 5 and 15.
        for i in 5..35 {
            output.extend(aggregate.push(minute(i), 1.).unwrap());
        }
        assert_eq!(output.len(), expected);
        for bar in output {
            assert_eq!(bar.minutes, minutes_per_bar);
        }
    }
    let mut five = Bars::new(Interval::FiveMinutes);
    let mut output = Vec::new();
    for i in 6..15 {
        output.extend(five.push(minute(i), 1.).unwrap());
    }
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].start_ms, minute(10).open_time_ms);
}

#[test]
fn new_frequencies_default_off_and_load_separate_fact_ledgers() {
    use crate::cta_factor_calc::config::Interval;
    let (_dir, cfg, _) = live_fixture();
    let old = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 99,
        flags: BTreeMap::from([("baseline_076".into(), -1)]),
        ..Ledger::default()
    };
    super::atomic(&cfg.data_directory.join("positions_1min.json"), &old).unwrap();
    let extras = super::extras::Extras::new(&cfg).unwrap();
    let v = extras.views(false);
    assert_eq!(v["1min"]["enabled"], false);
    assert_eq!(v["1min"]["positions"]["targets"][0]["target_lots"], -1);
    assert_eq!(
        v["5min"]["positions"]["targets"].as_array().unwrap().len(),
        0
    );
    assert_eq!(cfg.for_interval(Interval::Hour).rules.len(), 12);
    assert!(cfg.for_interval(Interval::Minute).rules.is_empty());
    assert!(cfg.frequencies.is_empty());
}

#[test]
fn extra_frequency_fault_does_not_stop_other_frequencies() {
    let (_dir, cfg, main) = live_fixture();
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    let mut row = minute(0);
    row.book = None;
    extras
        .push(row, 1., &main, &live_context(), None, false)
        .unwrap();
    let views = extras.views(false);
    assert!(views["1min"]["error"].is_string());
    assert!(views["5min"]["error"].is_null());
    assert!(views["15min"]["error"].is_null());
}

#[test]
fn configured_minute_frequency_preheats_and_persists_its_own_targets() {
    use super::api::RuleSpec;
    use crate::cta_factor_calc::config::Interval;
    let (_dir, mut cfg, main) = live_fixture();
    let path = cfg.data_directory.join("config.json");
    super::atomic(&path, &cfg).unwrap();
    let initial = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 123,
        flags: BTreeMap::from([("baseline_076".into(), 1)]),
        ..Ledger::default()
    };
    super::atomic(&cfg.data_directory.join("positions.json"), &initial).unwrap();
    let mut engine = Engine::new(&cfg, initial.clone()).unwrap();
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    let context = live_context();
    for i in 0..4500 {
        extras
            .push(minute(i), 1., &main, &context, None, false)
            .unwrap();
    }
    let mut spec = frequency_spec(&cfg, 0);
    let rule = cfg
        .rules
        .iter()
        .find(|r| r.factor == "baseline_076")
        .unwrap();
    spec.rules = vec![RuleSpec {
        factor: rule.factor.clone(),
        sign: rule.sign,
        nq: rule.nq.clone(),
        id: rule.id.clone(),
        smoothing: None,
    }];
    spec.enabled = false;
    let audit = cfg.data_directory.join("audit");
    let mut write = |cfg: &mut Config, spec: &super::api::FrequencySpec| {
        let next = super::api::build(
            cfg,
            &BTreeMap::from([("1min".to_owned(), Some(spec.clone()))]),
            false,
        )
        .unwrap();
        super::api::apply(
            next,
            true,
            None,
            &path,
            cfg,
            &mut engine,
            &mut extras,
            &audit,
        )
        .unwrap();
    };
    write(&mut cfg, &spec);
    assert!(super::ledger(&cfg).unwrap() == initial);
    assert!(cfg.enabled);
    assert_eq!(cfg.rules.len(), 12);
    spec.enabled = true;
    write(&mut cfg, &spec);
    assert_eq!(extras.views(false)["1min"]["factor_ready"], true);
    let end = chrono::Utc::now().timestamp_millis().div_euclid(60_000) * 60_000;
    let mut row = minute(4501);
    row.open_time_ms = end - 60_000;
    extras
        .push(row, 1., &main, &context, Some(end - 1), true)
        .unwrap();
    extras.persist().unwrap();
    let minute_ledger = super::ledger(&cfg.for_interval(Interval::Minute)).unwrap();
    assert_eq!(minute_ledger.last_decision_ms, end);
    assert_eq!(minute_ledger.contract, "sn2612");
    assert!(super::ledger(&cfg).unwrap() == initial);
    assert!(cfg.data_directory.join("positions_1min.json").exists());
    assert!(!cfg.data_directory.join("positions_5min.json").exists());
}

#[test]
fn recovery_warms_independent_minute_ledger_without_replaying_positions() {
    use super::config::FrequencyConfig;
    use crate::cta_factor_calc::config::Interval;
    let (_dir, mut cfg, main) = live_fixture();
    cfg.enabled = false;
    cfg.frequencies.insert(
        "1min".into(),
        FrequencyConfig {
            enabled: true,
            lots_per_rule: None,
            position_algorithm: cfg.position_algorithm,
            entry: cfg.entry.clone(),
            exits: cfg.exits.clone(),
            combination: cfg.combination.clone(),
            rules: vec![cfg
                .rules
                .iter()
                .find(|r| r.factor == "baseline_076")
                .unwrap()
                .clone()],
        },
    );
    let hourly = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 321,
        flags: BTreeMap::from([("baseline_078".into(), 1)]),
        ..Ledger::default()
    };
    let minute_ledger = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 123,
        flags: BTreeMap::from([("baseline_076".into(), -1)]),
        ..Ledger::default()
    };
    super::atomic(
        &cfg.data_directory.join("positions_1min.json"),
        &minute_ledger,
    )
    .unwrap();
    let mut history = super::history::History {
        contract: Some(metadata()),
        session_snapshot: "2026-11-01".into(),
        ..Default::default()
    };
    for i in 0..=5000 {
        let mut row = minute(i);
        row.trading_day = main.trading_day;
        history.minutes.insert(row.open_time_ms, row);
    }
    let local: Vec<_> = (5000..5010)
        .map(|i| {
            let mut row = minute(i);
            row.trading_day = main.trading_day;
            row
        })
        .collect();
    let result = super::recovery::recover(
        &cfg,
        &main,
        &history,
        hourly.clone(),
        &live_context(),
        &local,
    )
    .unwrap();
    assert!(result.engine.ledger == hourly);
    assert!(result.extras.ledgers()[&Interval::Minute] == minute_ledger);
    let view = result.extras.views(false);
    assert_eq!(view["1min"]["factor_ready"], true);
    assert_eq!(view["1min"]["positions"]["targets"][0]["target_lots"], -1);
    assert_eq!(result.anchor_ms, local[0].open_time_ms);
}
fn quote_for(symbol: &[u8], ms: i64, volume: u64) -> super::live::Event {
    let mut event = quote(ms, volume);
    if let super::live::Event::Quote(q) = &mut event {
        q.set_symbol(symbol).unwrap();
    }
    event
}
/// Dominant and secondary snapshots every 500 ms from 21:00:00.5; returns the
/// exchange time of the quote that emitted the 21:01 minute, if any.
fn feed_two_contracts(
    input: &mut super::live::Input,
    main: &Dominant,
    start: i64,
    secondary_until: i64,
    main_until: i64,
) -> Option<i64> {
    let mut sealed_at = None;
    let mut volume = 100;
    for slot in 1..=240 {
        let ms = start + slot * 500;
        let mut events = vec![];
        if ms <= main_until {
            volume += 1;
            events.push(quote_for(b"sn2612", ms, volume));
        }
        if ms <= secondary_until {
            events.push(quote_for(b"sn2701", ms, 50));
        }
        for event in events {
            let rows = input.observe(event, main).unwrap();
            if rows.iter().any(|r| r.open_time_ms == start + 60_000) {
                assert!(sealed_at.is_none(), "a minute is emitted once");
                sealed_at = Some(ms);
            }
        }
    }
    sealed_at
}
#[test]
fn dominant_and_secondary_final_snapshot_slots_seal_the_minute_without_waiting() {
    let (_dir, _cfg, mut main) = live_fixture();
    main.secondary = Some("sn2701".into());
    let start = night_open();
    let mut input = super::live::Input::new(live_context(), 1., start);
    // Both contracts delivered 21:01:59.5: 21:01 closes on that quote, not at 21:02.
    assert_eq!(
        feed_two_contracts(&mut input, &main, start, start + 119_500, start + 119_500),
        Some(start + 119_500)
    );
    // A dominant snapshot stamped inside the sealed minute contradicts the
    // learned cadence and requires catch-up instead of being dropped silently.
    assert!(input
        .observe(quote_for(b"sn2612", start + 119_750, 400), &main)
        .is_err());

    // The secondary skipped its final slot: fall back to the next-minute quote.
    let mut input = super::live::Input::new(live_context(), 1., start);
    assert_eq!(
        feed_two_contracts(&mut input, &main, start, start + 119_000, start + 120_000),
        Some(start + 120_000)
    );

    // Without a secondary contract the dominant's next minute still seals.
    main.secondary = None;
    let mut input = super::live::Input::new(live_context(), 1., start);
    assert_eq!(
        feed_two_contracts(&mut input, &main, start, start + 119_500, start + 119_500),
        None
    );
}

#[test]
fn redis_reset_keeps_warmed_factors_and_resumes_while_replay_is_absent() {
    let (_dir, cfg, main) = live_fixture();
    let mut engine = warmed_engine(&cfg);
    let ledger = engine.ledger.clone();
    let old_hours = engine.hours;
    let minute = 60_000;
    let start = night_open();
    let mut hours = Bars::default();
    let mut stream = super::Stream {
        input: Some(super::live::Input::new(live_context(), 1., start)),
        aligned: true,
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        last_closed: Some(start),
        ..Default::default()
    };
    stream
        .observe(super::live::Event::Reset, &mut hours, &main, true)
        .unwrap();
    assert!(stream.aligned);
    assert!(!stream.needs_restart);
    assert_eq!(stream.gap_start, Some(start + minute));
    assert!(engine.ledger == ledger);
    for offset in 3..=64 {
        stream
            .observe(
                quote(start + offset * minute, offset as u64),
                &mut hours,
                &main,
                true,
            )
            .unwrap();
    }
    stream
        .advance_hours(&mut engine, &main, true, (start + 64 * minute) * 1_000)
        .unwrap();
    assert!(stream.gap_start.is_none());
    assert_eq!(stream.gaps, vec![(start + minute, start + 3 * minute)]);
    assert!(engine.hours > old_hours);
    assert!(engine.ledger == ledger);
}

#[test]
fn market_replay_failure_does_not_replace_the_running_engine() {
    let (_dir, cfg, main) = live_fixture();
    let engine = warmed_engine(&cfg);
    let ledger = engine.ledger.clone();
    let original_hours = engine.hours;
    let start = night_open();
    let stream = super::Stream {
        aligned: true,
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        gaps: vec![(start, start + 60_000)],
        ..Default::default()
    };
    let mut history = super::history::History {
        hfq: Some(super::hfq::History {
            generation: "test".into(),
            basis_day: main.source_trading_day,
            multiple: 1.,
            rows: Vec::new(),
            cutoff: start - 60_000,
        }),
        ..Default::default()
    };
    let mut unfinished = minute(0);
    unfinished.open_time_ms = start;
    unfinished.provisional = true;
    history.minutes.insert(start, unfinished);
    let error = stream
        .repair_point()
        .rebuild(
            history,
            &stream.recent,
            &cfg,
            &main,
            &live_context(),
            ledger.clone(),
            start + 60_000,
        )
        .err()
        .unwrap();
    assert!(error
        .to_string()
        .contains("has not completed Redis gap minute"));
    assert!(stream.aligned && !stream.gaps.is_empty());
    assert!(engine.ledger == ledger);
    assert_eq!(engine.hours, original_hours);
}

#[test]
fn completed_repair_uses_missing_history_and_preserves_good_redis_and_target() {
    let (_dir, mut cfg, main) = live_fixture();
    cfg.enabled = false;
    let market = live_context();
    let archive_cutoff = night_open() + 239 * 60_000;
    let gap = night_open() + 86_400_000;
    let cutoff = gap + 60_000;
    let ledger = Ledger {
        contract: "sn2612".into(),
        flags: BTreeMap::from([("baseline_078".into(), 1)]),
        last_decision_ms: 123,
        ..Default::default()
    };
    let mut engine = Engine::new(&cfg, ledger.clone()).unwrap();
    let mut hours = Bars::default();
    let mut stream = super::Stream {
        aligned: true,
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        gaps: vec![(gap, gap)],
        last_closed: Some(cutoff),
        ..Default::default()
    };
    let mut missing = minute(0);
    missing.open_time_ms = gap;
    missing.trading_day = main.trading_day;
    let mut archived_next = minute(1);
    archived_next.open_time_ms = cutoff;
    archived_next.trading_day = main.trading_day;
    let mut trusted = archived_next.clone();
    trusted.close += 250.;
    stream.recent.push_back(trusted.clone());
    let history = super::history::History {
        hfq: Some(super::hfq::History {
            generation: "test".into(),
            basis_day: main.source_trading_day,
            multiple: 1.,
            rows: Vec::new(),
            cutoff: archive_cutoff,
        }),
        minutes: BTreeMap::from([(gap, missing), (cutoff, archived_next)]),
        contract: Some(metadata()),
        session_snapshot: market.snapshot_as_of.clone(),
        ..Default::default()
    };
    let repair = stream
        .repair_point()
        .rebuild(
            history,
            &stream.recent,
            &cfg,
            &main,
            &market,
            ledger.clone(),
            cutoff,
        )
        .unwrap();
    stream
        .apply_repair(repair, &main, &mut engine, &mut hours, cutoff, true)
        .unwrap();
    assert!(engine.ledger == ledger);
    assert!(stream.aligned && stream.gap_start.is_none() && stream.gaps.is_empty());
    let rebuilt = hours.finish(1.).unwrap().unwrap();
    assert_eq!(rebuilt.minutes, 2);
    assert_eq!(rebuilt.trade[3], trusted.close);
}

#[test]
fn catch_up_decides_the_newest_warm_up_bar_once_like_a_live_close() {
    let mut cfg: Config =
        serde_json::from_str(include_str!("../../config/cta_cn_futures_01.json")).unwrap();
    let publication = cfg.publication.as_mut().unwrap();
    publication.products = None;
    publication.retire_hourly_factor_members = false;
    cfg.rules.retain(|rule| rule.factor == "td_pr_012");
    cfg.validate().unwrap();
    let ledger = Ledger {
        contract: "sn2612".into(),
        ..Ledger::default()
    };
    // Reference: the same final bar decided live by an always-running process.
    let mut live = Engine::new(&cfg, ledger.clone()).unwrap();
    for i in 0..200 {
        live.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(live.observe(&hour(200), "sn2612", 1., true).unwrap());

    let mut warmed = Engine::new(&cfg, ledger.clone()).unwrap();
    for i in 0..201 {
        warmed.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(warmed.ready());
    assert!(warmed.ledger == ledger, "warm-up alone never decides");
    let end = warmed.last_end_ms;
    assert_eq!(warmed.catch_up(20261124).unwrap(), Some(end));
    assert!(
        warmed.ledger == live.ledger,
        "same decision as the live close"
    );
    assert_eq!(warmed.last_decision_day, Some(20261124));
    assert_eq!(warmed.targets(), live.targets());
    for state in &warmed.latest {
        let key = state.id.as_deref().unwrap_or(&state.factor);
        assert_eq!(state.flag, *warmed.ledger.flags.get(key).unwrap_or(&0));
    }
    assert_eq!(warmed.catch_up(20261124).unwrap(), None, "once only");

    // A bar that already decided live, or an older decision clock, never repeats.
    let mut restarted = Engine::new(&cfg, live.ledger.clone()).unwrap();
    for i in 0..201 {
        restarted.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert_eq!(restarted.catch_up(20261124).unwrap(), None);
    assert!(restarted.ledger == live.ledger);
    let mut decided = Engine::new(&cfg, ledger).unwrap();
    for i in 0..200 {
        decided.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(decided.observe(&hour(200), "sn2612", 1., true).unwrap());
    assert_eq!(decided.catch_up(20261124).unwrap(), None);
}

#[test]
fn quiet_dominant_minute_seals_by_the_venue_clock_instead_of_a_gap() {
    // 2026-11-24 j2701: the last 09:18 snapshot at :59.335, the next at
    // 09:19:06.085; the 5 s overdue rule declared 09:18 missing at 09:19:05.
    let (_dir, _cfg, main) = live_fixture();
    let start = night_open();
    let mut input = super::live::Input::new(live_context(), 1., start - 1000);
    input.observe(quote(start - 1000, 100), &main).unwrap();
    let mut volume = 100;
    let mut rows = Vec::new();
    for slot in 0..=237 {
        volume += 1;
        rows.extend(
            input
                .observe(quote(start + slot * 250, volume), &main)
                .unwrap(),
        );
    }
    assert!(rows.is_empty(), "21:00 is still open at :59.25");
    let now = start + 65_000;
    // The venue feed has not yet passed the minute end plus jitter: unsure.
    assert!(input.clock(now, start + 60_500, &main).unwrap().is_empty());
    // The rest of the venue has moved on: the dominant was only quiet.
    let rows = input.clock(now, start + 64_000, &main).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].open_time_ms, start);
    assert_eq!(rows[0].volume_lots, 238.);
    assert_eq!(input.overdue_minute(now), None, "no false gap");
    // Its next own snapshot continues normally into 21:01.
    assert!(input
        .observe(quote(start + 66_085, volume + 1), &main)
        .unwrap()
        .is_empty());
    // A snapshot of the sealed minute arriving afterwards is a source anomaly.
    let mut late = super::live::Input::new(live_context(), 1., start - 1000);
    late.observe(quote(start - 1000, 100), &main).unwrap();
    late.observe(quote(start + 59_000, 101), &main).unwrap();
    assert_eq!(late.clock(now, start + 64_000, &main).unwrap().len(), 1);
    assert!(late.observe(quote(start + 59_500, 102), &main).is_err());
}

#[test]
fn venue_clock_never_seals_a_minute_the_dominant_has_not_started() {
    let (_dir, _cfg, main) = live_fixture();
    let start = night_open();
    let mut input = super::live::Input::new(live_context(), 1., start - 1000);
    input.observe(quote(start - 1000, 100), &main).unwrap();
    input.observe(quote(start + 30_000, 101), &main).unwrap();
    // Venue is three minutes ahead: only 21:00 (which has snapshots) closes;
    // the wholly silent 21:01 and 21:02 remain for the gap/repair path.
    let rows = input
        .clock(start + 185_000, start + 184_000, &main)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].open_time_ms, start);
    assert_eq!(input.overdue_minute(start + 185_000), Some(start + 60_000));
}

#[test]
fn quiet_final_second_before_a_break_seals_by_the_venue_clock() {
    // 2026-11-24 PF701: last 11:29 snapshot at :58.500 before the 11:30 break.
    let context = session_context(&[
        (9 * 3600, 10 * 3600 + 900),
        (10 * 3600 + 1800, 11 * 3600 + 1800),
    ]);
    let main = Dominant {
        contract: "sn2612".into(),
        trading_day: 20261124,
        source_trading_day: 20261123,
        scheduled_next: "sn2612".into(),
        secondary: None,
        secondary_next: None,
    };
    let start = shanghai_ms("2026-11-24T11:28:00");
    let mut input = super::live::Input::new(context, 1., start);
    let mut volume = 100;
    // 250 ms snapshots through 11:29:58.500 only.
    for slot in 1..=474 {
        volume += 1;
        let super::live::Event::Quote(mut q) = quote(start + slot * 250, volume) else {
            unreachable!()
        };
        q.trading_day = 20261124;
        q.action_day = 20261124;
        input.observe(super::live::Event::Quote(q), &main).unwrap();
    }
    let end = shanghai_ms("2026-11-24T11:30:00");
    // Before the grace, or with the whole venue quiet too, nothing is proven.
    assert!(input
        .clock(end + 1_000, end - 250, &main)
        .unwrap()
        .is_empty());
    assert!(input
        .clock(end + 2_500, end - 1_500, &main)
        .unwrap()
        .is_empty());
    let rows = input.clock(end + 2_500, end - 250, &main).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].open_time_ms, end - 60_000);
    assert_eq!(input.overdue_minute(end + 6_000), None);
}

#[test]
fn intraday_repair_replays_minutes_closed_while_it_ran_and_rearms_catch_up() {
    let (_dir, mut cfg, main) = live_fixture();
    cfg.enabled = false;
    let market = live_context();
    let archive_cutoff = night_open() + 239 * 60_000;
    let gap = night_open() + 86_400_000;
    let cutoff = gap + 60_000;
    let ledger = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 123,
        ..Default::default()
    };
    let mut engine = Engine::new(&cfg, ledger.clone()).unwrap();
    let mut hours = Bars::default();
    let mut stream = super::Stream {
        aligned: true,
        extras: Some(super::extras::Extras::new(&cfg).unwrap()),
        gaps: vec![(gap, gap)],
        last_closed: Some(cutoff),
        ..Default::default()
    };
    let row = |offset: i64, i: i64| {
        let mut row = minute(i);
        row.open_time_ms = gap + offset * 60_000;
        row.trading_day = main.trading_day;
        row
    };
    stream.recent.push_back(row(1, 1));
    // The repair job snapshots the stream here.
    let point = stream.repair_point();
    let history = super::history::History {
        hfq: Some(super::hfq::History {
            generation: "test".into(),
            basis_day: main.source_trading_day,
            multiple: 1.,
            rows: Vec::new(),
            cutoff: archive_cutoff,
        }),
        minutes: BTreeMap::from([(gap, row(0, 0)), (cutoff, row(1, 1))]),
        contract: Some(metadata()),
        session_snapshot: market.snapshot_as_of.clone(),
        ..Default::default()
    };
    let repair = point
        .rebuild(
            history,
            &stream.recent,
            &cfg,
            &main,
            &market,
            ledger.clone(),
            cutoff,
        )
        .unwrap();
    // Meanwhile the live feed closed one more minute.
    stream.input = Some(super::live::Input::new(
        market.clone(),
        1.,
        gap + 3 * 60_000,
    ));
    stream.recent.push_back(row(2, 2));
    stream.last_closed = Some(gap + 2 * 60_000);
    assert!(
        stream.same_gaps(&point),
        "a newer closed minute does not void the repair"
    );
    stream
        .apply_repair(repair, &main, &mut engine, &mut hours, cutoff, true)
        .unwrap();
    assert!(engine.ledger == ledger);
    assert!(stream.gaps.is_empty() && stream.gap_start.is_none());
    assert_eq!(stream.last_closed, Some(gap + 2 * 60_000));
    assert!(stream.catch_up_due);
    let rebuilt = hours.finish(1.).unwrap().unwrap();
    assert_eq!(
        rebuilt.minutes, 3,
        "gap minute, rebuilt minute and replayed live minute"
    );
    // A new gap opened during the job voids it.
    stream.gaps.push((gap + 10 * 60_000, gap + 10 * 60_000));
    assert!(!stream.same_gaps(&point));
}

#[test]
fn panel_paths_put_primary_at_root_and_products_under_lowercase_paths() {
    let primary = config();
    let mut product = config();
    product.symbol = "IM".into();
    product.attach_to(&primary);
    assert_eq!(primary.panel_path(), "");
    assert_eq!(product.panel_path(), "products/im/");
}

#[tokio::test]
async fn product_pages_and_states_resolve_by_name_including_products_added_later() {
    use std::sync::{Arc, RwLock};
    let report = |symbol: &str| Arc::new(RwLock::new(serde_json::json!({ "symbol": symbol })));
    let reports: super::Reports = Arc::default();
    reports.write().unwrap().insert("SN".into(), report("SN"));
    reports.write().unwrap().insert("AG".into(), report("AG"));
    let app = super::report_routes(reports.clone(), "SN".into());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let status = |path: &'static str| {
        let url = url.clone();
        async move { reqwest::get(format!("{url}{path}")).await.unwrap().status() }
    };
    for path in [
        "/products/ag",
        "/products/ag/",
        "/products/ag/state",
        "/products/ag/targets",
    ] {
        assert_eq!(status(path).await, 200, "{path}");
    }
    for path in ["/products/zz/", "/products/sc/state", "/products/sn/"] {
        assert_eq!(status(path).await, 404, "{path}");
    }
    reports.write().unwrap().insert("SC".into(), report("SC"));
    assert_eq!(status("/products/sc/").await, 200);
    let group: serde_json::Value = reqwest::get(format!("{url}/state"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(group["symbol"], "SN");
    assert_eq!(group["products"]["SC"]["symbol"], "SC");
    assert!(group["products"].get("SN").is_none());
}

fn frequency_spec(cfg: &Config, rules: usize) -> super::api::FrequencySpec {
    let mut spec = super::api::product_spec(cfg, true).frequencies["1h"]
        .clone()
        .unwrap();
    spec.rules.truncate(rules);
    spec
}

#[test]
fn whole_configuration_overwrites_and_omitted_frequencies_lose_their_signal() {
    use super::api::{build, FrequencySpec};
    let cfg = config();
    let five = frequency_spec(&cfg, 2);
    let partial = build(
        &cfg,
        &BTreeMap::from([("5min".to_owned(), Some(five.clone()))]),
        false,
    )
    .unwrap();
    // A partial write keeps what it does not mention.
    assert!(partial.enabled && partial.rules.len() == cfg.rules.len());
    assert_eq!(partial.frequencies["5min"].rules.len(), 2);
    let whole = build(
        &partial,
        &BTreeMap::from([("15min".to_owned(), Some(five.clone()))]),
        true,
    )
    .unwrap();
    assert!(!whole.enabled && whole.rules.is_empty());
    assert_eq!(whole.frequencies.keys().collect::<Vec<_>>(), ["15min"]);
    assert!(!whole
        .for_interval(crate::cta_factor_calc::config::Interval::FiveMinutes)
        .trading());
    // `null` removes a frequency in a partial write too.
    let removed = build(
        &partial,
        &BTreeMap::from([("5min".to_owned(), None)]),
        false,
    )
    .unwrap();
    assert!(removed.frequencies.is_empty() && removed.enabled);
    // Every mistake is reported at once and nothing is built.
    let mut bad = five.clone();
    bad.rules[0].sign = 2;
    let mut bad_nq: FrequencySpec = five.clone();
    bad_nq.rules[0].nq = "0.2/abc".into();
    let errors = build(
        &cfg,
        &BTreeMap::from([
            ("5min".to_owned(), Some(bad)),
            ("15min".to_owned(), Some(bad_nq)),
            ("2h".to_owned(), Some(five)),
        ]),
        true,
    )
    .err()
    .unwrap();
    let frequencies: Vec<_> = errors
        .iter()
        .filter_map(|v| v.frequency.as_deref())
        .collect();
    assert_eq!(frequencies, ["2h", "5min", "15min"]);
    let errors = build(
        &cfg,
        &BTreeMap::from([
            ("5min".to_owned(), {
                let mut spec = frequency_spec(&cfg, 2);
                spec.rules[0].sign = 2;
                Some(spec)
            }),
            ("15min".to_owned(), {
                let mut spec = frequency_spec(&cfg, 2);
                spec.rules[0].nq = "0.2/abc".into();
                Some(spec)
            }),
        ]),
        true,
    )
    .err()
    .unwrap();
    let frequencies: Vec<_> = errors
        .iter()
        .filter_map(|v| v.frequency.as_deref())
        .collect();
    assert_eq!(frequencies, ["5min", "15min"]);
}

#[test]
fn a_frequency_without_signal_is_flattened_to_an_explicit_zero_and_archived() {
    let (_dir, cfg, _) = live_fixture();
    let mut engine = warmed_engine(&cfg);
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    assert_eq!(engine.targets()["targets"][0]["target_lots"], 1);
    // Trading: nothing changes.
    assert!(super::settle(&cfg, &mut engine, &mut extras)
        .unwrap()
        .is_empty());
    engine.set_active(false);
    assert_eq!(
        super::settle(&cfg, &mut engine, &mut extras).unwrap(),
        ["1h"]
    );
    let position = engine.publication_positions().unwrap();
    assert_eq!(
        position["cn-futures-01-1h"].targets,
        BTreeMap::from([("SHFE:sn2612".to_owned(), 0)])
    );
    let saved: Ledger = serde_json::from_slice(
        &std::fs::read(cfg.state_directory().join("positions.json")).unwrap(),
    )
    .unwrap();
    assert!(saved == engine.ledger);
    let archived: Vec<_> = std::fs::read_dir(cfg.state_directory().join("archive"))
        .unwrap()
        .collect();
    assert_eq!(archived.len(), 1);
    // Idempotent, and re-enabling starts flat instead of reviving the old position.
    assert!(super::settle(&cfg, &mut engine, &mut extras)
        .unwrap()
        .is_empty());
    engine.set_active(true);
    assert_eq!(engine.targets()["targets"][0]["target_lots"], 0);
}

#[test]
fn recompute_redecides_the_last_bar_as_if_the_new_factors_had_been_live() {
    use crate::cta_perp::config::PositionAlgorithm;
    let mut cfg = config();
    cfg.position_algorithm = PositionAlgorithm::V2;
    cfg.validate().unwrap();
    let start = Ledger {
        contract: "sn2612".into(),
        position_algorithm: PositionAlgorithm::V2,
        target_direction: Some(0),
        ..Ledger::default()
    };
    let mut engine = Engine::new(&cfg, start.clone()).unwrap();
    assert_eq!(
        engine.recompute(20261117).unwrap(),
        super::engine::Recompute::Warming
    );
    for i in 0..1000 {
        engine.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    let before_live = engine.ledger.clone();
    assert!(engine.observe(&hour(1000), "sn2612", 1., true).unwrap());
    let decided = engine.ledger.clone();
    // Repeating it is a no-op: it starts from the position before that bar.
    for _ in 0..3 {
        assert_eq!(
            engine.recompute(20261117).unwrap(),
            super::engine::Recompute::Recomputed
        );
        assert!(engine.ledger == decided);
    }
    // New factors: identical to an engine that had them live at that bar.
    let mut flipped = cfg.clone();
    for rule in &mut flipped.rules {
        rule.sign = -rule.sign;
    }
    let mut next = engine.reconfigure(&flipped).unwrap();
    assert!(next.ledger == decided, "configuration alone moves nothing");
    next.recompute(20261117).unwrap();
    let mut reference = Engine::new(&flipped, before_live).unwrap();
    for i in 0..1000 {
        reference.observe(&hour(i), "sn2612", 1., false).unwrap();
    }
    assert!(reference.observe(&hour(1000), "sn2612", 1., true).unwrap());
    assert!(next.ledger.flags == reference.ledger.flags);
    assert_eq!(
        next.ledger.target_direction,
        reference.ledger.target_direction
    );
    assert_eq!(next.ledger.last_decision_ms, hour(1000).end_ms);
    // Persisted with its pre-decision snapshot; older files without it load.
    let json = serde_json::to_string(&next.ledger).unwrap();
    assert!(serde_json::from_str::<Ledger>(&json).unwrap() == next.ledger);
    let mut legacy = next.ledger.clone();
    legacy.previous = None;
    let legacy_json = serde_json::to_string(&legacy).unwrap();
    assert!(!legacy_json.contains("previous"));
    serde_json::from_str::<Ledger>(&legacy_json).unwrap();
    // The bar's contract can lag after a restart: a recompute keeps the held one.
    next.ledger.contract = "sn2701".into();
    next.recompute(20261117).unwrap();
    assert_eq!(next.ledger.contract, "sn2701");
    assert!(!next.ledger.retired_contracts.contains(&"sn2701".to_owned()));
    next.set_active(false);
    assert_eq!(
        next.recompute(20261117).unwrap(),
        super::engine::Recompute::Disabled
    );
}

#[tokio::test]
async fn writes_validate_everything_first_and_send_the_roster_to_the_primary_first() {
    use super::api::{Command, Group, Handle};
    use sha2::Digest;
    use std::sync::{Arc, Mutex, RwLock};
    let configs = super::configs(std::path::Path::new("config/cta_cn_futures_01.json")).unwrap();
    let primary = configs[0].1.symbol.clone();
    let received = Arc::new(Mutex::new(Vec::new()));
    let disk_full = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut handles = BTreeMap::new();
    for (_, cfg) in configs {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Command>(8);
        let stored = Arc::new(RwLock::new(cfg.clone()));
        let (mirror, log, full) = (stored.clone(), received.clone(), disk_full.clone());
        tokio::spawn(async move {
            while let Some(command) = rx.recv().await {
                if let Command::Apply(order) = command {
                    if full.load(std::sync::atomic::Ordering::SeqCst) {
                        let _ = order.reply.send(serde_json::json!({"error":"disk full"}));
                        continue;
                    }
                    let mut next = order.config;
                    next.set_active(order.active);
                    log.lock().unwrap().push((
                        next.symbol.clone(),
                        order.active,
                        order.recompute,
                        next.publication.as_ref().and_then(|p| p.products.clone()),
                    ));
                    *mirror.write().unwrap() = next;
                    let _ = order.reply.send(serde_json::json!({"ok":true}));
                }
            }
        });
        handles.insert(cfg.symbol.clone(), Handle { tx, stored });
    }
    let roster: Vec<_> = handles
        .iter()
        .filter(|(_, h)| h.stored.read().unwrap().active())
        .map(|(s, _)| s.clone())
        .collect();
    assert_eq!(roster, ["RB", "SA"]);
    let app = super::api::router(Group {
        access_digest: sha2::Sha256::digest(b"secret").into(),
        primary: primary.clone(),
        products: Arc::new(RwLock::new(handles)),
        reports: Default::default(),
        writes: Arc::default(),
        binder: None,
        spawner: None,
        config_directory: std::path::PathBuf::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::new();
    let post = |path: &str, body: serde_json::Value| {
        http.post(format!("{url}{path}"))
            .bearer_auth("secret")
            .json(&body)
    };
    let read: serde_json::Value = reqwest::get(format!("{url}/config"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(read["products"]["RB"]["enabled"], true);
    assert_eq!(read["products"][&primary]["enabled"], false);
    // Unauthenticated writes are refused.
    let status = http
        .post(format!("{url}/products/switch"))
        .json(&serde_json::json!({"products":{"RB":false}}))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, 401);
    // Invalid content anywhere rejects the whole request before any product moves.
    let mut products = read["products"].clone();
    products["ZZ"] = products["RB"].clone();
    products["RB"]["frequencies"]["1h"]["rules"][0]["sign"] = serde_json::json!(3);
    let response = post("/config", serde_json::json!({ "products": products }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    let body: serde_json::Value = response.json().await.unwrap();
    let rejected: Vec<_> = body["violations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["product"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(rejected, ["ZZ", "RB"]);
    assert!(received.lock().unwrap().is_empty());
    // Switching RB off rewrites the primary's roster first, then RB.
    let response = post(
        "/products/switch",
        serde_json::json!({"products":{"RB":false}}),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    let log = std::mem::take(&mut *received.lock().unwrap());
    assert_eq!(log.len(), 2);
    assert_eq!(log[0].0, primary);
    assert_eq!(
        log[0].3,
        Some(std::collections::BTreeSet::from(["SA".to_owned()]))
    );
    assert_eq!(
        (log[1].0.as_str(), log[1].1, log[1].2),
        ("RB", false, false)
    );
    // A whole configuration overwrites the roster: omitted products are off.
    let only_sa = serde_json::json!({"products":{"SA": read["products"]["SA"].clone()}});
    let response = post("/config", only_sa).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let log = std::mem::take(&mut *received.lock().unwrap());
    assert_eq!(log.len(), 1, "roster unchanged, only SA recomputes");
    assert_eq!((log[0].0.as_str(), log[0].1, log[0].2), ("SA", true, true));
    // A roster the primary cannot save moves no other product.
    disk_full.store(true, std::sync::atomic::Ordering::SeqCst);
    let body: serde_json::Value = post(
        "/products/switch",
        serde_json::json!({"products":{"RB":true}}),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(body["products"][&primary]["error"], "disk full");
    assert!(body["products"]["RB"]["error"]
        .as_str()
        .unwrap()
        .starts_with("not applied"));
    assert!(received.lock().unwrap().is_empty());
}

#[derive(Default)]
struct ManagerMock {
    logins: usize,
    expire_session: bool,
    revision: i64,
    groups: BTreeMap<String, std::collections::BTreeSet<String>>,
    catalog: std::collections::BTreeSet<String>,
    created: Vec<String>,
    extensions: Vec<serde_json::Value>,
    minted: Vec<String>,
}
type SharedMock = std::sync::Arc<std::sync::Mutex<ManagerMock>>;
async fn manager_mock(mock: SharedMock) -> String {
    use axum::{
        extract::State,
        http::{header, HeaderMap, StatusCode},
        routing::{get, post},
        Json, Router,
    };
    use serde_json::{json, Value};
    fn session(headers: &HeaderMap, mock: &SharedMock) -> Result<(), StatusCode> {
        let mut state = mock.lock().unwrap();
        let ok = headers.get(header::COOKIE).and_then(|v| v.to_str().ok())
            == Some("cn_cta_session=s3cret");
        if !ok || std::mem::take(&mut state.expire_session) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(())
    }
    let app = Router::new()
        .route(
            "/api/auth/login",
            post(|State(m): State<SharedMock>, Json(body): Json<Value>| async move {
                assert_eq!(body, json!({"username":"robot","password":"pw"}));
                m.lock().unwrap().logins += 1;
                (
                    [(header::SET_COOKIE, "cn_cta_session=s3cret; Path=/; Max-Age=604800; HttpOnly; SameSite=Strict")],
                    Json(json!({})),
                )
            }),
        )
        .route(
            "/api/native/sources/native-account/netting",
            get(|State(m): State<SharedMock>, headers: HeaderMap| async move {
                session(&headers, &m)?;
                let state = m.lock().unwrap();
                let groups: BTreeMap<_, _> = state
                    .groups
                    .iter()
                    .map(|(g, members)| (g.clone(), json!({"members":members,"decision_us":0})))
                    .collect();
                Ok::<_, StatusCode>(Json(
                    json!({"portfolio":{"revision":state.revision,"strategy_groups":groups}}),
                ))
            }),
        )
        .route(
            "/api/catalog/position-strategies",
            get(|State(m): State<SharedMock>, headers: HeaderMap| async move {
                session(&headers, &m)?;
                let names: Vec<_> = m
                    .lock()
                    .unwrap()
                    .catalog
                    .iter()
                    .map(|n| json!({"strategy_name":n,"targets":{}}))
                    .collect();
                Ok::<_, StatusCode>(Json(json!(names)))
            })
            .post(
                |State(m): State<SharedMock>, headers: HeaderMap, Json(body): Json<Value>| async move {
                    session(&headers, &m)?;
                    let name = body["strategy_name"].as_str().unwrap().to_owned();
                    let mut state = m.lock().unwrap();
                    state.catalog.insert(name.clone());
                    state.created.push(name);
                    Ok::<_, StatusCode>(Json(json!({})))
                },
            ),
        )
        .route(
            "/api/native/sources/native-account/netting/extend-scope",
            post(
                |State(m): State<SharedMock>, headers: HeaderMap, Json(body): Json<Value>| async move {
                    session(&headers, &m)?;
                    let mut state = m.lock().unwrap();
                    assert_eq!(body["expected_revision"], state.revision);
                    assert_eq!(body["contracts"], json!({}));
                    for name in body["members"].as_array().unwrap() {
                        assert!(state.catalog.contains(name.as_str().unwrap()));
                    }
                    let group = body["strategy_group"].as_str().unwrap().to_owned();
                    state.groups.entry(group).or_default().extend(
                        body["members"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|n| n.as_str().unwrap().to_owned()),
                    );
                    state.revision += 1;
                    state.extensions.push(body);
                    Ok::<_, StatusCode>(Json(json!({"revision":state.revision})))
                },
            ),
        )
        .route(
            "/api/native/sources/native-account/netting/publish-token",
            post(
                |State(m): State<SharedMock>, headers: HeaderMap, Json(body): Json<Value>| async move {
                    session(&headers, &m)?;
                    let group = body["strategy_group"].as_str().unwrap().to_owned();
                    let mut state = m.lock().unwrap();
                    assert!(state.groups.contains_key(&group), "mint needs the group");
                    state.minted.push(group.clone());
                    Ok::<_, StatusCode>(Json(json!({"publish_token":format!("token-{group}")})))
                },
            ),
        )
        .with_state(mock);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

#[tokio::test]
async fn binding_adds_only_what_trades_and_mints_tokens_only_where_none_exist() {
    use super::binding::{wanted, Binder};
    use std::os::unix::fs::PermissionsExt;
    let mock = SharedMock::default();
    let url = manager_mock(mock.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let login = dir.path().join("login.env");
    std::fs::write(
        &login,
        "export CN_FUTURES_ADMIN_USERNAME=robot\nCN_FUTURES_ADMIN_PASSWORD='pw'\n",
    )
    .unwrap();
    std::fs::set_permissions(&login, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut configs: Vec<Config> =
        super::configs(std::path::Path::new("config/cta_cn_futures_01.json"))
            .unwrap()
            .into_iter()
            .map(|(_, cfg)| cfg)
            .collect();
    let mut root = configs[0].clone();
    root.data_directory = dir.path().into();
    let publication = root.publication.as_mut().unwrap();
    publication.manager_url = url;
    publication.source_id = "native-account".into();
    publication.manager_login = Some(login.clone());
    publication.token_env = "CN_CTA_TEST_BIND_TOKEN".into();
    for cfg in configs.iter_mut().skip(1) {
        cfg.attach_to(&root);
    }
    configs[0] = root.clone();
    let stored: BTreeMap<_, _> = configs
        .iter()
        .map(|c| (c.symbol.clone(), c.clone()))
        .collect();
    // RB already bound with a token on disk; SA trades but Manager has no group.
    let tokens = root.token_directory();
    std::fs::create_dir_all(&tokens).unwrap();
    std::fs::write(tokens.join("CN_CTA_TEST_BIND_TOKEN_RB"), "existing").unwrap();
    {
        let mut state = mock.lock().unwrap();
        state.revision = 7;
        state.groups.insert(
            "cn-futures-01-rb".into(),
            ["cn-futures-01-rb-summary".to_owned()].into(),
        );
        state.catalog.insert("cn-futures-01-rb-summary".into());
    }
    // Per-frequency products still bind one member per trading frequency.
    let mut per_frequency = stored.clone();
    per_frequency.get_mut("SA").unwrap().aggregate.algorithm =
        super::config::AggregateAlgorithm::PerFrequency;
    let sa = wanted(&per_frequency)
        .into_iter()
        .find(|w| w.symbol == "SA")
        .unwrap();
    assert_eq!(
        sa.members.into_iter().collect::<Vec<_>>(),
        ["cn-futures-01-sa-1h"]
    );
    let wants = wanted(&stored);
    let trading: Vec<_> = wants
        .iter()
        .filter(|w| !w.members.is_empty())
        .map(|w| w.symbol.as_str())
        .collect();
    assert_eq!(trading, ["RB", "SA"], "only the roster trades");
    let mut binder = Binder::new(&root).unwrap().unwrap();
    let outcome = binder.sync(&wants).await;
    assert_eq!(outcome.status["state"], "ok", "{}", outcome.status);
    assert_eq!(outcome.rebound.into_iter().collect::<Vec<_>>(), ["SA"]);
    assert_eq!(
        outcome.status["added"]["cn-futures-01-sa"],
        serde_json::json!(["cn-futures-01-sa-summary"])
    );
    assert_eq!(outcome.status["retired"], serde_json::json!({}));
    {
        let state = mock.lock().unwrap();
        assert_eq!(state.created, ["cn-futures-01-sa-summary"]);
        assert_eq!(state.extensions.len(), 1);
        let extension = &state.extensions[0];
        assert_eq!(extension["strategy_group"], "cn-futures-01-sa");
        assert_eq!(
            extension["members"],
            serde_json::json!(["cn-futures-01-sa-summary"])
        );
        assert_eq!(extension["event_id"], "auto-bind-cn-futures-01-sa-r7");
        assert_eq!(state.minted, ["cn-futures-01-sa"], "RB keeps its token");
        assert_eq!(state.logins, 1);
    }
    let minted = tokens.join("CN_CTA_TEST_BIND_TOKEN_SA");
    assert_eq!(
        std::fs::read_to_string(&minted).unwrap(),
        "token-cn-futures-01-sa"
    );
    assert_eq!(
        std::fs::metadata(&minted).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // In line already: nothing more is written, and an expired session signs in again.
    mock.lock().unwrap().expire_session = true;
    let outcome = binder.sync(&wants).await;
    assert_eq!(outcome.status["state"], "ok", "{}", outcome.status);
    assert!(outcome.rebound.is_empty());
    {
        let state = mock.lock().unwrap();
        assert_eq!(
            (state.extensions.len(), state.minted.len(), state.logins),
            (1, 1, 2)
        );
    }
    // Groups outside this instance are never touched.
    let mut foreign = wants.iter().find(|w| w.symbol == "SA").unwrap().clone();
    foreign.group = "cn-futures-02-sa".into();
    foreign.members = ["cn-futures-02-sa-1h".to_owned()].into();
    let outcome = binder.sync(&[foreign]).await;
    assert_eq!(outcome.status["state"], "error");
    assert_eq!(mock.lock().unwrap().extensions.len(), 1);
}

#[test]
fn a_new_product_derives_from_the_primary_and_starts_off_the_roster() {
    let configs = super::configs(std::path::Path::new("config/cta_cn_futures_01.json")).unwrap();
    let primary = &configs[0].1;
    let sc = primary.new_product("SC").unwrap();
    assert_eq!((sc.exchange.as_str(), sc.symbol.as_str()), ("INE", "SC"));
    assert!(sc.is_additional_product() && !sc.active() && !sc.enabled && sc.rules.is_empty());
    assert_eq!(sc.strategy_group().unwrap(), "cn-futures-01-sc");
    assert_eq!(
        sc.state_directory(),
        primary.data_directory.join("products").join("SC")
    );
    assert_eq!(
        sc.publication_settings().unwrap().token_env,
        format!("{}_SC", primary.publication.as_ref().unwrap().token_env)
    );
    assert_eq!(primary.product_file_name("SC"), "cta_cn_futures_01_sc.json");
    assert!(primary.new_product("ZZ").is_err());
    assert!(
        configs[1].1.new_product("SC").is_err(),
        "only from the primary"
    );
}

#[tokio::test]
async fn a_new_product_is_validated_written_listed_and_started_without_a_restart() {
    use super::api::{Command, Group, Handle, Spawn};
    use serde_json::json;
    use sha2::Digest;
    use std::sync::{Arc, Mutex, RwLock};
    // Dominant service: serves SC only.
    let dominant = axum::Router::new().route(
        "/dominant",
        axum::routing::get(|| async {
            axum::Json(json!({"latest_trading_day":"2026-12-02","products":[
                {"exchange":"xsie","product":"SC","trading_day":"2026-12-02",
                 "dominant":"sc2701","scheduled_next":"sc2701"}]}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dominant_url = format!("http://{}/dominant", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, dominant).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let mut configs: Vec<Config> =
        super::configs(std::path::Path::new("config/cta_cn_futures_01.json"))
            .unwrap()
            .into_iter()
            .map(|(_, cfg)| cfg)
            .collect();
    configs[0].dominant_url = dominant_url;
    configs[0].data_directory = dir.path().join("data");
    let primary = configs[0].symbol.clone();
    // Fake workers record what they are told and update their mirror.
    let received = Arc::new(Mutex::new(Vec::new()));
    let products: Arc<RwLock<BTreeMap<String, Handle>>> = Arc::default();
    let start = {
        let (received, products) = (received.clone(), products.clone());
        move |cfg: Config| {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Command>(8);
            let stored = Arc::new(RwLock::new(cfg.clone()));
            let (mirror, log) = (stored.clone(), received.clone());
            tokio::spawn(async move {
                while let Some(command) = rx.recv().await {
                    if let Command::Apply(order) = command {
                        let mut next = order.config;
                        next.set_active(order.active);
                        log.lock().unwrap().push(next.clone());
                        *mirror.write().unwrap() = next;
                        let _ = order.reply.send(json!({"ok":true}));
                    }
                }
            });
            products
                .write()
                .unwrap()
                .insert(cfg.symbol.clone(), Handle { tx, stored });
        }
    };
    for cfg in configs {
        start(cfg);
    }
    // The process side: start what the API asks for.
    let (spawner, mut spawns) = tokio::sync::mpsc::channel::<Spawn>(4);
    let started = Arc::new(Mutex::new(Vec::new()));
    {
        let started = started.clone();
        tokio::spawn(async move {
            while let Some(order) = spawns.recv().await {
                started
                    .lock()
                    .unwrap()
                    .push((order.path.clone(), order.config.active()));
                start(order.config);
                let _ = order.reply.send(Ok(()));
            }
        });
    }
    let app = super::api::router(Group {
        access_digest: sha2::Sha256::digest(b"secret").into(),
        primary: primary.clone(),
        products: products.clone(),
        reports: Default::default(),
        writes: Arc::default(),
        binder: None,
        spawner: Some(spawner),
        config_directory: dir.path().into(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::new();
    let post = |path: &str, body: serde_json::Value| {
        http.post(format!("{url}{path}"))
            .bearer_auth("secret")
            .json(&body)
            .send()
    };
    let hour =
        json!({"1h":{"enabled":true,"rules":[{"factor":"baseline_075","sign":1,"NQ":"关"}]}});
    // Unknown product codes and products the dominant service lacks are refused.
    for symbol in ["ZZ", "AU"] {
        let response = post(
            &format!("/products/{symbol}/factors"),
            json!({"frequencies":hour}),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), 400, "{symbol}");
    }
    assert!(received.lock().unwrap().is_empty() && started.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    // SC: written, listed by the primary, started off the roster.
    let body: serde_json::Value = post("/products/sc/factors", json!({"frequencies":hour}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["products"]["SC"]["created"], true, "{body}");
    assert_eq!(body["products"]["SC"]["enabled"], false);
    let file = dir.path().join("cta_cn_futures_01_sc.json");
    let saved = Config::load(&file).unwrap();
    assert_eq!((saved.exchange.as_str(), saved.rules.len()), ("INE", 1));
    {
        let log = std::mem::take(&mut *received.lock().unwrap());
        assert_eq!(log.len(), 1);
        assert_eq!(log[0].symbol, primary);
        assert!(log[0]
            .additional_products
            .contains(&std::path::PathBuf::from("cta_cn_futures_01_sc.json")));
        assert_eq!(*started.lock().unwrap(), [(file.clone(), false)]);
    }
    let index: serde_json::Value = reqwest::get(format!("{url}/products"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sc = index["products"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["symbol"] == "SC")
        .unwrap()
        .clone();
    assert_eq!(sc["enabled"], false);
    assert_eq!(sc["path"], "products/sc/");
    // Switching it on puts it on the roster like any product.
    post("/products/switch", json!({"products":{"SC":true}}))
        .await
        .unwrap();
    let log = std::mem::take(&mut *received.lock().unwrap());
    assert_eq!(log[0].symbol, primary);
    assert!(log[0]
        .publication
        .as_ref()
        .unwrap()
        .products
        .as_ref()
        .unwrap()
        .contains("SC"));
    assert!(log.iter().any(|cfg| cfg.symbol == "SC" && cfg.active()));
    // A second create is an ordinary factor update now.
    post("/products/SC/factors", json!({"frequencies":hour}))
        .await
        .unwrap();
    assert_eq!(started.lock().unwrap().len(), 1);
    // Lots alone, without a token: every other setting is kept; an invalid
    // entry refuses all; another site cannot write.
    received.lock().unwrap().clear();
    let cross = http
        .post(format!("{url}/products/lots"))
        .header("sec-fetch-site", "cross-site")
        .json(&json!({"products":{"SC":3}}))
        .send()
        .await
        .unwrap();
    assert_eq!(cross.status(), 403);
    let post =
        |path: &str, body: serde_json::Value| http.post(format!("{url}{path}")).json(&body).send();
    let before = products.read().unwrap()["SC"]
        .stored
        .read()
        .unwrap()
        .clone();
    for refused in [json!({"SC":3,"ZZ":1}), json!({"SC":0}), json!({})] {
        let response = post("/products/lots", json!({"products":refused}))
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{refused}");
    }
    assert!(received.lock().unwrap().is_empty());
    let body: serde_json::Value = post("/products/lots", json!({"products":{"sc":3}}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["products"]["SC"]["ok"], true, "{body}");
    let log = std::mem::take(&mut *received.lock().unwrap());
    let after = log.iter().find(|cfg| cfg.symbol == "SC").unwrap();
    assert_eq!(after.product_lots(), 3);
    let mut expected = before;
    expected.aggregate.lots = Some(3);
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert!(log.iter().all(|cfg| cfg.symbol == "SC"));
}

#[test]
fn v3_forms_one_product_position_from_every_frequency_and_its_lots() {
    use super::config::{AggregateAlgorithm, FrequencyConfig};
    let (_dir, mut cfg, _) = live_fixture();
    let minute_rules: Vec<_> = cfg.rules.iter().take(2).cloned().collect();
    cfg.frequencies.insert(
        "1min".into(),
        FrequencyConfig {
            enabled: true,
            lots_per_rule: Some(2),
            position_algorithm: cfg.position_algorithm,
            entry: cfg.entry.clone(),
            exits: cfg.exits.clone(),
            combination: cfg.combination.clone(),
            rules: minute_rules.clone(),
        },
    );
    cfg.validate().unwrap();
    assert!(cfg.summarizes(), "v3 is the default");
    assert_eq!(
        cfg.product_lots(),
        2,
        "largest configured lots (AP/LC style)"
    );
    // 1h: all 12 factors long; 1min: both factors short and holding short.
    let hourly = Ledger {
        contract: "sn2612".into(),
        flags: cfg.rules.iter().map(|r| (r.key().to_owned(), 1)).collect(),
        ..Ledger::default()
    };
    let minute = Ledger {
        contract: "sn2612".into(),
        flags: minute_rules
            .iter()
            .map(|r| (r.key().to_owned(), -1))
            .collect(),
        target_direction: Some(-1),
        ..Ledger::default()
    };
    super::atomic(&cfg.state_directory().join("positions_1min.json"), &minute).unwrap();
    let mut engine = Engine::new(&cfg, hourly).unwrap();
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    // Migration continues the frequencies' summed direction: long + short = flat.
    super::seed_summary(&engine, &mut extras).unwrap();
    assert!(extras.summary().started());
    assert_eq!(extras.summary().direction(), 0);
    let mean = super::summary::mean(&engine, &extras).unwrap();
    assert!((mean - 10. / 14.).abs() < 1e-12);
    assert!(super::summarize(&cfg, &engine, &mut extras, "sn2612").unwrap());
    assert_eq!(extras.summary().target_lots(), 2);
    // Unchanged factors: nothing moves, nothing is published again.
    assert!(!super::summarize(&cfg, &engine, &mut extras, "sn2612").unwrap());
    // A lagging dominant row (an off-session restart) never rolls it back:
    // the product follows the contract its frequencies decided on.
    assert!(!super::summarize(&cfg, &engine, &mut extras, "sn2611").unwrap());
    assert_eq!(extras.summary().ledger.contract, "sn2612");
    // A frequency deciding live on the next contract rolls the product.
    engine.ledger.contract = "sn2701".into();
    engine.ledger.last_decision_ms = 10;
    // One member for the product; the rolled-out contract targets zero.
    assert!(super::summarize(&cfg, &engine, &mut extras, "sn2612").unwrap());
    let published = super::publication::positions(&engine, &extras).unwrap();
    assert_eq!(
        published.keys().collect::<Vec<_>>(),
        ["cn-futures-01-summary"]
    );
    assert_eq!(
        published["cn-futures-01-summary"].targets,
        BTreeMap::from([("SHFE:sn2612".to_owned(), 0), ("SHFE:sn2701".to_owned(), 2)])
    );
    // Every factor turns short: the long closes and a short opens.
    engine.ledger.flags.values_mut().for_each(|flag| *flag = -1);
    assert!(super::summarize(&cfg, &engine, &mut extras, "sn2701").unwrap());
    assert_eq!(extras.summary().target_lots(), -2);
    let saved: Ledger = serde_json::from_slice(
        &std::fs::read(cfg.state_directory().join("positions_summary.json")).unwrap(),
    )
    .unwrap();
    assert!(saved == extras.summary().ledger);
    // Per-frequency mode publishes each frequency again.
    let mut per_frequency = cfg.clone();
    per_frequency.aggregate.algorithm = AggregateAlgorithm::PerFrequency;
    extras.summary_mut().configure(&per_frequency);
    let published = super::publication::positions(&engine, &extras).unwrap();
    assert_eq!(
        published.keys().collect::<Vec<_>>(),
        ["cn-futures-01-1h", "cn-futures-01-1min"]
    );
    extras.summary_mut().configure(&cfg);
    // Off the roster nothing trades: the product position goes to zero too.
    engine.set_active(false);
    extras.set_active(false);
    let zeroed = super::settle(&cfg, &mut engine, &mut extras).unwrap();
    assert!(zeroed.contains(&"summary"), "{zeroed:?}");
    assert_eq!(extras.summary().target_lots(), 0);
    // Off the roster the product keeps its contract, whatever the dominant says.
    super::summarize(&cfg, &engine, &mut extras, "sn2612").unwrap();
    assert_eq!(extras.summary().ledger.contract, "sn2701");
    // An explicit product lots setting overrides the frequencies'.
    let mut three = cfg.clone();
    three.aggregate.lots = Some(3);
    assert_eq!(three.product_lots(), 3);
    three.aggregate.lots = Some(0);
    assert!(three.validate().is_err());
}

#[test]
fn only_flat_unused_members_of_groups_still_in_use_are_cleaned_up() {
    use super::binding::{retirable, wanted, Netting};
    let mut configs: Vec<Config> =
        super::configs(std::path::Path::new("config/cta_cn_futures_01.json"))
            .unwrap()
            .into_iter()
            .map(|(_, cfg)| cfg)
            .collect();
    configs.retain(|cfg| matches!(cfg.symbol.as_str(), "RB" | "SA" | "SN"));
    let stored: BTreeMap<_, _> = configs
        .iter()
        .map(|c| (c.symbol.clone(), c.clone()))
        .collect();
    let wants = wanted(&stored);
    // RB: summary bound, old 1h flat; SA: summary bound, old 1h still held by Exec;
    // SN: off the roster, so nothing is in use and its group stays whole.
    let netting: Netting = serde_json::from_value(serde_json::json!({
        "portfolio": {"revision": 9, "strategy_groups": {
            "cn-futures-01-rb": {"members": ["cn-futures-01-rb-1h", "cn-futures-01-rb-summary"]},
            "cn-futures-01-sa": {"members": ["cn-futures-01-sa-1h", "cn-futures-01-sa-summary"]},
            "cn-futures-01": {"members": ["cn-futures-01-1h"]}},
            "targets": {"cn-futures-01-rb-1h": {}, "cn-futures-01-sa-1h": {}}},
        "exec_ledger": {"CZCE:SA701": {"cn-futures-01-sa-1h": 1}},
        "stopped": []
    }))
    .unwrap();
    let retire = retirable(&wants, &netting);
    assert_eq!(
        retire.into_iter().collect::<Vec<_>>(),
        [(
            "cn-futures-01-rb".to_owned(),
            ["cn-futures-01-rb-1h".to_owned()].into()
        )]
    );
}

#[test]
fn a_roster_change_saves_while_the_primary_hourly_engine_still_warms() {
    let (_dir, mut cfg, _) = live_fixture();
    let repo: Config =
        serde_json::from_str(include_str!("../../config/cta_cn_futures_01.json")).unwrap();
    cfg.publication = repo.publication;
    cfg.validate().unwrap();
    let path = cfg.data_directory.join("config.json");
    super::atomic(&path, &cfg).unwrap();
    let audit = cfg.data_directory.join("audit");
    // Fresh after a restart: no hourly history observed yet.
    let mut engine = Engine::new(&cfg, Ledger::default()).unwrap();
    assert!(!engine.ready());
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    let mut next = cfg.clone();
    next.publication.as_mut().unwrap().products = Some(["RB".to_owned()].into());
    super::api::apply(
        next,
        false,
        None,
        &path,
        &mut cfg,
        &mut engine,
        &mut extras,
        &audit,
    )
    .unwrap();
    assert!(!cfg.active() && !engine.trading());
    let saved = Config::load(&path).unwrap();
    assert_eq!(
        saved.publication.unwrap().products,
        Some(["RB".to_owned()].into())
    );
    // Changing the factors themselves still needs them ready on history.
    let mut factors = cfg.clone();
    factors.rules.remove(0);
    assert!(super::api::apply(
        factors,
        true,
        None,
        &path,
        &mut cfg,
        &mut engine,
        &mut extras,
        &audit
    )
    .is_err());
}

#[test]
fn day_rules_roundtrip_alongside_intraday_rules_and_reject_nq() {
    use super::api::{build, product_spec, FactorsRequest};
    let cases = [
        (
            "V",
            include_str!("../../config/cta_cn_futures_rules/V_day.json"),
        ),
        (
            "RB HC J JM FG AO SF SM",
            include_str!("../../config/cta_cn_futures_rules/RB_HC_J_JM_FG_AO_SF_SM_day.json"),
        ),
        (
            "A B M Y OI RM",
            include_str!("../../config/cta_cn_futures_rules/A_B_M_Y_OI_RM_day.json"),
        ),
        (
            "RU NR BR",
            include_str!("../../config/cta_cn_futures_rules/RU_NR_BR_day.json"),
        ),
    ];
    for (symbols, body) in cases {
        let mut req: FactorsRequest = serde_json::from_str(body).unwrap();
        assert!(req.dry_run);
        for s in symbols.split_whitespace() {
            let mut product = config().new_product(s).unwrap();
            let mut rule = config().rules.remove(0);
            rule.symbol = s.into();
            product.rules.push(rule);
            product.enabled = true;
            let mut next = build(&product, &req.frequencies, false).unwrap();
            assert!(!next.trades_day());
            next.set_active(true);
            assert!(next.trades_day());
            assert_eq!(next.factor_names(), product.factor_names());
            let spec = product_spec(&next, true);
            assert_eq!(spec.frequencies["day"], req.frequencies["day"]);
            assert_eq!(
                build(&product, &spec.frequencies, true).unwrap().day,
                next.day
            );
            assert!(build(&next, &BTreeMap::from([("day".into(), None)]), false)
                .unwrap()
                .day
                .is_none());
        }
        assert!(build(&config(), &req.frequencies, false).is_err());
        req.frequencies
            .get_mut("day")
            .unwrap()
            .as_mut()
            .unwrap()
            .rules[0]
            .nq = "0.50".into();
        assert!(build(
            &config()
                .new_product(symbols.split_whitespace().next().unwrap())
                .unwrap(),
            &req.frequencies,
            false
        )
        .is_err());
    }
}

/// Dumps every bar's raw / z / quantile / position of the new-library rules,
/// hourly through the engine and daily through the day replay, from the
/// research HFQ bar files, for an independent recomputation:
/// `PARITY_OUT=/tmp/parity cargo test --lib new_library_parity_dump -- --ignored`.
#[test]
#[ignore = "reads the research HFQ bar files"]
fn new_library_parity_dump() {
    let index: &[(&str, i8, &str)] = &[
        ("px_twapret_acf60", -1, "0.50/0.50"),
        ("px_mid_trend240", -1, "0.20/0.80"),
        ("px_mid_corr60", -1, "0.50/0.50"),
        ("fl_lnet_turn5", 1, "关"),
        ("bk5_slope_acf60", 1, "关"),
        ("fl_amt_signcorr240", -1, "0.50/0.50"),
        ("px_twap_acf60", -1, "0.50/0.50"),
        ("fl_ls_share_stdterm_15_240", 1, "0.50/0.50"),
        ("x_lrg_b5_pos90", 1, "0.20/0.80"),
        ("fl_cnt_amt_signcorr15", 1, "0.20/0.80"),
        ("fl_logavg_acf15", 1, "关"),
        ("px_vwapret_persist15", -1, "0.20/0.80"),
        ("fl_ls_tail240", 1, "0.50/0.50"),
        ("px_upper_mean30", -1, "关"),
    ];
    let silicon: &[(&str, i8, &str)] = &[("lv4_pskew_skew5", -1, "0.20/0.80")];
    let hourly: ParityRules = &[
        ("ccfx", "IF", index),
        ("ccfx", "IM", index),
        ("xgfe", "LC", silicon),
        ("xgfe", "SI", silicon),
    ];
    let daily: ParityRules = &[
        ("xgfe", "LC", &[("sr_cb388dfcc7", -1, "0.50/0.50")]),
        ("xgfe", "PS", &[("sr_cb388dfcc7", -1, "0.50/0.50")]),
        ("xdce", "A", &[("px_oc_signcorr15", -1, "关")]),
        ("xsge", "RU", &[("bk20_ntl_mean15", 1, "关")]),
    ];
    new_library_parity(hourly, daily);
}

type ParityRules<'a> = &'a [(&'a str, &'a str, &'a [(&'a str, i8, &'a str)])];

/// Dumps raw, z, quantile and position of every rule on the research HFQ
/// bars, for the Python reference to compare.
fn new_library_parity(hourly: ParityRules, daily: ParityRules) {
    use super::{day_rules, engine::Bar, newlib};
    use std::io::Write;
    let out = std::path::PathBuf::from(std::env::var("PARITY_OUT").expect("PARITY_OUT"));
    std::fs::create_dir_all(&out).unwrap();
    let root = std::path::Path::new("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data");
    let files = |dir: std::path::PathBuf| {
        let mut days: Vec<(u32, std::path::PathBuf)> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| {
                let path = e.ok()?.path();
                let day = path.file_stem()?.to_str()?.parse().ok()?;
                Some((day, path))
            })
            .collect();
        days.sort();
        days
    };
    let rule = |symbol: &str, factor: &str, sign: i8, nq: &str| super::config::Rule {
        symbol: symbol.into(),
        factor: factor.into(),
        id: None,
        sign,
        nq: nq.into(),
        smoothing: None,
    };
    let base = config();
    for &(venue, symbol, rules) in hourly {
        let mut cfg = base.new_product(symbol).unwrap();
        cfg.enabled = true;
        cfg.set_active(true);
        cfg.position_algorithm = crate::cta_perp::config::PositionAlgorithm::V2;
        cfg.entry.factor_long_quantile = 0.9;
        cfg.entry.factor_short_quantile = 0.1;
        cfg.exits.factor_exit_quantile_long = 0.3;
        cfg.exits.factor_exit_quantile_short = 0.7;
        cfg.rules = rules
            .iter()
            .map(|(factor, sign, nq)| rule(symbol, factor, *sign, nq))
            .collect();
        let mut engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let mut csv = std::fs::File::create(out.join(format!("1h_{symbol}.csv"))).unwrap();
        writeln!(csv, "day,ts,factor,raw,z,q,position").unwrap();
        for (day, path) in files(root.join("baseline_data_1h_hfq").join(venue).join(symbol)) {
            for (ts, bar) in day_rules::read_rows(&path).unwrap() {
                let level = |l: &newlib::Level| BookLevel {
                    price: l.price.is_finite().then_some(l.price),
                    volume_lots: l.qty.is_finite().then_some(l.qty),
                };
                let mut trade = [0.; crate::factor_pub::cn_features::FUTURES_TRADE_FIELD_COUNT];
                for (i, v) in [
                    (0, bar.open),
                    (1, bar.high),
                    (2, bar.low),
                    (3, bar.close),
                    (4, bar.volume),
                    (5, bar.amount),
                    (6, bar.avg_amount),
                    (7, bar.count),
                    (8, bar.buy_count),
                    (9, bar.sell_count),
                    (10, bar.buy_amount),
                    (11, bar.sell_amount),
                    (14, bar.large_order),
                    (15, bar.medium_order),
                    (16, bar.small_order),
                    (17, bar.large_buy),
                    (18, bar.large_sell),
                    (19, bar.medium_buy),
                    (20, bar.medium_sell),
                    (21, bar.small_buy),
                    (22, bar.small_sell),
                    (23, bar.vwap),
                    (29, bar.net_buy_large),
                    (30, bar.net_buy_medium),
                    (31, bar.net_buy_small),
                ] {
                    trade[i] = v;
                }
                let book = Book5 {
                    bids: bar.bids.iter().map(level).collect(),
                    asks: bar.asks.iter().map(level).collect(),
                };
                let hour = Bar::from_columns(ts * 1000, 60, day, trade, book, bar.mid, bar.twap);
                engine.observe(&hour, "X", 1., true).unwrap();
                for state in &engine.latest {
                    let f = |v: Option<f64>| v.map_or(String::new(), |v| format!("{v:.17e}"));
                    writeln!(
                        csv,
                        "{day},{ts},{},{},{},{},{}",
                        state.factor,
                        f(state.raw),
                        f(state.value),
                        f(state.quantile),
                        state.flag
                    )
                    .unwrap();
                }
            }
        }
    }
    for &(venue, symbol, rules) in daily {
        let bars: Vec<(u32, newlib::Input)> =
            files(root.join("baseline_data_1day_hfq").join(venue).join(symbol))
                .into_iter()
                .map(|(day, path)| (day, day_rules::read_rows(&path).unwrap().remove(0).1))
                .collect();
        let mut csv = std::fs::File::create(out.join(format!("day_{symbol}.csv"))).unwrap();
        writeln!(csv, "day,ts,factor,raw,z,q,position").unwrap();
        let rules: Vec<_> = rules
            .iter()
            .map(|(factor, sign, nq)| rule(symbol, factor, *sign, nq))
            .collect();
        day_rules::replay(&bars, &rules, |day, states| {
            let f = |v: Option<f64>| v.map_or(String::new(), |v| format!("{v:.17e}"));
            for state in states {
                writeln!(
                    csv,
                    "{day},0,{},{},{},{},{}",
                    state.factor,
                    f(state.raw),
                    f(state.z),
                    f(state.quantile),
                    state.position
                )
                .unwrap();
            }
        })
        .unwrap();
    }
}

/// cn-02 rules (2026-12-16 list):
/// `PARITY_OUT=/tmp/cn02_parity cargo test --lib cn02_parity_dump -- --ignored`.
#[test]
#[ignore = "reads the research HFQ bar files"]
fn cn02_parity_dump() {
    let oils: &[(&str, i8, &str)] = &[
        ("cn_features_factor_trades_018", 1, "关"),
        ("px_oc_signcorr15", -1, "关"),
    ];
    let silicon_day: &[(&str, i8, &str)] = &[
        ("cn_features_factor_trades_018", 1, "0.20/0.80"),
        ("fl_lnet_turn15", 1, "0.20/0.80"),
        ("sr_2a6f599dd6", -1, "0.50/0.50"),
        ("bk20_dist_lead5", 1, "0.50/0.50"),
        ("sr_cb388dfcc7", -1, "0.50/0.50"),
        ("fl_ms_pos5", -1, "0.20/0.80"),
        ("px_low_acf5", 1, "0.50/0.50"),
        ("fl_lm_updown15", 1, "0.20/0.80"),
        ("px_cloc_corr5", -1, "关"),
        ("sr_27d9b3f6f1", 1, "0.50/0.50"),
    ];
    let index_day: &[(&str, i8, &str)] = &[
        ("p_bk_spread_px_vwap_w60", -1, "关"),
        ("sr_e79941736f", 1, "关"),
        ("x_ls_sl_skew5", 1, "关"),
        ("bk5_ent_acf15", 1, "关"),
        ("bk5_slope_skew60", -1, "0.20/0.80"),
        ("sr_3bb3a5cd63", -1, "关"),
        ("sr_3688a59eea", -1, "关"),
        ("bk5_dist_corr15", -1, "关"),
        ("fl_ls_share_skew60", -1, "关"),
    ];
    let silicon_hour: &[(&str, i8, &str)] = &[
        ("lv4_pskew_skew5", -1, "关"),
        ("bk5_dist_acf60", 1, "0.50/0.50"),
    ];
    let index_hour: &[(&str, i8, &str)] = &[
        ("px_mid_corr240", -1, "0.50/0.50"),
        ("px_mid_acfslow240", -1, "关"),
        ("fl_logavg_std15", 1, "0.50/0.50"),
        ("bk20_near_turn30", 1, "0.20/0.80"),
        ("px_tr_skew15", 1, "关"),
        ("fl_lnet_signcorr15", -1, "0.20/0.80"),
        ("lv4_imb_turn90", -1, "0.50/0.50"),
        ("px_twap_acf60", -1, "0.50/0.50"),
        ("c_px_gap_bk20_qty_w240", 1, "0.50/0.50"),
        ("x_sml_b20_skew60", -1, "0.20/0.80"),
        ("fl_snet_tail60", 1, "0.50/0.50"),
    ];
    let hourly: ParityRules = &[
        ("xgfe", "LC", silicon_hour),
        ("xgfe", "PS", silicon_hour),
        ("xgfe", "SI", silicon_hour),
        ("ccfx", "IF", index_hour),
        ("ccfx", "IH", index_hour),
        ("ccfx", "IC", index_hour),
        ("ccfx", "IM", index_hour),
    ];
    let daily: ParityRules = &[
        ("xdce", "A", oils),
        ("xdce", "B", oils),
        ("xdce", "M", oils),
        ("xdce", "Y", oils),
        ("xzce", "OI", oils),
        ("xzce", "RM", oils),
        ("xgfe", "LC", silicon_day),
        ("xgfe", "PS", silicon_day),
        ("xgfe", "SI", silicon_day),
        ("ccfx", "IF", index_day),
        ("ccfx", "IH", index_day),
        ("ccfx", "IC", index_day),
        ("ccfx", "IM", index_day),
    ];
    new_library_parity(hourly, daily);
}

#[test]
fn new_library_rule_files_build_hourly_and_daily_through_the_api() {
    use super::api::{build, product_spec, FactorsRequest};
    let base = config();
    let hourly: &[(&str, &[&str], usize, usize)] = &[
        (
            include_str!("../../config/cta_cn_futures_rules/IF.json"),
            &["IF"],
            14,
            14,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/IH_IC_IM.json"),
            &["IH", "IC", "IM"],
            13,
            13,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/LC.json"),
            &["LC"],
            9,
            1,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/PS.json"),
            &["PS"],
            1,
            1,
        ),
    ];
    for &(body, symbols, rules, new_rules) in hourly {
        let request: FactorsRequest = serde_json::from_str(body).unwrap();
        for symbol in symbols {
            let product = base.new_product(symbol).unwrap();
            let next = build(&product, &request.frequencies, false).unwrap();
            assert_eq!(next.rules.len(), rules);
            assert_eq!(
                next.rules
                    .iter()
                    .filter(|r| r.new_factor().is_some())
                    .count(),
                new_rules
            );
            // Only cn_features formulas go to the plan.
            assert_eq!(next.factor_names().len(), rules - new_rules);
            Engine::new(&next, Ledger::default()).unwrap();
            let spec = product_spec(&next, true);
            assert_eq!(spec.frequencies["1h"].as_ref().unwrap().rules.len(), rules);
        }
    }
    let daily: &[(&str, &[&str], bool, usize)] = &[
        (
            include_str!("../../config/cta_cn_futures_rules/A_B_M_Y_OI_RM_day.json"),
            &["A", "B", "M", "Y", "OI", "RM"],
            true,
            1,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/RU_NR_BR_day.json"),
            &["RU", "NR", "BR"],
            true,
            1,
        ),
        (
            include_str!("../../config/cta_cn_futures_rules/LC_PS_SI_day.json"),
            &["LC", "PS", "SI"],
            false,
            1,
        ),
    ];
    for &(body, symbols, momentum, rules) in daily {
        let request: FactorsRequest = serde_json::from_str(body).unwrap();
        for symbol in symbols {
            let product = base.new_product(symbol).unwrap();
            let next = build(&product, &request.frequencies, false).unwrap();
            let day = next.day.as_ref().unwrap();
            assert_eq!(day.factor.is_some(), momentum);
            assert_eq!(day.rules.len(), rules);
            assert!(day.rules.iter().all(|r| r.symbol == *symbol));
            let spec = product_spec(&next, true);
            assert_eq!(spec.frequencies["day"], request.frequencies["day"]);
        }
    }
}

#[test]
fn new_library_rules_need_the_hourly_v2_frequency() {
    use super::api::{build, FactorsRequest};
    let request: FactorsRequest =
        serde_json::from_str(include_str!("../../config/cta_cn_futures_rules/PS.json")).unwrap();
    let product = config().new_product("SI").unwrap();
    let mut spec = request.frequencies["1h"].clone().unwrap();
    spec.position_algorithm = Some(crate::cta_perp::config::PositionAlgorithm::V1);
    assert!(build(
        &product,
        &BTreeMap::from([("1h".into(), Some(spec.clone()))]),
        false
    )
    .is_err());
    spec.position_algorithm = Some(crate::cta_perp::config::PositionAlgorithm::V2);
    assert!(build(
        &product,
        &BTreeMap::from([("5min".into(), Some(spec.clone()))]),
        false
    )
    .is_err());
    assert!(build(
        &product,
        &BTreeMap::from([("1h".into(), Some(spec))]),
        false
    )
    .is_ok());
    // factor_trades_018 is only the cn_features formula.
    let mut cfg = product.clone();
    cfg.rules = vec![super::config::Rule {
        symbol: "SI".into(),
        factor: "factor_trades_018".into(),
        id: None,
        sign: 1,
        nq: "关".into(),
        smoothing: None,
    }];
    assert!(cfg.rules[0].new_factor().is_none());
    assert_eq!(cfg.factor_names(), ["cn_features_factor_trades_018"]);
}

#[test]
fn new_library_hourly_rule_warms_up_and_holds_one_lot_positions() {
    let mut cfg = config().new_product("SI").unwrap();
    cfg.enabled = true;
    cfg.set_active(true);
    cfg.position_algorithm = crate::cta_perp::config::PositionAlgorithm::V2;
    cfg.rules = ["px_upper_mean30", "px_mid_corr60"]
        .into_iter()
        .map(|factor| super::config::Rule {
            symbol: "SI".into(),
            factor: factor.into(),
            id: None,
            sign: -1,
            nq: "0.50/0.50".into(),
            smoothing: None,
        })
        .collect();
    let mut engine = Engine::new(&cfg, Ledger::default()).unwrap();
    let mut hours = 0;
    while !engine.ready() {
        assert!(hours < 200, "never ready");
        engine.observe(&hour(hours), "si2701", 1., true).unwrap();
        hours += 1;
    }
    // z needs 60 raw values (30 + 59 bars for the mean), ranks 24 z-scores.
    assert!(hours >= 30 + 59 + 23, "{hours}");
    for i in hours..hours + 100 {
        engine.observe(&hour(i), "si2701", 1., true).unwrap();
        assert!(engine.latest.iter().all(|r| matches!(r.flag, -1..=1)));
    }
    assert_eq!(engine.factor_positions().len(), 2);
}

#[test]
fn time_series_names_are_their_strategy_groups() {
    let mut cfg = config();
    cfg.name = "cn-futures-time-series-01".into();
    assert_eq!(cfg.strategy_group().unwrap(), "cn-futures-time-series-01");
    let product = cfg.new_product("RB").unwrap();
    assert_eq!(
        product.strategy_group().unwrap(),
        "cn-futures-time-series-01-rb"
    );
    assert_eq!(
        cfg.product_file_name("RB"),
        "cn_futures_time_series_01_rb.json"
    );
    // A minute frequency keeps the instance's groups.
    let minute = cfg.for_interval(crate::cta_factor_calc::config::Interval::Minute);
    assert_eq!(minute.name, "cn-futures-time-series-01-1min");
    assert_eq!(
        minute.strategy_group().unwrap(),
        "cn-futures-time-series-01"
    );
    assert_eq!(
        product
            .for_interval(crate::cta_factor_calc::config::Interval::Minute)
            .strategy_group()
            .unwrap(),
        "cn-futures-time-series-01-rb"
    );
    for bad in [
        "cn-futures-time-series-00",
        "cn-futures-time-series-1",
        "cn-futures-cross-sectional-01",
        "cn-futures-time-series-01-5min",
    ] {
        cfg.name = bad.into();
        assert!(cfg.strategy_group().is_err(), "{bad}");
    }
    // The earlier naming still maps to its groups.
    cfg.name = "cta-cn_futures-02".into();
    assert_eq!(cfg.strategy_group().unwrap(), "cn-futures-02");
}

#[test]
fn sector_settings_default_each_products_thresholds_and_lots() {
    use crate::cta_perp::config::CombinationConfig;
    let mut primary = config();
    let oils = CombinationConfig {
        open_long: 0.3,
        open_short: -0.3,
        close_long: 0.1,
        close_short: -0.1,
    };
    primary.sectors.insert(
        "油脂".into(),
        super::sectors::Sector {
            combination: Some(oils.clone()),
            lots: Some(2),
        },
    );
    primary.validate().unwrap();
    let mut oil = primary.new_product("OI").unwrap();
    let rubber = primary.new_product("RU").unwrap();
    assert!(oil.sectors.is_empty());
    assert_eq!(oil.product_combination(), oils);
    assert_eq!(oil.product_lots(), 2);
    assert_eq!(rubber.product_combination(), CombinationConfig::default());
    // The product's own settings win over its sector's.
    oil.aggregate.lots = Some(4);
    assert_eq!(oil.product_lots(), 4);
    let mut own = oils.clone();
    own.open_long = 0.6;
    oil.aggregate.combination = own.clone();
    assert_eq!(oil.product_combination(), own);
    // Unknown sectors and invalid thresholds are rejected.
    let mut bad = primary.clone();
    bad.sectors.insert("能化".into(), Default::default());
    assert!(bad.validate().is_err());
    let mut bad = primary.clone();
    bad.sectors.get_mut("油脂").unwrap().combination = Some(CombinationConfig {
        open_long: 0.1,
        open_short: -0.1,
        close_long: 0.3,
        close_short: -0.3,
    });
    assert!(bad.validate().is_err());
    // Additional products never carry sector settings themselves.
    let mut product = primary.new_product("A").unwrap();
    product.sectors = primary.sectors.clone();
    assert!(product.validate().is_err());
}

#[test]
fn a_day_only_product_binds_its_summary_member() {
    let mut primary: Config =
        serde_json::from_str(include_str!("../../config/cta_cn_futures_01.json")).unwrap();
    primary.name = "cn-futures-time-series-01".into();
    let mut oil = primary.new_product("OI").unwrap();
    oil.set_active(true);
    oil.day = Some(super::momentum::DayConfig {
        enabled: true,
        factor: None,
        rules: vec![super::config::Rule {
            symbol: "OI".into(),
            factor: "px_oc_signcorr15".into(),
            id: None,
            sign: -1,
            nq: "关".into(),
            smoothing: None,
        }],
    });
    assert!(!oil.trading() && oil.trades_day());
    let stored = BTreeMap::from([("OI".to_owned(), oil)]);
    let wanted = super::binding::wanted(&stored);
    assert_eq!(
        wanted[0].members,
        ["cn-futures-time-series-01-oi-summary".to_owned()].into()
    );
}

#[test]
fn product_lots_respect_the_exchange_minimum_opening_order() {
    let mut product = config().new_product("PS").unwrap();
    let mut rule = config().rules.remove(0);
    rule.symbol = "PS".into();
    product.rules.push(rule);
    product.aggregate.algorithm = super::config::AggregateAlgorithm::V3;
    // Without lots of its own the product holds the minimum.
    assert_eq!(product.product_lots(), 5);
    product.validate().unwrap();
    product.aggregate.lots = Some(4);
    let error = format!("{:#}", product.validate().unwrap_err());
    assert!(
        error.contains("minimum opening order of 5 lots for PS"),
        "{error}"
    );
    product.aggregate.lots = Some(5);
    product.validate().unwrap();
    // Per-frequency lots count only without v3.
    product.aggregate.algorithm = super::config::AggregateAlgorithm::PerFrequency;
    assert!(product.validate().is_err());
    product.lots_per_rule = 5;
    product.validate().unwrap();
}

/// The index 1-minute list (2026-12-21) builds through the factor API: 26
/// new-library 1min rules with their smoothing, and warms up on its own.
#[test]
fn index_minute_rule_file_builds_through_the_api() {
    use crate::cta_factor_calc::config::Interval;
    let request: super::api::FactorsRequest = serde_json::from_str(include_str!(
        "../../config/cta_cn_futures_rules/IF_IH_IC_IM_1min.json"
    ))
    .unwrap();
    assert!(request.dry_run);
    let base = config();
    for symbol in ["IF", "IH", "IC", "IM"] {
        let mut product = base.new_product(symbol).unwrap();
        product.history_days = 240;
        let candidate = super::api::build(&product, &request.frequencies, true).unwrap();
        assert!(!candidate.enabled && candidate.rules.is_empty() && candidate.day.is_none());
        let minute = candidate.for_interval(Interval::Minute);
        assert!(minute.enabled);
        assert_eq!(minute.rules.len(), 26);
        assert!(minute.rules.iter().all(|r| r.new_factor().is_some()));
        assert_eq!(
            minute
                .rules
                .iter()
                .map(|r| r.smoothing())
                .collect::<Vec<_>>(),
            [
                5, 1, 5, 60, 60, 5, 1, 60, 15, 30, 5, 15, 15, 1, 30, 30, 1, 15, 5, 60, 1, 5, 5, 15,
                1, 5
            ]
        );
        Engine::new(&minute, Ledger::default()).unwrap();
    }
    // Smoothing is a new-library setting only.
    let mut product = base.new_product("IF").unwrap();
    product.history_days = 240;
    let mut frequencies = request.frequencies.clone();
    let spec = frequencies.get_mut("1min").unwrap().as_mut().unwrap();
    spec.rules[0].factor = "factor_trades_018".into();
    assert!(super::api::build(&product, &frequencies, true).is_err());
}

/// The index list of 2026-12-24: IC and IM hold the plain mean of their
/// factor positions, rounded to lots.
#[test]
fn index_corr07_rule_files_hold_the_rounded_mean() {
    use crate::cta_factor_calc::config::Interval;
    for (symbol, text, count) in [
        (
            "IC",
            include_str!("../../config/cta_cn_futures_rules/IC_corr07_1min.json"),
            13,
        ),
        (
            "IM",
            include_str!("../../config/cta_cn_futures_rules/IM_corr07_1min.json"),
            7,
        ),
    ] {
        let request: super::api::FactorsRequest = serde_json::from_str(text).unwrap();
        let mut product = config().new_product(symbol).unwrap();
        product.history_days = 90;
        product.aggregate = request.aggregate.clone().unwrap();
        let mut cfg = super::api::build(&product, &request.frequencies, true).unwrap();
        cfg.validate().unwrap();
        let minute = cfg.for_interval(Interval::Minute);
        assert_eq!(minute.rules.len(), count);
        assert!(minute.rules.iter().all(|r| r.new_factor().is_some()));

        let mut summary = super::summary::Summary::new(&cfg).unwrap();
        assert!(summary.decide(Some(6.0 / 13.0), "X", 1));
        assert_eq!(summary.target_lots(), 0);
        assert!(summary.decide(Some(-7.0 / 13.0), "X", 2));
        assert_eq!(summary.target_lots(), -1);
        // No second hysteresis: back below a half is flat at once.
        assert!(summary.decide(Some(-6.0 / 13.0), "X", 3));
        assert_eq!(summary.target_lots(), 0);
        assert!(summary.decide(Some(0.5), "X", 4));
        assert_eq!(summary.target_lots(), 1);
        cfg.aggregate.lots = Some(3);
        summary.configure(&cfg);
        assert!(summary.decide(Some(0.5), "X", 5));
        assert_eq!(summary.target_lots(), 2);
        assert!(!summary.decide(Some(0.6), "X", 6));
        assert!(summary.decide(Some(-1.0), "X", 7));
        assert_eq!(summary.target_lots(), -3);
        assert!(summary.flatten(8).is_some());
        assert_eq!(summary.target_lots(), 0);
        assert_eq!(summary.view()["algorithm"], "mean");
        // Back on the thresholds the held direction carries the product lots.
        cfg.aggregate.algorithm = super::config::AggregateAlgorithm::V3;
        summary.configure(&cfg);
        assert!(summary.decide(Some(1.0), "X", 9));
        assert_eq!(summary.target_lots(), 3);
    }
}

/// IM since 2026-12-29: the two option factors vote with the seven futures
/// factors, and nothing moves before they have been received.
#[test]
fn option_factors_vote_like_the_products_own_minute_rules() {
    let request: super::api::FactorsRequest = serde_json::from_str(include_str!(
        "../../config/cta_cn_futures_rules/IM_corr07_1min.json"
    ))
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let mut product = config().new_product("IM").unwrap();
    product.history_days = 90;
    let mut cfg = super::api::build(&product, &request.frequencies, true).unwrap();
    cfg.data_directory = directory.path().to_path_buf();
    let mut root = config();
    root.data_directory = directory.path().to_path_buf();
    cfg.attach_to(&root);
    cfg.option_votes = Some(super::option_votes::Settings {
        url: "http://127.0.0.1:19404/state".into(),
        factors: vec!["qlib158_STD60".into(), "oi_corr60".into()],
    });
    cfg.aggregate.combination = serde_json::from_value(serde_json::json!({
        "open_long":0.3,"open_short":-0.3,"close_long":0.1,"close_short":-0.1}))
    .unwrap();
    cfg.set_active(true);
    cfg.validate().unwrap();
    let minute = cfg.for_interval(crate::cta_factor_calc::config::Interval::Minute);
    assert!(minute.option_votes.is_none());
    // Five long, one short, one flat.
    let flags: std::collections::BTreeMap<_, _> = minute
        .rules
        .iter()
        .zip([1i8, 1, 1, -1, 1, 1, 0])
        .map(|(rule, flag)| (rule.key().to_owned(), flag))
        .collect();
    let ledger = Ledger {
        contract: "IM2703".into(),
        flags,
        ..Ledger::default()
    };
    let state = cfg.state_directory();
    std::fs::create_dir_all(state).unwrap();
    super::atomic(&state.join("positions_1min.json"), &ledger).unwrap();
    let engine = Engine::new(&cfg, Ledger::default()).unwrap();
    let mut extras = super::extras::Extras::new(&cfg).unwrap();
    assert!(!super::summarize(&cfg, &engine, &mut extras, "IM2703").unwrap());
    assert_eq!(extras.summary().target_lots(), 0);

    let rule = |factor: &str, position: i8| {
        serde_json::json!({"factor":factor,"sign":1,"position":position,
            "raw":null,"z":null,"quantile":null})
    };
    let view = serde_json::from_value(serde_json::json!({"archive_day":20261229,
        "trading_day":null,"minute":null,"error":null,"checked_ms":1,
        "rules":[rule("qlib158_STD60", -1), rule("oi_corr60", 0)]}))
    .unwrap();
    extras.option.observe(Some(Ok(view)), 1).unwrap();
    assert_eq!(super::summary::mean(&engine, &extras), Some(3.0 / 9.0));
    assert!(super::summarize(&cfg, &engine, &mut extras, "IM2703").unwrap());
    assert_eq!(extras.summary().target_lots(), 1);
    // Report rows carry what Viz reads: the factor and its position.
    let rules = extras.option.rules();
    assert_eq!(rules[0]["factor"], "qlib158_STD60");
    assert_eq!(rules[0]["flag"], -1);
    // Off the roster nothing votes.
    extras.set_active(false);
    assert_eq!(super::summary::mean(&engine, &extras), None);
}

/// The bond list of 2026-12-25: three factors of T under twelve smoothings,
/// each rule with its own ledger key.
#[test]
fn bond_rule_file_builds_twelve_distinct_rules() {
    use crate::cta_factor_calc::config::Interval;
    let request: super::api::FactorsRequest = serde_json::from_str(include_str!(
        "../../config/cta_cn_futures_rules/T_dec12_1min.json"
    ))
    .unwrap();
    let mut product = config().new_product("T").unwrap();
    assert_eq!(product.exchange, "CFFEX");
    product.history_days = 240;
    product.aggregate = request.aggregate.clone().unwrap();
    let cfg = super::api::build(&product, &request.frequencies, true).unwrap();
    cfg.validate().unwrap();
    let minute = cfg.for_interval(Interval::Minute);
    let keys: std::collections::BTreeSet<_> = minute.rules.iter().map(|r| r.key()).collect();
    assert_eq!((minute.rules.len(), keys.len()), (12, 12));
    assert!(minute.rules.iter().all(
        |r| r.new_factor().is_some() && r.key() == format!("{}_ma{}", r.factor, r.smoothing())
    ));
    Engine::new(&minute, Ledger::default()).unwrap();
    // One lot is held from a mean of a half: six factors more on one side.
    let mut summary = super::summary::Summary::new(&cfg).unwrap();
    assert!(summary.decide(Some(0.5), "T2703", 1));
    assert_eq!(summary.target_lots(), 1);
    assert!(summary.decide(Some(5.0 / 12.0), "T2703", 2));
    assert_eq!(summary.target_lots(), 0);
}

#[test]
fn chemical_black_and_rubber_minute_rules_build_for_every_product() {
    let expected = [
        ("PR", 2),
        ("PG", 6),
        ("PL", 3),
        ("TA", 2),
        ("PX", 2),
        ("EG", 2),
        ("PF", 2),
        ("MA", 2),
        ("L", 2),
        ("PP", 2),
        ("V", 2),
        ("EB", 2),
        ("RB", 3),
        ("HC", 3),
        ("I", 3),
        ("J", 3),
        ("JM", 3),
        ("RU", 62),
        ("NR", 62),
        ("BR", 62),
    ];
    for (symbol, count) in expected {
        let path = format!("config/cta_cn_futures_rules/{symbol}_1min.json");
        let request: super::api::FactorsRequest =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let product = config().new_product(symbol).unwrap();
        let cfg = super::api::build(&product, &request.frequencies, true).unwrap();
        let minute = cfg.for_interval(crate::cta_factor_calc::config::Interval::Minute);
        let keys: std::collections::BTreeSet<_> = minute.rules.iter().map(|r| r.key()).collect();
        assert_eq!((minute.rules.len(), keys.len()), (count, count), "{symbol}");
        assert!(minute.rules.iter().all(|r| r.new_factor().is_some()));
    }
}

/// Dumps every 1-minute bar's raw / z / quantile / position of the index
/// list and the v3 product direction, from the research 1-minute HFQ files,
/// for the Python reference (/tmp/idx26/ref.py):
/// `PARITY_OUT=/tmp/idx26/rust PARITY_FROM=20250901 PARITY_TO=20260331 \
///  cargo test --release --lib index_minute_parity_dump -- --ignored`.
/// `PARITY_SUMMARY=1` writes `<SYM>_changes.csv` and `<SYM>_final.json` only.
#[test]
#[ignore = "reads the research HFQ bar files"]
fn index_minute_parity_dump() {
    use super::{day_rules, engine::Bar, newlib};
    use crate::cta_factor_calc::config::Interval;
    use std::io::Write;
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name}"));
    let out = std::path::PathBuf::from(env("PARITY_OUT"));
    let (from, to): (u32, u32) = (
        env("PARITY_FROM").parse().unwrap(),
        env("PARITY_TO").parse().unwrap(),
    );
    std::fs::create_dir_all(&out).unwrap();
    // PARITY_RULES names another rule file of config/cta_cn_futures_rules
    // (`{}` stands for the product), PARITY_BARS another directory of bars.
    let rules = std::env::var("PARITY_RULES").unwrap_or_else(|_| "IF_IH_IC_IM_1min.json".into());
    let combination = crate::cta_perp::config::CombinationConfig {
        open_long: 0.3,
        open_short: -0.3,
        close_long: 0.1,
        close_short: -0.1,
    };
    let root = std::path::PathBuf::from(std::env::var("PARITY_BARS").unwrap_or_else(|_| {
        "/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min_hfq/ccfx".into()
    }));
    let symbols: Vec<String> = std::env::var("PARITY_SYMBOLS")
        .unwrap_or_else(|_| "IF,IH,IC,IM".into())
        .split(',')
        .map(str::to_owned)
        .collect();
    // PARITY_SUMMARY=1 writes only the product direction changes and the
    // final factor positions (the paper backfill input), not every bar.
    let summary_only = std::env::var("PARITY_SUMMARY").is_ok_and(|v| v == "1");
    let run = |symbol: &String| {
        let rules =
            std::path::Path::new("config/cta_cn_futures_rules").join(rules.replace("{}", symbol));
        let request: super::api::FactorsRequest =
            serde_json::from_slice(&std::fs::read(rules).unwrap()).unwrap();
        let mut product = config().new_product(symbol).unwrap();
        product.history_days = 240;
        let mut cfg = super::api::build(&product, &request.frequencies, true)
            .unwrap()
            .for_interval(Interval::Minute);
        cfg.set_active(true);
        let mut engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let name = if summary_only {
            format!("{symbol}_changes.csv")
        } else {
            format!("{symbol}.csv")
        };
        let mut csv = std::io::BufWriter::new(std::fs::File::create(out.join(name)).unwrap());
        if summary_only {
            writeln!(csv, "ts,mean,direction").unwrap();
        } else {
            writeln!(csv, "ts,factor,raw,z,q,position").unwrap();
        }
        let mut days: Vec<(u32, std::path::PathBuf)> = std::fs::read_dir(root.join(symbol))
            .unwrap()
            .filter_map(|e| {
                let path = e.ok()?.path();
                let day: u32 = path.file_stem()?.to_str()?.parse().ok()?;
                (from..=to).contains(&day).then_some((day, path))
            })
            .collect();
        days.sort();
        let mut direction = 0i8;
        let mut last_ts = 0i64;
        let started = std::time::Instant::now();
        for (day, path) in days {
            let mut rows = day_rules::read_rows(&path).unwrap();
            rows.sort_by_key(|(ts, _)| *ts);
            for (ts, bar) in rows {
                let level = |l: &newlib::Level| BookLevel {
                    price: l.price.is_finite().then_some(l.price),
                    volume_lots: l.qty.is_finite().then_some(l.qty),
                };
                let mut trade = [0.; crate::factor_pub::cn_features::FUTURES_TRADE_FIELD_COUNT];
                for (i, v) in [
                    (0, bar.open),
                    (1, bar.high),
                    (2, bar.low),
                    (3, bar.close),
                    (4, bar.volume),
                    (5, bar.amount),
                    (6, bar.avg_amount),
                    (7, bar.count),
                    (8, bar.buy_count),
                    (9, bar.sell_count),
                    (10, bar.buy_amount),
                    (11, bar.sell_amount),
                    (12, bar.buy_volume),
                    (13, bar.sell_volume),
                    (14, bar.large_order),
                    (15, bar.medium_order),
                    (16, bar.small_order),
                    (17, bar.large_buy),
                    (18, bar.large_sell),
                    (19, bar.medium_buy),
                    (20, bar.medium_sell),
                    (21, bar.small_buy),
                    (22, bar.small_sell),
                    (23, bar.vwap),
                    (24, bar.buy_vwap),
                    (25, bar.sell_vwap),
                    (29, bar.net_buy_large),
                    (30, bar.net_buy_medium),
                    (31, bar.net_buy_small),
                ] {
                    trade[i] = v;
                }
                let book = Book5 {
                    bids: bar.bids.iter().map(level).collect(),
                    asks: bar.asks.iter().map(level).collect(),
                };
                let minute = Bar::from_columns(ts * 1000, 1, day, trade, book, bar.mid, bar.twap);
                engine.observe(&minute, "X", 1., true).unwrap();
                let f = |v: Option<f64>| v.map_or(String::new(), |v| format!("{v:.17e}"));
                for state in engine.latest.iter().filter(|_| !summary_only) {
                    writeln!(
                        csv,
                        "{ts},{},{},{},{},{}",
                        state.id.as_ref().unwrap_or(&state.factor),
                        f(state.raw),
                        f(state.value),
                        f(state.quantile),
                        state.flag
                    )
                    .unwrap();
                }
                let positions = engine.factor_positions();
                let mean =
                    positions.iter().map(|&p| f64::from(p)).sum::<f64>() / positions.len() as f64;
                let next = combination.next_direction(direction, mean);
                if !summary_only {
                    writeln!(csv, "{ts},__product__,{mean:.17e},,,{next}").unwrap();
                } else if next != direction {
                    writeln!(csv, "{ts},{mean:.17e},{next}").unwrap();
                }
                direction = next;
                last_ts = ts;
            }
        }
        if summary_only {
            let flags: BTreeMap<_, _> = engine
                .latest
                .iter()
                .map(|state| (state.factor.clone(), state.flag))
                .collect();
            let last = serde_json::json!({"ts": last_ts, "direction": direction, "flags": flags});
            std::fs::write(
                out.join(format!("{symbol}_final.json")),
                serde_json::to_vec_pretty(&last).unwrap(),
            )
            .unwrap();
        }
        eprintln!("{symbol}: {:?}", started.elapsed());
    };
    // Each product replays on its own thread.
    std::thread::scope(|scope| {
        for symbol in &symbols {
            scope.spawn(|| run(symbol));
        }
    });
}
