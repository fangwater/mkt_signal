use fr_monitor::{
    checks::{check_snapshot, Check, Issue, OrderBook},
    config::{Config, Monitor, Source},
    market::parse_quote,
    notices::Tracker,
};
use mkt_parsers::msg::mkt_msg::AskBidSpreadMsg;
use persist_manager::parquet::OrderHealthObservation;
use serde_json::{json, Value};

const NOW: i64 = 1_790_000_000_000;
fn source() -> Source {
    let cfg: Config = toml::from_str(include_str!("../../../config/fr_monitor.toml")).unwrap();
    cfg.validate().unwrap();
    cfg.sources[1].clone()
}
fn snapshot() -> Value {
    let ns = source().namespace;
    json!({"ts_ms":NOW,"entries":[
        {"type":"pre_trade_risk","namespace":ns,"ts_ms":NOW,"entry":{
            "ts_ms":NOW,"total_equity":10000.0,"leverage":1.2,"max_leverage":2.0,
            "unimmr_trigger_line":3.0,"unimmr_force_close_line":2.0,
            "account_risks":[{"ts_ms":NOW,"state":"free_trade","margin_ratio":4.0}]}},
        {"type":"pre_trade_exposure","namespace":ns,"ts_ms":NOW,"entry":{"ts_ms":NOW,"rows":[
            {"asset":"BTC","net_usdt":5.0,"is_total":false},
            {"asset":"TOTAL","net_usdt":5.0,"is_total":true}]}}
    ]})
}
fn record(id: i64, status: &str, uniform: bool) -> OrderHealthObservation {
    OrderHealthObservation {
        venue: "binance-futures".into(),
        symbol: "BTCUSDT".into(),
        client_order_id: id,
        observed_us: (NOW - 400_000) * 1000,
        status: Some(status.into()),
        uniform,
    }
}
fn check(issue: Option<Issue>, complete: bool) -> Check {
    Check {
        scope: "test/risk".into(),
        complete,
        issues: issue.into_iter().collect(),
    }
}
#[test]
fn healthy_snapshot() {
    assert!(
        check_snapshot(&snapshot(), &source(), &Monitor::default(), NOW)
            .iter()
            .all(|c| c.complete && c.issues.is_empty())
    );
}
#[test]
fn all_fr_sources_share_tolerance_and_preserve_mutes_and_account_risks() {
    let cfg: Config = toml::from_str(include_str!("../../../config/fr_monitor.toml")).unwrap();
    assert_eq!(cfg.monitor.leverage_alert_tolerance, 0.10);
    for s in &cfg.sources {
        let id = s.id.as_str();
        let threshold = match id {
            "gate_fr_arb01" | "gate_fr_arb03" => 1500.0,
            "gate_fr_arb02" => 2500.0,
            _ => 1000.0,
        };
        let mut v = snapshot();
        for entry in v["entries"].as_array_mut().unwrap() {
            entry["namespace"] = json!(s.namespace);
        }
        v["entries"][0]["entry"]["max_leverage"] = json!(1.5);
        v["entries"][1]["entry"]["rows"][0]["net_usdt"] = json!(-threshold);
        for leverage in [1.5007, 1.53, 1.60, 1.65] {
            v["entries"][0]["entry"]["leverage"] = json!(leverage);
            assert!(check_snapshot(&v, s, &cfg.monitor, NOW)
                .iter()
                .all(|c| c.complete && c.issues.is_empty()));
        }
        v["entries"][0]["entry"]["leverage"] = json!(1.651);
        v["entries"][0]["entry"]["account_risks"][0]["margin_ratio"] = json!(1.8);
        v["entries"][1]["entry"]["rows"][0]["net_usdt"] = json!(-threshold - 1.0);
        let c = check_snapshot(&v, s, &cfg.monitor, NOW);
        assert_eq!(
            c[0].issues.iter().any(|i| i.key == "leverage"),
            !matches!(
                id,
                "gate_fr_arb02" | "bitget_fr_arb01" | "bitget_fr_arb02" | "binance_fr_arb04"
            )
        );
        assert!(c[0].issues.iter().any(|i| i.severity == "critical"));
        assert_eq!(c[1].issues[0].key, "asset-BTC");
        assert_eq!(s.max_total_exposure_usdt, 5000.0);
    }
}

#[test]
fn leverage_and_asset_delay_defaults_and_validation() {
    let mut cfg: Config = toml::from_str(include_str!("../../../config/fr_monitor.toml")).unwrap();
    assert_eq!(Monitor::default().leverage_alert_tolerance, 0.10);
    assert_eq!(cfg.monitor.asset_exposure_delay_secs, 300);
    cfg.monitor.asset_exposure_delay_secs = 86_401;
    assert!(cfg.validate().is_err());
    cfg.monitor.asset_exposure_delay_secs = 300;
    for invalid in [-0.01, f64::NAN, f64::INFINITY, 1.0] {
        cfg.monitor.leverage_alert_tolerance = invalid;
        assert!(cfg.validate().is_err());
    }
}

#[test]
fn disabling_leverage_alert_keeps_account_risk_and_exposure_alerts() {
    let mut source = source();
    let mut v = snapshot();
    let risk = &mut v["entries"][0]["entry"];
    risk["leverage"] = json!(2.5);
    risk["account_risks"][0]["margin_ratio"] = json!(1.8);
    v["entries"][1]["entry"]["rows"][0]["net_usdt"] = json!(1500.0);

    let default = check_snapshot(&v, &source, &Monitor::default(), NOW);
    assert!(default[0].issues.iter().any(|i| i.key == "leverage"));

    source.alert_on_leverage_limit = false;
    let muted = check_snapshot(&v, &source, &Monitor::default(), NOW);
    assert!(muted.iter().all(|check| check.complete));
    assert_eq!(muted[0].issues.len(), 1);
    assert_eq!(muted[0].issues[0].key, "account-0");
    assert_eq!(muted[0].issues[0].severity, "critical");
    assert_eq!(muted[1].issues, default[1].issues);
    assert_eq!(muted[1].issues[0].key, "asset-BTC");
}
#[test]
fn fresh_viz_does_not_mask_stale_account() {
    let mut v = snapshot();
    v["entries"][0]["entry"]["account_risks"][0]["ts_ms"] = json!(NOW - 100_000);
    let c = check_snapshot(&v, &source(), &Monitor::default(), NOW);
    assert!(!c[0].complete);
    assert!(c[1].complete);
}
#[test]
fn fresh_viz_does_not_mask_stale_pretrade() {
    let mut v = snapshot();
    v["entries"][1]["entry"]["ts_ms"] = json!(NOW - 100_000);
    let c = check_snapshot(&v, &source(), &Monitor::default(), NOW);
    assert!(!c[1].complete);
}
#[test]
fn wrong_namespace_is_unknown() {
    let mut s = source();
    s.namespace = "different".into();
    assert!(check_snapshot(&snapshot(), &s, &Monitor::default(), NOW)
        .iter()
        .all(|c| !c.complete));
}
#[test]
fn future_timestamps_are_unknown() {
    let mut v = snapshot();
    v["entries"][0]["entry"]["ts_ms"] = json!(NOW + 60_000);
    assert!(!check_snapshot(&v, &source(), &Monitor::default(), NOW)[0].complete);
}
#[test]
fn missing_and_null_risk_is_not_zero() {
    let mut v = snapshot();
    v["entries"][0]["entry"]["total_equity"] = Value::Null;
    assert!(!check_snapshot(&v, &source(), &Monitor::default(), NOW)[0].complete);
    v = snapshot();
    v["entries"][0]["entry"]["account_risks"] = json!([]);
    assert!(!check_snapshot(&v, &source(), &Monitor::default(), NOW)[0].complete);
}
#[test]
fn unimmr_forced_close_is_critical() {
    let mut v = snapshot();
    v["entries"][0]["entry"]["account_risks"][0]["margin_ratio"] = json!(1.8);
    let c = check_snapshot(&v, &source(), &Monitor::default(), NOW);
    assert_eq!(c[0].issues[0].severity, "critical");
}
#[test]
fn opposite_asset_exposures_do_not_cancel() {
    let mut v = snapshot();
    v["entries"][1]["entry"]["rows"] = json!([
        {"asset":"BTC","net_usdt":3000.0,"is_total":false},
        {"asset":"ETH","net_usdt":-3000.0,"is_total":false},
        {"asset":"TOTAL","net_usdt":0.0,"is_total":true}]);
    let c = check_snapshot(&v, &source(), &Monitor::default(), NOW);
    assert!(c[1].issues.iter().any(|i| i.key == "total"));
    assert_eq!(c[1].issues.len(), 3);
}
#[test]
fn terminal_unmatched_evidence_clears_stalled_order() {
    let mut book = OrderBook::default();
    let m = Monitor::default();
    assert_eq!(book.observe(&[record(42, "NEW", true)], &m, NOW).len(), 1);
    assert!(book
        .observe(&[record(42, "FILLED", false)], &m, NOW)
        .is_empty());
}
#[test]
fn empty_later_window_does_not_recover_unresolved_order() {
    let mut book = OrderBook::default();
    let m = Monitor::default();
    book.observe(&[record(42, "NEW", true)], &m, NOW);
    assert_eq!(book.observe(&[], &m, NOW + 4_000_000).len(), 1);
}
#[test]
fn orders_are_isolated_by_venue_and_unmatched_history_is_not_an_alarm() {
    let mut other = record(42, "FILLED", false);
    other.venue = "binance-margin".into();
    assert_eq!(
        OrderBook::default()
            .observe(&[record(42, "NEW", true), other], &Monitor::default(), NOW)
            .len(),
        1
    );
    assert!(OrderBook::default()
        .observe(&[record(44, "NEW", false)], &Monitor::default(), NOW)
        .is_empty());
}
#[test]
fn later_trade_activity_resets_stall_age() {
    let mut activity = record(42, "PARTIALLY_FILLED", false);
    activity.observed_us = NOW * 1000;
    assert!(OrderBook::default()
        .observe(
            &[record(42, "NEW", true), activity],
            &Monitor::default(),
            NOW
        )
        .is_empty());
}
#[test]
fn debounce_repeat_and_recovery() {
    let m = Monitor::default();
    let mut t = Tracker::default();
    t.update(
        &[check(Some(Issue::warning("exposure", "too large")), true)],
        NOW,
    );
    assert!(t.pending(&m, NOW).is_empty());
    let pending = t.pending(&m, NOW + 30_000);
    assert_eq!(pending.len(), 1);
    t.acknowledge(&pending, NOW + 30_000);
    assert!(t.pending(&m, NOW + 40_000).is_empty());
    assert_eq!(t.pending(&m, NOW + 330_000).len(), 1);
    t.update(&[check(None, true)], NOW + 340_000);
    let p = t.pending(&m, NOW + 340_000);
    assert!(p[0].recovery);
    t.acknowledge(&p, NOW + 340_000);
    assert!(t.active().is_empty());
}
#[test]
fn failed_delivery_remains_pending() {
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "problem")), true)], NOW);
    assert_eq!(t.pending(&Monitor::default(), NOW + 30_000).len(), 1);
    assert_eq!(t.pending(&Monitor::default(), NOW + 31_000).len(), 1);
}
#[test]
fn outage_is_not_recovery_and_does_not_repeat_unverified_risk() {
    let m = Monitor::default();
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "risk")), true)], NOW);
    t.acknowledge(&t.pending(&m, NOW + 30_000), NOW + 30_000);
    t.update(
        &[check(Some(Issue::warning("data", "offline")), false)],
        NOW + 40_000,
    );
    assert_eq!(t.active().len(), 2);
    assert!(t
        .pending(&m, NOW + 600_000)
        .iter()
        .all(|n| !n.recovery && n.key == "data"));
}
#[test]
fn severity_escalation_bypasses_repeat_delay() {
    let m = Monitor::default();
    let mut t = Tracker::default();
    let i = Issue::warning("x", "risk");
    t.update(&[check(Some(i.clone()), true)], NOW);
    t.acknowledge(&t.pending(&m, NOW + 30_000), NOW + 30_000);
    t.update(
        &[check(
            Some(Issue {
                severity: "critical".into(),
                ..i
            }),
            true,
        )],
        NOW + 31_000,
    );
    assert_eq!(t.pending(&m, NOW + 31_000).len(), 1);
}
#[test]
fn transient_issue_does_not_emit_recovery() {
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "risk")), true)], NOW);
    t.update(&[check(None, true)], NOW + 1000);
    assert!(t.pending(&Monitor::default(), NOW + 1000).is_empty());
}
#[test]
fn malformed_market_payload_is_safe() {
    for n in 0..128 {
        assert!(parse_quote(&vec![255; n]).is_none());
    }
    let quote =
        AskBidSpreadMsg::create("BTC_USDT".into(), NOW * 1000, 100.0, 2.0, 101.0, 2.0).to_bytes();
    assert_eq!(parse_quote(&quote), Some(("BTCUSDT".into(), NOW)));
    for n in 0..quote.len() {
        assert!(parse_quote(&quote[..n]).is_none());
    }
}
#[test]
fn external_endpoint_and_unknown_config_are_rejected() {
    let mut cfg: Config = toml::from_str(include_str!("../../../config/fr_monitor.toml")).unwrap();
    cfg.sources[0].viz_url = "http://example.com".into();
    assert!(cfg.validate().is_err());
    assert!(toml::from_str::<Config>("unknown=true\nsources=[]").is_err());
}

#[test]
fn in_flight_alert_retains_its_recovery() {
    let m = Monitor {
        alert_delay_secs: 0,
        ..Monitor::default()
    };
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "risk")), true)], NOW);
    let sent = t.claim(&m, NOW, false);
    assert_eq!(sent.len(), 1);
    assert!(t.claim(&m, NOW, false).is_empty());
    t.update(&[check(None, true)], NOW + 1);
    t.acknowledge(&sent, NOW + 2);
    let recovery = t.claim(&m, NOW + 3, false);
    assert_eq!(recovery.len(), 1);
    assert!(recovery[0].recovery);
}

#[test]
fn in_flight_recovery_does_not_erase_a_recurrence() {
    let m = Monitor {
        alert_delay_secs: 0,
        ..Monitor::default()
    };
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "risk")), true)], NOW);
    let first = t.claim(&m, NOW, false);
    t.acknowledge(&first, NOW);
    t.update(&[check(None, true)], NOW + 1);
    let recovery = t.claim(&m, NOW + 1, false);
    assert!(recovery[0].recovery);
    t.update(
        &[check(Some(Issue::warning("x", "risk again")), true)],
        NOW + 2,
    );
    t.acknowledge(&recovery, NOW + 3);
    let next = t.claim(&m, NOW + 3, false);
    assert_eq!(next.len(), 1);
    assert!(!next[0].recovery);
    assert_eq!(next[0].message, "risk again");
}

#[test]
fn failed_claim_is_retried_without_a_phantom_recovery() {
    let m = Monitor {
        alert_delay_secs: 0,
        ..Monitor::default()
    };
    let mut t = Tracker::default();
    t.update(&[check(Some(Issue::warning("x", "risk")), true)], NOW);
    let first = t.claim(&m, NOW, false);
    t.release(&first);
    let retry = t.claim(&m, NOW + 1, false);
    assert_eq!(retry.len(), 1);
    t.update(&[check(None, true)], NOW + 2);
    t.release(&retry);
    assert!(t.pending(&m, NOW + 3).is_empty());
}

#[test]
fn shared_market_notices_only_use_market_channel() {
    let m = Monitor {
        alert_delay_secs: 0,
        ..Monitor::default()
    };
    let mut t = Tracker::default();
    t.update(
        &[
            Check::ok(
                "market/gate-futures".into(),
                vec![Issue::warning("bbo", "stale")],
            ),
            check(Some(Issue::warning("risk", "exposure")), true),
        ],
        NOW,
    );
    let market = t.claim(&m, NOW, true);
    let trade = t.claim(&m, NOW, false);
    assert_eq!(market.len(), 1);
    assert_eq!(trade.len(), 1);
    assert!(market[0].market());
    assert!(!trade[0].market());
}

fn exposure_check(now: i64, net: f64) -> Check {
    let mut v = snapshot();
    v["entries"][1]["entry"]["ts_ms"] = json!(now);
    v["entries"][1]["entry"]["rows"][0]["net_usdt"] = json!(net);
    check_snapshot(&v, &source(), &Monitor::default(), now).remove(1)
}

#[test]
fn asset_waits_for_five_minutes_of_observations_but_total_keeps_short_delay() {
    let mut tracker = Tracker::default();
    let m = Monitor::default();
    tracker.update(&[exposure_check(NOW, -6000.0)], NOW);
    let total = tracker.pending(&m, NOW + 30_000);
    assert_eq!(total.len(), 1);
    assert_eq!(total[0].key, "total");
    tracker.acknowledge(&total, NOW + 30_000);
    for t in (40..300).step_by(10) {
        let now = NOW + t * 1000;
        tracker.update(&[exposure_check(now, -6000.0)], now);
    }
    assert!(tracker.pending(&m, NOW + 300_000).is_empty());
    tracker.update(&[exposure_check(NOW + 300_000, -6000.0)], NOW + 300_000);
    let asset = tracker.pending(&m, NOW + 300_000);
    assert_eq!(asset.len(), 1);
    assert_eq!(asset[0].key, "asset-BTC");
    tracker.acknowledge(&asset, NOW + 300_000);
    tracker.update(&[exposure_check(NOW + 310_000, 0.0)], NOW + 310_000);
    let recoveries = tracker.pending(&m, NOW + 310_000);
    assert_eq!(recoveries.len(), 2);
    assert!(recoveries.iter().all(|n| n.recovery));
}

#[test]
fn asset_confirmation_restarts_after_outage_and_short_spikes_stay_silent() {
    let m = Monitor::default();
    let mut tracker = Tracker::default();
    let check = exposure_check(NOW, 1100.0);
    let scope = check.scope.clone();
    tracker.update(&[check], NOW);
    tracker.update(&[Check::failed(scope, "unknown")], NOW + 290_000);
    tracker.update(&[exposure_check(NOW + 300_000, 1100.0)], NOW + 300_000);
    assert!(tracker.pending(&m, NOW + 300_000).is_empty());
    tracker.update(&[exposure_check(NOW + 590_000, 1100.0)], NOW + 590_000);
    assert!(tracker.pending(&m, NOW + 590_000).is_empty());
    tracker.update(&[exposure_check(NOW + 600_000, 0.0)], NOW + 600_000);
    assert!(tracker.pending(&m, NOW + 600_000).is_empty());
    assert!(tracker.active().is_empty());
}

mod positions {
    use super::NOW;
    use fr_monitor::{
        config::{Config, Monitor},
        positions::check,
    };
    use serde_json::{json, Value};

    fn run(state: Value, target: Value) -> fr_monitor::checks::Check {
        let cfg: Config = toml::from_str(include_str!("../../../config/fr_monitor.toml")).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.positions.len(), 3);
        check(
            &cfg.positions[0],
            Ok(state),
            Ok(target),
            &Monitor::default(),
            NOW,
        )
        .1
    }
    fn state() -> Value {
        json!({"updated_ms":NOW,"live":true,"ready":true,"errors":{},"holdings":{"BTCUSDT":1.0},
               "publication":{"failed":false,"pending":false}})
    }
    fn target(age_secs: i64, qty: Value) -> Value {
        json!({"updated_at_us":(NOW - age_secs * 1000) * 1000,"targets":{"BTCUSDT":{"qty":qty}}})
    }

    #[test]
    fn a_missing_threshold_month_is_reported_with_its_reason() {
        let mut s = state();
        s["ready"] = json!(false);
        s["errors"] = json!({"thresholds":"threshold month does not match 2027-01"});
        // The same fault stays quiet while the last target is still recent.
        assert!(run(s.clone(), target(300, json!(1.0))).issues.is_empty());
        let c = run(s, target(901, json!(1.0)));
        assert!(c.complete);
        assert_eq!(c.issues.len(), 1);
        assert_eq!(c.issues[0].severity, "critical");
        assert!(c.issues[0].message.contains("threshold month"));
    }

    #[test]
    fn a_target_lost_after_the_worker_is_still_detected() {
        let c = run(state(), target(901, json!(1.0)));
        assert!(c.issues[0].message.contains("Manager 到 Exec"));
        assert!(run(state(), target(899, json!(1.0))).issues.is_empty());
    }

    #[test]
    fn only_a_flat_book_on_both_sides_may_be_silent() {
        let mut s = state();
        s["holdings"] = json!({"BTCUSDT":0.0});
        assert!(run(s.clone(), target(9000, json!("clear")))
            .issues
            .is_empty());
        assert_eq!(run(s.clone(), target(9000, json!(1.0))).issues.len(), 1);
        s["errors"] = json!({"kafka":"down"});
        assert_eq!(run(s, target(9000, json!("clear"))).issues.len(), 1);
    }

    #[test]
    fn a_dead_worker_or_unreadable_target_is_unknown_not_recovered() {
        let mut s = state();
        s["updated_ms"] = json!(NOW - 100_000);
        let c = run(s.clone(), target(60, json!(1.0)));
        assert!(!c.complete);
        assert_eq!(c.issues[0].key, "worker");
        assert!(run(s, target(901, json!(1.0)))
            .issues
            .iter()
            .any(|i| i.key == "stuck"));
        let c = run(state(), json!({"targets":{}}));
        assert!(!c.complete);
        assert_eq!(c.issues[0].key, "exec");
    }
}

#[test]
fn cta_position_alerts_and_fr_alerts_keep_their_own_titles() {
    let notice = |scope: &str| fr_monitor::notices::Notice {
        scope: scope.into(),
        key: "k".into(),
        message: "m".into(),
        severity: "critical".into(),
        recovery: false,
    };
    let text = |scopes: &[&str]| {
        let notices: Vec<_> = scopes.iter().map(|s| notice(s)).collect();
        fr_monitor::notices::alert_text("jp", &notices)
    };
    assert_eq!(
        text(&["position/rx01"]),
        "[jp] CTA 信号运行监控\n[告警][position/rx01] m\n"
    );
    assert_eq!(
        text(&["gate/risk", "position/rx01"]),
        "[jp] CTA 信号运行监控\n[告警][position/rx01] m\n[jp] FR 运行监控\n[告警][gate/risk] m\n"
    );
}
