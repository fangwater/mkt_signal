use super::super::{
    config::Config,
    engine::{Engine, Ledger},
};
use super::*;

fn configuration() -> Config {
    serde_json::from_str(include_str!("../../../config/cta_cn_futures_01.json")).unwrap()
}
#[test]
fn one_lot_target_is_published_once_even_with_multiple_agreeing_factors() {
    let cfg = configuration();
    let ledger = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 1000,
        flags: cfg.rules.iter().map(|r| (r.key().to_owned(), 1)).collect(),
        retired_contracts: vec!["sn2611".into()],
        target_direction: Some(1),
        ..Ledger::default()
    };
    let engine = Engine::new(&cfg, ledger).unwrap();
    let targets = engine.publication_positions().unwrap();
    assert_eq!(targets.len(), 1);
    let strategy = &targets["cn-futures-01-1h"];
    assert_eq!(strategy.targets["SHFE:sn2611"], 0);
    assert_eq!(strategy.targets["SHFE:sn2612"], 1);
    assert_eq!(engine.targets()["targets"][1]["target_lots"], 1);
}
#[test]
fn ordinary_instances_keep_one_aggregate_strategy_per_frequency() {
    let mut cfg = configuration();
    cfg.name = "cta-cn_futures-02".into();
    cfg.publication = None;
    let ledger = Ledger {
        contract: "sn2612".into(),
        last_decision_ms: 1000,
        flags: BTreeMap::from([("td_pr_010".into(), 1), ("factor_094".into(), -1)]),
        ..Ledger::default()
    };
    let engine = Engine::new(&cfg, ledger).unwrap();
    let positions = engine.publication_positions().unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions["cn-futures-02-1h"].targets["SHFE:sn2612"], 0);
    cfg.interval = "5min".into();
    cfg.name = "cta-cn_futures-02-5min".into();
    assert_eq!(cfg.strategy_group().unwrap(), "cn-futures-02");
}

#[test]
fn instance_01_has_exactly_one_hourly_strategy_per_product() {
    let configs =
        super::super::configs(std::path::Path::new("config/cta_cn_futures_01.json")).unwrap();
    let mut group = BTreeMap::new();
    let mut enabled_settings = configs[0].1.publication_settings().unwrap().clone();
    enabled_settings.enabled = true;
    for (_, cfg) in configs {
        let suffix = cfg.symbol.to_ascii_lowercase();
        let (group_name, token) = if suffix == "sn" {
            (
                "cn-futures-01".to_owned(),
                "CN_CTA_01_PUBLISH_TOKEN".to_owned(),
            )
        } else {
            (
                format!("cn-futures-01-{suffix}"),
                format!("CN_CTA_01_PUBLISH_TOKEN_{}", cfg.symbol),
            )
        };
        assert_eq!(cfg.strategy_group().unwrap(), group_name);
        assert_eq!(cfg.publication_settings().unwrap().token_env, token);
        assert_eq!(
            enabled_settings.trades(&cfg.symbol),
            matches!(suffix.as_str(), "rb" | "sa")
        );
        use crate::cta_perp::config::PositionAlgorithm;
        if matches!(cfg.symbol.as_str(), "IC" | "IM") {
            assert_eq!(cfg.position_algorithm, PositionAlgorithm::V0);
            let (exchange, grpc_exchange) = cfg.exchange_codes().unwrap();
            assert_eq!(exchange.as_str(), "ccfx");
            assert_eq!(grpc_exchange, cn_market_proto::Exchange::Cffex);
            assert_eq!(
                super::super::history::native_contract(&cfg, &format!("{suffix}2612")).unwrap(),
                format!("{}2612", cfg.symbol)
            );
            assert_eq!(cfg.rules.len(), if cfg.symbol == "IC" { 25 } else { 24 });
        } else {
            assert_eq!(cfg.position_algorithm, PositionAlgorithm::V1);
        }
        let engine = Engine::new(&cfg, Ledger::default()).unwrap();
        let positions = engine.publication_positions().unwrap();
        assert_eq!(
            positions.keys().collect::<Vec<_>>(),
            [&format!("{group_name}-1h")]
        );
        group.extend(positions);
    }
    assert_eq!(group.len(), 23);
    assert!(group.contains_key("cn-futures-01-sa-1h"));
    assert!(!group.contains_key("cn-futures-01-sa-baseline_193-1h"));
    assert!(group.contains_key("cn-futures-01-1h"));
    assert!(group.contains_key("cn-futures-01-rb-1h"));
    assert!(group.contains_key("cn-futures-01-ic-1h"));
    assert!(group.contains_key("cn-futures-01-im-1h"));
}

#[test]
fn sa_hourly_keeps_ten_factor_signals_and_one_net_strategy() {
    let cfg = super::super::configs(std::path::Path::new("config/cta_cn_futures_01.json"))
        .unwrap()
        .into_iter()
        .map(|(_, cfg)| cfg)
        .find(|cfg| cfg.symbol == "SA")
        .unwrap();
    let flags = cfg
        .rules
        .iter()
        .map(|rule| {
            let flag = match rule.key() {
                "baseline_193" => 1,
                "td_pt_006" | "td_vi_023" => -1,
                _ => 0,
            };
            (rule.key().to_owned(), flag)
        })
        .collect();
    let ledger = Ledger {
        contract: "SA701".into(),
        last_decision_ms: 1000,
        flags,
        ..Ledger::default()
    };
    let engine = Engine::new(&cfg, ledger).unwrap();
    let targets = engine.publication_positions().unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets["cn-futures-01-sa-1h"].targets["CZCE:SA701"], -1);
    let signals = engine.factor_signals();
    let rules = signals["rules"].as_array().unwrap();
    assert_eq!(rules.len(), 10);
    assert_eq!(
        rules.iter().filter(|rule| rule["target_lots"] == 0).count(),
        7
    );
    assert_eq!(
        rules
            .iter()
            .map(|rule| rule["target_lots"].as_i64().unwrap())
            .sum::<i64>(),
        -1
    );
}

#[tokio::test]
async fn products_publish_only_their_own_positions_on_independent_clocks() {
    let build = |positions| {
        let (tx, rx) = watch::channel(None);
        (
            Publisher {
                epoch: 0,
                positions,
                latest: None,
                tx,
                state: Arc::new(Mutex::new(Status::default())),
                task: tokio::spawn(std::future::pending()),
            },
            rx,
        )
    };
    let target = |strategy: &str, contract: &str, decision_ms, lots| {
        BTreeMap::from([(
            strategy.to_owned(),
            StrategyPosition {
                decision_ms,
                targets: BTreeMap::from([(contract.to_owned(), lots)]),
            },
        )])
    };
    let sn = target("tin", "SHFE:sn2612", 100, 1);
    let rb = target("rebar", "SHFE:rb2701", 0, 0);
    let (mut tin, tin_rx) = build(sn.clone());
    let (mut rebar, rebar_rx) = build(rb.clone());

    rebar.observe(rb, None, 20261118, true, false).unwrap();
    assert!(rebar_rx.borrow().is_none());
    let rb_new = target("rebar", "SHFE:rb2701", 200, -1);
    rebar
        .observe(rb_new.clone(), Some((200, 20261118)), 20261118, true, false)
        .unwrap();
    assert!(tin_rx.borrow().is_none());
    {
        let batch = rebar_rx.borrow();
        let batch = batch.as_ref().unwrap();
        assert!(batch.live_ready);
        assert_eq!(batch.trigger_us, 200_000);
        assert!(batch.positions == rb_new);
    }

    // A later-arriving decision with an earlier bar time is factual for tin.
    let sn_new = target("tin", "SHFE:sn2612", 150, 2);
    tin.observe(sn_new.clone(), Some((150, 20261118)), 20261118, true, false)
        .unwrap();
    rebar.observe(rb_new, None, 20261118, false, false).unwrap();
    let batch = tin_rx.borrow();
    let batch = batch.as_ref().unwrap();
    assert!(batch.live_ready);
    assert_eq!(batch.trigger_us, 150_000);
    assert!(batch.positions == sn_new);
    assert!(!rebar_rx.borrow().as_ref().unwrap().live_ready);
}

#[test]
fn unsafe_manager_urls_and_cross_environment_identities_are_rejected() {
    let mut cfg = configuration();
    cfg.name = "cta-cn_futures-00".into();
    assert!(cfg.validate().is_err());
    cfg = configuration();
    cfg.publication.as_mut().unwrap().manager_url = "http://token@localhost/api".into();
    assert!(cfg.validate().is_err());
    cfg = configuration();
    cfg.name = "cta-cn_futures-01-5min".into();
    assert!(cfg.validate().is_err());
}

#[tokio::test]
async fn republish_sends_unchanged_positions_again_under_a_new_signature() {
    let (tx, mut rx) = watch::channel(None);
    let positions = BTreeMap::from([(
        "cn-futures-01-rb-1h".to_owned(),
        StrategyPosition {
            decision_ms: 1,
            targets: BTreeMap::from([("SHFE:rb2705".to_owned(), 1)]),
        },
    )]);
    let mut publisher = Publisher {
        epoch: 0,
        positions: positions.clone(),
        latest: None,
        tx,
        state: Arc::new(Mutex::new(Status::default())),
        task: tokio::spawn(std::future::pending()),
    };
    let now = chrono::Utc::now().timestamp_millis();
    publisher.republish(now, 20261203).unwrap();
    publisher
        .observe(positions, None, 20261203, true, false)
        .unwrap();
    let sent = rx.borrow_and_update().clone().unwrap();
    assert!(sent.live_ready && sent.trigger_us == now * 1000);
    assert_eq!(
        sent.signature,
        format!("{}:1", signature(&sent.positions).unwrap())
    );
}

#[tokio::test]
async fn operator_changes_go_out_at_once_while_bar_decisions_wait_for_a_live_feed() {
    let positions = |lots| {
        BTreeMap::from([(
            "cn-futures-01-fu-1min".to_owned(),
            StrategyPosition {
                decision_ms: 1,
                targets: BTreeMap::from([("SHFE:fu2701".to_owned(), lots)]),
            },
        )])
    };
    let now = chrono::Utc::now().timestamp_millis();
    for (manual, sendable) in [(true, true), (false, false)] {
        let (tx, mut rx) = watch::channel(None);
        let mut publisher = Publisher {
            epoch: 0,
            positions: positions(-1),
            latest: None,
            tx,
            state: Arc::new(Mutex::new(Status::default())),
            task: tokio::spawn(std::future::pending()),
        };
        // Off-session: the feed is not live.
        publisher
            .observe(positions(0), Some((now, 20261203)), 20261203, false, manual)
            .unwrap();
        let sent = rx.borrow_and_update().clone().unwrap();
        assert_eq!(sent.live_ready, sendable, "manual={manual}");
        assert!(sent.positions == positions(0));
    }
}
