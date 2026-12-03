use super::*;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};

struct Mock {
    requests: Vec<Value>,
    members: BTreeSet<String>,
    fail_first: bool,
}
async fn metadata(State(state): State<Arc<Mutex<Mock>>>) -> Json<Value> {
    Json(
        json!({"source_id":"native-account","strategy_group":"cn-futures-01","revision":7,
        "members":state.lock().unwrap().members,"contracts":["SHFE:sn2611","SHFE:sn2612"]}),
    )
}
async fn receive(
    State(state): State<Arc<Mutex<Mock>>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    assert_eq!(headers["X-CTA-Publish-Token"], "test-secret");
    let mut state = state.lock().unwrap();
    state.requests.push(body.clone());
    if state.fail_first && state.requests.len() == 1 {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":"ack lost after accepting"})),
        );
    }
    (
        StatusCode::OK,
        Json(
            json!({"source_id":"native-account","strategy_group":"cn-futures-01","batch_id":body["batch_id"]}),
        ),
    )
}
fn desired() -> Desired {
    let now = chrono::Utc::now().timestamp_micros();
    let positions = (0..10)
        .map(|i| {
            (
                format!("cn-futures-01-factor_{i:03}-1h"),
                StrategyPosition {
                    decision_ms: now / 1000,
                    targets: BTreeMap::from([(
                        "SHFE:sn2612".into(),
                        if i % 2 == 0 { 1 } else { -1 },
                    )]),
                },
            )
        })
        .collect();
    Desired {
        signature: signature(&positions).unwrap(),
        positions,
        trigger_us: now,
        trading_day: Some(20261118),
        live_ready: true,
        manual: false,
    }
}
async fn server(desired: &Desired, fail_first: bool) -> (String, Arc<Mutex<Mock>>, JoinHandle<()>) {
    let state = Arc::new(Mutex::new(Mock {
        requests: vec![],
        members: desired.positions.keys().cloned().collect(),
        fail_first,
    }));
    let app = Router::new()
        .route(
            "/api/native/sources/native-account/netting/publication",
            get(metadata),
        )
        .route(
            "/api/native/sources/native-account/target-batches",
            post(receive),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/api", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, state, task)
}
fn settings(url: String) -> PublicationConfig {
    PublicationConfig {
        enabled: true,
        manager_url: url,
        source_id: "native-account".into(),
        token_env: "unused_test_env".into(),
        include_trading_day: true,
        per_factor_intervals: BTreeSet::from(["1h".into()]),
        retire_hourly_factor_members: false,
        products: None,
        manager_login: None,
    }
}

#[tokio::test]
async fn ten_factors_are_one_request_with_each_strategys_own_contracts() {
    let desired = desired();
    let (url, state, task) = server(&desired, false).await;
    let temp = tempfile::tempdir().unwrap();
    let mut client = Client::with_token(
        &settings(url),
        "cn-futures-01".into(),
        temp.path().join("outbox.json"),
        "test-secret",
    )
    .unwrap();
    client.prepare(&desired).await.unwrap();
    assert!(client.deliver().await.unwrap().is_some());
    let state = state.lock().unwrap();
    assert_eq!(state.requests.len(), 1);
    let request = &state.requests[0];
    assert_eq!(request["strategies"].as_object().unwrap().len(), 10);
    assert!(request["strategies"].get("cn-futures-01-1h").is_none());
    assert_eq!(request["signal_times"].as_object().unwrap().len(), 10);
    assert_eq!(request["expected_revision"], 7);
    assert_eq!(request["trading_day"], "20261118");
    // Manager admits any contract; a contract a strategy omits targets zero.
    for value in request["strategies"].as_object().unwrap().values() {
        assert!(value.get("SHFE:sn2611").is_none());
    }
    assert_eq!(
        request["strategies"]
            .as_object()
            .unwrap()
            .values()
            .map(|v| v["SHFE:sn2612"].as_i64().unwrap())
            .sum::<i64>(),
        0
    );
    task.abort();
}

#[tokio::test]
async fn lost_ack_retries_the_identical_batch_after_process_restart() {
    let desired = desired();
    let (url, state, task) = server(&desired, true).await;
    let settings = settings(url);
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("outbox.json");
    let mut original = Client::with_token(
        &settings,
        "cn-futures-01".into(),
        path.clone(),
        "test-secret",
    )
    .unwrap();
    original.prepare(&desired).await.unwrap();
    assert!(original.deliver().await.is_err());
    drop(original);
    assert!(!std::fs::read_to_string(&path)
        .unwrap()
        .contains("test-secret"));
    let mut restarted =
        Client::with_token(&settings, "cn-futures-01".into(), path, "test-secret").unwrap();
    assert!(restarted
        .check_pending_members(desired.positions.keys())
        .is_ok());
    let new_roster = BTreeSet::from(["cn-futures-01-rb-1h".to_owned()]);
    assert!(restarted.check_pending_members(new_roster.iter()).is_err());
    assert!(restarted.deliver().await.unwrap().is_some());
    assert!(restarted.check_pending_members(new_roster.iter()).is_ok());
    let state = state.lock().unwrap();
    assert_eq!(state.requests.len(), 2);
    assert_eq!(state.requests[0], state.requests[1]);
    task.abort();
}

#[tokio::test]
async fn aggregate_hourly_batch_zeroes_only_retired_members_and_retries_exactly() {
    let old = desired();
    let (url, state, task) = server(&old, true).await;
    let mut settings = settings(url);
    settings.per_factor_intervals.clear();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("outbox.json");
    let mut client = Client::with_token(
        &settings,
        "cn-futures-01".into(),
        path.clone(),
        "test-secret",
    )
    .unwrap();
    let mut aggregate = old.clone();
    let active = "cn-futures-01-1h".to_owned();
    aggregate.positions = BTreeMap::from([(
        active.clone(),
        StrategyPosition {
            targets: BTreeMap::from([("SHFE:sn2612".into(), -1)]),
            decision_ms: old.trigger_us / 1000,
        },
    )]);
    aggregate.signature = signature(&aggregate.positions).unwrap();
    // Not yet bound while it holds lots: nothing is sent, so the bound
    // members are not zeroed in the meantime (that would flatten the book).
    let error = client.prepare(&aggregate).await.unwrap_err();
    assert!(format!("{error:#}").contains("waiting for Manager to bind"));
    assert!(client.outbox.pending.is_none());
    state.lock().unwrap().members.insert(active.clone());
    client.prepare(&aggregate).await.unwrap();
    assert!(client.deliver().await.is_err());
    let mut restarted =
        Client::with_token(&settings, "cn-futures-01".into(), path, "test-secret").unwrap();
    restarted
        .check_pending_members(aggregate.positions.keys())
        .unwrap();
    let old_name = old.positions.keys().next().unwrap();
    let pending = restarted.outbox.pending.as_mut().unwrap();
    pending
        .request
        .strategies
        .get_mut(old_name)
        .unwrap()
        .insert("SHFE:sn2612".into(), 1);
    assert!(restarted
        .check_pending_members(aggregate.positions.keys())
        .is_err());
    let pending = restarted.outbox.pending.as_mut().unwrap();
    pending
        .request
        .strategies
        .get_mut(old_name)
        .unwrap()
        .remove("SHFE:sn2612");
    restarted.deliver().await.unwrap();
    let mut state = state.lock().unwrap();
    assert_eq!(state.requests[0], state.requests[1]);
    let rows = state.requests[1]["strategies"].as_object().unwrap();
    assert_eq!(rows[&active]["SHFE:sn2612"], -1);
    assert!(old
        .positions
        .keys()
        .all(|name| rows[name].as_object().unwrap().is_empty()));
    state.members.insert("unrelated-manual".into());
    drop(state);
    // A bound member this worker has no signal for targets zero.
    restarted.prepare(&aggregate).await.unwrap();
    let rows = &restarted
        .outbox
        .pending
        .as_ref()
        .unwrap()
        .request
        .strategies;
    assert!(rows["unrelated-manual"].is_empty());
    assert_eq!(rows[&active]["SHFE:sn2612"], -1);
    task.abort();
}

#[tokio::test]
async fn members_without_a_signal_target_zero_and_outbox_identity_changes_are_rejected() {
    let desired = desired();
    let (url, state, task) = server(&desired, false).await;
    let settings = settings(url);
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("outbox.json");
    let mut client = Client::with_token(
        &settings,
        "cn-futures-01".into(),
        path.clone(),
        "test-secret",
    )
    .unwrap();
    let mut incomplete = desired.clone();
    let (dropped, _) = incomplete.positions.pop_first().unwrap();
    client.prepare(&incomplete).await.unwrap();
    let pending = client.outbox.pending.take().unwrap();
    assert!(pending.request.strategies[&dropped].is_empty());
    assert_eq!(pending.request.strategies.len(), desired.positions.len());
    assert!(state.lock().unwrap().requests.is_empty());
    let mut extra = desired.clone();
    extra.positions.insert(
        "cn-futures-01-unknown-1h".into(),
        extra.positions.values().next().unwrap().clone(),
    );
    // An unbound member holding lots waits for its binding; flat, it is skipped.
    assert!(client.prepare(&extra).await.is_err());
    for lots in extra
        .positions
        .get_mut("cn-futures-01-unknown-1h")
        .unwrap()
        .targets
        .values_mut()
    {
        *lots = 0;
    }
    client.prepare(&extra).await.unwrap();
    client.outbox.pending = None;
    client.prepare(&desired).await.unwrap();
    assert!(Client::with_token(&settings, "cn-futures-02".into(), path, "test-secret").is_err());
    task.abort();
}

#[tokio::test]
async fn undurable_or_stale_decisions_are_never_sent() {
    let desired = desired();
    let (url, state, task) = server(&desired, false).await;
    let settings = settings(url);
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("blocked");
    let mut client = Client::with_token(
        &settings,
        "cn-futures-01".into(),
        parent.join("outbox.json"),
        "test-secret",
    )
    .unwrap();
    std::fs::write(parent, b"not a directory").unwrap();
    assert!(client.prepare(&desired).await.is_err());
    assert!(client.outbox.pending.is_none());
    assert!(state.lock().unwrap().requests.is_empty());
    let mut expired = desired.clone();
    expired.trigger_us -= 180_000_000;
    assert!(client.prepare(&expired).await.is_err());
    assert!(client.outbox.pending.is_none());
    // An operator's change (a flatten, say) is still sent after a delay.
    let mut durable = Client::with_token(
        &settings,
        "cn-futures-01".into(),
        temp.path().join("outbox.json"),
        "test-secret",
    )
    .unwrap();
    assert!(durable.prepare(&expired).await.is_err());
    let mut manual = expired.clone();
    manual.manual = true;
    durable.prepare(&manual).await.unwrap();
    assert!(durable.outbox.pending.is_some());
    task.abort();
}

#[tokio::test]
async fn an_unbound_member_with_lots_waits_and_a_flat_one_is_skipped() {
    let mut desired = desired();
    let (url, state, task) = server(&desired, false).await;
    let retired = desired.positions.keys().next().unwrap().clone();
    state.lock().unwrap().members.remove(&retired);
    let temp = tempfile::tempdir().unwrap();
    let mut client = Client::with_token(
        &settings(url),
        "cn-futures-01".into(),
        temp.path().join("outbox.json"),
        "test-secret",
    )
    .unwrap();
    assert!(client.prepare(&desired).await.is_err());
    assert!(client.outbox.pending.is_none());
    for lots in desired
        .positions
        .get_mut(&retired)
        .unwrap()
        .targets
        .values_mut()
    {
        *lots = 0;
    }
    client.prepare(&desired).await.unwrap();
    let request = &client.outbox.pending.as_ref().unwrap().request;
    assert_eq!(request.strategies.len(), desired.positions.len() - 1);
    assert!(!request.strategies.contains_key(&retired));
    assert!(!request.signal_times.contains_key(&retired));
    task.abort();
}

#[tokio::test]
async fn a_rolled_contract_publishes_without_manager_registration() {
    let mut desired = desired();
    for position in desired.positions.values_mut() {
        let lots = position.targets.remove("SHFE:sn2612").unwrap();
        position.targets =
            BTreeMap::from([("SHFE:ao2701".into(), 0), ("SHFE:ao2702".into(), lots)]);
    }
    desired.signature = signature(&desired.positions).unwrap();
    // The mock Manager's contract list knows neither AO contract.
    let (url, state, task) = server(&desired, false).await;
    let temp = tempfile::tempdir().unwrap();
    let mut client = Client::with_token(
        &settings(url),
        "cn-futures-01".into(),
        temp.path().join("outbox.json"),
        "test-secret",
    )
    .unwrap();
    client.prepare(&desired).await.unwrap();
    assert!(client.deliver().await.unwrap().is_some());
    let state = state.lock().unwrap();
    for (name, rows) in state.requests[0]["strategies"].as_object().unwrap() {
        let expected = &desired.positions[name].targets;
        assert_eq!(rows["SHFE:ao2701"], 0);
        assert_eq!(rows["SHFE:ao2702"], expected["SHFE:ao2702"]);
        assert_eq!(rows.as_object().unwrap().len(), 2);
    }
    task.abort();
}
