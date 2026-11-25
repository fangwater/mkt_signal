use std::time::Duration;

use anyhow::{ensure, Result};
use iceoryx2::{port::port_identifiers::UniquePublisherId, prelude::*, service::ipc};
use order_common::TradingVenue;
use runtime_common::time_util::get_timestamp_us;
use serde_json::{json, Value};
use viz_common::cqg_exec::{
    FundsState, PositionState, Snapshot, StreamState, CHANNEL, STALE_AFTER_MS,
};

use crate::server::WsHub;

struct Relay {
    hub: WsHub,
    namespace: String,
    venue: TradingVenue,
    account_id: i32,
    latest: Option<Snapshot>,
    stale: bool,
}

impl Relay {
    fn new(hub: WsHub, namespace: &str, venue: TradingVenue, account_id: i32) -> Self {
        let relay = Self {
            hub,
            namespace: namespace.to_owned(),
            venue,
            account_id,
            latest: None,
            stale: true,
        };
        relay.emit("waiting_for_source");
        relay
    }

    fn accept(&mut self, frame: Snapshot, now: i64) -> Result<()> {
        let source = &frame.source;
        ensure!(
            source.account_id == self.account_id && source.venue == self.venue.data_pub_slug(),
            "CQG observation account or venue mismatch"
        );
        ensure!(
            is_fresh(source.observed_us, now),
            "CQG observation timestamp outside freshness window"
        );
        if let Some(last) = &self.latest {
            ensure!(
                source.publisher_epoch >= last.source.publisher_epoch
                    && source.observed_us >= last.source.observed_us
                    && (source.publisher_epoch != last.source.publisher_epoch
                        || source.sequence > last.source.sequence),
                "CQG observation sequence, time or epoch regressed"
            );
        }
        self.latest = Some(frame);
        self.stale = false;
        self.emit("live");
        Ok(())
    }

    fn check_source(&mut self, origin_live: bool, now: i64) {
        if let Some(last) = &self.latest {
            if !self.stale && (!origin_live || !is_fresh(last.source.observed_us, now)) {
                self.stale = true;
                self.emit("stale");
            }
        }
    }

    fn emit(&self, source_state: &str) {
        let entry = self
            .latest
            .as_ref()
            .map(|frame| display_entry(frame, self.stale));
        self.hub.broadcast_cqg(json!({
            "type": CHANNEL,
            "namespace": self.namespace,
            "venue": self.venue.data_pub_slug(),
            "source_state": source_state,
            "stale_after_ms": STALE_AFTER_MS,
            "ts_ms": self.latest.as_ref().map(|last| last.state.ts_ms),
            "entry": entry,
        }));
    }
}

fn is_fresh(observed: i64, now: i64) -> bool {
    (0..=(STALE_AFTER_MS as i64 * 1000)).contains(&now.saturating_sub(observed))
}

fn display_entry(frame: &Snapshot, stale: bool) -> Value {
    // Every frame reaches here through Snapshot::from_bytes.
    let state = frame.state.cqg.as_ref().expect("validated CQG state");
    let risk = frame.risk.cqg.as_ref().expect("validated CQG risk");
    let mut state_json = json!(state);
    state_json["orders_stream"]["generation"] = json!(state.orders_stream.generation.to_string());
    state_json["positions_stream"]["generation"] =
        json!(state.positions_stream.generation.to_string());
    if stale {
        state_json["orders_stream"]["state"] = json!(StreamState::Stale);
        state_json["positions_stream"]["state"] = json!(StreamState::Stale);
    }
    if let Some(rows) = state_json["contracts"].as_array_mut() {
        for (row, contract) in rows.iter_mut().zip(&state.contracts) {
            if let Some(market) = &contract.market {
                row["market"]["epoch"] = json!(market.epoch.to_string());
                row["market"]["generation"] = json!(market.generation.to_string());
                row["market"]["rules_generation"] = json!(market.rules_generation.to_string());
                if stale {
                    row["market"]["bbo_usable"] = json!(false);
                }
            }
            if stale {
                row["position"] = json!({"state": PositionState::Stale, "net_contracts": null, "observed_us": null});
            }
        }
    }

    let mut risk_json = json!(risk);
    let usd = (!stale).then_some(risk.usd_notionals.as_ref()).flatten();
    if stale {
        risk_json["funds_state"] = json!(FundsState::Stale);
        risk_json["funds_fields"] = json!({});
        risk_json["usd_purchasing_power"] = Value::Null;
        risk_json["usd_notionals"] = Value::Null;
    }
    // AccountSummaryStatus has purchasing power but no current account equity.
    risk_json["equity_usdt"] = Value::Null;
    risk_json["leverage"] = Value::Null;
    risk_json["long_notional_usdt"] = json!(usd.map(|u| u.long));
    risk_json["short_notional_usdt"] = json!(usd.map(|u| u.short));
    risk_json["net_notional_usdt"] = json!(usd.map(|u| u.long - u.short));
    risk_json["gross_notional_usdt"] = json!(usd.map(|u| u.long + u.short));
    json!({
        "observed_us": frame.source.observed_us,
        "publisher_epoch": frame.source.publisher_epoch.to_string(),
        "sequence": frame.source.sequence.to_string(),
        "state": state_json,
        "risk": risk_json,
    })
}

pub(crate) fn spawn(
    hub: WsHub,
    namespace: &str,
    venue: TradingVenue,
    account_id: i32,
) -> Result<()> {
    let name = ServiceName::new(&format!("{namespace}/viz_pubs/{CHANNEL}"))?;
    let mut relay = Relay::new(hub, namespace, venue, account_id);
    tokio::task::spawn_local(async move {
        let result = async {
            let node = NodeBuilder::new().create::<ipc::Service>()?;
            subscribe(&node, &name, &mut relay).await
        }
        .await;
        if let Err(error) = result {
            relay.check_source(false, get_timestamp_us());
            log::warn!("CQG observation listener {name} stopped: {error:#}");
        }
    });
    Ok(())
}

async fn subscribe(node: &Node<ipc::Service>, name: &ServiceName, relay: &mut Relay) -> Result<()> {
    let mut accepted_origin = None;
    loop {
        let Ok(service) = node
            .service_builder(name)
            .publish_subscribe::<[u8]>()
            .open()
        else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        let subscriber = match service.subscriber_builder().create() {
            Ok(subscriber) => subscriber,
            Err(error) => {
                relay.check_source(false, get_timestamp_us());
                log::warn!("CQG observation subscriber setup failed: {error}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        loop {
            let mut publishers = Vec::with_capacity(1);
            service.dynamic_config().list_publishers(|publisher| {
                publishers.push(publisher.publisher_id);
                CallbackProgression::Continue
            });
            let origin_live = |origin: UniquePublisherId| publishers.contains(&origin);
            if publishers.is_empty() {
                relay.check_source(false, get_timestamp_us());
                break;
            }
            for _ in 0..8 {
                let sample = match subscriber.receive() {
                    Ok(Some(sample)) => sample,
                    Ok(None) => break,
                    Err(error) => {
                        log::warn!("CQG observation receive failed: {error}");
                        relay.check_source(false, get_timestamp_us());
                        break;
                    }
                };
                if !origin_live(sample.origin()) {
                    continue;
                }
                let result = Snapshot::from_bytes(sample.payload())
                    .and_then(|frame| relay.accept(frame, get_timestamp_us()));
                match result {
                    Ok(()) => accepted_origin = Some(sample.origin()),
                    Err(error) => log::debug!("CQG observation discarded: {error:#}"),
                }
            }
            relay.check_source(accepted_origin.is_some_and(origin_live), get_timestamp_us());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::port::update_connections::UpdateConnections;
    use viz_common::{
        cqg_exec::{
            ContractObservation, ContractUnit, CqgExecRisk, CqgExecState, FundField,
            FundFieldState, MarketObservation, Position, Reconciliation, Source, Stream,
            UsdNotionals, MAX_BYTES,
        },
        resample::{ExecAccountRiskResampleEntry, ExecStrategyStateResampleEntry},
    };

    const ACCOUNT: i32 = 42;
    const NOW: i64 = 9_000_000;
    const VENUE: TradingVenue = TradingVenue::CmeFutures;

    fn frame(venue: TradingVenue, account_id: i32, now: i64) -> Snapshot {
        let stream = Stream {
            state: StreamState::Ready,
            generation: u64::MAX,
        };
        let row = |symbol: &str, confirmed: bool| ContractObservation {
            symbol: symbol.into(),
            quote_currency: Some("USD".into()),
            target_contracts: Some("0".into()),
            position: Position {
                state: if confirmed {
                    PositionState::Verified
                } else {
                    PositionState::Unknown
                },
                net_contracts: confirmed.then_some(0),
                observed_us: confirmed.then_some(now),
            },
            strategies: Vec::new(),
            unallocated_contracts: 0,
            strategies_truncated: false,
            orders: Vec::new(),
            orders_truncated: false,
            decision_code: None,
            decision_reason: None,
            decision_us: None,
            place_backoff_ms: 0,
            cancel_backoff_ms: 0,
            reconciliation: Reconciliation::AwaitingPosition,
            market: Some(MarketObservation {
                epoch: 2,
                generation: 3,
                rules_generation: 4,
                actions_known: 15,
                actions_allowed: 15,
                liveness_age_ms: Some(0),
                liveness_deadline_us: Some(now + 1000),
                bbo_usable: true,
            }),
        };
        let slug = venue.data_pub_slug();
        let mut state =
            ExecStrategyStateResampleEntry::from_rows(now / 1000, true, Vec::new()).unwrap();
        state.cqg = Some(CqgExecState {
            quantity_unit: ContractUnit::Contracts,
            orders_stream: stream,
            positions_stream: stream,
            contracts_truncated: false,
            contracts: vec![row("EPH27", true), row("EPZ26", false)],
        });
        Snapshot {
            source: Source {
                venue: slug.into(),
                account_id,
                observed_us: now,
                publisher_epoch: 1,
                sequence: 1,
            },
            state,
            risk: ExecAccountRiskResampleEntry {
                ts_ms: now / 1000,
                venue: slug.into(),
                equity_usdt: 0.0,
                long_notional_usdt: 0.0,
                short_notional_usdt: 0.0,
                net_notional_usdt: 0.0,
                gross_notional_usdt: 0.0,
                leverage: 0.0,
                cqg: Some(CqgExecRisk {
                    funds_state: FundsState::Observed,
                    funds_observed_us: Some(now),
                    funds_currency: Some("EUR".into()),
                    funds_fields: [
                        (
                            6,
                            FundField {
                                state: FundFieldState::Cleared,
                                value: None,
                            },
                        ),
                        (
                            7,
                            FundField {
                                state: FundFieldState::Failed,
                                value: None,
                            },
                        ),
                        (
                            8,
                            FundField {
                                state: FundFieldState::Value,
                                value: Some(0.0),
                            },
                        ),
                    ]
                    .into(),
                    funds_fields_truncated: false,
                    usd_purchasing_power: None,
                    usd_notionals: None,
                }),
            },
        }
    }

    fn decode(message: &str) -> Value {
        serde_json::from_str(message).unwrap()
    }

    fn latest(hub: &WsHub) -> Value {
        let messages = hub.latest_messages();
        assert_eq!(messages.len(), 1);
        decode(&messages[0])
    }

    #[test]
    fn cqg_relay_filters_account_venue_time_and_duplicate_frames() {
        let hub = WsHub::new(4);
        let mut relay = Relay::new(hub.clone(), "fixture", VENUE, ACCOUNT);
        assert!(relay.accept(frame(VENUE, ACCOUNT + 1, NOW), NOW).is_err());
        assert!(relay
            .accept(frame(TradingVenue::ComexFutures, ACCOUNT, NOW), NOW)
            .is_err());
        assert!(relay.accept(frame(VENUE, ACCOUNT, NOW + 1), NOW).is_err());
        assert!(latest(&hub)["entry"].is_null());

        let bound = frame(VENUE, ACCOUNT, NOW);
        relay.accept(bound.clone(), NOW).unwrap();
        assert!(relay.accept(bound, NOW).is_err());
        let mut next = frame(VENUE, ACCOUNT, NOW + 1000);
        next.source.publisher_epoch += 1;
        relay.accept(next, NOW + 1000).unwrap();
        assert_eq!(latest(&hub)["entry"]["publisher_epoch"], "2");
    }

    #[test]
    fn cqg_ws_preserves_funds_states_and_verified_zero_and_replays_stale_frame() {
        let hub = WsHub::new(1);
        let mut relay = Relay::new(hub.clone(), "fixture", VENUE, ACCOUNT);
        let mut slow = hub.tx.subscribe();
        let bound = frame(VENUE, ACCOUNT, NOW);
        relay.accept(bound.clone(), NOW).unwrap();
        let live = latest(&hub);
        assert_eq!(live["source_state"], "live");
        assert!(!live["entry"]
            .as_object()
            .unwrap()
            .contains_key("account_id"));
        let rows = &live["entry"]["state"]["contracts"];
        assert_eq!(rows[0]["position"]["state"], "verified");
        assert_eq!(rows[0]["position"]["net_contracts"], 0);
        assert_eq!(rows[1]["position"]["state"], "unknown");
        assert!(rows[1]["position"]["net_contracts"].is_null());
        let risk = &live["entry"]["risk"];
        assert_eq!(risk["funds_currency"], "EUR");
        assert_eq!(
            risk["funds_fields"]["6"],
            json!({"state":"cleared","value":null})
        );
        assert_eq!(
            risk["funds_fields"]["7"],
            json!({"state":"failed","value":null})
        );
        assert_eq!(
            risk["funds_fields"]["8"],
            json!({"state":"value","value":0.0})
        );
        assert!(risk["usd_purchasing_power"].is_null());

        let mut verified_usd = bound;
        verified_usd.source.sequence += 1;
        verified_usd.state.cqg.as_mut().unwrap().contracts.pop();
        let risk = verified_usd.risk.cqg.as_mut().unwrap();
        risk.funds_currency = Some("USD".into());
        risk.usd_purchasing_power = Some(0.0);
        risk.usd_notionals = Some(UsdNotionals {
            long: 0.0,
            short: 0.0,
        });
        relay.accept(verified_usd, NOW).unwrap();
        assert_eq!(latest(&hub)["entry"]["risk"]["usd_purchasing_power"], 0.0);
        assert_eq!(latest(&hub)["entry"]["risk"]["gross_notional_usdt"], 0.0);

        relay.check_source(true, NOW + STALE_AFTER_MS as i64 * 1000 + 1);
        assert!(matches!(
            slow.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
        ));
        let replay = decode(&hub.replay_cqg(&mut slow).unwrap());
        assert_eq!(replay, latest(&hub));
        assert!(matches!(
            slow.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(replay["source_state"], "stale");
        assert_eq!(
            replay["entry"]["state"]["contracts"][0]["position"]["state"],
            "stale"
        );
        assert!(replay["entry"]["state"]["contracts"][0]["position"]["net_contracts"].is_null());
        assert_eq!(
            replay["entry"]["state"]["contracts"][0]["market"]["bbo_usable"],
            false
        );
        assert_eq!(replay["entry"]["risk"]["funds_state"], "stale");
        assert!(replay["entry"]["risk"]["gross_notional_usdt"].is_null());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cqg_ipc_replays_history_and_invalidates_on_publisher_drop() {
        let dir = tempfile::Builder::new()
            .prefix("cqg-viz-ipc-")
            .tempdir_in(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
            .unwrap();
        let ns = dir.path().file_name().unwrap().to_str().unwrap();
        let mut config = iceoryx2::config::Config::default();
        config.global.set_root_path(
            &iceoryx2::prelude::Path::new(dir.path().as_os_str().as_encoded_bytes()).unwrap(),
        );
        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let name = ServiceName::new(&format!("{ns}/viz_pubs/{CHANNEL}")).unwrap();
        let service = node
            .service_builder(&name)
            .publish_subscribe::<[u8]>()
            .max_publishers(1)
            .max_subscribers(8)
            .subscriber_max_buffer_size(2)
            .history_size(1)
            .enable_safe_overflow(true)
            .create()
            .unwrap();
        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(MAX_BYTES)
            .create()
            .unwrap();
        let bytes = frame(VENUE, ACCOUNT, get_timestamp_us())
            .to_bytes()
            .unwrap();
        publisher
            .loan_slice_uninit(bytes.len())
            .unwrap()
            .write_from_slice(&bytes)
            .send()
            .unwrap();

        let hub = WsHub::new(4);
        let mut relay = Relay::new(hub.clone(), ns, VENUE, ACCOUNT);
        let mut rx = hub.tx.subscribe();
        let observed = async {
            let live = loop {
                // Iceoryx delivers history when the publisher connects the new
                // subscriber. The production publisher does this on its next tick.
                publisher.update_connections().unwrap();
                tokio::select! {
                    message = rx.recv() => break message.unwrap(),
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            };
            let live = decode(&live);
            assert_eq!(live["source_state"], "live");
            assert_eq!(live["entry"]["sequence"], "1");
            assert_eq!(
                live["entry"]["state"]["contracts"][0]["position"]["net_contracts"],
                0
            );
            assert_eq!(live["entry"]["risk"]["funds_currency"], "EUR");
            drop(publisher);
            assert_eq!(decode(&rx.recv().await.unwrap())["source_state"], "stale");
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = subscribe(&node, &name, &mut relay) => panic!("relay exited: {result:?}"),
                _ = observed => {}
            }
        })
        .await
        .unwrap();
    }
}
