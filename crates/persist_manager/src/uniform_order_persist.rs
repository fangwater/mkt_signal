use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use bytes::{Buf, Bytes};
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::service::ipc;
use log::{debug, warn};
use tokio::time::Instant;

use crate::bbo_spread::BboSpreadStore;
use crate::iceoryx::{create_record_subscriber, trim_uniform_order_payload};
use crate::polling::{PollStats, MAX_DRAIN_PER_CHANNEL};
use crate::storage::RocksDbStore;
use crate::sync::persist_with_outbox;
use persist_common::native_codec::append_bbo_spread;
use persist_common::UNIFORM_ORDER_RECORD_CHANNEL;

pub(crate) const CF_UNIFORM_ORDER: &str = "uniform_orders";

pub fn required_column_families() -> &'static [&'static str] {
    &[CF_UNIFORM_ORDER]
}

pub struct UniformOrderPersistor {
    subscriber: Subscriber<ipc::Service, [u8; crate::runtime_common::SIGNAL_PAYLOAD], ()>,
    store: Arc<RocksDbStore>,
    bbo_store: Option<Arc<BboSpreadStore>>,
    bbo_enrich_delay: Duration,
    sync_enabled: bool,
}

pub(crate) struct PendingUniformOrder {
    key: String,
    payload: Bytes,
    symbol: String,
    update_ts: i64,
    due_at: Instant,
}

impl UniformOrderPersistor {
    pub fn new(store: Arc<RocksDbStore>, sync_enabled: bool) -> Result<Self> {
        if let Some(marker) = crate::rapidx_uniform::marker(&store)? {
            anyhow::ensure!(
                marker.complete,
                "resume the explicit uniform repair before starting persist_manager"
            );
            anyhow::ensure!(
                !sync_enabled,
                "normalized uniform records require local owner-only persistence"
            );
        }
        let subscriber = create_record_subscriber(UNIFORM_ORDER_RECORD_CHANNEL)?;
        Ok(Self {
            subscriber,
            store,
            bbo_store: None,
            bbo_enrich_delay: Duration::ZERO,
            sync_enabled,
        })
    }

    pub fn new_with_bbo_spread(
        store: Arc<RocksDbStore>,
        bbo_store: Arc<BboSpreadStore>,
        bbo_enrich_delay: Duration,
        sync_enabled: bool,
    ) -> Result<Self> {
        let mut this = Self::new(store, sync_enabled)?;
        this.bbo_store = Some(bbo_store);
        this.bbo_enrich_delay = bbo_enrich_delay;
        Ok(this)
    }

    pub(crate) fn poll_available(&self, pending: &mut VecDeque<PendingUniformOrder>) -> PollStats {
        let mut stats = PollStats::default();
        for _ in 0..MAX_DRAIN_PER_CHANNEL {
            if pending.len() >= 4096 {
                break;
            }
            match self.subscriber.receive() {
                Ok(Some(sample)) => {
                    stats.record_received();
                    let payload = match trim_uniform_order_payload(sample.payload()) {
                        Ok(payload) => payload,
                        Err(err) => {
                            warn!("uniform order payload rejected: {err:#}");
                            // The subscriber received a sample successfully. Drop
                            // that sample and keep draining healthy IPC traffic.
                            stats.record_invalid_payload();
                            continue;
                        }
                    };
                    match PendingUniformOrder::new(payload, self.bbo_enrich_delay) {
                        Ok(Some(order)) => pending.push_back(order),
                        Ok(None) => {}
                        Err(err) => {
                            warn!("uniform order payload decode failed: {err:#}");
                            stats.record_invalid_payload();
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    warn!("uniform order receive error: {err}");
                    stats.record_error();
                    break;
                }
            }
        }

        self.flush_due(pending);
        stats
    }

    fn flush_due(&self, pending: &mut VecDeque<PendingUniformOrder>) {
        let now = Instant::now();
        while matches!(pending.front(), Some(order) if order.due_at <= now) {
            let Some(order) = pending.front() else {
                break;
            };

            let bbo_spread = self
                .bbo_store
                .as_ref()
                .map(|store| store.format_spread_for_symbol(&order.symbol, order.update_ts))
                .unwrap_or_default();
            let payload = match append_bbo_spread(order.payload.clone(), &bbo_spread) {
                Ok(payload) => payload,
                Err(err) => {
                    warn!(
                        "uniform order BBO enrichment failed key={}: {err:#}",
                        order.key
                    );
                    pending.pop_front();
                    continue;
                }
            };
            debug!(
                "persist uniform order: key={} payload_len={} bbo_spread_len={}",
                order.key,
                payload.len(),
                bbo_spread.len()
            );
            let result = crate::rapidx_uniform::persist_lifecycle(
                &self.store,
                order.key.as_bytes(),
                payload.as_ref(),
                self.sync_enabled,
            )
            .and_then(|normalized| {
                if normalized {
                    Ok(())
                } else {
                    persist_with_outbox(
                        &self.store,
                        CF_UNIFORM_ORDER,
                        order.key.as_bytes(),
                        payload.as_ref(),
                        order.update_ts,
                        self.sync_enabled,
                    )
                }
            });
            if let Err(err) = result {
                warn!("persist uniform order failed key={}: {err:#}", order.key);
                break;
            }
            pending.pop_front();
        }
    }

    pub(crate) fn pending_projections(&self) -> Result<u64> {
        Ok(crate::rapidx_uniform::marker(&self.store)?.map_or(0, |m| m.pending_orders))
    }

    pub(crate) fn poll_normalized(&self) -> Result<usize> {
        crate::rapidx_uniform::poll(&self.store)
    }
}

impl PendingUniformOrder {
    fn new(payload: Bytes, delay: Duration) -> Result<Option<Self>> {
        if payload.is_empty() {
            return Ok(None);
        }
        if payload.len() < 8 {
            return Err(anyhow!(
                "uniform order payload too short: {} bytes",
                payload.len()
            ));
        }

        let mut cursor = &payload[..];
        let ts = cursor.get_i64_le() as u64;
        let key = format!("{:020}", ts);
        let (symbol, update_ts) = decode_uniform_order_symbol_update_ts(&payload)?;
        Ok(Some(Self {
            key,
            payload,
            symbol,
            update_ts,
            due_at: Instant::now() + delay,
        }))
    }
}

pub(crate) fn next_idle_sleep(pending: &VecDeque<PendingUniformOrder>) -> Duration {
    let max_sleep = crate::polling::idle_sleep();
    match pending.front() {
        Some(order) => {
            let now = Instant::now();
            if order.due_at <= now {
                Duration::ZERO
            } else {
                (order.due_at - now).min(max_sleep)
            }
        }
        None => max_sleep,
    }
}

fn decode_uniform_order_symbol_update_ts(payload: &[u8]) -> Result<(String, i64)> {
    let mut cursor = Bytes::copy_from_slice(payload);
    skip(&mut cursor, 8, "uniform order recv_ts_us")?;

    if cursor.remaining() < 2 {
        return Err(anyhow!(
            "payload too short to read uniform order symbol_len"
        ));
    }
    let symbol_len = cursor.get_u16_le() as usize;
    if cursor.remaining() < symbol_len {
        return Err(anyhow!(
            "payload too short to read uniform order symbol (need {symbol_len}, have {})",
            cursor.remaining()
        ));
    }
    let symbol = String::from_utf8_lossy(cursor.copy_to_bytes(symbol_len).as_ref()).into_owned();

    skip(&mut cursor, 8, "uniform order create_ts")?;
    if cursor.remaining() < 8 {
        return Err(anyhow!("payload too short to read uniform order update_ts"));
    }
    let update_ts = cursor.get_i64_le();
    Ok((symbol, update_ts))
}

fn skip(cursor: &mut Bytes, len: usize, field: &str) -> Result<()> {
    if cursor.remaining() < len {
        return Err(anyhow!(
            "payload too short to read {field} (need {len}, have {})",
            cursor.remaining()
        ));
    }
    cursor.advance(len);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::prelude::*;

    #[test]
    fn phase_6a_review_invalid_uniform_does_not_mark_receive_error() {
        use crate::runtime_common::SIGNAL_PAYLOAD;
        use persist_common::UNIFORM_ORDER_TAIL_BINARY_LEN;

        let tmp = tempfile::tempdir().unwrap();
        let ipc_dir = tempfile::Builder::new()
            .prefix("cqg-uniform-ipc-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let store = Arc::new(
            RocksDbStore::open(tmp.path().to_str().unwrap(), &[CF_UNIFORM_ORDER], false).unwrap(),
        );
        let mut config = iceoryx2::config::Config::default();
        config
            .global
            .set_root_path(&Path::new(ipc_dir.path().as_os_str().as_encoded_bytes()).unwrap());
        let node = NodeBuilder::new()
            .config(&config)
            .create::<ipc::Service>()
            .unwrap();
        let service = node
            .service_builder(&ServiceName::new("cqg/phase_6a_review/uniform").unwrap())
            .publish_subscribe::<[u8; SIGNAL_PAYLOAD]>()
            .create()
            .unwrap();
        let publisher = service.publisher_builder().create().unwrap();
        let persistor = UniformOrderPersistor {
            subscriber: service.subscriber_builder().create().unwrap(),
            store: store.clone(),
            bbo_store: None,
            bbo_enrich_delay: Duration::ZERO,
            sync_enabled: false,
        };
        let mut good = [0; SIGNAL_PAYLOAD];
        good[..8].copy_from_slice(&1000_i64.to_le_bytes());
        let mut bad = good;
        bad[..8].copy_from_slice(&999_i64.to_le_bytes());
        bad[8 + 2 + 7 * 8 + 3 + 4 * 8 + 1 + 4 + UNIFORM_ORDER_TAIL_BINARY_LEN - 1] = 255;
        publisher.send_copy(bad).unwrap();
        publisher.send_copy(good).unwrap();
        let stats = persistor.poll_available(&mut VecDeque::new());
        assert_eq!(stats.received, 2);
        assert_eq!(stats.invalid_payloads, 1);
        assert!(!stats.receive_error);
        assert!(store
            .get(CF_UNIFORM_ORDER, b"00000000000000000999")
            .unwrap()
            .is_none());
        assert!(store
            .get(CF_UNIFORM_ORDER, b"00000000000000001000")
            .unwrap()
            .is_some());
    }

    #[test]
    fn phase_6a_append_bbo_spread_uses_u16_length_prefix() {
        // Empty symbol and provenance, with the remaining base fields initialized.
        let mut raw = vec![0; 8 + 2 + 7 * 8 + 3 + 4 * 8 + 1 + 4];
        let offset = raw.len();
        let mut tail = persist_common::SignalBbo::encode_optional(None).to_vec();
        tail.push(persist_common::FillLiquidity::Taker as u8);
        raw.extend_from_slice(&tail);
        let payload = Bytes::from(raw);
        let out = append_bbo_spread(payload, "1,2,3").unwrap();
        assert_eq!(u16::from_le_bytes([out[offset], out[offset + 1]]), 5);
        assert_eq!(&out[offset + 2..offset + 7], b"1,2,3");
        assert_eq!(&out[offset + 7..], tail.as_slice());
    }
}
