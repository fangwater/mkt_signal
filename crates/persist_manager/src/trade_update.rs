use std::sync::Arc;

use anyhow::Result;
use bytes::Buf;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::service::ipc;
use log::{debug, warn};

use crate::iceoryx::{create_record_subscriber, trim_trade_update_payload};
use crate::polling::{PollStats, MAX_DRAIN_PER_CHANNEL};
use crate::storage::RocksDbStore;
use crate::sync::{persist_matched_trade_update, persist_with_outbox};
use persist_common::{TRADE_UPDATE_RECORD_CHANNEL, TRADE_UPDATE_UNMATCHED_RECORD_CHANNEL};

pub(crate) const CF_TRADE_UPDATE: &str = "trade_updates";
pub(crate) const CF_TRADE_UPDATE_UNMATCHED: &str = "trade_updates_unmatched";

pub fn required_column_families() -> &'static [&'static str] {
    &[CF_TRADE_UPDATE, CF_TRADE_UPDATE_UNMATCHED]
}

pub struct TradeUpdatePersistor {
    subscriber: Subscriber<ipc::Service, [u8; crate::runtime_common::SIGNAL_PAYLOAD], ()>,
    store: Arc<RocksDbStore>,
    sync_cqg_trades: bool,
}

impl TradeUpdatePersistor {
    pub fn new(store: Arc<RocksDbStore>, sync_cqg_trades: bool) -> Result<Self> {
        let subscriber = create_record_subscriber(TRADE_UPDATE_RECORD_CHANNEL)?;
        Ok(Self {
            subscriber,
            store,
            sync_cqg_trades,
        })
    }

    pub(crate) fn poll_available(&self) -> PollStats {
        let mut stats = PollStats::default();
        for _ in 0..MAX_DRAIN_PER_CHANNEL {
            match self.subscriber.receive() {
                Ok(Some(sample)) => {
                    stats.record_received();
                    let (payload, cqg) = match trim_trade_update_payload(sample.payload()) {
                        Ok(payload) => payload,
                        Err(err) => {
                            warn!("trade update payload rejected: {err:#}");
                            stats.record_invalid_payload();
                            continue;
                        }
                    };
                    let mut cursor = &payload[..];
                    let ts = cursor.get_i64_le() as u64;
                    let key = format!("{:020}", ts);
                    debug!(
                        "persist trade update: key={} payload_len={}",
                        key,
                        payload.len()
                    );
                    let _ = persist_matched_trade_update(
                        &self.store,
                        key.as_bytes(),
                        payload.as_ref(),
                        ts as i64,
                        self.sync_cqg_trades && cqg,
                    );
                }
                Ok(None) => break,
                Err(err) => {
                    warn!("trade update receive error: {err}");
                    stats.record_error();
                    break;
                }
            }
        }
        stats
    }
}

pub struct TradeUpdateUnmatchedPersistor {
    subscriber: Subscriber<ipc::Service, [u8; crate::runtime_common::SIGNAL_PAYLOAD], ()>,
    store: Arc<RocksDbStore>,
    sync_enabled: bool,
}

impl TradeUpdateUnmatchedPersistor {
    pub fn new(store: Arc<RocksDbStore>, sync_enabled: bool) -> Result<Self> {
        let subscriber = create_record_subscriber(TRADE_UPDATE_UNMATCHED_RECORD_CHANNEL)?;
        Ok(Self {
            subscriber,
            store,
            sync_enabled,
        })
    }

    pub(crate) fn poll_available(&self) -> PollStats {
        let mut stats = PollStats::default();
        for _ in 0..MAX_DRAIN_PER_CHANNEL {
            match self.subscriber.receive() {
                Ok(Some(sample)) => {
                    stats.record_received();
                    let payload = match trim_trade_update_payload(sample.payload()) {
                        Ok((payload, _)) => payload,
                        Err(err) => {
                            warn!("trade update unmatched payload rejected: {err:#}");
                            stats.record_invalid_payload();
                            continue;
                        }
                    };
                    let mut cursor = &payload[..];
                    let ts = cursor.get_i64_le() as u64;
                    let key = format!("{:020}", ts);
                    debug!(
                        "persist trade update unmatched: key={} payload_len={}",
                        key,
                        payload.len()
                    );
                    let _ = persist_with_outbox(
                        &self.store,
                        CF_TRADE_UPDATE_UNMATCHED,
                        key.as_bytes(),
                        payload.as_ref(),
                        ts as i64,
                        self.sync_enabled,
                    );
                }
                Ok(None) => break,
                Err(err) => {
                    warn!("trade update unmatched receive error: {err}");
                    stats.record_error();
                    break;
                }
            }
        }
        stats
    }
}

#[cfg(test)]
mod tests;
