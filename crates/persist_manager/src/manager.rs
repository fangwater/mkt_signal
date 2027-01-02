use std::collections::VecDeque;
use std::sync::Arc;

use anyhow::Result;
use log::info;

use bbo_spread::BboSpreadRuntime;
use cn_native_persist::CnNativePersistor;
use hyperliquid_account_fact::HyperliquidAccountFactPersistor;
use order_queue_position::OrderQueuePositionPersistor;
use order_update::{OrderUpdatePersistor, OrderUpdateUnmatchedPersistor};
use polling::PollStats;
use rapidx_execution::{RapidXExecutionPersistor, RapidXRolePersistor, RapidXStatementPersistor};
use sync::{serve_sync_source, PersistSyncConfig};
use trade_update::{TradeUpdatePersistor, TradeUpdateUnmatchedPersistor};
use uniform_order_persist::{PendingUniformOrder, UniformOrderPersistor};

// 固定配置（需要调整就改这里）
pub const DEFAULT_DB_PATH: &str = "data/persist_manager";
const ROCKSDB_SYNC_WRITES: bool = false; // 异步写入，性能更好
const ROCKSDB_BLOCK_CACHE_BYTES: usize = 64 * 1024 * 1024;
const ROCKSDB_DB_WRITE_BUFFER_BYTES: usize = 128 * 1024 * 1024;
const ROCKSDB_WRITE_BUFFER_BYTES: usize = 16 * 1024 * 1024;
const ROCKSDB_MAX_WRITE_BUFFER_NUMBER: i32 = 2;
// All column families share the WAL. Without a limit, one rarely written family
// keeps weeks of already flushed WAL files alive.
const ROCKSDB_MAX_TOTAL_WAL_BYTES: u64 = 256 * 1024 * 1024;

pub fn required_column_families() -> Vec<&'static str> {
    let mut cf_names: Vec<&'static str> = Vec::new();
    cf_names.extend_from_slice(trade_update::required_column_families());
    cf_names.extend_from_slice(hyperliquid_account_fact::required_column_families());
    cf_names.extend_from_slice(order_update::required_column_families());
    cf_names.extend_from_slice(order_queue_position::required_column_families());
    cf_names.extend_from_slice(rapidx_execution::required_column_families());
    cf_names.extend_from_slice(uniform_order_persist::required_column_families());
    cf_names.extend_from_slice(cn_futures::COLUMN_FAMILIES);
    cf_names
}

pub fn default_tuning() -> RocksDbTuning {
    RocksDbTuning {
        block_cache_bytes: Some(ROCKSDB_BLOCK_CACHE_BYTES),
        write_buffer_size_bytes: Some(ROCKSDB_WRITE_BUFFER_BYTES),
        db_write_buffer_size_bytes: Some(ROCKSDB_DB_WRITE_BUFFER_BYTES),
        max_write_buffer_number: Some(ROCKSDB_MAX_WRITE_BUFFER_NUMBER),
        // Domestic collectors may finish a fixed audit cut after WAL rotation.
        wal_ttl_seconds: cn_futures::tuning().wal_ttl_seconds,
        max_total_wal_bytes: Some(ROCKSDB_MAX_TOTAL_WAL_BYTES),
        ..Default::default()
    }
}

pub struct PersistManager {}

impl Default for PersistManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PersistManager {
    pub fn new() -> Self {
        Self {}
    }

    pub async fn run(self) -> Result<()> {
        let mut cf_names = required_column_families()
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        cf_names.extend(
            sync::sync_column_families()
                .iter()
                .map(|name| (*name).to_string()),
        );
        let tuning = default_tuning();
        let sync_config = PersistSyncConfig::from_env()?;
        let sync_enabled = sync_config.as_ref().is_some_and(PersistSyncConfig::enabled);
        let sync_cqg_trades = sync_enabled
            && sync_config
                .as_ref()
                .is_some_and(|config| config.cqg_trade_updates);

        // Keep retired column families open so schema removals do not make an
        // existing writable database impossible to reopen.
        let store = Arc::new(RocksDbStore::open_with_existing_cfs_and_tuning(
            DEFAULT_DB_PATH,
            &cf_names,
            ROCKSDB_SYNC_WRITES,
            &tuning,
        )?);

        if let Some(config) = sync_config.clone() {
            if let Some(addr) = config.bind_addr {
                let sync_store = store.clone();
                tokio::task::spawn_local(async move {
                    if let Err(err) = serve_sync_source(sync_store, addr, config.source_id).await {
                        log::error!("persist sync source exited: {err:#}");
                    }
                });
            } else if sync_enabled {
                info!("persist sync outbox enabled without source server bind");
            }
        }

        let bbo_runtime = BboSpreadRuntime::start_from_env().await;

        info!("starting trade update persistor");
        let trade_update = TradeUpdatePersistor::new(store.clone(), sync_cqg_trades)?;

        info!("starting trade update unmatched persistor");
        let trade_update_unmatched =
            TradeUpdateUnmatchedPersistor::new(store.clone(), sync_enabled)?;

        info!("starting Hyperliquid account fact persistor");
        let hyperliquid_account_fact =
            HyperliquidAccountFactPersistor::new(store.clone(), sync_enabled)?;
        let rapidx_execution = RapidXExecutionPersistor::new(store.clone(), sync_enabled)?;
        let rapidx_statement = RapidXStatementPersistor::new(store.clone(), sync_enabled)?;
        let rapidx_role = RapidXRolePersistor::new(store.clone(), sync_enabled)?;

        info!("starting order update persistor");
        let order_update = OrderUpdatePersistor::new(store.clone(), sync_enabled)?;

        info!("starting order update unmatched persistor");
        let order_update_unmatched =
            OrderUpdateUnmatchedPersistor::new(store.clone(), sync_enabled)?;

        info!("starting order queue position persistor");
        let order_queue_position = OrderQueuePositionPersistor::new(store.clone(), sync_enabled)?;

        info!("starting domestic native journal persistor");
        let cn_native = CnNativePersistor::new(store.clone())?;

        info!("starting uniform order persistor");
        let uniform_order = if let Some(runtime) = bbo_runtime {
            UniformOrderPersistor::new_with_bbo_spread(
                store.clone(),
                runtime.store,
                runtime.enrich_delay,
                sync_enabled,
            )?
        } else {
            UniformOrderPersistor::new(store.clone(), sync_enabled)?
        };

        tokio::task::spawn_local(async move {
            run_persistors(
                trade_update,
                trade_update_unmatched,
                hyperliquid_account_fact,
                rapidx_execution,
                rapidx_statement,
                rapidx_role,
                order_update,
                order_update_unmatched,
                order_queue_position,
                uniform_order,
                cn_native,
            )
            .await;
        });

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("persist_manager shutdown");
                Ok(())
            }
        }
    }
}

async fn run_persistors(
    trade_update: TradeUpdatePersistor,
    trade_update_unmatched: TradeUpdateUnmatchedPersistor,
    mut hyperliquid_account_fact: HyperliquidAccountFactPersistor,
    rapidx_execution: RapidXExecutionPersistor,
    rapidx_statement: RapidXStatementPersistor,
    rapidx_role: RapidXRolePersistor,
    order_update: OrderUpdatePersistor,
    order_update_unmatched: OrderUpdateUnmatchedPersistor,
    order_queue_position: OrderQueuePositionPersistor,
    uniform_order: UniformOrderPersistor,
    mut cn_native: CnNativePersistor,
) {
    info!(
        "persistors polling unified: max_drain_per_channel={} idle_sleep_ms={}",
        polling::MAX_DRAIN_PER_CHANNEL,
        polling::idle_sleep().as_millis()
    );
    let mut uniform_pending: VecDeque<PendingUniformOrder> = VecDeque::new();
    let mut invalid_payloads = 0usize;
    let mut next_projection_report = std::time::Instant::now();
    let mut reported_pending = false;
    let mut projection_errors = 0_u64;

    loop {
        let mut stats = PollStats::default();
        stats.merge(trade_update.poll_available());
        stats.merge(trade_update_unmatched.poll_available());
        stats.merge(hyperliquid_account_fact.poll_available());
        stats.merge(rapidx_execution.poll_available());
        stats.merge(rapidx_statement.poll_available());
        stats.merge(rapidx_role.poll_available());
        stats.merge(order_update.poll_available());
        stats.merge(order_update_unmatched.poll_available());
        stats.merge(order_queue_position.poll_available());
        stats.merge(uniform_order.poll_available(&mut uniform_pending));
        stats.merge(cn_native.poll_available());
        if let Err(error) = uniform_order.poll_normalized() {
            projection_errors = projection_errors.saturating_add(1);
            if projection_errors == 1 {
                log::error!("RapidX uniform projection failed: {error:#}");
            }
        }
        let now = std::time::Instant::now();
        if now >= next_projection_report {
            next_projection_report = now + std::time::Duration::from_secs(60);
            if projection_errors > 1 {
                log::error!(
                    "RapidX uniform projection errors in the last minute: {projection_errors}"
                );
            }
            projection_errors = 0;
            match uniform_order.pending_projections() {
                Ok(0) => {
                    if reported_pending {
                        info!("RapidX uniform projection backlog cleared");
                        reported_pending = false;
                    }
                }
                Ok(count) => {
                    log::warn!("RapidX uniform projection pending orders={count}");
                    reported_pending = true;
                }
                Err(error) => log::error!("RapidX uniform pending count unavailable: {error:#}"),
            }
        }
        if stats.invalid_payloads != 0 {
            invalid_payloads += stats.invalid_payloads;
            log::warn!(
                "rejected {} invalid persistence IPC payloads, total={invalid_payloads}",
                stats.invalid_payloads
            );
        }

        if stats.receive_error {
            tokio::time::sleep(polling::receive_error_sleep()).await;
        } else if stats.received == 0 {
            tokio::time::sleep(uniform_order_persist::next_idle_sleep(&uniform_pending)).await;
        } else {
            tokio::task::yield_now().await;
        }
    }
}
