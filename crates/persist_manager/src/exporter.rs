use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use log::info;

use super::order_queue_position::CF_ORDER_QUEUE_POSITION;
use super::order_update::{CF_ORDER_UPDATE, CF_ORDER_UPDATE_UNMATCHED};
use super::parquet::{
    build_parquet_cqg_trade_updates, build_parquet_order_queue_positions,
    build_parquet_order_updates, build_parquet_trade_updates,
    build_parquet_uniform_orders_with_options, RangeFilter, UniformOrderExportOptions,
};
use super::storage::RocksDbStore;
use super::trade_update::{CF_TRADE_UPDATE, CF_TRADE_UPDATE_UNMATCHED};
use super::uniform_order_persist::CF_UNIFORM_ORDER;

fn write_parquet(output_dir: &Path, name: &str, bytes: Vec<u8>) -> Result<()> {
    let path = output_dir.join(name);
    fs::write(&path, &bytes).with_context(|| format!("failed to write {}", path.display()))?;
    info!("exported {} ({} bytes)", path.display(), bytes.len());
    Ok(())
}

pub fn export_all_to_dir(store: &RocksDbStore, output_dir: &Path) -> Result<()> {
    fs::create_dir_all(output_dir)
        .with_context(|| format!("failed to create output_dir {}", output_dir.display()))?;

    let range = RangeFilter::all();

    let entries = store.scan(CF_ORDER_UPDATE, None, false, None)?;
    let parquet = build_parquet_order_updates(entries, &range)?;
    write_parquet(output_dir, "order_updates.parquet", parquet)?;

    let entries = store.scan(CF_ORDER_UPDATE_UNMATCHED, None, false, None)?;
    let parquet = build_parquet_order_updates(entries, &range)?;
    write_parquet(output_dir, "order_updates_unmatched.parquet", parquet)?;

    let entries = store.scan(CF_TRADE_UPDATE, None, false, None)?;
    let parquet = build_parquet_trade_updates(entries, &range)?;
    write_parquet(output_dir, "trade_updates.parquet", parquet)?;

    let entries = store.scan(CF_TRADE_UPDATE_UNMATCHED, None, false, None)?;
    let parquet = build_parquet_trade_updates(entries, &range)?;
    write_parquet(output_dir, "trade_updates_unmatched.parquet", parquet)?;

    if store.has_column_family(CF_ORDER_QUEUE_POSITION) {
        let entries = store.scan(CF_ORDER_QUEUE_POSITION, None, false, None)?;
        let parquet = build_parquet_order_queue_positions(entries, &range)?;
        write_parquet(output_dir, "order_queue_positions.parquet", parquet)?;
    } else {
        info!(
            "optional column family {} not found; skipping order queue position export",
            CF_ORDER_QUEUE_POSITION
        );
    }

    Ok(())
}

pub fn export_window_to_dir(
    store: &RocksDbStore,
    output_dir: &Path,
    start_us: u64,
    end_us: u64,
) -> Result<()> {
    export_window_to_dir_with_options(
        store,
        output_dir,
        start_us,
        end_us,
        UniformOrderExportOptions::default(),
    )
}

pub fn export_window_to_dir_with_options(
    store: &RocksDbStore,
    output_dir: &Path,
    start_us: u64,
    end_us: u64,
    uniform_order_options: UniformOrderExportOptions,
) -> Result<()> {
    fs::create_dir_all(output_dir)
        .with_context(|| format!("failed to create output_dir {}", output_dir.display()))?;

    if end_us < start_us {
        return Ok(());
    }

    let range = RangeFilter::from_bounds(start_us, end_us);
    let start_key = format!("{:020}", start_us);
    let end_exclusive = end_us.saturating_add(1);
    let end_key = format!("{:020}", end_exclusive);

    let entries = store.scan_range(
        CF_ORDER_UPDATE_UNMATCHED,
        start_key.as_bytes(),
        end_key.as_bytes(),
        None,
    )?;
    let parquet = build_parquet_order_updates(entries, &range)?;
    write_parquet(output_dir, "order_updates_unmatched.parquet", parquet)?;

    let entries = store.scan_range(
        CF_TRADE_UPDATE_UNMATCHED,
        start_key.as_bytes(),
        end_key.as_bytes(),
        None,
    )?;
    let parquet = build_parquet_trade_updates(entries, &range)?;
    write_parquet(output_dir, "trade_updates_unmatched.parquet", parquet)?;

    let entries = store.scan_range(
        CF_UNIFORM_ORDER,
        start_key.as_bytes(),
        end_key.as_bytes(),
        None,
    )?;
    let parquet =
        build_parquet_uniform_orders_with_options(entries, &range, uniform_order_options)?;
    write_parquet(output_dir, "uniform_orders.parquet", parquet)?;

    if store.has_column_family(CF_ORDER_QUEUE_POSITION) {
        let entries = store.scan_range(
            CF_ORDER_QUEUE_POSITION,
            start_key.as_bytes(),
            end_key.as_bytes(),
            None,
        )?;
        let parquet = build_parquet_order_queue_positions(entries, &range)?;
        write_parquet(output_dir, "order_queue_positions.parquet", parquet)?;
    } else {
        info!(
            "optional column family {} not found; skipping order queue position export",
            CF_ORDER_QUEUE_POSITION
        );
    }

    Ok(())
}

/// Export raw CQG trades independently of the standard order snapshot.
pub fn export_cqg_trade_updates_window_to_dir(
    db_path: &str,
    output_dir: &Path,
    start_us: u64,
    end_us: u64,
) -> Result<()> {
    if end_us < start_us {
        return Ok(());
    }
    let store = RocksDbStore::open_read_only_with_tuning(
        db_path,
        &[CF_TRADE_UPDATE],
        &crate::default_tuning(),
    )?;
    let entries = store.scan_range(
        CF_TRADE_UPDATE,
        format!("{start_us:020}").as_bytes(),
        format!("{:020}", end_us.saturating_add(1)).as_bytes(),
        None,
    )?;
    let parquet =
        build_parquet_cqg_trade_updates(entries, &RangeFilter::from_bounds(start_us, end_us))?;
    fs::create_dir_all(output_dir)?;
    write_parquet(output_dir, "trade_updates.parquet", parquet)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::test_fixtures;
    use order_common::TradingVenue;
    use polars::prelude::{ParquetReader, SerReader};
    use std::fs::File;

    const STANDARD_SNAPSHOT: [&str; 4] = [
        "order_updates_unmatched.parquet",
        "trade_updates_unmatched.parquet",
        "uniform_orders.parquet",
        "order_queue_positions.parquet",
    ];

    #[test]
    fn phase_6a_review_legacy_trade_exports_match_unpadded_head_layout() {
        let tmp = tempfile::tempdir().unwrap();
        let store = RocksDbStore::open(
            tmp.path().join("db").to_str().unwrap(),
            &[
                CF_ORDER_UPDATE,
                CF_ORDER_UPDATE_UNMATCHED,
                CF_TRADE_UPDATE,
                CF_TRADE_UPDATE_UNMATCHED,
                CF_UNIFORM_ORDER,
                CF_ORDER_QUEUE_POSITION,
            ],
            false,
        )
        .unwrap();
        let (key, plain) = test_fixtures::trade(1000, "BTCUSDT", TradingVenue::BinanceFutures, 1);
        let (_, mut legacy) =
            test_fixtures::trade(1000, "BTCUSDT", TradingVenue::BinanceFutures, 2);
        legacy.extend_from_slice(&[0; 64]);

        let plain_dir = tmp.path().join("plain");
        let padded_dir = tmp.path().join("padded");
        for (dir, value) in [(&plain_dir, plain), (&padded_dir, legacy)] {
            for cf in [CF_TRADE_UPDATE, CF_TRADE_UPDATE_UNMATCHED] {
                store.put(cf, &key, &value).unwrap();
            }
            export_all_to_dir(&store, &dir.join("all")).unwrap();
            export_window_to_dir(&store, &dir.join("window"), 999, 1001).unwrap();
            assert!(!dir.join("all/uniform_orders.parquet").exists());
            assert!(!dir.join("window/trade_updates.parquet").exists());
        }

        for name in ["trade_updates.parquet", "trade_updates_unmatched.parquet"] {
            let path = padded_dir.join("all").join(name);
            assert_eq!(
                fs::read(plain_dir.join("all").join(name)).unwrap(),
                fs::read(&path).unwrap()
            );
            let df = ParquetReader::new(File::open(path).unwrap())
                .finish()
                .unwrap();
            assert_eq!(df.shape(), (1, 13));
            assert_eq!(
                df.column("order_status").unwrap().str().unwrap().get(0),
                Some("FILLED")
            );
        }
        for name in STANDARD_SNAPSHOT {
            assert_eq!(
                fs::read(plain_dir.join("window").join(name)).unwrap(),
                fs::read(padded_dir.join("window").join(name)).unwrap()
            );
        }
    }

    #[test]
    fn phase_6a_review_cqg_export_failure_keeps_standard_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("db");
        let db_path = db_path.to_str().unwrap();
        let store = RocksDbStore::open(
            db_path,
            &[
                CF_ORDER_UPDATE_UNMATCHED,
                CF_TRADE_UPDATE,
                CF_TRADE_UPDATE_UNMATCHED,
                CF_UNIFORM_ORDER,
                CF_ORDER_QUEUE_POSITION,
            ],
            false,
        )
        .unwrap();
        store
            .put(CF_TRADE_UPDATE, b"00000000000000001000", b"invalid base")
            .unwrap();
        let output_dir = tmp.path().join("window");
        export_window_to_dir(&store, &output_dir, 999, 1001).unwrap();
        let snapshot = STANDARD_SNAPSHOT.map(|name| fs::read(output_dir.join(name)).unwrap());

        let error =
            export_cqg_trade_updates_window_to_dir(db_path, &output_dir, 999, 1001).unwrap_err();
        assert!(
            error.to_string().contains("recv_ts_us") || error.to_string().contains("event_time")
        );
        assert_eq!(
            snapshot,
            STANDARD_SNAPSHOT.map(|name| fs::read(output_dir.join(name)).unwrap())
        );
        assert!(!output_dir.join("trade_updates.parquet").exists());

        for (ts, corrupt) in [(1000, true), (1001, false)] {
            let (key, trade) = test_fixtures::cqg_trade(ts, corrupt);
            store.put(CF_TRADE_UPDATE, &key, &trade).unwrap();
        }
        let (key, crypto) = test_fixtures::trade(999, "BTCUSDT", TradingVenue::BinanceFutures, 1);
        store.put(CF_TRADE_UPDATE, &key, &crypto).unwrap();
        export_cqg_trade_updates_window_to_dir(db_path, &output_dir, 999, 1001).unwrap();
        let file = File::open(output_dir.join("trade_updates.parquet")).unwrap();
        let df = ParquetReader::new(file).finish().unwrap();
        assert_eq!(df.height(), 2);
        assert_eq!(
            df.column("symbol").unwrap().str().unwrap().get(0),
            Some("CL-Z26")
        );
        let ids = df.column("cqg_fact_id").unwrap().str().unwrap();
        assert_eq!(ids.get(0), None);
        assert_eq!(ids.get(1), Some("cqg-fact"));
    }
}
