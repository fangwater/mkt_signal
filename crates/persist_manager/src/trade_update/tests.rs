use super::*;
use bytes::BufMut;
use iceoryx2::prelude::*;
use order_common::{
    cqg_updates::{trade_fact_id, Identity, NativeDetails, NativePrice, NativeQuantity, TradeFact},
    OrderStatus, Side, TradingVenue,
};
use persist_common::{
    native_codec::{
        append_bbo_spread, decode_trade_update, serialize_cqg_trade_update, serialize_uniform_order,
    },
    record_extension::{CqgExtension, CqgRevision, RecordExtension, EXTENSION_MAGIC},
    uniform_fill, FillLiquidity, UnifiedOrderRecord,
};
use polars::prelude::*;
use std::fs::File;

use crate::{
    exporter::{export_cqg_trade_updates_window_to_dir, export_window_to_dir_with_options},
    iceoryx::trim_uniform_order_payload,
    order_update::CF_ORDER_UPDATE_UNMATCHED,
    parquet::UniformOrderExportOptions,
    runtime_common::SIGNAL_PAYLOAD,
    sync::{self, CF_SYNC_OUTBOX},
    uniform_order_persist::CF_UNIFORM_ORDER,
};

fn trade(trans_id: u64, reversal: Option<u64>, reference: Option<u64>, delta: i64) -> TradeFact {
    let identity = Identity {
        account_id: 9,
        venue: TradingVenue::NymexFutures,
        symbol: "CL-Z26".into(),
        public_order_id: 17,
        client_order_id: 23,
        chain_order_id: "CHAIN:000001".into(),
        order_id: "currently active".into(),
        original_cl_id: Some("first client ID".into()),
    };
    let trade_id = "柜台-TX".to_owned();
    let ref_trade_id = reference.map(|_| trade_id.clone());
    TradeFact {
        fact_id: trade_fact_id(&identity, &trade_id, trans_id, reversal),
        trade_id,
        identity,
        received_us: 100,
        event_us: 90,
        trade_us: 80,
        trans_id,
        reversal_trans_id: reversal,
        side: Side::Buy,
        price: -0.25,
        native: NativeDetails {
            order_id: Some("原样 ".repeat(100)),
            exec_order_id: Some("exchange-order".into()),
            orig_cl_order_id: Some("previous client ID".into()),
            cl_order_id: Some("current client ID".into()),
            ref_trans_id: reference,
            ref_trade_id,
            price: Some(NativePrice {
                scaled: -25,
                scale_significand: 1,
                scale_exponent: -2,
            }),
            quantity: Some(NativeQuantity {
                significand: delta.abs() * 100,
                exponent: -2,
            }),
            ..Default::default()
        },
        delta,
        filled: delta.max(0) as u64,
        maker: None,
        commission: None,
    }
}

fn future_extension(fact: &TradeFact) -> (RecordExtension, Vec<u8>) {
    let value = RecordExtension::with_cqg(CqgExtension::from_trade(fact));
    let mut wire = Vec::new();
    value.as_ref().write(&mut wire);
    let body_offset = 5 + 8;
    wire.truncate(wire.len() - 4);
    wire[body_offset + 7] |= 0x80;
    wire.extend_from_slice(b"future bytes\0\xff");
    let new_len = (wire.len() - body_offset) as u64;
    wire[5..body_offset].copy_from_slice(&new_len.to_le_bytes());
    let crc = crc32fast::hash(&wire[body_offset..]);
    wire.put_u32_le(crc);
    let decoded = RecordExtension::read(&mut wire.as_slice())
        .unwrap()
        .unwrap();
    (decoded, wire)
}

fn padded(bytes: &[u8]) -> [u8; SIGNAL_PAYLOAD] {
    let mut sample = [0; SIGNAL_PAYLOAD];
    sample[..bytes.len()].copy_from_slice(bytes);
    sample
}

#[test]
fn phase_6a_cqg_ipc_rocksdb_and_parquet_round_trip() {
    let tmp_dir = tempfile::Builder::new()
        .prefix("cqg-phase-6a-")
        .tempdir_in(std::env::var_os("TMPDIR").expect("TMPDIR must point to the test disk"))
        .unwrap();
    let ipc_dir = tempfile::Builder::new()
        .prefix("cqg-ipc-")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .unwrap();
    let db_dir = tmp_dir.path().join("rocksdb");
    let db_path = db_dir.to_str().unwrap();
    let mut cfs = vec![
        CF_TRADE_UPDATE,
        CF_TRADE_UPDATE_UNMATCHED,
        CF_UNIFORM_ORDER,
        CF_ORDER_UPDATE_UNMATCHED,
    ];
    cfs.extend_from_slice(sync::sync_column_families());
    let store = Arc::new(RocksDbStore::open(db_path, &cfs, true).unwrap());
    let mut config = iceoryx2::config::Config::default();
    config
        .global
        .set_root_path(&Path::new(ipc_dir.path().as_os_str().as_encoded_bytes()).unwrap());
    let node = NodeBuilder::new()
        .config(&config)
        .create::<ipc::Service>()
        .unwrap();
    let service = node
        .service_builder(&ServiceName::new("cqg/phase_6a/trades").unwrap())
        .publish_subscribe::<[u8; SIGNAL_PAYLOAD]>()
        .create()
        .unwrap();
    let publisher = service.publisher_builder().create().unwrap();
    let mut persistor = TradeUpdatePersistor {
        subscriber: service.subscriber_builder().create().unwrap(),
        store: Arc::clone(&store),
        sync_cqg_trades: false,
    };

    let original = trade(40, None, None, 2);
    let first_wire =
        serialize_cqg_trade_update(&original, 999, &CqgExtension::from_trade(&original));
    publisher.send_copy(padded(&first_wire)).unwrap();
    assert_eq!(persistor.poll_available().received, 1);
    assert_eq!(
        store
            .get(CF_TRADE_UPDATE, b"00000000000000000999")
            .unwrap()
            .unwrap(),
        first_wire.as_ref()
    );
    assert!(store
        .scan(CF_SYNC_OUTBOX, None, false, None)
        .unwrap()
        .is_empty());
    persistor.sync_cqg_trades = true;
    let reversal = trade(41, Some(40), Some(40), -2);
    let mut replacement = trade(41, None, Some(40), 3);
    replacement.maker = Some(false);
    replacement.commission = Some(("USD".into(), 1.25));
    let original_fact_id = original.fact_id.clone();
    let mut expected = Vec::new();

    for (index, fact) in [original, reversal, replacement].into_iter().enumerate() {
        let ts = 1000 + index as i64;
        let key = format!("{ts:020}").into_bytes();
        let (extension, raw_extension) = future_extension(&fact);
        let trade_bytes = serialize_cqg_trade_update(&fact, ts, extension.cqg.as_ref().unwrap());
        assert!(trade_bytes.ends_with(&raw_extension));
        assert_eq!(
            u32::from_le_bytes(raw_extension[..4].try_into().unwrap()),
            EXTENSION_MAGIC
        );

        let mut corrupt = padded(&trade_bytes);
        corrupt[0..8].copy_from_slice(&(ts + 100).to_le_bytes());
        corrupt[trade_bytes.len() - 1] ^= 1;
        publisher.send_copy(corrupt).unwrap();
        publisher.send_copy(padded(&trade_bytes)).unwrap();
        let stats = persistor.poll_available();
        assert_eq!(stats.received, 2);
        assert_eq!(stats.invalid_payloads, 1);
        let rejected_key = format!("{:020}", ts + 100);
        assert!(store
            .get(CF_TRADE_UPDATE, rejected_key.as_bytes())
            .unwrap()
            .is_none());

        let mut row = UnifiedOrderRecord {
            symbol_len: 0,
            symbol: fact.identity.symbol.as_bytes().to_vec(),
            create_ts: 20,
            update_ts: fact.event_us,
            signal_ts: 0,
            submit_ts: 0,
            local_ts: fact.received_us,
            mkt_ts: 0,
            client_order_id: fact.identity.client_order_id,
            venue: fact.identity.venue.to_u8(),
            ttype: 0,
            side: fact.side.to_u8(),
            price: fact.price,
            price_offset: 0.0,
            amount_init: 0.0,
            amount_update: fact.delta as f64,
            status: OrderStatus::PartiallyFilled.to_u8(),
            from_key_len: 0,
            from_key: b"batch_exec:alpha".to_vec(),
            signal_bbo: None,
            fill_liquidity: FillLiquidity::from_is_maker(fact.maker),
            extension: Some(extension),
        };
        row.refresh_lengths();
        let wire = serialize_uniform_order(&row, ts, &fact.identity.symbol, 0.0, row.amount_update);
        let trimmed = trim_uniform_order_payload(&padded(&wire)).unwrap();
        assert_eq!(trimmed, wire);
        let stored = append_bbo_spread(trimmed, "1,2,3").unwrap();
        assert!(stored.ends_with(&raw_extension));
        persist_with_outbox(&store, CF_UNIFORM_ORDER, &key, &stored, ts, true).unwrap();
        expected.push((
            key,
            trade_bytes,
            stored,
            hex::encode(raw_extension),
            fact.fact_id,
        ));
    }

    drop(persistor);
    drop(store);
    let store = RocksDbStore::open_read_only(db_path, &cfs).unwrap();
    let outbox = store.scan(CF_SYNC_OUTBOX, None, false, None).unwrap();
    assert_eq!(outbox.len(), 6);
    for (key, trade, uniform, _, fact_id) in &expected {
        assert_eq!(
            store.get(CF_TRADE_UPDATE, key).unwrap().unwrap(),
            trade.as_ref()
        );
        assert_eq!(
            store.get(CF_UNIFORM_ORDER, key).unwrap().unwrap(),
            uniform.as_ref()
        );
        let trade_fact = decode_trade_update(trade)
            .unwrap()
            .extension
            .unwrap()
            .cqg
            .unwrap();
        let row = uniform_fill::decode(uniform).unwrap();
        assert_eq!(uniform_fill::encode(&row).unwrap(), *uniform);
        assert_eq!(row.bbo_spread, "1,2,3");
        assert_eq!(
            row.record.extension.unwrap().cqg.as_ref(),
            Some(&trade_fact)
        );
        assert_eq!(trade_fact.fact_id.as_ref(), Some(fact_id));
        for persisted in [trade, uniform] {
            assert!(outbox.iter().any(|(_, entry)| entry
                .windows(persisted.len())
                .any(|bytes| bytes == persisted.as_ref())));
        }
    }

    let export_dir = tmp_dir.path().join("parquet");
    export_window_to_dir_with_options(
        &store,
        &export_dir,
        1000,
        1002,
        UniformOrderExportOptions::default().with_cqg_columns(),
    )
    .unwrap();
    export_cqg_trade_updates_window_to_dir(db_path, &export_dir, 1000, 1002).unwrap();
    for file in ["trade_updates.parquet", "uniform_orders.parquet"] {
        let df = ParquetReader::new(File::open(export_dir.join(file)).unwrap())
            .finish()
            .unwrap();
        assert_eq!(df.height(), 3);
        let facts = df.column("cqg_fact_id").unwrap().str().unwrap();
        let raw = df.column("cqg_extension_hex").unwrap().str().unwrap();
        for (index, (_, _, _, hex, id)) in expected.iter().enumerate() {
            assert_eq!(facts.get(index), Some(id.as_str()));
            assert_eq!(raw.get(index), Some(hex.as_str()));
        }
        let revision = df.column("cqg_revision").unwrap().u32().unwrap();
        assert_eq!(revision.get(0), Some(CqgRevision::Original as u32));
        assert_eq!(revision.get(1), Some(CqgRevision::Reversal as u32));
        assert_eq!(revision.get(2), Some(CqgRevision::Replacement as u32));
        assert_eq!(
            df.column("cqg_ref_fact_id").unwrap().str().unwrap().get(1),
            Some(original_fact_id.as_str())
        );
        assert_eq!(
            df.column("cqg_ref_fact_id").unwrap().str().unwrap().get(2),
            Some(original_fact_id.as_str())
        );
        assert_eq!(
            df.column("cqg_ref_trans_id").unwrap().u64().unwrap().get(2),
            Some(40)
        );
        assert_eq!(
            df.column("cqg_qty_significand")
                .unwrap()
                .i64()
                .unwrap()
                .get(2),
            Some(300)
        );
        assert_eq!(
            df.column("cqg_qty_exponent").unwrap().i32().unwrap().get(2),
            Some(-2)
        );
        assert_eq!(
            df.column("cqg_scaled_price").unwrap().i64().unwrap().get(1),
            Some(-25)
        );
        let commission = df.column("cqg_fee_amount").unwrap().f64().unwrap();
        assert_eq!(commission.get(1), None);
        assert_eq!(commission.get(2), Some(1.25));
        let currency = df.column("cqg_fee_currency").unwrap().str().unwrap();
        assert_eq!(currency.get(0), None);
        assert_eq!(currency.get(2), Some("USD"));
        let liquidity = df.column("cqg_liquidity").unwrap().u32().unwrap();
        assert_eq!(liquidity.get(0), Some(FillLiquidity::Unknown as u32));
        assert_eq!(liquidity.get(2), Some(FillLiquidity::Taker as u32));
    }
}
