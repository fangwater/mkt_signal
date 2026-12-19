//! Reconcile one or two explicitly reviewed native OKX terminal reports.
//! Each execution needs a matching NEW. An explicit unassigned review uses
//! a raw NEW only when the entire uniform history has no record for that client.
//! Dry-run by default. Apply offline with a fresh checkpoint and plan digest.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use persist_common::{
    native_codec::{decode_trade_update, TradeUpdateRecord},
    paced,
    uniform_fill::{decode, encode, StoredUniformOrder},
    FillLiquidity,
};
use rocksdb::{
    checkpoint::Checkpoint, Direction, IteratorMode, Options, WriteBatch, WriteOptions, DB,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long, requires = "backup")]
    apply_plan: Option<String>,
    #[arg(long, requires = "apply_plan")]
    backup: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Review {
    source_id: String,
    identity: String,
    fills: Vec<Fact>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fact {
    /// A uniform NEW by default. Only the explicit unassigned mode accepts
    /// an order_updates_unmatched key and the signed order creation time.
    new_key: String,
    #[serde(default)]
    unassigned_created_us: Option<i64>,
    trade_key: String,
    client: i64,
    order: i64,
    trade_id: String,
    symbol: String,
    side: u8,
    quantity: f64,
    price: f64,
    maker: bool,
    fill_us: i64,
}
fn validate_trade(t: &TradeUpdateRecord, f: &Fact) -> Result<()> {
    ensure!(
        t.extension.is_none()
            && t.client_order_id == f.client
            && f.client > 0
            && t.order_id == f.order
            && f.order > 0,
        "trade identity mismatch"
    );
    ensure!(
        t.venue == 3
            && t.symbol == f.symbol
            && f.symbol.ends_with("USDT")
            && t.side == f.side
            && matches!(f.side, 1 | 2),
        "market mismatch"
    );
    ensure!(
        f.price.is_finite()
            && f.price > 0.
            && t.price == f.price
            && t.is_maker == f.maker
            && f.quantity.is_finite()
            && f.quantity > 0.
            && t.cumulative_filled_quantity == f.quantity,
        "execution mismatch"
    );
    ensure!(
        t.order_status == Some(order_common::OrderStatus::Filled as u8)
            && t.trade_time == f.fill_us
            && t.recv_ts_us > 0,
        "not a verified terminal trade"
    );
    Ok(())
}
fn terminal(
    mut original: StoredUniformOrder,
    t: &TradeUpdateRecord,
    f: &Fact,
) -> Result<StoredUniformOrder> {
    validate_trade(t, f)?;
    let r = &mut original.record;
    ensure!(
        f.unassigned_created_us.is_none()
            && original.provenance.is_none()
            && r.extension.is_none()
            && r.status == 1
            && r.amount_update == 0.
            && r.client_order_id == f.client
            && r.venue == 3
            && r.symbol == f.symbol.as_bytes()
            && r.side == f.side
            && r.amount_init == f.quantity
            && f.fill_us >= r.create_ts
            && r.create_ts > 0,
        "invalid uniform NEW"
    );
    if r.from_key.starts_with(paced::PREFIX) {
        let plan = paced::Partition::parse(&r.from_key)?;
        ensure!(plan.key()? == r.from_key, "nonempty original fill");
        r.from_key = plan.fill_key(0, plan.total())?;
        r.from_key_len = r.from_key.len().try_into()?;
    } else {
        ensure!(
            r.from_key
                .strip_prefix(b"batch_exec:")
                .is_some_and(|s| !s.is_empty() && s != b"SYSTEM_POSITION_CLOSE"),
            "no frozen owner"
        );
    }
    r.status = order_common::OrderStatus::Filled.to_u8();
    r.amount_update = t.cumulative_filled_quantity;
    r.price = t.price;
    r.fill_liquidity = if t.is_maker {
        FillLiquidity::Maker
    } else {
        FillLiquidity::Taker
    };
    r.update_ts = t.trade_time;
    r.local_ts = t.recv_ts_us;
    original.received_at_us = t.recv_ts_us;
    original.role_present = true;
    original.bbo_spread.clear();
    Ok(original)
}
/// Match the complete native OKX limit NEW layout. Reject even a different
/// optional client string, TIF, partial quantity, execution type or extension.
fn expected_new(f: &Fact, created: i64) -> Result<Vec<u8>> {
    use bytes::BufMut;
    let mut raw = Vec::new();
    raw.put_i64_le(key(&f.new_key)?);
    raw.put_i64_le(created);
    raw.put_u32_le(f.symbol.len().try_into()?);
    raw.extend_from_slice(f.symbol.as_bytes());
    raw.put_i64_le(f.order);
    raw.put_i64_le(f.client);
    raw.put_u8(0); // numeric client only
    raw.put_u8(f.side);
    raw.put_u8(order_common::OrderType::Limit.to_u8());
    raw.put_u8(0); // GTC
    raw.put_f64_le(f.price);
    raw.put_f64_le(f.quantity);
    raw.put_f64_le(0.);
    for _ in 0..2 {
        // native status and execution type, both NEW
        raw.put_u8(0);
        raw.put_u32_le(3);
        raw.extend_from_slice(b"NEW");
    }
    raw.put_u8(3); // OKX perpetual
    Ok(raw)
}

fn unassigned(raw: &[u8], t: &TradeUpdateRecord, f: &Fact) -> Result<StoredUniformOrder> {
    let created = f
        .unassigned_created_us
        .context("missing explicit unassigned review")?;
    ensure!(
        created > 0 && created <= f.fill_us && f.maker && raw == expected_new(f, created)?,
        "unexpected raw NEW"
    );
    validate_trade(t, f)?;
    let from = b"external_account_fill:okx_unassigned".to_vec();
    Ok(StoredUniformOrder {
        received_at_us: t.recv_ts_us,
        record: persist_common::UnifiedOrderRecord {
            symbol_len: f.symbol.len().try_into()?,
            symbol: f.symbol.as_bytes().to_vec(),
            create_ts: created,
            update_ts: t.trade_time,
            signal_ts: 0,
            submit_ts: 0,
            local_ts: t.recv_ts_us,
            mkt_ts: 0,
            client_order_id: t.client_order_id,
            venue: t.venue,
            ttype: order_common::OrderType::Limit.to_u8(),
            side: t.side,
            price: t.price,
            price_offset: 0.,
            amount_init: f.quantity,
            amount_update: t.cumulative_filled_quantity,
            status: order_common::OrderStatus::Filled.to_u8(),
            from_key_len: from.len().try_into()?,
            from_key: from,
            signal_bbo: None,
            fill_liquidity: FillLiquidity::Maker,
            extension: None,
        },
        bbo_spread: String::new(),
        provenance: None,
        role_present: true,
    })
}

const CF: &str = "uniform_orders";
fn key(k: &str) -> Result<i64> {
    ensure!(
        k.len() == 20 && k.bytes().all(|b| b.is_ascii_digit()),
        "invalid key"
    );
    Ok(k.parse()?)
}
fn plan(db: &DB, review: &Review, manifest: &[u8]) -> Result<(String, Vec<Vec<u8>>)> {
    let u = db.cf_handle(CF).context("missing uniform orders")?;
    let raw = db
        .cf_handle("trade_updates_unmatched")
        .context("missing unmatched trades")?;
    ensure!(
        (1..=2).contains(&review.fills.len()) && db.get(b"rapidx_uniform")?.is_none(),
        "not a small native review"
    );
    for cf in ["sync_meta", "sync_outbox"] {
        if let Some(h) = db.cf_handle(cf) {
            ensure!(
                db.iterator_cf(h, IteratorMode::Start)
                    .next()
                    .transpose()?
                    .is_none(),
                "replication history present"
            );
        }
    }
    let mut ids = BTreeSet::new();
    let mut orders = BTreeSet::new();
    let mut trades = BTreeSet::new();
    let mut h = Sha256::new();
    h.update(manifest);
    let mut values = vec![];
    let unowned = review
        .fills
        .iter()
        .any(|f| f.unassigned_created_us.is_some());
    ensure!(
        !unowned || review.fills.len() == 1,
        "unassigned review must be isolated"
    );
    let mut first = i64::MAX;
    for f in &review.fills {
        ensure!(
            ids.insert(f.client)
                && orders.insert(f.order)
                && f.trade_id.parse::<u64>()? > 0
                && trades.insert((&f.symbol, &f.trade_id)),
            "duplicate identity"
        );
        let start = key(&f.new_key)?;
        ensure!(
            start > 0 && key(&f.trade_key)? >= start,
            "invalid chronology"
        );
        first = first.min(start);
        let new_cf = if unowned {
            db.cf_handle("order_updates_unmatched")
                .context("missing unmatched orders")?
        } else {
            u
        };
        let a = db.get_cf(new_cf, &f.new_key)?.context("missing NEW")?;
        let b = db.get_cf(raw, &f.trade_key)?.context("missing trade")?;
        let t = decode_trade_update(&b)?;
        ensure!(t.recv_ts_us == key(&f.trade_key)?, "trade key mismatch");
        let filled = if unowned {
            unassigned(&a, &t, f)?
        } else {
            let original = decode(&a)?;
            ensure!(original.received_at_us == start, "NEW key mismatch");
            terminal(original, &t, f)?
        };
        let value = encode(&filled)?.to_vec();
        h.update(Sha256::digest(a));
        h.update(Sha256::digest(b));
        h.update(Sha256::digest(&value));
        values.push(value);
    }
    // A late replay, another partial fill, or any second lifecycle row invalidates the plan.
    let mut seen = BTreeSet::new();
    let lo = format!("{:020}", first.saturating_sub(60_000_000).max(0));
    let scan = if unowned {
        IteratorMode::Start
    } else {
        IteratorMode::From(lo.as_bytes(), Direction::Forward)
    };
    for item in db.iterator_cf(u, scan) {
        let (k, v) = item?;
        let id = decode(&v)?.record.client_order_id;
        if ids.contains(&id) {
            ensure!(
                !unowned
                    && seen.insert(id)
                    && review
                        .fills
                        .iter()
                        .any(|f| f.client == id && f.new_key.as_bytes() == k.as_ref()),
                "additional uniform event for {id}"
            );
        }
    }
    ensure!(unowned || seen == ids, "missing original");
    Ok((hex::encode(h.finalize()), values))
}
fn offline(root: &Path) -> Result<()> {
    for entry in fs::read_dir("/proc")? {
        let p = entry?.path();
        if let Ok(exe) = fs::read_link(p.join("exe")) {
            ensure!(
                !(exe.parent() == Some(root)
                    && matches!(
                        exe.file_name().and_then(|s| s.to_str()),
                        Some("exec-pre-trade" | "persist_manager")
                    )),
                "execution or persistence still active"
            );
        }
    }
    Ok(())
}
fn main() -> Result<()> {
    let a = Args::parse();
    let data = fs::read(a.manifest)?;
    let review: Review = serde_json::from_slice(&data)?;
    let root = std::env::current_dir()?;
    ensure!(
        root.file_name().and_then(|s| s.to_str()) == Some(&review.source_id)
            && review.source_id.starts_with("okex_exec_"),
        "wrong source"
    );
    let path = root.join("data/persist_manager");
    ensure!(
        fs::canonicalize(&path)? == path
            && fs::read_to_string(path.join("IDENTITY"))?.trim() == review.identity,
        "wrong database"
    );
    let mut opts = Options::default();
    opts.set_max_open_files(128);
    let cfs = DB::list_cf(&opts, &path)?;
    let db = if a.apply_plan.is_some() {
        offline(&root)?;
        DB::open_cf(&opts, &path, &cfs)?
    } else {
        DB::open_cf_for_read_only(&opts, &path, &cfs, false)?
    };
    let (hash, rows) = plan(&db, &review, &data)?;
    println!(
        "review {} records={} plan={hash}",
        review.source_id,
        rows.len()
    );
    let Some(expected) = a.apply_plan else {
        return Ok(());
    };
    ensure!(hash == expected, "changed plan");
    let backup = a.backup.context("checkpoint required")?;
    ensure!(
        backup.is_absolute()
            && !backup.exists()
            && !backup.starts_with(&root)
            && backup
                .parent()
                .and_then(|p| p.canonicalize().ok())
                .as_deref()
                == backup.parent(),
        "invalid backup"
    );
    Checkpoint::new(&db)?.create_checkpoint(&backup)?;
    let identity = backup.join("IDENTITY");
    if !identity.exists() {
        let mut f = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&identity)?;
        f.write_all(&fs::read(path.join("IDENTITY"))?)?;
        f.sync_all()?;
    }
    ensure!(
        fs::read_to_string(identity)?.trim() == review.identity,
        "checkpoint identity mismatch"
    );
    fs::File::open(&backup)?.sync_all()?;
    {
        let copy = DB::open_cf_for_read_only(&opts, &backup, &cfs, false)?;
        ensure!(
            plan(&copy, &review, &data)? == (hash, rows.clone()),
            "checkpoint mismatch"
        );
    }
    offline(&root)?;
    let u = db.cf_handle(CF).context("uniform")?;
    let last = db
        .iterator_cf(u, IteratorMode::End)
        .next()
        .context("empty uniform")??
        .0;
    let first = key(std::str::from_utf8(&last)?)?
        .checked_add(1)
        .context("timestamp overflow")?
        .max(chrono::Utc::now().timestamp_micros());
    let mut batch = WriteBatch::default();
    for (i, row) in rows.iter().enumerate() {
        let k = format!("{:020}", first + i as i64);
        ensure!(db.get_cf(u, &k)?.is_none(), "key conflict");
        batch.put_cf(u, k, row);
    }
    let mut options = WriteOptions::default();
    options.set_sync(true);
    db.write_opt(batch, &options)?;
    for (i, row) in rows.iter().enumerate() {
        let k = format!("{:020}", first + i as i64);
        ensure!(db.get_cf(u, &k)?.as_ref() == Some(row), "readback mismatch");
        println!("verified append {k} client={}", review.fills[i].client);
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (StoredUniformOrder, TradeUpdateRecord, Fact) {
        let r = persist_common::UnifiedOrderRecord {
            symbol_len: 7,
            symbol: b"SOLUSDT".to_vec(),
            create_ts: 30,
            update_ts: 35,
            signal_ts: 1,
            submit_ts: 20,
            local_ts: 34,
            mkt_ts: 5,
            client_order_id: 10,
            venue: 3,
            ttype: 1,
            side: 1,
            price: 55.,
            price_offset: 0.,
            amount_init: 1.,
            amount_update: 0.,
            status: 1,
            from_key_len: 12,
            from_key: b"batch_exec:x".to_vec(),
            signal_bbo: None,
            fill_liquidity: FillLiquidity::Unknown,
            extension: None,
        };
        let t = TradeUpdateRecord {
            recv_ts_us: 60,
            event_time: 51,
            trade_time: 50,
            symbol: "SOLUSDT".into(),
            order_id: 20,
            client_order_id: 10,
            side: 1,
            price: 54.,
            is_maker: true,
            venue: 3,
            cumulative_filled_quantity: 1.,
            order_status: Some(2),
            extension: None,
        };
        let f = Fact {
            unassigned_created_us: None,
            new_key: format!("{:020}", 35),
            trade_key: format!("{:020}", 60),
            client: 10,
            order: 20,
            trade_id: "123".into(),
            symbol: t.symbol.clone(),
            side: 1,
            quantity: 1.,
            price: 54.,
            maker: true,
            fill_us: 50,
        };
        (
            StoredUniformOrder {
                received_at_us: 35,
                record: r,
                bbo_spread: String::new(),
                provenance: None,
                role_present: true,
            },
            t,
            f,
        )
    }
    #[test]
    fn raw_pair_requires_explicit_review_and_never_assigns_an_owner() {
        let (a, mut t, mut f) = fixture();
        let mut raw = expected_new(&f, 30).unwrap();
        assert!(unassigned(&raw, &t, &f).is_err());
        f.unassigned_created_us = Some(30);
        assert!(terminal(a, &t, &f).is_err());
        let r = unassigned(&raw, &t, &f).unwrap();
        let decoded = decode(&encode(&r).unwrap()).unwrap();
        assert_eq!(
            decoded.record.from_key,
            b"external_account_fill:okx_unassigned"
        );
        assert_eq!(decoded.record.amount_update, 1.);
        assert_eq!(
            (decoded.record.create_ts, decoded.record.update_ts),
            (30, 50)
        );
        for i in 0..raw.len() {
            raw[i] ^= 1;
            assert!(unassigned(&raw, &t, &f).is_err());
            raw[i] ^= 1;
        }
        t.cumulative_filled_quantity = 0.5;
        assert!(unassigned(&raw, &t, &f).is_err());
    }
    #[test]
    fn preserves_frozen_owners_and_execution_time() {
        let (mut a, t, f) = fixture();
        let x = terminal(a.clone(), &t, &f).unwrap();
        assert_eq!(x.record.from_key, a.record.from_key);
        assert_eq!(
            (x.record.price, x.record.update_ts, x.record.amount_update),
            (54., 50, 1.)
        );
        assert_eq!(x.record.fill_liquidity, FillLiquidity::Maker);
        assert!(terminal(x, &t, &f).is_err());
        let p = paced::Partition(vec![
            paced::Leg("batch_exec:a".into(), 5, 3, 0),
            paced::Leg("batch_exec:b".into(), 8, 7, 0),
        ]);
        a.record.from_key = p.key().unwrap();
        let e = terminal(a, &t, &f).unwrap();
        let decoded = decode(&encode(&e).unwrap()).unwrap();
        assert_eq!(decoded.record.from_key, p.fill_key(0, 10).unwrap());
    }
    #[test]
    fn rejects_changed_identity_partial_and_price() {
        let (a, mut t, f) = fixture();
        t.order_id += 1;
        assert!(terminal(a.clone(), &t, &f).is_err());
        t.order_id -= 1;
        t.price += 1.;
        assert!(terminal(a.clone(), &t, &f).is_err());
        t.price -= 1.;
        t.cumulative_filled_quantity = 0.5;
        assert!(terminal(a.clone(), &t, &f).is_err());
        t.cumulative_filled_quantity = 1.;
        t.is_maker = false;
        assert!(terminal(a.clone(), &t, &f).is_err());
        t.is_maker = true;
        t.order_status = Some(1);
        assert!(terminal(a, &t, &f).is_err());
    }
}
