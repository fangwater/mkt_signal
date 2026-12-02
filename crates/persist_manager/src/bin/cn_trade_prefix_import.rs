//! Offline restoration of a reviewed pre-migration trade prefix, using the Exec codec.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use order_common::{OrderStatus, PositionEffect, Side, TradeUpdate, TradingVenue};
use persist_common::{
    cn_futures::{
        store_cf::TRADES, ClientOrderText, Day, Offset, OrderKey, PersistedOrderKey, Venue,
    },
    native_codec,
};
use rocksdb::{checkpoint::Checkpoint, IteratorMode, Options, WriteBatch, WriteOptions, DB};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long)]
    database: PathBuf,
    /// Explicit offline write. Pins the pre-existing trade log to the dry run.
    #[arg(long)]
    apply_digest: Option<String>,
    #[arg(long, requires = "apply_digest")]
    backup: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    database: PathBuf,
    identity_sha256: String,
    successor_us: i64,
    fills: Vec<Receipt>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    received_us: i64,
    trading_day: Day,
    venue: Venue,
    symbol: String,
    side: Side,
    offset: Offset,
    order: OrderKey,
    order_id: i64,
    trade_id: String,
    lots: i32,
    price: f64,
    commission_cny: f64,
}
struct Trade<'a> {
    r: &'a Receipt,
    client: i64,
    text: ClientOrderText,
}
impl TradeUpdate for Trade<'_> {
    fn event_time(&self) -> i64 {
        self.r.received_us
    }
    fn trade_time(&self) -> i64 {
        self.r.received_us
    }
    fn symbol(&self) -> &str {
        &self.r.symbol
    }
    fn order_id(&self) -> i64 {
        self.r.order_id
    }
    fn client_order_id(&self) -> i64 {
        self.client
    }
    fn side(&self) -> Side {
        self.r.side
    }
    fn price(&self) -> f64 {
        self.r.price
    }
    fn is_maker(&self) -> bool {
        false
    }
    fn trading_venue(&self) -> TradingVenue {
        self.r.venue.trading_venue()
    }
    fn cumulative_filled_quantity(&self) -> f64 {
        self.r.lots.into()
    }
    fn order_status(&self) -> Option<OrderStatus> {
        Some(OrderStatus::Filled)
    }
    fn position_effect(&self) -> Option<PositionEffect> {
        Some(self.r.offset.position_effect())
    }
    fn trading_day(&self) -> Option<&str> {
        Some(&self.r.trading_day)
    }
    fn trade_id(&self) -> Option<&str> {
        Some(&self.r.trade_id)
    }
    fn last_filled_quantity(&self) -> Option<f64> {
        Some(self.r.lots.into())
    }
    fn commission(&self) -> Option<f64> {
        Some(self.r.commission_cny)
    }
    fn client_order_text(&self) -> Option<&str> {
        Some(&self.text)
    }
}
fn main() -> Result<()> {
    let args = Args::parse();
    let m: Manifest = serde_json::from_slice(&fs::read(&args.manifest)?)?;
    let path = fs::canonicalize(args.database)?;
    ensure!(
        format!("{:x}", Sha256::digest(fs::read(path.join("IDENTITY"))?)) == m.identity_sha256,
        "unexpected store identity"
    );
    ensure!(!m.fills.is_empty(), "empty manifest");
    let mut wanted = BTreeMap::new();
    let mut identities = BTreeSet::new();
    let mut orders = BTreeSet::new();
    for r in &m.fills {
        ensure!(
            r.received_us > 0
                && r.received_us < m.successor_us
                && r.lots > 0
                && r.price.is_finite()
                && r.price > 0.
                && r.commission_cny.is_finite()
                && r.commission_cny >= 0.
                && r.order_id > 0
                && !r.trade_id.trim().is_empty()
                && !r.order.session.is_empty()
                && !r.order.order_ref.trim().is_empty(),
            "incomplete verified fill"
        );
        let identity = PersistedOrderKey {
            trading_day: r.trading_day,
            venue: r.venue,
            native: r.order,
        };
        let trade = Trade {
            r,
            client: identity.client_order_id(),
            text: identity.client_order_text(),
        };
        ensure!(
            orders.insert(trade.client),
            "only single-fill completed orders are supported"
        );
        ensure!(
            identities.insert((
                trade.trading_venue().to_u8(),
                r.trading_day.to_string(),
                r.trade_id.trim().to_owned()
            )),
            "duplicate trade identity"
        );
        let key = format!("{:020}", r.received_us).into_bytes();
        let payload =
            native_codec::serialize_trade_update(&trade, r.received_us, &r.symbol, r.lots.into());
        ensure!(
            wanted.insert(key, payload).is_none(),
            "duplicate receipt time"
        );
    }
    let opts = Options::default();
    let names = DB::list_cf(&opts, &path)?;
    ensure!(
        names.iter().any(|n| n == TRADES),
        "missing domestic trade log"
    );
    let db = if args.apply_digest.is_some() {
        ensure!(
            path == m.database && args.backup.is_some(),
            "apply requires pinned database and new checkpoint"
        );
        DB::open_cf(&opts, &path, names)?
    } else {
        DB::open_cf_for_read_only(&opts, &path, names, false)?
    };
    let cf = db.cf_handle(TRADES).context("missing trade CF")?;
    let mut digest = Sha256::new();
    let mut found = BTreeSet::new();
    let mut existing = 0usize;
    for item in db.iterator_cf(cf, IteratorMode::Start) {
        let (k, v) = item?;
        let t = native_codec::decode_trade_update(&v)?;
        if let Some(expected) = wanted.get(k.as_ref()) {
            ensure!(
                expected.as_ref() == v.as_ref(),
                "conflicting bytes at historic key"
            );
            found.insert(k.to_vec());
            continue;
        }
        let ext = t.extension.context("missing native trade evidence")?;
        let id = (
            t.venue,
            ext.trading_day.context("missing trading day")?,
            ext.trade_id.context("missing trade ID")?.trim().to_owned(),
        );
        ensure!(
            !identities.contains(&id) && !orders.contains(&t.client_order_id),
            "trade or order already present at a different key"
        );
        ensure!(
            t.recv_ts_us >= m.successor_us
                && k.as_ref() >= format!("{:020}", m.successor_us).as_bytes(),
            "unreviewed pre-migration trade"
        );
        digest.update(&k);
        digest.update((v.len() as u64).to_be_bytes());
        digest.update(&v);
        existing += 1;
    }
    let digest = format!("{:x}", digest.finalize());
    let missing = wanted.len() - found.len();
    if let Some(expected) = args.apply_digest {
        ensure!(expected == digest, "trade log changed since audit");
        if missing > 0 {
            let backup = args.backup.context("missing checkpoint path")?;
            ensure!(
                !backup.exists() && backup.is_absolute(),
                "checkpoint must be new and absolute"
            );
            Checkpoint::new(&db)?.create_checkpoint(backup)?;
            let mut batch = WriteBatch::default();
            for (k, v) in &wanted {
                if !found.contains(k) {
                    batch.put_cf(cf, k, v);
                }
            }
            let mut opt = WriteOptions::default();
            opt.set_sync(true);
            db.write_opt(batch, &opt)?;
            for (k, v) in &wanted {
                ensure!(
                    db.get_cf(cf, k)?.as_deref() == Some(v.as_ref()),
                    "failed readback"
                );
            }
        }
    }
    println!(
        "{}",
        serde_json::json!({"existing":existing,"already_present":found.len(),"missing_before":missing,"existing_digest":digest})
    );
    Ok(())
}
