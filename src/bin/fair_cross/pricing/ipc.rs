//! 不创建行情服务。独立写线程处理序列化，满环立即记损失并使验收失败。
use super::feed::{emit, Engine, Row};
use crate::{mkt_us_sip::msg::UsStockSipMsg, tf_mkt::msg::TfMsg};
use anyhow::{ensure, Context, Result};
use iceoryx2::{port::subscriber::Subscriber, prelude::*};
use runtime_common::time_util::get_timestamp_us;
use std::{
    io::{self, BufWriter, Write},
    thread,
    time::{Duration, Instant},
};

fn open<T: std::fmt::Debug + ZeroCopySend + 'static>(
    service: &str,
    size: usize,
) -> Result<Subscriber<ipc::Service, T, ()>> {
    let node = NodeBuilder::new().create::<ipc::Service>()?;
    let factory = node
        .service_builder(&ServiceName::new(service)?)
        .publish_subscribe::<T>()
        .open()
        .with_context(|| format!("open existing {service}"))?;
    let sub = factory.subscriber_builder().buffer_size(size).create()?;
    Ok(sub)
}
fn writer(mut rx: rtrb::Consumer<Row>) -> Result<()> {
    let mut out = BufWriter::with_capacity(256 * 1024, io::stdout());
    loop {
        if let Ok(row) = rx.pop() {
            emit(&mut out, &row)?;
        } else if rx.is_abandoned() {
            while let Ok(row) = rx.pop() {
                emit(&mut out, &row)?;
            }
            out.flush()?;
            return Ok(());
        } else {
            thread::sleep(Duration::from_micros(100));
        }
    }
}
pub(super) fn run(mut engine: Engine, seconds: u64) -> Result<()> {
    let bn = open::<TfMsg>("tf_mkt/bn", 8192)?;
    let cross = open::<TfMsg>("tf_mkt/cross", 8192)?;
    let sip = if engine.us.is_some() {
        match open::<UsStockSipMsg>("mkt_us_sip", 16384) {
            Ok(s) => Some(s),
            Err(e) => {
                eprintln!("SIP unavailable: {e:#}");
                engine.us = None;
                None
            }
        }
    } else {
        None
    };
    let (mut tx, rx) = rtrb::RingBuffer::new(4096);
    let output = thread::Builder::new()
        .name("fair-price-log".into())
        .spawn(move || writer(rx))?;
    let end = Instant::now() + Duration::from_secs(seconds);
    let mut lost = 0;
    let result = (|| -> Result<()> {
        runtime_common::affinity::maybe_pin_current_thread(None, "FAIR_CROSS_PRICING_CORE")?;
        while Instant::now() < end {
            for _ in 0..64 {
                let now = get_timestamp_us();
                while let Some(row) = engine.due(now, false)? {
                    if tx.push(row).is_err() {
                        lost += 1;
                    }
                }
                if let Some(s) = bn.receive()? {
                    engine.publisher(0, s.origin());
                    if let Some(row) = engine.tf(get_timestamp_us(), false, &s)? {
                        if tx.push(row).is_err() {
                            lost += 1;
                        }
                    }
                }
                if let Some(s) = cross.receive()? {
                    engine.publisher(1, s.origin());
                    engine.tf(get_timestamp_us(), true, &s)?;
                }
                if let Some(q) = &sip {
                    if let Some(s) = q.receive()? {
                        engine.publisher(2, s.origin());
                        engine.sip(get_timestamp_us(), &s)?;
                    }
                }
            }
            ensure!(!tx.is_abandoned(), "pricing writer terminated");
        }
        engine.timer(get_timestamp_us())
    })();
    drop(tx);
    output
        .join()
        .map_err(|_| anyhow::anyhow!("pricing writer panicked"))??;
    engine.summary(io::stderr(), lost)?;
    result?;
    ensure!(lost == 0, "{lost} pricing records lost");
    engine.finish_audit()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tf_mkt::{
        app::{Replay, Role, Venue},
        symbols::SymbolTable,
    };
    #[test]
    fn opens_isolated_existing_tf_publisher() -> Result<()> {
        let table: SymbolTable = serde_json::from_str(
            r#"{"generated_ms":1,"assets":[{"asset":"GDX","bn":"GDXUSDT"}]}"#,
        )?;
        let name = format!("fair_price_test_{}/bn", std::process::id());
        let source = Replay::new(Role::Bn, &table, &name)?;
        let sub = open::<TfMsg>(&name, 8192)?;
        source.frame(Venue::BinanceFutures,0,get_timestamp_us(),
            br#"{"stream":"gdxusdt@bookTicker","data":{"e":"bookTicker","u":1,"s":"GDXUSDT","b":"100","B":"3","a":"101","A":"7","T":1790775000000,"E":1790775000000}}"#)?;
        let sample = sub.receive()?.context("missing isolated TfMsg")?;
        assert_eq!(
            (sample.asset, sample.factor_mask, sample.bid),
            (0, 0xfff, 100.)
        );
        assert_eq!(source.counts(), (1, 0));
        Ok(())
    }
}
