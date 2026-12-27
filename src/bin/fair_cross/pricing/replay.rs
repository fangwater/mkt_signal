//! 离线 JSONL 采用 UTC 微秒可见时间。可提供已发布因子，或从原始 L1 与成交复算。
use super::{feed::emit, load};
use crate::{
    mkt_us_sip::msg as sip,
    tf_mkt::{
        factors::{peer, Book, Update},
        msg::*,
    },
};
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
};

#[derive(Deserialize)]
struct Event {
    visible_us: i64,
    #[serde(flatten)]
    data: Data,
}
#[derive(Deserialize)]
#[serde(tag = "stream", rename_all = "snake_case", deny_unknown_fields)]
enum Data {
    Tf {
        seq: u64,
        venue: u8,
        asset: u16,
        symbol: String,
        kind: u8,
        update_id: i64,
        match_us: i64,
        send_us: Option<i64>,
        recv_us: Option<i64>,
        publish_us: Option<i64>,
        bid: f64,
        bid_size: f64,
        #[serde(default)]
        ask: f64,
        #[serde(default)]
        ask_size: f64,
        #[serde(default)]
        side: i32,
        #[serde(default)]
        flags: u16,
        factor_mask: Option<u32>,
        factors: Option<[f32; 14]>,
    },
    Sip {
        seq: u64,
        symbol: String,
        sip_ns: i64,
        recv_us: Option<i64>,
        bid: f64,
        ask: f64,
        bid_size: f64,
        ask_size: f64,
        #[serde(default)]
        flags: u16,
    },
    Timer,
}

fn reconstruct(m: &mut TfMsg, books: &mut [Book], peers: &[Vec<(usize, f64)>]) -> Result<()> {
    let id = m.asset as usize;
    let b = books.get_mut(id).context("unknown replay asset")?;
    let t = m.match_us / 1000;
    if m.kind == KIND_TRADE {
        b.on_trade(t, m.side as f64 * m.bid_size);
        return Ok(());
    }
    match b.on_quote(t, m.bid, m.bid_size, m.ask, m.ask_size) {
        Update::Late => {
            m.flags |= FLAG_LATE;
            return Ok(());
        }
        Update::SameMs => m.flags |= FLAG_SAME_MS,
        Update::New => {}
    }
    if b.is_warm() {
        m.flags |= FLAG_WARM;
    }
    if let Some(x) = b.local() {
        m.factors[..12].copy_from_slice(&x);
        m.factor_mask = 0xfff;
    }
    let (values, n) = peer(books, &peers[id], t);
    if n > 0 {
        m.factors[12..14].copy_from_slice(&values);
        m.factor_mask |= 0x3000;
    }
    Ok(())
}

pub(super) fn run(config: &Path, path: &Path, audit: super::AuditConfig) -> Result<()> {
    let mut input = BufReader::new(File::open(path)?)
        .lines()
        .enumerate()
        .map(|(i, line)| -> Result<Event> {
            serde_json::from_str(&line?)
                .with_context(|| format!("{} line {}", path.display(), i + 1))
        })
        .peekable();
    let first = input
        .peek()
        .context("empty pricing tape")?
        .as_ref()
        .map_err(|e| anyhow::anyhow!("{e:#}"))?
        .visible_us;
    let mut engine = load(config, true, first)?.with_audit(audit)?;
    let mut books = vec![Book::default(); engine.peers.len()];
    let mut previous: Option<u64> = None;
    let mut out = BufWriter::new(io::stdout());
    let mut explicit = None;
    for item in input {
        let Event {
            visible_us: now,
            data,
        } = item?;
        while let Some(row) = engine.due(now, true)? {
            emit(&mut out, &row)?;
        }
        match data {
            Data::Timer => engine.timer(now)?,
            Data::Sip {
                seq,
                symbol,
                sip_ns,
                recv_us,
                bid,
                ask,
                bid_size,
                ask_size,
                flags,
            } => {
                let q = sip::UsStockSipMsg {
                    seq,
                    kind: sip::KIND_QUOTE,
                    symbol: sip::symbol_bytes(symbol.as_bytes()).context("SIP ticker too long")?,
                    sip_ns,
                    recv_us: recv_us.unwrap_or(now),
                    bid,
                    ask,
                    bid_size,
                    ask_size,
                    flags,
                    ..Default::default()
                };
                engine.sip(now, &q)?;
            }
            Data::Tf {
                seq,
                venue,
                asset,
                symbol,
                kind,
                update_id,
                match_us,
                send_us,
                recv_us,
                publish_us,
                bid,
                bid_size,
                ask,
                ask_size,
                side,
                flags,
                factor_mask,
                factors,
            } => {
                ensure!(
                    symbol.len() <= 16
                        && !symbol.contains('\0')
                        && factor_mask.is_some() == factors.is_some(),
                    "invalid native symbol or partial factor record"
                );
                let mut m = TfMsg {
                    seq,
                    venue,
                    asset,
                    kind,
                    update_id,
                    match_us,
                    bid,
                    bid_size,
                    ask,
                    ask_size,
                    side,
                    flags,
                    version: VERSION,
                    symbol: symbol_bytes(&symbol),
                    send_us: send_us.unwrap_or(match_us),
                    recv_us: recv_us.unwrap_or(now),
                    publish_us: publish_us.unwrap_or(now),
                    factor_mask: factor_mask.unwrap_or(0),
                    factors: [0.; FACTORS],
                };
                if venue <= 1
                    && previous
                        .replace(seq)
                        .is_some_and(|x| x.checked_add(1) != Some(seq))
                {
                    books.fill_with(Book::default);
                }
                if venue == 0 && kind == KIND_QUOTE {
                    ensure!(
                        *explicit.get_or_insert(factors.is_some()) == factors.is_some(),
                        "mixed raw and published Binance quotes"
                    );
                }
                if let Some(x) = factors {
                    m.factors[..14].copy_from_slice(&x);
                } else if venue == 0 {
                    reconstruct(&mut m, &mut books, &engine.peers)?;
                }
                if let Some(row) = engine.tf(now, venue >= 2, &m)? {
                    emit(&mut out, &row)?;
                }
            }
        }
    }
    out.flush()?;
    engine.summary(io::stderr(), 0)?;
    engine.finish_audit()
}
