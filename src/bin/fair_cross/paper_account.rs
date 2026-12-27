//! 冷端回放项目原生账户帧。只用累计订单回报推进仓位，逐笔明细只补成交事实。
//! 先后到达都可核对。跨版本或多条增量无法唯一匹配时，保留原始事实，不猜归属。
use super::{Pending, Resting, State, Update, VENUES};
use crate::audit::token;
use anyhow::{bail, ensure, Context, Result};
use fair_cross::decision::Key;
use mkt_parsers::msg::{
    basic_account_msg::{
        split_basic_account_event, BasicAccountEventType as Kind, BasicAccountScope as Scope,
        BasicTradeLiteMsg, BinanceBasicOrderMsg, GateBasicOrderMsg, BASIC_ACCOUNT_EVENT_HEADER_LEN,
    },
    bitget_account_msg::BitgetBasicOrderMsg,
};
use order_common::{OrderStatus, OrderType, OrderUpdate, Side, TradeUpdateLite, TradingVenue};
use persist_common::{native_codec, FillLiquidity, UniformOrderRef};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::File,
    io::{BufWriter, Write},
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Frame {
    pub(super) recv_us: i64,
    frame_hex: String,
    // 交易所数量 / 共同份，标的数量 / 共同份。不同市场的张数不能直接相加。
    native_per_lot: f64,
    base_per_lot: f64,
    fee: Option<f64>,
    report_event: Option<u64>,
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Meta {
    recv_us: i64,
    event_us: i64,
    scope: u32,
    status: u8,
    execution_type: u8,
    native_per_lot: f64,
    base_per_lot: f64,
}
#[derive(Serialize)]
struct Execution {
    order: usize,
    venue: usize,
    trade_id: String,
    qty: u32,
    price: f64,
    fee: Option<f64>,
    maker: bool,
    event_us: i64,
    trade_us: i64,
    recv_us: i64,
    native_per_lot: f64,
    base_per_lot: f64,
    report_event: Option<u64>,
}
struct Delta {
    event: u64,
    qty: i64,
    init: i64,
    status: u8,
    price_key: Option<Key>,
    limit: f64,
}
#[derive(Default)]
pub(super) struct Tape {
    last_recv: i64,
    native: [Option<f64>; 3],
    base: Option<f64>,
    scopes: [Option<Scope>; 3],
    seen: HashMap<(usize, [u8; 36]), usize>,
    trades: Vec<Execution>,
    deltas: HashMap<usize, Vec<Delta>>,
}
fn lots(native: f64, per_lot: f64) -> Result<u32> {
    let n = native / per_lot;
    let rounded = n.round();
    ensure!(
        native >= 0.
            && n.is_finite()
            && rounded <= u32::MAX as f64
            && (n - rounded).abs() <= 8. * f64::EPSILON * n
            && (native == 0. || rounded > 0.),
        "not an integer number of common lots"
    );
    Ok(rounded as u32)
}

fn identify(
    orders: &[Resting],
    symbol: &str,
    v: usize,
    id: i64,
    actual: &str,
    venue: TradingVenue,
    side: Side,
) -> Result<usize> {
    let id = usize::try_from(id)?;
    let o = orders
        .get(id.checked_sub(1).context("zero client id")?)
        .context("unknown client id")?;
    ensure!(
        o.v == v && VENUES[v] == venue && (o.s == 1) == side.is_buy(),
        "wrong venue or side"
    );
    ensure!(
        actual == symbol
            || (venue == TradingVenue::GateFutures
                && actual.ends_with("_USDT")
                && actual.strip_suffix("_USDT") == symbol.strip_suffix("USDT")),
        "wrong symbol"
    );
    Ok(id)
}

// 先核对 wire code，避免通用 trait 对未知编码做 Buy/New 等默认回退。
fn order_update(
    m: &impl OrderUpdate,
    orders: &[Resting],
    symbol: &str,
    v: usize,
    frame: &Frame,
    scope: Scope,
) -> Result<(Update, Meta)> {
    let id = identify(
        orders,
        symbol,
        v,
        m.client_order_id(),
        m.symbol(),
        m.trading_venue(),
        m.side(),
    )?;
    let o = &orders[id - 1];
    let filled = lots(m.cumulative_filled_quantity(), frame.native_per_lot)?;
    let status = m.status();
    ensure!(
        frame.fee.is_none() && frame.report_event.is_none(),
        "fee and report_event belong to TradeLite"
    );
    ensure!(
        m.order_id() > 0
            && (1..i64::MAX).contains(&m.event_time())
            && m.price().is_finite()
            && m.price() > 0.
            && m.order_type() == OrderType::Limit
            && i64::from(lots(m.quantity(), frame.native_per_lot)?) == o.qty,
        "invalid order facts"
    );
    ensure!(
        match status {
            OrderStatus::New => filled == 0,
            OrderStatus::PartiallyFilled => filled > 0 && i64::from(filled) < o.qty,
            OrderStatus::Filled => i64::from(filled) == o.qty,
            _ => i64::from(filled) < o.qty,
        } && !(status.is_active() && m.execution_type().is_terminal()),
        "inconsistent order status"
    );
    let state = if status.is_finished() {
        State::Done
    } else if m.amendment_succeeded() == Some(false) {
        ensure!(
            o.state == Pending::Amend && m.price() != o.price,
            "unexpected failed amendment"
        );
        State::Reconciled
    } else {
        ensure!(
            m.amendment_succeeded() != Some(true) || m.price() == o.price,
            "wrong amendment price"
        );
        State::Live
    };
    let meta = Meta {
        recv_us: frame.recv_us,
        event_us: m.event_time(),
        scope: scope as u32,
        status: status.to_u8(),
        execution_type: m.execution_type().to_u8(),
        native_per_lot: frame.native_per_lot,
        base_per_lot: frame.base_per_lot,
    };
    Ok((
        Update {
            id,
            filled,
            state,
            price: Some(m.price()),
            exchange_id: Some(m.order_id()),
        },
        meta,
    ))
}
impl Tape {
    pub fn verify_lots(&self, spec: &fair_cross::sizing::Instrument) -> Result<()> {
        let scale = fair_cross::sizing::ATOMS as f64;
        ensure!(
            self.base
                .is_none_or(|x| x == spec.base_atoms_per_lot as f64 / scale)
                && self.native.iter().enumerate().all(|(v, x)| x
                    .is_none_or(|n| n == spec.contracts[v].native_atoms_per_lot as f64 / scale)),
            "account / sizing lot mapping mismatch"
        );
        Ok(())
    }
    pub fn ingest(
        &mut self,
        frame: Frame,
        orders: &[Resting],
        symbol: &str,
    ) -> Result<Option<(Update, Meta)>> {
        ensure!(
            frame.recv_us > 0
                && frame.recv_us >= self.last_recv
                && frame.frame_hex.len() <= 8192
                && symbol.len() <= 64,
            "invalid account frame length or arrival clock"
        );
        let bytes = hex::decode(&frame.frame_hex)?;
        let (kind, scope, data) =
            split_basic_account_event(&bytes).context("invalid account envelope")?;
        ensure!(
            data.len() + BASIC_ACCOUNT_EVENT_HEADER_LEN == bytes.len(),
            "trailing bytes in account envelope"
        );
        let v = match scope {
            Scope::BitgetUnified => 0,
            Scope::GateUnified => 1,
            Scope::BinanceUnified | Scope::BinanceStdUm => 2,
            _ => bail!("unexpected account scope"),
        };
        ensure!(
            [frame.native_per_lot, frame.base_per_lot]
                .into_iter()
                .all(|x| x > 0. && x.is_finite())
                && (frame.base_per_lot * u32::MAX as f64).is_finite()
                && *self.base.get_or_insert(frame.base_per_lot) == frame.base_per_lot
                && *self.native[v].get_or_insert(frame.native_per_lot) == frame.native_per_lot
                && *self.scopes[v].get_or_insert(scope) == scope,
            "inconsistent scope or contract multiplier"
        );
        self.last_recv = frame.recv_us;
        macro_rules! order {
            ($m:expr,$venue:expr) => {{
                let m = $m;
                ensure!(
                    m.venue == $venue
                        && m.to_bytes().as_ref() == data
                        && m.side == m.side().to_u8()
                        && m.order_type == m.order_type().to_u8()
                        && m.time_in_force == m.time_in_force().to_u8()
                        && m.order_status == m.status().to_u8()
                        && m.execution_type == m.execution_type().to_u8(),
                    "invalid native order codes"
                );
                order_update(&m, orders, symbol, v, &frame, scope).map(Some)
            }};
        }
        match (kind, scope) {
            (Kind::OrderUpdate, Scope::BitgetUnified) => order!(
                BitgetBasicOrderMsg::from_bytes(data)?,
                BitgetBasicOrderMsg::VENUE_FUTURES
            ),
            (Kind::OrderUpdate, Scope::GateUnified) => order!(
                GateBasicOrderMsg::from_bytes(data)?,
                GateBasicOrderMsg::VENUE_FUTURES
            ),
            (Kind::OrderUpdate, Scope::BinanceUnified | Scope::BinanceStdUm) => {
                let m = BinanceBasicOrderMsg::from_bytes(data)?;
                ensure!(
                    m.external_order_kind == BinanceBasicOrderMsg::EXTERNAL_NONE
                        && matches!(
                            m.amend_result,
                            -1 | 0 | BinanceBasicOrderMsg::AMEND_RESULT_NONE
                        ),
                    "non-strategy order or unknown amendment result"
                );
                order!(m, BinanceBasicOrderMsg::VENUE_UM)
            }
            (Kind::TradeUpdateLite, _) => {
                let m = BasicTradeLiteMsg::from_bytes(data)?;
                let id = identify(
                    orders,
                    symbol,
                    v,
                    m.client_order_id(),
                    m.symbol(),
                    m.trading_venue(),
                    m.side(),
                )?;
                let qty = lots(m.last_filled_quantity(), frame.native_per_lot)?;
                let trade = m.trade_id_str();
                ensure!(
                    m.to_bytes().as_ref() == data
                        && m.side == m.side().to_u8()
                        && m.is_maker <= 1
                        && !trade.is_empty()
                        && trade.bytes().all(|b| b.is_ascii_graphic())
                        && m.trade_id[trade.len()..].iter().all(|b| *b == 0)
                        && qty > 0
                        && i64::from(qty) <= orders[id - 1].qty
                        && m.price().is_finite()
                        && m.price() > 0.
                        && (1..i64::MAX).contains(&m.trade_time())
                        && (1..i64::MAX).contains(&m.event_time())
                        && frame.fee.is_none_or(f64::is_finite),
                    "invalid execution facts"
                );
                let key = (v, m.trade_id);
                if let Some(index) = self.seen.get(&key) {
                    let prev = &self.trades[*index];
                    ensure!(
                        prev.order == id
                            && prev.price == m.price()
                            && prev.qty == qty
                            && prev.trade_us == m.trade_time()
                            && prev.fee == frame.fee
                            && prev.maker == m.is_maker()
                            && prev.report_event == frame.report_event,
                        "conflicting trade id"
                    );
                    return Ok(None);
                }
                self.seen.insert(key, self.trades.len());
                self.trades.push(Execution {
                    order: id,
                    venue: v,
                    trade_id: trade.into(),
                    qty,
                    price: m.price(),
                    fee: frame.fee,
                    maker: m.is_maker(),
                    event_us: m.event_time(),
                    trade_us: m.trade_time(),
                    recv_us: frame.recv_us,
                    native_per_lot: frame.native_per_lot,
                    base_per_lot: frame.base_per_lot,
                    report_event: frame.report_event,
                });
                Ok(None)
            }
            _ => bail!("expected order update or TradeLite"),
        }
    }
    pub fn delta(
        &mut self,
        event: u64,
        id: usize,
        qty: i64,
        init: i64,
        meta: Meta,
        owner: (Option<Key>, f64),
    ) {
        let (price_key, limit) = owner;
        self.deltas.entry(id).or_default().push(Delta {
            event,
            qty,
            init,
            status: meta.status,
            price_key,
            limit,
        });
    }
    pub fn finish(self, path: &Path, symbol: &str) -> Result<()> {
        let mut facts = BufWriter::new(File::create(path.join("executions.jsonl"))?);
        let mut uniform = BufWriter::new(File::create(path.join("uniform.bin"))?);
        let mut counts = HashMap::new();
        let mut links = Vec::with_capacity(self.trades.len());
        for t in &self.trades {
            let list = self.deltas.get(&t.order).map_or(&[][..], Vec::as_slice);
            let d = if let Some(event) = t.report_event {
                Some(
                    list.iter()
                        .find(|d| d.event == event)
                        .context("missing explicit order delta")?,
                )
            } else if let [one] = list {
                Some(one)
            } else {
                None
            };
            if let Some(d) = d {
                let n = counts.entry(d.event).or_insert(0i64);
                *n += i64::from(t.qty);
                ensure!(*n <= d.qty, "trade quantity exceeds order delta");
            }
            links.push(d);
        }
        for (t, delta) in self.trades.iter().zip(links) {
            let matched = delta.filter(|d| counts[&d.event] == d.qty);
            let key = matched.and_then(|d| d.price_key);
            if let (Some(d), Some(k)) = (matched, key) {
                ensure!(
                    (t.price - d.limit) * f64::from(k.side) <= 0.,
                    "execution beyond limit"
                );
                write_fill(&mut uniform, symbol, t, d, k)?;
            }
            let row = serde_json::json!({"execution":t,"event":delta.map(|d|d.event),"from_key":key.map(token)});
            serde_json::to_writer(&mut facts, &row)?;
            writeln!(facts)?;
        }
        for mut file in [facts, uniform] {
            file.flush()?;
            file.get_ref().sync_data()?;
        }
        Ok(())
    }
}

// 与项目持久化保持同一编码。只写本地文件，不创建发布端。未知时戳保持 0。
fn write_fill(out: &mut impl Write, symbol: &str, t: &Execution, d: &Delta, k: Key) -> Result<()> {
    let key = k.encode();
    let row = UniformOrderRef {
        symbol: symbol.as_bytes(),
        create_ts: 0,
        update_ts: t.trade_us,
        signal_ts: k.time_us,
        submit_ts: 0,
        local_ts: t.recv_us,
        mkt_ts: 0,
        client_order_id: t.order as i64,
        venue: VENUES[t.venue].to_u8(),
        ttype: OrderType::Limit.to_u8(),
        side: if k.side > 0 { Side::Buy } else { Side::Sell }.to_u8(),
        price: t.price,
        price_offset: 0.,
        amount_init: d.init as f64 * t.base_per_lot,
        amount_update: f64::from(t.qty) * t.base_per_lot,
        status: d.status,
        from_key: &key,
        signal_bbo: None,
        fill_liquidity: if t.maker {
            FillLiquidity::Maker
        } else {
            FillLiquidity::Taker
        },
        extension: Default::default(),
    };
    let mut buf = [0u8; 512];
    let mut dst = &mut buf[..];
    native_codec::write_stored_uniform_order(&mut dst, t.recv_us, "", &row);
    let size = 512 - dst.len();
    let payload = &buf[..size];
    let decoded = persist_common::uniform_fill::decode(payload)?;
    ensure!(
        decoded.record.from_key == key
            && decoded.record.amount_update == row.amount_update
            && decoded.record.price == t.price,
        "uniform fill mismatch"
    );
    out.write_all(&(size as u32).to_le_bytes())?;
    out.write_all(payload)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paper::Purpose;
    use mkt_parsers::msg::basic_account_msg::BasicAccountEventMsg;
    use order_common::{ExecutionType, TimeInForce};

    fn rx_frame(price: f64, result: i8) -> Frame {
        let mut order = BinanceBasicOrderMsg::create(
            BinanceBasicOrderMsg::VENUE_UM,
            500,
            500,
            "XAUUSDT".into(),
            107,
            1,
            0,
            Side::Sell.to_u8(),
            OrderType::Limit.to_u8(),
            TimeInForce::GTC.to_u8(),
            if result == 0 {
                ExecutionType::Replaced
            } else {
                ExecutionType::New
            }
            .to_u8(),
            OrderStatus::New.to_u8(),
            false,
            price,
            0.5,
            0.,
            0.,
            0.,
            0.,
            f64::NAN,
            f64::NAN,
            String::new(),
        );
        order.amend_result = result;
        order.set_reported_fill_role(None);
        let data = BasicAccountEventMsg::create(
            Kind::OrderUpdate,
            Scope::BinanceUnified,
            order.to_bytes(),
        );
        Frame {
            recv_us: 505_000,
            frame_hex: hex::encode(data.to_bytes()),
            native_per_lot: 0.1,
            base_per_lot: 0.1,
            fee: None,
            report_event: None,
        }
    }
    #[test]
    fn rx_amend_requires_the_confirmed_limit() {
        let orders = [Resting {
            v: 2,
            s: -1,
            qty: 5,
            filled: 0,
            price: 100.05,
            exchange_id: 107,
            state: Pending::Amend,
            purpose: Purpose::Hedge,
            allocation: None,
        }];
        let ingest =
            |price, code| Tape::default().ingest(rx_frame(price, code), &orders, "XAUUSDT");
        let (failed, meta) = ingest(100.02, -1).unwrap().unwrap();
        assert!(failed.state == State::Reconciled);
        assert_eq!(meta.event_us, 500_000);
        assert!(ingest(100.05, -1).is_err());
        assert!(ingest(100.02, 0).is_err());
        assert!(ingest(100.05, 0).unwrap().unwrap().0.state == State::Live);
        assert!(ingest(100.05, 5).is_err());
    }

    #[test]
    fn native_lots_must_be_integral_and_nonnegative() {
        assert_eq!(lots(0.3, 0.1).unwrap(), 3);
        assert_eq!(lots(10., 2.).unwrap(), 5);
        for value in [0.09, 1e-16, 0.300000001, -0.1, f64::NAN, f64::INFINITY] {
            assert!(lots(value, 0.1).is_err());
        }
    }
}
