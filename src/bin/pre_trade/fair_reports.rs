//! 复用 OrderManager、Strategy 和交易引擎的原生私报与查询协议。无发送端。
use super::{FairPortfolio, StrategyManager, VENUES};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use mkt_parsers::msg::{
    basic_account_msg::{
        split_basic_account_event, BasicAccountEventMsg, BasicAccountEventType as Kind,
        BasicAccountScope as Scope, BinanceBasicOrderMsg as Bn, GateBasicOrderMsg as Gate,
        BASIC_ACCOUNT_EVENT_HEADER_LEN,
    },
    bitget_account_msg::BitgetBasicOrderMsg as Bg,
};
use order_common::{OrderUpdate, QueryEngineResponse, QueryEngineResponseMessage};

/// 演练时将三所回报编码成相同的二进制账户事件，再经过下面的统一分发入口。
pub(super) fn encode(u: &dyn OrderUpdate) -> Result<Bytes> {
    // OrderUpdate 暴露微秒，BasicAccount 的三个原生负载均用毫秒存储。
    let t = u.event_time() / 1000;
    let id = u.order_id();
    let client = u.client_order_id();
    let side = u.side().to_u8();
    let kind = u.order_type().to_u8();
    let tif = u.time_in_force().to_u8();
    let exec = u.execution_type().to_u8();
    let state = u.status().to_u8();
    let p = u.price();
    let n = u.quantity();
    let filled = u.cumulative_filled_quantity();
    let name = u.symbol().to_string();
    let (scope, b) = match VENUES.iter().position(|v| *v == u.trading_venue()) {
        Some(0) => (
            Scope::BitgetUnified,
            Bg::create(
                Bg::VENUE_FUTURES,
                t,
                name,
                id,
                client,
                side,
                kind,
                tif,
                exec,
                state,
                0,
                p,
                n,
                filled,
                0.,
                String::new(),
            )
            .to_bytes(),
        ),
        Some(1) => (
            Scope::GateUnified,
            Gate::create(
                Gate::VENUE_FUTURES,
                t,
                symbol_utils::symbol_util::gate_currency_pair_from_symbol(&name),
                id,
                client,
                side,
                kind,
                tif,
                exec,
                state,
                0,
                p,
                n,
                filled,
                0.,
                String::new(),
            )
            .to_bytes(),
        ),
        Some(2) => (
            Scope::BinanceUnified,
            Bn::create(
                Bn::VENUE_UM,
                t,
                t,
                name,
                id,
                client,
                0,
                side,
                kind,
                tif,
                exec,
                state,
                false,
                p,
                n,
                0.,
                filled,
                0.,
                0.,
                0.,
                0.,
                String::new(),
            )
            .to_bytes(),
        ),
        _ => anyhow::bail!("unknown report venue"),
    };
    Ok(BasicAccountEventMsg::create(Kind::OrderUpdate, scope, b).to_bytes())
}

/// 从已验证的同一条原生私报提取日志字段，无二次解码或订单查找。
#[derive(serde::Serialize)]
pub(super) struct PrivateReceipt {
    pub terminal: bool,
    pub prior_flat: bool,
    order: i64,
    venue_event_us: i64,
    // 限价不得替代成交价。完整费用、逐笔角色与拆单按三所成交记录独立复核。
    reported_fill_price: Option<f64>,
    exchange_order: i64,
    status: &'static str,
    price: f64,
    cumulative: f64,
}

pub(super) fn apply_private(
    risk: &FairPortfolio,
    mgr: &mut StrategyManager,
    frame: &[u8],
    observed_us: i64,
) -> Result<PrivateReceipt> {
    apply_private_since(risk, mgr, frame, observed_us, None)
}

// 启动前必须有独立空仓核验，新窗的订单归属仍由 OrderManager 判定。
// 仅允许已核空仓边界之前、无成交、不同策略的 Gate 旧事件进旁路统计。
fn historical_gate(
    start: Option<i64>,
    ts: i64,
    gate: bool,
    different_owner: bool,
    cumulative: f64,
) -> bool {
    gate && different_owner
        && cumulative == 0.
        && ts > 0
        && start.is_some_and(|t| t > 60_000_000 && ts < t - 60_000_000)
}

pub(super) fn apply_private_since(
    risk: &FairPortfolio,
    mgr: &mut StrategyManager,
    frame: &[u8],
    observed_us: i64,
    verified_start: Option<i64>,
) -> Result<PrivateReceipt> {
    let mut prior_flat = false;
    let (kind, scope, b) = split_basic_account_event(frame).context("bad account frame")?;
    ensure!(
        kind == Kind::OrderUpdate && frame.len() == BASIC_ACCOUNT_EVENT_HEADER_LEN + b.len(),
        "expected an exact order frame"
    );
    let mut deliver = |u: &dyn OrderUpdate| -> Result<()> {
        let id = u.client_order_id();
        ensure!(
            u.order_id() > 0
                && (1..=observed_us).contains(&u.event_time())
                && u.price().is_finite()
                && u.price() > 0.
                && !(u.status().is_active() && u.execution_type().is_terminal()),
            "wrong venue or inconsistent native order"
        );
        let Some(order) = risk.order(id) else {
            if historical_gate(
                verified_start,
                u.event_time(),
                scope == Scope::GateUnified,
                id > 0 && !mgr.contains((id >> 32) as i32),
                u.cumulative_filled_quantity(),
            ) {
                prior_flat = true;
                return Ok(());
            }
            ensure!(
                risk.closed_private_matches(u),
                "unowned or conflicting report"
            );
            return Ok(());
        };
        ensure!(
            u.trading_venue() == order.venue,
            "wrong private report venue"
        );
        let mut s = mgr
            .take(order.get_strategy_id())
            .context("no report owner")?;
        ensure!(s.is_strategy_order(id), "wrong order owner");
        if u.amendment_succeeded().is_some() {
            s.apply_order_amendment_result(u);
        } else {
            s.apply_order_update(u);
        }
        mgr.insert(s);
        Ok(())
    };
    macro_rules! send {
        ($ty:ty,$venue:expr) => {{
            let u = <$ty>::from_bytes(b)?;
            ensure!(
                u.venue == $venue
                    && u.side == u.side().to_u8()
                    && u.order_type == u.order_type().to_u8()
                    && u.order_status == u.status().to_u8()
                    && u.execution_type == u.execution_type().to_u8()
                    && u.time_in_force == u.time_in_force().to_u8()
                    && u.to_bytes().as_ref() == b,
                "invalid order encoding"
            );
            deliver(&u)?;
            Ok(PrivateReceipt {
                terminal: u.status().is_finished(),
                prior_flat,
                order: u.client_order_id(),
                venue_event_us: u.event_time(),
                reported_fill_price: (u.last_executed_price.is_finite()
                    && u.last_executed_price > 0.)
                    .then_some(u.last_executed_price),
                exchange_order: u.order_id(),
                status: u.status().as_str(),
                price: u.price(),
                cumulative: u.cumulative_filled_quantity(),
            })
        }};
    }
    match scope {
        Scope::BitgetUnified => send!(Bg, Bg::VENUE_FUTURES),
        Scope::GateUnified => send!(Gate, Gate::VENUE_FUTURES),
        Scope::BinanceUnified => send!(Bn, Bn::VENUE_UM),
        _ => anyhow::bail!("unexpected account scope"),
    }
}

pub(super) fn apply_query(
    risk: &FairPortfolio,
    mgr: &mut StrategyManager,
    packet: &[u8],
) -> Result<()> {
    let q = QueryEngineResponseMessage::from_payload(packet)?;
    let Some(order) = risk.order(q.client_query_id()) else {
        ensure!(
            risk.closed_query_matches(&q),
            "unknown or conflicting query order"
        );
        return Ok(());
    };
    let mut s = mgr
        .take(order.get_strategy_id())
        .context("no query owner")?;
    // 只有策略自身已发起的对应场所未决查询才允许推进累计量。N/E 不会解冻。
    let _ =
        mkt_signal::pre_trade::response_reconcile::apply_query_response_as_updates(s.as_mut(), &q);
    mgr.insert(s);
    Ok(())
}

/// Trade Engine 受理/失败通知走同一 IPC 解码器和 Strategy 分发接口。
pub(super) fn apply_transport(
    risk: &FairPortfolio,
    mgr: &mut StrategyManager,
    packet: &[u8],
) -> Result<()> {
    use order_common::TradeEngineResponse;
    let response = mkt_signal::pre_trade::trade_eng_channel::decode_trade_response(
        packet
            .try_into()
            .context("expected a 64-byte trade response")?,
        false,
    );
    let id = response.client_order_id();
    let Some(order) = risk.order(id) else {
        ensure!(
            risk.closed_transport_matches(&response),
            "unknown or conflicting trade response"
        );
        return Ok(());
    };
    let s = mgr
        .fair_cross_mut(order.get_strategy_id())
        .context("missing trade owner")?;
    mkt_signal::pre_trade::response_reconcile::apply_trade_response_as_update(s, &response);
    Ok(())
}

#[test]
fn gate_history_cannot_relax_current_unknown_or_filled_reports() {
    let t = Some(120_000_000);
    assert!(historical_gate(t, 59_999_999, true, true, 0.));
    assert!(!historical_gate(None, 1, true, true, 0.));
    assert!(!historical_gate(t, 60_000_000, true, true, 0.));
    assert!(!historical_gate(t, 120_000_000, true, true, 0.));
    assert!(!historical_gate(t, 1, false, true, 0.));
    assert!(!historical_gate(t, 1, true, false, 0.));
    assert!(!historical_gate(t, 1, true, true, 0.01));
    assert!(!historical_gate(t, 1, true, true, f64::NAN));
}
