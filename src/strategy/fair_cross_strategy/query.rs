//! 仅异常路径创建查询包，调用方决定是否送到 QueryEngHub。查无记录不能返还预占。
use super::*;
use crate::strategy::{
    order_query_builder::build_order_query_with_mode,
    order_query_parser::parse_compact_order_query_resp,
    order_reconcile::order_query_watchdog_delay_us,
};
use order_common::{ExecutionType, OrderQueryOrderUpdate, QueryEngineResponse, TimeInForce};
use trade_engine::query_request::QueryRequestType;

fn query_type(v: usize) -> QueryRequestType {
    [
        QueryRequestType::BitgetUMQuery,
        QueryRequestType::GateFuturesOrderQuery,
        QueryRequestType::BinanceUMQuery,
    ][v]
}

impl FairPortfolio {
    /// 私报已先行终结，稍后到达的查单只允许复核，不再驱动订单或冲销。
    pub fn closed_query_matches(&self, q: &dyn QueryEngineResponse) -> bool {
        let Some(c) = self.closed(q.client_query_id()) else {
            return false;
        };
        if q.req_type() != query_type(c.venue) as u32 {
            return false;
        }
        let Some(fact) = parse_compact_order_query_resp(q.body_bytes()) else {
            let b = q.body_bytes();
            return matches!(b.first(), Some(b'N' | b'E')) && b[1..].iter().all(|v| *v == 0);
        };
        if c.exchange_id != fact.order_id || !fact.executed_qty.is_finite() {
            return false;
        }
        match OrderExecutionStatus::from_u8(fact.status_u8) {
            Some(OrderExecutionStatus::Create) => fact.executed_qty <= c.filled,
            Some(OrderExecutionStatus::Filled) => {
                c.filled == c.quantity && fact.executed_qty == c.filled
            }
            Some(OrderExecutionStatus::Cancelled) => {
                c.filled < c.quantity && fact.executed_qty == c.filled
            }
            Some(OrderExecutionStatus::Rejected) => c.filled == 0. && fact.executed_qty == 0.,
            _ => false,
        }
    }
}
impl FairCrossStrategy {
    /// 每个未决订单一次只保留一个查询。调用方在周期复核后取走，超时复用原查单间隔。
    pub fn take_due_query(&mut self) -> Result<Option<(String, bytes::Bytes)>> {
        let x = self.portfolio.0.borrow();
        let Some(o) = self
            .slots
            .iter_mut()
            .flatten()
            .find(|o| o.stage == Stage::Reconcile && o.next_query_us <= x.now)
        else {
            return Ok(None);
        };
        let order = x
            .orders
            .get_ref(o.id)
            .ok_or_else(|| anyhow::anyhow!("missing order for query"))?;
        let req = build_order_query_with_mode(order, o.id, o.id, || {
            order.require_binance_account_mode() == BinanceAccountMode::Standard
        })
        .map_err(anyhow::Error::msg)?;
        o.next_query_us = x
            .now
            .saturating_add(order_query_watchdog_delay_us(order, false));
        Ok(Some(req))
    }

    pub(crate) fn apply_query_response(&mut self, response: &dyn QueryEngineResponse) -> bool {
        let id = response.client_query_id();
        let Some(v) = self.slots.iter().position(|slot| {
            slot.as_ref()
                .is_some_and(|o| o.id == id && o.stage == Stage::Reconcile && o.next_query_us > 0)
        }) else {
            return false;
        };
        let kind = query_type(v);
        if response.req_type() != kind as u32 {
            return false;
        }
        // 包括 N（暂查不到）、E 和空包，保持占用，等下一次查询或终态私报。
        let Some(fact) = parse_compact_order_query_resp(response.body_bytes()) else {
            return false;
        };
        let Some(order) = self.portfolio.order(id) else {
            return false;
        };
        if !fact.executed_qty.is_finite()
            || fact.order_id <= 0
            || order.exchange_order_id.is_some_and(|n| n != fact.order_id)
            || fact.executed_qty < order.cumulative_filled_quantity
        {
            return false;
        }
        // 各所 compact 格式把部分成交的存续单也编码为 Create。
        let (status, execution) = match OrderExecutionStatus::from_u8(fact.status_u8) {
            Some(OrderExecutionStatus::Create) if fact.order_price <= 0. => return false,
            Some(OrderExecutionStatus::Create) if fact.executed_qty > 0. => {
                (OrderStatus::PartiallyFilled, ExecutionType::Trade)
            }
            Some(OrderExecutionStatus::Create) => (OrderStatus::New, ExecutionType::New),
            Some(OrderExecutionStatus::Filled) => (OrderStatus::Filled, ExecutionType::Trade),
            Some(OrderExecutionStatus::Cancelled) => {
                (OrderStatus::Canceled, ExecutionType::Canceled)
            }
            Some(OrderExecutionStatus::Rejected) if fact.executed_qty == 0. => {
                (OrderStatus::Expired, ExecutionType::Rejected)
            }
            _ => return false,
        };
        let update = OrderQueryOrderUpdate::new_with_price(
            &order,
            fact.order_id,
            fact.update_time_ms.saturating_mul(1000),
            status,
            execution,
            fact.executed_qty,
            TimeInForce::from_u8(fact.time_in_force_u8).unwrap_or(TimeInForce::GTC),
            Some(fact.order_price),
        );
        self.on_update(&update, reports::UpdateSource::Query)
    }
}
