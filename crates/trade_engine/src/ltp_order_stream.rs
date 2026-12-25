//! Turns the RapidX `Orders` and `Trades` channels into the order events every
//! other venue sends, so nothing downstream needs to know about RapidX.
//!
//! `Trades` alone supplies fills: price, quantity, role, fee and identity.
//! `Orders` supplies the order's state. The channels are not ordered against each
//! other, so a state that already counts more than the received fills waits for
//! them. If they do not come, the cumulative totals in `Orders` give the missing
//! quantity and price and only the maker/taker role stays unknown.
use crate::ltp_account::{order_bytes, OrderFill};
use crate::ltp_ws::{ltp_user_data, LtpOrderPush, LtpUserData};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use persist_common::{rapidx_execution::ExecutionEvidence, rapidx_role::ExecutionRole};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

/// How long an order state may be ahead of its fills.
const FILL_WAIT: Duration = Duration::from_secs(1);
/// Late or repeated messages of a finished order are still recognised this long.
const CLOSED_KEEP: Duration = Duration::from_secs(600);
const IDLE_KEEP: Duration = Duration::from_secs(86_400);
const MAX_SEEN: usize = 100_000;

#[derive(Default)]
struct Live {
    order: Option<LtpOrderPush>,
    /// Published quantity and amount.
    filled: f64,
    amount: f64,
    /// Published from `Orders` totals; a late trade for it is not a new fill.
    estimated: f64,
    /// Already contained in the snapshot this process first saw.
    inherited_until_ms: i64,
    /// Trades received before the order itself.
    early: Vec<ExecutionEvidence>,
    /// An order state is waiting for fills since then.
    waiting: Option<Instant>,
    closed: bool,
    touched: Option<Instant>,
}

pub struct OrderStream {
    portfolio: String,
    exchange: &'static str,
    started_ms: i64,
    orders: HashMap<String, Live>,
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
}

fn number(value: &str) -> Result<f64> {
    if value.is_empty() {
        return Ok(0.0);
    }
    let value: f64 = value.parse().context("invalid RapidX decimal")?;
    ensure!(value.is_finite(), "non-finite RapidX decimal");
    Ok(value)
}

fn same(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1e-3)
}

fn numeric(id: &str) -> bool {
    id.parse::<i64>().is_ok_and(|id| id > 0)
}

fn terminal(order: &LtpOrderPush) -> bool {
    matches!(order.order_state.as_str(), "FILLED" | "CANCELLED")
}

impl Live {
    fn publish_state(&self, portfolio: &str, exchange: &str) -> Result<Option<Bytes>> {
        let order = self.order.as_ref().context("RapidX order state missing")?;
        order_bytes(order, portfolio, exchange, Some(self.filled), None)
    }

    fn publish_fill(
        &mut self,
        fill: OrderFill,
        portfolio: &str,
        exchange: &str,
    ) -> Result<Option<Bytes>> {
        let order = self.order.as_ref().context("RapidX order state missing")?;
        let executed = number(&order.executed_qty)?;
        let mut filled = self.filled + fill.quantity;
        // Decimal sums must land exactly on the total the venue reports.
        if same(filled, executed) {
            filled = executed;
        }
        // Only the venue knows the size after an amendment, so it alone decides
        // that an order is finished.
        let complete = order.order_state == "FILLED" && filled >= executed;
        let mut state = order.clone();
        state.order_state = if complete {
            "FILLED"
        } else {
            "PARTIALLY_FILLED"
        }
        .into();
        // An amendment result belongs to the order state, not to a fill.
        state.action.clear();
        let bytes = order_bytes(&state, portfolio, exchange, Some(filled), Some(&fill))?;
        self.filled = filled;
        self.amount += fill.quantity * fill.price;
        self.closed |= complete;
        Ok(bytes)
    }

    /// Publishes the order state once its fills are complete.
    fn settle(&mut self, now: Instant, portfolio: &str, exchange: &str) -> Result<Option<Bytes>> {
        let Some(order) = self.order.as_ref() else {
            return Ok(None);
        };
        if self.closed {
            self.waiting = None;
            return Ok(None);
        }
        let executed = number(&order.executed_qty)?;
        if executed > self.filled && !same(executed, self.filled) {
            self.waiting.get_or_insert(now);
            return Ok(None);
        }
        self.waiting = None;
        if !terminal(order) {
            return Ok(None);
        }
        self.closed = true;
        self.publish_state(portfolio, exchange)
    }
}

impl OrderStream {
    pub fn new(portfolio: String, exchange: &'static str, started_ms: i64) -> Self {
        Self {
            portfolio,
            exchange,
            started_ms,
            orders: HashMap::new(),
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
        }
    }

    pub fn order(&mut self, value: &Value, now: Instant) -> Result<Vec<Bytes>> {
        let Some(LtpUserData::Order(order)) = ltp_user_data(value)? else {
            return Ok(vec![]);
        };
        ensure!(
            order.portfolio_id == self.portfolio && order.exchange_type == self.exchange,
            "LTP order scope mismatch"
        );
        // Orders placed by hand have no numeric ID and belong to no strategy.
        if !numeric(&order.client_order_id) || !numeric(&order.order_id) {
            return Ok(vec![]);
        }
        let live = self.orders.entry(order.order_id.clone()).or_default();
        live.touched = Some(now);
        if live.closed || matches!(order.order_state.as_str(), "REJECT" | "FAIL") {
            return Ok(vec![]);
        }
        let mut out = vec![];
        let executed = number(&order.executed_qty)?;
        let first = live.order.is_none();
        if first && executed > 0.0 && order.create_at_ms < self.started_ms {
            // Fills from before this process started are only known in total.
            live.filled = executed;
            live.amount = number(&order.executed_amount)?;
            live.inherited_until_ms = order.update_at_ms;
            live.closed = terminal(&order);
            out.extend(order_bytes(
                &order,
                &self.portfolio,
                self.exchange,
                None,
                None,
            )?);
            live.order = Some(order);
        } else {
            if live
                .order
                .as_ref()
                .is_some_and(|old| number(&old.executed_qty).is_ok_and(|old| old > executed))
            {
                return Ok(vec![]);
            }
            let new = order.order_state == "NEW";
            // Open orders, and amendment results on partly filled ones, are
            // reported at once with the fills published so far.
            let report = order.order_state == "OPEN"
                || (order.order_state == "PARTIALLY_FILLED" && !order.action.is_empty());
            live.order = Some(order);
            if new {
                return Ok(vec![]);
            }
            if report {
                out.extend(live.publish_state(&self.portfolio, self.exchange)?);
            }
        }
        let mut early = std::mem::take(&mut live.early);
        early.sort_by_key(|trade| trade.timestamp_ms);
        for trade in early {
            out.extend(Self::apply(live, trade, &self.portfolio, self.exchange)?);
        }
        out.extend(live.settle(now, &self.portfolio, self.exchange)?);
        Ok(out)
    }

    /// `rest` marks a row of the history endpoint, which splits fee and rebate.
    pub fn trade(&mut self, row: &Value, rest: bool, now: Instant) -> Result<Vec<Bytes>> {
        let trade = ExecutionEvidence::parse(row, &self.portfolio, self.exchange, rest)?;
        if !numeric(&trade.client_order_id) || !numeric(&trade.order_id) {
            return Ok(vec![]);
        }
        if !self.seen.insert(trade.transaction_id.clone()) {
            return Ok(vec![]);
        }
        self.seen_order.push_back(trade.transaction_id.clone());
        if self.seen_order.len() > MAX_SEEN {
            if let Some(old) = self.seen_order.pop_front() {
                self.seen.remove(&old);
            }
        }
        let live = self.orders.entry(trade.order_id.clone()).or_default();
        live.touched = Some(now);
        if live.order.is_none() {
            live.waiting.get_or_insert(now);
            live.early.push(trade);
            return Ok(vec![]);
        }
        let mut out = vec![];
        out.extend(Self::apply(live, trade, &self.portfolio, self.exchange)?);
        out.extend(live.settle(now, &self.portfolio, self.exchange)?);
        Ok(out)
    }

    fn apply(
        live: &mut Live,
        trade: ExecutionEvidence,
        portfolio: &str,
        exchange: &str,
    ) -> Result<Option<Bytes>> {
        if trade.timestamp_ms <= live.inherited_until_ms {
            return Ok(None);
        }
        let mut quantity = number(&trade.quantity)?;
        let covered = quantity.min(live.estimated);
        live.estimated -= covered;
        quantity -= covered;
        if quantity <= 0.0 || same(covered + quantity, covered) {
            return Ok(None);
        }
        if live.closed {
            log::error!(
                "RapidX trade beyond the finished order: order_id={} transaction_id={} quantity={quantity}",
                trade.order_id,
                trade.transaction_id
            );
            return Ok(None);
        }
        let fee = match &trade.signed_fee {
            Some(fee) => number(fee)?,
            None => {
                number(trade.fee.as_deref().unwrap_or(""))?
                    - number(trade.reported_rebate.as_deref().unwrap_or(""))?
            }
        };
        let fee_currency = [
            &trade.signed_fee_currency,
            &trade.fee_currency,
            &trade.rebate_currency,
        ]
        .into_iter()
        .flatten()
        .find(|currency| !currency.is_empty())
        .cloned()
        .unwrap_or_default();
        live.publish_fill(
            OrderFill {
                trade_id: trade.transaction_id.parse().unwrap_or(0),
                quantity,
                price: number(&trade.price)?,
                is_maker: trade.liquidity.map(|role| role == ExecutionRole::Maker),
                fee,
                fee_currency,
                realized_pnl: number(&trade.realized_pnl)?,
                time_ms: trade.timestamp_ms,
            },
            portfolio,
            exchange,
        )
    }

    /// Completes orders whose fills did not arrive, from their reported totals.
    pub fn expire(&mut self, now: Instant) -> Result<Vec<Bytes>> {
        let mut out = vec![];
        for (order_id, live) in &mut self.orders {
            if !live
                .waiting
                .is_some_and(|since| now.duration_since(since) >= FILL_WAIT)
            {
                continue;
            }
            let Some(order) = live.order.as_ref() else {
                // Without the order's type and size the trade cannot be reported.
                // The strategy's own order query settles it, as on other venues.
                log::error!(
                    "RapidX trades without an order state: order_id={order_id} trades={}",
                    live.early.len()
                );
                live.waiting = None;
                continue;
            };
            let missing = number(&order.executed_qty)? - live.filled;
            if missing > 0.0 && !same(missing + live.filled, live.filled) {
                let price = (number(&order.executed_amount)? - live.amount) / missing;
                let price = if price.is_finite() && price > 0.0 {
                    price
                } else {
                    number(&order.executed_avg_price)?
                };
                log::warn!(
                    "RapidX trade push missing: order_id={order_id} symbol={} quantity={missing} price={price}; using the order totals",
                    order.sym
                );
                let time_ms = order.update_at_ms;
                out.extend(live.publish_fill(
                    OrderFill {
                        trade_id: 0,
                        quantity: missing,
                        price,
                        is_maker: None,
                        fee: f64::NAN,
                        fee_currency: String::new(),
                        realized_pnl: f64::NAN,
                        time_ms,
                    },
                    &self.portfolio,
                    self.exchange,
                )?);
                live.estimated += missing;
            }
            out.extend(live.settle(now, &self.portfolio, self.exchange)?);
        }
        self.orders.retain(|_, live| {
            let keep = if live.closed { CLOSED_KEEP } else { IDLE_KEEP };
            live.touched
                .is_some_and(|touched| now.duration_since(touched) < keep)
        });
        Ok(out)
    }
}

#[cfg(test)]
#[path = "ltp_order_stream/tests.rs"]
mod tests;
