//! 策略只封装已有交易请求。发布由 pre_trade 负责，本地演练无发布端。
use super::*;
use crate::pre_trade::order_manager::PreTradeOrderRequestExt;
use anyhow::Context;
use signal_common::tick_math::QuantizedValue;
use trade_engine::trade_request::PreparedTradeRequest;

impl FairCrossStrategy {
    /// 与本次决策同线程消费，避免从已变化的订单重新推断方向、数量或角色。
    pub fn prepare_intent(&self, a: &Intent) -> Result<PreparedTradeRequest> {
        let v = usize::from(a.key.venue);
        let w = self
            .slots
            .get(v)
            .and_then(Option::as_ref)
            .context("no working order")?;
        ensure!(
            w.link.pending_key() == Some(a.key)
                && w.is_ioc == a.is_ioc()
                && w.desired == a.price
                && a.remaining == w.lots - w.filled
                && a.remaining != 0
                && matches!(
                    (w.stage, a.key.action),
                    (Stage::New, Action::Place)
                        | (Stage::Amending, Action::Amend)
                        | (Stage::Cancelling, Action::Cancel)
                ),
            "stale or inconsistent intent"
        );
        let shared = self.portfolio.0.borrow();
        let order = shared
            .orders
            .get_ref(w.id)
            .context("missing working order")?;
        ensure!(
            order.venue == VENUES[v]
                && order.get_strategy_id() == self.id
                && order.symbol == self.order_symbol(v)
                && order.order_type == OrderType::Limit
                && order.side == if w.side == 1 { Side::Buy } else { Side::Sell },
            "order does not belong to this strategy"
        );
        let bytes = match a.key.action {
            Action::Place => {
                let spec = shared.book.spec(self.asset).context("missing symbol")?;
                ensure!(
                    a.sizing.lots == w.lots
                        && a.sizing.reduce_only == order.reduce_only
                        && a.sizing.native_atoms
                            == i64::from(w.lots) * spec.contracts[v].native_atoms_per_lot
                        && a.sizing.base_atoms == i64::from(w.lots) * spec.base_atoms_per_lot
                        && order.quantity == a.sizing.native_atoms as f64 / ATOMS as f64
                        && order.price == a.price,
                    "order does not match risk approval"
                );
                if a.sizing.rx_small_ioc {
                    ensure!(
                        v == BINANCE
                            && w.role == Role::Protect
                            && w.is_ioc
                            && order.reduce_only
                            && spec.rx_small_ioc.allows(-w.side)
                            && self.slots[..BINANCE].iter().all(Option::is_none)
                            && shared.book.positions(self.asset)
                                == Some([0, 0, -i64::from(w.side) * i64::from(w.lots)]),
                        "RX small IOC must close the entire isolated position"
                    );
                }
                let req = order
                    .get_order_request_prepared()
                    .map_err(anyhow::Error::msg)?;
                return if w.is_ioc {
                    req.into_limit_ioc().context("unsupported limit IOC")
                } else {
                    Ok(req)
                };
            }
            Action::Cancel => order.get_order_cancel_bytes(),
            Action::Amend => order.get_order_modify_bytes(
                QuantizedValue::from_decimal(a.price).context("invalid amendment price")?,
            ),
            _ => anyhow::bail!("non-trading action"),
        }
        .map_err(anyhow::Error::msg)?;
        PreparedTradeRequest::from_bytes(&bytes).context("invalid order command")
    }
}
