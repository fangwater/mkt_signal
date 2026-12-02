use anyhow::{ensure, Context, Result};
use cqg::{contract::ContractKey, price::PriceScale};
use order_common::{
    cqg_updates::Recovery,
    trade_error_code::{CQG_ACTION_NOT_SENT, CQG_CANCEL_NOT_EFFECTIVE},
    ExecutionType, Order, OrderExecutionStatus, OrderQueryOrderUpdate, OrderStatus, TimeInForce,
    TradeEngineResponse, TradeRequestType, TradingVenue,
};
use runtime_common::time_util::get_timestamp_us;
use trade_engine::{
    cqg_ws::{CancelOrderParams, NewOrderParams, UnconfirmedCancel, UnconfirmedOrderParams},
    query_request::{QueryRequestMsg, QueryRequestType},
    trade_request::PreparedTradeRequest,
};
use trade_signal::MktChannel;

use super::{
    cqg_account::CqgAccount, manager_market_rules::cqg_market_rule, monitor_channel::MonitorChannel,
};

#[derive(Debug, Clone, Copy)]
pub(crate) enum CqgAction {
    Place,
    Cancel,
}

fn retry_at(venue: TradingVenue, symbol: &str, action: CqgAction) -> i64 {
    CqgAccount::with(|account| {
        (account.venue == venue)
            .then(|| {
                account
                    .retries
                    .get(symbol)
                    .map(|retry| retry[action as usize])
            })
            .flatten()
            .unwrap_or(0)
    })
    .unwrap_or(0)
}

pub(crate) fn check_retry(
    venue: TradingVenue,
    symbol: &str,
    action: CqgAction,
    now: i64,
) -> Result<()> {
    let at = retry_at(venue, symbol, action);
    ensure!(now >= at, "CQG {symbol} deferred until {at}");
    Ok(())
}

fn defer(venue: TradingVenue, symbol: &str, action: CqgAction, at: i64) {
    CqgAccount::with_mut(|account| {
        if account.venue == venue {
            let retry = &mut account.retries.entry(symbol.to_owned()).or_default()[action as usize];
            *retry = (*retry).max(at);
        }
    });
}

pub(crate) fn validate_trade_request(request: &PreparedTradeRequest) -> Result<()> {
    let now = get_timestamp_us();
    let (account_id, venue, contract, cancel) = match request.req_type() {
        TradeRequestType::CqgNewOrder => {
            let params: NewOrderParams = serde_json::from_slice(request.params_slice())?;
            let key = params.contract.parse::<ContractKey>()?;
            let venue = key.venue();
            CqgAccount::with(|account| {
                ensure!(
                    account.id == params.account_id && account.venue == venue,
                    "CQG trade request scope mismatch"
                );
                account.check_new_order_position(key.symbol(), params.reduce_only)
            })
            .context("CQG account scope is uninitialized")??;
            if params.reduce_only {
                let order = get_order(request.client_order_id())
                    .context("missing local CQG reduce-only order")?;
                ensure!(
                    order.reduce_only
                        && order.venue == venue
                        && order.symbol == key.symbol()
                        && order.side == params.side
                        && order.quantity == params.qty as f64,
                    "CQG reduce-only request does not match its local intent"
                );
            }
            check_retry(venue, key.symbol(), CqgAction::Place, now)?;
            ensure!(
                params.valid_until_us > now,
                "CQG price validity window has ended"
            );
            let rule =
                cqg_market_rule(venue, key.symbol()).context("missing CQG contract rules")?;
            ensure!(
                rule.is_tradable(now)
                    && (1..=rule.max_order_qty).contains(&params.qty)
                    && params.qty.is_multiple_of(rule.trade_size_increment),
                "CQG contract is inactive or order size violates its contract rules"
            );

            let market = MktChannel::instance();
            let state = market
                .cqg_market_state(key.symbol(), venue)
                .context("missing CQG market state")?;
            ensure!(
                state.can_place(),
                "CQG market cannot place and match orders"
            );
            let scale = PriceScale::new(
                state
                    .correct_price_scale
                    .context("missing CQG quote price scale")?,
            )?;
            ensure!(
                scale == rule.prices.scale(),
                "CQG quote and Manager price scales disagree"
            );
            let quote = market
                .get_quote(key.symbol(), venue)
                .context("CQG execution quote is unavailable")?;
            let bid = rule.prices.exact_tick(quote.bid)?;
            let ask = rule.prices.exact_tick(quote.ask)?;
            let limit = rule.prices.exact_tick(params.limit_price)?;
            let band = rule.active_price_band(now)?;
            ensure!(
                (band.lower..=band.upper).contains(&limit),
                "CQG limit is outside the confirmed price band"
            );
            ensure!(
                bid <= ask
                    && if params.side.is_buy() {
                        limit >= ask
                    } else {
                        limit <= bid
                    },
                "CQG FAK limit is no longer marketable"
            );
            (params.account_id, venue, key, None)
        }
        TradeRequestType::CqgCancelOrder => {
            let params: CancelOrderParams = serde_json::from_slice(request.params_slice())?;
            let key = params.contract.parse::<ContractKey>()?;
            let venue = key.venue();
            check_retry(venue, key.symbol(), CqgAction::Cancel, now)?;
            ensure!(
                MktChannel::instance()
                    .cqg_market_state(key.symbol(), venue)
                    .is_none_or(|market| market.can_cancel()),
                "CQG market denies cancellations"
            );
            (params.account_id, venue, key, Some(params.chain_order_id))
        }
        _ => anyhow::bail!("invalid CQG trade request type"),
    };
    CqgAccount::with(|account| {
        ensure!(
            account.id == account_id && account.venue == venue,
            "CQG trade request scope mismatch"
        );
        let id = request.client_order_id();
        ensure!(id > 0, "invalid CQG trade request client ID");
        if let Some(chain) = cancel {
            ensure!(!chain.is_empty(), "missing CQG chain order ID");
            ensure!(
                !account.cancel_attempts.contains_key(&id),
                "CQG cancel is still unconfirmed"
            );
        }
        if let Some(manager) = MonitorChannel::try_order_manager() {
            if let Some(order) = manager.borrow().get(id) {
                ensure!(
                    order.venue == venue
                        && order.symbol == contract.symbol()
                        && !order.status.is_terminal(),
                    "CQG trade request does not match its local order"
                );
            }
        }
        Ok(())
    })
    .context("CQG account scope is uninitialized")?
}

pub(crate) fn note_trade_published(request: &PreparedTradeRequest) {
    if request.req_type() == TradeRequestType::CqgCancelOrder {
        if let Ok(params) = serde_json::from_slice::<CancelOrderParams>(request.params_slice()) {
            CqgAccount::with_mut(|account| {
                account.cancel_attempts.insert(
                    request.client_order_id(),
                    (params.chain_order_id, request.create_time()),
                );
            });
        }
    }
}

pub(crate) fn prepare_new_order(
    order: &Order,
    now: i64,
    valid_until_us: i64,
) -> Result<PreparedTradeRequest> {
    CqgAccount::with(|account| {
        ensure!(account.venue == order.venue, "CQG order venue mismatch");
        ensure!(
            order.order_type == order_common::OrderType::Limit
                && order.price.is_finite()
                && order.quantity.fract() == 0.0
                && (1.0..=((1_u64 << 53) as f64)).contains(&order.quantity),
            "CQG FAK requires a finite limit price and exact whole contracts"
        );
        if let Some(qty) = order.quantity_qv {
            ensure!(
                qty.tick_exp == 0
                    && qty.tick_i64 > 0
                    && qty.count > 0
                    && qty.tick_i64.checked_mul(qty.count) == Some(order.quantity as i64),
                "CQG order quantity disagrees with its whole-contract quantization"
            );
        }
        NewOrderParams {
            account_id: account.id,
            contract: ContractKey::new(order.venue, &order.symbol)?.to_string(),
            side: order.side,
            reduce_only: order.reduce_only,
            qty: order.quantity as u64,
            limit_price: order.price,
            valid_until_us,
        }
        .prepare(now, order.client_order_id)
    })
    .context("CQG account scope is uninitialized")?
}

pub(crate) fn prepare_cancel(order: &Order, now: i64) -> Result<PreparedTradeRequest> {
    CqgAccount::with(|account| {
        ensure!(account.venue == order.venue, "CQG cancel venue mismatch");
        let known = order
            .exchange_order_id
            .and_then(|id| account.known_order(id))
            .filter(|known| {
                known.identity.symbol == order.symbol
                    && known.identity.client_order_id == order.client_order_id
                    && !known.status.is_finished()
            })
            .context("CQG working chain identity is unavailable")?;
        let params = CancelOrderParams {
            account_id: account.id,
            contract: ContractKey::new(order.venue, &order.symbol)?.to_string(),
            chain_order_id: known.identity.chain_order_id.clone(),
        };
        params.prepare(now, order.client_order_id)
    })
    .context("CQG account scope is uninitialized")?
}

pub(crate) fn validate_query_request(bytes: &[u8]) -> Result<Option<(i64, i64)>> {
    let msg = QueryRequestMsg::parse(bytes).context("invalid CQG query request")?;
    let params: serde_json::Value = serde_json::from_slice(msg.params.as_ref())?;
    let account_id = params.get("account_id").and_then(serde_json::Value::as_i64);
    CqgAccount::with(|account| {
        ensure!(
            account_id == Some(i64::from(account.id)),
            "CQG query account mismatch"
        );
        match msg.req_type {
            QueryRequestType::CqgOrderStatus => {
                let key = params
                    .get("contract")
                    .and_then(serde_json::Value::as_str)
                    .context("missing CQG query contract")?
                    .parse::<ContractKey>()?;
                ensure!(key.venue() == account.venue, "CQG query venue mismatch");
                let lookup_id = params
                    .get("client_order_id")
                    .and_then(serde_json::Value::as_i64);
                if let Some(at) = lookup_id.and_then(|id| account.query_retries.get(&id)) {
                    ensure!(
                        get_timestamp_us() >= *at,
                        "CQG order query deferred until {at}"
                    );
                }
                Ok(lookup_id.map(|id| (msg.client_query_id, id)))
            }
            QueryRequestType::CqgHistoricalOrders => Ok(None),
            _ => anyhow::bail!("invalid CQG query request type"),
        }
    })
    .context("CQG account scope is uninitialized")?
}

pub(crate) fn order_query_params(order: &Order, lookup_id: i64) -> Result<UnconfirmedOrderParams> {
    CqgAccount::with(|account| {
        ensure!(order.venue == account.venue, "CQG query venue mismatch");
        let known = order
            .exchange_order_id
            .and_then(|id| account.known_order(id))
            .filter(|known| known.identity.symbol == order.symbol);
        let cancel = account
            .cancel_attempts
            .get(&lookup_id)
            .map(|(chain, created_us)| UnconfirmedCancel {
                chain_order_id: chain.clone(),
                created_us: *created_us,
            });
        make_order_query(
            order,
            account.id,
            lookup_id,
            known.map(|order| order.identity.order_id.clone()),
            cancel,
        )
    })
    .context("CQG account scope is uninitialized")?
}

pub(crate) fn make_order_query(
    order: &Order,
    account_id: i32,
    lookup_id: i64,
    native_order_id: Option<String>,
    cancel: Option<UnconfirmedCancel>,
) -> Result<UnconfirmedOrderParams> {
    ensure!(
        lookup_id > 0 && lookup_id == order.client_order_id && order.timestamp.create_t > 0,
        "CQG query requires original client ID and send time"
    );
    Ok(UnconfirmedOrderParams {
        account_id,
        contract: ContractKey::new(order.venue, &order.symbol)?.to_string(),
        client_order_id: lookup_id,
        sent_us: cancel
            .as_ref()
            .map_or(order.timestamp.create_t, |action| action.created_us),
        previously_received: order.exchange_order_id.is_some()
            || order.cumulative_filled_quantity != 0.0
            || order.status != OrderExecutionStatus::Commit,
        order_id: native_order_id,
        cancel,
    })
}

fn get_order(client_id: i64) -> Option<Order> {
    MonitorChannel::try_order_manager()?
        .borrow()
        .get(client_id)
        .filter(|order| order.venue.is_cqg())
}

fn may_release(order: &Order) -> bool {
    order.status == OrderExecutionStatus::Commit
        && order.exchange_order_id.is_none()
        && order.cumulative_filled_quantity == 0.0
}

fn expire_unsent(order: &Order) {
    if may_release(order) {
        let update = OrderQueryOrderUpdate::new_with_price(
            order,
            0,
            get_timestamp_us(),
            OrderStatus::Expired,
            ExecutionType::Rejected,
            0.0,
            TimeInForce::IOC,
            Some(order.price),
        );
        MonitorChannel::dispatch_cqg_local_lifecycle(&update);
        // A caller without a strategy or orphan owner still retains the terminal local intent.
        if let Some(manager) = MonitorChannel::try_order_manager() {
            manager
                .borrow_mut()
                .update(order.client_order_id, |current| {
                    if may_release(current) {
                        current.status = OrderExecutionStatus::Rejected;
                        current.set_end_time(get_timestamp_us());
                    }
                });
        }
    }
}

fn finish_recovered_cancel(client_id: i64, cl_id: &str) {
    CqgAccount::with_mut(|account| {
        if account
            .cancel_attempts
            .get(&client_id)
            .is_some_and(|(chain, created)| {
                account.cancel_cl_id(chain, client_id, *created).as_deref() == Some(cl_id)
            })
        {
            account.cancel_attempts.remove(&client_id);
        }
    });
}

fn finish_cancel(client_id: i64) {
    CqgAccount::with_mut(|account| account.cancel_attempts.remove(&client_id));
}

pub(crate) fn on_order_terminal(client_id: i64) {
    if client_id > 0 {
        finish_cancel(client_id);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionResult {
    AwaitFacts,
    Unconfirmed,
    NotSent,
    Rejected,
}

fn action_result(response: &dyn TradeEngineResponse) -> ActionResult {
    if response.is_action_result_unknown() {
        return ActionResult::Unconfirmed;
    }
    if response.status() == 429 || response.error_code() == CQG_ACTION_NOT_SENT {
        return ActionResult::NotSent;
    }
    if response.error_code() == CQG_CANCEL_NOT_EFFECTIVE
        || matches!(response.status(), 400 | 403 | 409 | 422)
    {
        return ActionResult::Rejected;
    }
    ActionResult::AwaitFacts
}

/// Action replies may resolve a send attempt, but only the orders stream carries fills.
pub(crate) fn apply_trade_response(response: &dyn TradeEngineResponse) -> bool {
    let Some(order) = get_order(response.client_order_id()) else {
        return false;
    };
    let action = match TradeRequestType::try_from(response.req_type()) {
        Ok(TradeRequestType::CqgNewOrder) => CqgAction::Place,
        Ok(TradeRequestType::CqgCancelOrder) => CqgAction::Cancel,
        _ => return false,
    };
    let result = action_result(response);
    crate::strategy::batch_exec_strategy::cqg::action_response(
        &order,
        action,
        result == ActionResult::Rejected,
        response,
    );
    match result {
        ActionResult::NotSent | ActionResult::Rejected => {
            if response.status() == 429 {
                if let Some(at) = response.cqg_retry_at_us() {
                    defer(order.venue, &order.symbol, action, at);
                }
            }
            match action {
                CqgAction::Cancel => finish_cancel(order.client_order_id),
                CqgAction::Place => expire_unsent(&order),
            }
        }
        ActionResult::AwaitFacts | ActionResult::Unconfirmed => {}
    }
    true
}

pub(crate) fn apply_recovery(recovery: Recovery) {
    match recovery {
        Recovery::Resolved {
            client_order_id,
            cl_order_id,
            symbol,
            result,
            snapshot_us,
            history_from_us,
            history_through_current,
            ..
        } => {
            let Some(order) = get_order(client_order_id) else {
                return;
            };
            if !symbol
                .parse::<ContractKey>()
                .is_ok_and(|key| key.venue() == order.venue && key.symbol() == order.symbol)
            {
                return;
            }
            let is_new = CqgAccount::with(|account| {
                account.local_client_id(&cl_order_id) == Some(client_order_id)
            })
            .unwrap_or(false);
            if is_new
                && result == "not_received"
                && snapshot_us.is_some()
                && history_from_us.is_some()
                && history_through_current
            {
                expire_unsent(&order);
            } else if !is_new && matches!(result.as_str(), "cancel_not_effective" | "rejected") {
                finish_recovered_cancel(client_order_id, &cl_order_id);
            }
        }
        Recovery::LateEvidence {
            symbol,
            chain_order_id,
            ..
        } => {
            log::warn!("CQG late order evidence joined factual reconciliation: {symbol} chain={chain_order_id}");
        }
        Recovery::Loading { .. }
        | Recovery::Ready { .. }
        | Recovery::Stale { .. }
        | Recovery::Reconciling { .. } => {}
    }
}

#[derive(serde::Deserialize)]
struct QueryResult {
    result: String,
    client_order_id: Option<i64>,
    account_id: Option<i32>,
    retry_at: Option<i64>,
    complete: Option<bool>,
    cl_order_id: Option<String>,
}

pub(crate) fn apply_query_response(client_id: i64, body: &[u8]) {
    let Some(order) = get_order(client_id) else {
        return;
    };
    let Ok(result) = serde_json::from_slice::<QueryResult>(body) else {
        return;
    };
    if let Some(at) = result.retry_at {
        CqgAccount::with_mut(|account| {
            let now = get_timestamp_us();
            account.query_retries.retain(|_, deadline| *deadline > now);
            let retry = account.query_retries.entry(client_id).or_default();
            *retry = (*retry).max(at);
        });
    }
    if result.complete != Some(true)
        || result.client_order_id != Some(client_id)
        || !CqgAccount::with(|account| result.account_id == Some(account.id)).unwrap_or(false)
    {
        return;
    }
    match result.result.as_str() {
        "not_received" => expire_unsent(&order),
        "cancel_not_effective" | "rejected" => {
            if let Some(cl_id) = result.cl_order_id {
                finish_recovered_cancel(client_id, &cl_id);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pre_trade::order_manager::PreTradeOrderRequestExt;
    use order_common::{OrderManager, OrderType, Side, TradeEngineResponseMessage};
    use runtime_common::exchange::Exchange;

    const CME: TradingVenue = TradingVenue::CmeFutures;

    fn order() -> Order {
        let mut manager = OrderManager::new(None);
        manager.create_order(
            CME,
            42,
            OrderType::Limit,
            "EP-Z26".into(),
            Side::Buy,
            3.0,
            -0.25,
            false,
            1.0,
        );
        manager.set_submit_time_and_signal_meta(42, 500, true);
        manager.get(42).unwrap()
    }

    #[test]
    fn cqg_query_builds_original_client_lookup_and_preserves_request_correlation() {
        CqgAccount::install_test_account();
        let mut order = order();
        assert_eq!(order.symbol, "EP-Z26");
        assert!(may_release(&order));
        order.set_submit_time(900);
        let (exchange, bytes) =
            crate::strategy::order_query_builder::build_order_query_request(&order, 99, 42)
                .unwrap();
        assert_eq!(exchange, "cqg");
        let wire = QueryRequestMsg::parse(&bytes).unwrap();
        assert_eq!(wire.req_type, QueryRequestType::CqgOrderStatus);
        assert_eq!(wire.client_query_id, 99);
        let params: UnconfirmedOrderParams = serde_json::from_slice(&wire.params).unwrap();
        assert_eq!(params.contract, "CME:EP-Z26");
        assert_eq!(params.client_order_id, 42);
        assert_eq!(params.account_id, 9);
        assert_eq!(params.sent_us, 500);
        assert!(!params.previously_received);
        assert_eq!(validate_query_request(&bytes).unwrap(), Some((99, 42)));
        order.exchange_order_id = Some(100);
        let params = order_query_params(&order, 42).unwrap();
        assert!(params.previously_received);
        assert!(params.order_id.is_none());
        assert!(!may_release(&order));
    }

    #[test]
    fn cqg_typed_order_keeps_negative_price_and_contracts() {
        CqgAccount::install_test_account();
        let mut order = order();
        let request = order.get_cqg_new_order_prepared(50_000).unwrap();
        assert_eq!(request.req_type(), TradeRequestType::CqgNewOrder);
        let params: NewOrderParams = serde_json::from_slice(request.params_slice()).unwrap();
        assert_eq!(
            (params.limit_price, params.qty, params.valid_until_us),
            (-0.25, 3, 50_000)
        );
        order.quantity = 1.25;
        assert!(order.get_cqg_new_order_prepared(50_000).is_err());
    }

    #[test]
    fn cqg_rate_limit_defers_only_the_matching_contract_action_and_checks_results() {
        use order_common::trade_engine_response::CQG_TRADE_RESPONSE_RETRY_AT_OFFSET;
        CqgAccount::install_test_account();
        let response = |status, code, kind: TradeRequestType| {
            TradeEngineResponseMessage::new(status, kind as u32, Exchange::Cqg as u32, 42, code)
        };
        let mut payload = [0; 64];
        let deadline = 9000_i64;
        payload[CQG_TRADE_RESPONSE_RETRY_AT_OFFSET..CQG_TRADE_RESPONSE_RETRY_AT_OFFSET + 8]
            .copy_from_slice(&deadline.to_le_bytes());
        let delayed =
            response(429, 0, TradeRequestType::CqgNewOrder).with_cqg_action_tail(&payload);
        assert_eq!(action_result(&delayed), ActionResult::NotSent);
        defer(
            CME,
            "EP-Z26",
            CqgAction::Place,
            delayed.cqg_retry_at_us().unwrap(),
        );
        defer(CME, "EP-Z26", CqgAction::Place, 8000);
        assert!(check_retry(CME, "EP-Z26", CqgAction::Place, 8999).is_err());
        assert!(check_retry(CME, "EP-Z26", CqgAction::Place, 9000).is_ok());
        assert!(check_retry(CME, "EP-M27", CqgAction::Place, 8999).is_ok());
        assert!(check_retry(CME, "EP-Z26", CqgAction::Cancel, 8999).is_ok());
        assert_eq!(
            action_result(&response(
                503,
                CQG_ACTION_NOT_SENT,
                TradeRequestType::CqgNewOrder
            )),
            ActionResult::NotSent
        );
        assert_eq!(
            action_result(&response(
                409,
                CQG_CANCEL_NOT_EFFECTIVE,
                TradeRequestType::CqgCancelOrder
            )),
            ActionResult::Rejected
        );
        assert_eq!(
            action_result(&response(
                504,
                order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
                TradeRequestType::CqgCancelOrder
            )),
            ActionResult::Unconfirmed
        );
        assert_eq!(
            action_result(&response(200, 0, TradeRequestType::CqgNewOrder)),
            ActionResult::AwaitFacts
        );
    }
}
