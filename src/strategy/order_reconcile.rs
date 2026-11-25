use crate::strategy::order_query_parser::parse_compact_order_query_resp as parse_compact_order_query_resp_common;
pub use order_common::CUMULATIVE_FILL_ROLLBACK_EPS;
use order_common::{Order, OrderExecutionStatus, TradeEngineResponse, TradeRequestKind};
use order_common::{TimeInForce, TradingVenue};
use signal_common::tick_math::QuantizedValue;
use trade_engine::query_parsers::compact_order::CompactOrderQueryResp;

pub const ORDER_QUERY_WATCHDOG_DELAY_US: i64 = 6_000_000;

pub fn order_query_watchdog_delay_us_for_venue(
    _venue: TradingVenue,
    _binance_is_standard: bool,
) -> i64 {
    ORDER_QUERY_WATCHDOG_DELAY_US
}

pub fn order_query_watchdog_delay_us(order: &Order, binance_is_standard: bool) -> i64 {
    order_query_watchdog_delay_us_for_venue(order.venue, binance_is_standard)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingOrderQueryReason {
    OrderWatchdog,
    CancelWatchdog,
    CancelFailed,
    CancelRejected,
}

impl PendingOrderQueryReason {
    pub fn is_cancel_rejected(self) -> bool {
        matches!(self, Self::CancelRejected)
    }

    pub fn watchdog_hint(self) -> &'static str {
        match self {
            Self::CancelRejected => "CancelRejectedWatchdog触发",
            Self::CancelWatchdog | Self::CancelFailed => "CancelWatchdog触发",
            Self::OrderWatchdog => "OrderWatchdog触发",
        }
    }

    pub fn query_send_failed_trigger(self) -> &'static str {
        match self {
            Self::CancelRejected => "cancel_rejected_query_send_failed",
            Self::CancelWatchdog | Self::CancelFailed => "cancel_query_send_failed",
            Self::OrderWatchdog => "order_query_send_failed",
        }
    }
}

pub fn ambiguous_action_query_reason(
    response: &dyn TradeEngineResponse,
    cancel_reason: PendingOrderQueryReason,
) -> Option<PendingOrderQueryReason> {
    if !response.is_action_result_unknown() {
        return None;
    }
    match response.request_kind() {
        TradeRequestKind::Open => Some(PendingOrderQueryReason::OrderWatchdog),
        TradeRequestKind::Cancel => Some(cancel_reason),
        TradeRequestKind::Modify => Some(PendingOrderQueryReason::OrderWatchdog),
        TradeRequestKind::Other => None,
    }
}

pub fn qv_decimal_or_fallback(value: f64) -> String {
    QuantizedValue::from_decimal(value)
        .map(|qv| qv.decimal_string())
        .unwrap_or_else(|| format!("{value:.8}"))
}

pub fn monotonic_cumulative_fill(prev_cum: f64, incoming_cum: f64) -> f64 {
    Order::protect_cumulative_fill_value(prev_cum, incoming_cum).effective_cum
}

pub fn parse_strategy_compact_order_query_resp(
    body: &bytes::Bytes,
) -> Option<CompactOrderQueryResp> {
    let parsed = parse_compact_order_query_resp_common(body)?;
    if parsed.order_id <= 0 {
        return None;
    }
    OrderExecutionStatus::from_u8(parsed.status_u8)?;
    TimeInForce::from_u8(parsed.time_in_force_u8)?;
    if parsed.update_time_ms < 0 {
        return None;
    }
    Some(parsed)
}

#[cfg(test)]
mod tests {
    use super::{
        ambiguous_action_query_reason, monotonic_cumulative_fill,
        order_query_watchdog_delay_us_for_venue, qv_decimal_or_fallback, PendingOrderQueryReason,
        ORDER_QUERY_WATCHDOG_DELAY_US,
    };
    use order_common::trade_error_code::hyperliquid::ACTION_AMBIGUOUS;
    use order_common::{TradeEngineResponseMessage, TradeRequestType, TradingVenue};

    #[test]
    fn cqg_watchdogs_query_unknown_actions_only() {
        use order_common::trade_error_code::{
            ACTION_RESULT_UNKNOWN, CQG_ACTION_NOT_SENT, CQG_CANCEL_NOT_EFFECTIVE,
        };
        let cancel = |code, status| {
            TradeEngineResponseMessage::new(
                status,
                TradeRequestType::CqgCancelOrder as u32,
                symbol_utils::Exchange::Cqg as u32,
                7,
                code,
            )
        };
        let reason = PendingOrderQueryReason::CancelWatchdog;
        assert_eq!(
            ambiguous_action_query_reason(&cancel(ACTION_RESULT_UNKNOWN, 504), reason),
            Some(reason)
        );
        assert_eq!(
            ambiguous_action_query_reason(&cancel(CQG_ACTION_NOT_SENT, 503), reason),
            None
        );
        assert_eq!(
            ambiguous_action_query_reason(&cancel(CQG_CANCEL_NOT_EFFECTIVE, 409), reason),
            None
        );
    }

    #[test]
    fn monotonic_cumulative_fill_keeps_local_value_on_rollback() {
        assert!((monotonic_cumulative_fill(4.2, 0.0) - 4.2).abs() < 1e-12);
    }

    #[test]
    fn monotonic_cumulative_fill_accepts_forward_progress() {
        assert!((monotonic_cumulative_fill(4.2, 5.6) - 5.6).abs() < 1e-12);
    }

    #[test]
    fn qv_decimal_falls_back_for_invalid_decimal() {
        assert_eq!(qv_decimal_or_fallback(f64::NAN), "NaN");
    }

    #[test]
    fn all_venues_use_long_order_query_watchdog_delay() {
        for (venue, binance_is_standard) in [
            (TradingVenue::BinanceFutures, false),
            (TradingVenue::BinanceMargin, true),
            (TradingVenue::GateFutures, false),
            (TradingVenue::BitgetFutures, false),
            (TradingVenue::OkexFutures, false),
            (TradingVenue::BybitFutures, false),
            (TradingVenue::HyperliquidFutures, false),
        ] {
            assert_eq!(
                order_query_watchdog_delay_us_for_venue(venue, binance_is_standard),
                ORDER_QUERY_WATCHDOG_DELAY_US
            );
        }
    }

    #[test]
    fn hyperliquid_ambiguous_actions_route_to_order_status_reconciliation() {
        let open = TradeEngineResponseMessage::new(
            503,
            TradeRequestType::HyperliquidNewUMOrder as u32,
            symbol_utils::Exchange::Hyperliquid as u32,
            7,
            ACTION_AMBIGUOUS,
        );
        assert_eq!(
            ambiguous_action_query_reason(&open, PendingOrderQueryReason::CancelWatchdog),
            Some(PendingOrderQueryReason::OrderWatchdog)
        );

        let cancel = TradeEngineResponseMessage::new(
            503,
            TradeRequestType::HyperliquidCancelUMOrder as u32,
            symbol_utils::Exchange::Hyperliquid as u32,
            7,
            ACTION_AMBIGUOUS,
        );
        assert_eq!(
            ambiguous_action_query_reason(&cancel, PendingOrderQueryReason::CancelFailed),
            Some(PendingOrderQueryReason::CancelFailed)
        );
    }

    #[test]
    fn action_result_unknown_uses_request_specific_reconciliation_path() {
        for (exchange, request, expected) in [
            (
                symbol_utils::Exchange::Binance,
                TradeRequestType::BinanceNewUMOrder,
                PendingOrderQueryReason::OrderWatchdog,
            ),
            (
                symbol_utils::Exchange::Okex,
                TradeRequestType::OkexCancelUMOrder,
                PendingOrderQueryReason::CancelFailed,
            ),
            (
                symbol_utils::Exchange::Binance,
                TradeRequestType::BinanceWsModifyUMOrder,
                PendingOrderQueryReason::OrderWatchdog,
            ),
        ] {
            let response = TradeEngineResponseMessage::new(
                503,
                request as u32,
                exchange as u32,
                42,
                order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
            );
            assert_eq!(
                ambiguous_action_query_reason(&response, PendingOrderQueryReason::CancelFailed),
                Some(expected)
            );
        }
    }

    #[test]
    fn binance_unknown_result_queries_open_cancel_and_modify() {
        for code in [
            order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
            order_common::trade_error_code::binance::UNEXPECTED_RESP,
            order_common::trade_error_code::binance::TIMEOUT,
        ] {
            for (request, expected) in [
                (
                    TradeRequestType::BinanceNewMarginOrder,
                    PendingOrderQueryReason::OrderWatchdog,
                ),
                (
                    TradeRequestType::BinanceNewUMOrder,
                    PendingOrderQueryReason::OrderWatchdog,
                ),
                (
                    TradeRequestType::BinanceCancelMarginOrder,
                    PendingOrderQueryReason::CancelWatchdog,
                ),
                (
                    TradeRequestType::BinanceCancelUMOrder,
                    PendingOrderQueryReason::CancelWatchdog,
                ),
                (
                    TradeRequestType::BinanceModifyUMOrder,
                    PendingOrderQueryReason::OrderWatchdog,
                ),
            ] {
                let response = TradeEngineResponseMessage::new(
                    0,
                    request as u32,
                    symbol_utils::Exchange::Binance as u32,
                    42,
                    code,
                );
                assert_eq!(
                    ambiguous_action_query_reason(
                        &response,
                        PendingOrderQueryReason::CancelWatchdog
                    ),
                    Some(expected),
                    "{request:?} {code}"
                );
            }
        }
    }
}
