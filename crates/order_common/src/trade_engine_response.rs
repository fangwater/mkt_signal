use crate::trade_error_code::{binance, bitget, bybit, gate, hyperliquid};
use crate::TradeRequestType;
/// TradeEngineResponse trait 提供 trade engine 返回结果的通用访问接口
use symbol_utils::Exchange;

/// Hyperliquid action acknowledgements do not carry fill lifecycle fields; fills and terminal
/// states come from the authenticated private stream. Reuse that otherwise-empty tail to bind an
/// acknowledgement to the exact account and network that produced it.
pub const HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_OFFSET: usize = 31;
pub const HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_LEN: usize = 32;
pub const HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_END: usize =
    HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_OFFSET + HYPERLIQUID_TRADE_RESPONSE_ACCOUNT_HASH_LEN;

/// CQG's deferral timestamp occupies reserved padding after the lifecycle tail.
pub const CQG_TRADE_RESPONSE_RETRY_AT_OFFSET: usize = 55;
pub const CQG_TRADE_RESPONSE_RETRY_AT_END: usize = CQG_TRADE_RESPONSE_RETRY_AT_OFFSET + 8;
/// Last byte of the 64-byte trade response, unused by every venue layout (CQG retry ends at 63,
/// the Hyperliquid account hash ends at 63). trade_engine writes the restriction hint derived
/// from the exchange's error message here.
pub const TRADE_RESPONSE_RESTRICTION_HINT_OFFSET: usize = 63;
/// No restriction recognised in the error message.
pub const RESTRICTION_HINT_NONE: u8 = 0;
/// The venue accepts only reduce-only / closing orders on both sides (or refuses opening).
pub const RESTRICTION_HINT_BOTH: u8 = 1;
/// Only buy orders must be reduce-only.
pub const RESTRICTION_HINT_BUY: u8 = 2;
/// Only sell orders must be reduce-only.
pub const RESTRICTION_HINT_SELL: u8 = 3;

/// Classifies an exchange rejection message that says opening is refused / only reduce-only
/// orders are accepted, independent of the numeric code. Deliberately phrase based, so plain
/// reduce-only conflicts ("ReduceOnly Order is rejected") do not match.
pub fn restriction_hint_from_message(message: &str) -> u8 {
    let text = message.to_ascii_lowercase();
    let side_scoped = [
        "can only works with reduce",
        "can only work with reduce",
        "only works with reduce",
        "only work with reduce",
    ];
    if side_scoped.iter().any(|phrase| text.contains(phrase)) {
        if text.contains("buy order") {
            return RESTRICTION_HINT_BUY;
        }
        if text.contains("sell order") {
            return RESTRICTION_HINT_SELL;
        }
        return RESTRICTION_HINT_BOTH;
    }
    const BOTH: [&str; 12] = [
        "only reduce",
        "can only place reduce",
        "reduce-only mode",
        "reduce only mode",
        "reduceonly mode",
        "not allowed to open",
        "opening is not allowed",
        "open position is not allowed",
        "opening positions is not allowed",
        "cannot open position",
        "can not open position",
        "can't open position",
    ];
    if BOTH.iter().any(|phrase| text.contains(phrase)) {
        return RESTRICTION_HINT_BOTH;
    }
    // Unsigned product agreements (e.g. Binance -4411 TradFi-Perps) refuse every new order.
    if text.contains("agreement") && text.contains("sign") {
        return RESTRICTION_HINT_BOTH;
    }
    RESTRICTION_HINT_NONE
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeRequestKind {
    Open,
    Cancel,
    Modify,
    Other,
}

pub trait TradeEngineResponse {
    fn status(&self) -> u16;
    fn req_type(&self) -> u32;
    fn exchange(&self) -> u32;
    fn client_order_id(&self) -> i64;
    fn error_code(&self) -> i32;
    fn order_id(&self) -> Option<i64> {
        None
    }
    fn order_status_u8(&self) -> Option<u8> {
        None
    }
    fn order_update_time(&self) -> Option<i64> {
        None
    }
    fn executed_qty(&self) -> Option<f64> {
        None
    }
    fn response_price(&self) -> Option<f64> {
        None
    }

    /// Whether the HTTP layer returned 200 OK.
    ///
    /// Note: some exchanges (e.g. OKX) may still return an application error under HTTP 200.
    fn is_http_ok(&self) -> bool {
        (200..300).contains(&(self.status() as u32))
    }

    /// Semantic success for a request:
    /// - HTTP 200
    /// - application `error_code == 0`
    fn is_request_success(&self) -> bool {
        self.is_http_ok() && self.error_code() == 0
    }

    fn exchange_enum(&self) -> Option<Exchange> {
        Exchange::from_u8((self.exchange() & 0xFF) as u8)
    }

    fn request_kind(&self) -> TradeRequestKind {
        match TradeRequestType::try_from(self.req_type()) {
            Ok(
                TradeRequestType::BinanceNewUMOrder
                | TradeRequestType::BinanceWsNewUMOrder
                | TradeRequestType::BinanceWsNewMarginOrder
                | TradeRequestType::BinanceNewUMConditionalOrder
                | TradeRequestType::BinanceNewMarginOrder
                | TradeRequestType::BinanceLtpNewSpotOrder
                | TradeRequestType::OkexNewMarginOrder
                | TradeRequestType::OkexNewUMOrder
                | TradeRequestType::GateUnifiedNewOrder
                | TradeRequestType::GateFuturesNewOrder
                | TradeRequestType::BybitNewMarginOrder
                | TradeRequestType::BybitNewUMOrder
                | TradeRequestType::BitgetNewMarginOrder
                | TradeRequestType::BitgetNewUMOrder
                | TradeRequestType::BitgetNewSpotOrder
                | TradeRequestType::BitgetNewCoinFuturesOrder
                | TradeRequestType::HyperliquidNewMarginOrder
                | TradeRequestType::HyperliquidNewUMOrder
                | TradeRequestType::CqgNewOrder,
            ) => TradeRequestKind::Open,
            Ok(
                TradeRequestType::BinanceCancelUMOrder
                | TradeRequestType::BinanceWsCancelUMOrder
                | TradeRequestType::BinanceWsCancelMarginOrder
                | TradeRequestType::BinanceCancelUMConditionalOrder
                | TradeRequestType::BinanceCancelMarginOrder
                | TradeRequestType::BinanceLtpCancelSpotOrder
                | TradeRequestType::OkexCancelMarginOrder
                | TradeRequestType::OkexCancelUMOrder
                | TradeRequestType::GateUnifiedCancelOrder
                | TradeRequestType::GateFuturesCancelOrder
                | TradeRequestType::BybitCancelMarginOrder
                | TradeRequestType::BybitCancelUMOrder
                | TradeRequestType::BitgetCancelMarginOrder
                | TradeRequestType::BitgetCancelUMOrder
                | TradeRequestType::BitgetCancelSpotOrder
                | TradeRequestType::BitgetCancelCoinFuturesOrder
                | TradeRequestType::HyperliquidCancelMarginOrder
                | TradeRequestType::HyperliquidCancelUMOrder
                | TradeRequestType::CqgCancelOrder,
            ) => TradeRequestKind::Cancel,
            Ok(
                TradeRequestType::BinanceModifyUMOrder
                | TradeRequestType::BinanceStdModifyUMOrder
                | TradeRequestType::BinanceStdBatchModifyUMOrders
                | TradeRequestType::BinanceWsModifyUMOrder
                | TradeRequestType::BinanceModifyCmOrder
                | TradeRequestType::BinancePmModifyCmOrder
                | TradeRequestType::GateFuturesModifyOrder
                | TradeRequestType::BitgetModifyUMOrder
                | TradeRequestType::OkexModifyUMOrder,
            ) => TradeRequestKind::Modify,
            _ => TradeRequestKind::Other,
        }
    }

    /// Earliest UTC microsecond timestamp for a CQG action that was never sent.
    fn cqg_retry_at_us(&self) -> Option<i64> {
        None
    }

    fn is_open_request(&self) -> bool {
        self.request_kind() == TradeRequestKind::Open
    }

    fn is_cancel_request(&self) -> bool {
        self.request_kind() == TradeRequestKind::Cancel
    }

    fn is_modify_request(&self) -> bool {
        self.request_kind() == TradeRequestKind::Modify
    }

    fn is_open_rejected(&self) -> bool {
        self.is_open_request() && !self.is_request_success()
    }

    /// RapidX borrowing-pool exhaustion is a terminal constraint for this target.
    /// Keep transport failures and rate limits on their ordinary retry paths.
    fn is_rapidx_borrow_unavailable(&self) -> bool {
        self.is_open_rejected()
            && matches!(
                self.exchange_enum(),
                Some(Exchange::Binance | Exchange::Okex)
            )
            && matches!(self.error_code(), 401126 | 406017)
    }

    /// The exchange or broker refused a new order because the account sends too many requests.
    fn is_open_rate_limited(&self) -> bool {
        self.is_open_rejected()
            && (self.status() == 429 || matches!(self.error_code(), 429 | 100429))
    }

    /// The Hyperliquid action may have reached the exchange, but its WS acknowledgement was not
    /// usable. The local order must remain non-terminal until orderStatus reconciliation completes.
    fn is_hyperliquid_action_ambiguous(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Hyperliquid))
            && matches!(
                self.request_kind(),
                TradeRequestKind::Open | TradeRequestKind::Cancel | TradeRequestKind::Modify
            )
            && self.error_code() == hyperliquid::ACTION_AMBIGUOUS
    }

    fn is_action_result_unknown(&self) -> bool {
        // An asynchronous amendment ACK is not an order update.
        (self.status() == 202
            && matches!(
                TradeRequestType::try_from(self.req_type()),
                Ok(TradeRequestType::GateFuturesModifyOrder
                    | TradeRequestType::BitgetModifyUMOrder)
            ))
            || self.is_hyperliquid_action_ambiguous()
            || (matches!(
                self.request_kind(),
                TradeRequestKind::Open | TradeRequestKind::Cancel | TradeRequestKind::Modify
            ) && (self.error_code() == crate::trade_error_code::ACTION_RESULT_UNKNOWN
                || (self.exchange_enum() == Some(Exchange::Binance)
                    && matches!(
                        self.error_code(),
                        binance::UNEXPECTED_RESP | binance::TIMEOUT
                    ))))
    }

    /// Whether the order is rejected because maker-only/post-only would cross.
    ///
    /// Notes:
    /// - Binance GTX: -5022
    /// - OKX post-only sCode: 51511
    /// - Bybit 170217/170218 是 LIMIT-MAKER/PostOnly 类下单拒绝；如果交易所已接受后
    ///   再异步取消，会走订单更新里的 Cancelled/rejectReason 路径。
    /// - Gate 直接拒单时可能只返回 label=ORDER_POC；如果订单已进入订单流，则
    ///   finish_as=poc 会被解析成 Canceled，走撤单后重报路径。
    /// - Bitget post_only 穿价通常会先挂单成功再被交易所取消，应该看订单更新里的
    ///   cancelReason=post_only_fill_cancel；这里不额外按下单失败 code 识别。
    fn is_post_only_rejected(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Binance) => self.error_code() == -5022,
            Some(Exchange::Okex) => self.error_code() == 51511,
            Some(Exchange::Gate) => self.error_code() == gate::ORDER_POC,
            Some(Exchange::Bybit) => matches!(self.error_code(), 170217 | 170218),
            Some(Exchange::Bitget) => false,
            Some(Exchange::Hyperliquid) => self.error_code() == hyperliquid::POST_ONLY_REJECTED,
            _ => false,
        }
    }

    /// OKX: price is outside the allowed price-limit range (e.g. sCode=51006/51137).
    fn is_price_limit_rejected(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Okex) => matches!(self.error_code(), 51006 | 51137),
            Some(Exchange::Bybit) => matches!(self.error_code(), 110003 | 170132 | 170193),
            Some(Exchange::Hyperliquid) => self.error_code() == hyperliquid::PRICE_LIMIT_REJECTED,
            Some(Exchange::Bitget) => matches!(
                self.error_code(),
                40815 | 40816 | 22006 | 22007 | 22008 | 22009 | 22046 | 22047
            ),
            _ => false,
        }
    }

    /// Bitget generic order-placement failure. This is an open-fail bucket, not a cancel result.
    fn is_order_placement_failed(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Bitget) => {
                self.is_open_request() && matches!(self.error_code(), 43002 | 43003)
            }
            _ => false,
        }
    }

    fn is_binance_max_leverage_ratio(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Binance))
            && self.is_open_request()
            && self.error_code() == binance::MAX_LEVERAGE_RATIO
    }

    fn is_bybit_open_interest_position_limit(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Bybit))
            && self.is_open_request()
            && self.error_code() == bybit::OPEN_INTEREST_POSITION_LIMIT_EXCEEDED
    }

    fn is_bybit_collateral_not_enabled(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Bybit))
            && self.is_open_request()
            && self.error_code() == bybit::COLLATERAL_NOT_ENABLED
    }

    fn is_bybit_internal_system_error(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Bybit))
            && self.is_open_request()
            && self.error_code() == bybit::INTERNAL_SYSTEM_ERROR
    }

    fn is_bitget_position_tier_limit_exceeded(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Bitget))
            && self.is_open_request()
            && self.error_code() == bitget::POSITION_TIER_LIMIT_EXCEEDED
    }

    fn is_hyperliquid_position_limit_exceeded(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Hyperliquid))
            && self.is_open_request()
            && self.error_code() == hyperliquid::POSITION_LIMIT_EXCEEDED
    }

    fn is_bitget_max_possible_leverage_exceeded(&self) -> bool {
        matches!(self.exchange_enum(), Some(Exchange::Bitget))
            && self.is_open_request()
            && self.error_code() == bitget::MAX_POSSIBLE_LEVERAGE_EXCEEDED
    }

    /// OKX: insufficient margin / loanable assets.
    /// Gate uses string labels for errors; mapping happens in
    /// `trade_response_handle::normalize_trade_error`, which converts the
    /// labels into the synthetic codes defined in `common::trade_error_code::gate`.
    fn is_insufficient_margin(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Binance) => {
                matches!(self.error_code(), -2018 | -2019 | 51006 | 51061 | 51169)
            }
            Some(Exchange::Okex) => matches!(self.error_code(), 51008 | 51061),
            Some(Exchange::Bybit) => matches!(
                self.error_code(),
                110004
                    | 110006
                    | 110007
                    | 110012
                    | 110014
                    | 110044
                    | 110045
                    | 170131
                    | bybit::LIABILITY_OVERFLOW_SPOT_LEVERAGE
                    | bybit::PLATFORM_LOAN_AMOUNT_NOT_ENOUGH
            ),
            Some(Exchange::Bitget) => {
                matches!(
                    self.error_code(),
                    25116 | bitget::UTA_INSUFFICIENT_MARGIN | 40798 | 40800 | 43012 | 45002 | 45003
                )
            }
            Some(Exchange::Gate) => matches!(
                self.error_code(),
                gate::BALANCE_NOT_ENOUGH
                    | gate::MARGIN_NOT_ENOUGH
                    | gate::POSITION_MARGIN_TOO_LOW
                    | gate::LIQUIDITY_NOT_ENOUGH
                    | gate::AUTO_BORROW_TOO_MUCH
                    | gate::INITIAL_MARGIN_TOO_LOW
            ),
            Some(Exchange::Hyperliquid) => matches!(
                self.error_code(),
                hyperliquid::INSUFFICIENT_MARGIN | hyperliquid::INSUFFICIENT_SPOT_BALANCE
            ),
            _ => false,
        }
    }

    /// Cancel rejected / cancel failed because order is already terminal.
    ///
    /// - Binance: -2011 (CANCEL_REJECTED / Unknown order sent)
    /// - OKX: 51400 (filled/canceled/not exist)
    fn is_cancel_rejected(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Binance) => self.error_code() == -2011,
            Some(Exchange::Okex) => matches!(self.error_code(), 51400 | 51410 | 51412 | 51416),
            Some(Exchange::Gate) => self.error_code() == gate::ORDER_NOT_FOUND,
            Some(Exchange::Bybit) => matches!(
                self.error_code(),
                110001
                    | 110008
                    | 110010
                    | 170139
                    | 170142
                    | 170143
                    | 170145
                    | 170190
                    | 170191
                    | bybit::ORDER_NOT_FOUND
            ),
            Some(Exchange::Bitget) => {
                matches!(
                    self.error_code(),
                    22001 | 25204 | 43001 | 43004 | 45031 | 45055 | 45057
                )
            }
            Some(Exchange::Hyperliquid) => self.error_code() == hyperliquid::ORDER_NOT_FOUND,
            _ => false,
        }
    }

    /// Cancel has no further action value (re-cancel will not help); query-only is appropriate.
    ///
    /// - Binance: -2011 (already terminal / unknown order)
    /// - OKX:
    ///   - 51400: filled/canceled/not exist
    ///   - 51410: canceling/settling (cancel already in progress)
    ///   - 51416: cancel not supported (triggered order)
    ///
    /// Note: OKX 51412 is a timeout; query first, but re-cancel may still be useful if order remains live.
    fn is_cancel_not_cancellable(&self) -> bool {
        match self.exchange_enum() {
            Some(Exchange::Binance) => self.error_code() == -2011,
            Some(Exchange::Okex) => matches!(self.error_code(), 51400 | 51410 | 51416),
            Some(Exchange::Gate) => self.error_code() == gate::ORDER_NOT_FOUND,
            Some(Exchange::Bybit) => matches!(
                self.error_code(),
                110001
                    | 110008
                    | 110010
                    | 170139
                    | 170142
                    | 170143
                    | 170145
                    | 170190
                    | 170191
                    | bybit::ORDER_NOT_FOUND
            ),
            Some(Exchange::Bitget) => {
                matches!(
                    self.error_code(),
                    22001 | 25204 | 43001 | 43004 | 45031 | 45055 | 45057
                )
            }
            Some(Exchange::Hyperliquid) => self.error_code() == hyperliquid::ORDER_NOT_FOUND,
            _ => false,
        }
    }

    /// Generic "aggressive price rejected" bucket used by hedge retry logic.
    fn is_aggressive_price_rejected(&self) -> bool {
        self.is_post_only_rejected() || self.is_price_limit_rejected()
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn restriction_hint_matches_exchange_phrases_only() {
        use super::*;
        for (message, hint) in [
            ("Futures Trading Quantitative Rules violated, only reduceOnly order is allowed, please try again later.", RESTRICTION_HINT_BOTH),
            ("Symbol is under position risk control, only reduce-only order is allowed.", RESTRICTION_HINT_BOTH),
            ("Symbol is under position risk control, buy order can only works with reduce-only.", RESTRICTION_HINT_BUY),
            ("Symbol is under position risk control, sell order can only works with reduce-only.", RESTRICTION_HINT_SELL),
            ("User can only place reduce only order", RESTRICTION_HINT_BOTH),
            ("Restricted account permission: can only place reduceOnly order on the symbol.", RESTRICTION_HINT_BOTH),
            ("Please sign TradFi-Perps agreement contract fapi.", RESTRICTION_HINT_BOTH),
            ("ReduceOnly Order is rejected.", RESTRICTION_HINT_NONE),
            ("ReduceOnly Order Failed. Please check your existing position and open orders", RESTRICTION_HINT_NONE),
            ("Margin is insufficient.", RESTRICTION_HINT_NONE),
            ("Order would immediately match and take.", RESTRICTION_HINT_NONE),
        ] {
            assert_eq!(restriction_hint_from_message(message), hint, "{message}");
        }
    }

    #[test]
    fn restriction_hint_tail_round_trips_and_ignores_unknown_values() {
        use super::*;
        let mut payload = [0u8; 64];
        payload[TRADE_RESPONSE_RESTRICTION_HINT_OFFSET] = RESTRICTION_HINT_SELL;
        let message = TradeEngineResponseMessage::new(400, 1, 1, 7, -9999)
            .with_restriction_hint_tail(&payload);
        assert_eq!(message.restriction_hint(), RESTRICTION_HINT_SELL);
        payload[TRADE_RESPONSE_RESTRICTION_HINT_OFFSET] = 200;
        let message = TradeEngineResponseMessage::new(400, 1, 1, 7, -9999)
            .with_restriction_hint_tail(&payload);
        assert_eq!(message.restriction_hint(), RESTRICTION_HINT_NONE);
        assert_eq!(
            TradeEngineResponseMessage::new(400, 1, 1, 7, -9999)
                .with_restriction_hint_tail(&payload[..22])
                .restriction_hint(),
            RESTRICTION_HINT_NONE
        );
    }

    use super::*;

    #[test]
    fn rapidx_borrow_exhaustion_only_classifies_rejected_opens() {
        for (exchange, open, cancel) in [
            (
                Exchange::Binance,
                TradeRequestType::BinanceLtpNewSpotOrder,
                TradeRequestType::BinanceLtpCancelSpotOrder,
            ),
            (
                Exchange::Okex,
                TradeRequestType::OkexNewMarginOrder,
                TradeRequestType::OkexCancelMarginOrder,
            ),
        ] {
            for code in [401126, 406017] {
                for status in [200, 400] {
                    let response = TradeEngineResponseMessage::new(
                        status,
                        open as u32,
                        exchange as u32,
                        123,
                        code,
                    );
                    assert!(response.is_rapidx_borrow_unavailable());
                }
                let response =
                    TradeEngineResponseMessage::new(400, cancel as u32, exchange as u32, 123, code);
                assert!(!response.is_rapidx_borrow_unavailable());
            }
            for code in [0, 429, 401034, -2019, 51008] {
                let response =
                    TradeEngineResponseMessage::new(200, open as u32, exchange as u32, 123, code);
                assert!(!response.is_rapidx_borrow_unavailable());
            }
        }
        let unrelated = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewUMOrder as u32,
            Exchange::Bybit as u32,
            123,
            401126,
        );
        assert!(!unrelated.is_rapidx_borrow_unavailable());
    }

    #[test]
    fn is_success_requires_http_ok_and_no_error_code() {
        let ok = TradeEngineResponseMessage::new(200, 1, 1, 123, 0);
        assert!(ok.is_http_ok());
        assert!(ok.is_request_success());

        let ok_ws = TradeEngineResponseMessage::new(206, 1, 1, 123, 0);
        assert!(ok_ws.is_http_ok());
        assert!(ok_ws.is_request_success());

        let okx_err = TradeEngineResponseMessage::new(200, 1, 1, 123, 51006);
        assert!(okx_err.is_http_ok());
        assert!(!okx_err.is_request_success());

        let http_err = TradeEngineResponseMessage::new(400, 1, 1, 123, -2011);
        assert!(!http_err.is_http_ok());
        assert!(!http_err.is_request_success());
    }

    #[test]
    fn classifies_all_binance_modify_transports() {
        for req_type in [
            TradeRequestType::BinanceModifyUMOrder,
            TradeRequestType::BinanceStdModifyUMOrder,
            TradeRequestType::BinanceStdBatchModifyUMOrders,
            TradeRequestType::BinanceWsModifyUMOrder,
        ] {
            let response = TradeEngineResponseMessage::new(
                200,
                req_type as u32,
                symbol_utils::Exchange::Binance as u32,
                42,
                0,
            );
            assert!(response.is_modify_request());
            assert!(!response.is_open_request());
            assert!(!response.is_cancel_request());
        }
    }

    #[test]
    fn futures_reprice_keeps_order_identity() {
        for (market, req) in [
            (Exchange::Gate, TradeRequestType::GateFuturesModifyOrder),
            (Exchange::Bitget, TradeRequestType::BitgetModifyUMOrder),
        ] {
            assert_eq!(TradeRequestType::try_from(req as u32), Ok(req));
            assert!(!req.is_new_order());
            let ack = TradeEngineResponseMessage::new(202, req as u32, market as u32, 42, 0);
            assert!(ack.is_modify_request());
            assert!(!ack.is_open_request() && !ack.is_cancel_request());
            assert!(ack.is_action_result_unknown());
            let reject = TradeEngineResponseMessage::new(400, req as u32, market as u32, 42, 1);
            assert!(!reject.is_action_result_unknown() && !reject.is_request_success());
            assert!(!reject.is_open_rejected());
        }
    }

    #[test]
    fn detects_binance_cancel_rejected() {
        let binance_ex = symbol_utils::Exchange::Binance as u32;
        let resp = TradeEngineResponseMessage::new(200, 1, binance_ex, 123, -2011);
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_okx_cancel_rejected() {
        let okx_ex = symbol_utils::Exchange::Okex as u32;
        let resp = TradeEngineResponseMessage::new(200, 1, okx_ex, 123, 51400);
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_okx_canceling_or_settling() {
        let okx_ex = symbol_utils::Exchange::Okex as u32;
        let resp = TradeEngineResponseMessage::new(200, 1, okx_ex, 123, 51410);
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_okx_cancel_timeout() {
        let okx_ex = symbol_utils::Exchange::Okex as u32;
        let resp = TradeEngineResponseMessage::new(200, 1, okx_ex, 123, 51412);
        assert!(resp.is_cancel_rejected());
        assert!(!resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_okx_cancel_not_supported_triggered() {
        let okx_ex = symbol_utils::Exchange::Okex as u32;
        let resp = TradeEngineResponseMessage::new(200, 1, okx_ex, 123, 51416);
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_gate_order_not_found_cancel() {
        let gate_ex = symbol_utils::Exchange::Gate as u32;
        let resp = TradeEngineResponseMessage::new(400, 1, gate_ex, 123, gate::ORDER_NOT_FOUND);
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_bybit_order_not_found_cancel() {
        let bybit_ex = symbol_utils::Exchange::Bybit as u32;
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitCancelMarginOrder as u32,
            bybit_ex,
            123,
            bybit::ORDER_NOT_FOUND,
        );
        assert!(resp.is_cancel_request());
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_hyperliquid_order_not_found_cancel() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::HyperliquidCancelUMOrder as u32,
            symbol_utils::Exchange::Hyperliquid as u32,
            123,
            hyperliquid::ORDER_NOT_FOUND,
        );
        assert!(resp.is_cancel_request());
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_hyperliquid_insufficient_margin() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::HyperliquidNewUMOrder as u32,
            symbol_utils::Exchange::Hyperliquid as u32,
            123,
            hyperliquid::INSUFFICIENT_MARGIN,
        );
        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_insufficient_margin());
    }

    #[test]
    fn hyperliquid_position_limit_is_open_only_and_exchange_scoped() {
        for (request, exchange, expected) in [
            (
                TradeRequestType::HyperliquidNewUMOrder,
                Exchange::Hyperliquid,
                true,
            ),
            (
                TradeRequestType::HyperliquidCancelUMOrder,
                Exchange::Hyperliquid,
                false,
            ),
            (TradeRequestType::BybitNewUMOrder, Exchange::Bybit, false),
        ] {
            let response = TradeEngineResponseMessage::new(
                400,
                request as u32,
                exchange as u32,
                42,
                hyperliquid::POSITION_LIMIT_EXCEEDED,
            );
            assert_eq!(response.is_hyperliquid_position_limit_exceeded(), expected);
            assert!(!response.is_insufficient_margin());
        }
    }

    #[test]
    fn detects_hyperliquid_ambiguous_open_and_cancel_only() {
        for req_type in [
            TradeRequestType::HyperliquidNewUMOrder,
            TradeRequestType::HyperliquidCancelMarginOrder,
        ] {
            let resp = TradeEngineResponseMessage::new(
                503,
                req_type as u32,
                symbol_utils::Exchange::Hyperliquid as u32,
                123,
                hyperliquid::ACTION_AMBIGUOUS,
            );
            assert!(resp.is_hyperliquid_action_ambiguous());
        }

        let wrong_exchange = TradeEngineResponseMessage::new(
            503,
            TradeRequestType::BinanceWsNewUMOrder as u32,
            symbol_utils::Exchange::Binance as u32,
            123,
            hyperliquid::ACTION_AMBIGUOUS,
        );
        assert!(!wrong_exchange.is_hyperliquid_action_ambiguous());
    }

    #[test]
    fn binance_unknown_execution_errors_require_query_only_for_order_actions() {
        for code in [binance::UNEXPECTED_RESP, binance::TIMEOUT] {
            for req_type in [
                TradeRequestType::BinanceNewMarginOrder,
                TradeRequestType::BinanceNewUMOrder,
                TradeRequestType::BinanceCancelMarginOrder,
                TradeRequestType::BinanceModifyUMOrder,
            ] {
                let response = TradeEngineResponseMessage::new(
                    400,
                    req_type as u32,
                    Exchange::Binance as u32,
                    42,
                    code,
                );
                assert!(response.is_action_result_unknown(), "{req_type:?} {code}");
            }
            let wrong_exchange = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::OkexNewUMOrder as u32,
                Exchange::Okex as u32,
                42,
                code,
            );
            assert!(!wrong_exchange.is_action_result_unknown());
            let non_order = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::BinanceUMSetLeverage as u32,
                Exchange::Binance as u32,
                42,
                code,
            );
            assert!(!non_order.is_action_result_unknown());
        }
        for code in [-2010, -2027, -1008] {
            let rejected = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::BinanceNewMarginOrder as u32,
                Exchange::Binance as u32,
                42,
                code,
            );
            assert!(!rejected.is_action_result_unknown());
        }
    }

    #[test]
    fn distinguishes_binance_new_order_reject_from_insufficient_margin_codes() {
        let binance_ex = symbol_utils::Exchange::Binance as u32;
        let new_order_rejected = TradeEngineResponseMessage::new(400, 1, binance_ex, 123, -2010);
        let balance_insufficient = TradeEngineResponseMessage::new(400, 1, binance_ex, 123, -2018);
        let margin_insufficient = TradeEngineResponseMessage::new(400, 1, binance_ex, 123, -2019);
        let max_borrowable_exceeded =
            TradeEngineResponseMessage::new(400, 1, binance_ex, 123, 51006);
        let loanable_unavailable = TradeEngineResponseMessage::new(400, 1, binance_ex, 123, 51061);
        let collateral_cap = TradeEngineResponseMessage::new(400, 1, binance_ex, 123, 51169);

        assert!(!new_order_rejected.is_insufficient_margin());
        assert!(balance_insufficient.is_insufficient_margin());
        assert!(margin_insufficient.is_insufficient_margin());
        assert!(max_borrowable_exceeded.is_insufficient_margin());
        assert!(loanable_unavailable.is_insufficient_margin());
        assert!(collateral_cap.is_insufficient_margin());
    }

    #[test]
    fn detects_bybit_platform_loan_amount_not_enough_as_insufficient_margin() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewMarginOrder as u32,
            symbol_utils::Exchange::Bybit as u32,
            123,
            bybit::PLATFORM_LOAN_AMOUNT_NOT_ENOUGH,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_insufficient_margin());
    }

    #[test]
    fn detects_bybit_liability_overflow_as_insufficient_margin() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewMarginOrder as u32,
            symbol_utils::Exchange::Bybit as u32,
            123,
            bybit::LIABILITY_OVERFLOW_SPOT_LEVERAGE,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_insufficient_margin());
    }

    #[test]
    fn detects_binance_max_leverage_ratio_as_open_reject_only() {
        let binance_ex = symbol_utils::Exchange::Binance as u32;
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BinanceNewUMOrder as u32,
            binance_ex,
            123,
            binance::MAX_LEVERAGE_RATIO,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_binance_max_leverage_ratio());
        assert!(!resp.is_insufficient_margin());

        let cancel_resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BinanceCancelUMOrder as u32,
            binance_ex,
            123,
            binance::MAX_LEVERAGE_RATIO,
        );
        assert!(!cancel_resp.is_binance_max_leverage_ratio());
    }

    #[test]
    fn detects_bybit_open_interest_position_limit() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewUMOrder as u32,
            symbol_utils::Exchange::Bybit as u32,
            123,
            bybit::OPEN_INTEREST_POSITION_LIMIT_EXCEEDED,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_bybit_open_interest_position_limit());
        assert!(!resp.is_insufficient_margin());
    }

    #[test]
    fn detects_bybit_collateral_not_enabled() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewMarginOrder as u32,
            symbol_utils::Exchange::Bybit as u32,
            123,
            bybit::COLLATERAL_NOT_ENABLED,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_bybit_collateral_not_enabled());
        assert!(!resp.is_insufficient_margin());
    }

    #[test]
    fn detects_bybit_internal_system_error() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BybitNewMarginOrder as u32,
            symbol_utils::Exchange::Bybit as u32,
            123,
            bybit::INTERNAL_SYSTEM_ERROR,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_bybit_internal_system_error());
        assert!(!resp.is_insufficient_margin());
    }

    #[test]
    fn detects_gate_initial_margin_low_as_insufficient_margin() {
        let gate_ex = symbol_utils::Exchange::Gate as u32;
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::GateUnifiedNewOrder as u32,
            gate_ex,
            123,
            gate::INITIAL_MARGIN_TOO_LOW,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_insufficient_margin());
    }

    #[test]
    fn detects_bitget_lending_limit_as_insufficient_margin() {
        let bitget_ex = symbol_utils::Exchange::Bitget as u32;
        let lending_limit = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetNewMarginOrder as u32,
            bitget_ex,
            123,
            25116,
        );

        assert!(lending_limit.is_open_request());
        assert!(lending_limit.is_open_rejected());
        assert!(lending_limit.is_insufficient_margin());
    }

    #[test]
    fn detects_bitget_position_tier_limit_as_open_reject_only() {
        let bitget_ex = symbol_utils::Exchange::Bitget as u32;
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetNewUMOrder as u32,
            bitget_ex,
            123,
            bitget::POSITION_TIER_LIMIT_EXCEEDED,
        );

        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_bitget_position_tier_limit_exceeded());
        assert!(!resp.is_insufficient_margin());

        let cancel_resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetCancelUMOrder as u32,
            bitget_ex,
            123,
            bitget::POSITION_TIER_LIMIT_EXCEEDED,
        );
        assert!(cancel_resp.is_cancel_request());
        assert!(!cancel_resp.is_bitget_position_tier_limit_exceeded());
    }

    #[test]
    fn detects_bitget_order_not_exist_cancel_as_terminal() {
        let bitget_ex = symbol_utils::Exchange::Bitget as u32;
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetCancelMarginOrder as u32,
            bitget_ex,
            123,
            25204,
        );

        assert!(resp.is_cancel_request());
        assert!(resp.is_cancel_rejected());
        assert!(resp.is_cancel_not_cancellable());
    }

    #[test]
    fn detects_open_rejected_by_req_kind() {
        let okx_new = TradeEngineResponseMessage::new(
            200,
            TradeRequestType::OkexNewUMOrder as u32,
            symbol_utils::Exchange::Okex as u32,
            123,
            51511,
        );
        assert!(okx_new.is_open_request());
        assert!(okx_new.is_open_rejected());

        let okx_cancel = TradeEngineResponseMessage::new(
            200,
            TradeRequestType::OkexCancelUMOrder as u32,
            symbol_utils::Exchange::Okex as u32,
            123,
            51400,
        );
        assert!(okx_cancel.is_cancel_request());
        assert!(!okx_cancel.is_open_rejected());
    }

    #[test]
    fn detects_bitget_order_placement_failed_as_open_fail() {
        let bitget_ex = symbol_utils::Exchange::Bitget as u32;
        for code in [43002, 43003] {
            let resp = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::BitgetNewUMOrder as u32,
                bitget_ex,
                123,
                code,
            );
            assert!(resp.is_open_request());
            assert!(resp.is_open_rejected());
            assert!(resp.is_order_placement_failed());

            let cancel_resp = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::BitgetCancelUMOrder as u32,
                bitget_ex,
                123,
                code,
            );
            assert!(cancel_resp.is_cancel_request());
            assert!(!cancel_resp.is_order_placement_failed());
        }
    }

    #[test]
    fn detects_bybit_post_only_rejected_by_venue_and_code() {
        let bybit_ex = symbol_utils::Exchange::Bybit as u32;
        for code in [170217, 170218] {
            let resp = TradeEngineResponseMessage::new(
                400,
                TradeRequestType::BybitNewUMOrder as u32,
                bybit_ex,
                123,
                code,
            );
            assert!(resp.is_open_request());
            assert!(resp.is_open_rejected());
            assert!(resp.is_post_only_rejected());
            assert!(resp.is_aggressive_price_rejected());
        }

        let same_code_on_bitget = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetNewUMOrder as u32,
            symbol_utils::Exchange::Bitget as u32,
            123,
            170217,
        );
        assert!(!same_code_on_bitget.is_post_only_rejected());
    }

    #[test]
    fn detects_gate_post_only_rejected_by_venue_and_synthetic_code() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::GateFuturesNewOrder as u32,
            symbol_utils::Exchange::Gate as u32,
            123,
            gate::ORDER_POC,
        );
        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_post_only_rejected());
        assert!(resp.is_aggressive_price_rejected());

        let same_code_on_bitget = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::BitgetNewUMOrder as u32,
            symbol_utils::Exchange::Bitget as u32,
            123,
            gate::ORDER_POC,
        );
        assert!(!same_code_on_bitget.is_post_only_rejected());
    }

    #[test]
    fn detects_gate_auto_borrow_too_much_as_insufficient_margin() {
        let resp = TradeEngineResponseMessage::new(
            400,
            TradeRequestType::GateUnifiedNewOrder as u32,
            symbol_utils::Exchange::Gate as u32,
            123,
            gate::AUTO_BORROW_TOO_MUCH,
        );
        assert!(resp.is_open_request());
        assert!(resp.is_open_rejected());
        assert!(resp.is_insufficient_margin());
    }
}

/// trade engine 返回的通用消息
#[derive(Debug, Clone)]
pub struct TradeEngineResponseMessage {
    status: u16,
    req_type: u32,
    exchange: u32,
    client_order_id: i64,
    error_code: i32,
    order_id: i64,
    order_status_u8: u8,
    order_update_time: i64,
    executed_qty: f64,
    response_price: f64,
    cqg_retry_at_us: Option<i64>,
    restriction_hint: u8,
}

impl TradeEngineResponseMessage {
    pub fn new(
        status: u16,
        req_type: u32,
        exchange: u32,
        client_order_id: i64,
        error_code: i32,
    ) -> Self {
        Self {
            status,
            req_type,
            exchange,
            client_order_id,
            error_code,
            order_id: 0,
            order_status_u8: 0,
            order_update_time: 0,
            executed_qty: 0.0,
            response_price: 0.0,
            cqg_retry_at_us: None,
            restriction_hint: RESTRICTION_HINT_NONE,
        }
    }

    pub fn new_with_tail(
        status: u16,
        req_type: u32,
        exchange: u32,
        client_order_id: i64,
        error_code: i32,
        order_id: i64,
        order_status_u8: u8,
        order_update_time: i64,
        executed_qty: f64,
        response_price: f64,
    ) -> Self {
        Self {
            status,
            req_type,
            exchange,
            client_order_id,
            error_code,
            order_id,
            order_status_u8,
            order_update_time,
            executed_qty,
            response_price,
            cqg_retry_at_us: None,
            restriction_hint: RESTRICTION_HINT_NONE,
        }
    }

    /// Reads the message-derived restriction hint written by trade_engine (0 for older engines).
    pub fn with_restriction_hint_tail(mut self, payload: &[u8]) -> Self {
        self.restriction_hint = payload
            .get(TRADE_RESPONSE_RESTRICTION_HINT_OFFSET)
            .copied()
            .filter(|hint| *hint <= RESTRICTION_HINT_SELL)
            .unwrap_or(RESTRICTION_HINT_NONE);
        self
    }

    pub fn restriction_hint(&self) -> u8 {
        self.restriction_hint
    }

    pub fn with_cqg_action_tail(mut self, payload: &[u8]) -> Self {
        if self.exchange == Exchange::Cqg as u32 && self.status == 429 {
            self.cqg_retry_at_us = payload
                .get(CQG_TRADE_RESPONSE_RETRY_AT_OFFSET..CQG_TRADE_RESPONSE_RETRY_AT_END)
                .and_then(|bytes| bytes.try_into().ok())
                .map(i64::from_le_bytes)
                .filter(|&us| us > 0);
        }
        self
    }

    pub fn order_id_raw(&self) -> i64 {
        self.order_id
    }

    pub fn order_status_u8_raw(&self) -> u8 {
        self.order_status_u8
    }

    pub fn order_update_time_raw(&self) -> i64 {
        self.order_update_time
    }

    pub fn executed_qty_raw(&self) -> f64 {
        self.executed_qty
    }

    pub fn response_price_raw(&self) -> f64 {
        self.response_price
    }
}

impl TradeEngineResponse for TradeEngineResponseMessage {
    fn status(&self) -> u16 {
        self.status
    }

    fn req_type(&self) -> u32 {
        self.req_type
    }

    fn exchange(&self) -> u32 {
        self.exchange
    }

    fn client_order_id(&self) -> i64 {
        self.client_order_id
    }

    fn error_code(&self) -> i32 {
        self.error_code
    }

    fn order_id(&self) -> Option<i64> {
        if self.order_id > 0 {
            Some(self.order_id)
        } else {
            None
        }
    }

    fn order_status_u8(&self) -> Option<u8> {
        if self.order_status_u8 > 0 {
            Some(self.order_status_u8)
        } else {
            None
        }
    }

    fn cqg_retry_at_us(&self) -> Option<i64> {
        self.cqg_retry_at_us
    }

    fn order_update_time(&self) -> Option<i64> {
        (self.order_update_time > 0).then_some(self.order_update_time)
    }

    fn executed_qty(&self) -> Option<f64> {
        if self.executed_qty > 0.0 {
            Some(self.executed_qty)
        } else {
            None
        }
    }

    fn response_price(&self) -> Option<f64> {
        if self.response_price > 0.0 {
            Some(self.response_price)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod cqg_wire_tests {
    use super::*;

    #[test]
    fn cqg_retry_at_uses_independent_wire_field() {
        let mut payload = [0_u8; 64];
        payload[CQG_TRADE_RESPONSE_RETRY_AT_OFFSET..CQG_TRADE_RESPONSE_RETRY_AT_END]
            .copy_from_slice(&456_i64.to_le_bytes());
        let response = |exchange: Exchange| {
            TradeEngineResponseMessage::new_with_tail(
                429,
                TradeRequestType::CqgNewOrder as u32,
                exchange as u32,
                8,
                0,
                0,
                0,
                123,
                0.0,
                0.0,
            )
            .with_cqg_action_tail(&payload)
        };
        let cqg = response(Exchange::Cqg);
        assert_eq!(cqg.cqg_retry_at_us(), Some(456));
        assert_eq!(cqg.order_update_time(), Some(123));
        let existing = response(Exchange::Binance);
        assert_eq!(existing.cqg_retry_at_us(), None);
        assert_eq!(existing.order_update_time(), Some(123));
    }
}
