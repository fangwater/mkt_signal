/// RapidX/LTP business error codes documented at
/// https://apidocliquidity.readme.io/docs/error-codes.md (reviewed 2026-12-28).
/// Check the exact code sets with scripts/fair_cross/check_ltp_codes.py.
///
/// Keep this table exact rather than inferring meaning from numeric ranges: the
/// upstream families are intentionally sparse and non-contiguous.
pub const DOCUMENTED_ERROR_CODES: &[(i32, &str)] = &[
    (501, "Client error"),
    (1000, "Invalid parameter format"),
    (1001, "Missing required parameter"),
    (1002, "Request parameter validation failed"),
    (2000, "API verification failed"),
    (2001, "IP address is not on the API key whitelist"),
    (2002, "API authorization invalid"),
    (2003, "API key not permitted on endpoint"),
    (2004, "Required API permission missing"),
    (4000, "Invalid login session"),
    (7000, "Nonce is invalid"),
    (100001, "User does not exist"),
    (100002, "Invalid user status"),
    (100003, "Invalid user type"),
    (100018, "API key not found or disabled"),
    (100041, "API key has been frozen"),
    (100400, "Invalid request parameters"),
    (100429, "Too many requests"),
    (200009, "Transfer record does not exist"),
    (400000, "Invalid parameter"),
    (400001, "Daily time limit exceeded"),
    (400002, "Page size exceeds the allowed limit"),
    (400003, "Page number exceeds the allowed limit"),
    (400004, "startTime must be earlier than endTime"),
    (400005, "startTime must not be in the future"),
    (400006, "endTime must be in the future"),
    (400007, "Invalid limit value"),
    (400008, "Request error"),
    (400009, "Missing required parameter"),
    (400010, "Exchange error"),
    (400011, "Order processing temporarily unavailable"),
    (400012, "Service temporarily unavailable while loading data"),
    (400013, "Request timeout"),
    (401000, "Invalid portfolioId"),
    (401001, "clientOrderId must be fewer than 64 characters"),
    (401002, "Invalid side"),
    (401003, "Invalid orderType"),
    (401004, "Invalid timeInForce"),
    (401005, "Invalid orderQty"),
    (401006, "Invalid limitPrice"),
    (401007, "orderId must be exactly 16 digits"),
    (401008, "Either orderId or clientOrderId must be provided"),
    (401009, "clientOrderId already exists"),
    (401010, "Portfolio not found for this user"),
    (401011, "Symbol not supported"),
    (401012, "Price is invalid"),
    (
        401013,
        "Order quantity precision exceeds the allowed precision",
    ),
    (401014, "Order quantity is below the minimum"),
    (
        401015,
        "Order price precision exceeds the allowed precision",
    ),
    (401016, "Order price is below the minimum"),
    (401017, "Order amount is below the minimum notional"),
    (401018, "Order not found"),
    (401019, "Order cannot be cancelled"),
    (401020, "Invalid orderId value"),
    (401021, "Invalid quoteOrderQty"),
    (401022, "Invalid userId from gateway"),
    (401023, "Invalid exchange type"),
    (401024, "Invalid quoteOrderQty"),
    (401025, "Order quantity exceeds the maximum"),
    (
        401026,
        "Order notional exceeds the maximum market quote size",
    ),
    (
        401027,
        "Order quantity exceeds the maximum market base size",
    ),
    (
        401028,
        "Order notional is below the minimum market quote size",
    ),
    (
        401029,
        "Order quantity is below the minimum market base size",
    ),
    (401030, "Order query symbol must be paired with business"),
    (401031, "Precision information not found"),
    (401032, "Position not found"),
    (401033, "Invalid leverage"),
    (401034, "Requested leverage exceeds the maximum"),
    (401035, "Asset does not exist"),
    (401036, "Insufficient available balance to set leverage"),
    (401037, "Leverage must be set before placing orders"),
    (401038, "An open close order exists"),
    (401039, "Invalid begin parameter"),
    (401040, "Invalid end parameter"),
    (401041, "Symbol must use PERP business type"),
    (401042, "Market orders do not support GTX"),
    (401043, "An open order exists"),
    (401044, "Open order count exceeds the limit"),
    (
        401045,
        "Account is under risk control; order placement suspended",
    ),
    (401046, "Exchange account is not initialized"),
    (401047, "Reduce-only side must oppose the current position"),
    (401048, "Cannot place reduce-only order with zero position"),
    (401049, "Invalid reduceOnly value"),
    (401050, "Invalid statementType"),
    (401051, "clientOrderId may only contain letters and numbers"),
    (401052, "GTX order rejected because it would not be maker"),
    (401053, "Exchange account restricted; cannot close position"),
    (401054, "Open order count exceeds the limit"),
    (401055, "Insufficient available balance"),
    (
        401056,
        "Unrealized loss leaves insufficient available margin",
    ),
    (401057, "Insufficient frozen balance"),
    (401058, "Insufficient available margin"),
    (401059, "Better-priced reduce-only order already exists"),
    (
        401060,
        "Position notional exceeds the current leverage limit",
    ),
    (401061, "Order placement forbidden for this portfolioId"),
    (401062, "Insufficient exchange account balance"),
    (401063, "Insufficient exchange account available balance"),
    (401064, "No account matches the specified criteria"),
    (401066, "Exchange account group not found"),
    (401067, "Unsupported business type"),
    (
        401068,
        "Reduce-only order cancelled because a better-priced order exists",
    ),
    (401069, "Invalid businessType"),
    (401070, "Open position exceeds the maximum notional limit"),
    (401071, "Order quantity must be a multiple of lotSize"),
    (401072, "Order state or type does not allow replacement"),
    (401073, "Replacement quantity or price is unchanged"),
    (401074, "Invalid replacement price or quantity"),
    (401075, "Order price must be a multiple of tickSize"),
    (
        401076,
        "Replace failed due to insufficient available balance",
    ),
    (401077, "Replacement quantity is below executed quantity"),
    (
        401078,
        "Replace failed due to insufficient available margin",
    ),
    (
        401079,
        "Replace failed because position exceeds maxNotional",
    ),
    (
        401080,
        "Replace failed because position exceeds leverage maxNotional",
    ),
    (401081, "Replace would affect reduce-only frozen quantity"),
    (401082, "Invalid orderId"),
    (401083, "Minimum-notional order cannot be replaced"),
    (401084, "Order would affect a minimum-notional order"),
    (401085, "User borrowing limit reached"),
    (401086, "Tier borrowing limit reached"),
    (401087, "Invalid loan currency"),
    (401088, "Invalid positionMode"),
    (
        401089,
        "Cancel orders and close positions before changing mode",
    ),
    (
        401090,
        "Cancel orders and close positions before changing mode",
    ),
    (401091, "Invalid positionSide for BOTH position mode"),
    (
        401092,
        "Order would exceed the exchange open-interest limit",
    ),
    (
        401093,
        "Close order rejected because position quantity is zero",
    ),
    (
        401094,
        "Position mode is already set to the requested value",
    ),
    (401095, "Business scope supports Binance PERP only"),
    (401096, "Invalid positionSide"),
    (401097, "No open position to close"),
    (
        401098,
        "TP/SL price precision exceeds the allowed precision",
    ),
    (401100, "TP/SL price is below the minimum"),
    (
        401101,
        "Close-position order cannot include TP/SL parameters",
    ),
    (401102, "Invalid subPortfolioId"),
    (401103, "Position mode cannot be changed for this exchange"),
    (401104, "Trade exceeds multi limit"),
    (401105, "History export count exceeds the limit"),
    (401106, "Invalid data export type"),
    (401107, "Invalid data export status"),
    (401108, "Export end time must precede the current day"),
    (401109, "Data export does not exist"),
    (401110, "Data export has not completed"),
    (401111, "Order cancelled by exchange matching risk control"),
    (401112, "Exchange lowered the symbol maximum leverage"),
    (401113, "Invalid syncMode"),
    (401114, "Replace rejected by minimum notional"),
    (401115, "Failed to generate order"),
    (401116, "Order is cancelling"),
    (
        401117,
        "Order is terminal; modification or cancellation not permitted",
    ),
    (401118, "Account is liquidating; operations are not allowed"),
    (401119, "Position size changed due to a previous fill"),
    (401120, "A reduce-only order is pending"),
    (401121, "A worse-priced order is pending cancellation"),
    (401122, "Quote currency precision exceeds price precision"),
    (401126, "Exchange lending pool balance is insufficient"),
    (401128, "Order price exceeds the effective price limit"),
    (
        401129,
        "Close rejected due to reduce-only orders or symbol count limit",
    ),
    (401200, "Invalid algo provider"),
    (401201, "Invalid algo order type"),
    (401202, "Invalid algo parameters"),
    (401203, "Algo order not found"),
    (401204, "Open algo order count exceeds the limit"),
    (401205, "Algo provider is inactive"),
    (401206, "algoOrderId is required"),
    (401207, "Invalid algoOrderId"),
    (401208, "Either algoOrderId or clientOrderId is required"),
    (401209, "Invalid order state"),
    (401211, "Invalid startTime"),
    (401212, "Invalid endTime"),
    (401213, "Invalid interval"),
    (401214, "At least one TP or SL trigger price is required"),
    (401215, "Invalid take-profit trigger price"),
    (401216, "Invalid tpTriggerType"),
    (401217, "Invalid tpPrice"),
    (401218, "Invalid stop-loss trigger price"),
    (401219, "Invalid slTriggerType"),
    (401220, "Invalid slPrice"),
    (401221, "Algo order not found"),
    (401222, "Algo order update time is earlier than current"),
    (
        401223,
        "Cannot place sub-order while algo cancellation is pending",
    ),
    (401224, "Sub-order quantity exceeds algo order quantity"),
    (401225, "clientOrderId is required"),
    (401226, "Sub-order symbol differs from algo order"),
    (401227, "Sub-order side differs from algo order"),
    (401228, "Sub-order reduceOnly differs from algo order"),
    (401229, "Duplicate clientOrderId"),
    (401230, "Algo executed quantity update error"),
    (401231, "Algo orders cannot be replaced"),
    (401232, "Attached TP/SL does not support close-all-position"),
    (401233, "Invalid conditionType"),
    (401234, "Invalid trigger price type"),
    (401235, "TP/SL close-position orders must use market price"),
    (401236, "Invalid conditional trigger price"),
    (401237, "Invalid conditional price"),
    (401238, "TP/SL close-position order already exists"),
    (401239, "Leverage exceeds system risk-control limit"),
    (401240, "Invalid closeAllPos"),
    (401241, "exchangeType is required for closeAllPos"),
    (
        401242,
        "symList must be empty unless closeAllPos is requested",
    ),
    (401243, "Unsupported businessType for TP/SL"),
    (401244, "Order quantity exceeds position quantity"),
    (401245, "Close order does not match current position"),
    (
        401246,
        "Invalid take-profit trigger price relative to current price",
    ),
    (
        401247,
        "Invalid stop-loss trigger price relative to current price",
    ),
    (402000, "Portfolio name cannot be empty"),
    (402001, "Portfolio name already exists"),
    (402003, "Portfolio does not belong to this user"),
    (402004, "Portfolio name exceeds 64 characters"),
    (402005, "portfolioId is required"),
    (402006, "portfolioId not found"),
    (402007, "Portfolio count exceeds the limit"),
    (402008, "subPortfolioId is required"),
    (403000, "Source and target portfolioId cannot both be empty"),
    (403001, "Invalid source portfolioId"),
    (403002, "Invalid target portfolioId"),
    (403003, "Invalid source transfer type"),
    (403004, "Invalid target transfer type"),
    (403005, "Invalid transfer amount"),
    (403006, "Source portfolio not found for this user"),
    (403007, "Target portfolio not found for this user"),
    (403008, "Self-transfer is not allowed"),
    (403009, "Source and target are identical"),
    (403010, "Transfer currency is not supported"),
    (403011, "Transfer amount precision exceeds the maximum"),
    (403012, "Transfer amount is below the minimum"),
    (403013, "Insufficient transferable balance"),
    (403014, "Invalid transferId"),
    (403015, "Invalid requestId"),
    (403016, "requestId exceeds 64 characters"),
    (404001, "Unsupported quote currency"),
    (404002, "Unsupported prime type"),
    (404003, "Unsupported Earn product type"),
    (404004, "Account not found"),
    (404005, "Earn product not found"),
    (404006, "Asset data temporarily unavailable"),
    (405001, "API key not found"),
    (406000, "Cannot set broker fee for the main portfolio"),
    (406001, "Invalid fee change type"),
    (406002, "At least one maker or taker fee change is required"),
    (406003, "Fixed fee add-on is outside the allowed range"),
    (406004, "Fixed fee add-on precision is invalid"),
    (406005, "Fixed fee add-on is not a valid number"),
    (406006, "Percent fee add-on is outside the allowed range"),
    (406007, "Percent fee add-on precision is invalid"),
    (406008, "Percent fee add-on is not a valid number"),
    (406009, "Invalid date format"),
    (406010, "Broker user must use the broker fee-rate endpoint"),
    (406011, "Endpoint is available only to broker users"),
    (406012, "Endpoint is unavailable to broker users"),
    (406013, "No valid exchange index prices found"),
    (406014, "Invalid loan asset"),
    (406015, "Insufficient margin for requested loan amount"),
    (406016, "User-level loan quota exceeded"),
    (406017, "Insufficient margin lending pool funds"),
    (406018, "Action restricted by current LTV ratio"),
    (406019, "Margin borrowing not permitted for this account"),
    (406020, "Action unavailable during liquidation"),
    (406021, "No outstanding loan balance to repay"),
    (406022, "Insufficient balance for repayment"),
    (406023, "Invalid loan amount or precision"),
    (500003, "Input exceeds maximum length"),
    (601001, "Invalid WebSocket parameter"),
    (601002, "WebSocket instrument field is empty"),
    (601003, "WebSocket instrument value is invalid"),
    (601004, "WebSocket input mismatch"),
    (601005, "WebSocket subscription exceeds 20 instruments"),
    (601006, "Invalid WebSocket channel"),
    (601007, "WebSocket API key not found"),
    (601008, "Missing required WebSocket field"),
    (601009, "WebSocket login failed"),
    (601010, "WebSocket connection frequency too high"),
    (601011, "WebSocket operation not supported"),
    (601014, "WebSocket subscription string too long"),
    (601015, "Maximum WebSocket subscriptions exceeded"),
    (601016, "WebSocket login failed: invalid nonce"),
    (601017, "WebSocket login failed: nonce is empty"),
    (601018, "WebSocket login failed: signature is empty"),
];

/// None of these replies confirms a fill, a cancel or even the remaining quantity.
/// A strategy can resolve a cancel race only against the matching terminal order.
pub fn cancel_needs_lifecycle(code: i32) -> bool {
    matches!(code, 401018 | 401019 | 401116 | 401117)
}

pub fn describe_error_code(code: i32) -> Option<&'static str> {
    DOCUMENTED_ERROR_CODES
        .binary_search_by_key(&code, |(documented, _)| *documented)
        .ok()
        .map(|index| DOCUMENTED_ERROR_CODES[index].1)
}

pub fn describe_http_status(status: u16) -> Option<&'static str> {
    match status {
        400 => Some("Bad request or business validation failure"),
        404 => Some("Endpoint not found"),
        405 => Some("HTTP method not allowed"),
        429 => Some("HTTP request rate limit exceeded"),
        500 => Some("Internal server error"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_is_sorted_unique_and_every_entry_resolves() {
        assert_eq!(DOCUMENTED_ERROR_CODES.len(), 277);
        for c in [401018, 401019, 401116, 401117] {
            assert!(cancel_needs_lifecycle(c) && describe_error_code(c).is_some());
        }
        for c in [
            401009,
            401045,
            401052,
            400013,
            2003,
            2004,
            429,
            super::super::ACTION_RESULT_UNKNOWN,
        ] {
            assert!(!cancel_needs_lifecycle(c));
        }
        for pair in DOCUMENTED_ERROR_CODES.windows(2) {
            assert!(pair[0].0 < pair[1].0, "RapidX error table is not sorted");
        }
        for (code, description) in DOCUMENTED_ERROR_CODES {
            assert_eq!(describe_error_code(*code), Some(*description));
        }
    }

    #[test]
    fn maps_observed_order_errors_and_unknown_code() {
        assert_eq!(
            describe_error_code(401055),
            Some("Insufficient available balance")
        );
        assert_eq!(
            describe_error_code(401071),
            Some("Order quantity must be a multiple of lotSize")
        );
        assert_eq!(describe_error_code(999999), None);
    }
}
