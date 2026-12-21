use std::convert::TryFrom;

#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum TradeRequestType {
    BinanceNewUMOrder = 4001,                   // 币安UM合约下单请求
    BinanceNewUMConditionalOrder = 4002,        // 币安UM条件单下单请求
    BinanceNewMarginOrder = 4003,               // 币安现货杠杆下单请求
    BinanceCancelUMOrder = 4004,                // 币安UM合约撤单请求
    BinanceCancelAllUMOrders = 4005,            // 币安UM合约撤销全部订单请求
    BinanceCancelUMConditionalOrder = 4006,     // 币安UM条件单撤单请求
    BinanceCancelAllUMConditionalOrders = 4007, // 币安UM条件单撤销全部订单请求
    BinanceCancelMarginOrder = 4008,            // 币安杠杆账户撤单请求
    BinanceModifyUMOrder = 4009,                // 币安UM合约修改订单请求
    BinanceUMSetLeverage = 4012,                // 币安UM设置杠杆
    BinanceWsNewUMOrder = 4013,                 // 币安UM WebSocket 下单请求
    BinanceWsCancelUMOrder = 4014,              // 币安UM WebSocket 撤单请求
    BinanceWsNewMarginOrder = 4015,             // 币安现货(标准账户) WebSocket 下单请求
    BinanceWsCancelMarginOrder = 4016,          // 币安现货(标准账户) WebSocket 撤单请求
    BinanceStdMainToUmTransfer = 4017,          // 币安标准账户现货转UM合约
    BinanceStdUmToMainTransfer = 4018,          // 币安标准账户UM合约转现货
    BinanceNewCmOrder = 4019,                   // Binance COIN-M REST order
    BinanceCancelCmOrder = 4020,                // Binance COIN-M REST cancel
    BinanceCmSetLeverage = 4021,                // Binance COIN-M leverage
    BinancePmNewCmOrder = 4022,                 // Binance Portfolio Margin COIN-M order
    BinancePmCancelCmOrder = 4023,              // Binance Portfolio Margin COIN-M cancel
    BinancePmCmSetLeverage = 4024,              // Binance Portfolio Margin COIN-M leverage
    BinanceLtpNewSpotOrder = 4025,              // RapidX Binance spot order
    BinanceLtpCancelSpotOrder = 4026,           // RapidX Binance spot cancel
    BinanceStdModifyUMOrder = 4027,             // Standard UM REST single-order modify
    BinanceStdBatchModifyUMOrders = 4028,       // Standard UM REST batch modify (max 5)
    BinanceWsModifyUMOrder = 4029,              // Standard UM WebSocket order.modify
    BinanceModifyCmOrder = 4030,                // Standard COIN-M REST order modify
    BinancePmModifyCmOrder = 4031,              // Portfolio Margin COIN-M REST order modify
    OkexNewMarginOrder = 5001,                  // Okex 下单（现货/杠杆）
    OkexNewUMOrder = 5002,                      // Okex 下单（合约/UM风格）
    OkexCancelMarginOrder = 5003,               // Okex 撤单（现货/杠杆）
    OkexCancelUMOrder = 5004,                   // Okex 撤单（合约/UM风格）
    OkexModifyUMOrder = 5005,                   // Okex 修改合约订单
    GateUnifiedNewOrder = 5201,                 // Gate 统一账户下单请求
    GateUnifiedCancelOrder = 5202,              // Gate 统一账户撤单请求
    GateFuturesNewOrder = 5203,                 // Gate U 本位合约下单请求
    GateFuturesCancelOrder = 5204,              // Gate U 本位合约撤单请求
    GateFuturesModifyOrder = 5205,              // USDT futures WebSocket price amendment
    BybitNewMarginOrder = 5301,                 // Bybit 统一账户现货杠杆下单请求
    BybitNewUMOrder = 5302,                     // Bybit 统一账户 U 本位下单请求
    BybitCancelMarginOrder = 5303,              // Bybit 统一账户现货杠杆撤单请求
    BybitCancelUMOrder = 5304,                  // Bybit 统一账户 U 本位撤单请求
    BitgetNewMarginOrder = 5401,                // Bitget 统一账户现货下单请求
    BitgetNewUMOrder = 5402,                    // Bitget 统一账户 U 本位下单请求
    BitgetCancelMarginOrder = 5403,             // Bitget 统一账户现货撤单请求
    BitgetCancelUMOrder = 5404,                 // Bitget 统一账户 U 本位撤单请求
    BitgetNewSpotOrder = 5405,                  // Bitget UTA Spot 下单请求
    BitgetCancelSpotOrder = 5406,               // Bitget UTA Spot 撤单请求
    BitgetNewCoinFuturesOrder = 5407,           // Bitget UTA COIN-FUTURES 下单请求
    BitgetCancelCoinFuturesOrder = 5408,        // Bitget UTA COIN-FUTURES 撤单请求
    BitgetModifyUMOrder = 5409,                 // USDT futures WebSocket price amendment
    HyperliquidNewMarginOrder = 5501,           // Hyperliquid 现货下单请求
    HyperliquidNewUMOrder = 5502,               // Hyperliquid 永续下单请求
    HyperliquidCancelMarginOrder = 5503,        // Hyperliquid 现货按 cloid 撤单请求
    CqgNewOrder = 5601,
    CqgCancelOrder = 5602,
    HyperliquidCancelUMOrder = 5504, // Hyperliquid 永续按 cloid 撤单请求
}

impl TryFrom<u32> for TradeRequestType {
    type Error = ();
    fn try_from(v: u32) -> Result<Self, Self::Error> {
        match v {
            4001 => Ok(TradeRequestType::BinanceNewUMOrder),
            4002 => Ok(TradeRequestType::BinanceNewUMConditionalOrder),
            4003 => Ok(TradeRequestType::BinanceNewMarginOrder),
            4004 => Ok(TradeRequestType::BinanceCancelUMOrder),
            4005 => Ok(TradeRequestType::BinanceCancelAllUMOrders),
            4006 => Ok(TradeRequestType::BinanceCancelUMConditionalOrder),
            4007 => Ok(TradeRequestType::BinanceCancelAllUMConditionalOrders),
            4008 => Ok(TradeRequestType::BinanceCancelMarginOrder),
            4009 => Ok(TradeRequestType::BinanceModifyUMOrder),
            4012 => Ok(TradeRequestType::BinanceUMSetLeverage),
            4013 => Ok(TradeRequestType::BinanceWsNewUMOrder),
            4014 => Ok(TradeRequestType::BinanceWsCancelUMOrder),
            4015 => Ok(TradeRequestType::BinanceWsNewMarginOrder),
            4016 => Ok(TradeRequestType::BinanceWsCancelMarginOrder),
            4017 => Ok(TradeRequestType::BinanceStdMainToUmTransfer),
            4018 => Ok(TradeRequestType::BinanceStdUmToMainTransfer),
            4019 => Ok(TradeRequestType::BinanceNewCmOrder),
            4020 => Ok(TradeRequestType::BinanceCancelCmOrder),
            4021 => Ok(TradeRequestType::BinanceCmSetLeverage),
            4022 => Ok(TradeRequestType::BinancePmNewCmOrder),
            4023 => Ok(TradeRequestType::BinancePmCancelCmOrder),
            4024 => Ok(TradeRequestType::BinancePmCmSetLeverage),
            4025 => Ok(TradeRequestType::BinanceLtpNewSpotOrder),
            4026 => Ok(TradeRequestType::BinanceLtpCancelSpotOrder),
            4027 => Ok(TradeRequestType::BinanceStdModifyUMOrder),
            4028 => Ok(TradeRequestType::BinanceStdBatchModifyUMOrders),
            4029 => Ok(TradeRequestType::BinanceWsModifyUMOrder),
            4030 => Ok(TradeRequestType::BinanceModifyCmOrder),
            4031 => Ok(TradeRequestType::BinancePmModifyCmOrder),
            5001 => Ok(TradeRequestType::OkexNewMarginOrder),
            5002 => Ok(TradeRequestType::OkexNewUMOrder),
            5003 => Ok(TradeRequestType::OkexCancelMarginOrder),
            5004 => Ok(TradeRequestType::OkexCancelUMOrder),
            5005 => Ok(TradeRequestType::OkexModifyUMOrder),
            5201 => Ok(TradeRequestType::GateUnifiedNewOrder),
            5202 => Ok(TradeRequestType::GateUnifiedCancelOrder),
            5203 => Ok(TradeRequestType::GateFuturesNewOrder),
            5204 => Ok(TradeRequestType::GateFuturesCancelOrder),
            5205 => Ok(TradeRequestType::GateFuturesModifyOrder),
            5301 => Ok(TradeRequestType::BybitNewMarginOrder),
            5302 => Ok(TradeRequestType::BybitNewUMOrder),
            5303 => Ok(TradeRequestType::BybitCancelMarginOrder),
            5304 => Ok(TradeRequestType::BybitCancelUMOrder),
            5401 => Ok(TradeRequestType::BitgetNewMarginOrder),
            5402 => Ok(TradeRequestType::BitgetNewUMOrder),
            5403 => Ok(TradeRequestType::BitgetCancelMarginOrder),
            5404 => Ok(TradeRequestType::BitgetCancelUMOrder),
            5405 => Ok(TradeRequestType::BitgetNewSpotOrder),
            5406 => Ok(TradeRequestType::BitgetCancelSpotOrder),
            5407 => Ok(TradeRequestType::BitgetNewCoinFuturesOrder),
            5408 => Ok(TradeRequestType::BitgetCancelCoinFuturesOrder),
            5409 => Ok(TradeRequestType::BitgetModifyUMOrder),
            5501 => Ok(TradeRequestType::HyperliquidNewMarginOrder),
            5502 => Ok(TradeRequestType::HyperliquidNewUMOrder),
            5503 => Ok(TradeRequestType::HyperliquidCancelMarginOrder),
            5504 => Ok(TradeRequestType::HyperliquidCancelUMOrder),
            5601 => Ok(Self::CqgNewOrder),
            5602 => Ok(Self::CqgCancelOrder),
            _ => Err(()),
        }
    }
}

impl TradeRequestType {
    pub fn is_new_order(self) -> bool {
        matches!(
            self,
            TradeRequestType::BinanceNewUMOrder
                | TradeRequestType::BinanceNewUMConditionalOrder
                | TradeRequestType::BinanceNewMarginOrder
                | TradeRequestType::BinanceWsNewUMOrder
                | TradeRequestType::BinanceWsNewMarginOrder
                | TradeRequestType::BinanceLtpNewSpotOrder
                | TradeRequestType::BinanceNewCmOrder
                | TradeRequestType::BinancePmNewCmOrder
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
                | TradeRequestType::CqgNewOrder
        )
    }
}

const HYPERLIQUID_CLOID_NAMESPACE: &str = "6d6b745f73696731";

/// Encode this system's positive i64 client id in Hyperliquid's 128-bit cloid space.
pub fn hyperliquid_cloid_from_client_order_id(client_order_id: i64) -> Option<String> {
    let value = u64::try_from(client_order_id).ok()?;
    (value != 0).then(|| format!("0x{HYPERLIQUID_CLOID_NAMESPACE}{value:016x}"))
}

/// Decode only cloids generated by [`hyperliquid_cloid_from_client_order_id`].
/// The upper 64 bits are a fixed namespace so numeric cloids from other API
/// clients cannot be attributed to one of this system's strategies.
pub fn hyperliquid_client_order_id_from_cloid(cloid: &str) -> Option<i64> {
    let raw = cloid.trim().strip_prefix("0x")?;
    if raw.len() != 32 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    if !raw[..16].eq_ignore_ascii_case(HYPERLIQUID_CLOID_NAMESPACE) {
        return None;
    }
    let value = u64::from_str_radix(&raw[16..], 16).ok()?;
    let value = i64::try_from(value).ok()?;
    (value > 0).then_some(value)
}

/// Account-scoped deployment identity for stable CQG client order IDs.
pub struct CqgOrderSource(String);

impl CqgOrderSource {
    pub fn new(namespace: &str, account_id: i32) -> Self {
        use sha2::{Digest, Sha256};
        let digest = Sha256::new()
            .chain_update(b"mkt_signal/cqg/client-order")
            .chain_update(account_id.to_be_bytes())
            .chain_update(namespace)
            .finalize();
        Self(
            digest[..10]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }
}

pub fn cqg_cl_order_id_from_client_order_id(source: &CqgOrderSource, id: i64) -> Option<String> {
    (id > 0).then(|| format!("Q-{}-N-{id:016x}", source.0))
}

pub fn cqg_client_order_id_from_cl_order_id(source: &CqgOrderSource, cl_id: &str) -> Option<i64> {
    let raw = cl_id
        .strip_prefix("Q-")?
        .strip_prefix(&source.0)?
        .strip_prefix("-N-")?;
    if raw.len() != 16
        || !raw
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let id = i64::from_str_radix(raw, 16).ok()?;
    (id > 0).then_some(id)
}

/// The chain ID is stable across external modifications. Each new cancel
/// request gets its own producer timestamp, and retrying that request keeps its ID.
pub fn cqg_cancel_cl_order_id(
    source: &CqgOrderSource,
    chain_id: &str,
    client_id: i64,
    created_us: i64,
) -> Option<String> {
    use sha2::{Digest, Sha256};
    if client_id <= 0 || created_us <= 0 || chain_id.is_empty() {
        return None;
    }
    let digest = Sha256::new()
        .chain_update(created_us.to_be_bytes())
        .chain_update(chain_id)
        .finalize();
    let suffix: String = digest[..10]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Some(format!("Q-{}-C-{client_id:016x}-{suffix}", source.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cqg_client_ids_survive_restart_and_cancel_attempts_are_distinct() {
        let source = CqgOrderSource::new("exec-test", 6);
        let after_restart = CqgOrderSource::new("exec-test", 6);
        let id = cqg_cl_order_id_from_client_order_id(&source, i64::MAX).unwrap();
        assert_eq!(
            cqg_cl_order_id_from_client_order_id(&after_restart, i64::MAX).as_deref(),
            Some(id.as_str())
        );
        assert_eq!(
            cqg_client_order_id_from_cl_order_id(&after_restart, &id),
            Some(i64::MAX)
        );
        assert_eq!(
            cqg_client_order_id_from_cl_order_id(&CqgOrderSource::new("exec-test", 7), &id),
            None
        );
        assert_eq!(
            cqg_client_order_id_from_cl_order_id(&CqgOrderSource::new("other", 6), &id),
            None
        );
        let cancel = cqg_cancel_cl_order_id(&source, "chain", i64::MAX, 11).unwrap();
        assert_eq!(
            cqg_cancel_cl_order_id(&after_restart, "chain", i64::MAX, 11).unwrap(),
            cancel
        );
        assert_ne!(
            cqg_cancel_cl_order_id(&source, "chain", i64::MAX, 12).unwrap(),
            cancel
        );
        assert_ne!(
            cqg_cancel_cl_order_id(&source, "different", i64::MAX, 11).unwrap(),
            cancel
        );
        assert_eq!(
            cqg_client_order_id_from_cl_order_id(&after_restart, &cancel),
            None
        );
        assert!(id.len() <= 64 && cancel.len() <= 64);
    }

    #[test]
    fn hyperliquid_cloid_roundtrips_only_internal_namespace() {
        let cloid = hyperliquid_cloid_from_client_order_id(42).unwrap();
        assert_eq!(cloid, "0x6d6b745f73696731000000000000002a");
        assert_eq!(hyperliquid_client_order_id_from_cloid(&cloid), Some(42));
        assert!(hyperliquid_cloid_from_client_order_id(0).is_none());
        assert!(
            hyperliquid_client_order_id_from_cloid("0x0000000000000000000000000000002a").is_none()
        );
        assert!(
            hyperliquid_client_order_id_from_cloid("0x1000000000000000000000000000002a").is_none()
        );
    }
}
