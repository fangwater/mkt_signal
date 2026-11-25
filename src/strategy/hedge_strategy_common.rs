use crate::pre_trade::symbol_mapper::create_symbol_mapper;
use crate::pre_trade::symbol_util::extract_base_asset;
use order_common::Side;
use runtime_common::exchange::Exchange;

pub(crate) const HEDGE_QUERY_INTERVAL_US: i64 = 30_000_000;
pub(crate) const HEDGE_QUERY_WATCHDOG_US: i64 = 30_000;
pub(crate) const CANCEL_RESEND_THROTTLE_US: i64 = 500_000;
// 净敞口按 mark price 折算后超过该 USDT 阈值，MM hedge 才会发 query。
pub(crate) const NET_EXPOSURE_EPS_USDT: f64 = 5.0;
pub(crate) const TERMINAL_QTY_EPS: f64 = 1e-12;

pub(crate) fn signed_qty_from_side(side: Side, qty: f64) -> f64 {
    match side {
        Side::Buy => qty.abs(),
        Side::Sell => -qty.abs(),
    }
}

pub(crate) fn mark_price_lookup_symbol(symbol: &str, exchange: Exchange) -> Option<String> {
    let mapper = create_symbol_mapper(exchange)?;
    Some(
        extract_base_asset(symbol)
            .map(|base_asset| mapper.asset_to_price_symbol(&base_asset))
            .unwrap_or_else(|| symbol.to_uppercase()),
    )
}

pub(crate) fn parse_return_qtl_from_from_key(from_key: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(from_key).ok()?;
    text.split(':').find_map(|part| {
        let (_, value_text) = part.split_once("ret_qtl=")?;
        value_text.parse::<f64>().ok()
    })
}
