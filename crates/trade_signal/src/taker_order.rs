//! Opening-leg market orders, for the bar signal and for taker spread signals.
use super::arb_open_context::{
    build_arb_open_context_from_level_with_tables, ArbOpenContextTablesInput,
};
use super::common::{FactorMode, Quote, VenuePair};
use order_common::{OrderType, Side};
use runtime_common::symbol_util::{min_qty_symbol_key, normalize_symbol_for_venue};
use signal_common::open_signal::ArbOpenCtx;
use signal_common::venue_min_qty_table::VenueMinQtyTable;

/// A market order is not sent on a quote older than this.
pub(crate) const MAX_QUOTE_AGE_US: i64 = 5_000_000;

pub(crate) struct TakerOrderInput<'a> {
    /// Internal symbols and all pairs below: open side, hedge side.
    pub symbols: (&'a str, &'a str),
    pub venues: VenuePair,
    pub quotes: (&'a Quote, &'a Quote),
    pub tables: (&'a VenueMinQtyTable, &'a VenueMinQtyTable),
    pub side: Side,
    pub order_amount_u: f64,
    pub now: i64,
    pub from_key: &'a str,
    pub order_ttl_us: i64,
    pub factor_mode: FactorMode,
}

/// The touch a market order on `side` takes.
pub(crate) fn take_price(side: Side, quote: &Quote) -> f64 {
    match side {
        Side::Buy => quote.ask,
        Side::Sell => quote.bid,
    }
}

/// One market order, sized at the price it takes.
pub(crate) fn build_taker_order(input: TakerOrderInput<'_>) -> Result<ArbOpenCtx, String> {
    let (open_quote, hedge_quote) = input.quotes;
    let (open_venue, hedge_venue) = input.venues;
    let plan = super::arb_quote_plan::build_arb_open_quote_plan(
        open_venue,
        input.symbols.0,
        *open_quote,
        input.order_amount_u,
        1,
        input.side,
        0.0,
        [0.0, 0.0],
        input.tables.0,
        0.0,
    )?;
    // The price of a market order is only the reference for size and risk.
    let mut level = plan.levels.first().ok_or("empty quote plan")?.clone();
    level.aligned_price = take_price(input.side, open_quote);
    let open_trade_symbol = normalize_symbol_for_venue(input.symbols.0, open_venue);
    let mut ctx = build_arb_open_context_from_level_with_tables(ArbOpenContextTablesInput {
        open_symbol_key: &min_qty_symbol_key(open_venue, &open_trade_symbol),
        open_trade_symbol: &open_trade_symbol,
        hedge_trade_symbol: &normalize_symbol_for_venue(input.symbols.1, hedge_venue),
        open_venue,
        hedge_venue,
        open_quote,
        hedge_quote,
        level: &level,
        now: input.now,
        from_key: input.from_key,
        open_order_ttl_us: input.order_ttl_us,
        hedge_timeout_mm_us: 0,
        factor_mode: input.factor_mode,
        order_amount: input.order_amount_u,
        open_table: input.tables.0,
        hedge_table: input.tables.1,
    });
    ctx.set_order_type(OrderType::Market);
    Ok(ctx)
}
