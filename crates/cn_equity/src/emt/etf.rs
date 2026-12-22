//! ETF creation and redemption against the counter's daily basket (PCF).
//!
//! For the strategy to call before it sends an order: `emt_engine` forwards
//! creations unchecked, and the counter may replace a missing stock by cash.

use super::normalize::Market;
use super::sdk::{text, EMTQueryETFBaseRsp, EMTQueryETFComponentRsp};
use super::trade::{listing, market_from_sdk, yuan_e4, Order, OrderSide, Symbol};
use anyhow::{bail, ensure, Context, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replace {
    /// The stock itself must be delivered.
    Forbidden,
    /// A missing stock may be replaced by cash, up to the fund's ratio limit.
    Optional,
    /// Always settled in cash.
    Must,
}
impl Replace {
    /// `ETF_REPLACE_TYPE`.
    pub fn from_sdk(value: i32) -> Result<Self> {
        Ok(match value {
            0 => Self::Forbidden,
            1 => Self::Optional,
            2 => Self::Must,
            _ => bail!("unsupported ETF cash replacement type {value}"),
        })
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct Etf {
    pub market: Market,
    pub symbol: Symbol,
    /// ETF shares in one minimum creation/redemption unit.
    pub unit: i64,
    pub can_create: bool,
    pub can_redeem: bool,
    pub max_cash_ratio: f64,
    pub estimate_cash_e4: i64,
    pub cash_component_e4: i64,
    /// Net asset value of one unit.
    pub unit_value_e4: i64,
    /// Same-day use of shares, as published by the counter.
    pub buy_to_sell: bool,
    pub buy_to_redeem: bool,
    pub create_to_sell: bool,
    pub create_to_redeem: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Component {
    /// `None` for a listing outside SSE/SZSE.
    pub market: Option<Market>,
    pub ticker: String,
    /// Shares per ETF unit.
    pub quantity: i64,
    pub replace: Replace,
    pub creation_premium: f64,
    pub redemption_discount: f64,
    /// Cash per unit when `replace` is `Must`.
    pub creation_cash_e4: i64,
    pub redemption_cash_e4: i64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Basket {
    etf: Etf,
    components: Vec<Component>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Need {
    pub market: Market,
    pub symbol: Symbol,
    pub required: i64,
    pub available: i64,
    pub replace: Replace,
}
impl Need {
    pub fn shortfall(&self) -> i64 {
        (self.required - self.available).max(0)
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct CreationPlan {
    pub market: Market,
    pub symbol: Symbol,
    /// ETF shares to create.
    pub quantity: i64,
    pub stocks: Vec<Need>,
    /// Cash for components that must be replaced. Excludes the estimated cash
    /// balance, optional replacements and fees.
    pub required_cash_e4: i64,
    /// The fund's estimated cash balance; may be negative.
    pub estimate_cash_e4: i64,
}

impl TryFrom<&EMTQueryETFBaseRsp> for Etf {
    type Error = anyhow::Error;
    fn try_from(raw: &EMTQueryETFBaseRsp) -> Result<Self> {
        let (market, symbol) = listing(raw.market, &raw.etf)?;
        Ok(Self {
            market,
            symbol,
            unit: raw.unit.into(),
            can_create: raw.subscribe_status == 1,
            can_redeem: raw.redemption_status == 1,
            max_cash_ratio: raw.max_cash_ratio,
            estimate_cash_e4: yuan_e4(raw.estimate_amount)?,
            cash_component_e4: yuan_e4(raw.cash_component)?,
            unit_value_e4: yuan_e4(raw.total_amount)?,
            buy_to_sell: raw.day_trading == 1,
            buy_to_redeem: raw.buy_to_redemption == 1,
            create_to_sell: raw.creation_to_sell == 1,
            create_to_redeem: raw.creation_to_redemption == 1,
        })
    }
}
impl TryFrom<&EMTQueryETFComponentRsp> for Component {
    type Error = anyhow::Error;
    fn try_from(raw: &EMTQueryETFComponentRsp) -> Result<Self> {
        Ok(Self {
            market: market_from_sdk(raw.component_market),
            ticker: text(&raw.component_ticker),
            quantity: raw.quantity,
            replace: Replace::from_sdk(raw.replace_type)?,
            creation_premium: raw.creation_premium_ratio,
            redemption_discount: raw.redemption_discount_ratio,
            creation_cash_e4: yuan_e4(raw.creation_amount)?,
            redemption_cash_e4: yuan_e4(raw.redemption_amount)?,
        })
    }
}
impl Basket {
    pub fn new(etf: Etf, components: Vec<Component>) -> Result<Self> {
        ensure!(etf.unit > 0, "ETF creation unit must be positive");
        ensure!(!components.is_empty(), "ETF basket is empty");
        let mut seen = std::collections::HashSet::new();
        for c in &components {
            ensure!(
                seen.insert((c.market, c.ticker.as_str())),
                "duplicate ETF component {}",
                c.ticker
            );
            if c.replace != Replace::Must {
                ensure!(c.quantity > 0, "ETF component {} has no quantity", c.ticker);
            }
        }
        Ok(Self { etf, components })
    }
    pub fn etf(&self) -> &Etf {
        &self.etf
    }
    pub fn components(&self) -> &[Component] {
        &self.components
    }
    /// What creating `units` minimum units takes. `available` returns the
    /// shares of a stock that may be delivered into a creation now, which is
    /// not the same as the sellable quantity.
    pub fn creation_plan(
        &self,
        units: i64,
        mut available: impl FnMut(Market, &Symbol) -> i64,
    ) -> Result<CreationPlan> {
        ensure!(units > 0, "creation needs at least one unit");
        ensure!(self.etf.can_create, "ETF is closed for creation");
        let times = |value: i64| value.checked_mul(units).context("ETF creation overflow");
        let mut stocks = Vec::with_capacity(self.components.len());
        let mut required_cash_e4 = 0i64;
        for c in &self.components {
            if c.replace == Replace::Must {
                required_cash_e4 = required_cash_e4
                    .checked_add(times(c.creation_cash_e4)?)
                    .context("ETF creation overflow")?;
                continue;
            }
            let market = c
                .market
                .with_context(|| format!("unsupported market of ETF component {}", c.ticker))?;
            let symbol = super::trade::parse_symbol(&c.ticker)?;
            stocks.push(Need {
                market,
                symbol,
                required: times(c.quantity)?,
                available: available(market, &symbol).max(0),
                replace: c.replace,
            });
        }
        Ok(CreationPlan {
            market: self.etf.market,
            symbol: self.etf.symbol,
            quantity: times(self.etf.unit)?,
            stocks,
            required_cash_e4,
            estimate_cash_e4: times(self.etf.estimate_cash_e4)?,
        })
    }
    pub fn redemption_order(&self, client_ref: u32, units: i64) -> Result<Order> {
        ensure!(self.etf.can_redeem, "ETF is closed for redemption");
        let quantity = units
            .checked_mul(self.etf.unit)
            .context("ETF redemption overflow")?;
        let order = Order {
            client_ref,
            market: self.etf.market,
            symbol: self.etf.symbol,
            side: OrderSide::Redeem,
            price_e4: 0,
            quantity,
        };
        order.validate()?;
        Ok(order)
    }
}
impl CreationPlan {
    pub fn shortfalls(&self) -> impl Iterator<Item = &Need> {
        self.stocks.iter().filter(|need| need.shortfall() > 0)
    }
    /// Builds the order only when every stock is fully covered. The counter
    /// would silently pay cash (with a premium) for a missing optional stock,
    /// so that has to be a separate, explicit decision.
    pub fn order(&self, client_ref: u32) -> Result<Order> {
        if let Some(need) = self.shortfalls().next() {
            bail!(
                "ETF creation is short of {} shares of {}:{} ({} stocks short in total)",
                need.shortfall(),
                need.market.as_str(),
                String::from_utf8_lossy(&need.symbol),
                self.shortfalls().count()
            );
        }
        let order = Order {
            client_ref,
            market: self.market,
            symbol: self.symbol,
            side: OrderSide::Create,
            price_e4: 0,
            quantity: self.quantity,
        };
        order.validate()?;
        Ok(order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn etf() -> Etf {
        Etf {
            market: Market::Sse,
            symbol: *b"510050",
            unit: 900_000,
            can_create: true,
            can_redeem: true,
            max_cash_ratio: 0.5,
            estimate_cash_e4: -5_000,
            cash_component_e4: 0,
            unit_value_e4: 0,
            buy_to_sell: false,
            buy_to_redeem: true,
            create_to_sell: true,
            create_to_redeem: false,
        }
    }
    fn component(
        market: Option<Market>,
        ticker: &str,
        quantity: i64,
        replace: Replace,
    ) -> Component {
        Component {
            market,
            ticker: ticker.into(),
            quantity,
            replace,
            creation_premium: 0.1,
            redemption_discount: 0.1,
            creation_cash_e4: 7_000,
            redemption_cash_e4: 6_000,
        }
    }
    fn basket() -> Basket {
        Basket::new(
            etf(),
            vec![
                component(Some(Market::Sse), "600000", 300, Replace::Forbidden),
                component(Some(Market::Szse), "000001", 200, Replace::Optional),
                component(None, "00700", 0, Replace::Must),
            ],
        )
        .unwrap()
    }

    #[test]
    fn covered_creation_becomes_one_order() {
        let plan = basket().creation_plan(2, |_, _| 600).unwrap();
        assert_eq!(plan.stocks[0].required, 600);
        assert_eq!(plan.required_cash_e4, 14_000);
        assert_eq!(plan.estimate_cash_e4, -10_000);
        let order = plan.order(5).unwrap();
        assert_eq!((order.side, order.quantity), (OrderSide::Create, 1_800_000));
        assert_eq!((order.symbol, order.price_e4), (*b"510050", 0));
    }
    #[test]
    fn any_missing_stock_blocks_the_order() {
        let short = |symbol: &'static [u8; 6]| {
            basket()
                .creation_plan(1, move |_, s| if s == symbol { 100 } else { 1_000 })
                .unwrap()
        };
        let optional = short(b"000001");
        assert_eq!(optional.shortfalls().next().unwrap().shortfall(), 100);
        assert!(optional.order(1).is_err());
        assert!(short(b"600000").order(1).is_err());
    }
    #[test]
    fn closed_or_malformed_baskets_are_rejected() {
        let mut closed = etf();
        (closed.can_create, closed.can_redeem) = (false, false);
        let stock = component(Some(Market::Sse), "600000", 300, Replace::Forbidden);
        let closed = Basket::new(closed, vec![stock.clone()]).unwrap();
        assert!(closed.creation_plan(1, |_, _| 1_000).is_err());
        assert!(closed.redemption_order(1, 1).is_err());
        assert!(basket().creation_plan(0, |_, _| 1_000).is_err());
        assert!(basket().redemption_order(1, 0).is_err());
        assert!(Basket::new(etf(), vec![]).is_err());
        assert!(Basket::new(etf(), vec![stock.clone(), stock]).is_err());
        let foreign = component(None, "00700", 100, Replace::Optional);
        let foreign = Basket::new(etf(), vec![foreign]).unwrap();
        assert!(foreign.creation_plan(1, |_, _| 1_000).is_err());
    }
}
