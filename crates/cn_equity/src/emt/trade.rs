//! Order and fill helpers for the strategy side.

use super::normalize::Market;
use super::sdk::{text, EMTOrderInsertInfo, SdkStruct};
use anyhow::{bail, ensure, Context, Result};

pub type Symbol = [u8; 6];
/// `EMT_PRICE_LIMIT`.
const PRICE_LIMIT: i32 = 1;

pub fn parse_symbol(ticker: &str) -> Result<Symbol> {
    ensure!(
        ticker.len() == 6 && ticker.bytes().all(|b| b.is_ascii_digit()),
        "invalid A-share code {ticker:?}"
    );
    Ok(ticker.as_bytes().try_into()?)
}
/// `EMT_MARKET_TYPE`; `None` for a market other than SSE and SZSE.
pub fn market_from_sdk(value: i32) -> Option<Market> {
    match value {
        1 => Some(Market::Szse),
        2 => Some(Market::Sse),
        _ => None,
    }
}
pub fn market_to_sdk(market: Market) -> i32 {
    match market {
        Market::Szse => 1,
        Market::Sse => 2,
    }
}
/// The market and code of an SDK struct.
pub fn listing(market: i32, ticker: &[u8]) -> Result<(Market, Symbol)> {
    Ok((
        market_from_sdk(market).with_context(|| format!("unsupported EMT market {market}"))?,
        parse_symbol(&text(ticker))?,
    ))
}
/// Yuan as published by the counter (`double`) to exact 1e-4 yuan.
pub fn yuan_e4(value: f64) -> Result<i64> {
    let scaled = (value * 10_000.0).round();
    ensure!(
        scaled.is_finite() && scaled.abs() < 9e15,
        "invalid EMT amount {value}"
    );
    Ok(scaled as i64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderSide {
    Buy,
    Sell,
    /// ETF creation: hand over the stock basket, receive ETF shares.
    Create,
    /// ETF redemption: hand over ETF shares, receive the stock basket.
    Redeem,
}
impl OrderSide {
    /// `EMT_SIDE_*`.
    pub fn sdk_value(self) -> u8 {
        match self {
            Self::Buy => 1,
            Self::Sell => 2,
            Self::Create => 7,
            Self::Redeem => 8,
        }
    }
    pub fn from_sdk(value: u8) -> Result<Self> {
        Ok(match value {
            1 => Self::Buy,
            2 => Self::Sell,
            7 => Self::Create,
            8 => Self::Redeem,
            _ => bail!("unsupported EMT side {value}"),
        })
    }
    /// `EMT_BUSINESS_TYPE_CASH` or `EMT_BUSINESS_TYPE_ETF`.
    pub fn sdk_business(self) -> u8 {
        match self {
            Self::Buy | Self::Sell => 0,
            Self::Create | Self::Redeem => 3,
        }
    }
}
/// Always a limit order; the counter offers no limit IOC/FOK for equities and
/// requires the limit type with price 0 for creation and redemption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub client_ref: u32,
    pub market: Market,
    pub symbol: Symbol,
    pub side: OrderSide,
    pub price_e4: i64,
    pub quantity: i64,
}
impl Order {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.client_ref != 0, "order reference must be non-zero");
        ensure!(self.quantity > 0, "order quantity must be positive");
        match self.side {
            OrderSide::Buy | OrderSide::Sell => {
                ensure!(self.price_e4 > 0, "limit price must be positive")
            }
            OrderSide::Create | OrderSide::Redeem => {
                ensure!(self.price_e4 == 0, "ETF creation/redemption has no price")
            }
        }
        Ok(())
    }
    /// The argument of `InsertOrder`.
    pub fn to_sdk(&self) -> Result<EMTOrderInsertInfo> {
        self.validate()?;
        let mut raw = EMTOrderInsertInfo::zeroed();
        raw.order_client_id = self.client_ref;
        raw.ticker[..6].copy_from_slice(&self.symbol);
        raw.market = market_to_sdk(self.market);
        raw.price = self.price_e4 as f64 / 10_000.0;
        raw.quantity = self.quantity;
        raw.price_type = PRICE_LIMIT;
        raw.side = self.side.sdk_value();
        raw.business_type = self.side.sdk_business();
        Ok(raw)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FillKind {
    /// Ordinary secondary-market trade.
    Common,
    /// ETF cash substitution total; quantity is 1.
    Cash,
    /// One basket stock moved by a creation or redemption.
    Component,
    /// The ETF shares themselves.
    Primary,
}
impl FillKind {
    /// `EMT_TRDT_*`.
    pub fn from_sdk(value: u8) -> Result<Self> {
        Ok(match value {
            b'0' => Self::Common,
            b'1' => Self::Cash,
            b'2' => Self::Component,
            b'3' => Self::Primary,
            _ => bail!("unknown EMT trade type {value}"),
        })
    }
    /// Signed change of the reported security. `side` is the side of the
    /// order, not of the fill: how the counter labels basket legs is
    /// undocumented.
    pub fn position_delta(self, side: OrderSide, quantity: i64) -> Result<i64> {
        use OrderSide::*;
        Ok(match (self, side) {
            (Self::Common, Buy) | (Self::Primary, Create) | (Self::Component, Redeem) => quantity,
            (Self::Common, Sell) | (Self::Primary, Redeem) | (Self::Component, Create) => {
                quantity.checked_neg().context("fill quantity overflow")?
            }
            (Self::Cash, Create | Redeem) => 0,
            _ => bail!("{self:?} fill does not belong to a {side:?} order"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creation_swaps_the_basket_for_etf_shares() {
        let delta = |kind: FillKind, side| kind.position_delta(side, 100);
        assert_eq!(delta(FillKind::Primary, OrderSide::Create).unwrap(), 100);
        assert_eq!(delta(FillKind::Component, OrderSide::Create).unwrap(), -100);
        assert_eq!(delta(FillKind::Primary, OrderSide::Redeem).unwrap(), -100);
        assert_eq!(delta(FillKind::Component, OrderSide::Redeem).unwrap(), 100);
        assert_eq!(delta(FillKind::Cash, OrderSide::Create).unwrap(), 0);
        assert!(delta(FillKind::Component, OrderSide::Buy).is_err());
        assert!(delta(FillKind::Common, OrderSide::Create).is_err());
    }
    #[test]
    fn price_rule_depends_on_business() {
        let mut order = Order {
            client_ref: 1,
            market: Market::Sse,
            symbol: *b"510050",
            side: OrderSide::Create,
            price_e4: 0,
            quantity: 900_000,
        };
        order.validate().unwrap();
        order.price_e4 = 1;
        assert!(order.validate().is_err());
        order.side = OrderSide::Buy;
        order.validate().unwrap();
        order.price_e4 = 0;
        assert!(order.validate().is_err());
    }
    #[test]
    fn amounts_are_rounded_not_truncated() {
        assert_eq!(yuan_e4(10.01).unwrap(), 100_100);
        assert_eq!(yuan_e4(-0.29).unwrap(), -2_900);
        assert!(yuan_e4(f64::NAN).is_err());
    }
}
