use crate::{
    ExecutionType, Order, OrderStatus, OrderType, OrderUpdate, Side, TimeInForce, TradeUpdate,
    TradingVenue,
};

pub struct OrderQueryOrderUpdate {
    event_time_us: i64,
    symbol: String,
    order_id: i64,
    client_order_id: i64,
    side: Side,
    order_type: OrderType,
    time_in_force: TimeInForce,
    price: f64,
    quantity: f64,
    cumulative_filled_quantity: f64,
    status: OrderStatus,
    execution_type: ExecutionType,
    venue: TradingVenue,
}

impl OrderQueryOrderUpdate {
    pub fn new(
        order: &Order,
        order_id: i64,
        event_time_us: i64,
        status: OrderStatus,
        execution_type: ExecutionType,
        cumulative_filled_quantity: f64,
        time_in_force: TimeInForce,
    ) -> Self {
        Self::new_with_price(
            order,
            order_id,
            event_time_us,
            status,
            execution_type,
            cumulative_filled_quantity,
            time_in_force,
            None,
        )
    }

    pub fn new_with_price(
        order: &Order,
        order_id: i64,
        event_time_us: i64,
        status: OrderStatus,
        execution_type: ExecutionType,
        cumulative_filled_quantity: f64,
        time_in_force: TimeInForce,
        order_price: Option<f64>,
    ) -> Self {
        Self {
            event_time_us,
            symbol: order.symbol.clone(),
            order_id,
            client_order_id: order.client_order_id,
            side: order.side,
            order_type: order.order_type,
            time_in_force,
            price: order_price
                .filter(|price| price.is_finite() && (*price > 0.0 || order.venue.is_cqg()))
                .unwrap_or(order.price),
            quantity: order.quantity,
            cumulative_filled_quantity,
            status,
            execution_type,
            venue: order.venue,
        }
    }
}

impl OrderUpdate for OrderQueryOrderUpdate {
    fn event_time(&self) -> i64 {
        self.event_time_us
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn order_id(&self) -> i64 {
        self.order_id
    }

    fn client_order_id(&self) -> i64 {
        self.client_order_id
    }

    fn side(&self) -> Side {
        self.side
    }

    fn order_type(&self) -> OrderType {
        self.order_type
    }

    fn time_in_force(&self) -> TimeInForce {
        self.time_in_force
    }

    fn price(&self) -> f64 {
        self.price
    }

    fn quantity(&self) -> f64 {
        self.quantity
    }

    fn cumulative_filled_quantity(&self) -> f64 {
        self.cumulative_filled_quantity
    }

    fn status(&self) -> OrderStatus {
        self.status
    }

    fn execution_type(&self) -> ExecutionType {
        self.execution_type
    }

    fn trading_venue(&self) -> TradingVenue {
        self.venue
    }
}

pub struct OrderQueryTradeUpdate {
    event_time_us: i64,
    trade_time_us: i64,
    symbol: String,
    order_id: i64,
    client_order_id: i64,
    side: Side,
    price: f64,
    cumulative_filled_quantity: f64,
    is_maker: bool,
    venue: TradingVenue,
    order_status: Option<OrderStatus>,
}

impl OrderQueryTradeUpdate {
    pub fn new(
        order: &Order,
        order_id: i64,
        event_time_us: i64,
        cumulative_filled_quantity: f64,
        response_price: Option<f64>,
        order_status: Option<OrderStatus>,
        time_in_force: TimeInForce,
    ) -> Self {
        let is_maker = infer_query_is_maker(order, time_in_force);
        let price = response_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .unwrap_or(order.price);
        Self {
            event_time_us,
            trade_time_us: event_time_us,
            symbol: order.symbol.clone(),
            order_id,
            client_order_id: order.client_order_id,
            side: order.side,
            price,
            cumulative_filled_quantity,
            is_maker,
            venue: order.venue,
            order_status,
        }
    }
}

fn infer_query_is_maker(order: &Order, time_in_force: TimeInForce) -> bool {
    match order.venue {
        TradingVenue::BinanceMargin
        | TradingVenue::BinanceFutures
        | TradingVenue::OkexMargin
        | TradingVenue::OkexFutures => match time_in_force {
            TimeInForce::GTX => true,
            TimeInForce::GTC => order.price > 0.0,
            _ => false,
        },
        _ => false,
    }
}

impl TradeUpdate for OrderQueryTradeUpdate {
    fn event_time(&self) -> i64 {
        self.event_time_us
    }

    fn trade_time(&self) -> i64 {
        self.trade_time_us
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn order_id(&self) -> i64 {
        self.order_id
    }

    fn client_order_id(&self) -> i64 {
        self.client_order_id
    }

    fn side(&self) -> Side {
        self.side
    }

    fn price(&self) -> f64 {
        self.price
    }

    fn is_maker(&self) -> bool {
        self.is_maker
    }

    fn trading_venue(&self) -> TradingVenue {
        self.venue
    }

    fn cumulative_filled_quantity(&self) -> f64 {
        self.cumulative_filled_quantity
    }

    fn order_status(&self) -> Option<OrderStatus> {
        self.order_status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_inference_cannot_be_persisted_as_factual_maker() {
        let order = Order::new(
            TradingVenue::BinanceFutures,
            42,
            crate::OrderType::Limit,
            "BTCUSDT".to_string(),
            Side::Buy,
            2.0,
            100.0,
            false,
            1.0,
            None,
            true,
        );
        for tif in [TimeInForce::GTC, TimeInForce::GTX] {
            let update = OrderQueryTradeUpdate::new(
                &order,
                7,
                1000,
                1.0,
                Some(100.0),
                Some(OrderStatus::PartiallyFilled),
                tif,
            );
            assert!(update.is_maker());
            assert_eq!(update.factual_is_maker(), None);
        }
    }
}
