//! Positions, T+1 and order limits, for `pre_trade`.
//!
//! Holdings are yesterday's position plus today's trades, so the order in
//! which queries and callbacks arrive does not matter. Feed every message of
//! `emt_account_monitor` and `emt_engine` to `on_reply`, and send only what `reserve` returns.

use super::etf::{CreationPlan, Etf};
use super::msg::{Kind, Reply, OUTCOME_UNKNOWN};
use super::normalize::Market;
use super::sdk::*;
use super::trade::{listing, yuan_e4, FillKind, Order, OrderSide, Symbol};
use anyhow::{bail, ensure, Context, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

pub type Key = (Market, Symbol);

/// What the counter says about a security.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rules {
    pub lot: i64,
    pub tick_e4: i64,
    /// 0 when there is no limit.
    pub upper_e4: i64,
    pub lower_e4: i64,
    /// Same-day use of shares: "in" are redeemed stocks or created ETF shares,
    /// "transfer" is delivery into a creation or redemption.
    pub buy_to_sell: bool,
    pub buy_to_transfer: bool,
    pub in_to_sell: bool,
    pub in_to_transfer: bool,
}
impl TryFrom<&EMTQuerySecurityInfoRsp> for Rules {
    type Error = anyhow::Error;
    /// With the exchanges' rule for stocks: bought today may go into a
    /// creation, redeemed today may be sold.
    fn try_from(raw: &EMTQuerySecurityInfoRsp) -> Result<Self> {
        let rules = Self {
            lot: raw.qty_unit,
            tick_e4: yuan_e4(raw.price_unit)?,
            upper_e4: yuan_e4(raw.highest_price)?,
            lower_e4: yuan_e4(raw.minimum_price)?,
            buy_to_sell: raw.day_trading != 0,
            buy_to_transfer: true,
            in_to_sell: true,
            in_to_transfer: false,
        };
        ensure!(
            rules.lot > 0 && rules.tick_e4 > 0,
            "EMT security has no quantity or price unit"
        );
        Ok(rules)
    }
}
impl Rules {
    pub fn for_etf(self, etf: &Etf) -> Self {
        Self {
            buy_to_sell: etf.buy_to_sell,
            buy_to_transfer: etf.buy_to_redeem,
            in_to_sell: etf.create_to_sell,
            in_to_transfer: etf.create_to_redeem,
            ..self
        }
    }
}
#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub max_order_value_e4: i64,
    pub max_open_orders: usize,
    pub max_orders_per_second: usize,
    /// Cash held back for fees, 1e-4 of the order value.
    pub fee_e4: i64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Holding {
    yesterday: i64,
    bought: i64,
    sold: i64,
    received: i64,
    transferred: i64,
}
impl Holding {
    fn total(&self) -> i64 {
        self.yesterday + self.bought + self.received - self.sold - self.transferred
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Available {
    pub total: i64,
    pub sellable: i64,
    /// For a creation (stocks) or redemption (ETF shares).
    pub transferable: i64,
}
#[derive(Clone, Debug)]
struct Open {
    order: Order,
    /// Cash set aside.
    cost_e4: i64,
    /// Known from the reply to `InsertOrder`, before any order event.
    id: Option<u64>,
    /// Fills to expect: the whole order until it ends otherwise.
    expected: i64,
    filled: i64,
    /// Stocks a creation still has to deliver.
    basket: Vec<(Key, i64)>,
}
impl Open {
    fn key(&self) -> Key {
        (self.order.market, self.order.symbol)
    }
}
/// What `on_reply` learnt, each once, from callbacks or queries alike.
#[derive(Clone, Copy, Debug)]
pub enum News {
    /// A new state of an order.
    Order(EMTOrderInfo),
    /// A fill of an order on this side.
    Trade(EMTTradeReport, OrderSide),
    /// `InsertOrder` failed; there is no order.
    Refused { client_ref: u32, code: i32 },
}
pub struct Account {
    limits: Limits,
    rules: HashMap<Key, Rules>,
    holdings: HashMap<Key, Holding>,
    /// Counter totals of the last position query, for `differences`.
    counter_totals: HashMap<Key, i64>,
    cash_e4: Option<i64>,
    refs: HashSet<u32>,
    /// Sent, without an order event yet.
    pending: HashMap<u32, Open>,
    open: HashMap<u64, Open>,
    sides: HashMap<u64, OrderSide>,
    /// Last reported status and filled quantity.
    states: HashMap<u64, (i32, i64)>,
    news: Vec<News>,
    trades: HashSet<(u64, i32, u64, u8)>,
    /// Trades that arrived before their order.
    early: Vec<EMTTradeReport>,
    sent: VecDeque<Instant>,
}
impl Account {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            rules: HashMap::new(),
            holdings: HashMap::new(),
            counter_totals: HashMap::new(),
            cash_e4: None,
            refs: HashSet::new(),
            pending: HashMap::new(),
            open: HashMap::new(),
            sides: HashMap::new(),
            states: HashMap::new(),
            news: Vec::new(),
            trades: HashSet::new(),
            early: Vec::new(),
            sent: VecDeque::new(),
        }
    }
    pub fn set_rules(&mut self, key: Key, rules: Rules) {
        self.rules.insert(key, rules);
    }
    pub fn rules(&self, key: Key) -> Option<&Rules> {
        self.rules.get(&key)
    }
    pub fn take_news(&mut self) -> Vec<News> {
        std::mem::take(&mut self.news)
    }
    /// Live orders as (order, id, unfilled).
    pub fn live_orders(&self) -> impl Iterator<Item = (&Order, Option<u64>, i64)> {
        let known = self.open.iter().map(|(id, open)| (Some(*id), open));
        let pending = self.pending.values().map(|open| (open.id, open));
        known
            .chain(pending)
            .map(|(id, open)| (&open.order, id, (open.expected - open.filled).max(0)))
    }
    pub fn cash_e4(&self) -> Option<i64> {
        self.cash_e4
    }
    /// Shares free for new orders; open orders are already deducted.
    pub fn available(&self, key: Key) -> Result<Available> {
        let rules = self.rules.get(&key).context("no rules for this security")?;
        let h = self.holdings.get(&key).copied().unwrap_or_default();
        let (mut sells, mut transfers) = (h.sold, h.transferred);
        for open in self.pending.values().chain(self.open.values()) {
            if open.key() == key {
                match open.order.side {
                    OrderSide::Sell => sells += open.expected - open.filled,
                    OrderSide::Redeem => transfers += open.expected - open.filled,
                    OrderSide::Buy | OrderSide::Create => {}
                }
            }
            let basket = open.basket.iter().filter(|(stock, _)| *stock == key);
            transfers += basket.map(|(_, quantity)| quantity).sum::<i64>();
        }
        let (mut both, mut sell_only, mut transfer_only) = (h.yesterday, 0, 0);
        for (quantity, sell, transfer) in [
            (h.bought, rules.buy_to_sell, rules.buy_to_transfer),
            (h.received, rules.in_to_sell, rules.in_to_transfer),
        ] {
            match (sell, transfer) {
                (true, true) => both += quantity,
                (true, false) => sell_only += quantity,
                (false, true) => transfer_only += quantity,
                (false, false) => {}
            }
        }
        let both = (both - (sells - sell_only).max(0) - (transfers - transfer_only).max(0)).max(0);
        Ok(Available {
            total: h.total(),
            sellable: both + (sell_only - sells).max(0),
            transferable: both + (transfer_only - transfers).max(0),
        })
    }
    /// Checks an order and sets its shares and cash aside. Send the result as
    /// `InsertOrder` with `order.client_ref` as the request id. A creation
    /// needs its plan.
    pub fn reserve(
        &mut self,
        order: &Order,
        plan: Option<&CreationPlan>,
        now: Instant,
    ) -> Result<EMTOrderInsertInfo> {
        let raw = order.to_sdk()?;
        ensure!(
            !self.refs.contains(&order.client_ref),
            "order reference {} was already used",
            order.client_ref
        );
        ensure!(
            self.pending.len() + self.open.len() < self.limits.max_open_orders,
            "too many open orders"
        );
        while self
            .sent
            .front()
            .is_some_and(|&at| now.saturating_duration_since(at) >= Duration::from_secs(1))
        {
            self.sent.pop_front();
        }
        ensure!(
            self.sent.len() < self.limits.max_orders_per_second,
            "order rate limit reached"
        );
        let key = (order.market, order.symbol);
        let mut cost = 0;
        let mut basket = Vec::new();
        match order.side {
            OrderSide::Buy | OrderSide::Sell => {
                let rules = self.rules.get(&key).context("no rules for this security")?;
                let price = order.price_e4;
                ensure!(price % rules.tick_e4 == 0, "price is not on a tick");
                ensure!(
                    price >= rules.lower_e4 && (rules.upper_e4 == 0 || price <= rules.upper_e4),
                    "price is outside the daily limits"
                );
                let value = price
                    .checked_mul(order.quantity)
                    .context("order value overflow")?;
                ensure!(
                    value <= self.limits.max_order_value_e4,
                    "order value is above the limit"
                );
                let odd = order.quantity % rules.lot;
                if order.side == OrderSide::Buy {
                    ensure!(odd == 0, "quantity is not a multiple of {}", rules.lot);
                    cost = value + value / 10_000 * self.limits.fee_e4;
                } else {
                    let sellable = self.available(key)?.sellable;
                    ensure!(order.quantity <= sellable, "only {sellable} sellable");
                    // An odd remainder can only be sold as a whole.
                    ensure!(odd == 0 || odd == sellable % rules.lot, "odd lot");
                }
            }
            OrderSide::Redeem => {
                let transferable = self.available(key)?.transferable;
                ensure!(
                    order.quantity <= transferable,
                    "only {transferable} redeemable"
                );
            }
            OrderSide::Create => {
                let plan = plan.context("a creation needs its plan")?;
                ensure!(
                    (plan.market, plan.symbol) == key && plan.quantity == order.quantity,
                    "the plan belongs to another creation"
                );
                for need in &plan.stocks {
                    let stock = (need.market, need.symbol);
                    let have = self.available(stock)?.transferable;
                    ensure!(
                        need.required <= have,
                        "{} needs {}, only {have} available",
                        String::from_utf8_lossy(&need.symbol),
                        need.required
                    );
                    basket.push((stock, need.required));
                }
                cost = plan.required_cash_e4 + plan.estimate_cash_e4.max(0);
            }
        }
        if cost > 0 {
            let cash = self.cash_e4.context("cash is unknown")?;
            ensure!(cost <= cash, "not enough cash");
            self.cash_e4 = Some(cash - cost);
        }
        self.refs.insert(order.client_ref);
        self.sent.push_back(now);
        let open = Open {
            order: *order,
            cost_e4: cost,
            id: None,
            expected: order.quantity,
            filled: 0,
            basket,
        };
        self.pending.insert(order.client_ref, open);
        Ok(raw)
    }
    pub fn total(&self, key: Key) -> i64 {
        self.holdings.get(&key).map_or(0, Holding::total)
    }
    /// Takes any message of either process; repeated ones are harmless.
    pub fn on_reply(&mut self, reply: &Reply) -> Result<()> {
        match reply.kind {
            // Cash returns with the next `QueryFund`.
            Kind::InsertOrder => {
                let code = reply.error.error_id;
                if let Ok(client_ref) = u32::try_from(reply.request_id) {
                    if code == 0 {
                        if let Some(open) = self.pending.get_mut(&client_ref) {
                            open.id = reply.body.try_into().ok().map(u64::from_le_bytes);
                        }
                    } else if code != OUTCOME_UNKNOWN {
                        self.pending.remove(&client_ref);
                        self.news.push(News::Refused { client_ref, code });
                    }
                }
            }
            Kind::OnOrderEvent => {
                let order = reply.row().context("order event without data")?;
                self.on_order(&order)?;
            }
            Kind::OnTradeEvent => {
                let trade = reply.row().context("trade event without data")?;
                self.on_trade(&trade)?;
            }
            Kind::QueryOrdersByPage => {
                if let Some((Some(order), _)) = reply.paged() {
                    self.on_order(&order)?;
                }
            }
            Kind::QueryTradesByPage => {
                if let Some((Some(trade), _)) = reply.paged() {
                    self.on_trade(&trade)?;
                }
            }
            Kind::QueryPositionByPage => {
                if let Some((Some(raw), _)) = reply.paged::<EMTQueryStkPositionRsp>() {
                    let key = listing(raw.market, &raw.ticker)?;
                    self.holdings.entry(key).or_default().yesterday = raw.yesterday_position;
                    self.counter_totals.insert(key, raw.total_qty);
                }
            }
            Kind::QueryFund => {
                if let (0, Some(raw)) = (reply.error.error_id, reply.row::<EMTQueryFundRsp>()) {
                    // The counter may not have seen the pending orders yet.
                    let pending: i64 = self.pending.values().map(|open| open.cost_e4).sum();
                    self.cash_e4 = Some(yuan_e4(raw.buying_power)? - pending);
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn on_order(&mut self, raw: &EMTOrderInfo) -> Result<()> {
        let id = raw.order_emt_id;
        let side = OrderSide::from_sdk(raw.side)?;
        let (market, symbol) = listing(raw.market, &raw.ticker)?;
        let known = self.sides.insert(id, side).is_some();
        if !known {
            self.refs.insert(raw.order_client_id);
            let same = |open: &Open| {
                open.key() == (market, symbol)
                    && (open.order.side, open.order.quantity) == (side, { raw.quantity })
            };
            // The reference alone may belong to another client of the account.
            let own = self.pending.get(&{ raw.order_client_id }).is_some_and(same);
            let open = if own {
                self.pending.remove(&{ raw.order_client_id })
            } else {
                None
            };
            let open = open.unwrap_or_else(|| Open {
                order: Order {
                    client_ref: raw.order_client_id,
                    market,
                    symbol,
                    side,
                    price_e4: yuan_e4(raw.price).unwrap_or(0),
                    quantity: raw.quantity,
                },
                cost_e4: 0,
                id: None,
                expected: raw.quantity,
                filled: 0,
                basket: Vec::new(),
            });
            self.open.insert(id, open);
        }
        let state = ({ raw.order_status }, { raw.qty_traded });
        let ended = |status| matches!(status, 1 | 3 | 5 | 6);
        let old = self.states.get(&id).copied();
        // A query may answer with an older state than a callback before it.
        if old != Some(state) && !old.is_some_and(|(status, _)| ended(status) && !ended(state.0)) {
            self.states.insert(id, state);
            self.news.push(News::Order(*raw));
        }
        // Partly canceled, canceled or rejected: no more fills than these.
        if matches!({ raw.order_status }, 3 | 5 | 6) {
            if let Some(open) = self.open.get_mut(&id) {
                open.expected = raw.qty_traded;
                if raw.qty_traded == 0 {
                    open.basket.clear();
                }
            }
        }
        if !known {
            let (mine, early) = std::mem::take(&mut self.early)
                .into_iter()
                .partition(|trade: &EMTTradeReport| { trade.order_emt_id } == id);
            self.early = early;
            let mine: Vec<EMTTradeReport> = mine;
            for trade in &mine {
                self.on_trade(trade)?;
            }
        }
        self.close(id);
        Ok(())
    }
    fn on_trade(&mut self, raw: &EMTTradeReport) -> Result<()> {
        let id = raw.order_emt_id;
        let Some(&side) = self.sides.get(&id) else {
            self.early.push(*raw);
            return Ok(());
        };
        if !self
            .trades
            .insert((id, raw.market, raw.report_index, raw.trade_type))
        {
            return Ok(());
        }
        let key = listing(raw.market, &raw.ticker)?;
        let quantity = raw.quantity;
        let holding = self.holdings.entry(key).or_default();
        self.news.push(News::Trade(*raw, side));
        let kind = FillKind::from_sdk(raw.trade_type)?;
        match (kind, side) {
            (FillKind::Common, OrderSide::Buy) => holding.bought += quantity,
            (FillKind::Common, OrderSide::Sell) => holding.sold += quantity,
            (FillKind::Primary, OrderSide::Create) | (FillKind::Component, OrderSide::Redeem) => {
                holding.received += quantity
            }
            (FillKind::Primary, OrderSide::Redeem) | (FillKind::Component, OrderSide::Create) => {
                holding.transferred += quantity
            }
            (FillKind::Cash, OrderSide::Create | OrderSide::Redeem) => {}
            _ => bail!("{kind:?} fill of a {side:?} order"),
        }
        if let Some(open) = self.open.get_mut(&id) {
            match kind {
                FillKind::Common | FillKind::Primary => open.filled += quantity,
                FillKind::Component => {
                    for (stock, left) in &mut open.basket {
                        if *stock == key {
                            *left = (*left - quantity).max(0);
                        }
                    }
                    open.basket.retain(|(_, left)| *left > 0);
                }
                FillKind::Cash => {}
            }
        }
        self.close(id);
        Ok(())
    }
    fn close(&mut self, id: u64) {
        let done = |open: &Open| open.filled >= open.expected && open.basket.is_empty();
        if self.open.get(&id).is_some_and(done) {
            self.open.remove(&id);
        }
    }
    /// Securities whose total differs from the last position query, as
    /// (security, own, counter). Only meaningful while nothing is trading.
    pub fn differences(&self) -> Vec<(Key, i64, i64)> {
        self.holdings
            .iter()
            .map(|(key, h)| (*key, h.total(), *self.counter_totals.get(key).unwrap_or(&0)))
            .filter(|(_, own, counter)| own != counter)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::etf::{Need, Replace};
    use super::*;

    const STOCK: Key = (Market::Sse, *b"600000");
    const ETF: Key = (Market::Sse, *b"510050");

    fn account() -> Account {
        let mut account = Account::new(Limits {
            max_order_value_e4: 1_000_000 * 10_000,
            max_open_orders: 3,
            max_orders_per_second: 100,
            fee_e4: 10,
        });
        let stock = Rules {
            lot: 100,
            tick_e4: 100,
            upper_e4: 110_000,
            lower_e4: 90_000,
            buy_to_sell: false,
            buy_to_transfer: true,
            in_to_sell: true,
            in_to_transfer: false,
        };
        account.set_rules(STOCK, stock);
        // No price limits here; bought ETF shares may be redeemed, not sold.
        let etf = Rules {
            tick_e4: 10,
            upper_e4: 0,
            lower_e4: 0,
            ..stock
        };
        account.set_rules(ETF, etf);
        account.holdings.insert(
            STOCK,
            Holding {
                yesterday: 1_050,
                ..Default::default()
            },
        );
        account.cash_e4 = Some(100_000 * 10_000);
        account
    }
    fn order(client_ref: u32, key: Key, side: OrderSide, price_e4: i64, quantity: i64) -> Order {
        Order {
            client_ref,
            market: key.0,
            symbol: key.1,
            side,
            price_e4,
            quantity,
        }
    }
    fn state(id: u64, order: &Order, status: i32, traded: i64) -> EMTOrderInfo {
        let sent = order.to_sdk().unwrap();
        let mut raw = EMTOrderInfo::zeroed();
        raw.order_emt_id = id;
        raw.order_client_id = order.client_ref;
        (raw.ticker, raw.market, raw.side) = (sent.ticker, sent.market, sent.side);
        (raw.quantity, raw.order_status, raw.qty_traded) = (order.quantity, status, traded);
        raw
    }
    fn fill(id: u64, index: u64, key: Key, kind: u8, quantity: i64) -> EMTTradeReport {
        let mut raw = EMTTradeReport::zeroed();
        (raw.order_emt_id, raw.report_index) = (id, index);
        raw.market = super::super::trade::market_to_sdk(key.0);
        raw.ticker[..6].copy_from_slice(&key.1);
        (raw.trade_type, raw.quantity) = (kind, quantity);
        raw
    }
    fn free(account: &Account, key: Key) -> (i64, i64, i64) {
        let a = account.available(key).unwrap();
        (a.total, a.sellable, a.transferable)
    }

    #[test]
    fn bought_stock_is_not_sellable_but_deliverable() {
        let mut account = account();
        let buy = order(1, STOCK, OrderSide::Buy, 100_000, 300);
        account.reserve(&buy, None, Instant::now()).unwrap();
        // 3000 yuan and 0.1 % for fees.
        assert_eq!(account.cash_e4(), Some(96_997 * 10_000));
        // The trade may arrive before the order, and twice.
        account.on_trade(&fill(9, 1, STOCK, b'0', 300)).unwrap();
        account.on_order(&state(9, &buy, 1, 300)).unwrap();
        account.on_trade(&fill(9, 1, STOCK, b'0', 300)).unwrap();
        assert_eq!(free(&account, STOCK), (1_350, 1_050, 1_350));
        assert!(account.open.is_empty() && account.pending.is_empty());
    }
    #[test]
    fn open_sales_are_set_aside_until_they_end() {
        let mut account = account();
        let now = Instant::now();
        let sell = order(1, STOCK, OrderSide::Sell, 100_000, 1_000);
        account.reserve(&sell, None, now).unwrap();
        assert_eq!(free(&account, STOCK), (1_050, 50, 50));
        let more = order(2, STOCK, OrderSide::Sell, 100_000, 100);
        assert!(account.reserve(&more, None, now).is_err());
        account.on_order(&state(9, &sell, 4, 0)).unwrap();
        account.on_trade(&fill(9, 1, STOCK, b'0', 400)).unwrap();
        assert_eq!(free(&account, STOCK), (650, 50, 50));
        account.on_order(&state(9, &sell, 3, 400)).unwrap();
        assert_eq!(free(&account, STOCK), (650, 650, 650));
        // "All traded" ahead of its trade must not free the shares.
        let rest = order(3, STOCK, OrderSide::Sell, 100_000, 650);
        account.reserve(&rest, None, now).unwrap();
        account.on_order(&state(10, &rest, 1, 650)).unwrap();
        assert_eq!(free(&account, STOCK), (650, 0, 0));
        account.on_trade(&fill(10, 2, STOCK, b'0', 650)).unwrap();
        assert_eq!(free(&account, STOCK), (0, 0, 0));
    }
    #[test]
    fn creation_moves_the_basket_and_redemption_returns_it() {
        let mut account = account();
        let now = Instant::now();
        let plan = CreationPlan {
            market: ETF.0,
            symbol: ETF.1,
            quantity: 900_000,
            stocks: vec![Need {
                market: STOCK.0,
                symbol: STOCK.1,
                required: 600,
                available: 1_050,
                replace: Replace::Optional,
            }],
            required_cash_e4: 5_000,
            estimate_cash_e4: -1,
        };
        let create = plan.order(1).unwrap();
        assert!(account.reserve(&create, None, now).is_err());
        account.reserve(&create, Some(&plan), now).unwrap();
        assert_eq!(free(&account, STOCK), (1_050, 450, 450));
        // The same stocks cannot be used twice.
        let again = plan.order(2).unwrap();
        assert!(account.reserve(&again, Some(&plan), now).is_err());
        account.on_order(&state(9, &create, 1, 900_000)).unwrap();
        account.on_trade(&fill(9, 1, ETF, b'3', 900_000)).unwrap();
        assert_eq!(free(&account, STOCK), (1_050, 450, 450));
        account.on_trade(&fill(9, 2, STOCK, b'2', 600)).unwrap();
        account.on_trade(&fill(9, 3, ETF, b'1', 1)).unwrap();
        assert_eq!(free(&account, STOCK), (450, 450, 450));
        // Created shares may be sold, not redeemed.
        assert_eq!(free(&account, ETF), (900_000, 900_000, 0));
        let redeem = order(3, ETF, OrderSide::Redeem, 0, 900_000);
        assert!(account.reserve(&redeem, None, now).is_err());

        let etf = account.holdings.get_mut(&ETF).unwrap();
        etf.yesterday = 900_000;
        account.reserve(&redeem, None, now).unwrap();
        account.on_order(&state(10, &redeem, 1, 900_000)).unwrap();
        account.on_trade(&fill(10, 4, ETF, b'3', 900_000)).unwrap();
        account.on_trade(&fill(10, 5, STOCK, b'2', 600)).unwrap();
        assert_eq!(free(&account, STOCK), (1_050, 1_050, 450));
        assert!(account.open.is_empty());
    }
    #[test]
    fn limits_refuse_before_anything_is_reserved() {
        let mut account = account();
        let now = Instant::now();
        let mut refused = |side, price, quantity, reason: &str| {
            let order = order(1, STOCK, side, price, quantity);
            let error = account.reserve(&order, None, now).unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        };
        refused(OrderSide::Buy, 100_050, 100, "tick");
        refused(OrderSide::Buy, 110_100, 100, "daily limits");
        refused(OrderSide::Buy, 100_000, 150, "multiple");
        refused(OrderSide::Buy, 100_000, 20_000, "cash");
        refused(OrderSide::Buy, 100_000, 200_000, "above the limit");
        refused(OrderSide::Sell, 100_000, 30, "odd lot");
        refused(OrderSide::Sell, 100_000, 1_100, "sellable");
        assert_eq!(account.cash_e4(), Some(100_000 * 10_000));

        account.limits.max_orders_per_second = 2;
        for (client_ref, ok) in [(1, true), (1, false), (2, true), (3, false)] {
            let sell = order(client_ref, STOCK, OrderSide::Sell, 100_000, 100);
            assert_eq!(account.reserve(&sell, None, now).is_ok(), ok);
        }
        let later = now + Duration::from_secs(1);
        let sell = order(3, STOCK, OrderSide::Sell, 100_000, 50);
        account.reserve(&sell, None, later).unwrap();
        let sell = order(4, STOCK, OrderSide::Sell, 100_000, 100);
        assert!(account.reserve(&sell, None, later).is_err());
    }
}
