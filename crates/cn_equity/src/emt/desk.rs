//! The EMT account as the shared `pre_trade` sees it: rules, ETF baskets and
//! the ledger, kept current from `account_pubs/emt_pm`, and checked requests
//! for `emt_engine`.
//!
//! Orders need all of it: rules loaded, account stream alive and the ledger
//! agreeing with the counter. Cancels do not.

use super::account::{Account, Key, Limits, News, Rules};
use super::etf::{Basket, Component, Etf, Replace};
use super::ipc::*;
use super::msg::{Kind, Next, Reply, Request, MAX_CLIENT_QUERY, REPLY_LEN, REQUEST_LEN};
use super::normalize::Market;
use super::reconcile::Reconciler;
use super::sdk::*;
use super::trade::{market_to_sdk, parse_symbol, Order, OrderSide};
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The stream reports every second.
const STREAM_TIMEOUT: Duration = Duration::from_secs(3);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const QUERY_RETRY: Duration = Duration::from_secs(1);

pub type Payload = [u8; REQUEST_LEN];

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeskConfig {
    /// `SSE:600000`. Basket stocks of `etfs` need no entry.
    pub stocks: Vec<String>,
    pub etfs: Vec<String>,
    /// Minimum creation units per creation or redemption.
    pub max_etf_units: i64,
    pub limits: Limits,
}
impl DeskConfig {
    pub fn validate(&self) -> Result<()> {
        let mut seen = HashSet::new();
        for name in self.stocks.iter().chain(&self.etfs) {
            ensure!(seen.insert(security(name)?), "{name} is listed twice");
        }
        ensure!(!seen.is_empty(), "no stocks or ETFs configured");
        let limits = &self.limits;
        ensure!(
            self.max_etf_units > 0
                && limits.max_order_value_e4 > 0
                && limits.max_open_orders > 0
                && limits.max_orders_per_second > 0
                && limits.fee_e4 >= 0,
            "limits must be positive"
        );
        Ok(())
    }
}
pub fn security(name: &str) -> Result<Key> {
    let (market, code) = name.split_once(':').context("expected SSE:CODE")?;
    let market = match market {
        "SSE" => Market::Sse,
        "SZSE" => Market::Szse,
        _ => anyhow::bail!("unknown market in {name}"),
    };
    Ok((market, parse_symbol(code)?))
}
pub fn name(key: Key) -> String {
    format!("{}:{}", key.0.as_str(), String::from_utf8_lossy(&key.1))
}

#[derive(Clone, Copy)]
enum Load {
    Etf(Key),
    Basket(Key),
    Security(Key),
}
/// The day's rules and baskets, one query at a time.
struct Loader {
    queue: VecDeque<Load>,
    request: Option<(i64, Instant)>,
    due: Instant,
    etfs: HashMap<Key, Etf>,
    components: Vec<Component>,
    securities: HashSet<Key>,
}
impl Loader {
    fn next(&mut self, id: impl FnOnce() -> i64, now: Instant) -> Result<Option<Payload>> {
        if now < self.due || self.request.is_some() {
            return Ok(None);
        }
        let Some(&load) = self.queue.front() else {
            return Ok(None);
        };
        let ticker = |key: Key| {
            let mut ticker = [0; 16];
            ticker[..6].copy_from_slice(&key.1);
            (market_to_sdk(key.0), ticker)
        };
        let (kind, body) = match load {
            Load::Etf(key) => {
                let (market, ticker) = ticker(key);
                let body = EMTQueryETFBaseReq { market, ticker };
                (Kind::QueryETF, body.as_bytes().to_vec())
            }
            Load::Basket(key) => {
                let (market, ticker) = ticker(key);
                let body = EMTQueryETFComponentReq { market, ticker };
                (Kind::QueryETFTickerBasket, body.as_bytes().to_vec())
            }
            Load::Security(key) => {
                let (market, ticker) = ticker(key);
                let body = EMTQuerySecurityInfoReq { ticker, market };
                (Kind::QuerySecurityInfo, body.as_bytes().to_vec())
            }
        };
        let request_id = id();
        self.request = Some((request_id, now));
        self.components.clear();
        let request = Request {
            kind,
            create_time_us: now_us(),
            request_id,
            body: &body,
        };
        request.to_payload().map(Some)
    }
}

/// Everything but the IPC.
pub struct Desk {
    max_etf_units: i64,
    account: Account,
    baskets: HashMap<Key, Basket>,
    loader: Loader,
    reconciler: Reconciler,
    /// Expected number and arrival of the last message of the account stream.
    stream: Option<(i64, Instant)>,
    connected: bool,
    ready: bool,
    next_id: i64,
    log: Vec<String>,
}
impl Desk {
    pub fn new(config: &DeskConfig, now: Instant) -> Result<Self> {
        config.validate()?;
        let mut queue = VecDeque::new();
        let mut securities = HashSet::new();
        for etf in &config.etfs {
            let key = security(etf)?;
            // The ETF's own rules depend on its `Etf`.
            queue.extend([Load::Etf(key), Load::Basket(key), Load::Security(key)]);
            securities.insert(key);
        }
        for stock in &config.stocks {
            let key = security(stock)?;
            queue.push_back(Load::Security(key));
            securities.insert(key);
        }
        Ok(Self {
            max_etf_units: config.max_etf_units,
            account: Account::new(config.limits),
            baskets: HashMap::new(),
            loader: Loader {
                queue,
                request: None,
                due: now,
                etfs: HashMap::new(),
                components: Vec::new(),
                securities,
            },
            reconciler: Reconciler::default(),
            stream: None,
            connected: false,
            ready: false,
            // Apart from those of a previous run, whose replies may still come.
            next_id: now_us() / 1_000_000 % 1_000_000 * 1_000 + 1,
            log: Vec::new(),
        })
    }
    pub fn ready(&self) -> bool {
        self.ready
    }
    pub fn account(&self) -> &Account {
        &self.account
    }
    pub fn take_news(&mut self) -> Vec<News> {
        self.account.take_news()
    }
    pub fn basket(&self, etf: Key) -> Option<&Basket> {
        self.baskets.get(&etf)
    }
    /// Everything with rules: configured or in a basket.
    pub fn securities(&self) -> impl Iterator<Item = Key> + '_ {
        self.loader.securities.iter().copied()
    }
    pub fn take_log(&mut self) -> Vec<String> {
        std::mem::take(&mut self.log)
    }
    fn apply(&mut self, reply: &Reply) {
        if let Err(error) = self.account.on_reply(reply) {
            self.log.push(format!("{:?}: {error:#}", reply.kind));
        }
    }
    /// A message of `account_pubs/emt_pm`.
    pub fn on_account(&mut self, reply: &Reply, now: Instant) {
        let number = reply.request_id;
        let missed = self.stream.is_some_and(|(next, _)| next != number);
        self.stream = Some((number + 1, now));
        if missed {
            self.log.push("account stream restarted or lost".into());
        }
        let was = self.connected;
        if reply.kind == Kind::AccountStream {
            self.connected = reply.body == 1u32.to_le_bytes();
        }
        if self.connected && (missed || !was) {
            self.reconciler.start(now);
        } else if !self.connected {
            self.reconciler.stop();
        }
        if reply.kind == Kind::OnCancelOrderError {
            let code = reply.error.error_id;
            self.log.push(format!("cancel failed: {code}"));
        }
        self.reconciler.on_event(reply);
        self.apply(reply);
        self.update();
    }
    /// A message of `query_resps/emt`.
    pub fn on_query(&mut self, reply: &Reply, now: Instant) {
        if self
            .loader
            .request
            .is_some_and(|(id, _)| id == reply.request_id)
        {
            self.loader.request = Some((reply.request_id, now));
            if let Err(error) = self.on_load(reply) {
                self.retry_load(&format!("{error:#}"), now);
            }
        } else {
            self.reconciler.on_query(reply, now);
            self.apply(reply);
        }
        self.update();
    }
    fn on_load(&mut self, reply: &Reply) -> Result<()> {
        let code = reply.error.error_id;
        ensure!(code == 0, "error {code} {}", text(&reply.error.error_msg));
        let load = *self.loader.queue.front().context("nothing to load")?;
        match load {
            Load::Etf(key) => {
                let raw: EMTQueryETFBaseRsp = reply.row().context("no data")?;
                let etf = Etf::try_from(&raw)?;
                ensure!((etf.market, etf.symbol) == key, "another security");
                self.loader.etfs.insert(key, etf);
            }
            Load::Basket(key) => {
                if let Some(raw) = reply.row::<EMTQueryETFComponentRsp>() {
                    self.loader.components.push(Component::try_from(&raw)?);
                }
                if reply.last {
                    let etf = self.loader.etfs.get(&key).context("no ETF")?.clone();
                    let components = std::mem::take(&mut self.loader.components);
                    let basket = Basket::new(etf, components)?;
                    for c in basket.components() {
                        // Cash components and other markets are never delivered.
                        let Some(market) = c.market.filter(|_| c.replace != Replace::Must) else {
                            continue;
                        };
                        let stock = (market, parse_symbol(&c.ticker)?);
                        if self.loader.securities.insert(stock) {
                            self.loader.queue.push_back(Load::Security(stock));
                        }
                    }
                    self.baskets.insert(key, basket);
                }
            }
            Load::Security(key) => {
                let raw: EMTQuerySecurityInfoRsp = reply.row().context("no data")?;
                ensure!(
                    super::trade::listing(raw.market, &raw.ticker)? == key,
                    "another security"
                );
                let rules = Rules::try_from(&raw)?;
                self.account.set_rules(
                    key,
                    match self.loader.etfs.get(&key) {
                        Some(etf) => rules.for_etf(etf),
                        None => rules,
                    },
                );
            }
        }
        if reply.next(0)? == Next::End {
            self.loader.request = None;
            self.loader.queue.pop_front();
        }
        Ok(())
    }
    fn retry_load(&mut self, reason: &str, now: Instant) {
        let what = match self.loader.queue.front() {
            Some(Load::Etf(key)) => format!("ETF {}", name(*key)),
            Some(Load::Basket(key)) => format!("basket of {}", name(*key)),
            Some(Load::Security(key)) => format!("rules of {}", name(*key)),
            None => "nothing".into(),
        };
        self.log.push(format!("loading {what} failed: {reason}"));
        self.loader.request = None;
        self.loader.due = now + QUERY_RETRY;
    }
    /// A message of `order_resps/emt`.
    pub fn on_order_reply(&mut self, reply: &Reply) {
        let code = reply.error.error_id;
        if code != 0 {
            let reason = text(&reply.error.error_msg);
            let (kind, id) = (reply.kind, reply.request_id);
            self.log.push(format!("{kind:?} {id}: {code} {reason}"));
        }
        self.apply(reply);
    }
    /// A secondary-market order, with its shares and cash set aside. The
    /// result has to be sent.
    pub fn place(&mut self, order: &Order, now: Instant) -> Result<Payload> {
        ensure!(self.ready, "account is not ready");
        ensure!(
            matches!(order.side, OrderSide::Buy | OrderSide::Sell),
            "use convert for a creation or redemption"
        );
        let raw = self.account.reserve(order, None, now)?;
        request(Kind::InsertOrder, order.client_ref, raw.as_bytes())
    }
    /// Creates `units` minimum units of an ETF from its stocks, or redeems
    /// them when negative.
    pub fn convert(
        &mut self,
        client_ref: u32,
        etf: Key,
        units: i64,
        now: Instant,
    ) -> Result<Payload> {
        ensure!(self.ready, "account is not ready");
        ensure!(units.abs() <= self.max_etf_units, "too many ETF units");
        let basket = self.baskets.get(&etf).context("not a configured ETF")?;
        let raw = if units > 0 {
            let plan = basket.creation_plan(units, |market, symbol| {
                let stock = self.account.available((market, *symbol));
                stock.map_or(0, |stock| stock.transferable)
            })?;
            let order = plan.order(client_ref)?;
            self.account.reserve(&order, Some(&plan), now)?
        } else {
            let order = basket.redemption_order(client_ref, -units)?;
            self.account.reserve(&order, None, now)?
        };
        request(Kind::InsertOrder, client_ref, raw.as_bytes())
    }
    pub fn cancel(client_ref: u32, order_id: u64) -> Result<Payload> {
        request(Kind::CancelOrder, client_ref, &order_id.to_le_bytes())
    }
    /// The next query for `emt_engine`, when one is due.
    pub fn poll(&mut self, now: Instant) -> Result<Option<Payload>> {
        let silent = |(_, heard): (i64, Instant)| now >= heard + STREAM_TIMEOUT;
        if self.connected && self.stream.is_some_and(silent) {
            self.connected = false;
            self.reconciler.stop();
            self.log.push("account stream is silent".into());
        }
        if self
            .loader
            .request
            .is_some_and(|(_, sent)| now >= sent + QUERY_TIMEOUT)
        {
            self.retry_load("timed out", now);
        }
        let next_id = &mut self.next_id;
        let mut id = || {
            *next_id = *next_id % MAX_CLIENT_QUERY + 1;
            *next_id
        };
        let query = if self.loader.queue.is_empty() {
            let query = self.reconciler.poll(now, id, |query| query.to_payload());
            query.transpose()?
        } else {
            self.loader.next(&mut id, now)?
        };
        if let Some(problem) = self.reconciler.take_problem() {
            self.log.push(format!("not reconciled: {problem}"));
        }
        self.update();
        Ok(query)
    }
    fn update(&mut self) {
        let ready = self.loader.queue.is_empty() && self.connected && self.reconciler.ready();
        if ready == self.ready {
            return;
        }
        self.ready = ready;
        self.log
            .push(if ready { "ready" } else { "not ready" }.into());
        if ready {
            for (key, own, counter) in self.account.differences() {
                let name = name(key);
                self.log
                    .push(format!("position {name}: {own}, counter {counter}"));
            }
        }
    }
}
fn request(kind: Kind, client_ref: u32, body: &[u8]) -> Result<Payload> {
    let request = Request {
        kind,
        create_time_us: now_us(),
        request_id: client_ref.into(),
        body,
    };
    request.to_payload()
}
fn now_us() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_micros() as i64)
}

/// The iceoryx2 side of a `Desk`.
pub struct Link {
    account: Inlet<REPLY_LEN>,
    order_replies: Inlet<REPLY_LEN>,
    query_replies: Inlet<REPLY_LEN>,
    orders: Outlet<REQUEST_LEN>,
    queries: Outlet<REQUEST_LEN>,
}
impl Link {
    pub fn open(process: &str, namespace: &str) -> Result<Self> {
        let services = Services::new(process, namespace)?;
        let inlet = |service| -> Result<Inlet<REPLY_LEN>> {
            Ok(services.replies(service)?.subscriber_builder().create()?)
        };
        let outlet = |service| -> Result<Outlet<REQUEST_LEN>> {
            Ok(services.requests(service)?.publisher_builder().create()?)
        };
        Ok(Self {
            account: inlet(ACCOUNT_PUBS)?,
            order_replies: inlet(ORDER_RESPS)?,
            query_replies: inlet(QUERY_RESPS)?,
            orders: outlet(ORDER_REQS)?,
            queries: outlet(QUERY_REQS)?,
        })
    }
    /// Without an engine to receive it, a new order is released again.
    pub fn send(&self, desk: &mut Desk, payload: &Payload) -> Result<()> {
        if self.orders.send_copy(*payload)? == 0 {
            let refusal = Request::parse(payload)?.refuse("emt_engine is not running")?;
            desk.on_order_reply(&Reply::parse(&refusal)?);
            anyhow::bail!("emt_engine is not running");
        }
        Ok(())
    }
    /// Hands everything received to the desk and sends its next query. Returns
    /// whether there was anything.
    pub fn poll(&self, desk: &mut Desk, now: Instant) -> Result<bool> {
        let mut busy = false;
        while let Some(sample) = self.account.receive()? {
            busy = true;
            desk.on_account(&Reply::parse(sample.payload())?, now);
        }
        while let Some(sample) = self.order_replies.receive()? {
            busy = true;
            desk.on_order_reply(&Reply::parse(sample.payload())?);
        }
        if let Some(sample) = self.query_replies.receive()? {
            busy = true;
            desk.on_query(&Reply::parse(sample.payload())?, now);
        }
        if let Some(query) = desk.poll(now)? {
            if self.queries.send_copy(query)? == 0 {
                let refusal = Request::parse(&query)?.refuse("emt_engine is not running")?;
                desk.on_query(&Reply::parse(&refusal)?, now);
            }
        }
        Ok(busy)
    }
}

#[cfg(test)]
mod tests {
    use super::super::msg::{error, NOT_SENT};
    use super::*;

    fn config() -> DeskConfig {
        DeskConfig {
            stocks: vec!["SSE:600000".into()],
            etfs: Vec::new(),
            max_etf_units: 1,
            limits: Limits {
                max_order_value_e4: 1_000_000_000,
                max_open_orders: 20,
                max_orders_per_second: 10,
                fee_e4: 10,
            },
        }
    }
    struct Counter {
        core: Desk,
        now: Instant,
        number: i64,
        /// Refuse this many security queries.
        failures: usize,
    }
    impl Counter {
        fn new() -> Self {
            let now = Instant::now();
            Self {
                core: Desk::new(&config(), now).unwrap(),
                now,
                number: 0,
                failures: 0,
            }
        }
        fn account(&mut self, kind: Kind, body: &[u8]) {
            let reply = Reply {
                kind,
                request_id: self.number,
                last: true,
                error: EMTRI::zeroed(),
                body,
            };
            self.number += 1;
            self.core.on_account(&reply, self.now);
        }
        /// An account of 1000 yuan and 500 shares, without orders.
        fn answer(&mut self, query: &Payload) {
            let query = Request::parse(query).unwrap();
            let mut code = 0;
            let mut position = EMTQueryStkPositionRsp::zeroed();
            position.ticker[..6].copy_from_slice(b"600000");
            position.market = 2;
            (position.total_qty, position.yesterday_position) = (500, 500);
            let body = match query.kind {
                Kind::QuerySecurityInfo => {
                    if self.failures > 0 {
                        self.failures -= 1;
                        code = 7;
                    }
                    let mut raw = EMTQuerySecurityInfoRsp::zeroed();
                    (raw.ticker, raw.market) = (position.ticker, 2);
                    (raw.qty_unit, raw.price_unit) = (100, 0.01);
                    raw.as_bytes().to_vec()
                }
                Kind::QueryFund => {
                    let mut raw = EMTQueryFundRsp::zeroed();
                    raw.buying_power = 1_000.0;
                    raw.as_bytes().to_vec()
                }
                kind => {
                    let mut info = PageInfo::zeroed();
                    info.req_count = 200;
                    let row = match kind {
                        Kind::QueryPositionByPage => {
                            (info.sequence, info.query_reference) = (1, 1);
                            position.as_bytes().to_vec()
                        }
                        Kind::QueryOrdersByPage => EMTOrderInfo::zeroed().as_bytes().to_vec(),
                        Kind::QueryTradesByPage => EMTTradeReport::zeroed().as_bytes().to_vec(),
                        other => panic!("unexpected {other:?}"),
                    };
                    [&row, info.as_bytes()].concat()
                }
            };
            let reply = Reply {
                kind: query.kind,
                request_id: query.request_id,
                last: true,
                error: error(code, ""),
                body: &body,
            };
            self.core.on_query(&reply, self.now);
        }
        fn run(&mut self, seconds: u64, heartbeat: bool) -> bool {
            for step in 0..seconds * 10 {
                if heartbeat && step % 10 == 0 {
                    self.account(Kind::AccountStream, &1u32.to_le_bytes());
                }
                while let Some(query) = self.core.poll(self.now).unwrap() {
                    self.answer(&query);
                }
                self.now += Duration::from_millis(100);
            }
            self.core.ready()
        }
        fn sell(&mut self, client_ref: u32, quantity: i64) -> Result<Payload> {
            let order = Order {
                client_ref,
                market: Market::Sse,
                symbol: *b"600000",
                side: OrderSide::Sell,
                price_e4: 100_000,
                quantity,
            };
            self.core.place(&order, self.now)
        }
    }

    #[test]
    fn orders_need_rules_a_live_stream_and_an_agreeing_ledger() {
        let mut desk = Counter::new();
        desk.failures = 1;
        // Rules alone are not enough.
        assert!(!desk.run(3, false));
        assert!(desk.sell(1, 100).is_err());
        assert!(desk.run(3, true));
        assert!(desk.sell(1, 100).is_ok());
        // Silence, then a reported disconnection, then a lost message.
        assert!(!desk.run(4, false));
        assert!(desk.run(2, true));
        desk.account(Kind::AccountStream, &0u32.to_le_bytes());
        assert!(!desk.core.ready());
        assert!(desk.run(2, true));
        desk.number += 1;
        desk.account(Kind::AccountStream, &1u32.to_le_bytes());
        assert!(!desk.core.ready());
        assert!(desk.run(2, true));
    }
    #[test]
    fn a_refused_order_frees_its_shares() {
        let mut desk = Counter::new();
        assert!(desk.run(3, true));
        desk.core.take_news();
        let order = desk.sell(1, 500).unwrap();
        assert!(desk.sell(2, 100).is_err());
        let refusal = Request::parse(&order).unwrap().refuse("down").unwrap();
        desk.core.on_order_reply(&Reply::parse(&refusal).unwrap());
        let news = desk.core.take_news();
        assert!(matches!(
            news[..],
            [News::Refused {
                client_ref: 1,
                code: NOT_SENT
            }]
        ));
        assert!(desk.sell(2, 100).is_ok());
    }
}
