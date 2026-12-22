//! Decides when `pre_trade` knows the whole account and may send orders.
//!
//! Each round queries funds, positions, orders and trades. What was known from
//! earlier rounds and `emt_account_monitor` has to agree with the counter's
//! order and trade lists twice in a row. The lists cover every client of the
//! account, as do the callbacks. The rows themselves go to `Account` as well.

use super::msg::{page_request, Kind, Next, Reply, Request};
use super::sdk::{EMTOrderInfo, EMTTradeReport, SdkStruct};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const PAUSE: Duration = Duration::from_millis(500);
const TIMEOUT: Duration = Duration::from_secs(10);
const ROUNDS: u32 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    Live,
    Final(i32),
}
#[derive(Clone, Copy, Debug)]
struct OrderState {
    status: Option<Status>,
    /// Fills of an ETF creation or redemption do not add up to the order.
    traded: Option<i64>,
}
/// Order, market, `report_index` and trade type.
type TradeKey = (u64, i32, u64, u8);
#[derive(Default)]
struct Book {
    orders: HashMap<u64, OrderState>,
    trades: HashMap<TradeKey, i64>,
}
impl Book {
    fn order(&mut self, raw: &EMTOrderInfo) {
        let state = OrderState {
            // `EMT_ORDER_STATUS_TYPE`. Partial fills are not pushed as such.
            status: match raw.order_status {
                0 | 2 | 4 => Some(Status::Live),
                status @ (1 | 3 | 5 | 6) => Some(Status::Final(status)),
                _ => None,
            },
            traded: (raw.business_type == 0).then_some(raw.qty_traded),
        };
        self.orders.insert(raw.order_emt_id, state);
    }
    fn trade(&mut self, raw: &EMTTradeReport) {
        let key = (
            raw.order_emt_id,
            raw.market,
            raw.report_index,
            raw.trade_type,
        );
        self.trades.insert(key, raw.quantity);
    }
}
/// The first difference between what is known and the counter's lists.
fn difference(known: &Book, listed: &Book) -> Option<String> {
    if let Some(id) = known
        .orders
        .keys()
        .find(|id| !listed.orders.contains_key(id))
    {
        return Some(format!("order {id} is missing in the counter's list"));
    }
    let mut filled: HashMap<u64, i64> = HashMap::new();
    for (key, quantity) in &listed.trades {
        if known.trades.get(key) != Some(quantity) {
            return Some(format!("trade {} of order {} differs", key.2, key.0));
        }
        *filled.entry(key.0).or_default() += quantity;
    }
    if known.trades.len() != listed.trades.len() {
        return Some("a known trade is missing in the counter's list".into());
    }
    for (id, order) in &listed.orders {
        let Some(status) = order.status else {
            return Some(format!("order {id} has an unknown status"));
        };
        if known.orders.get(id).and_then(|known| known.status) != Some(status) {
            return Some(format!("order {id} has a different status"));
        }
        if order
            .traded
            .is_some_and(|traded| traded != filled.get(id).copied().unwrap_or(0))
        {
            return Some(format!("order {id} does not match its fills"));
        }
    }
    None
}

enum Phase {
    Offline,
    /// Next round after a pause.
    Pausing(Instant),
    Querying {
        kind: Kind,
        reference: i64,
        /// Outstanding request and when it was last heard of.
        request: Option<(i64, Instant)>,
        listed: Book,
    },
    Ready,
}
pub struct Reconciler {
    known: Book,
    phase: Phase,
    matched: u32,
    /// Why the last round failed, until read.
    problem: Option<String>,
}
impl Default for Reconciler {
    fn default() -> Self {
        Self {
            known: Book::default(),
            phase: Phase::Offline,
            matched: 0,
            problem: None,
        }
    }
}
impl Reconciler {
    pub fn ready(&self) -> bool {
        matches!(self.phase, Phase::Ready)
    }
    pub fn take_problem(&mut self) -> Option<String> {
        self.problem.take()
    }
    /// When the account stream comes up, or missed something.
    pub fn start(&mut self, now: Instant) {
        self.matched = 0;
        self.phase = Phase::Pausing(now);
    }
    /// When the account stream goes down.
    pub fn stop(&mut self) {
        self.phase = Phase::Offline;
    }
    /// Takes every message of the account stream.
    pub fn on_event(&mut self, reply: &Reply) {
        match reply.kind {
            Kind::OnOrderEvent => {
                if let Some(order) = reply.row() {
                    self.known.order(&order);
                }
            }
            Kind::OnTradeEvent => {
                if let Some(trade) = reply.row() {
                    self.known.trade(&trade);
                }
            }
            _ => {}
        }
    }
    /// Takes every reply to a query.
    pub fn on_query(&mut self, reply: &Reply, now: Instant) {
        let Phase::Querying {
            kind,
            reference,
            request,
            listed,
        } = &mut self.phase
        else {
            return;
        };
        // A late reply of an abandoned round.
        if !request.is_some_and(|(id, _)| id == reply.request_id) {
            return;
        }
        if reply.error.error_id != 0 {
            let problem = format!("{kind:?} failed: {}", { reply.error.error_id });
            return self.retry(problem, now);
        }
        match kind {
            Kind::QueryOrdersByPage => {
                if let Some((Some(row), _)) = reply.paged() {
                    listed.order(&row);
                }
            }
            Kind::QueryTradesByPage => {
                if let Some((Some(row), _)) = reply.paged() {
                    listed.trade(&row);
                }
            }
            _ => {}
        }
        match reply.next(*reference) {
            Err(error) => {
                let problem = format!("{kind:?}: {error}");
                return self.retry(problem, now);
            }
            Ok(Next::Row) => {
                *request = Some((reply.request_id, now));
                return;
            }
            Ok(Next::Page(next)) => {
                (*reference, *request) = (next, None);
                return;
            }
            Ok(Next::End) => (*reference, *request) = (0, None),
        }
        *kind = match kind {
            Kind::QueryFund => Kind::QueryPositionByPage,
            Kind::QueryPositionByPage => Kind::QueryOrdersByPage,
            Kind::QueryOrdersByPage => Kind::QueryTradesByPage,
            _ => {
                let problem = difference(&self.known, listed);
                // `Account` has these rows too, so the next round compares
                // with everything it knows.
                self.known.orders.extend(listed.orders.drain());
                self.known.trades.extend(listed.trades.drain());
                if let Some(problem) = problem {
                    return self.retry(problem, now);
                }
                self.matched += 1;
                self.phase = if self.matched >= ROUNDS {
                    Phase::Ready
                } else {
                    Phase::Pausing(now + PAUSE)
                };
                return;
            }
        };
    }
    fn retry(&mut self, problem: String, now: Instant) {
        self.problem = Some(problem);
        self.matched = 0;
        self.phase = Phase::Pausing(now + PAUSE);
    }
    /// Calls `send` with the next query, numbered by `next_id`, when one is due.
    pub fn poll<T>(
        &mut self,
        now: Instant,
        mut next_id: impl FnMut() -> i64,
        send: impl FnOnce(&Request) -> T,
    ) -> Option<T> {
        if matches!(self.phase, Phase::Pausing(at) if now >= at) {
            self.phase = Phase::Querying {
                kind: Kind::QueryFund,
                reference: 0,
                request: None,
                listed: Book::default(),
            };
        }
        let Phase::Querying {
            kind,
            reference,
            request,
            ..
        } = &mut self.phase
        else {
            return None;
        };
        if let Some((_, heard)) = request {
            if now.saturating_duration_since(*heard) >= TIMEOUT {
                let problem = format!("{kind:?} timed out");
                self.retry(problem, now);
            }
            return None;
        }
        let page = page_request(*reference);
        let id = next_id();
        *request = Some((id, now));
        Some(send(&Request {
            kind: *kind,
            create_time_us: 0,
            request_id: id,
            body: if *kind == Kind::QueryFund {
                &[]
            } else {
                page.as_bytes()
            },
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::super::sdk::{EMTQueryByPageReq, EMTQueryStkPositionRsp, PageInfo, EMTRI};
    use super::*;

    fn order(id: u64, status: i32, traded: i64) -> EMTOrderInfo {
        let mut raw = EMTOrderInfo::zeroed();
        (raw.order_emt_id, raw.order_status, raw.qty_traded) = (id, status, traded);
        raw
    }
    fn trade(id: u64, index: u64, quantity: i64) -> EMTTradeReport {
        let mut raw = EMTTradeReport::zeroed();
        (raw.order_emt_id, raw.report_index, raw.quantity) = (id, index, quantity);
        raw
    }
    #[derive(Default)]
    struct Counter {
        orders: Vec<EMTOrderInfo>,
        trades: Vec<EMTTradeReport>,
        silent: bool,
    }
    struct Session {
        reconciler: Reconciler,
        counter: Counter,
        now: Instant,
        queries: usize,
    }
    impl Session {
        fn new(counter: Counter) -> Self {
            let now = Instant::now();
            let mut reconciler = Reconciler::default();
            reconciler.start(now);
            Self {
                reconciler,
                counter,
                now,
                queries: 0,
            }
        }
        fn push(&mut self, kind: Kind, body: &[u8]) {
            let reply = Reply {
                kind,
                request_id: 0,
                last: true,
                error: EMTRI::zeroed(),
                body,
            };
            self.reconciler.on_event(&reply);
        }
        fn answer(&mut self, kind: Kind, id: i64, page: EMTQueryByPageReq) {
            let (size, rows): (usize, Vec<Vec<u8>>) = match kind {
                Kind::QueryOrdersByPage => {
                    let rows = self.counter.orders.iter();
                    (140, rows.map(|row| row.as_bytes().to_vec()).collect())
                }
                Kind::QueryTradesByPage => {
                    let rows = self.counter.trades.iter();
                    (131, rows.map(|row| row.as_bytes().to_vec()).collect())
                }
                _ => (size_of::<EMTQueryStkPositionRsp>(), Vec::new()),
            };
            let rest = &rows[(page.reference as usize).min(rows.len())..];
            let rows = &rest[..rest.len().min(page.req_count as usize)];
            let empty = vec![vec![0; size]];
            let first = usize::from(!rows.is_empty());
            let rows = if rows.is_empty() { &empty } else { rows };
            for (i, row) in rows.iter().enumerate() {
                let mut info = PageInfo::zeroed();
                info.req_count = page.req_count;
                info.sequence = (i + first) as i64;
                info.query_reference = page.reference + info.sequence;
                let reply = Reply {
                    kind,
                    request_id: id,
                    last: i + 1 == rows.len(),
                    error: EMTRI::zeroed(),
                    body: &[row, info.as_bytes()].concat(),
                };
                self.reconciler.on_query(&reply, self.now);
            }
        }
        fn run(&mut self, seconds: u64) -> bool {
            for _ in 0..seconds * 10 {
                // Several pages may be due at the same time.
                for _ in 0..8 {
                    let mut id = self.queries as i64;
                    let next_id = || {
                        id += 1;
                        id
                    };
                    let sent = self.reconciler.poll(self.now, next_id, |request| {
                        let page = EMTQueryByPageReq::from_bytes(request.body);
                        (
                            request.kind,
                            request.request_id,
                            page.unwrap_or(page_request(0)),
                        )
                    });
                    if let Some((kind, id, page)) = sent {
                        self.queries += 1;
                        if !self.counter.silent {
                            self.answer(kind, id, page);
                        }
                    }
                }
                self.now += Duration::from_millis(100);
            }
            self.reconciler.ready()
        }
    }

    #[test]
    fn an_empty_day_needs_two_rounds() {
        let mut session = Session::new(Counter::default());
        assert!(session.run(2));
        assert_eq!(session.queries, 8);
    }
    #[test]
    fn all_pages_are_compared() {
        let mut session = Session::new(Counter {
            orders: (1..=400).map(|id| order(id, 1, 100)).collect(),
            trades: (1..=400).map(|id| trade(id, id, 100)).collect(),
            silent: false,
        });
        // Pages: 1 + 1 + 3 + 3 per round. The first round finds them all new,
        // as after a late start; two more have to agree.
        assert!(session.run(2));
        assert_eq!(session.queries, 24);
        let problem = session.reconciler.take_problem().unwrap();
        assert!(problem.starts_with("trade "), "{problem}");
        // Replayed duplicates change nothing.
        let (order, trade) = (session.counter.orders[0], session.counter.trades[0]);
        session.push(Kind::OnOrderEvent, order.as_bytes());
        session.push(Kind::OnTradeEvent, trade.as_bytes());
        session.reconciler.start(session.now);
        assert!(session.run(2));
        assert!(session.reconciler.take_problem().is_none());
    }
    #[test]
    fn partial_fills_and_statuses_must_agree() {
        let mut session = Session::new(Counter {
            orders: vec![order(1, 2, 100)],
            trades: vec![trade(1, 1, 100)],
            silent: false,
        });
        session.push(Kind::OnOrderEvent, order(1, 4, 0).as_bytes());
        session.push(Kind::OnTradeEvent, trade(1, 1, 100).as_bytes());
        assert!(session.run(2));
        for (listed, problem) in [
            (order(1, 2, 200), "order 1 does not match its fills"),
            (order(1, 7, 100), "order 1 has an unknown status"),
            (order(2, 4, 0), "order 1 is missing in the counter's list"),
        ] {
            session.counter.orders = vec![listed];
            session.reconciler.start(session.now);
            assert!(!session.run(2));
            assert_eq!(session.reconciler.take_problem().unwrap(), problem);
        }
    }
    #[test]
    fn stopped_until_started_again() {
        let mut session = Session::new(Counter::default());
        assert!(session.run(2));
        session.reconciler.stop();
        assert!(!session.run(2));
        // Traded meanwhile.
        session.counter.orders.push(order(1, 1, 100));
        session.counter.trades.push(trade(1, 1, 100));
        session.reconciler.start(session.now);
        assert!(session.run(2));
        assert_eq!(session.queries, 8 + 12);
    }
    #[test]
    fn silence_is_not_agreement() {
        let mut session = Session::new(Counter {
            silent: true,
            ..Counter::default()
        });
        assert!(!session.run(12));
        assert_eq!(
            session.reconciler.take_problem().unwrap(),
            "QueryFund timed out"
        );
        session.counter.silent = false;
        assert!(session.run(12));
    }
}
