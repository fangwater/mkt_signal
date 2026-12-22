//! The execution against an account kept in memory.

use super::*;
use cn_equity::emt::{
    msg::{error, Kind, Reply, Request},
    sdk::*,
    trade::market_to_sdk,
};
use std::rc::Rc;

/// Monday 2026-12-21, 10:00 in Beijing.
const OPEN: i64 = 1797818400 * SECOND;
const BANK: Key = (EmtMarket::Sse, *b"600000");
const OTHER: Key = (EmtMarket::Szse, *b"000001");
const ETF: Key = (EmtMarket::Sse, *b"510050");
const UNIT: i64 = 10_000;
/// One unit takes 300 and 200 shares.
const BASKET: [(Key, i64); 2] = [(BANK, 300), (OTHER, 200)];

fn config() -> Config {
    Config::parse(include_str!("../../../../config/emt_exec.example.toml")).unwrap()
}
fn ticker(key: Key) -> [u8; 16] {
    let mut ticker = [0; 16];
    ticker[..6].copy_from_slice(&key.1);
    ticker
}

#[derive(Clone, Copy, Debug)]
struct Sent {
    id: u64,
    raw: EMTOrderInsertInfo,
}
impl Sent {
    /// Side, yuan and shares.
    fn terms(&self) -> (u8, f64, i64) {
        (self.raw.side, self.raw.price, self.raw.quantity)
    }
}
struct Counter {
    state: State,
    desk: Option<Desk>,
    out: Rc<RefCell<Vec<Payload>>>,
    records: Rc<RefCell<Vec<UnifiedOrderRecord>>>,
    /// Yesterday's shares.
    shares: Vec<(Key, i64)>,
    /// A live order of an earlier run.
    old: Option<EMTOrderInfo>,
    number: i64,
    ids: u64,
    now: i64,
    clock: Instant,
}
impl Counter {
    fn new(shares: &[(Key, i64)], old: Option<EMTOrderInfo>) -> Self {
        let config = config();
        let clock = Instant::now();
        let mut counter = Self {
            desk: Some(Desk::new(&config.account, clock).unwrap()),
            state: State::new(TradingVenue::CnEquity, config),
            out: Rc::default(),
            records: Rc::default(),
            shares: shares.to_vec(),
            old,
            number: 0,
            ids: 100,
            now: OPEN,
            clock,
        };
        for step in 0..100 {
            counter.clock = clock + Duration::from_millis(50 * step);
            let at = counter.clock;
            if step % 10 == 0 {
                counter.account(Kind::AccountStream, &1u32.to_le_bytes());
            }
            while let Some(query) = counter.desk().poll(at).unwrap() {
                counter.answer(&query);
            }
        }
        let desk = counter.desk.take().unwrap();
        assert!(desk.ready());
        let out = counter.out.clone();
        let records = counter.records.clone();
        let persist: Persist = Box::new(move |record| {
            records.borrow_mut().push(record.clone());
            Ok(())
        });
        let send: super::Send = Box::new(move |_, payload| {
            out.borrow_mut().push(*payload);
            Ok(())
        });
        PORT.with(|port| {
            *port.borrow_mut() = Some(Port {
                desk,
                send,
                persist,
            })
        });
        counter.step(1);
        counter
    }
    fn desk(&mut self) -> &mut Desk {
        self.desk.as_mut().unwrap()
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
        let at = self.clock;
        match &mut self.desk {
            Some(desk) => desk.on_account(&reply, at),
            None => with_port(|port| {
                port.desk.on_account(&reply, at);
                Ok(())
            })
            .unwrap(),
        }
    }
    fn answer(&mut self, query: &Payload) {
        let at = self.clock;
        let query = Request::parse(query).unwrap();
        let mut rows: Vec<Vec<u8>> = Vec::new();
        let mut paged = None;
        match query.kind {
            Kind::QueryETF => {
                let mut raw = EMTQueryETFBaseRsp::zeroed();
                (raw.market, raw.etf, raw.unit) = (2, ticker(ETF), UNIT as i32);
                (raw.subscribe_status, raw.redemption_status) = (1, 1);
                (raw.buy_to_redemption, raw.creation_to_sell) = (1, 1);
                rows.push(raw.as_bytes().to_vec());
            }
            Kind::QueryETFTickerBasket => {
                for (key, quantity) in BASKET {
                    let mut raw = EMTQueryETFComponentRsp::zeroed();
                    raw.component_ticker = ticker(key);
                    raw.component_market = market_to_sdk(key.0);
                    raw.quantity = quantity;
                    rows.push(raw.as_bytes().to_vec());
                }
            }
            Kind::QuerySecurityInfo => {
                let asked = EMTQuerySecurityInfoReq::from_bytes(query.body).unwrap();
                let mut raw = EMTQuerySecurityInfoRsp::zeroed();
                (raw.ticker, raw.market) = (asked.ticker, asked.market);
                (raw.qty_unit, raw.price_unit) = (100, 0.01);
                (raw.highest_price, raw.minimum_price) = (11.0, 9.0);
                rows.push(raw.as_bytes().to_vec());
            }
            Kind::QueryFund => {
                let mut raw = EMTQueryFundRsp::zeroed();
                raw.buying_power = 1_000_000.0;
                rows.push(raw.as_bytes().to_vec());
            }
            Kind::QueryPositionByPage => {
                paged = Some(size_of::<EMTQueryStkPositionRsp>());
                for &(key, quantity) in &self.shares {
                    let mut raw = EMTQueryStkPositionRsp::zeroed();
                    (raw.ticker, raw.market) = (ticker(key), market_to_sdk(key.0));
                    (raw.total_qty, raw.yesterday_position) = (quantity, quantity);
                    rows.push(raw.as_bytes().to_vec());
                }
            }
            Kind::QueryOrdersByPage => {
                paged = Some(size_of::<EMTOrderInfo>());
                rows.extend(self.old.iter().map(|raw| raw.as_bytes().to_vec()));
            }
            Kind::QueryTradesByPage => paged = Some(size_of::<EMTTradeReport>()),
            other => panic!("unexpected {other:?}"),
        }
        let empty = rows.is_empty();
        if let (true, Some(length)) = (empty, paged) {
            rows.push(vec![0; length]);
        }
        let count = rows.len();
        for (index, mut body) in rows.into_iter().enumerate() {
            if paged.is_some() {
                let mut info = PageInfo::zeroed();
                info.req_count = 200;
                let row = if empty { 0 } else { index as i64 + 1 };
                (info.sequence, info.query_reference) = (row, row);
                body.extend(info.as_bytes());
            }
            let reply = Reply {
                kind: query.kind,
                request_id: query.request_id,
                last: index + 1 == count,
                error: error(0, ""),
                body: &body,
            };
            self.desk().on_query(&reply, at);
        }
    }
    /// 9.99 / 10.00 everywhere.
    fn step(&mut self, us: i64) {
        self.now += us;
        let recv_ns = self.now * 1_000;
        let quote = Quote {
            bid_e4: 99_900,
            ask_e4: 100_000,
            bid_quantity: 1_000,
            ask_quantity: 1_000,
            recv_ns,
        };
        self.state.drive(self.now, |_| Some(quote)).unwrap();
    }
    fn target(&mut self, strategy: &str, document: serde_json::Value) {
        let raw = document.to_string();
        let document = with_port(|port| targets::parse(&raw, &port.desk)).unwrap();
        self.state.import(strategy.into(), document);
    }
    /// New orders and the IDs of canceled ones since the last call.
    fn sent(&mut self) -> (Vec<Sent>, Vec<u64>) {
        let (mut orders, mut cancels) = (Vec::new(), Vec::new());
        for payload in self.out.take() {
            let request = Request::parse(&payload).unwrap();
            if request.kind == Kind::CancelOrder {
                cancels.push(u64::from_le_bytes(request.body.try_into().unwrap()));
            } else {
                assert_eq!(request.kind, Kind::InsertOrder);
                let raw = EMTOrderInsertInfo::from_bytes(request.body).unwrap();
                self.ids += 1;
                orders.push(Sent { id: self.ids, raw });
            }
        }
        (orders, cancels)
    }
    fn only(&mut self) -> Sent {
        let (orders, cancels) = self.sent();
        assert_eq!((orders.len(), cancels.len()), (1, 0), "{orders:?}");
        orders[0]
    }
    fn news(&mut self) {
        self.now += 10;
        for news in with_port(|port| Ok(port.desk.take_news())).unwrap() {
            self.state.on_news(news, self.now);
        }
    }
    fn order(&mut self, sent: &Sent, status: i32, traded: i64) {
        let mut raw = EMTOrderInfo::zeroed();
        (raw.order_emt_id, raw.order_client_id) = (sent.id, sent.raw.order_client_id);
        (raw.ticker, raw.market) = (sent.raw.ticker, sent.raw.market);
        (raw.side, raw.price) = (sent.raw.side, sent.raw.price);
        (raw.quantity, raw.qty_traded) = (sent.raw.quantity, traded);
        raw.order_status = status;
        self.account(Kind::OnOrderEvent, raw.as_bytes());
        self.news();
    }
    fn trade(&mut self, sent: &Sent, key: Key, kind: u8, quantity: i64) {
        let mut raw = EMTTradeReport::zeroed();
        (raw.order_emt_id, raw.order_client_id) = (sent.id, sent.raw.order_client_id);
        (raw.ticker, raw.market) = (ticker(key), market_to_sdk(key.0));
        (raw.price, raw.quantity, raw.trade_type) = (sent.raw.price, quantity, kind);
        raw.report_index = self.number as u64;
        self.account(Kind::OnTradeEvent, raw.as_bytes());
        self.news();
    }
    fn fill(&mut self, sent: &Sent) {
        let (key, quantity) = (
            listing(sent.raw.market, &sent.raw.ticker).unwrap(),
            sent.raw.quantity,
        );
        self.order(sent, 4, 0);
        self.trade(sent, key, b'0', quantity);
        self.order(sent, ALL_TRADED, quantity);
    }
    /// The lanes take rejections and cancels at the real time.
    fn align_waits(&mut self) {
        let shift = self.now - get_timestamp_us();
        for lane in self.state.exec.contracts.values_mut() {
            lane.backoff.until += shift;
            if let Some(last) = &mut lane.no_fill {
                last.retry_at += shift;
            }
        }
    }
    fn lots(&self, strategy: &str, key: Key) -> i64 {
        self.state.exec.contracts[&name(key)].ledger.lots(strategy)
    }
    fn reason(&self, key: Key) -> &str {
        let lane = &self.state.exec.contracts[&name(key)];
        &lane.last_message.as_ref().unwrap().reason
    }
}

#[test]
fn buys_a_target_and_sells_only_what_t_plus_1_allows() {
    let mut counter = Counter::new(&[(BANK, 550)], None);
    counter.target("alpha", serde_json::json!({"targets": {"SSE:600000": 880}}));
    counter.step(1_000);
    // One tick beyond the ask, whole lots.
    let buy = counter.only();
    assert_eq!(buy.terms(), (1, 10.01, 300));
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    counter.records.take();
    counter.fill(&buy);
    let records = counter.records.take();
    let fill = records.iter().find(|row| row.amount_update > 0.0).unwrap();
    assert_eq!(fill.from_key, b"batch_exec:alpha");
    assert_eq!((fill.price, fill.amount_update), (10.01, 300.0));
    // The 550 shares had no owner and are taken over.
    counter.step(1_000);
    assert_eq!(counter.lots("alpha", BANK), 850);
    assert_eq!(
        counter.reason(BANK),
        "less than the minimum buy quantity is missing"
    );

    counter.target("alpha", serde_json::json!({"targets": {"SSE:600000": 0}}));
    counter.step(1_000);
    let sell = counter.only();
    assert_eq!(sell.terms(), (2, 9.98, 550));
    counter.fill(&sell);
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    assert_eq!(counter.lots("alpha", BANK), 300);
    assert_eq!(counter.reason(BANK), "nothing is sellable today");
}

#[test]
fn an_unfilled_taker_order_is_canceled_and_a_rejection_waits() {
    let mut counter = Counter::new(&[], None);
    counter.target("alpha", serde_json::json!({"targets": {"SSE:600000": 100}}));
    counter.step(1_000);
    let buy = counter.only();
    counter.order(&buy, 4, 0);
    counter.step(500_000);
    assert_eq!(counter.sent().1.len(), 0);
    counter.step(600_000);
    assert_eq!(counter.sent().1, [buy.id]);
    counter.order(&buy, CANCELED, 0);
    counter.align_waits();
    // The same quote is tried again after the retry interval.
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    counter.step(1_000_000);
    let again = counter.only();
    counter.order(&again, REJECTED, 0);
    counter.align_waits();
    counter.step(500_000);
    assert_eq!(counter.reason(BANK), "waiting after a rejection");
    counter.step(600_000);
    let last = counter.only();
    // Without an engine the order never existed.
    let refusal = error(-1, "refused");
    let reply = Reply {
        kind: Kind::InsertOrder,
        request_id: { last.raw.order_client_id }.into(),
        last: true,
        error: refusal,
        body: &[],
    };
    with_port(|port| {
        port.desk.on_order_reply(&reply);
        Ok(())
    })
    .unwrap();
    counter.news();
    assert!(counter.state.exec.contracts[&name(BANK)].orders.is_empty());
}

#[test]
fn creates_an_etf_from_bought_stocks_and_sells_it() {
    // The other stock belongs to nobody: enough of it is already here.
    let mut counter = Counter::new(&[(BANK, 100), (OTHER, 1_000)], None);
    let document = serde_json::json!({
        "targets": {"SSE:510050": UNIT, "SZSE:000001": 0},
        "convert": ["SSE:510050"],
    });
    counter.target("arb", document);
    counter.target(
        "alpha",
        serde_json::json!({"targets": {"SZSE:000001": 800}}),
    );
    counter.step(1_000);
    // A target of an ETF to convert is never traded.
    let buy = counter.only();
    assert_eq!(buy.terms(), (1, 10.01, 200));
    assert_eq!({ buy.raw.market }, 2);
    counter.fill(&buy);
    counter.step(1_000);
    let create = counter.only();
    assert_eq!(create.terms(), (7, 0.0, UNIT));
    assert_eq!(create.raw.ticker, ticker(ETF));
    // Nothing trades its securities until the last component moved.
    counter.order(&create, ALL_TRADED, UNIT);
    counter.trade(&create, ETF, b'3', UNIT);
    counter.trade(&create, BANK, b'2', 300);
    counter.trade(&create, ETF, b'1', 1);
    counter.step(1_000);
    assert_eq!(
        counter.reason(OTHER),
        "an ETF conversion is moving these shares"
    );
    counter.trade(&create, OTHER, b'2', 200);
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    let lots = |counter: &Counter, name| [BANK, OTHER, ETF].map(|key| counter.lots(name, key));
    assert_eq!(lots(&counter, "arb"), [0, 0, UNIT]);
    assert_eq!(lots(&counter, "alpha"), [0, 800, 0]);

    counter.target("arb", serde_json::json!({"targets": {"SSE:510050": 0}}));
    counter.step(1_000);
    assert_eq!(counter.only().terms(), (2, 9.98, UNIT));
}

#[test]
fn a_redemption_delivers_what_the_strategy_wants_to_hold() {
    let mut counter = Counter::new(&[(ETF, 2 * UNIT)], None);
    counter.target(
        "arb",
        serde_json::json!({"targets": {"SSE:510050": 2 * UNIT}}),
    );
    counter.step(1_000);
    assert_eq!(counter.lots("arb", ETF), 2 * UNIT);
    let document = serde_json::json!({
        "targets": {"SSE:510050": UNIT - 5, "SSE:600000": 400, "SZSE:000001": 0},
        "convert": ["SSE:510050"],
    });
    counter.target("arb", document);
    counter.step(1_000);
    let redeem = counter.only();
    assert_eq!(redeem.terms(), (8, 0.0, UNIT));
    // A rejection is tried again later, without buying what it would deliver.
    counter.order(&redeem, REJECTED, 0);
    counter.step(500_000);
    let (orders, _) = counter.sent();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].terms(), (1, 10.01, 100));
    counter.fill(&orders[0]);
    counter.step(600_000);
    let redeem = counter.only();
    assert_eq!(redeem.terms(), (8, 0.0, UNIT));
    counter.order(&redeem, ALL_TRADED, UNIT);
    counter.trade(&redeem, ETF, b'3', UNIT);
    counter.trade(&redeem, BANK, b'2', 300);
    counter.trade(&redeem, OTHER, b'2', 200);
    counter.step(1_000);
    // Redeemed stock may be sold at once; the ETF shares below a unit stay.
    assert_eq!(counter.only().terms(), (2, 9.98, 200));
    assert_eq!(counter.lots("arb", BANK), 400);
    assert_eq!(counter.lots("arb", ETF), UNIT);
    let (reason, _) = &counter.state.conversions.logged[&("arb".to_owned(), ETF)];
    assert_eq!(reason, "conversion: less than one unit is missing");
}

#[test]
fn a_conversion_of_an_earlier_run_is_not_repeated() {
    let mut old = EMTOrderInfo::zeroed();
    (old.order_emt_id, old.order_client_id) = (7, 9);
    (old.ticker, old.market, old.side) = (ticker(ETF), 2, 7);
    (old.quantity, old.order_status, old.business_type) = (UNIT, 4, 3);
    let mut counter = Counter::new(&[(BANK, 600), (OTHER, 400)], Some(old));
    // Only ordinary orders are canceled at the start.
    assert_eq!(counter.sent().1.len(), 0);
    let targets = serde_json::json!({"SSE:510050": UNIT, "SSE:600000": 600, "SZSE:000001": 400});
    let document = serde_json::json!({"targets": targets, "convert": ["SSE:510050"]});
    counter.target("arb", document);
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    let mut raw = EMTOrderInsertInfo::zeroed();
    raw.order_client_id = 9;
    let sent = Sent { id: 7, raw };
    counter.trade(&sent, BANK, b'2', 300);
    counter.trade(&sent, OTHER, b'2', 200);
    counter.trade(&sent, ETF, b'3', UNIT);
    old.order_status = ALL_TRADED;
    old.qty_traded = UNIT;
    counter.account(Kind::OnOrderEvent, old.as_bytes());
    counter.news();
    counter.step(1_000);
    assert_eq!(counter.lots("arb", ETF), UNIT);
    // No second creation; only its stock targets are filled up again.
    let (orders, _) = counter.sent();
    let terms: Vec<_> = orders.iter().map(Sent::terms).collect();
    assert_eq!(terms, [(1, 10.01, 300), (1, 10.01, 200)]);
}

#[test]
fn paced_targets_rest_at_the_own_side_and_end_with_a_taker() {
    let mut counter = Counter::new(&[], None);
    let document = serde_json::json!({
        "algorithm": "paced_twap", "twap_minutes": 1, "targets": {"SSE:600000": 600},
    });
    counter.target("slow", document);
    let mut makers = 0;
    let end = counter.now + 61 * SECOND;
    let taker = loop {
        counter.step(100_000);
        let (orders, cancels) = counter.sent();
        for id in cancels {
            panic!("filled order {id} canceled");
        }
        let Some(order) = orders.first() else {
            assert!(counter.now < end + SECOND, "{}", counter.reason(BANK));
            continue;
        };
        if order.raw.price > 9.99 {
            break *order;
        }
        assert_eq!(order.terms(), (1, 9.99, 100));
        // The last one is left unfilled.
        makers += 1;
        if makers < 5 {
            counter.fill(order);
        } else {
            counter.order(order, 4, 0);
            counter.step(10 * SECOND);
            assert_eq!(counter.sent().1, [order.id]);
            counter.order(order, CANCELED, 0);
        }
        if makers == 5 {
            counter.step(20 * SECOND);
            break counter.only();
        }
    };
    assert_eq!(taker.terms(), (1, 10.01, 200));
}

#[test]
fn orders_of_an_earlier_run_are_canceled_first() {
    let mut old = EMTOrderInfo::zeroed();
    (old.order_emt_id, old.order_client_id) = (7, 9);
    (old.ticker, old.market, old.side) = (ticker(BANK), 2, 1);
    (old.quantity, old.price, old.order_status) = (100, 9.9, 4);
    let mut counter = Counter::new(&[], Some(old));
    assert_eq!(counter.sent().1, [7]);
    counter.target("alpha", serde_json::json!({"targets": {"SSE:600000": 100}}));
    counter.step(1_000);
    assert!(counter.sent().0.is_empty());
    assert_eq!(
        counter.reason(BANK),
        "an order of another client is working"
    );
    old.order_status = CANCELED;
    counter.account(Kind::OnOrderEvent, old.as_bytes());
    counter.news();
    counter.step(1_000);
    assert_eq!({ counter.only().raw.quantity }, 100);
}

#[test]
fn documents_are_accepted_as_a_whole() {
    let _counter = Counter::new(&[], None);
    let parse = |document: serde_json::Value| {
        with_port(|port| targets::parse(&document.to_string(), &port.desk))
    };
    let document = parse(serde_json::json!({
        "targets": {"SSE:510050": {"qty": 10_000, "signal": 0}},
        "convert": ["SSE:510050"], "algorithm": "paced_twap", "updated_at_us": 5,
        "single_order_usdt": 100.0,
    }));
    let document = document.unwrap();
    assert_eq!((document.revision, document.minutes), (Some(5), Some(5)));
    assert_eq!(document.convert, [ETF]);
    for bad in [
        serde_json::json!({"targets": {"SSE:600000": -100}}),
        serde_json::json!({"targets": {"SSE:600000": 1.5}}),
        serde_json::json!({"targets": {"SSE:600001": 100}}),
        serde_json::json!({"targets": {"SSE:600000": 100}, "algorithm": "grid"}),
        serde_json::json!({"targets": {"SSE:600000": 100}, "convert": ["SSE:510050"]}),
        serde_json::json!({"targets": {"SSE:600000": 100}, "convert": ["SSE:600000"]}),
    ] {
        assert!(parse(bad.clone()).is_err(), "{bad}");
    }
}

#[test]
fn the_clock_stands_still_outside_continuous_trading() {
    use plan::{trading, trading_clock};
    let minute = 60 * SECOND;
    let morning = OPEN - 30 * minute;
    assert!(!trading(morning - 1) && trading(morning));
    let lunch = morning + 120 * minute;
    assert!(trading(lunch - 1) && !trading(lunch));
    assert_eq!(trading_clock(lunch), trading_clock(lunch + 90 * minute));
    let close = lunch + 207 * minute;
    assert!(trading(close - 1) && !trading(close));
    let day = trading_clock(close) - trading_clock(morning);
    assert_eq!(day, 237 * minute);
    assert_eq!(
        trading_clock(morning + 86_400 * SECOND),
        trading_clock(close)
    );
}

#[test]
fn quantities_follow_lots_cash_and_board_limits() {
    let rules = Rules {
        lot: 100,
        tick_e4: 100,
        upper_e4: 0,
        lower_e4: 0,
        buy_to_sell: false,
        buy_to_transfer: true,
        in_to_sell: true,
        in_to_transfer: false,
    };
    let mut limits = config().account.limits;
    limits.max_order_value_e4 = 100_000 * 10_000;
    limits.fee_e4 = 10;
    let mut room = plan::Room {
        key: BANK,
        rules: &rules,
        limits: &limits,
        price_e4: 100_000,
        cash_e4: 5_005 * 10_000,
        sellable: 1_050,
    };
    // 5005 yuan with 0.1 % held back is exactly 500 shares.
    assert_eq!(room.buy(5_000).unwrap(), 500);
    room.cash_e4 -= 1;
    assert_eq!(room.buy(5_000).unwrap(), 400);
    assert!(room.buy(99).is_err());
    assert_eq!(room.maximum(), 10_000);
    assert_eq!(room.sell(1_050).unwrap(), 1_050);
    assert_eq!(room.sell(1_049).unwrap(), 1_000);
    assert_eq!(room.sell(650).unwrap(), 650);
    assert!(room.sell(40).is_err());
    room.key = (EmtMarket::Sse, *b"688001");
    assert!(room.buy(100).is_err());
    assert_eq!(room.buy(250).unwrap(), 200);
}
