//! Drives the trading bridge with a fake SDK library built from the official
//! headers. The vendor library is never loaded.
#![cfg(feature = "emt-sdk")]

mod common;

use cn_equity::emt::account::{Account, Limits, Rules};
use cn_equity::emt::etf::Basket;
use cn_equity::emt::msg::*;
use cn_equity::emt::normalize::Market;
use cn_equity::emt::sdk::*;
use cn_equity::emt::trade::{listing, FillKind, Order, OrderSide};
use cn_equity::emt::trade_native::{TradeApi, TradeConfig};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Instant;

fn config(allow_orders: bool) -> TradeConfig {
    static LIBRARY: OnceLock<PathBuf> = OnceLock::new();
    TradeConfig {
        sdk_library: LIBRARY
            .get_or_init(|| common::build_fake("fake_emt_trader"))
            .clone(),
        log_dir: "/tmp".into(),
        gateway: "127.0.0.1:1".parse().unwrap(),
        local_ip: "127.0.0.2".parse().unwrap(),
        client: 1,
        udp: false,
        event_capacity: 64,
        allow_orders,
    }
}
fn login(allow_orders: bool) -> TradeApi {
    let config = config(allow_orders);
    let mut api = TradeApi::new(&config).unwrap();
    api.login(&config, c"user", c"").unwrap();
    api
}
fn call(api: &TradeApi, kind: Kind, body: &[u8]) -> Option<[u8; REPLY_LEN]> {
    let request = Request {
        kind,
        create_time_us: 0,
        request_id: 7,
        body,
    };
    // As it arrives from shared memory.
    let raw = request.to_payload().unwrap();
    api.call(&Request::parse(&raw).unwrap()).unwrap()
}
/// The id returned by the call, or its error.
fn submit(api: &TradeApi, kind: Kind, body: &[u8]) -> Result<u64, (i32, String)> {
    let raw = call(api, kind, body).unwrap();
    let reply = Reply::parse(&raw).unwrap();
    assert_eq!((reply.kind, reply.request_id, reply.last), (kind, 7, true));
    match reply.error.error_id {
        0 => Ok(u64::from_le_bytes(reply.body.try_into().unwrap())),
        code => Err((code, text(&reply.error.error_msg))),
    }
}
fn insert(api: &TradeApi, order: &Order) -> Result<u64, (i32, String)> {
    submit(api, Kind::InsertOrder, order.to_sdk().unwrap().as_bytes())
}
fn event<T: SdkStruct>(api: &TradeApi, kind: Kind) -> (EMTRI, Option<T>) {
    let raw = api.events.try_recv().unwrap();
    let reply = Reply::parse(&raw).unwrap();
    assert_eq!(reply.kind, kind);
    (reply.error, reply.row())
}
fn rows<T: SdkStruct>(api: &TradeApi, kind: Kind, body: &[u8]) -> Vec<T> {
    assert!(call(api, kind, body).is_none());
    let mut rows = Vec::new();
    loop {
        let raw = api.events.try_recv().unwrap();
        let reply = Reply::parse(&raw).unwrap();
        assert_eq!((reply.kind, reply.request_id), (kind, 7));
        assert_eq!({ reply.error.error_id }, 0);
        rows.extend(reply.row::<T>());
        if reply.last {
            return rows;
        }
    }
}
/// All rows of a paged query, `req_count` at a time.
fn pages<T: SdkStruct>(api: &TradeApi, kind: Kind, req_count: i64) -> Vec<T> {
    let mut request = EMTQueryByPageReq::zeroed();
    request.req_count = req_count;
    let mut rows = Vec::new();
    loop {
        assert!(call(api, kind, request.as_bytes()).is_none());
        loop {
            let raw = api.events.try_recv().unwrap();
            let reply = Reply::parse(&raw).unwrap();
            assert_eq!(reply.kind, kind);
            let (row, page) = reply.paged::<T>().unwrap();
            rows.extend(row);
            if !reply.last {
                continue;
            }
            if page.sequence != page.req_count {
                return rows;
            }
            request.reference = page.query_reference;
            break;
        }
    }
}
fn etf_request(ticker: &[u8; 6]) -> EMTQueryETFBaseReq {
    let mut request = EMTQueryETFBaseReq::zeroed();
    request.market = 2;
    request.ticker[..6].copy_from_slice(ticker);
    request
}
fn creation(quantity: i64) -> Order {
    Order {
        client_ref: 77,
        market: Market::Sse,
        symbol: *b"510050",
        side: OrderSide::Create,
        price_e4: 0,
        quantity,
    }
}

/// The whole flow as a strategy runs it.
#[test]
fn stocks_become_etf_shares() {
    let api = login(true);
    let request = etf_request(b"510050");
    let etf = rows::<EMTQueryETFBaseRsp>(&api, Kind::QueryETF, request.as_bytes())[0];
    let components: Vec<EMTQueryETFComponentRsp> =
        rows(&api, Kind::QueryETFTickerBasket, request.as_bytes());
    let basket = Basket::new(
        (&etf).try_into().unwrap(),
        components.iter().map(|c| c.try_into().unwrap()).collect(),
    )
    .unwrap();
    let plan = || {
        let positions: Vec<EMTQueryStkPositionRsp> = pages(&api, Kind::QueryPositionByPage, 1);
        let available = |market, symbol: &[u8; 6]| {
            positions
                .iter()
                .find(|p| listing(p.market, &p.ticker).unwrap() == (market, *symbol))
                .map_or(0, |p| p.total_qty)
        };
        basket.creation_plan(1, available).unwrap()
    };
    let short = plan();
    assert_eq!(short.required_cash_e4, 12_345_000);
    assert_eq!(short.estimate_cash_e4, -3_210_900);
    let missing: Vec<_> = short
        .shortfalls()
        .map(|n| (n.symbol, n.shortfall()))
        .collect();
    assert_eq!(missing, [(*b"000001", 200)]);
    assert!(short.order(77).is_err());

    let buy = Order {
        client_ref: 76,
        market: Market::Szse,
        symbol: *b"000001",
        side: OrderSide::Buy,
        price_e4: 100_100,
        quantity: 200,
    };
    assert_eq!(insert(&api, &buy), Ok(41));
    assert_eq!(insert(&api, &plan().order(77).unwrap()), Ok(42));
    let update = event::<EMTOrderInfo>(&api, Kind::OnOrderEvent).1.unwrap();
    assert_eq!(
        ({ update.order_client_id }, { update.order_emt_id }),
        (77, 42)
    );
    let changes: Vec<_> = (0..4)
        .map(|_| {
            let fill = event::<EMTTradeReport>(&api, Kind::OnTradeEvent).1.unwrap();
            let side = OrderSide::from_sdk(update.side).unwrap();
            let kind = FillKind::from_sdk(fill.trade_type).unwrap();
            let delta = kind.position_delta(side, fill.quantity).unwrap();
            (text(&fill.ticker), delta)
        })
        .collect();
    let expected = [
        ("510050", 900_000),
        ("600000", -300),
        ("000001", -200),
        ("510050", 0),
    ];
    assert_eq!(
        changes,
        expected.map(|(ticker, delta)| (ticker.to_string(), delta))
    );
}
#[test]
fn listed_orders_and_trades_equal_the_callbacks() {
    let api = login(true);
    assert!(pages::<EMTOrderInfo>(&api, Kind::QueryOrdersByPage, 2).is_empty());
    insert(&api, &creation(900_000)).unwrap();
    let pushed = event::<EMTOrderInfo>(&api, Kind::OnOrderEvent).1.unwrap();
    let fills: Vec<_> = (0..4)
        .map(|_| event::<EMTTradeReport>(&api, Kind::OnTradeEvent).1.unwrap())
        .collect();
    let orders: Vec<EMTOrderInfo> = pages(&api, Kind::QueryOrdersByPage, 2);
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].as_bytes(), pushed.as_bytes());
    let trades: Vec<EMTTradeReport> = pages(&api, Kind::QueryTradesByPage, 2);
    let bytes = |rows: &[EMTTradeReport]| {
        rows.iter()
            .map(|t| t.as_bytes().to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(bytes(&trades), bytes(&fills));
}
/// Every order type that the flow above does not send, kept by an `Account`.
#[test]
fn sales_etf_trades_redemption_and_cancel() {
    let api = login(true);
    let stock = (Market::Sse, *b"600000");
    let etf = (Market::Sse, *b"510050");
    let mut account = Account::new(Limits {
        max_order_value_e4: i64::MAX,
        max_open_orders: 10,
        max_orders_per_second: 100,
        fee_e4: 0,
    });
    let mut info = EMTQuerySecurityInfoReq::zeroed();
    info.market = 2;
    info.ticker[..6].copy_from_slice(b"600000");
    let info = rows::<EMTQuerySecurityInfoRsp>(&api, Kind::QuerySecurityInfo, info.as_bytes());
    let rules = Rules::try_from(&info[0]).unwrap();
    assert_eq!(
        (rules.lot, rules.tick_e4, rules.upper_e4),
        (100, 100, 110_000)
    );
    account.set_rules(stock, rules);
    let etf_rules = Rules {
        tick_e4: 10,
        upper_e4: 0,
        lower_e4: 0,
        ..rules
    };
    account.set_rules(etf, etf_rules);

    let feed = |account: &mut Account| {
        while let Ok(raw) = api.events.try_recv() {
            account.on_reply(&Reply::parse(&raw).unwrap()).unwrap();
        }
    };
    let mut page = EMTQueryByPageReq::zeroed();
    page.req_count = 200;
    call(&api, Kind::QueryPositionByPage, page.as_bytes());
    call(&api, Kind::QueryFund, &[]);
    feed(&mut account);
    // The fake reports 500 shares, all from yesterday, and 1000.25 yuan.
    let shares = |account: &Account, key| {
        let free = account.available(key).unwrap();
        (free.total, free.sellable)
    };
    assert_eq!(shares(&account, stock), (500, 500));

    let send =
        |account: &mut Account, client_ref, key: (Market, [u8; 6]), side, price_e4, quantity| {
            let order = Order {
                client_ref,
                market: key.0,
                symbol: key.1,
                side,
                price_e4,
                quantity,
            };
            let raw = account.reserve(&order, None, Instant::now()).unwrap();
            submit(&api, Kind::InsertOrder, raw.as_bytes()).unwrap()
        };
    let id = send(&mut account, 1, stock, OrderSide::Sell, 100_200, 200);
    feed(&mut account);
    assert_eq!(shares(&account, stock), (500, 300));
    assert_eq!(submit(&api, Kind::CancelOrder, &id.to_le_bytes()), Ok(51));
    feed(&mut account);
    assert_eq!(shares(&account, stock), (500, 500));

    send(&mut account, 2, etf, OrderSide::Buy, 25_010, 100);
    feed(&mut account);
    // Bought today: neither sellable nor different after a restart.
    assert_eq!(shares(&account, etf), (100, 0));
    let same_day = Rules {
        buy_to_sell: true,
        ..etf_rules
    };
    account.set_rules(etf, same_day);
    send(&mut account, 3, etf, OrderSide::Sell, 25_010, 100);
    feed(&mut account);
    assert_eq!(shares(&account, etf), (0, 0));

    let redeem = Order {
        client_ref: 4,
        market: etf.0,
        symbol: etf.1,
        side: OrderSide::Redeem,
        price_e4: 0,
        quantity: 900_000,
    };
    assert!(account.reserve(&redeem, None, Instant::now()).is_err());
    assert_eq!(insert(&api, &redeem), Ok(70));
    feed(&mut account);
    assert_eq!(shares(&account, stock), (800, 800));
}
#[test]
fn submit_failures_keep_unknown_apart_from_rejected() {
    let api = login(true);
    let rejected = (6028, "bad creation quantity".to_string());
    assert_eq!(insert(&api, &creation(100)), Err(rejected));
    let code = |result: Result<u64, (i32, String)>| result.unwrap_err().0;
    assert_eq!(code(insert(&api, &creation(1_800_000))), OUTCOME_UNKNOWN);
    assert_eq!(code(insert(&login(false), &creation(900_000))), NOT_SENT);
    assert_eq!(code(submit(&api, Kind::InsertOrder, &[0; 67])), NOT_SENT);
    assert_eq!(code(submit(&api, Kind::OnOrderEvent, &[])), NOT_SENT);
    let offline = TradeApi::new(&config(true)).unwrap();
    assert_eq!(code(insert(&offline, &creation(900_000))), NOT_SENT);
}
#[test]
fn queries_and_cancel_errors_are_passed_on() {
    let api = login(true);
    let position = pages::<EMTQueryStkPositionRsp>(&api, Kind::QueryPositionByPage, 200);
    assert_eq!(position.len(), 1);
    assert_eq!(
        ({ position[0].total_qty }, { position[0].sellable_qty }),
        (500, 300)
    );
    let fund = rows::<EMTQueryFundRsp>(&api, Kind::QueryFund, &[]);
    assert_eq!({ fund[0].buying_power }, 1000.25);
    let mut request = EMTQueryMaxTradableQtyReq::zeroed();
    (request.side, request.business_type) = (7, 3);
    let limit =
        rows::<EMTQueryMaxTradableQtyRsp>(&api, Kind::QueryMaxTradableQty, request.as_bytes());
    assert_eq!({ limit[0].quantity }, 1_800_000);

    let unknown = etf_request(b"999999");
    assert!(call(&api, Kind::QueryETF, unknown.as_bytes()).is_none());
    let (error, _) = event::<EMTQueryETFBaseRsp>(&api, Kind::QueryETF);
    assert_eq!({ error.error_id }, 11058);

    assert_eq!(
        submit(&api, Kind::CancelOrder, &42u64.to_le_bytes()),
        Ok(43)
    );
    let (error, cancel) = event::<EMTOrderCancelInfo>(&api, Kind::OnCancelOrderError);
    assert_eq!({ error.error_id }, 6084);
    assert_eq!({ cancel.unwrap().order_emt_id }, 42);
}
#[test]
fn login_refusal_and_lost_events_are_visible() {
    let mut config = config(true);
    let mut api = TradeApi::new(&config).unwrap();
    let error = api.login(&config, c"other", c"").unwrap_err().to_string();
    assert!(error.contains("4102") && error.contains("not whitelisted"));

    config.event_capacity = 1;
    let mut api = TradeApi::new(&config).unwrap();
    api.login(&config, c"user", c"").unwrap();
    assert!(!api.lost_events());
    let request = etf_request(b"510050");
    call(&api, Kind::QueryETFTickerBasket, request.as_bytes());
    assert!(api.lost_events());
    let refused = submit(&api, Kind::CancelOrder, &1u64.to_le_bytes());
    assert_eq!(refused.unwrap_err().0, NOT_SENT);
}
