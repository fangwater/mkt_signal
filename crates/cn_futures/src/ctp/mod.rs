//! Official CTP 6.7.11 Trader API mapping; no CTP-compatible replacement libraries.
pub mod algo;
pub mod exec;
pub mod exec_params;
pub mod ingress;
pub mod market_data;
#[cfg(feature = "ctp-sdk")]
pub mod sdk;
pub mod session;
pub(crate) mod spread;
pub mod strategy;

use crate::model::*;
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

pub const CONNECTED: i32 = 1;
pub const DISCONNECTED: i32 = 2;
pub const AUTHENTICATED: i32 = 3;
pub const LOGGED_IN: i32 = 4;
pub const SETTLED: i32 = 5;
pub const INSTRUMENT: i32 = 6;
pub const ACCOUNT: i32 = 7;
pub const POSITION: i32 = 8;
pub const ORDER: i32 = 9;
pub const TRADE: i32 = 10;
pub const INSERT_RESPONSE: i32 = 11;
pub const CANCEL_RESPONSE: i32 = 12;
pub const QUERY_ORDER: i32 = 13;
pub const QUERY_TRADE: i32 = 14;
pub const INSTRUMENT_STATUS: i32 = 15;
pub const ERROR: i32 = 16;
pub const COMMISSION: i32 = 17;
pub const MARGIN: i32 = 18;
pub const EXCHANGE_MARGIN: i32 = 19;
pub const SETTLEMENT_STATUS: i32 = 20;
pub const COMB_LEG: i32 = 21;
/// THOST_FTDC_TRDT_CombinationDerived. Only these early trade callbacks
/// can bind an unseen parent OrderSysID from a local OrderRef.
pub const COMBINATION_DERIVED: u8 = b'4';

/// Correlate business responses across reconnects. OrderRef alone is not a session identity.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Correlation {
    kind: i32,
    front: i32,
    session: i32,
    reference: u64,
}
impl Correlation {
    fn key(self) -> OrderKey {
        OrderKey {
            session: session_key(self.front, self.session),
            order_ref: Reference::decimal(self.reference)
                .expect("CTP request references stay below the scope limit"),
        }
    }
}
const REQUEST_PAGE: usize = 1024;
#[derive(Default, Clone)]
struct RequestPages {
    pages: Vec<Option<Box<[Option<Correlation>]>>>,
}
impl RequestPages {
    fn allocate_page() -> Result<Box<[Option<Correlation>]>> {
        let mut values = Vec::new();
        values.try_reserve_exact(REQUEST_PAGE)?;
        values.resize(REQUEST_PAGE, None);
        Ok(values.into_boxed_slice())
    }
    fn reserve(&mut self, entries: usize) -> Result<()> {
        let count = entries.saturating_add(1).div_ceil(REQUEST_PAGE);
        self.pages
            .try_reserve(count.saturating_sub(self.pages.len()))?;
        self.pages.resize_with(self.pages.len().max(count), || None);
        for page in self.pages.iter_mut().take(count) {
            if page.is_none() {
                *page = Some(Self::allocate_page()?);
            }
        }
        Ok(())
    }
    fn get(&self, id: i32) -> Option<&Correlation> {
        let id = usize::try_from(id).ok()?;
        self.pages
            .get(id / REQUEST_PAGE)?
            .as_ref()?
            .get(id % REQUEST_PAGE)?
            .as_ref()
    }
    fn insert(&mut self, id: i32, value: Correlation) -> Result<()> {
        ensure!(id > 0, "CTP business request ID must be positive");
        let id = id as usize;
        let page = id / REQUEST_PAGE;
        if page >= self.pages.len() {
            self.pages.try_reserve(page + 1 - self.pages.len())?;
            self.pages.resize_with(page + 1, || None);
        }
        if self.pages[page].is_none() {
            self.pages[page] = Some(Self::allocate_page()?);
        }
        let slot = &mut self.pages[page].as_mut().expect("page allocated above")[id % REQUEST_PAGE];
        ensure!(slot.is_none(), "duplicate native request ID");
        *slot = Some(value);
        Ok(())
    }
}
#[derive(Default, Clone)]
pub struct ResponseCorrelation {
    requests: RequestPages,
    // None records the documented ambiguity of OrderRef across native sessions.
    by_reference: HashMap<(i32, u64), Option<Correlation>>,
}
impl ResponseCorrelation {
    pub fn reserve(&mut self, entries: usize) -> Result<()> {
        self.requests.reserve(entries)?;
        self.by_reference.try_reserve(entries)?;
        Ok(())
    }
    pub fn register(&mut self, id: i32, kind: i32, key: OrderKey) -> Result<()> {
        let (front, session) = parse_session(&key.session)?;
        self.register_numeric(id, kind, front, session, key.order_ref.parse()?)
    }
    pub fn register_numeric(
        &mut self,
        id: i32,
        kind: i32,
        front: i32,
        session: i32,
        reference: u64,
    ) -> Result<()> {
        let correlation = Correlation {
            kind,
            front,
            session,
            reference,
        };
        self.requests.insert(id, correlation)?;
        self.by_reference
            .entry((kind, reference))
            .and_modify(|old| {
                if *old != Some(correlation) {
                    *old = None;
                }
            })
            .or_insert(Some(correlation));
        Ok(())
    }
    pub fn resolve(&self, e: &HotEvent) -> Result<OrderKey> {
        if e.request > 0 {
            let c = self
                .requests
                .get(e.request)
                .context("unknown CTP business response request ID")?;
            ensure!(c.kind == e.kind, "CTP business response kind mismatch");
            return Ok(c.key());
        }
        let reference = text_ref(&e.order_ref)?.parse::<u64>()?;
        let c = self
            .by_reference
            .get(&(e.kind, reference))
            .context("unmatched asynchronous CTP rejection")?
            .context("OrderRef is ambiguous across sessions")?;
        Ok(c.key())
    }
}

#[repr(C)]
#[derive(Clone, Copy, bytemuck::Pod, bytemuck::Zeroable)]
pub struct HotEvent {
    pub kind: i32,
    pub request: i32,
    pub error: i32,
    pub last: i32,
    pub present: i32,
    pub front: i32,
    pub session: i32,
    pub volume: i32,
    pub traded: i32,
    pub remaining: i32,
    pub status: i32,
    pub submit_status: i32,
    pub direction: i32,
    pub offset: i32,
    pub hedge: i32,
    pub time_condition: u8,
    pub is_swap_order: u8,
    pub reserved: [u8; 2],
    pub volume_condition: u8,
    pub second_offset: u8,
    pub second_hedge: u8,
    pub trade_type: u8,
    /// InvestorPosition only. Occupies the four bytes before aligned price.
    pub comb_position: i32,
    pub price: f64,
    pub symbol: [u8; 81],
    pub exchange: [u8; 9],
    pub order_ref: [u8; 13],
    pub system_id: [u8; 21],
    pub trade_id: [u8; 21],
    pub trading_day: [u8; 9],
    pub investor: [u8; 13],
    pub message: [u8; 81],
}
impl Default for HotEvent {
    fn default() -> Self {
        unsafe { std::mem::zeroed() }
    }
}
#[repr(C)]
#[derive(Clone, Copy, bytemuck::Pod, bytemuck::Zeroable)]
pub struct RawEvent {
    pub hot: HotEvent,
    pub today: i32,
    pub yesterday: i32,
    pub position_direction: i32,
    pub position_date: i32,
    pub active: i32,
    pub product_class: i32,
    pub minimum: i32,
    pub maximum: i32,
    pub contract_multiple: i32,
    pub expiry: i32,
    pub market_minimum: i32,
    pub market_maximum: i32,
    pub relative: i32,
    pub investor_range: i32,
    pub price_tick: f64,
    pub available: f64,
    pub commission_rates: [f64; 6],
    pub margin_rates: [f64; 4],
    pub account_values: [f64; 44],
    /// Position rows only: CTP OpenCost, PositionCost and PositionProfit.
    pub position_values: [f64; 3],
    pub product: [u8; 81],
    pub max_order_ref: [u8; 13],
    /// Explicit C tail padding; never read.
    pub reserved: [u8; 2],
}
impl std::ops::Deref for RawEvent {
    type Target = HotEvent;
    fn deref(&self) -> &HotEvent {
        &self.hot
    }
}
impl std::ops::DerefMut for RawEvent {
    fn deref_mut(&mut self) -> &mut HotEvent {
        &mut self.hot
    }
}

impl Default for RawEvent {
    fn default() -> Self {
        // All fields are plain numeric/byte values.
        unsafe { std::mem::zeroed() }
    }
}
// Current Linux x86-64 bridge ABI; compile-time checks do not load or run an SDK.
const _: () = {
    assert!(std::mem::size_of::<HotEvent>() == 328);
    assert!(std::mem::size_of::<RawEvent>() == 952);
};

pub fn text_ref(bytes: &[u8]) -> Result<&str> {
    let n = bytes
        .iter()
        .position(|b| *b == 0)
        .context("unterminated CTP text field")?;
    ensure!(bytes[..n].is_ascii(), "non-ASCII CTP identifier");
    Ok(std::str::from_utf8(&bytes[..n])?)
}
/// A fixed native identity copied out of an SDK field without allocating.
pub fn text<const N: usize>(bytes: &[u8]) -> Result<Text<N>> {
    Text::new(text_ref(bytes)?)
}
/// Operator-facing name of a CTP callback kind.
pub fn kind_name(kind: i32) -> &'static str {
    match kind {
        CONNECTED => "connected",
        DISCONNECTED => "disconnected",
        AUTHENTICATED => "authenticate",
        LOGGED_IN => "login",
        SETTLED => "settlement_confirm",
        INSTRUMENT => "instrument",
        COMB_LEG => "comb_leg",
        ACCOUNT => "account",
        POSITION => "position",
        ORDER => "order",
        TRADE => "trade",
        INSERT_RESPONSE => "insert_response",
        CANCEL_RESPONSE => "cancel_response",
        QUERY_ORDER => "query_order",
        QUERY_TRADE => "query_trade",
        INSTRUMENT_STATUS => "instrument_status",
        ERROR => "error",
        COMMISSION => "commission",
        MARGIN => "margin",
        EXCHANGE_MARGIN => "exchange_margin",
        SETTLEMENT_STATUS => "settlement_status",
        _ => "unknown",
    }
}
pub fn error_text(bytes: &[u8]) -> String {
    let n = bytes.iter().position(|b| *b == 0).unwrap_or(bytes.len());
    encoding_rs::GBK.decode(&bytes[..n]).0.into_owned()
}
fn side(raw: i32) -> Result<Side> {
    match raw {
        48 => Ok(Side::Buy),
        49 => Ok(Side::Sell),
        _ => bail!("unsupported CTP direction code {raw}"),
    }
}
fn offset(raw: i32, venue: Venue) -> Result<Offset> {
    match raw {
        48 => Ok(Offset::Open),
        49 | 50 | 53 | 54 => Ok(Offset::Close),
        51 => Ok(if venue.separate_close_dates() {
            Offset::CloseToday
        } else {
            Offset::Close
        }),
        52 => Ok(if venue.separate_close_dates() {
            Offset::CloseYesterday
        } else {
            Offset::Close
        }),
        _ => bail!("unsupported CTP offset code {raw}; retain raw evidence and reconcile"),
    }
}
impl HotEvent {
    pub fn key(&self) -> Result<OrderKey> {
        Ok(OrderKey {
            session: session_key(self.front, self.session),
            order_ref: text(&self.order_ref)?,
        })
    }
    pub fn to_order(&self) -> Result<OrderUpdate> {
        ensure!(
            self.present != 0 && self.hedge == i32::from(b'1'),
            "unsupported/missing order or hedge flag"
        );
        let status = if self.submit_status == i32::from(b'4') {
            OrderStatus::Rejected
        } else {
            match self.status {
                48 => OrderStatus::Filled,
                49 | 51 => OrderStatus::Working,
                50 | 52 | 53 => OrderStatus::Cancelled,
                97 => OrderStatus::Pending,
                other => bail!("unsupported CTP order status {other}"),
            }
        };
        Ok(OrderUpdate {
            key: self.key()?,
            symbol: text(&self.symbol)?,
            venue: Venue::parse(text_ref(&self.exchange)?)?,
            system_id: text(&self.system_id)?,
            side: side(self.direction)?,
            offset: offset(self.offset, Venue::parse(text_ref(&self.exchange)?)?)?,
            lots: self.volume,
            traded: self.traded,
            price_type: PriceType::Limit,
            time_in_force: match (self.time_condition, self.volume_condition) {
                (51, 49) => TimeInForce::Day,
                (49, 49) => TimeInForce::Fak,
                (49, 51) => TimeInForce::Fok,
                _ => bail!("unsupported CTP time/volume condition; raw evidence retained"),
            },
            limit_price: self.price,
            status,
            cancel_rejected: self.submit_status == i32::from(b'5'),
            trading_day: text(&self.trading_day)?,
        })
    }
    pub fn to_fill(&self) -> Result<Fill> {
        ensure!(
            self.present != 0 && self.hedge == i32::from(b'1'),
            "unsupported/missing fill or hedge flag"
        );
        Ok(Fill {
            identity: TradeIdentity {
                venue: Venue::parse(text_ref(&self.exchange)?)?,
                symbol: text(&self.symbol)?,
                trading_day: text(&self.trading_day)?,
                trade_id: text(&self.trade_id)?,
                side: side(self.direction)?,
            },
            order_ref: text(&self.order_ref)?,
            order_key: None,
            system_id: text(&self.system_id)?,
            offset: offset(self.offset, Venue::parse(text_ref(&self.exchange)?)?)?,
            lots: self.volume,
            price: self.price,
        })
    }
}
impl RawEvent {
    /// The CTP error message may contain GBK. Credentials are removed by the runtime writer.
    pub fn audit(&self, received_us: u64) -> Value {
        let lossy = |b: &[u8]| {
            String::from_utf8_lossy(&b[..b.iter().position(|v| *v == 0).unwrap_or(b.len())])
                .into_owned()
        };
        json!({"received_us":received_us,"kind":self.kind,"request_id":self.request,"error_code":self.error,"last":self.last,"present":self.present,
            "front_id":self.front,"session_id":self.session,"symbol":lossy(&self.symbol),"exchange":lossy(&self.exchange),"order_ref":lossy(&self.order_ref),
            "system_id":lossy(&self.system_id),"trade_id":lossy(&self.trade_id),"trading_day":lossy(&self.trading_day),"volume":self.volume,"traded":self.traded,
            "remaining":self.remaining,"today":self.today,"yesterday":self.yesterday,"direction":self.direction,"offset":self.offset,"hedge":self.hedge,
            "position_direction":self.position_direction,"position_date":self.position_date,"status":self.status,"submit_status":self.submit_status,
            "price":self.price,"price_tick":self.price_tick,"metadata":{"contract_multiple":self.contract_multiple,"expiry_date":self.expiry,"commission_rates":self.commission_rates,"margin_rates":self.margin_rates,"margin_is_relative":self.relative,"account_values":self.account_values.as_slice(),"position_values":self.position_values.as_slice()},"available":self.available,"active":self.active,"product_class":self.product_class,
            "minimum":self.minimum,"maximum":self.maximum,"time_condition":self.time_condition,"volume_condition":self.volume_condition,"is_swap_order":self.is_swap_order,"second_offset":self.second_offset,"second_hedge":self.second_hedge,"trade_type":self.trade_type,"message":error_text(&self.message)})
    }
}

impl HotEvent {
    pub fn audit(&self, received_us: u64) -> Value {
        let lossy = |b: &[u8]| {
            String::from_utf8_lossy(&b[..b.iter().position(|v| *v == 0).unwrap_or(b.len())])
                .into_owned()
        };
        json!({"received_us":received_us,"kind":self.kind,"request_id":self.request,"error_code":self.error,"last":self.last,"present":self.present,
        "front_id":self.front,"session_id":self.session,"symbol":lossy(&self.symbol),"exchange":lossy(&self.exchange),"order_ref":lossy(&self.order_ref),
        "system_id":lossy(&self.system_id),"trade_id":lossy(&self.trade_id),"trading_day":lossy(&self.trading_day),"volume":self.volume,"traded":self.traded,
        "remaining":self.remaining,"direction":self.direction,"offset":self.offset,"hedge":self.hedge,"status":self.status,"submit_status":self.submit_status,
        "price":self.price,"time_condition":self.time_condition,"volume_condition":self.volume_condition,"is_swap_order":self.is_swap_order,"second_offset":self.second_offset,"second_hedge":self.second_hedge,"trade_type":self.trade_type,"message":error_text(&self.message)})
    }
}

pub fn scope() -> ExecutionScope {
    ExecutionScope {
        venues: Venue::ALL.into_iter().collect(),
        reference_limit: 999_999_999_999,
        require_market_status: true,
        require_bootstrap_instruments: false,
        cancel_requires_system_id: false,
        allow_implicit_fill_reference: true,
        allow_options: false,
        query_unconfirmed_orders: true,
    }
}
pub fn session_key(front: i32, session: i32) -> Session {
    Session::format(format_args!("ctp:{front}:{session}"))
        .expect("two i32 values fit the CTP session capacity")
}
pub fn parse_session(value: &str) -> Result<(i32, i32)> {
    let mut parts = value.split(':');
    ensure!(parts.next() == Some("ctp"), "invalid CTP session");
    let front = parts.next().context("missing CTP front")?.parse()?;
    let session = parts.next().context("missing CTP session")?.parse()?;
    ensure!(parts.next().is_none(), "invalid CTP session");
    Ok((front, session))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compact_fill_retains_nonnumeric_exchange_identifiers_and_forced_close_offset() {
        let mut event = HotEvent {
            kind: TRADE,
            present: 1,
            direction: i32::from(b'1'),
            offset: i32::from(b'2'),
            hedge: i32::from(b'1'),
            volume: 2,
            price: 3500.0,
            ..HotEvent::default()
        };
        event.exchange[..4].copy_from_slice(b"SHFE");
        event.symbol[..6].copy_from_slice(b"rb2701");
        event.trading_day[..8].copy_from_slice(b"20261111");
        event.order_ref[..8].copy_from_slice(b"EXCHANGE");
        event.system_id[..6].copy_from_slice(b"SYS-A1");
        event.trade_id[..7].copy_from_slice(b"FILL-A1");
        let DecodedUpdate::Trade(fill) = decode_event(&event).unwrap() else {
            panic!("expected a factual trade");
        };
        assert_eq!(fill.order_ref, "EXCHANGE");
        assert_eq!(fill.system_id, "SYS-A1");
        assert_eq!(fill.identity.trade_id, "FILL-A1");
        assert_eq!(fill.offset, Offset::Close);
        assert!(fill.order_key.is_none());
        let audit = event.audit(123);
        assert_eq!(audit["offset"], i32::from(b'2'));
        assert_eq!(audit["order_ref"], "EXCHANGE");
    }
    #[test]
    fn direct_request_pages_keep_old_ids_and_reject_duplicates_without_overwriting() {
        let mut correlation = ResponseCorrelation::default();
        correlation.reserve(4096).unwrap();
        for id in [1, 1023, 1024, 4095, 210001] {
            correlation
                .register_numeric(id, INSERT_RESPONSE, 7, 11, id as u64)
                .unwrap();
        }
        assert!(correlation
            .register_numeric(1024, INSERT_RESPONSE, 99, 99, 1)
            .is_err());
        for id in [1, 1023, 1024, 4095, 210001] {
            let event = HotEvent {
                kind: INSERT_RESPONSE,
                request: id,
                ..HotEvent::default()
            };
            let key = correlation.resolve(&event).unwrap();
            assert_eq!(key.session, "ctp:7:11");
            assert_eq!(key.order_ref, id.to_string());
        }
        assert!(correlation
            .resolve(&HotEvent {
                kind: CANCEL_RESPONSE,
                request: 1024,
                ..HotEvent::default()
            })
            .is_err());
        assert!(correlation
            .resolve(&HotEvent {
                kind: INSERT_RESPONSE,
                request: 210002,
                ..HotEvent::default()
            })
            .is_err());
    }
    #[test]
    fn numeric_registration_retains_cross_session_ambiguity_for_unidentified_errors() {
        let mut correlation = ResponseCorrelation::default();
        correlation
            .register_numeric(1, CANCEL_RESPONSE, 7, 11, 19)
            .unwrap();
        correlation
            .register_numeric(2, CANCEL_RESPONSE, 7, 12, 19)
            .unwrap();
        let mut event = HotEvent {
            kind: CANCEL_RESPONSE,
            ..HotEvent::default()
        };
        event.order_ref[..2].copy_from_slice(b"19");
        assert!(correlation.resolve(&event).is_err());
        event.request = 1;
        assert_eq!(correlation.resolve(&event).unwrap().session, "ctp:7:11");
    }
    #[test]
    fn identifiers_must_be_terminated_and_ascii() {
        assert!(text_ref(&[b'x'; 13]).is_err());
        assert!(text_ref(&[255, 0]).is_err());
        assert_eq!(text::<16>(b"123\0").unwrap(), "123");
        assert!(text::<2>(b"123\0").is_err());
    }
    #[test]
    fn gbk_error_is_decoded() {
        assert_eq!(error_text(&[0xb4, 0xed, 0xce, 0xf3, 0]), "错误");
    }
    #[test]
    fn forced_close_is_a_close_fact_not_an_unknown_id_filter() {
        assert_eq!(
            offset(i32::from(b'2'), Venue::Cffex).unwrap(),
            Offset::Close
        );
    }
    #[test]
    fn response_ids_keep_the_original_session_even_after_reconnect() {
        let old = OrderKey {
            session: session_key(1, 2),
            order_ref: "17".into(),
        };
        let new = OrderKey {
            session: session_key(1, 3),
            order_ref: "17".into(),
        };
        let mut correlation = ResponseCorrelation::default();
        correlation.register(100, INSERT_RESPONSE, old).unwrap();
        correlation.register(101, INSERT_RESPONSE, new).unwrap();
        let mut event = RawEvent {
            hot: HotEvent {
                kind: INSERT_RESPONSE,
                request: 100,
                ..(RawEvent::default()).hot
            },

            ..RawEvent::default()
        };
        assert_eq!(correlation.resolve(&event).unwrap(), old);
        event.request = 0;
        event.order_ref[..2].copy_from_slice(b"17");
        assert!(correlation.resolve(&event).is_err());
    }
    #[test]
    fn late_response_still_resolves_after_more_than_two_hundred_thousand_requests() {
        let mut correlation = ResponseCorrelation::default();
        for id in 1..=210_000 {
            correlation
                .register(
                    id,
                    INSERT_RESPONSE,
                    OrderKey {
                        session: session_key(7, 11),
                        order_ref: Text::format(format_args!("{id}")).unwrap(),
                    },
                )
                .unwrap();
        }
        let mut event = RawEvent {
            hot: HotEvent {
                kind: INSERT_RESPONSE,
                request: 1,
                ..RawEvent::default().hot
            },

            ..Default::default()
        };
        let expected = OrderKey {
            session: session_key(7, 11),
            order_ref: "1".into(),
        };
        assert_eq!(correlation.resolve(&event).unwrap(), expected);
        event.request = 0;
        event.order_ref[0] = b'1';
        assert_eq!(correlation.resolve(&event).unwrap(), expected);
        event.kind = CANCEL_RESPONSE;
        assert!(correlation.resolve(&event).is_err());
    }
}

pub fn decode_event(e: &HotEvent) -> Result<DecodedUpdate> {
    Ok(match e.kind {
        ORDER | QUERY_ORDER if e.present != 0 => DecodedUpdate::Order(e.to_order()?),
        TRADE | QUERY_TRADE if e.present != 0 => DecodedUpdate::Trade(e.to_fill()?),
        _ => DecodedUpdate::None,
    })
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct AccountSnapshot {
    pub trading_day: String,
    pub currency: String,
    pub pre_mortgage: f64,
    pub pre_credit: f64,
    pub pre_deposit: f64,
    pub pre_balance: f64,
    pub pre_margin: f64,
    pub interest_base: f64,
    pub interest: f64,
    pub deposit: f64,
    pub withdraw: f64,
    pub frozen_margin: f64,
    pub frozen_cash: f64,
    pub frozen_commission: f64,
    pub curr_margin: f64,
    pub cash_in: f64,
    pub commission: f64,
    pub close_profit: f64,
    pub position_profit: f64,
    pub balance: f64,
    pub available: f64,
    pub withdraw_quota: f64,
    pub reserve: f64,
    pub credit: f64,
    pub mortgage: f64,
    pub exchange_margin: f64,
    pub delivery_margin: f64,
    pub exchange_delivery_margin: f64,
    pub reserve_balance: f64,
    pub pre_fund_mortgage_in: f64,
    pub pre_fund_mortgage_out: f64,
    pub fund_mortgage_in: f64,
    pub fund_mortgage_out: f64,
    pub fund_mortgage_available: f64,
    pub mortgageable_fund: f64,
    pub spec_product_margin: f64,
    pub spec_product_frozen_margin: f64,
    pub spec_product_commission: f64,
    pub spec_product_frozen_commission: f64,
    pub spec_product_position_profit: f64,
    pub spec_product_close_profit: f64,
    pub spec_product_position_profit_by_alg: f64,
    pub spec_product_exchange_margin: f64,
    pub frozen_swap: f64,
    pub remain_swap: f64,
    pub option_value: f64,
}
impl AccountSnapshot {
    /// `login_day` supplies the trading day when the broker leaves the account
    /// row's own trading day empty.
    pub fn funds(
        &self,
        observed_us: u64,
        login_day: &str,
    ) -> Result<cn_futures_state::AccountFunds> {
        let day = if self.trading_day.is_empty() {
            login_day
        } else {
            &self.trading_day
        };
        let funds = cn_futures_state::AccountFunds {
            observed_us,
            trading_day: cn_futures_state::Text::new(day)?,
            currency: cn_futures_state::Text::new(&self.currency)?,
            pre_balance: self.pre_balance,
            deposit: self.deposit,
            withdraw: self.withdraw,
            balance: self.balance,
            available: self.available,
            withdraw_quota: self.withdraw_quota,
            curr_margin: self.curr_margin,
            frozen_margin: self.frozen_margin,
            frozen_cash: self.frozen_cash,
            frozen_commission: self.frozen_commission,
            position_profit: self.position_profit,
            close_profit: self.close_profit,
            commission: self.commission,
        };
        funds.validate()?;
        Ok(funds)
    }
    pub fn from_event(e: &RawEvent) -> Result<Self> {
        ensure!(
            e.account_values.iter().all(|v| v.is_finite()),
            "nonfinite CTP account fields"
        );
        Ok(Self {
            trading_day: text_ref(&e.trading_day)?.to_owned(),
            currency: text_ref(&e.exchange)?.to_owned(),
            pre_mortgage: e.account_values[0],
            pre_credit: e.account_values[1],
            pre_deposit: e.account_values[2],
            pre_balance: e.account_values[3],
            pre_margin: e.account_values[4],
            interest_base: e.account_values[5],
            interest: e.account_values[6],
            deposit: e.account_values[7],
            withdraw: e.account_values[8],
            frozen_margin: e.account_values[9],
            frozen_cash: e.account_values[10],
            frozen_commission: e.account_values[11],
            curr_margin: e.account_values[12],
            cash_in: e.account_values[13],
            commission: e.account_values[14],
            close_profit: e.account_values[15],
            position_profit: e.account_values[16],
            balance: e.account_values[17],
            available: e.account_values[18],
            withdraw_quota: e.account_values[19],
            reserve: e.account_values[20],
            credit: e.account_values[21],
            mortgage: e.account_values[22],
            exchange_margin: e.account_values[23],
            delivery_margin: e.account_values[24],
            exchange_delivery_margin: e.account_values[25],
            reserve_balance: e.account_values[26],
            pre_fund_mortgage_in: e.account_values[27],
            pre_fund_mortgage_out: e.account_values[28],
            fund_mortgage_in: e.account_values[29],
            fund_mortgage_out: e.account_values[30],
            fund_mortgage_available: e.account_values[31],
            mortgageable_fund: e.account_values[32],
            spec_product_margin: e.account_values[33],
            spec_product_frozen_margin: e.account_values[34],
            spec_product_commission: e.account_values[35],
            spec_product_frozen_commission: e.account_values[36],
            spec_product_position_profit: e.account_values[37],
            spec_product_close_profit: e.account_values[38],
            spec_product_position_profit_by_alg: e.account_values[39],
            spec_product_exchange_margin: e.account_values[40],
            frozen_swap: e.account_values[41],
            remain_swap: e.account_values[42],
            option_value: e.account_values[43],
        })
    }
}
