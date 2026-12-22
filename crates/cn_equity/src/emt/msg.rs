//! `emt_engine` messages: a small header around the SDK's own structs.
//!
//! A request is one SDK call, a reply is its return value or one callback.
//! Little-endian. Bytes after `len` are padding.

use super::sdk::{EMTQueryByPageReq, PageInfo, SdkStruct, EMTRI};
use anyhow::{ensure, Context, Result};

/// `u32 kind, u32 len, i64 create_time_us, i64 request_id`: the trade engine's
/// request header, followed by the SDK struct instead of a parameter string.
pub const REQUEST_HEADER_LEN: usize = 24;
/// `u32 kind, u32 len, i64 request_id, u32 last, EMTRI`.
pub const REPLY_HEADER_LEN: usize = 20 + size_of::<EMTRI>();
/// Payload sizes; every SDK struct in use fits.
pub const REQUEST_LEN: usize = 256;
pub const REPLY_LEN: usize = 1_024;

/// `error_id` when the SDK did not tell what happened: an order may be live.
pub const OUTCOME_UNKNOWN: i32 = -9901;
/// `error_id` of a request that `emt_engine` did not pass to the SDK.
pub const NOT_SENT: i32 = -9902;
/// Request IDs of queries are 1 to this; `emt_engine` numbers its own above.
pub const MAX_CLIENT_QUERY: i64 = 1 << 30;

macro_rules! kinds {
    ($($(#[$meta:meta])* $name:ident = $code:literal),* $(,)?) => {
        /// The SDK function or callback, by name.
        #[repr(u32)]
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Kind { $($(#[$meta])* $name = $code),* }
        impl Kind {
            pub fn from_code(code: u32) -> Option<Self> {
                match code { $($code => Some(Self::$name),)* _ => None }
            }
        }
    };
}
kinds! {
    /// `EMTOrderInsertInfo`; replies with the `u64` order id. ETF creation and
    /// redemption are also this call.
    InsertOrder = 5701,
    /// `u64` order id; replies with the `u64` id of the cancel request.
    CancelOrder = 5702,
    /// `EMTOrderInfo`.
    OnOrderEvent = 5751,
    /// `EMTTradeReport`.
    OnTradeEvent = 5752,
    /// `EMTOrderCancelInfo`.
    OnCancelOrderError = 5753,
    OnConnected = 5754,
    /// `i32` reason.
    OnDisconnected = 5755,
    OnError = 5756,
    /// `emt_engine`'s own: `u32` 1 while it is connected, else 0. Sent
    /// every second and on every change.
    AccountStream = 5757,
    /// `EMTQueryETFBaseReq`; replies with `EMTQueryETFBaseRsp`.
    QueryETF = 9601,
    /// `EMTQueryETFComponentReq`; replies with `EMTQueryETFComponentRsp`.
    QueryETFTickerBasket = 9602,
    /// The paged queries take `EMTQueryByPageReq` and reply with a row and a
    /// `PageInfo`; this row is `EMTQueryStkPositionRsp`. The unpaged variants may
    /// crash above 1000 rows, says the SDK.
    QueryPositionByPage = 9603,
    /// No body; replies with `EMTQueryFundRsp`.
    QueryFund = 9604,
    /// `EMTQueryMaxTradableQtyReq`; replies with `EMTQueryMaxTradableQtyRsp`.
    QueryMaxTradableQty = 9605,
    /// Row: `EMTOrderInfo`.
    QueryOrdersByPage = 9606,
    /// Row: `EMTTradeReport`.
    QueryTradesByPage = 9607,
    /// `EMTQuerySecurityInfoReq`; replies with `EMTQuerySecurityInfoRsp`.
    QuerySecurityInfo = 9608,
}
impl Kind {
    pub fn is_order_call(self) -> bool {
        matches!(self, Self::InsertOrder | Self::CancelOrder)
    }
    pub fn is_query(self) -> bool {
        self as u32 >= Self::QueryETF as u32
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Request<'a> {
    pub kind: Kind,
    pub create_time_us: i64,
    /// Echoed in the reply. For a query it is the SDK's request id, a non-zero
    /// `i32`.
    pub request_id: i64,
    pub body: &'a [u8],
}
impl<'a> Request<'a> {
    pub fn to_payload(&self) -> Result<[u8; REQUEST_LEN]> {
        let mut out = [0; REQUEST_LEN];
        out.get_mut(REQUEST_HEADER_LEN..REQUEST_HEADER_LEN + self.body.len())
            .context("EMT request body too long")?
            .copy_from_slice(self.body);
        out[..4].copy_from_slice(&(self.kind as u32).to_le_bytes());
        out[4..8].copy_from_slice(&(self.body.len() as u32).to_le_bytes());
        out[8..16].copy_from_slice(&self.create_time_us.to_le_bytes());
        out[16..24].copy_from_slice(&self.request_id.to_le_bytes());
        Ok(out)
    }
    /// The reply that nothing was sent to the SDK.
    pub fn refuse(&self, reason: &str) -> Result<[u8; REPLY_LEN]> {
        let reply = Reply {
            kind: self.kind,
            request_id: self.request_id,
            last: true,
            error: error(NOT_SENT, reason),
            body: &[],
        };
        reply.to_payload()
    }
    pub fn parse(raw: &'a [u8]) -> Result<Self> {
        ensure!(raw.len() >= REQUEST_HEADER_LEN, "short EMT request");
        let code = u32::from_le_bytes(raw[..4].try_into()?);
        let length = u32::from_le_bytes(raw[4..8].try_into()?) as usize;
        Ok(Self {
            kind: Kind::from_code(code).with_context(|| format!("unknown EMT request {code}"))?,
            create_time_us: i64::from_le_bytes(raw[8..16].try_into()?),
            request_id: i64::from_le_bytes(raw[16..24].try_into()?),
            body: raw[REQUEST_HEADER_LEN..]
                .get(..length)
                .context("truncated EMT request")?,
        })
    }
}
#[derive(Clone, Copy, Debug)]
pub struct Reply<'a> {
    pub kind: Kind,
    /// On `account_pubs/emt_pm` a running number, to notice lost messages.
    pub request_id: i64,
    /// The final message for this request.
    pub last: bool,
    pub error: EMTRI,
    /// Empty when the SDK passed no data. The counter may fill it with zeros
    /// on an error, so check `error` first.
    pub body: &'a [u8],
}
impl<'a> Reply<'a> {
    pub fn to_payload(&self) -> Result<[u8; REPLY_LEN]> {
        let mut out = [0; REPLY_LEN];
        out.get_mut(REPLY_HEADER_LEN..REPLY_HEADER_LEN + self.body.len())
            .context("EMT reply body too long")?
            .copy_from_slice(self.body);
        out[..4].copy_from_slice(&(self.kind as u32).to_le_bytes());
        out[4..8].copy_from_slice(&(self.body.len() as u32).to_le_bytes());
        out[8..16].copy_from_slice(&self.request_id.to_le_bytes());
        out[16..20].copy_from_slice(&u32::from(self.last).to_le_bytes());
        out[20..REPLY_HEADER_LEN].copy_from_slice(self.error.as_bytes());
        Ok(out)
    }
    pub fn parse(raw: &'a [u8]) -> Result<Self> {
        ensure!(raw.len() >= REPLY_HEADER_LEN, "short EMT reply");
        let code = u32::from_le_bytes(raw[..4].try_into()?);
        let length = u32::from_le_bytes(raw[4..8].try_into()?) as usize;
        Ok(Self {
            kind: Kind::from_code(code).with_context(|| format!("unknown EMT reply {code}"))?,
            request_id: i64::from_le_bytes(raw[8..16].try_into()?),
            last: u32::from_le_bytes(raw[16..20].try_into()?) != 0,
            error: EMTRI::from_bytes(&raw[20..REPLY_HEADER_LEN]).context("EMTRI size")?,
            body: raw[REPLY_HEADER_LEN..]
                .get(..length)
                .context("truncated EMT reply")?,
        })
    }
    /// The body as the SDK struct that belongs to `kind`.
    pub fn row<T: SdkStruct>(&self) -> Option<T> {
        T::from_bytes(self.body)
    }
    /// Row and page position of a paged query's reply.
    pub fn paged<T: SdkStruct>(&self) -> Option<(Option<T>, PageInfo)> {
        let (row, page) = self.body.split_at_checked(size_of::<T>())?;
        let page = PageInfo::from_bytes(page)?;
        let row = T::from_bytes(row)?;
        Some(((page.sequence != 0).then_some(row), page))
    }
}
/// What follows a reply of a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// More rows of the same request.
    Row,
    /// Another request from this `reference`.
    Page(i64),
    End,
}
impl Reply<'_> {
    /// For a request that started at `reference`.
    pub fn next(&self, reference: i64) -> Result<Next> {
        let paged = matches!(
            self.kind,
            Kind::QueryPositionByPage | Kind::QueryOrdersByPage | Kind::QueryTradesByPage
        );
        if !paged {
            return Ok(if self.last { Next::End } else { Next::Row });
        }
        let at = self.body.len().checked_sub(size_of::<PageInfo>());
        let page = at.and_then(|at| PageInfo::from_bytes(&self.body[at..]));
        let page = page.context("malformed page")?;
        if page.sequence == 0 {
            return Ok(Next::End);
        }
        if !self.last {
            return Ok(Next::Row);
        }
        if page.sequence != page.req_count {
            return Ok(Next::End);
        }
        ensure!(page.query_reference > reference, "paging does not advance");
        Ok(Next::Page(page.query_reference))
    }
}
/// The body of a paged query with the SDK's maximum page.
pub fn page_request(reference: i64) -> EMTQueryByPageReq {
    let mut page = EMTQueryByPageReq::zeroed();
    page.req_count = 200;
    page.reference = reference;
    page
}
/// An `EMTRI`; a message that does not fit is cut.
pub fn error(error_id: i32, message: &str) -> EMTRI {
    let mut error = EMTRI::zeroed();
    error.error_id = error_id;
    let length = message.len().min(error.error_msg.len() - 1);
    error.error_msg[..length].copy_from_slice(&message.as_bytes()[..length]);
    error
}

#[cfg(test)]
mod tests {
    use super::super::sdk::{EMTOrderInfo, EMTQueryStkPositionRsp};
    use super::*;

    #[test]
    fn frames_round_trip_and_reject_bad_lengths() {
        let request = Request {
            kind: Kind::CancelOrder,
            create_time_us: 2,
            request_id: 3,
            body: &42u64.to_le_bytes(),
        };
        let mut raw = request.to_payload().unwrap();
        assert_eq!(Request::parse(&raw).unwrap(), request);
        assert_eq!(raw[..4], 5702u32.to_le_bytes());
        assert_eq!(raw[24..32], 42u64.to_le_bytes());
        raw[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Request::parse(&raw).is_err());
        raw[0] = 0;
        assert!(Request::parse(&raw).is_err());
        assert!(Request::parse(&raw[..23]).is_err());
    }
    #[test]
    fn replies_carry_the_sdk_struct_unchanged() {
        let mut order = EMTOrderInfo::zeroed();
        order.order_emt_id = 42;
        order.order_type = b'0';
        let raw = Reply {
            kind: Kind::OnOrderEvent,
            request_id: 0,
            last: true,
            error: error(6031, "short"),
            body: order.as_bytes(),
        }
        .to_payload()
        .unwrap();
        let reply = Reply::parse(&raw).unwrap();
        assert_eq!({ reply.error.error_id }, 6031);
        assert_eq!(
            reply.row::<EMTOrderInfo>().unwrap().as_bytes(),
            order.as_bytes()
        );
        assert!(reply.row::<EMTQueryStkPositionRsp>().is_none());
        assert!(REPLY_HEADER_LEN + size_of::<EMTQueryStkPositionRsp>() <= REPLY_LEN);
        assert_eq!(
            super::super::sdk::text(&error(1, &"x".repeat(500)).error_msg).len(),
            123
        );
    }
}
