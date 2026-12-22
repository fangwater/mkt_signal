//! Safe wrapper over the C++ bridge to the official trading SDK. Requests and
//! callbacks keep the SDK's own structs.

use super::msg::*;
use super::sdk::*;
use anyhow::{ensure, Context, Result};
use crossbeam_channel::{Receiver, Sender};
use std::ffi::{c_char, c_void, CStr, CString};
use std::mem::offset_of;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};

type Callback =
    unsafe extern "C" fn(*mut c_void, u32, i32, bool, *const c_void, *const c_void, usize);
extern "C" {
    fn emt_trade_layout(out: *mut usize, capacity: usize) -> usize;
    fn emt_trade_create(
        library: *const c_char,
        client: u8,
        log_dir: *const c_char,
        callback: Callback,
        context: *mut c_void,
        error: *mut c_char,
        size: usize,
    ) -> *mut c_void;
    fn emt_trade_destroy(handle: *mut c_void);
    fn emt_trade_login(
        handle: *mut c_void,
        ip: *const c_char,
        port: u16,
        user: *const c_char,
        password: *const c_char,
        udp: bool,
        local_ip: *const c_char,
        error: *mut c_char,
        size: usize,
    ) -> i32;
    fn emt_trade_submit(
        handle: *mut c_void,
        kind: u32,
        body: *const c_void,
        code: *mut i32,
        error: *mut c_char,
        size: usize,
    ) -> u64;
    fn emt_trade_query(handle: *mut c_void, kind: u32, body: *const c_void, request: i32) -> i32;
}

/// Same order as `emt_trade_layout` in the bridge.
#[rustfmt::skip]
const LAYOUT: &[usize] = &[
    size_of::<EMTRI>(),
    size_of::<EMTOrderInsertInfo>(),
    size_of::<EMTOrderInfo>(),
    size_of::<EMTTradeReport>(),
    size_of::<EMTOrderCancelInfo>(),
    size_of::<EMTQueryETFBaseReq>(),
    size_of::<EMTQueryETFBaseRsp>(),
    size_of::<EMTQueryETFComponentReq>(),
    size_of::<EMTQueryETFComponentRsp>(),
    size_of::<EMTQueryStkPositionRsp>(),
    size_of::<EMTQueryFundRsp>(),
    size_of::<EMTQueryMaxTradableQtyReq>(),
    size_of::<EMTQueryMaxTradableQtyRsp>(),
    size_of::<EMTQueryByPageReq>(),
    size_of::<EMTQuerySecurityInfoReq>(),
    size_of::<EMTQuerySecurityInfoRsp>(),
    offset_of!(EMTQuerySecurityInfoReq, market),
    offset_of!(EMTQuerySecurityInfoRsp, qty_unit),
    offset_of!(EMTQuerySecurityInfoRsp, day_trading),
    offset_of!(EMTQuerySecurityInfoRsp, highest_price),
    offset_of!(EMTQuerySecurityInfoRsp, minimum_price),
    offset_of!(EMTQuerySecurityInfoRsp, price_unit),
    offset_of!(EMTQueryByPageReq, req_count),
    offset_of!(EMTQueryByPageReq, reference),
    offset_of!(EMTOrderInsertInfo, order_client_id),
    offset_of!(EMTOrderInsertInfo, ticker),
    offset_of!(EMTOrderInsertInfo, market),
    offset_of!(EMTOrderInsertInfo, price),
    offset_of!(EMTOrderInsertInfo, quantity),
    offset_of!(EMTOrderInsertInfo, price_type),
    offset_of!(EMTOrderInsertInfo, side),
    offset_of!(EMTOrderInsertInfo, position_effect),
    offset_of!(EMTOrderInsertInfo, business_type),
    offset_of!(EMTOrderInfo, order_client_id),
    offset_of!(EMTOrderInfo, order_cancel_emt_id),
    offset_of!(EMTOrderInfo, ticker),
    offset_of!(EMTOrderInfo, side),
    offset_of!(EMTOrderInfo, business_type),
    offset_of!(EMTOrderInfo, qty_traded),
    offset_of!(EMTOrderInfo, qty_left),
    offset_of!(EMTOrderInfo, update_time),
    offset_of!(EMTOrderInfo, order_status),
    offset_of!(EMTOrderInfo, order_submit_status),
    offset_of!(EMTTradeReport, order_client_id),
    offset_of!(EMTTradeReport, ticker),
    offset_of!(EMTTradeReport, exec_id),
    offset_of!(EMTTradeReport, price),
    offset_of!(EMTTradeReport, quantity),
    offset_of!(EMTTradeReport, trade_amount),
    offset_of!(EMTTradeReport, report_index),
    offset_of!(EMTTradeReport, trade_type),
    offset_of!(EMTTradeReport, side),
    offset_of!(EMTOrderCancelInfo, order_emt_id),
    offset_of!(EMTQueryETFBaseReq, ticker),
    offset_of!(EMTQueryETFBaseRsp, etf),
    offset_of!(EMTQueryETFBaseRsp, unit),
    offset_of!(EMTQueryETFBaseRsp, subscribe_status),
    offset_of!(EMTQueryETFBaseRsp, redemption_status),
    offset_of!(EMTQueryETFBaseRsp, max_cash_ratio),
    offset_of!(EMTQueryETFBaseRsp, estimate_amount),
    offset_of!(EMTQueryETFBaseRsp, total_amount),
    offset_of!(EMTQueryETFBaseRsp, day_trading),
    offset_of!(EMTQueryETFBaseRsp, creation_to_redemption),
    offset_of!(EMTQueryETFComponentReq, ticker),
    offset_of!(EMTQueryETFComponentRsp, component_ticker),
    offset_of!(EMTQueryETFComponentRsp, quantity),
    offset_of!(EMTQueryETFComponentRsp, component_market),
    offset_of!(EMTQueryETFComponentRsp, replace_type),
    offset_of!(EMTQueryETFComponentRsp, creation_premium_ratio),
    offset_of!(EMTQueryETFComponentRsp, creation_amount),
    offset_of!(EMTQueryETFComponentRsp, redemption_amount),
    offset_of!(EMTQueryStkPositionRsp, market),
    offset_of!(EMTQueryStkPositionRsp, total_qty),
    offset_of!(EMTQueryStkPositionRsp, sellable_qty),
    offset_of!(EMTQueryStkPositionRsp, yesterday_position),
    offset_of!(EMTQueryStkPositionRsp, purchase_redeemable_qty),
    offset_of!(EMTQueryFundRsp, buying_power),
    offset_of!(EMTQueryFundRsp, withholding_amount),
    offset_of!(EMTQueryMaxTradableQtyReq, market),
    offset_of!(EMTQueryMaxTradableQtyReq, side),
    offset_of!(EMTQueryMaxTradableQtyReq, business_type),
];

struct CallbackContext {
    sender: Sender<[u8; REPLY_LEN]>,
    lost: AtomicBool,
}
unsafe extern "C" fn on_event(
    context: *mut c_void,
    kind: u32,
    request: i32,
    last: bool,
    error: *const c_void,
    body: *const c_void,
    size: usize,
) {
    let context = unsafe { &*context.cast::<CallbackContext>() };
    let mut rejection = EMTRI::zeroed();
    if let Some(raw) = unsafe { error.cast::<EMTRI>().as_ref() } {
        // Bytes after the text are uninitialised in the SDK's constructor.
        rejection = super::msg::error(raw.error_id, &text(&raw.error_msg));
    }
    let body = if body.is_null() {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(body.cast::<u8>(), size) }
    };
    let sent = Kind::from_code(kind)
        .and_then(|kind| {
            let reply = Reply {
                kind,
                request_id: request.into(),
                last,
                error: rejection,
                body,
            };
            reply.to_payload().ok()
        })
        .is_some_and(|payload| context.sender.try_send(payload).is_ok());
    if !sent {
        context.lost.store(true, Ordering::Release);
    }
}

#[derive(Clone, Debug)]
pub struct TradeConfig {
    pub sdk_library: PathBuf,
    pub log_dir: PathBuf,
    pub gateway: SocketAddrV4,
    pub local_ip: Ipv4Addr,
    /// 1..=127; one session per account and slot.
    pub client: u8,
    pub udp: bool,
    pub event_capacity: usize,
    /// Orders and cancels are refused unless set.
    pub allow_orders: bool,
}
pub struct TradeApi {
    handle: NonNull<c_void>,
    // Dropped after `handle` is destroyed in Drop.
    context: Box<CallbackContext>,
    allow_orders: bool,
    logged_in: bool,
    /// Encoded `Reply` messages, one per SDK callback.
    pub events: Receiver<[u8; REPLY_LEN]>,
}
impl TradeApi {
    /// Loads the SDK and creates its API object. No network access.
    pub fn new(config: &TradeConfig) -> Result<Self> {
        ensure!(
            (1..=127).contains(&config.client),
            "EMT client slot must be 1..=127"
        );
        let mut layout = vec![0; LAYOUT.len()];
        let count = unsafe { emt_trade_layout(layout.as_mut_ptr(), layout.len()) };
        ensure!(
            count == LAYOUT.len() && layout == LAYOUT,
            "EMT SDK struct layout differs from src/emt/sdk.rs"
        );
        let (sender, events) = crossbeam_channel::bounded(config.event_capacity);
        let context = Box::new(CallbackContext {
            sender,
            lost: AtomicBool::new(false),
        });
        let path = |path: &std::path::Path| -> Result<CString> {
            Ok(CString::new(path.to_str().context("non-UTF8 EMT path")?)?)
        };
        let library = path(&config.sdk_library)?;
        let log_dir = path(&config.log_dir)?;
        let mut error = [0 as c_char; 512];
        let handle = unsafe {
            emt_trade_create(
                library.as_ptr(),
                config.client,
                log_dir.as_ptr(),
                on_event,
                (&*context as *const CallbackContext).cast_mut().cast(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let handle = NonNull::new(handle)
            .with_context(|| format!("create EMT trader API: {}", message(&error)))?;
        Ok(Self {
            handle,
            context,
            allow_orders: config.allow_orders,
            logged_in: false,
            events,
        })
    }
    /// Blocks until the counter accepts or refuses the login.
    pub fn login(&mut self, config: &TradeConfig, user: &CStr, password: &CStr) -> Result<()> {
        let ip = CString::new(config.gateway.ip().to_string())?;
        let local_ip = CString::new(config.local_ip.to_string())?;
        let mut error = [0 as c_char; 256];
        let code = unsafe {
            emt_trade_login(
                self.handle.as_ptr(),
                ip.as_ptr(),
                config.gateway.port(),
                user.as_ptr(),
                password.as_ptr(),
                config.udp,
                local_ip.as_ptr(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        ensure!(code == 0, "EMT login failed: {code} {}", message(&error));
        self.logged_in = true;
        Ok(())
    }
    /// True once a callback was dropped, so an order or fill may be missing.
    pub fn lost_events(&self) -> bool {
        self.context.lost.load(Ordering::Acquire)
    }
    /// Makes the SDK call of `request`. Returns the immediate reply: always for
    /// an order or cancel, only on failure for a query, whose rows arrive in
    /// `events`.
    pub fn call(&self, request: &Request) -> Result<Option<[u8; REPLY_LEN]>> {
        let reply = |error: EMTRI, body: &[u8]| {
            let reply = Reply {
                kind: request.kind,
                request_id: request.request_id,
                last: true,
                error,
                body,
            };
            reply.to_payload().map(Some)
        };
        if let Err(refusal) = self.check(request) {
            return request.refuse(&format!("{refusal:#}")).map(Some);
        }
        let (kind, body) = (request.kind as u32, request.body.as_ptr().cast());
        let handle = self.handle.as_ptr();
        if request.kind.is_order_call() {
            let (mut code, mut text) = (OUTCOME_UNKNOWN, [0 as c_char; 256]);
            let size = text.len();
            let id =
                unsafe { emt_trade_submit(handle, kind, body, &mut code, text.as_mut_ptr(), size) };
            return match id {
                0 => reply(error(code, &message(&text)), &[]),
                id => reply(EMTRI::zeroed(), &id.to_le_bytes()),
            };
        }
        match unsafe { emt_trade_query(handle, kind, body, request.request_id as i32) } {
            0 => Ok(None),
            code => reply(error(code, "EMT refused the query"), &[]),
        }
    }
    /// What the SDK cannot check itself. Everything else is left to it.
    fn check(&self, request: &Request) -> Result<()> {
        ensure!(self.logged_in, "not logged in");
        let size = match request.kind {
            Kind::InsertOrder => size_of::<EMTOrderInsertInfo>(),
            Kind::CancelOrder => size_of::<u64>(),
            Kind::QueryETF => size_of::<EMTQueryETFBaseReq>(),
            Kind::QueryETFTickerBasket => size_of::<EMTQueryETFComponentReq>(),
            Kind::QueryFund => 0,
            Kind::QuerySecurityInfo => size_of::<EMTQuerySecurityInfoReq>(),
            Kind::QueryPositionByPage | Kind::QueryOrdersByPage | Kind::QueryTradesByPage => {
                size_of::<EMTQueryByPageReq>()
            }
            Kind::QueryMaxTradableQty => size_of::<EMTQueryMaxTradableQtyReq>(),
            other => anyhow::bail!("{other:?} is not a request"),
        };
        ensure!(
            request.body.len() == size,
            "{:?} takes {size} bytes, got {}",
            request.kind,
            request.body.len()
        );
        if request.kind.is_order_call() {
            ensure!(self.allow_orders, "orders are not enabled");
            ensure!(!self.lost_events(), "EMT events were lost");
        } else {
            ensure!(
                request.request_id != 0 && i32::try_from(request.request_id).is_ok(),
                "query request_id must be a non-zero i32"
            );
        }
        Ok(())
    }
}
impl Drop for TradeApi {
    fn drop(&mut self) {
        unsafe { emt_trade_destroy(self.handle.as_ptr()) };
    }
}
fn message(raw: &[c_char]) -> String {
    text(&raw.iter().map(|&c| c as u8).collect::<Vec<_>>())
}
