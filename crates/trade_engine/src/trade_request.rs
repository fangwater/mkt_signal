use bytes::{BufMut, Bytes, BytesMut};
use iceoryx2::prelude::ZeroCopySend;
use log::debug;
use mkt_parsers::msg::hyperliquid_account_msg::HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN;
use order_common::{OrderType, Side};
use signal_common::tick_math::QuantizedValue;
use std::fmt::Write as _;
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::time::Instant;

pub use order_common::TradeRequestType;

pub const TRADE_REQ_PAYLOAD: usize = 1_024;
pub const TRADE_REQ_HEADER_LEN: usize = 24;
pub const TRADE_REQ_PARAMS_CAP: usize = TRADE_REQ_PAYLOAD - TRADE_REQ_HEADER_LEN;

#[repr(C)]
pub struct TradeRequestIpcPayload {
    len: u32,
    buf: MaybeUninit<[u8; TRADE_REQ_PAYLOAD]>,
}

unsafe impl ZeroCopySend for TradeRequestIpcPayload {}

impl std::fmt::Debug for TradeRequestIpcPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TradeRequestIpcPayload")
            .field("request_len", &self.request_len())
            .finish_non_exhaustive()
    }
}

impl TradeRequestIpcPayload {
    pub const CAPACITY: usize = TRADE_REQ_PAYLOAD;
    pub const MIN_REQUEST_LEN: usize = TRADE_REQ_HEADER_LEN;

    pub fn uninit() -> Self {
        Self {
            len: 0,
            buf: MaybeUninit::uninit(),
        }
    }

    pub fn write_prefix(&mut self, raw: &[u8]) -> Option<()> {
        if raw.len() > Self::CAPACITY {
            return None;
        }
        self.len = raw.len() as u32;
        unsafe {
            std::ptr::copy_nonoverlapping(
                raw.as_ptr(),
                self.buf.as_mut_ptr().cast::<u8>(),
                raw.len(),
            );
        }
        Some(())
    }

    pub fn write_to_uninit_slot(slot: &mut MaybeUninit<Self>, raw: &[u8]) -> Option<()> {
        if raw.len() > Self::CAPACITY {
            return None;
        }
        unsafe {
            let ptr = slot.as_mut_ptr();
            std::ptr::addr_of_mut!((*ptr).len).write(raw.len() as u32);
            std::ptr::copy_nonoverlapping(
                raw.as_ptr(),
                std::ptr::addr_of_mut!((*ptr).buf).cast::<u8>(),
                raw.len(),
            );
        }
        Some(())
    }

    pub fn as_request_slice(&self) -> Option<&[u8]> {
        let len = self.len as usize;
        if len > Self::CAPACITY {
            return None;
        }
        Some(self.initialized_prefix(len))
    }

    fn request_len(&self) -> Option<usize> {
        let raw = self.as_request_slice()?;
        if raw.len() < Self::MIN_REQUEST_LEN {
            return None;
        }
        let params_len = u32::from_le_bytes(raw[4..8].try_into().ok()?) as usize;
        let total = TRADE_REQ_HEADER_LEN.checked_add(params_len)?;
        (total == raw.len()).then_some(total)
    }

    fn initialized_prefix(&self, len: usize) -> &[u8] {
        debug_assert!(len <= Self::CAPACITY);
        unsafe { std::slice::from_raw_parts(self.buf.as_ptr().cast::<u8>(), len) }
    }
}

pub struct TradeRequestParams {
    len: usize,
    buf: MaybeUninit<[u8; TRADE_REQ_PARAMS_CAP]>,
}

impl TradeRequestParams {
    pub fn try_from_slice(raw: &[u8]) -> Option<Self> {
        if raw.len() > TRADE_REQ_PARAMS_CAP {
            return None;
        }
        let mut params = Self {
            len: raw.len(),
            buf: MaybeUninit::uninit(),
        };
        params.write_prefix(raw);
        Some(params)
    }

    pub fn try_from_writer<F>(len: usize, write: F) -> Option<Self>
    where
        F: FnOnce(&mut [u8]) -> Option<()>,
    {
        if len > TRADE_REQ_PARAMS_CAP {
            return None;
        }
        let mut params = Self {
            len,
            buf: MaybeUninit::uninit(),
        };
        unsafe {
            let out = std::slice::from_raw_parts_mut(params.buf.as_mut_ptr().cast::<u8>(), len);
            write(out)?;
        }
        Some(params)
    }

    pub fn as_slice(&self) -> &[u8] {
        // Only the first `len` bytes are initialized by `write_prefix`.
        unsafe { std::slice::from_raw_parts(self.buf.as_ptr().cast::<u8>(), self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn to_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(self.as_slice())
    }

    fn write_prefix(&mut self, raw: &[u8]) {
        debug_assert!(raw.len() <= TRADE_REQ_PARAMS_CAP);
        // The tail intentionally remains uninitialized and is never read.
        unsafe {
            std::ptr::copy_nonoverlapping(
                raw.as_ptr(),
                self.buf.as_mut_ptr().cast::<u8>(),
                raw.len(),
            );
        }
    }
}

impl Clone for TradeRequestParams {
    fn clone(&self) -> Self {
        let mut cloned = Self {
            len: self.len,
            buf: MaybeUninit::uninit(),
        };
        cloned.write_prefix(self.as_slice());
        cloned
    }
}

impl std::fmt::Debug for TradeRequestParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TradeRequestParams")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl Default for TradeRequestParams {
    fn default() -> Self {
        Self {
            len: 0,
            buf: MaybeUninit::uninit(),
        }
    }
}

impl AsRef<[u8]> for TradeRequestParams {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Deref for TradeRequestParams {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct TradeRequestHeader {
    pub msg_type: u32,
    pub params_length: u32,
    pub create_time: i64,
    pub client_order_id: i64,
}

#[derive(Debug, Clone)]
pub struct TradeRequestMsg {
    pub req_type: TradeRequestType,
    pub create_time: i64,
    pub client_order_id: i64,
    pub params: TradeRequestParams,
    pub ipc_recv: Option<Instant>,
}

// 可选的合约限价 IOC 前缀。首字节 0 不属于合法 Side，旧引擎无法误读成 PostOnly。
// 原有请求的布局与解析完全保留。仅下面三个永续合约入口接受此扩展。
const LIMIT_IOC: [u8; 2] = [0, 1];
fn supports_limit_ioc(kind: TradeRequestType) -> bool {
    matches!(
        kind,
        TradeRequestType::BinanceNewUMOrder
            | TradeRequestType::GateFuturesNewOrder
            | TradeRequestType::BitgetNewUMOrder
    )
}
impl TradeRequestMsg {
    pub fn limit_params(&self) -> Option<(&[u8], bool)> {
        let raw = self.params.as_slice();
        match raw.strip_prefix(&LIMIT_IOC) {
            Some(inner)
                if supports_limit_ioc(self.req_type)
                    && inner.get(1) == Some(&OrderType::Limit.to_u8()) =>
            {
                Some((inner, true))
            }
            Some(_) => None,
            None => Some((raw, false)),
        }
    }
    pub fn create(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        params: &[u8],
    ) -> Option<Self> {
        Some(Self {
            req_type,
            create_time,
            client_order_id,
            params: TradeRequestParams::try_from_slice(params)?,
            ipc_recv: None,
        })
    }

    pub fn params_bytes(&self) -> Bytes {
        self.params.to_bytes()
    }

    /// Parse a binary TradeRequest buffer into a structured message.
    /// Layout (little-endian):
    ///   u32 msg_type, u32 params_length, i64 create_time, i64 client_order_id, [params_length] bytes
    pub fn parse(buf: &[u8]) -> Option<Self> {
        if buf.len() < TRADE_REQ_HEADER_LEN {
            debug!("TradeRequestMsg::parse buffer too short: {}", buf.len());
            return None;
        }
        let msg_type = u32::from_le_bytes(buf[0..4].try_into().ok()?);
        let params_len = u32::from_le_bytes(buf[4..8].try_into().ok()?) as usize;
        let create_time = i64::from_le_bytes(buf[8..16].try_into().ok()?);
        let client_order_id = i64::from_le_bytes(buf[16..24].try_into().ok()?);
        if buf.len() < TRADE_REQ_HEADER_LEN + params_len {
            debug!(
                "TradeRequestMsg::parse invalid params_len: total={}, params_len={}",
                buf.len(),
                params_len
            );
            return None;
        }
        let req_type = TradeRequestType::try_from(msg_type).ok()?;
        let params = TradeRequestParams::try_from_slice(
            &buf[TRADE_REQ_HEADER_LEN..TRADE_REQ_HEADER_LEN + params_len],
        )?;
        debug!(
            "TradeRequest parsed: type={}, params_len={}, client_order_id={}",
            msg_type, params_len, client_order_id
        );
        Some(Self {
            req_type,
            create_time,
            client_order_id,
            params,
            ipc_recv: None,
        })
    }
}

#[derive(Debug, Clone)]
pub struct PreparedTradeRequest {
    req_type: TradeRequestType,
    create_time: i64,
    client_order_id: i64,
    params: TradeRequestParams,
}

impl PreparedTradeRequest {
    /// 只有保护单显式选择此编码。普通限价单的原生字节不变。
    pub fn into_limit_ioc(self) -> Option<Self> {
        let raw = self.params_slice();
        if !supports_limit_ioc(self.req_type)
            || Side::from_u8(*raw.first()?).is_none()
            || raw.get(1) != Some(&OrderType::Limit.to_u8())
        {
            return None;
        }
        Self::with_params(
            self.req_type,
            self.create_time,
            self.client_order_id,
            raw.len() + LIMIT_IOC.len(),
            |dst| {
                let (prefix, params) = dst.split_at_mut(LIMIT_IOC.len());
                prefix.copy_from_slice(&LIMIT_IOC);
                params.copy_from_slice(raw);
                Some(())
            },
        )
    }

    pub fn new(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        params: TradeRequestParams,
    ) -> Self {
        Self {
            req_type,
            create_time,
            client_order_id,
            params,
        }
    }

    pub fn with_params<F>(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        params_len: usize,
        write_params: F,
    ) -> Option<Self>
    where
        F: FnOnce(&mut [u8]) -> Option<()>,
    {
        let params = TradeRequestParams::try_from_writer(params_len, write_params)?;
        Some(Self::new(req_type, create_time, client_order_id, params))
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        if raw.len() < TRADE_REQ_HEADER_LEN {
            return None;
        }
        let msg_type = u32::from_le_bytes(raw[0..4].try_into().ok()?);
        let params_len = u32::from_le_bytes(raw[4..8].try_into().ok()?) as usize;
        let create_time = i64::from_le_bytes(raw[8..16].try_into().ok()?);
        let client_order_id = i64::from_le_bytes(raw[16..24].try_into().ok()?);
        let total_len = TRADE_REQ_HEADER_LEN.checked_add(params_len)?;
        if raw.len() < total_len {
            return None;
        }
        let req_type = TradeRequestType::try_from(msg_type).ok()?;
        let params = TradeRequestParams::try_from_slice(&raw[TRADE_REQ_HEADER_LEN..total_len])?;
        Some(Self::new(req_type, create_time, client_order_id, params))
    }

    pub fn req_type(&self) -> TradeRequestType {
        self.req_type
    }

    pub fn create_time(&self) -> i64 {
        self.create_time
    }

    pub fn client_order_id(&self) -> i64 {
        self.client_order_id
    }

    pub fn params_len(&self) -> usize {
        self.params.len()
    }

    pub fn encoded_len(&self) -> usize {
        TRADE_REQ_HEADER_LEN + self.params.len()
    }

    pub fn params_slice(&self) -> &[u8] {
        self.params.as_slice()
    }

    pub fn to_bytes(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(self.encoded_len());
        self.write_to_bytes_mut(&mut buf);
        buf.freeze()
    }

    fn write_to_bytes_mut(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.req_type as u32);
        buf.put_u32_le(self.params.len() as u32);
        buf.put_i64_le(self.create_time);
        buf.put_i64_le(self.client_order_id);
        buf.put_slice(self.params.as_slice());
    }

    pub fn write_to_uninit_slot(
        &self,
        slot: &mut MaybeUninit<TradeRequestIpcPayload>,
    ) -> Option<()> {
        if self.encoded_len() > TradeRequestIpcPayload::CAPACITY {
            return None;
        }
        let params_len = u32::try_from(self.params.len()).ok()?;
        unsafe {
            let ptr = slot.as_mut_ptr();
            std::ptr::addr_of_mut!((*ptr).len).write(self.encoded_len() as u32);
            let out = std::ptr::addr_of_mut!((*ptr).buf).cast::<u8>();
            std::ptr::copy_nonoverlapping((self.req_type as u32).to_le_bytes().as_ptr(), out, 4);
            std::ptr::copy_nonoverlapping(params_len.to_le_bytes().as_ptr(), out.add(4), 4);
            std::ptr::copy_nonoverlapping(self.create_time.to_le_bytes().as_ptr(), out.add(8), 8);
            std::ptr::copy_nonoverlapping(
                self.client_order_id.to_le_bytes().as_ptr(),
                out.add(16),
                8,
            );
            std::ptr::copy_nonoverlapping(
                self.params.as_slice().as_ptr(),
                out.add(TRADE_REQ_HEADER_LEN),
                self.params.len(),
            );
        }
        Some(())
    }
}

fn write_qv(buf: &mut BytesMut, qv: QuantizedValue) {
    let (tick_i64, tick_exp) = qv.get_tick_parts();
    buf.put_i64_le(tick_i64);
    buf.put_i32_le(tick_exp);
    buf.put_i64_le(qv.get_count());
}

fn write_u8_at(out: &mut [u8], offset: &mut usize, value: u8) -> Option<()> {
    *out.get_mut(*offset)? = value;
    *offset += 1;
    Some(())
}

fn write_u16_le_at(out: &mut [u8], offset: &mut usize, value: u16) -> Option<()> {
    let end = (*offset).checked_add(2)?;
    out.get_mut(*offset..end)?
        .copy_from_slice(&value.to_le_bytes());
    *offset = end;
    Some(())
}

fn write_i64_le_at(out: &mut [u8], offset: &mut usize, value: i64) -> Option<()> {
    let end = (*offset).checked_add(8)?;
    out.get_mut(*offset..end)?
        .copy_from_slice(&value.to_le_bytes());
    *offset = end;
    Some(())
}

fn write_i32_le_at(out: &mut [u8], offset: &mut usize, value: i32) -> Option<()> {
    let end = (*offset).checked_add(4)?;
    out.get_mut(*offset..end)?
        .copy_from_slice(&value.to_le_bytes());
    *offset = end;
    Some(())
}

fn write_qv_at(out: &mut [u8], offset: &mut usize, qv: QuantizedValue) -> Option<()> {
    let (tick_i64, tick_exp) = qv.get_tick_parts();
    write_i64_le_at(out, offset, tick_i64)?;
    write_i32_le_at(out, offset, tick_exp)?;
    write_i64_le_at(out, offset, qv.get_count())
}

fn write_string_at(out: &mut [u8], offset: &mut usize, value: &str) -> Option<()> {
    let bytes = value.as_bytes();
    if bytes.len() > u16::MAX as usize {
        return None;
    }
    write_u16_le_at(out, offset, bytes.len() as u16)?;
    let end = (*offset).checked_add(bytes.len())?;
    out.get_mut(*offset..end)?.copy_from_slice(bytes);
    *offset = end;
    Some(())
}

fn read_qv(raw: &[u8], offset: &mut usize) -> Option<QuantizedValue> {
    if raw.len() < *offset + 20 {
        return None;
    }
    let tick_i64 = i64::from_le_bytes(raw[*offset..*offset + 8].try_into().ok()?);
    *offset += 8;
    let tick_exp = i32::from_le_bytes(raw[*offset..*offset + 4].try_into().ok()?);
    *offset += 4;
    let count = i64::from_le_bytes(raw[*offset..*offset + 8].try_into().ok()?);
    *offset += 8;
    Some(QuantizedValue::from_parts(tick_i64, tick_exp, count))
}

fn trade_request_bytes_with_params<F>(
    req_type: TradeRequestType,
    create_time: i64,
    client_order_id: i64,
    params_len: usize,
    write_params: F,
) -> Option<Bytes>
where
    F: FnOnce(&mut BytesMut) -> Option<()>,
{
    let params_length = u32::try_from(params_len).ok()?;
    let mut buf = BytesMut::with_capacity(TRADE_REQ_HEADER_LEN + params_len);
    buf.put_u32_le(req_type as u32);
    buf.put_u32_le(params_length);
    buf.put_i64_le(create_time);
    buf.put_i64_le(client_order_id);
    write_params(&mut buf)?;
    debug_assert_eq!(buf.len(), TRADE_REQ_HEADER_LEN + params_len);
    Some(buf.freeze())
}

fn trade_request_bytes_from_header(header: &TradeRequestHeader, params: &Bytes) -> Bytes {
    let mut buf = BytesMut::with_capacity(TRADE_REQ_HEADER_LEN + params.len());
    buf.put_u32_le(header.msg_type);
    buf.put_u32_le(params.len() as u32);
    buf.put_i64_le(header.create_time);
    buf.put_i64_le(header.client_order_id);
    buf.put_slice(params);
    buf.freeze()
}

fn write_string(buf: &mut BytesMut, value: &str) -> Option<()> {
    let bytes = value.as_bytes();
    if bytes.len() > u16::MAX as usize {
        return None;
    }
    buf.put_u16_le(bytes.len() as u16);
    buf.put_slice(bytes);
    Some(())
}

fn read_str<'a>(raw: &'a [u8], offset: &mut usize) -> Option<&'a str> {
    if raw.len() < *offset + 2 {
        return None;
    }
    let len = u16::from_le_bytes(raw[*offset..*offset + 2].try_into().ok()?) as usize;
    *offset += 2;
    if raw.len() < *offset + len {
        return None;
    }
    let value = std::str::from_utf8(&raw[*offset..*offset + len]).ok()?;
    *offset += len;
    Some(value)
}

fn write_optional_string(buf: &mut BytesMut, value: Option<&str>) -> Option<()> {
    match value {
        Some(value) => {
            buf.put_u8(1);
            write_string(buf, value)
        }
        None => {
            buf.put_u8(0);
            Some(())
        }
    }
}

fn read_optional_str<'a>(raw: &'a [u8], offset: &mut usize) -> Option<Option<&'a str>> {
    if raw.len() < *offset + 1 {
        return None;
    }
    let present = raw[*offset] != 0;
    *offset += 1;
    if present {
        read_str(raw, offset).map(Some)
    } else {
        Some(None)
    }
}

// 币安UM设置杠杆请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceUMSetLeverageRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 包含 symbol=...&leverage=... （其余由引擎补齐并签名）
}

impl BinanceUMSetLeverageRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceUMSetLeverage as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }
}

// 币安UM合约下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceNewUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceNewUMOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceNewUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceNewOrderParams> {
        BinanceNewOrderParams::from_bytes(&self.params)
    }
}

// 币安UM WebSocket 下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceWsNewUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceWsNewUMOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceWsNewUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceNewOrderParams> {
        BinanceNewOrderParams::from_bytes(&self.params)
    }
}

// 币安现货(标准账户) WebSocket 下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceWsNewMarginOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BinanceMarginBorrow {
    None = 0,
    AutoBorrow = 1,
    KeepOnCancel = 2,
}

impl BinanceMarginBorrow {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::None),
            1 => Some(Self::AutoBorrow),
            2 => Some(Self::KeepOnCancel),
            _ => None,
        }
    }

    pub fn auto_borrows(self) -> bool {
        self != Self::None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceNewOrderParams {
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub quote_order_qty_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
    pub margin_borrow: BinanceMarginBorrow,
    pub ws_response_full: bool,
    pub ws_um_response_result: bool,
    pub ws_margin_limit_maker: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinanceNewOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub quote_order_qty_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
    pub margin_borrow: BinanceMarginBorrow,
    pub ws_response_full: bool,
    pub ws_um_response_result: bool,
    pub ws_margin_limit_maker: bool,
}

impl BinanceNewOrderParams {
    const FIXED_LEN: usize = 1 + 1 + 20 + 20 + 20 + 1 + 1 + 1 + 1 + 1 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_u8(self.side.to_u8());
        buf.put_u8(self.order_type.to_u8());
        write_qv(&mut buf, self.quantity_qv);
        write_qv(&mut buf, self.quote_order_qty_qv);
        write_qv(&mut buf, self.price_qv);
        buf.put_u8(self.reduce_only as u8);
        buf.put_u8(self.margin_borrow as u8);
        buf.put_u8(self.ws_response_full as u8);
        buf.put_u8(self.ws_um_response_result as u8);
        buf.put_u8(self.ws_margin_limit_maker as u8);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = BinanceNewOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            symbol: params.symbol.to_string(),
            side: params.side,
            order_type: params.order_type,
            quantity_qv: params.quantity_qv,
            quote_order_qty_qv: params.quote_order_qty_qv,
            price_qv: params.price_qv,
            reduce_only: params.reduce_only,
            margin_borrow: params.margin_borrow,
            ws_response_full: params.ws_response_full,
            ws_um_response_result: params.ws_um_response_result,
            ws_margin_limit_maker: params.ws_margin_limit_maker,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        margin_borrow: BinanceMarginBorrow,
        ws_response_full: bool,
        ws_um_response_result: bool,
        ws_margin_limit_maker: bool,
    ) -> Option<Bytes> {
        Self::request_bytes_from_parts_with_quote_order_qty(
            req_type,
            create_time,
            client_order_id,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
            margin_borrow,
            ws_response_full,
            ws_um_response_result,
            ws_margin_limit_maker,
            QuantizedValue::zero(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn request_bytes_from_parts_with_quote_order_qty(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        margin_borrow: BinanceMarginBorrow,
        ws_response_full: bool,
        ws_um_response_result: bool,
        ws_margin_limit_maker: bool,
        quote_order_qty_qv: QuantizedValue,
    ) -> Option<Bytes> {
        Self::prepared_request_from_parts_with_quote_order_qty(
            req_type,
            create_time,
            client_order_id,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
            margin_borrow,
            ws_response_full,
            ws_um_response_result,
            ws_margin_limit_maker,
            quote_order_qty_qv,
        )
        .map(|request| request.to_bytes())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepared_request_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        margin_borrow: BinanceMarginBorrow,
        ws_response_full: bool,
        ws_um_response_result: bool,
        ws_margin_limit_maker: bool,
    ) -> Option<PreparedTradeRequest> {
        Self::prepared_request_from_parts_with_quote_order_qty(
            req_type,
            create_time,
            client_order_id,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
            margin_borrow,
            ws_response_full,
            ws_um_response_result,
            ws_margin_limit_maker,
            QuantizedValue::zero(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepared_request_from_parts_with_quote_order_qty(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        margin_borrow: BinanceMarginBorrow,
        ws_response_full: bool,
        ws_um_response_result: bool,
        ws_margin_limit_maker: bool,
        quote_order_qty_qv: QuantizedValue,
    ) -> Option<PreparedTradeRequest> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len();
        PreparedTradeRequest::with_params(
            req_type,
            create_time,
            client_order_id,
            params_len,
            |out| {
                let mut offset = 0usize;
                write_u8_at(out, &mut offset, side.to_u8())?;
                write_u8_at(out, &mut offset, order_type.to_u8())?;
                write_qv_at(out, &mut offset, quantity_qv)?;
                write_qv_at(out, &mut offset, quote_order_qty_qv)?;
                write_qv_at(out, &mut offset, price_qv)?;
                write_u8_at(out, &mut offset, reduce_only as u8)?;
                write_u8_at(out, &mut offset, margin_borrow as u8)?;
                write_u8_at(out, &mut offset, ws_response_full as u8)?;
                write_u8_at(out, &mut offset, ws_um_response_result as u8)?;
                write_u8_at(out, &mut offset, ws_margin_limit_maker as u8)?;
                write_string_at(out, &mut offset, symbol)?;
                (offset == params_len).then_some(())
            },
        )
    }

    pub fn to_query_string(&self, req_type: TradeRequestType, client_order_id: i64) -> String {
        let is_margin = matches!(
            req_type,
            TradeRequestType::BinanceNewMarginOrder | TradeRequestType::BinanceWsNewMarginOrder
        );
        let is_ws_margin = req_type == TradeRequestType::BinanceWsNewMarginOrder;
        let is_ws_um = req_type == TradeRequestType::BinanceWsNewUMOrder;
        let order_type = if is_ws_margin && self.ws_margin_limit_maker && self.order_type.is_limit()
        {
            "LIMIT_MAKER"
        } else {
            self.order_type.as_str()
        };

        let quantity = self.quantity_qv.decimal_string();
        let price = self
            .order_type
            .is_limit()
            .then(|| self.price_qv.decimal_string());
        let mut params = String::with_capacity(
            self.symbol.len() + quantity.len() + price.as_ref().map_or(0, String::len) + 128,
        );
        write!(
            &mut params,
            "symbol={}&side={}&type={}&quantity={}",
            self.symbol,
            self.side.as_str(),
            order_type,
            quantity
        )
        .expect("write to String cannot fail");
        if !is_margin {
            write!(&mut params, "&reduceOnly={}", self.reduce_only)
                .expect("write to String cannot fail");
        }
        write!(&mut params, "&newClientOrderId={client_order_id}")
            .expect("write to String cannot fail");
        if self.ws_response_full {
            params.push_str("&newOrderRespType=FULL");
        } else if is_ws_um && self.ws_um_response_result {
            params.push_str("&newOrderRespType=RESULT");
        }
        if is_margin && self.margin_borrow.auto_borrows() {
            params.push_str("&sideEffectType=MARGIN_BUY");
            if !is_ws_margin && self.margin_borrow == BinanceMarginBorrow::KeepOnCancel {
                params.push_str("&autoRepayAtCancel=false");
            }
        }
        if self.order_type.is_limit() {
            if is_margin {
                if !is_ws_margin {
                    params.push_str("&timeInForce=GTC");
                }
            } else {
                params.push_str("&timeInForce=GTX");
            }
            write!(
                &mut params,
                "&price={}",
                price.expect("limit order price should be pre-rendered")
            )
            .expect("write to String cannot fail");
        }
        params
    }
}

impl<'a> BinanceNewOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        if raw.len() < 2 {
            return None;
        }
        let side = Side::from_u8(raw[offset])?;
        offset += 1;
        let order_type = OrderType::from_u8(raw[offset])?;
        offset += 1;
        let quantity_qv = read_qv(raw, &mut offset)?;
        let quote_order_qty_qv = read_qv(raw, &mut offset)?;
        let price_qv = read_qv(raw, &mut offset)?;
        if raw.len() < offset + 5 {
            return None;
        }
        let reduce_only = raw[offset] != 0;
        offset += 1;
        let margin_borrow = BinanceMarginBorrow::from_u8(raw[offset])?;
        offset += 1;
        let ws_response_full = raw[offset] != 0;
        offset += 1;
        let ws_um_response_result = raw[offset] != 0;
        offset += 1;
        let ws_margin_limit_maker = raw[offset] != 0;
        offset += 1;
        let symbol = read_str(raw, &mut offset)?;
        Some(Self {
            symbol,
            side,
            order_type,
            quantity_qv,
            quote_order_qty_qv,
            price_qv,
            reduce_only,
            margin_borrow,
            ws_response_full,
            ws_um_response_result,
            ws_margin_limit_maker,
        })
    }
}

impl BinanceWsNewMarginOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceWsNewMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceNewOrderParams> {
        BinanceNewOrderParams::from_bytes(&self.params)
    }
}

fn binance_std_transfer_request_bytes(header: &TradeRequestHeader, params: &Bytes) -> Bytes {
    let total_size = 4 + 4 + 8 + 8 + params.len();
    let mut buf = BytesMut::with_capacity(total_size);
    buf.put_u32_le(header.msg_type);
    buf.put_u32_le(header.params_length);
    buf.put_i64_le(header.create_time);
    buf.put_i64_le(header.client_order_id);
    buf.put(params.clone());
    buf.freeze()
}

// 币安标准账户现货转UM合约请求。方向由 req_type 固定，params 只允许包含 asset/amount。
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceStdMainToUmTransferRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceStdMainToUmTransferRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceStdMainToUmTransfer as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        binance_std_transfer_request_bytes(&self.header, &self.params)
    }
}

// 币安标准账户UM合约转现货请求。方向由 req_type 固定，params 只允许包含 asset/amount。
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceStdUmToMainTransferRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceStdUmToMainTransferRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceStdUmToMainTransfer as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        binance_std_transfer_request_bytes(&self.header, &self.params)
    }
}

// 币安UM条件单下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceNewUMConditionalOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceNewUMConditionalOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceNewUMConditionalOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }
}

// 币安现货杠杆下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceNewMarginOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceNewMarginOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceNewMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceNewOrderParams> {
        BinanceNewOrderParams::from_bytes(&self.params)
    }
}

// 币安UM合约撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceCancelUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceCancelUMOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceCancelUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceCancelOrderParams> {
        BinanceCancelOrderParams::from_bytes(&self.params)
    }
}

// 币安UM WebSocket 撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceWsCancelUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

// 币安现货(标准账户) WebSocket 撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceWsCancelMarginOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceCancelOrderParams {
    pub symbol: String,
    pub orig_client_order_id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinanceCancelOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub orig_client_order_id: i64,
}

impl BinanceCancelOrderParams {
    const FIXED_LEN: usize = 8 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_i64_le(self.orig_client_order_id);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = BinanceCancelOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            symbol: params.symbol.to_string(),
            orig_client_order_id: params.orig_client_order_id,
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        orig_client_order_id: i64,
    ) -> Option<Bytes> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len();
        trade_request_bytes_with_params(req_type, create_time, client_order_id, params_len, |buf| {
            buf.put_i64_le(orig_client_order_id);
            write_string(buf, symbol)
        })
    }

    pub fn to_query_string(&self) -> String {
        format!(
            "symbol={}&origClientOrderId={}",
            self.symbol, self.orig_client_order_id
        )
    }
}

impl<'a> BinanceCancelOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        if raw.len() < 8 {
            return None;
        }
        let mut offset = 0usize;
        let orig_client_order_id = i64::from_le_bytes(raw[offset..offset + 8].try_into().ok()?);
        offset += 8;
        let symbol = read_str(raw, &mut offset)?;
        Some(Self {
            symbol,
            orig_client_order_id,
        })
    }
}

impl BinanceWsCancelMarginOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceWsCancelMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceCancelOrderParams> {
        BinanceCancelOrderParams::from_bytes(&self.params)
    }
}

impl BinanceWsCancelUMOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceWsCancelUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceCancelOrderParams> {
        BinanceCancelOrderParams::from_bytes(&self.params)
    }
}

// 币安UM合约撤销全部订单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceCancelAllUMOrdersRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceCancelAllUMOrdersRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceCancelAllUMOrders as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }
}

// 币安UM条件单撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceCancelUMConditionalOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceCancelUMConditionalOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceCancelUMConditionalOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }
}

// 币安UM条件单撤销全部订单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceCancelAllUMConditionalOrdersRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceCancelAllUMConditionalOrdersRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceCancelAllUMConditionalOrders as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }
}

// 币安杠杆账户撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceCancelMarginOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // 额外的请求参数（JSON或其他格式）
}

impl BinanceCancelMarginOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BinanceCancelMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };

        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();

        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());

        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BinanceCancelOrderParams> {
        BinanceCancelOrderParams::from_bytes(&self.params)
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinancePriceMatch {
    None = 0,
    Opponent = 1,
    Opponent5 = 2,
    Opponent10 = 3,
    Opponent20 = 4,
    Queue = 5,
    Queue5 = 6,
    Queue10 = 7,
    Queue20 = 8,
}

impl BinancePriceMatch {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::None),
            1 => Some(Self::Opponent),
            2 => Some(Self::Opponent5),
            3 => Some(Self::Opponent10),
            4 => Some(Self::Opponent20),
            5 => Some(Self::Queue),
            6 => Some(Self::Queue5),
            7 => Some(Self::Queue10),
            8 => Some(Self::Queue20),
            _ => None,
        }
    }

    pub fn as_str(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Opponent => Some("OPPONENT"),
            Self::Opponent5 => Some("OPPONENT_5"),
            Self::Opponent10 => Some("OPPONENT_10"),
            Self::Opponent20 => Some("OPPONENT_20"),
            Self::Queue => Some("QUEUE"),
            Self::Queue5 => Some("QUEUE_5"),
            Self::Queue10 => Some("QUEUE_10"),
            Self::Queue20 => Some("QUEUE_20"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceModifyOrderParams {
    pub symbol: String,
    pub side: Side,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub price_match: BinancePriceMatch,
    pub order_id: i64,
    pub orig_client_order_id: i64,
    pub modify_id: Option<i64>,
    /// Internal correlation id used to fan out batch acknowledgements; never sent to Binance.
    pub response_client_order_id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinanceModifyOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub side: Side,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub price_match: BinancePriceMatch,
    pub order_id: i64,
    pub orig_client_order_id: i64,
    pub modify_id: Option<i64>,
    pub response_client_order_id: i64,
}

impl BinanceModifyOrderParams {
    const FIXED_LEN: usize = 1 + 20 + 20 + 1 + 8 + 8 + 1 + 8 + 8 + 2;

    pub fn with_price(
        symbol: impl Into<String>,
        side: Side,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        order_id: i64,
        orig_client_order_id: i64,
        modify_id: Option<i64>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            quantity_qv,
            price_qv,
            price_match: BinancePriceMatch::None,
            order_id,
            orig_client_order_id,
            modify_id,
            response_client_order_id: orig_client_order_id,
        }
    }

    /// Build a maker-side best-price modify: BUY -> bid0, SELL -> ask0.
    pub fn at_best_price(
        symbol: impl Into<String>,
        side: Side,
        quantity_qv: QuantizedValue,
        order_id: i64,
        orig_client_order_id: i64,
        modify_id: Option<i64>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            quantity_qv,
            price_qv: QuantizedValue::zero(),
            price_match: BinancePriceMatch::Queue,
            order_id,
            orig_client_order_id,
            modify_id,
            response_client_order_id: orig_client_order_id,
        }
    }

    pub fn is_valid(&self) -> bool {
        let quantity = self.quantity_qv.get_val();
        let price = self.price_qv.get_val();
        !self.symbol.is_empty()
            && quantity.is_finite()
            && quantity > 0.0
            && (self.order_id > 0 || self.orig_client_order_id > 0)
            && self.response_client_order_id >= 0
            && match self.price_match {
                BinancePriceMatch::None => price.is_finite() && price > 0.0,
                _ => self.price_qv.is_zero(),
            }
    }

    pub fn to_bytes(&self) -> Option<Bytes> {
        if !self.is_valid() {
            return None;
        }
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_u8(self.side.to_u8());
        write_qv(&mut buf, self.quantity_qv);
        write_qv(&mut buf, self.price_qv);
        buf.put_u8(self.price_match as u8);
        buf.put_i64_le(self.order_id);
        buf.put_i64_le(self.orig_client_order_id);
        buf.put_u8(self.modify_id.is_some() as u8);
        buf.put_i64_le(self.modify_id.unwrap_or(0));
        buf.put_i64_le(self.response_client_order_id);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = BinanceModifyOrderParamsRef::from_bytes(raw)?;
        let params = Self {
            symbol: params.symbol.to_string(),
            side: params.side,
            quantity_qv: params.quantity_qv,
            price_qv: params.price_qv,
            price_match: params.price_match,
            order_id: params.order_id,
            orig_client_order_id: params.orig_client_order_id,
            modify_id: params.modify_id,
            response_client_order_id: params.response_client_order_id,
        };
        params.is_valid().then_some(params)
    }

    fn is_single_request_type(req_type: TradeRequestType) -> bool {
        matches!(
            req_type,
            TradeRequestType::BinanceModifyUMOrder
                | TradeRequestType::BinanceStdModifyUMOrder
                | TradeRequestType::BinanceWsModifyUMOrder
                | TradeRequestType::BinanceModifyCmOrder
                | TradeRequestType::BinancePmModifyCmOrder
        )
    }

    pub fn request_bytes(
        &self,
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
    ) -> Option<Bytes> {
        if !Self::is_single_request_type(req_type) {
            return None;
        }
        let params = self.to_bytes()?;
        trade_request_bytes_with_params(
            req_type,
            create_time,
            client_order_id,
            params.len(),
            |buf| {
                buf.put_slice(&params);
                Some(())
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn best_price_request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        quantity_qv: QuantizedValue,
        order_id: i64,
        orig_client_order_id: i64,
        modify_id: Option<i64>,
    ) -> Option<Bytes> {
        Self::at_best_price(
            symbol,
            side,
            quantity_qv,
            order_id,
            orig_client_order_id,
            modify_id,
        )
        .request_bytes(req_type, create_time, client_order_id)
    }
}

impl<'a> BinanceModifyOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        let side = Side::from_u8(*raw.get(offset)?)?;
        offset += 1;
        let quantity_qv = read_qv(raw, &mut offset)?;
        let price_qv = read_qv(raw, &mut offset)?;
        let price_match = BinancePriceMatch::from_u8(*raw.get(offset)?)?;
        offset += 1;
        let order_id = i64::from_le_bytes(raw.get(offset..offset + 8)?.try_into().ok()?);
        offset += 8;
        let orig_client_order_id =
            i64::from_le_bytes(raw.get(offset..offset + 8)?.try_into().ok()?);
        offset += 8;
        let modify_id_present = *raw.get(offset)?;
        if modify_id_present > 1 {
            return None;
        }
        offset += 1;
        let modify_id_value = i64::from_le_bytes(raw.get(offset..offset + 8)?.try_into().ok()?);
        offset += 8;
        let modify_id = (modify_id_present == 1).then_some(modify_id_value);
        let response_client_order_id =
            i64::from_le_bytes(raw.get(offset..offset + 8)?.try_into().ok()?);
        offset += 8;
        let symbol = read_str(raw, &mut offset)?;
        (offset == raw.len()).then_some(Self {
            symbol,
            side,
            quantity_qv,
            price_qv,
            price_match,
            order_id,
            orig_client_order_id,
            modify_id,
            response_client_order_id,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceBatchModifyOrdersParams {
    pub orders: Vec<BinanceModifyOrderParams>,
}

impl BinanceBatchModifyOrdersParams {
    pub const MAX_ORDERS: usize = 5;

    pub fn to_bytes(&self) -> Option<Bytes> {
        if self.orders.is_empty() || self.orders.len() > Self::MAX_ORDERS {
            return None;
        }
        if self
            .orders
            .iter()
            .any(|order| order.response_client_order_id <= 0)
        {
            return None;
        }
        let mut response_ids = self
            .orders
            .iter()
            .map(|order| order.response_client_order_id)
            .collect::<Vec<_>>();
        response_ids.sort_unstable();
        if response_ids.windows(2).any(|ids| ids[0] == ids[1]) {
            return None;
        }
        let encoded = self
            .orders
            .iter()
            .map(BinanceModifyOrderParams::to_bytes)
            .collect::<Option<Vec<_>>>()?;
        let total_len = encoded.iter().try_fold(1usize, |total, params| {
            total.checked_add(2)?.checked_add(params.len())
        })?;
        if total_len > TRADE_REQ_PARAMS_CAP {
            return None;
        }
        let mut buf = BytesMut::with_capacity(total_len);
        buf.put_u8(encoded.len() as u8);
        for params in encoded {
            let len = u16::try_from(params.len()).ok()?;
            buf.put_u16_le(len);
            buf.put_slice(&params);
        }
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let count = usize::from(*raw.first()?);
        if count == 0 || count > Self::MAX_ORDERS {
            return None;
        }
        let mut offset = 1usize;
        let mut orders = Vec::with_capacity(count);
        for _ in 0..count {
            let len = u16::from_le_bytes(raw.get(offset..offset + 2)?.try_into().ok()?) as usize;
            offset += 2;
            let end = offset.checked_add(len)?;
            orders.push(BinanceModifyOrderParams::from_bytes(raw.get(offset..end)?)?);
            offset = end;
        }
        (offset == raw.len()).then_some(Self { orders })
    }

    pub fn request_bytes(&self, create_time: i64, client_order_id: i64) -> Option<Bytes> {
        let params = self.to_bytes()?;
        trade_request_bytes_with_params(
            TradeRequestType::BinanceStdBatchModifyUMOrders,
            create_time,
            client_order_id,
            params.len(),
            |buf| {
                buf.put_slice(&params);
                Some(())
            },
        )
    }
}

// Binance Portfolio Margin UM single-order modify request.
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceModifyUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceModifyUMOrderRequest {
    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceModifyOrderParams,
    ) -> Option<Self> {
        let params = params.to_bytes()?;
        Some(Self {
            header: TradeRequestHeader {
                msg_type: TradeRequestType::BinanceModifyUMOrder as u32,
                params_length: params.len() as u32,
                create_time,
                client_order_id,
            },
            params,
        })
    }

    pub fn to_bytes(&self) -> Bytes {
        trade_request_bytes_from_header(&self.header, &self.params)
    }

    pub fn params_struct(&self) -> Option<BinanceModifyOrderParams> {
        BinanceModifyOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceStdModifyUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceStdModifyUMOrderRequest {
    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceModifyOrderParams,
    ) -> Option<Self> {
        let params = params.to_bytes()?;
        Some(Self {
            header: TradeRequestHeader {
                msg_type: TradeRequestType::BinanceStdModifyUMOrder as u32,
                params_length: params.len() as u32,
                create_time,
                client_order_id,
            },
            params,
        })
    }

    pub fn to_bytes(&self) -> Bytes {
        trade_request_bytes_from_header(&self.header, &self.params)
    }

    pub fn params_struct(&self) -> Option<BinanceModifyOrderParams> {
        BinanceModifyOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceWsModifyUMOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceWsModifyUMOrderRequest {
    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceModifyOrderParams,
    ) -> Option<Self> {
        let params = params.to_bytes()?;
        Some(Self {
            header: TradeRequestHeader {
                msg_type: TradeRequestType::BinanceWsModifyUMOrder as u32,
                params_length: params.len() as u32,
                create_time,
                client_order_id,
            },
            params,
        })
    }

    pub fn to_bytes(&self) -> Bytes {
        trade_request_bytes_from_header(&self.header, &self.params)
    }

    pub fn params_struct(&self) -> Option<BinanceModifyOrderParams> {
        BinanceModifyOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BinanceStdBatchModifyUMOrdersRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BinanceStdBatchModifyUMOrdersRequest {
    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BinanceBatchModifyOrdersParams,
    ) -> Option<Self> {
        let params = params.to_bytes()?;
        Some(Self {
            header: TradeRequestHeader {
                msg_type: TradeRequestType::BinanceStdBatchModifyUMOrders as u32,
                params_length: params.len() as u32,
                create_time,
                client_order_id,
            },
            params,
        })
    }

    pub fn to_bytes(&self) -> Bytes {
        trade_request_bytes_from_header(&self.header, &self.params)
    }

    pub fn params_struct(&self) -> Option<BinanceBatchModifyOrdersParams> {
        BinanceBatchModifyOrdersParams::from_bytes(&self.params)
    }
}

// Gate 统一账户下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct GateUnifiedNewOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // JSON 参数（req_param）
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateNewOrderParams {
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
    pub auto_borrow_repay: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateNewOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
    pub auto_borrow_repay: bool,
}

impl GateNewOrderParams {
    const FIXED_LEN: usize = 1 + 1 + 20 + 20 + 1 + 1 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_u8(self.side.to_u8());
        buf.put_u8(self.order_type.to_u8());
        write_qv(&mut buf, self.quantity_qv);
        write_qv(&mut buf, self.price_qv);
        buf.put_u8(self.reduce_only as u8);
        buf.put_u8(self.auto_borrow_repay as u8);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = GateNewOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            symbol: params.symbol.to_string(),
            side: params.side,
            order_type: params.order_type,
            quantity_qv: params.quantity_qv,
            price_qv: params.price_qv,
            reduce_only: params.reduce_only,
            auto_borrow_repay: params.auto_borrow_repay,
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        auto_borrow_repay: bool,
    ) -> Option<Bytes> {
        Self::prepared_request_from_parts(
            req_type,
            create_time,
            client_order_id,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
            auto_borrow_repay,
        )
        .map(|request| request.to_bytes())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepared_request_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
        auto_borrow_repay: bool,
    ) -> Option<PreparedTradeRequest> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len();
        PreparedTradeRequest::with_params(
            req_type,
            create_time,
            client_order_id,
            params_len,
            |out| {
                let mut offset = 0usize;
                write_u8_at(out, &mut offset, side.to_u8())?;
                write_u8_at(out, &mut offset, order_type.to_u8())?;
                write_qv_at(out, &mut offset, quantity_qv)?;
                write_qv_at(out, &mut offset, price_qv)?;
                write_u8_at(out, &mut offset, reduce_only as u8)?;
                write_u8_at(out, &mut offset, auto_borrow_repay as u8)?;
                write_string_at(out, &mut offset, symbol)?;
                (offset == params_len).then_some(())
            },
        )
    }
}

impl<'a> GateNewOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        if raw.len() < 2 {
            return None;
        }
        let side = Side::from_u8(raw[offset])?;
        offset += 1;
        let order_type = OrderType::from_u8(raw[offset])?;
        offset += 1;
        let quantity_qv = read_qv(raw, &mut offset)?;
        let price_qv = read_qv(raw, &mut offset)?;
        if raw.len() < offset + 2 {
            return None;
        }
        let reduce_only = raw[offset] != 0;
        offset += 1;
        let auto_borrow_repay = raw[offset] != 0;
        offset += 1;
        let symbol = read_str(raw, &mut offset)?;
        Some(Self {
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
            auto_borrow_repay,
        })
    }
}

impl GateUnifiedNewOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::GateUnifiedNewOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: GateNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<GateNewOrderParams> {
        GateNewOrderParams::from_bytes(&self.params)
    }
}

// Gate 统一账户撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct GateUnifiedCancelOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // JSON 参数（req_param）
}

/// Price-only amendment. The venue retains the original side, cumulative fills,
/// remaining quantity and time in force. The header holds the original client ID.
#[derive(Debug, Clone, Copy)]
pub struct FuturesReprice<'a> {
    pub symbol: &'a str,
    pub order_id: i64,
    pub price: QuantizedValue,
}

impl<'a> FuturesReprice<'a> {
    fn valid(&self, req: TradeRequestType, client_id: i64) -> bool {
        let (tick, exp) = self.price.get_tick_parts();
        let valid_market = match req {
            TradeRequestType::GateFuturesModifyOrder => {
                self.order_id > 0 && self.symbol.ends_with("_USDT")
            }
            TradeRequestType::BitgetModifyUMOrder => {
                self.order_id >= 0 && self.symbol.ends_with("USDT")
            }
            _ => false,
        };
        valid_market
            && client_id > 0
            && self.symbol.len() > 4
            && tick > 0
            && self.price.get_count() > 0
            && (-18..=18).contains(&exp)
    }

    pub fn request_bytes(
        &self,
        req: TradeRequestType,
        now_us: i64,
        client_id: i64,
    ) -> Option<Bytes> {
        let len = 2 + self.symbol.len() + 8 + 20;
        if !self.valid(req, client_id) || len > TRADE_REQ_PARAMS_CAP {
            return None;
        }
        trade_request_bytes_with_params(req, now_us, client_id, len, |buf| {
            write_string(buf, self.symbol)?;
            buf.put_i64_le(self.order_id);
            write_qv(buf, self.price);
            Some(())
        })
    }

    pub fn parse(msg: &'a TradeRequestMsg) -> Option<Self> {
        let raw = &msg.params;
        let mut offset = 0;
        let symbol = read_str(raw, &mut offset)?;
        let order_id = i64::from_le_bytes(raw.get(offset..offset + 8)?.try_into().ok()?);
        offset += 8;
        let price = read_qv(raw, &mut offset)?;
        let params = Self {
            symbol,
            order_id,
            price,
        };
        (offset == raw.len() && params.valid(msg.req_type, msg.client_order_id)).then_some(params)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateCancelOrderParams {
    pub symbol: String,
    pub order_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateCancelOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub order_id: &'a str,
}

impl GateCancelOrderParams {
    const FIXED_LEN: usize = 2 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf =
            BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len() + self.order_id.len());
        write_string(&mut buf, &self.symbol)?;
        write_string(&mut buf, &self.order_id)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = GateCancelOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            symbol: params.symbol.to_string(),
            order_id: params.order_id.to_string(),
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        order_id: &str,
    ) -> Option<Bytes> {
        if symbol.len() > u16::MAX as usize || order_id.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len() + order_id.len();
        trade_request_bytes_with_params(req_type, create_time, client_order_id, params_len, |buf| {
            write_string(buf, symbol)?;
            write_string(buf, order_id)
        })
    }
}

impl<'a> GateCancelOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        let symbol = read_str(raw, &mut offset)?;
        let order_id = read_str(raw, &mut offset)?;
        Some(Self { symbol, order_id })
    }
}

impl GateUnifiedCancelOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::GateUnifiedCancelOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: GateCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<GateCancelOrderParams> {
        GateCancelOrderParams::from_bytes(&self.params)
    }
}

// Gate U 本位合约下单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct GateFuturesNewOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // JSON 参数（req_param）
}

impl GateFuturesNewOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::GateFuturesNewOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: GateNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<GateNewOrderParams> {
        GateNewOrderParams::from_bytes(&self.params)
    }
}

// Gate U 本位合约撤单请求
#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct GateFuturesCancelOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes, // JSON 参数（req_param）
}

impl GateFuturesCancelOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::GateFuturesCancelOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: GateCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<GateCancelOrderParams> {
        GateCancelOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BitgetMarginNewOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitgetNewOrderParams {
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitgetNewOrderParamsRef<'a> {
    pub symbol: &'a str,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
}

impl BitgetNewOrderParams {
    const FIXED_LEN: usize = 1 + 1 + 20 + 20 + 1 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_u8(self.side.to_u8());
        buf.put_u8(self.order_type.to_u8());
        write_qv(&mut buf, self.quantity_qv);
        write_qv(&mut buf, self.price_qv);
        buf.put_u8(self.reduce_only as u8);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = BitgetNewOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            symbol: params.symbol.to_string(),
            side: params.side,
            order_type: params.order_type,
            quantity_qv: params.quantity_qv,
            price_qv: params.price_qv,
            reduce_only: params.reduce_only,
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
    ) -> Option<Bytes> {
        Self::prepared_request_from_parts(
            req_type,
            create_time,
            client_order_id,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
        )
        .map(|request| request.to_bytes())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepared_request_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
    ) -> Option<PreparedTradeRequest> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len();
        PreparedTradeRequest::with_params(
            req_type,
            create_time,
            client_order_id,
            params_len,
            |out| {
                let mut offset = 0usize;
                write_u8_at(out, &mut offset, side.to_u8())?;
                write_u8_at(out, &mut offset, order_type.to_u8())?;
                write_qv_at(out, &mut offset, quantity_qv)?;
                write_qv_at(out, &mut offset, price_qv)?;
                write_u8_at(out, &mut offset, reduce_only as u8)?;
                write_string_at(out, &mut offset, symbol)?;
                (offset == params_len).then_some(())
            },
        )
    }
}

impl<'a> BitgetNewOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        if raw.len() < 2 {
            return None;
        }
        let side = Side::from_u8(raw[offset])?;
        offset += 1;
        let order_type = OrderType::from_u8(raw[offset])?;
        offset += 1;
        let quantity_qv = read_qv(raw, &mut offset)?;
        let price_qv = read_qv(raw, &mut offset)?;
        if raw.len() < offset + 1 {
            return None;
        }
        let reduce_only = raw[offset] != 0;
        offset += 1;
        let symbol = read_str(raw, &mut offset)?;
        Some(Self {
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
        })
    }
}

impl BitgetMarginNewOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BitgetNewMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BitgetNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BitgetNewOrderParams> {
        BitgetNewOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BitgetUmNewOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BitgetUmNewOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BitgetNewUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BitgetNewOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BitgetNewOrderParams> {
        BitgetNewOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BitgetMarginCancelOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitgetCancelOrderParams {
    pub order_id: Option<String>,
    pub client_order_id: String,
    pub symbol: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitgetCancelOrderParamsRef<'a> {
    pub order_id: Option<&'a str>,
    pub client_order_id: &'a str,
    pub symbol: Option<&'a str>,
}

impl BitgetCancelOrderParams {
    const FIXED_LEN: usize = 1 + 2 + 2 + 1;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(
            Self::FIXED_LEN
                + self.order_id.as_deref().map(str::len).unwrap_or(0)
                + self.client_order_id.len()
                + self.symbol.as_deref().map(str::len).unwrap_or(0),
        );
        write_optional_string(&mut buf, self.order_id.as_deref())?;
        write_string(&mut buf, &self.client_order_id)?;
        write_optional_string(&mut buf, self.symbol.as_deref())?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = BitgetCancelOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            order_id: params.order_id.map(str::to_string),
            client_order_id: params.client_order_id.to_string(),
            symbol: params.symbol.map(str::to_string),
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        order_id: Option<&str>,
        bitget_client_order_id: &str,
        symbol: Option<&str>,
    ) -> Option<Bytes> {
        if order_id.map(str::len).unwrap_or(0) > u16::MAX as usize
            || bitget_client_order_id.len() > u16::MAX as usize
            || symbol.map(str::len).unwrap_or(0) > u16::MAX as usize
        {
            return None;
        }
        let params_len = 1
            + order_id.map(|value| 2 + value.len()).unwrap_or(0)
            + 2
            + bitget_client_order_id.len()
            + 1
            + symbol.map(|value| 2 + value.len()).unwrap_or(0);
        trade_request_bytes_with_params(req_type, create_time, client_order_id, params_len, |buf| {
            write_optional_string(buf, order_id)?;
            write_string(buf, bitget_client_order_id)?;
            write_optional_string(buf, symbol)
        })
    }
}

impl<'a> BitgetCancelOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        let order_id = read_optional_str(raw, &mut offset)?;
        let client_order_id = read_str(raw, &mut offset)?;
        let symbol = if offset < raw.len() {
            read_optional_str(raw, &mut offset)?
        } else {
            None
        };
        Some(Self {
            order_id,
            client_order_id,
            symbol,
        })
    }
}

impl BitgetMarginCancelOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BitgetCancelMarginOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BitgetCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BitgetCancelOrderParams> {
        BitgetCancelOrderParams::from_bytes(&self.params)
    }
}

#[repr(C, align(8))]
#[derive(Debug, Clone)]
pub struct BitgetUmCancelOrderRequest {
    pub header: TradeRequestHeader,
    pub params: Bytes,
}

impl BitgetUmCancelOrderRequest {
    pub fn create(create_time: i64, client_order_id: i64, params: Bytes) -> Self {
        let header = TradeRequestHeader {
            msg_type: TradeRequestType::BitgetCancelUMOrder as u32,
            params_length: params.len() as u32,
            create_time,
            client_order_id,
        };
        Self { header, params }
    }

    pub fn to_bytes(&self) -> Bytes {
        let total_size = 4 + 4 + 8 + 8 + self.params.len();
        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_u32_le(self.header.msg_type);
        buf.put_u32_le(self.header.params_length);
        buf.put_i64_le(self.header.create_time);
        buf.put_i64_le(self.header.client_order_id);
        buf.put(self.params.clone());
        buf.freeze()
    }

    pub fn create_typed(
        create_time: i64,
        client_order_id: i64,
        params: BitgetCancelOrderParams,
    ) -> Option<Self> {
        Some(Self::create(
            create_time,
            client_order_id,
            params.to_bytes()?,
        ))
    }

    pub fn params_struct(&self) -> Option<BitgetCancelOrderParams> {
        BitgetCancelOrderParams::from_bytes(&self.params)
    }
}

/// Compact IPC params for Hyperliquid spot/perpetual orders. Asset IDs are
/// deliberately resolved by trade_engine from current exchange metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperliquidNewOrderParams {
    pub account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HyperliquidNewOrderParamsRef<'a> {
    pub account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
    pub symbol: &'a str,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity_qv: QuantizedValue,
    pub price_qv: QuantizedValue,
    pub reduce_only: bool,
}

impl HyperliquidNewOrderParams {
    const FIXED_LEN: usize = HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN + 1 + 1 + 20 + 20 + 1 + 2;

    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf = BytesMut::with_capacity(Self::FIXED_LEN + self.symbol.len());
        buf.put_slice(&self.account_hash);
        buf.put_u8(self.side.to_u8());
        buf.put_u8(self.order_type.to_u8());
        write_qv(&mut buf, self.quantity_qv);
        write_qv(&mut buf, self.price_qv);
        buf.put_u8(self.reduce_only as u8);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let params = HyperliquidNewOrderParamsRef::from_bytes(raw)?;
        Some(Self {
            account_hash: params.account_hash,
            symbol: params.symbol.to_string(),
            side: params.side,
            order_type: params.order_type,
            quantity_qv: params.quantity_qv,
            price_qv: params.price_qv,
            reduce_only: params.reduce_only,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepared_request_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
    ) -> Option<PreparedTradeRequest> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        let params_len = Self::FIXED_LEN + symbol.len();
        PreparedTradeRequest::with_params(
            req_type,
            create_time,
            client_order_id,
            params_len,
            |out| {
                let mut offset = 0usize;
                let hash_end = offset.checked_add(HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN)?;
                out.get_mut(offset..hash_end)?
                    .copy_from_slice(&account_hash);
                offset = hash_end;
                write_u8_at(out, &mut offset, side.to_u8())?;
                write_u8_at(out, &mut offset, order_type.to_u8())?;
                write_qv_at(out, &mut offset, quantity_qv)?;
                write_qv_at(out, &mut offset, price_qv)?;
                write_u8_at(out, &mut offset, reduce_only as u8)?;
                write_string_at(out, &mut offset, symbol)?;
                (offset == params_len).then_some(())
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity_qv: QuantizedValue,
        price_qv: QuantizedValue,
        reduce_only: bool,
    ) -> Option<Bytes> {
        Self::prepared_request_from_parts(
            req_type,
            create_time,
            client_order_id,
            account_hash,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
        )
        .map(|request| request.to_bytes())
    }
}

impl<'a> HyperliquidNewOrderParamsRef<'a> {
    pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
        let mut offset = 0usize;
        let hash_end = offset.checked_add(HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN)?;
        let account_hash = raw.get(offset..hash_end)?.try_into().ok()?;
        offset = hash_end;
        let side = Side::from_u8(*raw.get(offset)?)?;
        offset += 1;
        let order_type = OrderType::from_u8(*raw.get(offset)?)?;
        offset += 1;
        let quantity_qv = read_qv(raw, &mut offset)?;
        let price_qv = read_qv(raw, &mut offset)?;
        let reduce_only = *raw.get(offset)? != 0;
        offset += 1;
        let symbol = read_str(raw, &mut offset)?;
        if offset != raw.len() {
            return None;
        }
        Some(Self {
            account_hash,
            symbol,
            side,
            order_type,
            quantity_qv,
            price_qv,
            reduce_only,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperliquidCancelOrderParams {
    pub account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
    pub symbol: String,
}

impl HyperliquidCancelOrderParams {
    pub fn to_bytes(&self) -> Option<Bytes> {
        let mut buf =
            BytesMut::with_capacity(HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN + 2 + self.symbol.len());
        buf.put_slice(&self.account_hash);
        write_string(&mut buf, &self.symbol)?;
        Some(buf.freeze())
    }

    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        let mut offset = HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN;
        let account_hash = raw.get(..offset)?.try_into().ok()?;
        let symbol = read_str(raw, &mut offset)?.to_string();
        (offset == raw.len()).then_some(Self {
            account_hash,
            symbol,
        })
    }

    pub fn request_bytes_from_parts(
        req_type: TradeRequestType,
        create_time: i64,
        client_order_id: i64,
        account_hash: [u8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN],
        symbol: &str,
    ) -> Option<Bytes> {
        if symbol.len() > u16::MAX as usize {
            return None;
        }
        trade_request_bytes_with_params(
            req_type,
            create_time,
            client_order_id,
            HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN + 2 + symbol.len(),
            |buf| {
                buf.put_slice(&account_hash);
                write_string(buf, symbol)
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::BinanceMarginBorrow;
    use super::{
        BinanceBatchModifyOrdersParams, BinanceCancelOrderParams, BinanceModifyOrderParams,
        BinanceNewOrderParams, BinancePriceMatch, BitgetCancelOrderParams, BitgetNewOrderParams,
        GateCancelOrderParams, GateFuturesCancelOrderRequest, GateFuturesNewOrderRequest,
        GateNewOrderParams, HyperliquidCancelOrderParams, HyperliquidNewOrderParams,
        PreparedTradeRequest, TradeRequestIpcPayload, TradeRequestMsg, TradeRequestType,
        HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN, TRADE_REQ_PAYLOAD,
    };
    use bytes::Bytes;
    use order_common::{OrderType, Side};
    use signal_common::tick_math::QuantizedValue;
    use std::mem::MaybeUninit;

    fn assert_prepared_matches_legacy(req: &Bytes, prepared: &PreparedTradeRequest) {
        assert_eq!(prepared.to_bytes().as_ref(), req.as_ref());
        let mut slot = MaybeUninit::<TradeRequestIpcPayload>::uninit();
        prepared
            .write_to_uninit_slot(&mut slot)
            .expect("write ipc payload");
        let payload = unsafe { slot.assume_init() };
        assert_eq!(payload.as_request_slice().unwrap(), req.as_ref());
    }

    #[test]
    fn binance_typed_new_order_params_render_query_string() {
        let params = BinanceNewOrderParams {
            symbol: "BTCUSDT".to_string(),
            side: Side::Sell,
            order_type: OrderType::Limit,
            quantity_qv: QuantizedValue::from_parts(1, -3, 300),
            quote_order_qty_qv: QuantizedValue::zero(),
            price_qv: QuantizedValue::from_parts(1, -2, 12345),
            reduce_only: true,
            margin_borrow: BinanceMarginBorrow::None,
            ws_response_full: false,
            ws_um_response_result: true,
            ws_margin_limit_maker: false,
        };

        let query = params.to_query_string(TradeRequestType::BinanceWsNewUMOrder, 42);

        assert!(query.contains("symbol=BTCUSDT"));
        assert!(query.contains("side=SELL"));
        assert!(query.contains("type=LIMIT"));
        assert!(query.contains("quantity=0.300"));
        assert!(query.contains("price=123.45"));
        assert!(query.contains("reduceOnly=true"));
        assert!(query.contains("timeInForce=GTX"));
        assert!(query.contains("newOrderRespType=RESULT"));
        assert!(query.contains("newClientOrderId=42"));
    }

    #[test]
    fn binance_ws_um_market_order_can_request_result_response() {
        let params = BinanceNewOrderParams {
            symbol: "ETHUSDT".to_string(),
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity_qv: QuantizedValue::from_parts(1, -2, 125),
            quote_order_qty_qv: QuantizedValue::zero(),
            price_qv: QuantizedValue::from_parts(1, 0, 0),
            reduce_only: false,
            margin_borrow: BinanceMarginBorrow::None,
            ws_response_full: false,
            ws_um_response_result: true,
            ws_margin_limit_maker: false,
        };

        let query = params.to_query_string(TradeRequestType::BinanceWsNewUMOrder, 43);

        assert!(query.contains("symbol=ETHUSDT"));
        assert!(query.contains("type=MARKET"));
        assert!(query.contains("quantity=1.25"));
        assert!(query.contains("newOrderRespType=RESULT"));
        assert!(!query.contains("timeInForce="));
        assert!(!query.contains("price="));
    }

    #[test]
    fn binance_modify_params_roundtrip_explicit_and_best_price() {
        let explicit = BinanceModifyOrderParams::with_price(
            "BTCUSDT",
            Side::Buy,
            QuantizedValue::from_decimal(0.25).unwrap(),
            QuantizedValue::from_decimal(65000.5).unwrap(),
            9988,
            42,
            Some(7),
        );
        let encoded = explicit.to_bytes().expect("explicit modify params");
        assert_eq!(
            BinanceModifyOrderParams::from_bytes(&encoded),
            Some(explicit)
        );

        let best = BinanceModifyOrderParams::at_best_price(
            "ETHUSDT",
            Side::Sell,
            QuantizedValue::from_decimal(1.5).unwrap(),
            0,
            43,
            Some(0),
        );
        let encoded = best.to_bytes().expect("best-price modify params");
        let decoded = BinanceModifyOrderParams::from_bytes(&encoded).unwrap();
        assert_eq!(decoded.price_match, BinancePriceMatch::Queue);
        assert!(decoded.price_qv.is_zero());
        assert_eq!(decoded.modify_id, Some(0));

        let request = best
            .request_bytes(TradeRequestType::BinanceWsModifyUMOrder, 11, 43)
            .expect("best-price request");
        let parsed = TradeRequestMsg::parse(&request).expect("trade request");
        assert_eq!(parsed.req_type, TradeRequestType::BinanceWsModifyUMOrder);
        assert_eq!(parsed.client_order_id, 43);
    }

    #[test]
    fn binance_modify_rejects_price_and_price_match_together() {
        let mut params = BinanceModifyOrderParams::at_best_price(
            "BTCUSDT",
            Side::Buy,
            QuantizedValue::from_decimal(0.25).unwrap(),
            0,
            42,
            None,
        );
        params.price_qv = QuantizedValue::from_decimal(65000.0).unwrap();
        assert!(params.to_bytes().is_none());
    }

    #[test]
    fn binance_batch_modify_enforces_limit_and_response_correlation() {
        let order = |client_order_id| {
            BinanceModifyOrderParams::at_best_price(
                "BTCUSDT",
                Side::Buy,
                QuantizedValue::from_decimal(0.01).unwrap(),
                0,
                client_order_id,
                None,
            )
        };
        let params = BinanceBatchModifyOrdersParams {
            orders: (1..=5).map(order).collect(),
        };
        let encoded = params.to_bytes().expect("five batch orders");
        assert_eq!(
            BinanceBatchModifyOrdersParams::from_bytes(&encoded),
            Some(params)
        );

        assert!(BinanceBatchModifyOrdersParams {
            orders: (1..=6).map(order).collect(),
        }
        .to_bytes()
        .is_none());

        let mut duplicate = order(1);
        duplicate.orig_client_order_id = 2;
        assert!(BinanceBatchModifyOrdersParams {
            orders: vec![order(1), duplicate],
        }
        .to_bytes()
        .is_none());
    }

    #[test]
    fn trade_request_ipc_payload_tracks_effective_request_len() {
        let req = BinanceNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            11,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_decimal(0.25).unwrap(),
            QuantizedValue::from_decimal(65000.0).unwrap(),
            false,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .expect("request bytes");
        assert!(req.len() < TRADE_REQ_PAYLOAD);

        let mut slot = MaybeUninit::<TradeRequestIpcPayload>::uninit();
        TradeRequestIpcPayload::write_to_uninit_slot(&mut slot, &req).expect("write ipc payload");
        let payload = unsafe { slot.assume_init() };
        let raw = payload.as_request_slice().expect("effective request slice");

        assert_eq!(raw, req.as_ref());
        assert_eq!(
            TradeRequestMsg::parse(raw)
                .expect("trade request")
                .client_order_id,
            42
        );
    }

    #[test]
    fn prepared_binance_request_matches_legacy_bytes_and_ipc_payload() {
        let req = BinanceNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            11,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_decimal(0.25).unwrap(),
            QuantizedValue::from_decimal(65000.0).unwrap(),
            false,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .expect("legacy bytes");
        let prepared = BinanceNewOrderParams::prepared_request_from_parts(
            TradeRequestType::BinanceWsNewUMOrder,
            11,
            42,
            "BTCUSDT",
            Side::Buy,
            OrderType::Limit,
            QuantizedValue::from_decimal(0.25).unwrap(),
            QuantizedValue::from_decimal(65000.0).unwrap(),
            false,
            BinanceMarginBorrow::None,
            false,
            true,
            false,
        )
        .expect("prepared request");

        assert_prepared_matches_legacy(&req, &prepared);
    }

    #[test]
    fn prepared_gate_request_matches_legacy_bytes_and_ipc_payload() {
        let req = GateNewOrderParams::request_bytes_from_parts(
            TradeRequestType::GateFuturesNewOrder,
            12,
            43,
            "SOL_USDT",
            Side::Sell,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -2, 300),
            QuantizedValue::from_parts(1, -3, 88560),
            true,
            false,
        )
        .expect("legacy bytes");
        let prepared = GateNewOrderParams::prepared_request_from_parts(
            TradeRequestType::GateFuturesNewOrder,
            12,
            43,
            "SOL_USDT",
            Side::Sell,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -2, 300),
            QuantizedValue::from_parts(1, -3, 88560),
            true,
            false,
        )
        .expect("prepared request");

        assert_prepared_matches_legacy(&req, &prepared);
    }

    #[test]
    fn prepared_bitget_request_matches_legacy_bytes_and_ipc_payload() {
        let req = BitgetNewOrderParams::request_bytes_from_parts(
            TradeRequestType::BitgetNewUMOrder,
            13,
            44,
            "ETHUSDT",
            Side::Buy,
            OrderType::Market,
            QuantizedValue::from_parts(1, -3, 1250),
            QuantizedValue::zero(),
            false,
        )
        .expect("legacy bytes");
        let prepared = BitgetNewOrderParams::prepared_request_from_parts(
            TradeRequestType::BitgetNewUMOrder,
            13,
            44,
            "ETHUSDT",
            Side::Buy,
            OrderType::Market,
            QuantizedValue::from_parts(1, -3, 1250),
            QuantizedValue::zero(),
            false,
        )
        .expect("prepared request");

        assert_prepared_matches_legacy(&req, &prepared);
    }

    #[test]
    fn binance_typed_cancel_params_render_query_string() {
        let params = BinanceCancelOrderParams {
            symbol: "BTCUSDT".to_string(),
            orig_client_order_id: 42,
        };

        let query = params.to_query_string();

        assert_eq!(query, "symbol=BTCUSDT&origClientOrderId=42");
    }

    #[test]
    fn bitget_cancel_request_bytes_without_order_id_roundtrips() {
        let req = BitgetCancelOrderParams::request_bytes_from_parts(
            TradeRequestType::BitgetCancelUMOrder,
            7,
            42,
            None,
            "42",
            None,
        )
        .expect("bitget cancel request bytes");
        let msg = TradeRequestMsg::parse(&req).expect("trade request");
        let params = BitgetCancelOrderParams::from_bytes(&msg.params).expect("cancel params");

        assert_eq!(msg.req_type, TradeRequestType::BitgetCancelUMOrder);
        assert_eq!(params.order_id, None);
        assert_eq!(params.client_order_id, "42");
        assert_eq!(params.symbol, None);
    }

    #[test]
    fn gate_typed_new_order_request_roundtrips_and_renders_futures_json() {
        let params = GateNewOrderParams {
            symbol: "SOL_USDT".to_string(),
            side: Side::Sell,
            order_type: OrderType::Limit,
            quantity_qv: QuantizedValue::from_parts(1, -2, 300),
            price_qv: QuantizedValue::from_parts(1, -3, 88560),
            reduce_only: true,
            auto_borrow_repay: false,
        };
        let request = GateFuturesNewOrderRequest::create_typed(1, 45, params)
            .expect("gate typed request should build");
        let decoded = request
            .params_struct()
            .expect("gate typed params should decode");
        assert_eq!(decoded.symbol, "SOL_USDT");
        assert_eq!(decoded.side, Side::Sell);
        assert_eq!(decoded.order_type, OrderType::Limit);
        assert_eq!(decoded.quantity_qv.decimal_string(), "3.00");
        assert_eq!(decoded.price_qv.decimal_string(), "88.560");
        assert!(decoded.reduce_only);
    }

    #[test]
    fn gate_typed_cancel_request_roundtrips_and_renders_futures_json() {
        let params = GateCancelOrderParams {
            symbol: "SOL_USDT".to_string(),
            order_id: "t-45".to_string(),
        };
        let request = GateFuturesCancelOrderRequest::create_typed(1, 45, params)
            .expect("gate cancel typed request should build");
        let decoded = request
            .params_struct()
            .expect("gate cancel typed params should decode");
        assert_eq!(decoded.symbol, "SOL_USDT");
        assert_eq!(decoded.order_id, "t-45");
    }

    #[test]
    fn hyperliquid_new_order_prepared_request_roundtrips() {
        let account_hash = [7; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN];
        let request = HyperliquidNewOrderParams::prepared_request_from_parts(
            TradeRequestType::HyperliquidNewUMOrder,
            11,
            45,
            account_hash,
            "HYPEUSDC",
            Side::Sell,
            OrderType::Limit,
            QuantizedValue::from_parts(1, -3, 1250),
            QuantizedValue::from_parts(1, -3, 39100),
            true,
        )
        .expect("Hyperliquid prepared request");
        let msg = TradeRequestMsg::parse(&request.to_bytes()).expect("trade request");
        let decoded = HyperliquidNewOrderParams::from_bytes(&msg.params).expect("order params");
        assert_eq!(msg.req_type, TradeRequestType::HyperliquidNewUMOrder);
        assert_eq!(decoded.account_hash, account_hash);
        assert_eq!(decoded.symbol, "HYPEUSDC");
        assert_eq!(decoded.side, Side::Sell);
        assert_eq!(decoded.quantity_qv.decimal_string(), "1.250");
        assert_eq!(decoded.price_qv.decimal_string(), "39.100");
        assert!(decoded.reduce_only);
    }

    #[test]
    fn hyperliquid_cancel_request_roundtrips() {
        let account_hash = [8; HYPERLIQUID_ACCOUNT_IDENTITY_HASH_LEN];
        let raw = HyperliquidCancelOrderParams::request_bytes_from_parts(
            TradeRequestType::HyperliquidCancelMarginOrder,
            12,
            46,
            account_hash,
            "HYPEUSDC",
        )
        .expect("Hyperliquid cancel request");
        let msg = TradeRequestMsg::parse(&raw).expect("trade request");
        let decoded = HyperliquidCancelOrderParams::from_bytes(&msg.params).expect("cancel params");
        assert_eq!(decoded.account_hash, account_hash);
        assert_eq!(decoded.symbol, "HYPEUSDC");
    }
}
