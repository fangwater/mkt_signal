//! The trading SDK's own structs, byte for byte (`eoms_api_struct.h`, packed).
//! Field names and values are the vendor's; the bridge checks the layout.

/// # Safety
/// Implementors are packed structs of integers, floats and byte arrays, so
/// they have no padding and every bit pattern is valid.
pub unsafe trait SdkStruct: Copy {
    fn as_bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts((self as *const Self).cast(), size_of::<Self>()) }
    }
    /// `None` unless `raw` has exactly the size of the struct.
    fn from_bytes(raw: &[u8]) -> Option<Self> {
        (raw.len() == size_of::<Self>())
            .then(|| unsafe { raw.as_ptr().cast::<Self>().read_unaligned() })
    }
    fn zeroed() -> Self {
        unsafe { std::mem::zeroed() }
    }
}
macro_rules! sdk_structs {
    ($($(#[$meta:meta])* $name:ident[$size:literal] { $($field:ident: $t:ty),* $(,)? })*) => {
        $($(#[$meta])*
        #[repr(C, packed)]
        #[derive(Clone, Copy, Debug)]
        pub struct $name { $(pub $field: $t),* }
        unsafe impl SdkStruct for $name {}
        const _: () = assert!(size_of::<$name>() == $size);)*
    };
}
sdk_structs! {
    /// `error_id` 0 means no error.
    EMTRI[128] { error_id: i32, error_msg: [u8; 124] }
    EMTOrderInsertInfo[68] {
        order_emt_id: u64,
        order_client_id: u32,
        ticker: [u8; 16],
        market: i32,
        price: f64,
        stop_price: f64,
        quantity: i64,
        price_type: i32,
        side: u8,
        position_effect: u8,
        order_source: u8,
        client_id: u8,
        business_type: u8,
        algorithm_type: u8,
        ep_id: u8,
        reserved: u8,
    }
    EMTOrderInfo[140] {
        order_emt_id: u64,
        order_client_id: u32,
        order_cancel_client_id: u32,
        order_cancel_emt_id: u64,
        ticker: [u8; 16],
        market: i32,
        price: f64,
        quantity: i64,
        price_type: i32,
        side: u8,
        position_effect: u8,
        order_source: u8,
        client_id: u8,
        business_type: u8,
        algorithm_type: u8,
        reserved: u8,
        ep_id: u8,
        qty_traded: i64,
        qty_left: i64,
        insert_time: i64,
        update_time: i64,
        cancel_time: i64,
        trade_amount: f64,
        order_local_id: [u8; 11],
        order_status: i32,
        order_submit_status: i32,
        order_type: u8,
    }
    EMTTradeReport[131] {
        order_emt_id: u64,
        order_client_id: u32,
        ticker: [u8; 16],
        market: i32,
        price_type: i32,
        reserved: [u8; 4],
        exec_id: [u8; 18],
        price: f64,
        quantity: i64,
        trade_time: i64,
        trade_amount: f64,
        report_index: u64,
        order_exch_id: [u8; 17],
        trade_type: u8,
        side: u8,
        position_effect: u8,
        order_source: u8,
        client_id: u8,
        business_type: u8,
        algorithm_type: u8,
        reserved2: [u8; 2],
        branch_pbu: [u8; 7],
    }
    EMTOrderCancelInfo[16] { order_cancel_emt_id: u64, order_emt_id: u64 }
    EMTQueryETFBaseReq[20] { market: i32, ticker: [u8; 16] }
    EMTQueryETFBaseRsp[108] {
        market: i32,
        etf: [u8; 16],
        subscribe_redemption_ticker: [u8; 16],
        unit: i32,
        subscribe_status: i32,
        redemption_status: i32,
        max_cash_ratio: f64,
        estimate_amount: f64,
        cash_component: f64,
        net_value: f64,
        total_amount: f64,
        rtgs_flag: i32,
        day_trading: i32,
        buy_to_redemption: i32,
        creation_to_sell: i32,
        creation_to_redemption: i32,
    }
    EMTQueryETFComponentReq[20] { market: i32, ticker: [u8; 16] }
    EMTQueryETFComponentRsp[164] {
        market: i32,
        ticker: [u8; 16],
        component_ticker: [u8; 16],
        component_name: [u8; 64],
        quantity: i64,
        component_market: i32,
        replace_type: i32,
        premium_ratio: f64,
        amount: f64,
        creation_premium_ratio: f64,
        redemption_discount_ratio: f64,
        creation_amount: f64,
        redemption_amount: f64,
    }
    /// `reference` 0 starts from the beginning; at most 200 rows per page.
    EMTQueryByPageReq[24] { req_count: i64, reference: i64, reserved: i64 }
    /// The three scalars that a paged callback gets besides its row. `sequence`
    /// is the row's number within the page, 0 when there is none.
    PageInfo[24] { req_count: i64, sequence: i64, query_reference: i64 }
    EMTQueryStkPositionRsp[532] {
        ticker: [u8; 16],
        ticker_name: [u8; 64],
        market: i32,
        total_qty: i64,
        sellable_qty: i64,
        avg_price: f64,
        unrealized_pnl: f64,
        yesterday_position: i64,
        purchase_redeemable_qty: i64,
        position_direction: i32,
        reserved1: u32,
        executable_option: i64,
        lockable_position: i64,
        executable_underlying: i64,
        locked_position: i64,
        usable_locked_position: i64,
        creditstkbal: i64,
        creditstkavl: i64,
        unknown: [u64; 42],
    }
    /// The misspelled names are the vendor's.
    EMTQueryFundRsp[372] {
        account_type: i32,
        buying_power: f64,
        withholding_amount: f64,
        hkex_fund_available: f64,
        hkex_fund_frozen: f64,
        repay_stock_aval_banlance: f64,
        frozen_margin: f64,
        frozen_exec_cash: f64,
        frozen_exec_fee: f64,
        orig_banlance: f64,
        banlance: f64,
        deposit_withdraw: f64,
        trade_netting: f64,
        captial_asset: f64,
        preferred_amount: f64,
        reserved: [u64; 32],
    }
    EMTQueryMaxTradableQtyReq[99] {
        ticker: [u8; 16],
        market: i32,
        price: f64,
        price_type: i32,
        side: u8,
        position_effect: u8,
        business_type: u8,
        reserve: [u8; 64],
    }
    EMTQuerySecurityInfoReq[20] { ticker: [u8; 16], market: i32 }
    EMTQuerySecurityInfoRsp[129] {
        ticker: [u8; 16],
        ticker_name: [u8; 64],
        market: i32,
        ticker_type: i32,
        qty_unit: i64,
        day_trading: u8,
        highest_price: f64,
        minimum_price: f64,
        interest: f64,
        price_unit: f64,
    }
    EMTQueryMaxTradableQtyRsp[72] { quantity: i64, reserve: [u8; 64] }
}
/// Text of a NUL-terminated SDK field.
pub fn text(raw: &[u8]) -> String {
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    String::from_utf8_lossy(&raw[..end]).into_owned()
}
