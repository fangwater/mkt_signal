//! Payloads for the CQG orders PM source in BasicAccountEventMsg.

use crate::{
    ExecutionType, OrderStatus, OrderType, OrderUpdate, Side, TimeInForce, TradeUpdate,
    TradingVenue,
};
use serde::{Deserialize, Serialize};

const FACT_HEADER_BYTES: usize = 16;
const FACT_MAGIC_VERSION: [u8; 8] = *b"CQGF\x01\x00\x00\x00";

pub fn encode_fact_payload(sequence: u64, body: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(FACT_HEADER_BYTES + body.len());
    payload.extend_from_slice(&FACT_MAGIC_VERSION);
    payload.extend_from_slice(&sequence.to_le_bytes());
    payload.extend_from_slice(body);
    payload
}

pub fn decode_fact_payload(payload: &[u8]) -> Option<(u64, &[u8])> {
    let (header, body) = payload.split_at_checked(FACT_HEADER_BYTES)?;
    if header[..8] != FACT_MAGIC_VERSION {
        return None;
    }
    let sequence = u64::from_le_bytes(header[8..].try_into().ok()?);
    (sequence > 0).then_some((sequence, body))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OrderFact {
    pub identity: Identity,
    pub event_us: i64,
    pub received_us: i64,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub price: f64,
    pub qty: u64,
    pub filled: u64,
    pub remaining: Option<u64>,
    pub status: OrderStatus,
    pub execution: ExecutionType,
    pub native_status: u32,
    pub native: NativeDetails,
    pub amendment: Option<bool>,
    pub reconciling: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativePrice {
    pub scaled: i64,
    pub scale_significand: i64,
    pub scale_exponent: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeQuantity {
    pub significand: i64,
    pub exponent: i32,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct NativeDetails {
    pub order_id: Option<String>,
    pub exec_order_id: Option<String>,
    pub orig_cl_order_id: Option<String>,
    pub cl_order_id: Option<String>,
    pub order_status: Option<u32>,
    pub transaction_status: Option<u32>,
    pub trans_id: Option<u64>,
    pub ref_trans_id: Option<u64>,
    pub reject_code: Option<u32>,
    pub price: Option<NativePrice>,
    pub quantity: Option<NativeQuantity>,
    pub leg_execution_id: Option<String>,
    pub trade_match_id: Option<String>,
    pub trade_date: Option<i64>,
    pub statement_date: Option<i64>,
    pub position_effect: Option<u32>,
    pub cumulative_fee: Option<(String, f64)>,
    pub transaction_fee: Option<(String, f64)>,
    pub ref_trade_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Identity {
    pub account_id: i32,
    pub venue: TradingVenue,
    pub symbol: String,
    pub public_order_id: i64,
    pub client_order_id: i64,
    pub chain_order_id: String,
    pub order_id: String,
    pub original_cl_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TradeFact {
    pub identity: Identity,
    pub received_us: i64,
    pub event_us: i64,
    pub trade_us: i64,
    /// CQG native trade ID, which a correction may reuse.
    pub trade_id: String,
    /// Stable, distinct ID for each ledger event exposed through TradeUpdate.
    pub fact_id: String,
    pub trans_id: u64,
    pub reversal_trans_id: Option<u64>,
    pub side: Side,
    pub price: f64,
    pub native: NativeDetails,
    pub delta: i64,
    pub filled: u64,
    pub maker: Option<bool>,
    pub commission: Option<(String, f64)>,
}

pub fn trade_fact_id(
    identity: &Identity,
    native_trade_id: &str,
    trans_id: u64,
    reversal: Option<u64>,
) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"mkt_signal/cqg/trade-fact")
        .chain_update(identity.public_order_id.to_be_bytes())
        .chain_update(trans_id.to_be_bytes())
        .chain_update([u8::from(reversal.is_some())])
        .chain_update(reversal.unwrap_or_default().to_be_bytes())
        .chain_update(native_trade_id)
        .finalize();
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl OrderUpdate for OrderFact {
    fn event_time(&self) -> i64 {
        self.event_us
    }
    fn symbol(&self) -> &str {
        &self.identity.symbol
    }
    fn order_id(&self) -> i64 {
        self.identity.public_order_id
    }
    fn client_order_id(&self) -> i64 {
        self.identity.client_order_id
    }
    fn side(&self) -> Side {
        self.side
    }
    fn order_type(&self) -> OrderType {
        self.order_type
    }
    fn time_in_force(&self) -> TimeInForce {
        self.time_in_force
    }
    fn price(&self) -> f64 {
        self.price
    }
    fn quantity(&self) -> f64 {
        self.qty as f64
    }
    fn cumulative_filled_quantity(&self) -> f64 {
        self.filled as f64
    }
    fn status(&self) -> OrderStatus {
        self.status
    }
    fn execution_type(&self) -> ExecutionType {
        self.execution
    }
    fn trading_venue(&self) -> TradingVenue {
        self.identity.venue
    }
    fn client_order_id_str(&self) -> Option<&str> {
        self.identity.original_cl_id.as_deref()
    }
    fn amendment_succeeded(&self) -> Option<bool> {
        self.amendment
    }
}

impl TradeUpdate for TradeFact {
    fn event_time(&self) -> i64 {
        self.event_us
    }
    fn trade_time(&self) -> i64 {
        self.trade_us
    }
    fn symbol(&self) -> &str {
        &self.identity.symbol
    }
    fn order_id(&self) -> i64 {
        self.identity.public_order_id
    }
    fn client_order_id(&self) -> i64 {
        self.identity.client_order_id
    }
    fn side(&self) -> Side {
        self.side
    }
    fn price(&self) -> f64 {
        self.price
    }
    fn is_maker(&self) -> bool {
        self.maker.unwrap_or(false)
    }
    fn factual_is_maker(&self) -> Option<bool> {
        self.maker
    }
    fn trading_venue(&self) -> TradingVenue {
        self.identity.venue
    }
    fn cumulative_filled_quantity(&self) -> f64 {
        self.filled as f64
    }
    fn order_status(&self) -> Option<OrderStatus> {
        None
    }
    fn trade_id(&self) -> Option<&str> {
        Some(&self.fact_id)
    }
    fn last_filled_quantity(&self) -> Option<f64> {
        Some(self.delta as f64)
    }
    fn commission(&self) -> Option<f64> {
        self.commission.as_ref().map(|(_, fee)| *fee)
    }
    fn client_order_text(&self) -> Option<&str> {
        self.identity.original_cl_id.as_deref()
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Recovery {
    Loading {
        account_id: i32,
        session: String,
    },
    Ready {
        account_id: i32,
        session: String,
        completed_us: i64,
    },
    Stale {
        account_id: i32,
        session: String,
    },
    LateEvidence {
        account_id: i32,
        symbol: String,
        cl_order_id: String,
        chain_order_id: String,
    },
    Resolved {
        account_id: i32,
        symbol: String,
        cl_order_id: String,
        client_order_id: i64,
        result: String,
        snapshot_us: Option<i64>,
        session: String,
        history_from_us: Option<i64>,
        history_through_current: bool,
    },
    Reconciling {
        account_id: i32,
        symbol: String,
        cl_order_id: String,
        retry_at: i64,
    },
}
