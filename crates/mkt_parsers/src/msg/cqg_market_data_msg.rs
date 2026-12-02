//! CQG market-data state for one listed contract. See docs/cqg_trade.md for the wire layout.

use anyhow::{ensure, Result};
use bytes::{Buf, BufMut};
use sha2::{Digest, Sha256};

pub const CQG_MD_SYMBOL_BYTES: usize = 80;
pub const CQG_MD_CONTROL_BYTES: usize = 128 + CQG_MD_SYMBOL_BYTES + 24;
const VERSION: u16 = 3;

pub const BBO_VALID: u16 = 1 << 0;
pub const DOM_VALID: u16 = 1 << 1;
pub const IMPLIED_VALID: u16 = 1 << 2;
pub const TRADES_READY: u16 = 1 << 3;
pub const BBO_CONTINUOUS: u16 = 1 << 4;
pub const DOM_CONTINUOUS: u16 = 1 << 5;
pub const TRADE_GAP: u16 = 1 << 6;
pub const DOWNGRADED: u16 = 1 << 7;
pub const DELAYED: u16 = 1 << 8;
pub const DATA_FLAGS: u16 =
    BBO_VALID | DOM_VALID | IMPLIED_VALID | TRADES_READY | BBO_CONTINUOUS | DOM_CONTINUOUS;

pub const PLACE: u8 = 1 << 0;
pub const CANCEL: u8 = 1 << 1;
pub const MODIFY: u8 = 1 << 2;
pub const MATCHING: u8 = 1 << 3;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CqgStreamSequences {
    pub control: u64,
    pub bbo: u64,
    pub trade: u64,
    pub incremental: u64,
    pub depth25: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CqgMarketDataMsg<'a> {
    pub symbol: &'a str,
    pub reason: u8,
    pub flags: u16,
    pub actions_known: u8,
    pub actions_allowed: u8,
    pub subscription_level: Option<u32>,
    pub dom_type: Option<u32>,
    pub collapsing_level: u32,
    pub exchange_state: Option<u32>,
    pub epoch: u64,
    pub generation: u64,
    pub rules_generation: u64,
    pub seq: CqgStreamSequences,
    pub last_source_us: Option<i64>,
    /// Local receipt time of the latest decoded WebAPI frame for this session.
    pub liveness_us: Option<i64>,
    pub bbo_receive_us: Option<i64>,
    pub dom_receive_us: Option<i64>,
    pub trade_gap_from_us: Option<i64>,
    pub bbo_digest: [u8; 16],
    pub price_scale_bits: Option<u64>,
}

impl<'a> CqgMarketDataMsg<'a> {
    pub fn to_bytes(&self) -> Result<[u8; CQG_MD_CONTROL_BYTES]> {
        ensure!(
            (1..=CQG_MD_SYMBOL_BYTES).contains(&self.symbol.len()),
            "invalid CQG control symbol size"
        );
        ensure!(
            self.actions_allowed & !self.actions_known == 0,
            "invalid CQG market actions"
        );
        let mut bytes = [0; CQG_MD_CONTROL_BYTES];
        let mut out = bytes.as_mut_slice();
        out.put_u16_le(VERSION);
        out.put_u8(self.reason);
        out.put_u8(self.symbol.len() as u8);
        out.put_u16_le(self.flags);
        out.put_u8(self.actions_known);
        out.put_u8(self.actions_allowed);
        for value in [
            self.subscription_level,
            self.dom_type,
            Some(self.collapsing_level),
            self.exchange_state,
        ] {
            out.put_u32_le(value.unwrap_or(u32::MAX));
        }
        for value in [
            self.epoch,
            self.generation,
            self.rules_generation,
            self.seq.control,
            self.seq.bbo,
            self.seq.trade,
            self.seq.incremental,
            self.seq.depth25,
        ] {
            out.put_u64_le(value);
        }
        for time in [
            self.last_source_us,
            self.liveness_us,
            self.bbo_receive_us,
            self.dom_receive_us,
            self.trade_gap_from_us,
        ] {
            out.put_i64_le(time.unwrap_or(i64::MIN));
        }
        out.put_slice(self.symbol.as_bytes());
        out.put_bytes(0, CQG_MD_SYMBOL_BYTES - self.symbol.len());
        out.put_slice(&self.bbo_digest);
        out.put_u64_le(self.price_scale_bits.unwrap_or(0));
        Ok(bytes)
    }

    /// Recover the symbol only when the sample identifies the current layout.
    pub fn symbol_from_header(bytes: &'a [u8]) -> Option<&'a str> {
        if bytes.get(..2)? != VERSION.to_le_bytes() {
            return None;
        }
        let len = usize::from(*bytes.get(3)?);
        if !(1..=CQG_MD_SYMBOL_BYTES).contains(&len) {
            return None;
        }
        std::str::from_utf8(bytes.get(128..128 + len)?).ok()
    }

    pub fn from_bytes(mut bytes: &'a [u8]) -> Result<Self> {
        ensure!(
            bytes.len() == CQG_MD_CONTROL_BYTES,
            "invalid CQG control payload size"
        );
        ensure!(
            bytes.get_u16_le() == VERSION,
            "unsupported CQG control version"
        );
        let reason = bytes.get_u8();
        let symbol_len = usize::from(bytes.get_u8());
        ensure!(
            (1..=CQG_MD_SYMBOL_BYTES).contains(&symbol_len),
            "invalid CQG control symbol size"
        );
        let flags = bytes.get_u16_le();
        let actions_known = bytes.get_u8();
        let actions_allowed = bytes.get_u8();
        ensure!(
            actions_allowed & !actions_known == 0,
            "invalid CQG market actions"
        );
        let optional_u32 = |value| (value != u32::MAX).then_some(value);
        let subscription_level = optional_u32(bytes.get_u32_le());
        let dom_type = optional_u32(bytes.get_u32_le());
        let collapsing_level = bytes.get_u32_le();
        let exchange_state = optional_u32(bytes.get_u32_le());
        let epoch = bytes.get_u64_le();
        let generation = bytes.get_u64_le();
        let rules_generation = bytes.get_u64_le();
        let seq = CqgStreamSequences {
            control: bytes.get_u64_le(),
            bbo: bytes.get_u64_le(),
            trade: bytes.get_u64_le(),
            incremental: bytes.get_u64_le(),
            depth25: bytes.get_u64_le(),
        };
        let optional_time = |value| (value != i64::MIN).then_some(value);
        let last_source_us = optional_time(bytes.get_i64_le());
        let liveness_us = optional_time(bytes.get_i64_le());
        let bbo_receive_us = optional_time(bytes.get_i64_le());
        let dom_receive_us = optional_time(bytes.get_i64_le());
        let trade_gap_from_us = optional_time(bytes.get_i64_le());
        Ok(Self {
            symbol: std::str::from_utf8(&bytes[..symbol_len])?,
            reason,
            flags,
            actions_known,
            actions_allowed,
            subscription_level,
            dom_type,
            collapsing_level,
            exchange_state,
            epoch,
            generation,
            rules_generation,
            seq,
            last_source_us,
            liveness_us,
            bbo_receive_us,
            dom_receive_us,
            trade_gap_from_us,
            bbo_digest: bytes[CQG_MD_SYMBOL_BYTES..CQG_MD_SYMBOL_BYTES + 16].try_into()?,
            price_scale_bits: std::num::NonZeroU64::new(u64::from_le_bytes(
                bytes[CQG_MD_SYMBOL_BYTES + 16..].try_into()?,
            ))
            .map(std::num::NonZeroU64::get),
        })
    }
}

/// Identify the exact AskBidSpreadMsg bytes committed by the control stream.
pub fn cqg_bbo_digest(payload: &[u8]) -> [u8; 16] {
    let digest = Sha256::digest(payload);
    let mut tag = [0; 16];
    tag.copy_from_slice(&digest[..16]);
    tag
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cqg_control_rejects_prior_liveness_semantics() {
        let mut old = [0; CQG_MD_CONTROL_BYTES];
        old[2..4].copy_from_slice(&[3, 5]);
        old[128..133].copy_from_slice(b"CLZ26");
        for version in [1, 2] {
            old[0] = version;
            assert!(CqgMarketDataMsg::from_bytes(&old).is_err());
            assert_eq!(CqgMarketDataMsg::symbol_from_header(&old), None);
        }
    }

    #[test]
    fn control_round_trip_preserves_unknown_and_explicit_denials() {
        let msg = CqgMarketDataMsg {
            symbol: "CLZ26",
            reason: 8,
            flags: BBO_VALID | TRADE_GAP,
            actions_known: PLACE | CANCEL,
            actions_allowed: CANCEL,
            subscription_level: Some(4),
            dom_type: Some(0),
            collapsing_level: 2,
            exchange_state: None,
            epoch: 9,
            generation: 2,
            rules_generation: 8,
            seq: CqgStreamSequences {
                control: 12,
                bbo: 13,
                trade: 14,
                incremental: 15,
                depth25: 16,
            },
            last_source_us: Some(0),
            liveness_us: Some(1_800_000_000_000_000),
            bbo_receive_us: Some(42),
            dom_receive_us: None,
            trade_gap_from_us: Some(-25),
            bbo_digest: [7; 16],
            price_scale_bits: Some(0.01_f64.to_bits()),
        };
        let mut bytes = msg.to_bytes().unwrap();
        assert_eq!(&bytes[..8], &[3, 0, 8, 5, 65, 0, 3, 2]);
        assert_eq!(&bytes[128..133], b"CLZ26");
        assert_eq!(CqgMarketDataMsg::from_bytes(&bytes).unwrap(), msg);
        assert!(CqgMarketDataMsg::from_bytes(&bytes[..CQG_MD_CONTROL_BYTES - 1]).is_err());
        bytes[0] = 1;
        assert!(CqgMarketDataMsg::from_bytes(&bytes).is_err());
    }
}
