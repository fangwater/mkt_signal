use super::take;
use anyhow::{ensure, Context, Result};
use bytes::BufMut;
use order_common::cqg_updates::{trade_fact_id, Identity, NativeDetails, OrderFact, TradeFact};

use crate::FillLiquidity;

#[repr(u8)]
pub enum CqgRevision {
    Original = 1,
    Reversal = 2,
    Replacement = 3,
}

// The presence mask identifies optional fields in ascending bit order. Future
// fields append to that order. Their mask bits and payload are kept on re-encode.
macro_rules! cqg_fields {
    ($($bit:literal => $field:ident: $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, Default, PartialEq)]
        pub struct CqgExtension {
            pub account_id: i32,
            pub liquidity: u8,
            $(pub $field: Option<$ty>,)+
            unknown_flags: u64,
            unknown_fields: Vec<u8>,
        }

        impl CqgExtension {
            pub(super) fn write(&self, buf: &mut impl BufMut) {
                let mask = self.unknown_flags $(| (u64::from(self.$field.is_some()) << $bit))+;
                let mut body = Vec::new();
                body.put_u64_le(mask);
                self.account_id.write(&mut body);
                self.liquidity.write(&mut body);
                $(if let Some(value) = &self.$field {
                    value.write(&mut body);
                })+
                body.put_slice(&self.unknown_fields);
                buf.put_u64_le(body.len() as u64);
                buf.put_slice(&body);
                buf.put_u32_le(crc32fast::hash(&body));
            }

            pub(super) fn read(input: &mut &[u8]) -> Result<Self> {
                const KNOWN: u64 = 0 $(| (1 << $bit))+;
                let len = usize::try_from(u64::read(input)?).context("CQG extension length")?;
                let body = take(input, len)?;
                let checksum = u32::read(input)?;
                ensure!(crc32fast::hash(body) == checksum, "CQG extension checksum mismatch");
                let mut fields = body;
                let mask = u64::read(&mut fields)?;
                let account_id = i32::read(&mut fields)?;
                let liquidity = u8::read(&mut fields)?;
                $(let $field = if mask & (1 << $bit) != 0 {
                    Some(<$ty>::read(&mut fields)?)
                } else {
                    None
                };)+
                let unknown_flags = mask & !KNOWN;
                ensure!(unknown_flags != 0 || fields.is_empty(), "unexpected CQG extension fields");
                Ok(Self {
                    account_id,
                    liquidity,
                    $($field,)+
                    unknown_flags,
                    unknown_fields: fields.to_vec(),
                })
            }
        }
    }
}

cqg_fields! {
    0 => original_cl_order_id: String,
    1 => cl_order_id: String,
    2 => order_id: String,
    3 => chain_order_id: String,
    4 => exec_order_id: String,
    5 => trade_id: String,
    6 => leg_execution_id: String,
    7 => trade_match_id: String,
    8 => trans_id: u64,
    9 => ref_trans_id: u64,
    10 => order_status: u32,
    11 => transaction_status: u32,
    12 => reject_code: u32,
    13 => scaled_price: i64,
    14 => price_scale_significand: i64,
    15 => price_scale_exponent: i32,
    16 => qty_significand: i64,
    17 => qty_exponent: i32,
    18 => revision: u8,
    19 => fee_amount: f64,
    20 => fee_currency: String,
    21 => fact_id: String,
    22 => ref_fact_id: String,
    23 => trade_date: i64,
    24 => statement_date: i64,
    25 => position_effect: u32,
    26 => original_order_cl_id: String,
    27 => cumulative_fee_amount: f64,
    28 => cumulative_fee_currency: String,
    29 => ref_trade_id: String,
    30 => transaction_fee_amount: f64,
    31 => transaction_fee_currency: String,
}

impl CqgExtension {
    fn from_native(identity: &Identity, native: &NativeDetails) -> Self {
        Self {
            account_id: identity.account_id,
            original_cl_order_id: native.orig_cl_order_id.clone(),
            cl_order_id: native.cl_order_id.clone(),
            order_id: native.order_id.clone(),
            chain_order_id: Some(identity.chain_order_id.clone()),
            exec_order_id: native.exec_order_id.clone(),
            leg_execution_id: native.leg_execution_id.clone(),
            trade_match_id: native.trade_match_id.clone(),
            trans_id: native.trans_id,
            ref_trans_id: native.ref_trans_id,
            order_status: native.order_status,
            transaction_status: native.transaction_status,
            reject_code: native.reject_code,
            scaled_price: native.price.map(|price| price.scaled),
            price_scale_significand: native.price.map(|price| price.scale_significand),
            price_scale_exponent: native.price.map(|price| price.scale_exponent),
            qty_significand: native.quantity.map(|qty| qty.significand),
            qty_exponent: native.quantity.map(|qty| qty.exponent),
            trade_date: native.trade_date,
            statement_date: native.statement_date,
            position_effect: native.position_effect,
            original_order_cl_id: identity.original_cl_id.clone(),
            cumulative_fee_amount: native.cumulative_fee.as_ref().map(|(_, amount)| *amount),
            cumulative_fee_currency: native
                .cumulative_fee
                .as_ref()
                .map(|(currency, _)| currency.clone()),
            transaction_fee_amount: native.transaction_fee.as_ref().map(|(_, amount)| *amount),
            transaction_fee_currency: native
                .transaction_fee
                .as_ref()
                .map(|(currency, _)| currency.clone()),
            ref_trade_id: native.ref_trade_id.clone(),
            ..Self::default()
        }
    }

    pub fn from_order(fact: &OrderFact) -> Self {
        let mut extension = Self::from_native(&fact.identity, &fact.native);
        extension.order_status = Some(fact.native_status);
        extension
    }

    pub fn from_trade(fact: &TradeFact) -> Self {
        let mut extension = Self::from_native(&fact.identity, &fact.native);
        extension.trade_id = Some(fact.trade_id.clone());
        extension.fact_id = Some(fact.fact_id.clone());
        extension.trans_id = Some(fact.trans_id);
        extension.ref_trans_id = fact.reversal_trans_id.or(extension.ref_trans_id);
        extension.revision = Some(if fact.reversal_trans_id.is_some() {
            extension.ref_trade_id = Some(fact.trade_id.clone());
            CqgRevision::Reversal
        } else if extension.ref_trans_id.is_some() {
            CqgRevision::Replacement
        } else {
            CqgRevision::Original
        } as u8);
        extension.ref_fact_id = extension
            .ref_trans_id
            .zip(extension.ref_trade_id.as_deref())
            .map(|(original, id)| trade_fact_id(&fact.identity, id, original, None));
        extension.liquidity = FillLiquidity::from_is_maker(fact.maker) as u8;
        if let Some((currency, amount)) = &fact.commission {
            extension.fee_amount = Some(*amount);
            extension.fee_currency = Some(currency.clone());
        }
        extension
    }
}

trait WireValue: Sized {
    fn write(&self, output: &mut impl BufMut);
    fn read(input: &mut &[u8]) -> Result<Self>;
}

macro_rules! wire_numbers {
    ($($ty:ty),+ $(,)?) => {
        $(impl WireValue for $ty {
            fn write(&self, output: &mut impl BufMut) {
                output.put_slice(&self.to_le_bytes());
            }
            fn read(input: &mut &[u8]) -> Result<Self> {
                Ok(Self::from_le_bytes(take(input, std::mem::size_of::<Self>())?.try_into()?))
            }
        })+
    }
}

wire_numbers!(u8, i32, u32, i64, u64, f64);

impl WireValue for String {
    fn write(&self, output: &mut impl BufMut) {
        output.put_u64_le(self.len() as u64);
        output.put_slice(self.as_bytes());
    }

    fn read(input: &mut &[u8]) -> Result<Self> {
        let len = usize::try_from(u64::read(input)?).context("CQG extension string length")?;
        Ok(std::str::from_utf8(take(input, len)?)
            .context("CQG extension text is not UTF-8")?
            .to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record_extension::{ExtensionRef, RecordExtension};

    #[test]
    fn cqg_long_utf8_and_empty_present_fields_keep_exact_bytes() {
        let extension = CqgExtension {
            order_id: Some("柜台🔑\0 ".repeat(10_000)),
            exec_order_id: Some(String::new()),
            scaled_price: Some(-321),
            ..Default::default()
        };
        assert!(extension.order_id.as_ref().unwrap().len() > u16::MAX as usize);
        let mut wire = Vec::new();
        ExtensionRef {
            cqg: Some(&extension),
            ..Default::default()
        }
        .write(&mut wire);
        let restored = RecordExtension::read(&mut wire.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(restored.cqg.as_deref(), Some(&extension));
        let mut reencoded = Vec::new();
        restored.as_ref().write(&mut reencoded);
        assert_eq!(reencoded, wire);
    }

    #[test]
    fn cqg_rejects_bad_checksum_length_utf8_and_unknown_outer_flag() {
        let mut wire = Vec::new();
        ExtensionRef {
            cqg: Some(&CqgExtension {
                order_id: Some("x".into()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .write(&mut wire);
        assert!(RecordExtension::read(&mut &wire[..wire.len() - 1]).is_err());

        let mut bad_len = wire.clone();
        bad_len[5] += 1;
        bad_len.resize(4096, 0);
        assert!(RecordExtension::read(&mut bad_len.as_slice()).is_err());

        let checksum_offset = wire.len() - 4;
        let mut bad_utf8 = wire.clone();
        bad_utf8[checksum_offset - 1] = 0xff;
        let checksum = crc32fast::hash(&bad_utf8[13..checksum_offset]);
        bad_utf8[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
        assert!(RecordExtension::read(&mut bad_utf8.as_slice())
            .unwrap_err()
            .to_string()
            .contains("UTF-8"));

        wire[4] |= 0x80;
        assert!(RecordExtension::read(&mut wire.as_slice())
            .unwrap_err()
            .to_string()
            .contains("unknown record extension flags"));
    }
}
