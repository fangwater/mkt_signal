//! Exact CQG decimal values and integer contract quantities.

use crate::proto::cqg::Decimal;
use anyhow::{ensure, Context, Result};

/// A value with the full wire exponent range, without a floating-point projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalValue {
    pub significand: i64,
    pub exponent: i32,
}

impl From<&Decimal> for DecimalValue {
    fn from(value: &Decimal) -> Self {
        Self {
            significand: value.significand(),
            exponent: value.exponent(),
        }
    }
}

impl DecimalValue {
    /// The containing message's presence is distinct from a present zero, including an empty Decimal.
    pub fn from_optional(value: Option<&Decimal>) -> Option<Self> {
        value.map(Self::from)
    }

    fn integer(self) -> Result<i128> {
        if self.significand == 0 {
            return Ok(0);
        }
        let exponent = self.exponent.unsigned_abs();
        if self.exponent < 0 {
            let divisor = 10_i128
                .checked_pow(exponent)
                .context("non-integral CQG decimal")?;
            let significand = i128::from(self.significand);
            ensure!(significand % divisor == 0, "non-integral CQG decimal");
            Ok(significand / divisor)
        } else {
            let scale = 10_i128
                .checked_pow(exponent)
                .context("CQG integer overflow")?;
            i128::from(self.significand)
                .checked_mul(scale)
                .context("CQG integer overflow")
        }
    }

    pub fn to_i64_exact(self) -> Result<i64> {
        i64::try_from(self.integer()?).context("CQG signed integer overflow")
    }

    pub fn to_contract_count(self) -> Result<u64> {
        ensure!(self.significand >= 0, "negative CQG contract quantity");
        u64::try_from(self.integer()?).context("CQG contract count overflow")
    }

    pub fn to_proto(self) -> Decimal {
        Decimal {
            significand: Some(self.significand),
            exponent: Some(self.exponent),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_and_present_zero_are_distinct() {
        assert_eq!(DecimalValue::from_optional(None), None);
        assert_eq!(
            DecimalValue::from_optional(Some(&Decimal::default()))
                .unwrap()
                .to_contract_count()
                .unwrap(),
            0
        );
        let zero = DecimalValue {
            significand: 0,
            exponent: i32::MIN,
        };
        assert_eq!(DecimalValue::from(&zero.to_proto()), zero);
        assert_eq!(zero.to_contract_count().unwrap(), 0);
    }

    #[test]
    fn integer_conversion_checks_sign_fraction_and_range() {
        let decimal = |significand, exponent| DecimalValue {
            significand,
            exponent,
        };
        assert_eq!(decimal(1200, -2).to_contract_count().unwrap(), 12);
        assert_eq!(decimal(12, 2).to_contract_count().unwrap(), 1200);
        assert_eq!(decimal(-1200, -2).to_i64_exact().unwrap(), -12);
        assert_eq!(decimal(i64::MIN, 0).to_i64_exact().unwrap(), i64::MIN);
        assert!(decimal(-1, 0).to_contract_count().is_err());
        assert!(decimal(125, -2).to_contract_count().is_err());
        assert!(decimal(1, i32::MIN).to_contract_count().is_err());
        assert!(decimal(1, i32::MAX).to_contract_count().is_err());
        assert!(decimal(i64::MAX, 1).to_contract_count().is_err());
        let unsigned = decimal(1, 19);
        assert_eq!(
            unsigned.to_contract_count().unwrap(),
            10_000_000_000_000_000_000
        );
        assert!(unsigned.to_i64_exact().is_err());
    }
}
