//! Opt-in expiry for price-bearing opening orders on Gate and Bitget.
//!
//! The window starts at the request's `create_time`, so IPC and engine queueing count
//! against it. Orders that arrive late are dropped by the venue's matching engine instead
//! of resting at a stale price. Market and reduce-only orders never carry an expiry:
//! losing a late hedge or deleveraging order is worse than executing it late.

use anyhow::{bail, Context, Result};
use order_common::OrderType;
use std::sync::OnceLock;

pub const BITGET_ORDER_EXPIRY_MS_ENV: &str = "BITGET_ORDER_EXPIRY_MS";
pub const GATE_ORDER_EXPIRY_MS_ENV: &str = "GATE_ORDER_EXPIRY_MS";

const MIN_EXPIRY_MS: u64 = 10;
const MAX_EXPIRY_MS: u64 = 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderExpiry {
    pub created_us: i64,
    pub window_ms: u64,
}

fn parse_window(name: &str, raw: Option<&str>) -> Result<Option<u64>> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    let value = raw
        .parse::<u64>()
        .with_context(|| format!("{name} must be an integer number of milliseconds"))?;
    if value == 0 {
        return Ok(None);
    }
    if !(MIN_EXPIRY_MS..=MAX_EXPIRY_MS).contains(&value) {
        bail!("{name} must be 0 (off) or within {MIN_EXPIRY_MS}..={MAX_EXPIRY_MS}");
    }
    Ok(Some(value))
}

fn window_from_env(name: &str) -> Result<Option<u64>> {
    match std::env::var(name) {
        Ok(raw) => parse_window(name, Some(&raw)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(err) => bail!("invalid {name}: {err}"),
    }
}

static BITGET_WINDOW: OnceLock<Option<u64>> = OnceLock::new();
static GATE_WINDOW: OnceLock<Option<u64>> = OnceLock::new();

/// Reads the setting once at startup so an invalid value stops the engine.
pub fn init_bitget_from_env() -> Result<Option<u64>> {
    let window = window_from_env(BITGET_ORDER_EXPIRY_MS_ENV)?;
    Ok(*BITGET_WINDOW.get_or_init(|| window))
}

/// Reads the setting once at startup so an invalid value stops the engine.
pub fn init_gate_from_env() -> Result<Option<u64>> {
    let window = window_from_env(GATE_ORDER_EXPIRY_MS_ENV)?;
    Ok(*GATE_WINDOW.get_or_init(|| window))
}

/// `None` until `init_bitget_from_env` has run.
pub(crate) fn bitget_window_ms() -> Option<u64> {
    BITGET_WINDOW.get().copied().flatten()
}

/// `None` until `init_gate_from_env` has run.
pub(crate) fn gate_window_ms() -> Option<u64> {
    GATE_WINDOW.get().copied().flatten()
}

pub(crate) fn for_order(
    window_ms: Option<u64>,
    created_us: i64,
    order_type: OrderType,
    reduce_only: bool,
) -> Option<OrderExpiry> {
    let window_ms = window_ms?;
    if created_us <= 0 || reduce_only || !order_type.is_limit() {
        return None;
    }
    Some(OrderExpiry {
        created_us,
        window_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_is_off_by_default_and_range_checked() {
        for raw in [None, Some(""), Some(" "), Some("0")] {
            assert_eq!(parse_window("X", raw).unwrap(), None);
        }
        assert_eq!(parse_window("X", Some("10")).unwrap(), Some(10));
        assert_eq!(parse_window("X", Some("60000")).unwrap(), Some(60_000));
        for raw in ["9", "60001", "-1", "1.5", "abc"] {
            assert!(parse_window("X", Some(raw)).is_err(), "{raw}");
        }
    }

    #[test]
    fn only_opening_limit_orders_expire() {
        let expiry = for_order(Some(500), 7, OrderType::Limit, false);
        assert_eq!(
            expiry,
            Some(OrderExpiry {
                created_us: 7,
                window_ms: 500
            })
        );
        assert_eq!(for_order(None, 7, OrderType::Limit, false), None);
        assert_eq!(for_order(Some(500), 0, OrderType::Limit, false), None);
        assert_eq!(for_order(Some(500), 7, OrderType::Limit, true), None);
        assert_eq!(for_order(Some(500), 7, OrderType::Market, false), None);
    }
}
