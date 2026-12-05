//! Exec startup guard: Exec accounts must be in one-way (net) position mode.
//!
//! Exec sends every child opposite to the position with `reduceOnly=true` and never sets a
//! position side, which is only valid in one-way mode. Bybit and Bitget already verify this in
//! `native_uta_exec::validate_startup`; this module covers Binance UM/CM and OKX swaps. A hedge
//! (dual-side / long_short) account fails startup instead of rejecting every order online.
use anyhow::{anyhow, bail, Context, Result};
use log::info;
use order_common::TradingVenue;
use serde_json::Value;
use std::rc::Rc;

use crate::dispatcher::Dispatcher;
use crate::order_event::OrderRequestEvent;
use account_common::binance_account_mode::BinanceAccountMode;

/// Binance endpoint reporting `dualSidePosition` for the Exec venue and account mode.
pub fn binance_position_mode_endpoint(
    venue: TradingVenue,
    mode: BinanceAccountMode,
) -> Option<&'static str> {
    match (venue, mode) {
        (TradingVenue::BinanceFutures, BinanceAccountMode::Standard) => {
            Some("/fapi/v1/positionSide/dual")
        }
        (TradingVenue::BinanceFutures, BinanceAccountMode::Unified) => {
            Some("/papi/v1/um/positionSide/dual")
        }
        (TradingVenue::BinanceCoinFutures, BinanceAccountMode::Standard) => {
            Some("/dapi/v1/positionSide/dual")
        }
        (TradingVenue::BinanceCoinFutures, BinanceAccountMode::Unified) => {
            Some("/papi/v1/cm/positionSide/dual")
        }
        _ => None,
    }
}

/// Parses `{"dualSidePosition": bool}`.
pub fn parse_dual_side_position(body: &str) -> Result<bool> {
    let json: Value = serde_json::from_str(body)
        .with_context(|| format!("position mode response is not JSON: {}", truncate(body)))?;
    json.get("dualSidePosition")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            anyhow!(
                "position mode response lacks dualSidePosition: {}",
                truncate(body)
            )
        })
}

/// Fails unless the Binance Exec account is in one-way mode. Uses the engine's REST dispatcher so
/// the request leaves from the same whitelisted source IP and base URL as orders.
pub async fn ensure_binance_one_way(
    dispatcher: &Rc<tokio::sync::Mutex<Dispatcher>>,
    venue: TradingVenue,
    mode: BinanceAccountMode,
) -> Result<()> {
    let Some(endpoint) = binance_position_mode_endpoint(venue, mode) else {
        return Ok(());
    };
    let response = dispatcher
        .lock()
        .await
        .dispatch(OrderRequestEvent {
            req_type: Some("ExecPositionModeCheck".to_string()),
            endpoint: endpoint.to_string(),
            method: "GET".to_string(),
            params: Vec::new(),
            weight: Some(30),
            account: None,
            req_id: None,
            counts_toward_order_limit: false,
            recv_window_ms: None,
        })
        .await
        .with_context(|| format!("Exec position mode check GET {endpoint} failed"))?;
    if !(200..300).contains(&response.status) {
        bail!(
            "Exec position mode check GET {endpoint} status={} body={}",
            response.status,
            truncate(&response.body)
        );
    }
    if parse_dual_side_position(&response.body)? {
        bail!(
            "Exec requires one-way position mode but {} account is in hedge (dualSidePosition=true) mode; \
             switch it with scripts/set_binance_um_position_mode.py --mode ONE_WAY before starting trade_engine",
            venue.data_pub_slug()
        );
    }
    info!(
        "Exec position mode check pass: venue={} endpoint={} dualSidePosition=false",
        venue.data_pub_slug(),
        endpoint
    );
    Ok(())
}

/// Fails unless an OKX `account/config` document reports `posMode=net_mode`.
pub fn ensure_okx_net_mode(config: &Value) -> Result<()> {
    let pos_mode = config
        .get("data")
        .and_then(Value::as_array)
        .and_then(|data| data.first())
        .and_then(|item| item.get("posMode"))
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("okex account/config lacks data[0].posMode"))?;
    if pos_mode != "net_mode" {
        bail!(
            "Exec requires OKX one-way position mode (posMode=net_mode) but account is {pos_mode}; \
             switch it before starting trade_engine"
        );
    }
    info!("Exec position mode check pass: venue=okex-futures posMode=net_mode");
    Ok(())
}

fn truncate(body: &str) -> String {
    const MAX: usize = 256;
    if body.len() <= MAX {
        body.to_string()
    } else {
        format!("{}...(truncated)", &body[..body.floor_char_boundary(MAX)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_binance_endpoint_per_venue_and_mode() {
        assert_eq!(
            binance_position_mode_endpoint(
                TradingVenue::BinanceFutures,
                BinanceAccountMode::Standard
            ),
            Some("/fapi/v1/positionSide/dual")
        );
        assert_eq!(
            binance_position_mode_endpoint(
                TradingVenue::BinanceFutures,
                BinanceAccountMode::Unified
            ),
            Some("/papi/v1/um/positionSide/dual")
        );
        assert_eq!(
            binance_position_mode_endpoint(
                TradingVenue::BinanceCoinFutures,
                BinanceAccountMode::Standard
            ),
            Some("/dapi/v1/positionSide/dual")
        );
        assert_eq!(
            binance_position_mode_endpoint(
                TradingVenue::BinanceCoinFutures,
                BinanceAccountMode::Unified
            ),
            Some("/papi/v1/cm/positionSide/dual")
        );
        assert_eq!(
            binance_position_mode_endpoint(
                TradingVenue::BinanceMargin,
                BinanceAccountMode::Unified
            ),
            None
        );
    }

    #[test]
    fn parses_dual_side_flag() {
        assert!(!parse_dual_side_position(r#"{"dualSidePosition":false}"#).unwrap());
        assert!(parse_dual_side_position(r#"{"dualSidePosition":true}"#).unwrap());
        assert!(parse_dual_side_position(r#"{"code":-2015,"msg":"x"}"#).is_err());
    }

    #[test]
    fn okx_requires_net_mode() {
        let net: Value =
            serde_json::from_str(r#"{"code":"0","data":[{"acctLv":"3","posMode":"net_mode"}]}"#)
                .unwrap();
        assert!(ensure_okx_net_mode(&net).is_ok());
        let hedge: Value = serde_json::from_str(
            r#"{"code":"0","data":[{"acctLv":"3","posMode":"long_short_mode"}]}"#,
        )
        .unwrap();
        assert!(ensure_okx_net_mode(&hedge).is_err());
        let missing: Value = serde_json::from_str(r#"{"code":"0","data":[{}]}"#).unwrap();
        assert!(ensure_okx_net_mode(&missing).is_err());
    }
}
