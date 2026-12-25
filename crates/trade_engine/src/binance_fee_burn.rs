use crate::config::RestConstants;
use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use log::info;
use sha2::Sha256;
use std::{collections::BTreeMap, net::IpAddr};

type HmacSha256 = Hmac<Sha256>;

fn sign_binance_query(params: &BTreeMap<String, String>, api_secret: &str) -> Result<String> {
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in params.iter() {
        ser.append_pair(k, v);
    }
    let query = ser.finish();

    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid binance secret"))?;
    mac.update(query.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    Ok(format!("{}&signature={}", query, sig))
}

fn build_binance_fee_burn_client(local_ip: Option<IpAddr>) -> Result<reqwest::Client> {
    let builder = runtime_common::rest::client_builder();
    let builder = if let Some(ip) = local_ip {
        builder.local_address(ip)
    } else {
        builder
    };
    builder
        .build()
        .context("build feeBurn reqwest client failed")
}

async fn fetch_binance_fee_burn(
    api_key: &str,
    api_secret: &str,
    base_url: &str,
    local_ip: Option<IpAddr>,
) -> Result<bool> {
    let mut params: BTreeMap<String, String> = BTreeMap::new();
    params.insert(
        "timestamp".to_string(),
        chrono::Utc::now().timestamp_millis().to_string(),
    );
    params.insert(
        "recvWindow".to_string(),
        RestConstants::RECV_WINDOW_MS.to_string(),
    );
    let query = sign_binance_query(&params, api_secret)?;
    let full_url = format!("{}/fapi/v1/feeBurn?{}", base_url, query);
    let client = build_binance_fee_burn_client(local_ip)?;
    info!(
        "feeBurn check request local_ip={}",
        local_ip
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "system-default".to_string())
    );
    let request = client.get(&full_url).header("X-MBX-APIKEY", api_key);
    let (status, body) = runtime_common::rest::fetch_text(request).await?;
    if !(200..300).contains(&status) {
        return Err(anyhow::anyhow!(
            "feeBurn check http status={} body={}",
            status,
            body
        ));
    }
    info!("feeBurn check response: {}", body);
    let v: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| anyhow::anyhow!("feeBurn parse json error: {e} body={body}"))?;
    let fee_burn = match v.get("feeBurn") {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => {
            matches!(s.trim(), "true" | "TRUE" | "True")
        }
        _ => {
            return Err(anyhow::anyhow!(
                "feeBurn field missing or invalid: {}",
                body
            ))
        }
    };
    Ok(fee_burn)
}

async fn enable_binance_fee_burn(
    api_key: &str,
    api_secret: &str,
    base_url: &str,
    local_ip: Option<IpAddr>,
) -> Result<()> {
    let mut params: BTreeMap<String, String> = BTreeMap::new();
    params.insert("feeBurn".to_string(), "true".to_string());
    params.insert(
        "timestamp".to_string(),
        chrono::Utc::now().timestamp_millis().to_string(),
    );
    params.insert(
        "recvWindow".to_string(),
        RestConstants::RECV_WINDOW_MS.to_string(),
    );
    let query = sign_binance_query(&params, api_secret)?;
    let full_url = format!("{}/fapi/v1/feeBurn?{}", base_url, query);
    let client = build_binance_fee_burn_client(local_ip)?;
    info!(
        "feeBurn enable request local_ip={}",
        local_ip
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "system-default".to_string())
    );
    let request = client.post(&full_url).header("X-MBX-APIKEY", api_key);
    let (status, body) = runtime_common::rest::fetch_text(request).await?;
    if !(200..300).contains(&status) {
        return Err(anyhow::anyhow!(
            "feeBurn enable http status={} body={}",
            status,
            body
        ));
    }
    info!("feeBurn enable response: {}", body);
    let v: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| anyhow::anyhow!("feeBurn enable parse json error: {e} body={body}"))?;
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
    if code != 200 {
        return Err(anyhow::anyhow!("feeBurn enable failed: {}", body));
    }
    Ok(())
}

/// Turns the BNB fee discount on for a STANDARD UM account if it is off.
pub async fn ensure_enabled(
    api_key: &str,
    api_secret: &str,
    base_url: &str,
    local_ip: Option<IpAddr>,
) -> Result<()> {
    let fee_burn = fetch_binance_fee_burn(api_key, api_secret, base_url, local_ip).await?;
    if fee_burn {
        return Ok(());
    }
    info!("feeBurn=false detected; attempting to enable...");
    enable_binance_fee_burn(api_key, api_secret, base_url, local_ip).await?;
    let fee_burn_after = fetch_binance_fee_burn(api_key, api_secret, base_url, local_ip).await?;
    if !fee_burn_after {
        return Err(anyhow::anyhow!("feeBurn still false after enable attempt"));
    }
    Ok(())
}
