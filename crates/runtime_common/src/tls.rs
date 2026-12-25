//! One TLS client configuration per process.
//!
//! Building a connector parses the system CA bundle, which takes milliseconds.
//! Doing that on every reconnect stalls whatever else shares the thread.
use anyhow::{Context, Result};
use std::sync::OnceLock;

static CONNECTOR: OnceLock<native_tls::TlsConnector> = OnceLock::new();

pub fn shared_connector() -> Result<tokio_native_tls::TlsConnector> {
    Ok(shared_native_connector()?.into())
}

pub fn shared_native_connector() -> Result<native_tls::TlsConnector> {
    if let Some(connector) = CONNECTOR.get() {
        return Ok(connector.clone());
    }
    let built = native_tls::TlsConnector::builder()
        .build()
        .context("build tls connector")?;
    Ok(CONNECTOR.get_or_init(|| built).clone())
}
