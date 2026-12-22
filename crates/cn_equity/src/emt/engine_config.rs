use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    pub sdk_library: PathBuf,
    pub log_dir: PathBuf,
    pub gateway: SocketAddrV4,
    pub local_ip: Ipv4Addr,
    pub user_env: String,
    pub password_env: String,
    pub client: u8,
    pub udp: bool,
    pub event_capacity: usize,
    /// Core for the engine thread, which then spins. Omit to sleep when idle.
    pub cpu: Option<usize>,
    /// Pause between two rounds of fund and position queries.
    pub query_seconds: u64,
}
impl EngineConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read configuration {}", path.display()))?;
        let config: Self = toml::from_str(&text).context("parse configuration")?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.sdk_library.is_absolute() && self.log_dir.is_absolute(),
            "absolute EMT SDK and log paths required"
        );
        ensure!(
            !self.user_env.is_empty() && !self.password_env.is_empty(),
            "EMT credential variable names required"
        );
        ensure!(
            !self.gateway.ip().is_unspecified() && self.gateway.port() != 0,
            "EMT gateway address required"
        );
        ensure!(!self.local_ip.is_unspecified(), "EMT local IP required");
        ensure!(
            (1..=127).contains(&self.client),
            "EMT client slot must be 1..=127"
        );
        ensure!(self.event_capacity > 0, "event_capacity must be positive");
        ensure!(self.query_seconds > 0, "query_seconds must be positive");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_is_valid() {
        let text = include_str!("../../../../config/emt_engine.example.toml");
        let mut config: EngineConfig = toml::from_str(text).unwrap();
        config.validate().unwrap();
        config.client = 0;
        assert!(config.validate().is_err());
    }
}
