use super::mdl::{symbol, Market};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use std::net::SocketAddrV4;
use std::path::Path;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The company feeder's SSE/SZSE L2 port.
    pub endpoint: SocketAddrV4,
    /// iceoryx2 service that carries the books.
    pub service: String,
    /// `600000.SH`, `000001.SZ`; empty means every security.
    pub securities: Vec<String>,
    /// Core for the only thread. Omit to leave it unbound.
    pub cpu: Option<usize>,
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = toml::from_str(
            &std::fs::read_to_string(path)
                .with_context(|| format!("read Tonglian L2 config {}", path.display()))?,
        )
        .context("parse Tonglian L2 config")?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        let ip = self.endpoint.ip();
        ensure!(
            (ip.is_private() || ip.is_loopback()) && self.endpoint.port() != 0,
            "the Tonglian feeder requires a private IPv4 address and a port"
        );
        ensure!(!self.service.is_empty(), "service name required");
        self.tracked().map(drop)
    }
    pub fn tracked(&self) -> Result<Vec<(Market, [u8; 6])>> {
        self.securities.iter().map(|name| security(name)).collect()
    }
}
fn security(name: &str) -> Result<(Market, [u8; 6])> {
    let (code, market) = name.split_once('.').unwrap_or((name, ""));
    let market = match market {
        "SH" => Market::Sse,
        "SZ" => Market::Szse,
        _ => bail!("security {name} needs a .SH or .SZ suffix"),
    };
    Ok((market, symbol(code.as_bytes())?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../../config/tonglian_l2.example.toml");

    #[test]
    fn example_is_valid() {
        let config: Config = toml::from_str(EXAMPLE).unwrap();
        config.validate().unwrap();
        assert_eq!(config.tracked().unwrap(), []);
    }
    #[test]
    fn securities_need_a_market() {
        assert_eq!(security("000001.SZ").unwrap(), (Market::Szse, *b"000001"));
        for name in ["000001", "000001.XX", "1.SZ", "00000A.SH"] {
            assert!(security(name).is_err());
        }
    }
}
