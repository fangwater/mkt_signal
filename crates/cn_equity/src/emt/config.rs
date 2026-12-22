use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub sdk_library: PathBuf,
    pub log_file: PathBuf,
    pub gateway: SocketAddrV4,
    pub user_env: String,
    pub password_env: String,
    /// Core for the publishing thread, which then spins; must not carry an SDK
    /// thread. Omit to sleep when idle.
    pub business_cpu: Option<usize>,
    /// Per-market queue between SDK callbacks and the consumer.
    pub tick_capacity: usize,
    pub snap_capacity: usize,
    pub channels: Vec<Channel>,
}
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum QuoteType {
    SzseSnap,
    SzseTick,
    SseSnap,
    SseTick,
}
impl QuoteType {
    /// `EMQType` in quote_struct_lv2.h.
    pub fn sdk_value(self) -> i32 {
        match self {
            Self::SzseSnap => 0,
            Self::SzseTick => 1,
            Self::SseSnap => 6,
            Self::SseTick => 7,
        }
    }
}
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReceiveMode {
    Normal,
    /// Solarflare ef_vi.
    Efvi,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Channel {
    pub quote_type: QuoteType,
    pub mode: ReceiveMode,
    pub interface: String,
    pub multicast: SocketAddrV4,
    /// Omit to leave the SDK thread unbound.
    pub rx_cpu: Option<u16>,
    pub handle_cpu: Option<u16>,
    /// Receive memory in units of 4 MB.
    pub rx_buffer: i32,
    /// SDK internal queue length in units of 1024.
    pub queue: i32,
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = toml::from_str(
            &std::fs::read_to_string(path)
                .with_context(|| format!("read EMT L2 config {}", path.display()))?,
        )
        .context("parse EMT L2 config")?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.sdk_library.is_absolute() && self.log_file.is_absolute(),
            "absolute EMT SDK and log paths required"
        );
        ensure!(
            !self.user_env.is_empty() && !self.password_env.is_empty(),
            "EMT credential variable names required"
        );
        ensure!(
            self.tick_capacity.is_power_of_two() && self.snap_capacity.is_power_of_two(),
            "EMT queue capacities must be powers of two"
        );
        ensure!(!self.channels.is_empty(), "no EMT L2 channels configured");
        let mut seen = std::collections::HashSet::new();
        for channel in &self.channels {
            ensure!(
                channel.multicast.ip().is_multicast() && channel.multicast.port() != 0,
                "{} is not a multicast endpoint",
                channel.multicast
            );
            ensure!(
                !channel.interface.is_empty()
                    && channel.interface.len() < 16
                    && channel.interface.is_ascii(),
                "invalid network interface name"
            );
            ensure!(
                (1..=1024).contains(&channel.rx_buffer) && (1..=65_536).contains(&channel.queue),
                "EMT channel rx_buffer or queue out of range"
            );
            ensure!(
                channel.rx_cpu.is_none() || channel.rx_cpu != channel.handle_cpu,
                "EMT receive and handler threads need different CPUs"
            );
            for cpu in [channel.rx_cpu, channel.handle_cpu].into_iter().flatten() {
                ensure!(
                    self.business_cpu != Some(cpu.into()),
                    "business_cpu {cpu} also carries an EMT SDK thread"
                );
            }
            ensure!(
                seen.insert((
                    channel.quote_type,
                    channel.multicast,
                    channel.interface.as_str()
                )),
                "duplicate EMT channel {}",
                channel.multicast
            );
        }
        ensure!(
            *self.gateway.ip() != Ipv4Addr::UNSPECIFIED && self.gateway.port() != 0,
            "EMT gateway address required"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../../config/emt_l2.example.toml");

    #[test]
    fn example_is_valid() {
        let config: Config = toml::from_str(EXAMPLE).unwrap();
        config.validate().unwrap();
        assert_eq!(config.channels.len(), 4);
    }
    #[test]
    fn rejects_unsafe_channels() {
        let base: Config = toml::from_str(EXAMPLE).unwrap();
        let broken = |change: fn(&mut Config)| {
            let mut config = base.clone();
            change(&mut config);
            config.validate().is_err()
        };
        assert!(broken(
            |c| c.channels[0].multicast = "10.0.0.1:1".parse().unwrap()
        ));
        assert!(broken(|c| c.channels[0].rx_cpu = c.channels[0].handle_cpu));
        assert!(broken(
            |c| c.business_cpu = c.channels[0].rx_cpu.map(Into::into)
        ));
        assert!(broken(|c| c.channels[1] = c.channels[0].clone()));
        assert!(broken(|c| c.channels.clear()));
    }
}
