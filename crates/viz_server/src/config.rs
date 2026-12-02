use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct VizCfg {
    #[serde(default)]
    pub servers: Vec<VizServerCfg>,
}

impl VizCfg {
    pub async fn load<P: AsRef<Path>>(path: P) -> Result<Self> {
        let data = tokio::fs::read_to_string(path).await?;
        let cfg: Self = toml::from_str(&data)?;
        anyhow::ensure!(
            !cfg.servers.is_empty(),
            "viz config: missing required `[[servers]]` entries"
        );
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        for server in &self.servers {
            let exec = &server.exec_pre_trade;
            if !exec.enabled {
                continue;
            }
            anyhow::ensure!(
                !exec.namespace.trim().is_empty(),
                "Exec Viz requires an explicit namespace"
            );
            let venue = runtime_common::exec_market::parse_venue(&exec.venue)?;
            if venue.is_cqg() {
                exec.cqg_account_id()?;
            }
            if let Some(configured) = runtime_common::exec_market::configured_venue()? {
                anyhow::ensure!(
                    venue == configured,
                    "Exec Viz venue must match EXEC_VENUE / EXEC_START_VENUE"
                );
            }
            anyhow::ensure!(
                !server.pre_trade.enabled,
                "Exec Viz cannot subscribe to normal pre-trade channels"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct VizServerCfg {
    #[serde(default)]
    pub http: HttpCfg,
    /// IPC namespaces (IPC_NAMESPACE groups) to subscribe for this server.
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub pre_trade: PreTradeSrcCfg,
    #[serde(default)]
    pub exec_pre_trade: ExecPreTradeSrcCfg,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HttpCfg {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_ws_path")]
    pub ws_path: String,
}

impl Default for HttpCfg {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            port: default_port(),
            ws_path: default_ws_path(),
        }
    }
}

fn default_bind() -> String {
    "0.0.0.0".to_string()
}
const fn default_port() -> u16 {
    8801
}
fn default_ws_path() -> String {
    "/ws".to_string()
}

const fn default_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct PreTradeSrcCfg {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Optional namespaces override for pre-trade resample subscription.
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub instances: Vec<PreTradeInstanceCfg>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PreTradeInstanceCfg {
    pub label: String,
    #[serde(default)]
    pub namespace: Option<String>,
    pub exposure_channel: String,
    pub risk_channel: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ExecPreTradeSrcCfg {
    #[serde(default)]
    pub enabled: bool,
    /// Exec 必须显式使用独立 namespace，不继承 server.namespaces。
    #[serde(default)]
    pub namespace: String,
    /// Exactly one configured market; required when Exec Viz is enabled.
    #[serde(default)]
    pub venue: String,
    /// Expected account identity, required only for CQG Exec.
    pub cqg_account_id: Option<i32>,
    /// Optional local config server proxied under `/config/` on the dashboard.
    #[serde(default)]
    pub config_proxy_url: Option<String>,
}

impl ExecPreTradeSrcCfg {
    pub(crate) fn cqg_account_id(&self) -> Result<i32> {
        self.cqg_account_id.filter(|&id| id > 0).ok_or_else(|| {
            anyhow::anyhow!("CQG Exec Viz requires a positive exec_pre_trade.cqg_account_id")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::VizCfg;

    #[test]
    fn cqg_exec_requires_positive_account_binding() {
        let mut cfg: VizCfg = toml::from_str(
            r#"
            [[servers]]
            [servers.pre_trade]
            enabled = false
            [servers.exec_pre_trade]
            enabled = true
            namespace = "cqg_fixture"
            venue = "cme-futures"
            "#,
        )
        .unwrap();
        let exec = &mut cfg.servers[0].exec_pre_trade;
        assert!(exec.cqg_account_id().is_err());
        exec.cqg_account_id = Some(0);
        assert!(exec.cqg_account_id().is_err());
        exec.cqg_account_id = Some(42);
        assert_eq!(exec.cqg_account_id().unwrap(), 42);
    }

    #[test]
    fn exec_viz_requires_one_explicit_market() {
        let mut cfg: VizCfg = toml::from_str(
            r#"
            [[servers]]
            [servers.pre_trade]
            enabled = false
            [servers.exec_pre_trade]
            enabled = true
            namespace = "exec_coin"
        "#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());
        cfg.servers[0].exec_pre_trade.venue = "binance-margin".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn exec_pre_trade_namespace_is_explicit_and_disabled_by_default() {
        let cfg: VizCfg = toml::from_str(
            r#"
                [[servers]]
                namespaces = ["normal_trade"]
            "#,
        )
        .unwrap();

        assert!(!cfg.servers[0].exec_pre_trade.enabled);
        assert!(cfg.servers[0].exec_pre_trade.namespace.is_empty());
        assert!(cfg.servers[0].exec_pre_trade.config_proxy_url.is_none());
    }

    #[test]
    fn parses_dedicated_exec_pre_trade_namespace() {
        let cfg: VizCfg = toml::from_str(
            r#"
                [[servers]]

                [servers.pre_trade]
                enabled = false

                [servers.exec_pre_trade]
                enabled = true
                namespace = "cta_exec_trade"
                venue = "binance-coin-futures"
                config_proxy_url = "http://127.0.0.1:18161"
            "#,
        )
        .unwrap();

        assert!(cfg.servers[0].exec_pre_trade.enabled);
        assert_eq!(cfg.servers[0].exec_pre_trade.namespace, "cta_exec_trade");
        assert_eq!(cfg.servers[0].exec_pre_trade.venue, "binance-coin-futures");
        assert_eq!(
            cfg.servers[0].exec_pre_trade.config_proxy_url.as_deref(),
            Some("http://127.0.0.1:18161")
        );
        assert!(!cfg.servers[0].pre_trade.enabled);
        assert!(cfg.servers[0].namespaces.is_empty());
    }
}
