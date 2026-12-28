use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;

/// Written by `scripts/tf_mkt/gen_symbols.py`; `assets` order defines `TfMsg::asset`.
#[derive(Debug, Deserialize)]
pub struct SymbolTable {
    pub generated_ms: i64,
    pub assets: Vec<Asset>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Asset {
    #[serde(default)]
    pub kind: String,
    pub asset: String,
    pub bn: String,
    #[serde(default)]
    pub spot: Vec<String>,
    pub bitget: Option<String>,
    pub gate: Option<String>,
    pub gate_size: Option<f64>,
    pub bybit: Option<String>,
    #[serde(default)]
    pub peers: Vec<(String, i8)>,
}

impl SymbolTable {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
        let table: Self =
            serde_json::from_slice(&raw).with_context(|| format!("parse {}", path.display()))?;
        table.validate()?;
        Ok(table)
    }

    fn validate(&self) -> Result<()> {
        if self.assets.is_empty() || self.assets.len() > usize::from(u16::MAX) {
            bail!("symbol table has {} assets", self.assets.len());
        }
        let mut seen = HashSet::new();
        for asset in &self.assets {
            if !seen.insert(asset.asset.as_str()) {
                bail!("duplicate asset {}", asset.asset);
            }
            if asset.gate.is_some() && !asset.gate_size.is_some_and(|v| v.is_finite() && v > 0.0) {
                bail!(
                    "{} has a Gate contract without a contract size",
                    asset.asset
                );
            }
        }
        Ok(())
    }

    /// Resolved peer indices with direction, per asset.
    pub fn peers(&self) -> Result<Vec<Vec<(usize, f64)>>> {
        let index: HashMap<&str, usize> = self
            .assets
            .iter()
            .enumerate()
            .map(|(i, a)| (a.asset.as_str(), i))
            .collect();
        self.assets
            .iter()
            .map(|asset| {
                asset
                    .peers
                    .iter()
                    .map(|(name, sign)| {
                        let i = *index
                            .get(name.as_str())
                            .with_context(|| format!("{}: unknown peer {name}", asset.asset))?;
                        Ok((i, f64::from(*sign)))
                    })
                    .collect()
            })
            .collect()
    }
}
