//! 只订阅已有公共行情。配置、模型校验、索引及内存分配均在接收循环之前。
pub mod feed;
mod ipc;
mod listings;
mod replay;

use crate::tf_mkt::{msg::symbol_bytes, symbols::SymbolTable};
use anyhow::{ensure, Context, Result};
use fair_cross::{
    cross_section::UsMarket, midnight, Bar, Baseline, Pricing, Prior, Setup, Venue, DAY_US,
};
use feed::{Engine, Target};
use runtime_common::time_util::get_timestamp_us;
use serde::{de::DeserializeOwned, Deserialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    day: String,
    symbols: PathBuf,
    targets: Vec<Model>,
    us: Option<UsFiles>,
    discovery: Option<DiscoveryConfig>,
    #[serde(default)]
    shared_price: bool,
    #[serde(default)]
    bybit_reference: bool,
    #[serde(default)]
    online: bool,
    basis_min_periods: Option<u8>,
    spot_min_periods: Option<u8>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiscoveryConfig {
    assets: Vec<String>,
    open_us: Option<i64>,
    release: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    asset: String,
    center: Option<PathBuf>,
    baseline: Option<PathBuf>,
    spot: Option<Spot>,
    #[serde(default)]
    bars: Vec<Seed>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spot {
    symbol: String,
    scale: f64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsFiles {
    release: PathBuf,
    mapping: PathBuf,
    baselines: Option<PathBuf>,
}
#[derive(Deserialize)]
struct Seed {
    venue: String,
    #[serde(flatten)]
    bar: Bar,
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

// TfMsg 只携带原代码的前 16 字节，asset 序号来自完整表。无关标的仍须核验
// 身份和序列，不能删行重排。目标和它的截面成分必须能完整表示。
fn validate_symbols<'a>(
    table: &'a SymbolTable,
    targets: impl Iterator<Item = &'a str>,
) -> Result<()> {
    let mut required: HashSet<_> = targets.collect();
    let members: Vec<_> = table
        .assets
        .iter()
        .filter(|a| required.contains(a.asset.as_str()))
        .flat_map(|a| a.peers.iter().map(|(name, _)| name.as_str()))
        .collect();
    required.extend(members);
    let mut seen = HashSet::new();
    let mut wire = HashSet::new();
    for a in &table.assets {
        let required = required.contains(a.asset.as_str());
        for (i, s) in std::iter::once((0, &a.bn))
            .chain(a.spot.iter().map(|s| (1, s)))
            .chain(a.bitget.iter().map(|s| (2, s)))
            .chain(a.gate.iter().map(|s| (3, s)))
            .chain(a.bybit.iter().map(|s| (4, s)))
        {
            ensure!(
                !s.is_empty()
                    && (!required || s.len() <= 16)
                    && s.is_ascii()
                    && !s.contains('\0')
                    && seen.insert((i, s.replace('_', "")))
                    && wire.insert((i, symbol_bytes(s))),
                "ambiguous or truncated native instrument {s}"
            );
        }
    }
    Ok(())
}

pub fn load(path: &Path, replay: bool, now: i64) -> Result<Engine> {
    let config: Config = read(path)?;
    ensure!(
        config.online || (config.basis_min_periods.is_none() && config.spot_min_periods.is_none()),
        "basis_min_periods requires online pricing"
    );
    ensure!(
        !config.bybit_reference || config.shared_price,
        "Bybit reference requires shared pricing"
    );
    let root = path.parent().context("invalid pricing path")?;
    let day = midnight(&config.day)?;
    ensure!(
        (day..day + DAY_US).contains(&now),
        "pricing input outside configured UTC day"
    );
    let table = SymbolTable::load(&root.join(config.symbols))?;
    let listings = listings::load()?;
    ensure!(
        table.generated_ms > 0 && table.generated_ms <= now / 1000,
        "symbol snapshot unavailable at startup"
    );
    let peers = table.peers()?;
    validate_symbols(&table, config.targets.iter().map(|m| m.asset.as_str()))?;
    let assets: Vec<_> = table.assets.iter().map(|a| a.asset.clone()).collect();
    // 盘前一次性读取。SIP 使用专用的 u16 特征副本，不覆盖 Online Ridge。
    let mut sip_baselines: BTreeMap<String, Baseline> = match config.us.as_ref() {
        Some(files) if config.online => {
            let path = files
                .baselines
                .as_ref()
                .context("online SIP needs baselines")?;
            read(&root.join(path))?
        }
        _ => BTreeMap::new(),
    };
    let mut discovery_assets = HashSet::new();
    let mut discovery_release: Option<fair_cross::discovery::Release> = None;
    let mut discovery_open = None;
    if let Some(cfg) = &config.discovery {
        discovery_open = cfg.open_us;
        discovery_assets.extend(cfg.assets.iter().map(String::as_str));
        ensure!(
            !cfg.assets.is_empty() && discovery_assets.len() == cfg.assets.len(),
            "empty or duplicate discovery asset"
        );
        if let Some(path) = &cfg.release {
            let r: fair_cross::discovery::Release = read(&root.join(path))?;
            r.validate(&config.day)?;
            discovery_release = Some(r);
        }
    }
    let mut targets: Vec<Option<Target>> = (0..assets.len()).map(|_| None).collect();
    ensure!(!config.targets.is_empty(), "empty pricing list");
    for m in config.targets {
        let id = assets
            .iter()
            .position(|s| *s == m.asset)
            .with_context(|| format!("unknown asset {}", m.asset))?;
        ensure!(targets[id].is_none(), "duplicate target {}", m.asset);
        let a = &table.assets[id];
        let basket: BTreeMap<_, _> = a.peers.iter().cloned().collect();
        ensure!(
            basket.len() == a.peers.len() && basket.len() <= 64,
            "duplicate or oversized peer basket"
        );
        if let Some(s) = &m.spot {
            ensure!(a.spot.contains(&s.symbol), "unmapped Spot for {}", m.asset)
        }
        // 真实 IPC 要求名册命中，离线合成标的可使用文件内的独立数据。
        let [bitget, gate, bybit] = listings::routes(&listings, a, replay)?;
        let setup = || Setup {
            day: &config.day,
            asset: &a.asset,
            instrument: &a.bn,
            peers: &basket,
            asset_id: id,
            bitget,
            gate,
            spot_scale: m.spot.as_ref().map(|s| s.scale),
            replay,
        };
        ensure!(
            !config.online || (m.center.is_none() && m.baseline.is_none()),
            "online mode cannot override an explicit center or baseline"
        );
        let prior: Option<Prior> = m.center.map(|p| read(&root.join(p))).transpose()?;
        let baseline = m
            .baseline
            .map(|p| read::<Baseline>(&root.join(p)))
            .transpose();
        let mut pricing = if config.online {
            Pricing::online_with_inputs(
                setup(),
                config.basis_min_periods,
                config.spot_min_periods,
                sip_baselines.remove(&m.asset),
            )?
        } else {
            match baseline.and_then(|b| Pricing::new(setup(), prior.as_ref(), b)) {
                Ok(p) => p,
                Err(e) => {
                    let p = Pricing::new(setup(), prior.as_ref(), None)
                        .with_context(|| format!("{} pricing", m.asset))?;
                    eprintln!("{} baseline disabled: {e:#}", m.asset);
                    p
                }
            }
        };
        if discovery_assets.remove(m.asset.as_str()) {
            pricing.enable_discovery(discovery_open, discovery_release.as_ref())?;
        }
        if config.shared_price {
            pricing.enable_shared(config.bybit_reference && bybit)?;
        }
        for seed in m.bars {
            let v = match seed.venue.as_str() {
                "bitget" => Venue::Bitget,
                "gate" => Venue::Gate,
                "spot" => Venue::Spot,
                _ => anyhow::bail!("invalid seed venue"),
            };
            ensure!(
                pricing.bar(v, now, seed.bar),
                "invalid, duplicate or unreleased paired minute for {}",
                m.asset
            );
        }
        targets[id] = Some(Target::new(
            pricing,
            m.spot.map(|s| symbol_bytes(&s.symbol)),
        ));
    }
    ensure!(
        discovery_assets.is_empty(),
        "discovery asset outside pricing targets"
    );
    ensure!(
        sip_baselines.is_empty(),
        "SIP baseline outside pricing targets"
    );
    let us = config.us.and_then(|p| {
        let result = read(&root.join(p.release)).and_then(|release| {
            UsMarket::load(&config.day, &assets, release, read(&root.join(p.mapping))?)
        });
        match result {
            Ok(u) => Some(u),
            Err(e) => {
                eprintln!("US adjustment disabled: {e:#}");
                None
            }
        }
    });
    if config.online {
        if let Some(m) = &us {
            ensure!(targets.iter().enumerate().any(|(i,t)| m.eligible(i)
                && t.as_ref().is_some_and(|t| t.has_sip_baseline())),
                "no eligible SIP route with a matching baseline");
        }
    }
    Ok(Engine::new(day, table, peers, targets, us))
}

pub type AuditConfig = Option<(PathBuf, super::audit::Identity)>;
pub fn run(
    path: &Path,
    events: Option<PathBuf>,
    seconds: Option<u64>,
    audit: AuditConfig,
) -> Result<()> {
    match (events, seconds) {
        (Some(file), None) => replay::run(path, &file, audit),
        (None, Some(n)) => ipc::run(load(path, false, get_timestamp_us())?.with_audit(audit)?, n),
        _ => anyhow::bail!("select --events or --ipc-seconds"),
    }
}

#[cfg(test)]
mod tests {
    use super::{validate_symbols, SymbolTable};

    #[test]
    fn unrelated_long_name_does_not_remap_targets_or_allow_collisions() {
        let mut t: SymbolTable = serde_json::from_str(
            r#"{"generated_ms":1,"assets":[
            {"asset":"CSOPSKHYNIX2L","bn":"CSOPSKHYNIX2LUSDT"},
            {"asset":"XAU","bn":"XAUUSDT","peers":[["XAG",1]]},
            {"asset":"XAG","bn":"XAGUSDT"}]}"#,
        )
        .unwrap();
        let check = |t: &SymbolTable| validate_symbols(t, ["XAU"].into_iter());
        assert!(check(&t).is_ok());
        assert_eq!(t.peers().unwrap()[1], vec![(2, 1.)]);
        assert!(validate_symbols(&t, ["CSOPSKHYNIX2L"].into_iter()).is_err());
        t.assets[1].peers.push(("CSOPSKHYNIX2L".into(), 1));
        assert!(check(&t).is_err());
        t.assets[1].peers.pop();
        t.assets[1].bn = "CSOPSKHYNIX2LUSD".into();
        assert!(check(&t).is_err());
        t.assets[1].bn = "XAG_USDT".into();
        assert!(check(&t).is_err());
    }
}
