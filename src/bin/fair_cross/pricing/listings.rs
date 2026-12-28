//! 冷启动时把原生标的、市场和单位映射成三个权限位。热路径不查字符串表。
use super::*;
use crate::tf_mkt::symbols::Asset;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Listing {
    kind: String,
    bn: String,
    bitget: Option<String>,
    gate: Option<String>,
    gate_size: Option<f64>,
    bybit: Option<String>,
}
type Listings = BTreeMap<String, Listing>;

pub(super) fn load() -> Result<Listings> {
    Ok(serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/crates/fair_cross/listings.json"
    )))?)
}

pub(super) fn routes(table: &Listings, a: &Asset, replay: bool) -> Result<[bool; 3]> {
    let Some(row) = table.get(&a.asset) else {
        ensure!(replay, "no verified listing for {}", a.asset);
        return Ok([a.bitget.is_some(), a.gate.is_some(), a.bybit.is_some()]);
    };
    ensure!(
        row.bn == a.bn && (row.kind == a.kind || (replay && a.kind.is_empty())),
        "reference market mismatch for {}",
        a.asset
    );
    let enabled = [
        a.bitget.is_some() && row.bitget == a.bitget,
        a.gate.is_some() && row.gate == a.gate && row.gate_size == a.gate_size,
        a.bybit.is_some() && row.bybit == a.bybit,
    ];
    ensure!(
        enabled[0] || enabled[1],
        "no same-market entry for {}",
        a.asset
    );
    Ok(enabled)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn market_and_contract_identity_precede_any_signal() {
        let db = load().unwrap();
        let make = |name: &str, kind: &str| {
            serde_json::from_value::<Asset>(serde_json::json!({
                "asset":name, "kind":kind, "bn":format!("{name}USDT"),
                "bitget":format!("{name}USDT"), "gate":format!("{name}_USDT"),
                "gate_size":0.01, "bybit":format!("{name}USDT")
            }))
            .unwrap()
        };
        for replay in [false, true] {
            assert!(routes(&db, &make("JD", "HK_EQUITY"), replay).is_err());
            assert!(routes(&db, &make("JD", "EQUITY"), replay).is_err());
        }
        assert!(routes(&db, &make("UNVERIFIED", "EQUITY"), false).is_err());
        let mut a = make("AAPL", "EQUITY");
        assert_eq!(routes(&db, &a, false).unwrap(), [true; 3]);
        a.bybit = Some("JDUSDT".into());
        a.gate_size = Some(1.);
        assert_eq!(routes(&db, &a, false).unwrap(), [true, false, false]);
        assert!(routes(&db, &make("AAPL", "HK_EQUITY"), false).is_err());
        for (name, kind) in [("ZHIPU", "HK_EQUITY"), ("CXMT", "CN_EQUITY")] {
            assert!(routes(&db, &make(name, kind), false).unwrap()[0]);
        }
    }
}
