//! Product sectors (2026-12-16 table). Each sector may carry its own v3
//! combination thresholds and lots; a product's own `aggregate` settings
//! still take precedence.
use crate::cta_perp::config::CombinationConfig;
use serde::{Deserialize, Serialize};

pub const NAMES: [&str; 9] = [
    "化工",
    "黑色",
    "有色",
    "油脂",
    "贵金属",
    "橡胶",
    "硅",
    "股指",
    "国债",
];

const PRODUCTS: [&[&str]; 9] = [
    &[
        "TA", "PX", "PR", "EG", "PF", "MA", "L", "PP", "V", "PG", "PL",
    ],
    &["RB", "HC", "J", "JM", "FG", "SA", "AO", "SH", "SF", "SM"],
    &["CU", "BC", "AL", "AD", "ZN", "NI", "SN", "SS", "PT"],
    &["A", "B", "M", "Y", "OI", "RM"],
    &["AU", "AG", "PD"],
    &["RU", "NR", "BR"],
    &["LC", "PS", "SI"],
    &["IF", "IH", "IC", "IM"],
    &["T", "TF", "TL", "TS"],
];

/// Products outside the table, listed after every sector on the panel.
pub const OTHER: &str = "其他";

/// The panel's sector of a product: its table sector, else [`OTHER`].
pub fn label(symbol: &str) -> &'static str {
    of(symbol).unwrap_or(OTHER)
}

/// The sector of a product code such as `RB` or `OI`; `None` outside the table.
pub fn of(symbol: &str) -> Option<&'static str> {
    PRODUCTS
        .iter()
        .position(|products| products.contains(&symbol))
        .map(|i| NAMES[i])
}

/// One sector's defaults for its products.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Sector {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combination: Option<CombinationConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lots: Option<i32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products_map_to_the_sector_table() {
        assert_eq!(of("RB"), Some("黑色"));
        assert_eq!(of("OI"), Some("油脂"));
        assert_eq!(of("BR"), Some("橡胶"));
        assert_eq!(of("IF"), Some("股指"));
        assert_eq!(of("SC"), None);
        let all: Vec<_> = PRODUCTS.iter().flat_map(|p| p.iter()).collect();
        let unique: std::collections::BTreeSet<_> = all.iter().collect();
        assert_eq!(all.len(), unique.len(), "a product belongs to one sector");
    }
}
