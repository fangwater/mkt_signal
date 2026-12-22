//! Environment names shared by strategy entry points and persistence.
use anyhow::{ensure, Result};

pub const FAIR_CROSS: &str = "fair_cross";
pub const FAIR_CROSS_MARKETS: &str = "bitget-gate-binance";

/// Recognise the compound name before splitting off the last two tokens.
/// This also protects legacy entry points against a prefixed environment name.
pub fn is_fair_cross(name: &str) -> bool {
    let normalized = name.trim().to_ascii_lowercase().replace('-', "_");
    let mut parts = normalized.split('_').peekable();
    while let Some(part) = parts.next() {
        if part == "fair" && parts.peek() == Some(&"cross") {
            return true;
        }
    }
    false
}

/// Only an explicit instance name can own the private order and account IPC.
pub fn valid_fair_cross_instance(name: &str) -> bool {
    let name = name
        .strip_prefix(FAIR_CROSS_MARKETS)
        .and_then(|suffix| suffix.strip_prefix('_'))
        .unwrap_or(name);
    name == FAIR_CROSS
        || name.strip_prefix("fair_cross_").is_some_and(|tag| {
            !tag.is_empty()
                && tag
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

pub fn ensure_standalone_env() -> Result<()> {
    let cwd = std::env::current_dir()?;
    let leaf = cwd
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let ipc = std::env::var("IPC_NAMESPACE").unwrap_or_default();
    ensure!(
        !is_fair_cross(leaf) && !is_fair_cross(&ipc),
        "fair_cross manages three exchanges in one process; use the fair_cross binary"
    );
    Ok(())
}

pub fn parse_namespace_and_key_suffix(name: &str) -> Option<(String, String)> {
    if is_fair_cross(name) {
        return Some((FAIR_CROSS.into(), FAIR_CROSS_MARKETS.into()));
    }
    fn split(input: &str) -> Option<(&str, &str)> {
        let (head, tail) = input.rsplit_once(['-', '_'])?;
        (!head.is_empty() && !tail.is_empty()).then_some((head, tail))
    }

    let (base, tag) = split(name)?;
    let (prefix, ns) = match split(base) {
        Some(parts) => parts,
        None if tag == "exec"
            || tag
                .strip_prefix("exec")
                .is_some_and(|n| !n.is_empty() && n.as_bytes().iter().all(u8::is_ascii_digit)) =>
        {
            (base, "exec")
        }
        None => return None,
    };
    Some((ns.to_string(), prefix.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compound_alias_does_not_route_to_a_pair() {
        for name in [
            "fair_cross",
            "fair_cross_test01",
            "bitget-gate-binance_fair_cross_arb01",
        ] {
            assert!(valid_fair_cross_instance(name));
            assert_eq!(
                parse_namespace_and_key_suffix(name),
                Some(("fair_cross".into(), "bitget-gate-binance".into()))
            );
        }
        for name in [
            "bitget-gate-fair-cross-arb01",
            "bitget-gate_fair_cross_trade01",
            "fair_cross_",
        ] {
            assert!(is_fair_cross(name));
            assert!(!valid_fair_cross_instance(name));
        }
        for name in [
            "bitget-gate_cross_trade01",
            "unfair_cross",
            "fair_crossover",
            "fair_cross_/test",
        ] {
            assert!(!valid_fair_cross_instance(name));
        }
        assert_eq!(
            parse_namespace_and_key_suffix("bitget-gate_cross_trade01"),
            Some(("cross".into(), "bitget-gate".into()))
        );
        assert_eq!(
            parse_namespace_and_key_suffix("binance-exec01"),
            Some(("exec".into(), "binance".into()))
        );
    }
}
