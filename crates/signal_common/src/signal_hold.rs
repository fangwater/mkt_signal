//! Positions of the rules of a bar-driven signal: the model that decides when
//! fills of an `arb_spread_1min` open are hedged.
//!
//! The factor process publishes every rule about once a second. trade_signal
//! turns the entry of a rule into an `ArbOpen`; pre_trade keeps its fills
//! unhedged while the rule holds its position.
use crate::common::bytes_helper::{fixed_bytes_from_str, fixed_bytes_len};

/// `from_key` prefix of an `ArbOpen` whose fills are kept, not hedged at once.
pub const SIGNAL_OPEN_FROM_KEY_PREFIX: &str = "arb_spread_1min|";

/// Full rule names carry the factor, both NQ bounds as hex and the direction:
/// `baseline_141__nq_3fc999999999999a_3fe999999999999a__neg` has 55 bytes.
pub const RULE_ID_LEN: usize = 64;
pub const SIGNAL_HOLD_PAYLOAD: usize = 72 + RULE_ID_LEN;
const MAGIC: [u8; 4] = *b"SHD1";
const VERSION: u8 = 3;

/// Rule name, padded with zeros.
pub type RuleId = [u8; RULE_ID_LEN];

pub fn rule_id(name: &str) -> Option<RuleId> {
    let mut id = [0; RULE_ID_LEN];
    id.get_mut(..name.len())?.copy_from_slice(name.as_bytes());
    (!name.is_empty() && !name.contains('\0')).then_some(id)
}

fn rule_str(rule: &RuleId) -> &str {
    let len = rule.iter().position(|b| *b == 0).unwrap_or(rule.len());
    std::str::from_utf8(&rule[..len]).unwrap_or("")
}

#[inline]
pub fn is_signal_open_from_key(from_key: &[u8]) -> bool {
    from_key.starts_with(SIGNAL_OPEN_FROM_KEY_PREFIX.as_bytes())
}

/// The rule comes last because its name is free text.
pub fn signal_open_from_key(now_us: i64, msg: &SignalHoldMsg) -> String {
    format!(
        "{SIGNAL_OPEN_FROM_KEY_PREFIX}{now_us}:qty={:.8}:bar_ts={}:rule={}",
        msg.qty,
        msg.bar_ts_us,
        msg.rule_str()
    )
}

/// Rule and bar time of a signal open.
pub fn parse_signal_open_from_key(from_key: &[u8]) -> Option<(RuleId, i64)> {
    let key = std::str::from_utf8(from_key)
        .ok()?
        .strip_prefix(SIGNAL_OPEN_FROM_KEY_PREFIX)?;
    let (head, rule) = key.split_once(":rule=")?;
    let (_, bar_ts) = head.split_once(":bar_ts=")?;
    Some((rule_id(rule)?, bar_ts.parse().ok()?))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SignalHoldMsg {
    pub symbol: [u8; 32],
    pub rule: RuleId,
    /// Signed base quantity the rule holds; positive is long, 0 is out.
    pub qty: f64,
    /// The model counts as not ready from this time on.
    pub valid_until_us: i64,
    pub publish_ts_us: i64,
    /// Model update time: the bar of the latest decision, 0 before the first.
    pub bar_ts_us: i64,
}

impl SignalHoldMsg {
    pub fn new(
        symbol: &str,
        rule: &str,
        qty: f64,
        valid_until_us: i64,
        publish_ts_us: i64,
        bar_ts_us: i64,
    ) -> Option<Self> {
        if symbol.is_empty() || symbol.len() > 32 || !qty.is_finite() || publish_ts_us <= 0 {
            return None;
        }
        Some(Self {
            symbol: fixed_bytes_from_str(symbol),
            rule: rule_id(rule)?,
            qty,
            valid_until_us,
            publish_ts_us,
            bar_ts_us,
        })
    }

    pub fn encode(&self) -> [u8; SIGNAL_HOLD_PAYLOAD] {
        let mut out = [0u8; SIGNAL_HOLD_PAYLOAD];
        out[..4].copy_from_slice(&MAGIC);
        out[4] = VERSION;
        out[8..40].copy_from_slice(&self.symbol);
        out[40..104].copy_from_slice(&self.rule);
        out[104..112].copy_from_slice(&self.qty.to_le_bytes());
        out[112..120].copy_from_slice(&self.valid_until_us.to_le_bytes());
        out[120..128].copy_from_slice(&self.publish_ts_us.to_le_bytes());
        out[128..136].copy_from_slice(&self.bar_ts_us.to_le_bytes());
        out
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() < SIGNAL_HOLD_PAYLOAD || raw[..4] != MAGIC || raw[4] != VERSION {
            return None;
        }
        let word = |at: usize| -> Option<[u8; 8]> { raw[at..at + 8].try_into().ok() };
        let msg = Self {
            symbol: raw[8..40].try_into().ok()?,
            rule: raw[40..104].try_into().ok()?,
            qty: f64::from_le_bytes(word(104)?),
            valid_until_us: i64::from_le_bytes(word(112)?),
            publish_ts_us: i64::from_le_bytes(word(120)?),
            bar_ts_us: i64::from_le_bytes(word(128)?),
        };
        (msg.qty.is_finite()
            && msg.publish_ts_us > 0
            && !msg.symbol_str().is_empty()
            && !msg.rule_str().is_empty())
        .then_some(msg)
    }

    pub fn symbol_str(&self) -> &str {
        std::str::from_utf8(&self.symbol[..fixed_bytes_len(&self.symbol)]).unwrap_or("")
    }

    pub fn rule_str(&self) -> &str {
        rule_str(&self.rule)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_roundtrip_and_rejects_bad_input() {
        let new = |symbol, rule: &str, qty| SignalHoldMsg::new(symbol, rule, qty, 300, 100, 60);
        let msg = new("FILUSDT", "baseline_141", -12.5).unwrap();
        let raw = msg.encode();
        assert_eq!(SignalHoldMsg::decode(&raw), Some(msg));
        assert_eq!(
            (msg.symbol_str(), msg.rule_str()),
            ("FILUSDT", "baseline_141")
        );

        assert!(SignalHoldMsg::decode(&raw[..SIGNAL_HOLD_PAYLOAD - 1]).is_none());
        let mut wrong = raw;
        wrong[4] = 2;
        assert!(SignalHoldMsg::decode(&wrong).is_none());
        assert!(new("FILUSDT", "a", f64::NAN).is_none());
        assert!(new("", "a", 1.0).is_none());
        assert!(new("FILUSDT", "", 1.0).is_none());
        assert!(new("FILUSDT", &"a".repeat(RULE_ID_LEN), 1.0).is_some());
        assert!(new("FILUSDT", &"a".repeat(RULE_ID_LEN + 1), 1.0).is_none());
    }

    #[test]
    fn the_from_key_names_its_rule_and_bar() {
        for rule in [
            "baseline_141__nq_3fc999999999999a_3fe999999999999a__neg",
            "odd:bar_ts=7:rule=x",
            &"a".repeat(RULE_ID_LEN),
        ] {
            let msg = SignalHoldMsg::new("FILUSDT", rule, -1.5, 300, 100, 60).unwrap();
            let key = signal_open_from_key(9, &msg);
            assert!(is_signal_open_from_key(key.as_bytes()));
            assert!(key.len() < 200);
            assert_eq!(
                parse_signal_open_from_key(key.as_bytes()),
                Some((msg.rule, 60))
            );
        }
        assert_eq!(parse_signal_open_from_key(b"arb_spread_1min|1:x=1"), None);
        assert!(!is_signal_open_from_key(b"arb_spread|1"));
        assert!(!is_signal_open_from_key(b"1767000000|ret_qtl=0.1"));
        assert!(!is_signal_open_from_key(b""));
    }
}
