//! Low frequency, independent of TfMsg and its quote/trade sequence.
mod feed;
pub(super) use feed::start;

use super::symbols::{Asset, SymbolTable};
use anyhow::{ensure, Result};
use iceoryx2::prelude::ZeroCopySend;

pub const SERVICE: &str = "tf_mkt/funding";
pub const VERSION: u16 = 1;
pub const BITGET: usize = 0;
pub const GATE: usize = 1;
pub const BINANCE: usize = 2;
pub const LIVE: u8 = 1;
pub const GATE_CONTRACT: u8 = 2;

/// Venue follows the three Fair Cross contract slots. Symbol is the exact native
/// identifier, including Gate underscores. Never truncate a long symbol.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct FundingMsg {
    pub version: u16,
    pub asset: u16,
    pub venue: u8,
    pub source: u8,
    pub reserved: u16,
    pub symbol: [u8; 32],
    pub source_us: i64,
    pub next_us: i64,
    pub rate_bp: f64,
}
// SAFETY: repr(C) contains only fixed-width numeric fields and a fixed byte array.
unsafe impl ZeroCopySend for FundingMsg {}
const _: () = assert!(size_of::<FundingMsg>() == 64);

pub fn instruments(a: &Asset) -> [Option<&str>; 3] {
    [a.bitget.as_deref(), a.gate.as_deref(), Some(a.bn.as_str())]
}

pub fn native(s: &str) -> Result<[u8; 32]> {
    ensure!(
        !s.is_empty() && s.len() <= 32 && s.is_ascii() && !s.as_bytes().contains(&0),
        "invalid funding symbol"
    );
    let mut name = [0; 32];
    name[..s.len()].copy_from_slice(s.as_bytes());
    Ok(name)
}

pub type Routes = Vec<[Option<[u8; 32]>; 3]>;

pub fn routes(table: &SymbolTable) -> Result<Routes> {
    table
        .assets
        .iter()
        .map(|a| {
            let mut r = [None; 3];
            for (slot, name) in instruments(a).into_iter().enumerate() {
                r[slot] = name.map(native).transpose()?;
            }
            Ok(r)
        })
        .collect()
}

impl FundingMsg {
    #[inline]
    pub fn valid(&self, now: i64) -> bool {
        self.version == VERSION
            && self.reserved == 0
            && self.venue <= BINANCE as u8
            && (self.source == LIVE
                || (self.venue as usize == GATE && self.source == GATE_CONTRACT))
            && self.source_us > 0
            && self.source_us <= now
            && self.next_us > now
            && self.next_us - now <= 86_400_000_000
            && self.rate_bp.abs() < 10_000.
    }
    #[inline]
    pub fn matches(&self, names: &Routes) -> bool {
        names
            .get(self.asset as usize)
            .and_then(|r| r.get(self.venue as usize))
            == Some(&Some(self.symbol))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_ids_and_venue_slot_are_both_required() {
        let name = native("XCU_USDT").unwrap();
        let names = vec![[None, Some(name), Some(native("COPPERUSDT").unwrap())]];
        let mut x = FundingMsg {
            version: VERSION,
            asset: 0,
            venue: 1,
            source: LIVE,
            reserved: 0,
            symbol: name,
            source_us: 100,
            next_us: 200,
            rate_bp: -1.7,
        };
        assert!(x.valid(101) && x.matches(&names));
        assert!(!x.valid(99) && !x.valid(200));
        x.venue = 2;
        assert!(!x.matches(&names));
        x.venue = 255;
        assert!(!x.matches(&names));
        assert!(native(&"x".repeat(33)).is_err());
    }
}
