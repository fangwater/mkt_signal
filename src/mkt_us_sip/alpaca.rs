//! Alpaca SIP stream: consolidated US-equity quotes (NBBO) and trades.
//!
//! One JSON array per frame. Market data is scanned in place without touching
//! the heap; control messages (login, subscription, error) take a serde path.

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::cell::Cell;
use std::time::Duration;

use super::msg::{
    symbol_bytes, UsStockSipMsg, FLAG_IRREGULAR, FLAG_LOCKED, FLAG_ODD_LOT, FLAG_OFF_EXCHANGE,
    KIND_QUOTE, KIND_TRADE,
};
use crate::spread_pbs::adapter::{BboFrame, KeepaliveSpec, VenueAdapter};

const URL: &str = "wss://stream.data.alpaca.markets/v2/sip";
const KEY_ENV: [&str; 2] = ["APCA_API_KEY_ID", "APCA_API_SECRET_KEY"];
/// Nights and weekends are silent. Repeating the subscription is harmless and always
/// answered, so silence beyond `IDLE` means a dead connection.
const KEEPALIVE: Duration = Duration::from_secs(30);
pub const IDLE: Duration = Duration::from_secs(75);

/// Trade conditions that do not set the last price, besides odd lots.
/// `B` is an average-price trade on tapes A/B but an ordinary one on tape C.
const NOT_LAST: &[u8] = b"CGHMNPQRUVWZ479";

#[derive(Debug, PartialEq)]
pub enum Event {
    /// Quote or trade; `seq` and `recv_us` are left to the publisher.
    Data(UsStockSipMsg),
    /// Quote with an empty side, or a trade without price or size.
    Invalid,
    /// Correction or cancellation of an earlier trade.
    Revision,
    /// Login, subscription or error message: hand the frame to `Control`.
    Control,
}

struct Cursor<'a> {
    raw: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    #[inline]
    fn peek(&mut self) -> Option<u8> {
        while let Some(&b) = self.raw.get(self.at) {
            if !matches!(b, b' ' | b'\n' | b'\r' | b'\t') {
                return Some(b);
            }
            self.at += 1;
        }
        None
    }

    #[inline]
    fn eat(&mut self, want: u8) -> Option<()> {
        (self.peek()? == want).then(|| self.at += 1)
    }

    /// Consumes `,` (true) or the closing byte (false).
    #[inline]
    fn more(&mut self, close: u8) -> Option<bool> {
        let b = self.peek()?;
        self.at += 1;
        match b {
            b',' => Some(true),
            _ if b == close => Some(false),
            _ => None,
        }
    }

    /// Contents between the quotes, escapes left as they are.
    #[inline]
    fn string(&mut self) -> Option<&'a [u8]> {
        self.eat(b'"')?;
        let start = self.at;
        loop {
            match *self.raw.get(self.at)? {
                b'"' => break,
                b'\\' => self.at += 2,
                _ => self.at += 1,
            }
        }
        self.at += 1;
        Some(&self.raw[start..self.at - 1])
    }

    #[inline]
    fn number(&mut self) -> Option<&'a [u8]> {
        self.peek()?;
        let start = self.at;
        while matches!(
            self.raw.get(self.at),
            Some(b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
        ) {
            self.at += 1;
        }
        (self.at > start).then(|| &self.raw[start..self.at])
    }

    fn skip(&mut self) -> Option<()> {
        match self.peek()? {
            b'"' => self.string().map(|_| ()),
            b'{' | b'[' => {
                let mut depth = 0u32;
                loop {
                    match self.peek()? {
                        b'"' => {
                            self.string()?;
                            continue;
                        }
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => depth -= 1,
                        _ => {}
                    }
                    self.at += 1;
                    if depth == 0 {
                        return Some(());
                    }
                }
            }
            _ => {
                let start = self.at;
                while !matches!(self.raw.get(self.at)?, b',' | b'}' | b']') {
                    self.at += 1;
                }
                (self.at > start).then_some(())
            }
        }
    }
}

const POW10: [f64; 16] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

/// Correctly rounded: up to 15 digits both operands of the division are exact.
#[inline]
fn decimal(raw: &[u8]) -> Option<f64> {
    let (mut mantissa, mut digits, mut scale, mut dot) = (0u64, 0usize, 0usize, false);
    for &b in raw {
        match b {
            b'0'..=b'9' => {
                mantissa = mantissa.wrapping_mul(10).wrapping_add(u64::from(b - b'0'));
                digits += 1;
                scale += usize::from(dot);
            }
            b'.' if !dot => dot = true,
            _ => return std::str::from_utf8(raw).ok()?.parse().ok(),
        }
    }
    match digits {
        0 => None,
        1..=15 => Some(mantissa as f64 / POW10[scale]),
        _ => std::str::from_utf8(raw).ok()?.parse().ok(),
    }
}

/// `2021-02-22T15:51:45.335689322Z` to nanoseconds since 1970; 0 to 9 fraction digits.
#[inline]
fn rfc3339_ns(raw: &[u8]) -> Option<i64> {
    let (body, last) = raw.split_at(raw.len().checked_sub(1)?);
    if last != b"Z" || body.len() < 19 {
        return None;
    }
    for (i, want) in [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')] {
        if body[i] != want {
            return None;
        }
    }
    let int = |digits: &[u8]| {
        digits.iter().try_fold(0i64, |n, b| {
            b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
        })
    };
    let (year, month, day) = (int(&body[..4])?, int(&body[5..7])?, int(&body[8..10])?);
    let (h, m, s) = (
        int(&body[11..13])?,
        int(&body[14..16])?,
        int(&body[17..19])?,
    );
    let fraction = match &body[19..] {
        [] => 0,
        [b'.', f @ ..] if (1..=9).contains(&f.len()) => int(f)? * 10i64.pow(9 - f.len() as u32),
        _ => return None,
    };
    // Days since 1970 with the year starting in March (H. Hinnant, days_from_civil).
    let y = year - i64::from(month <= 2);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = 365 * y + y / 4 - y / 100 + y / 400 + day_of_year - 719_468;
    Some((((days * 24 + h) * 60 + m) * 60 + s) * 1_000_000_000 + fraction)
}

/// Calls `emit` for every element; `None` when the frame is not what the docs describe.
pub fn scan(raw: &[u8], emit: &mut impl FnMut(Event)) -> Option<()> {
    let mut c = Cursor { raw, at: 0 };
    c.eat(b'[')?;
    if c.peek()? == b']' {
        return Some(());
    }
    loop {
        emit(object(&mut c)?);
        if !c.more(b']')? {
            return Some(());
        }
    }
}

fn object(c: &mut Cursor) -> Option<Event> {
    let mut m = UsStockSipMsg::default();
    let (mut kind, mut time): (&[u8], &[u8]) = (b"", b"");
    let mut conditions = 0;
    let mut not_last = false;
    let mut not_regular = false;
    let code = |s: &[u8]| s.first().copied().unwrap_or(0);
    c.eat(b'{')?;
    loop {
        let key = c.string()?;
        c.eat(b':')?;
        match key {
            b"T" => kind = c.string()?,
            b"S" => m.symbol = symbol_bytes(c.string()?)?,
            b"t" => time = c.string()?,
            b"bp" | b"p" => m.bid = decimal(c.number()?)?,
            b"bs" | b"s" => m.bid_size = decimal(c.number()?)?,
            b"ap" => m.ask = decimal(c.number()?)?,
            b"as" => m.ask_size = decimal(c.number()?)?,
            b"i" => m.trade_id = std::str::from_utf8(c.number()?).ok()?.parse().ok()?,
            b"bx" | b"x" => m.bid_exchange = code(c.string()?),
            b"ax" => m.ask_exchange = code(c.string()?),
            b"z" => m.tape = code(c.string()?),
            b"c" if c.peek()? == b'[' => {
                c.at += 1;
                if c.peek()? == b']' {
                    c.at += 1;
                } else {
                    loop {
                        let one = code(c.string()?);
                        not_regular |= one != b'R';
                        not_last |= NOT_LAST.contains(&one);
                        if one == b'I' {
                            m.flags |= FLAG_ODD_LOT;
                        }
                        // The SIPs send at most four; the flags still see any others.
                        if let Some(slot) = m.conditions.get_mut(conditions) {
                            *slot = one;
                        }
                        conditions += 1;
                        if !c.more(b']')? {
                            break;
                        }
                    }
                }
            }
            _ => c.skip()?,
        }
        if !c.more(b'}')? {
            break;
        }
    }
    let quote = match kind {
        b"q" => true,
        b"t" => false,
        b"c" | b"x" => return Some(Event::Revision),
        b"" => return None,
        _ => return Some(Event::Control),
    };
    m.sip_ns = rfc3339_ns(time)?;
    if !(m.bid > 0.0 && m.bid_size > 0.0 && (!quote || m.ask > 0.0 && m.ask_size > 0.0)) {
        return Some(Event::Invalid);
    }
    let irregular = if quote {
        m.kind = KIND_QUOTE;
        m.flags = if m.ask <= m.bid { FLAG_LOCKED } else { 0 };
        not_regular
    } else {
        m.kind = KIND_TRADE;
        if m.bid_exchange == b'D' {
            m.flags |= FLAG_OFF_EXCHANGE;
        }
        not_last || m.tape != b'C' && m.conditions.contains(&b'B')
    };
    if irregular {
        m.flags |= FLAG_IRREGULAR;
    }
    Some(Event::Data(m))
}

/// Answers of the server outside market data.
#[derive(Default)]
pub struct Control {
    confirmed: Cell<(usize, usize)>,
}

impl Control {
    /// An error message ends the session; the caller reconnects with back-off.
    pub fn on_frame(&self, raw: &[u8], wanted: usize) -> Result<()> {
        let messages: Vec<Value> = serde_json::from_slice(raw).context("Alpaca control frame")?;
        for m in &messages {
            match m["T"].as_str() {
                Some("error") => bail!("Alpaca error {}: {}", m["code"], m["msg"]),
                Some("success") => log::info!("mkt_us_sip Alpaca: {}", m["msg"]),
                Some("subscription") => {
                    let count = |k: &str| m[k].as_array().map_or(0, Vec::len);
                    let now = (count("quotes"), count("trades"));
                    // Repeated every keepalive; only changes are news.
                    if self.confirmed.replace(now) != now {
                        log::info!(
                            "mkt_us_sip subscription confirmed quotes={} trades={} of {wanted}",
                            now.0,
                            now.1
                        );
                    }
                    if now != (wanted, wanted) {
                        log::warn!("mkt_us_sip subscription incomplete: {now:?} of {wanted}");
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

pub struct AlpacaAdapter {
    url: String,
    /// Key id and secret.
    key: [String; 2],
    keepalive: std::cell::RefCell<String>,
}

fn subscribe(symbols: &[String]) -> Value {
    json!({"action": "subscribe", "quotes": symbols, "trades": symbols})
}

impl AlpacaAdapter {
    /// `ALPACA_STREAM_URL` selects another stream, e.g. `/v2/test` with symbol `FAKEPACA`.
    pub fn from_env() -> Self {
        let value = |name: &str| std::env::var(name).unwrap_or_default().trim().to_string();
        let url = value("ALPACA_STREAM_URL");
        Self {
            url: if url.is_empty() { URL.into() } else { url },
            key: KEY_ENV.map(value),
            keepalive: Default::default(),
        }
    }

    pub fn require_key() -> Result<()> {
        for name in KEY_ENV {
            if std::env::var(name).map_or(true, |v| v.trim().is_empty()) {
                bail!("{name} is required for the Alpaca stream");
            }
        }
        Ok(())
    }
}

impl VenueAdapter for AlpacaAdapter {
    fn name(&self) -> &'static str {
        "alpaca_sip"
    }
    fn ws_url(&self) -> String {
        self.url.clone()
    }
    fn seed_symbols(&self, symbols: &[String]) {
        let first = &symbols[..symbols.len().min(1)];
        self.keepalive.replace(subscribe(first).to_string());
    }
    /// Quotes and trades together: the account allows a single connection. Login goes
    /// first as a message; unlike handshake headers, a bad key is then named as such.
    fn build_subscribe(&self, symbols: &[String]) -> Vec<Value> {
        let [key, secret] = &self.key;
        vec![
            json!({"action": "auth", "key": key, "secret": secret}),
            subscribe(symbols),
        ]
    }
    fn parse_frame(&self, _: &Value, _: &mut dyn FnMut(BboFrame) -> Result<()>) -> Result<()> {
        bail!("Alpaca frames are read by mkt_us_sip::alpaca::scan")
    }
    fn keepalive(&self) -> Option<KeepaliveSpec> {
        Some(KeepaliveSpec::text(
            KEEPALIVE,
            self.keepalive.borrow().clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(raw: &str) -> Option<Vec<Event>> {
        let mut out = Vec::new();
        scan(raw.as_bytes(), &mut |e| out.push(e))?;
        Some(out)
    }

    #[test]
    fn documented_examples() {
        let raw = r#"[{"T":"t","i":96921,"S":"AAPL","x":"D","p":126.55,"s":1,"t":"2021-02-22T15:51:44.208Z","c":["@","I"],"z":"C"},
            {"T":"q","S":"AMD","bx":"U","bp":87.66,"bs":1,"ax":"Q","ap":87.68,"as":4,"t":"2021-02-22T15:51:45.335689322Z","c":["R"],"z":"C"}]"#;
        let common = UsStockSipMsg {
            tape: b'C',
            ..Default::default()
        };
        let trade = UsStockSipMsg {
            kind: KIND_TRADE,
            flags: FLAG_ODD_LOT | FLAG_OFF_EXCHANGE,
            symbol: symbol_bytes(b"AAPL").unwrap(),
            sip_ns: 1_614_009_104_208_000_000,
            trade_id: 96921,
            bid: 126.55,
            bid_size: 1.0,
            bid_exchange: b'D',
            conditions: *b"@I\0\0",
            ..common
        };
        let quote = UsStockSipMsg {
            kind: KIND_QUOTE,
            symbol: symbol_bytes(b"AMD").unwrap(),
            sip_ns: 1_614_009_105_335_689_322,
            bid: 87.66,
            bid_size: 1.0,
            ask: 87.68,
            ask_size: 4.0,
            bid_exchange: b'U',
            ask_exchange: b'Q',
            conditions: *b"R\0\0\0",
            ..common
        };
        assert_eq!(
            events(raw).unwrap(),
            [Event::Data(trade), Event::Data(quote)]
        );
    }

    #[test]
    fn trade_conditions() {
        let flags = |c: &str, tape: &str, x: &str| {
            let raw = format!(
                r#"[{{"T":"t","S":"A","i":1,"x":"{x}","p":1,"s":2,"c":{c},"t":"2026-01-01T00:00:00Z","z":"{tape}","new":{{"a":[1,"]"]}}}}]"#
            );
            match events(&raw).unwrap()[..] {
                [Event::Data(m)] => m.flags,
                ref other => panic!("{other:?}"),
            }
        };
        assert_eq!(flags(r#"["@","F","T"]"#, "C", "Q"), 0);
        assert_eq!(flags(r#"[" "]"#, "A", "N"), 0);
        assert_eq!(flags("[]", "A", "N"), 0);
        assert_eq!(flags("null", "A", "N"), 0);
        assert_eq!(flags(r#"["B"]"#, "C", "Q"), 0);
        assert_eq!(flags(r#"["B"]"#, "A", "N"), FLAG_IRREGULAR);
        for c in NOT_LAST {
            let c = format!(r#"["@","{}"]"#, *c as char);
            assert_eq!(flags(&c, "C", "D"), FLAG_IRREGULAR | FLAG_OFF_EXCHANGE);
        }
    }

    #[test]
    fn numbers_match_the_standard_parser() {
        for s in [
            "0",
            "7",
            "0.0001",
            "448.78",
            "1234567.8901",
            "123456789012345",
            "1234567890.12345",
            "0.1234567890123456789",
            "1e3",
            "1.5e-7",
            "-2.5",
            "123456789012345678",
        ] {
            assert_eq!(decimal(s.as_bytes()), s.parse().ok(), "{s}");
        }
        for s in ["", ".", "1.2.3", "-"] {
            assert_eq!(decimal(s.as_bytes()), None, "{s}");
        }
    }

    #[test]
    fn times_match_chrono() {
        for s in [
            "1970-01-01T00:00:00Z",
            "2000-02-29T23:59:59.9Z",
            "2024-02-29T12:00:00.000000001Z",
            "2024-03-01T00:00:00.123456Z",
            "2026-12-28T02:00:00.5Z",
            "2100-12-31T23:59:59.999999999Z",
        ] {
            let want = chrono::DateTime::parse_from_rfc3339(s).unwrap();
            assert_eq!(rfc3339_ns(s.as_bytes()), want.timestamp_nanos_opt(), "{s}");
        }
        for s in [
            "",
            "Z",
            "2024-03-01T00:00:00",
            "2024-03-01 00:00:00Z",
            "2024-03-01T00:00:00.Z",
            "2024-03-01T00:00:00+00:00Z",
            "2024-03-01T0a:00:00Z",
        ] {
            assert_eq!(rfc3339_ns(s.as_bytes()), None, "{s}");
        }
    }

    #[test]
    fn broken_frames_never_panic() {
        let raw = r#"[{"T":"t","i":9,"S":"A\"B","x":"D","p":1.5,"s":1,"t":"2021-02-22T15:51:44.208Z","c":["@"],"z":"C","n":[{}]}]"#;
        assert!(events(raw).is_some());
        for n in 0..raw.len() {
            assert!(events(&raw[..n]).is_none(), "{n}");
            for b in [b'"', b'\\', b'[', b'}', b'x'] {
                let mut bad = raw.as_bytes().to_vec();
                bad[n] = b;
                let _ = scan(&bad, &mut |_| ());
            }
        }
        assert_eq!(events("[]").unwrap(), []);
    }

    #[test]
    fn control_messages() {
        let c = Control::default();
        for raw in [
            r#"[{"T":"success","msg":"authenticated"}]"#,
            r#"[{"T":"subscription","trades":["A"],"quotes":["A"],"bars":[]}]"#,
        ] {
            assert_eq!(events(raw).unwrap(), [Event::Control]);
            c.on_frame(raw.as_bytes(), 1).unwrap();
        }
        assert_eq!(c.confirmed.get(), (1, 1));
        let raw = r#"[{"T":"error","code":406,"msg":"connection limit exceeded"}]"#;
        assert_eq!(events(raw).unwrap(), [Event::Control]);
        let err = c.on_frame(raw.as_bytes(), 1).unwrap_err().to_string();
        assert!(err.contains("406"), "{err}");
    }
}
