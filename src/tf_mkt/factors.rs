//! Incremental form of `research/el-dev/signals.py::{local, peer_leg}`.
//!
//! The reference works on the last quote of each exchange millisecond. The live
//! tick is therefore kept apart from the committed ring until time advances, so
//! a later quote in the same millisecond replaces it instead of adding a row.

const RING: usize = 64;
const TRADES: usize = 256;
const HORIZON_MS: i64 = 5000;
pub const LOCAL: usize = 12;

#[derive(Debug, Clone, Copy, Default)]
struct Tick {
    t: i64,
    bid: f64,
    ask: f64,
    bid_size: f64,
    ask_size: f64,
    mid: f64,
    /// 1e4 * ln(mid) and 1e4 * ln(microprice): a move is then one subtraction.
    log_mid: f64,
    log_micro: f64,
    imbalance: f64,
    flow: f64,
    /// asinh of the 8-update mid move and the time it starts from. Every asset that
    /// has this one as a peer reads it, so it is computed once here.
    move8: f64,
    move8_from: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Update {
    New,
    SameMs,
    Late,
}

#[derive(Debug, Clone)]
pub struct Book {
    ring: [Tick; RING],
    /// Committed milliseconds; the live tick has index `committed`.
    committed: usize,
    live: Option<Tick>,
    trades: [(i64, f64); TRADES],
    trade_count: usize,
}

impl Default for Book {
    fn default() -> Self {
        Self {
            ring: [Tick::default(); RING],
            committed: 0,
            live: None,
            trades: [(0, 0.0); TRADES],
            trade_count: 0,
        }
    }
}

impl Book {
    pub fn on_trade(&mut self, t: i64, signed_size: f64) {
        self.trades[self.trade_count % TRADES] = (t, signed_size);
        self.trade_count += 1;
    }

    pub fn is_warm(&self) -> bool {
        self.committed >= 32
    }

    fn tick(&self, index: usize) -> &Tick {
        &self.ring[index % RING]
    }

    pub fn on_quote(&mut self, t: i64, bid: f64, bid_size: f64, ask: f64, ask_size: f64) -> Update {
        let update = match self.live {
            Some(live) if t < live.t => return Update::Late,
            Some(live) if t == live.t => Update::SameMs,
            Some(live) => {
                self.ring[self.committed % RING] = live;
                self.committed += 1;
                Update::New
            }
            None => Update::New,
        };
        let depth = bid_size + ask_size;
        let mid = (bid + ask) * 0.5;
        let micro = (bid * ask_size + ask * bid_size) / depth;
        let mut tick = Tick {
            t,
            bid,
            ask,
            bid_size,
            ask_size,
            mid,
            log_mid: 1.0e4 * mid.ln(),
            log_micro: 1.0e4 * micro.ln(),
            imbalance: (bid_size - ask_size) / depth,
            flow: 0.0,
            move8: 0.0,
            move8_from: i64::MIN,
        };
        if self.committed > 0 {
            let p = self.tick(self.committed - 1);
            let on = |c: bool| f64::from(u8::from(c));
            let signed = bid_size * on(bid >= p.bid)
                - p.bid_size * on(bid <= p.bid)
                - ask_size * on(ask <= p.ask)
                + p.ask_size * on(ask >= p.ask);
            tick.flow = p.flow + 2.0 * signed / (depth + p.bid_size + p.ask_size);
        }
        if self.committed >= 8 {
            let then = self.tick(self.committed - 8);
            tick.move8 = (tick.log_mid - then.log_mid).asinh();
            tick.move8_from = then.t;
        }
        self.live = Some(tick);
        update
    }

    /// Order-flow and mid change against the tick `n` updates back.
    fn change(&self, now: &Tick, n: usize) -> (f64, f64) {
        if self.committed < n {
            return (0.0, 0.0);
        }
        let then = self.tick(self.committed - n);
        if now.t - then.t > HORIZON_MS {
            return (0.0, 0.0);
        }
        ((now.flow - then.flow).asinh(), now.log_mid - then.log_mid)
    }

    /// Signed size of at most 16 trades strictly older than `t`, within five seconds.
    fn net_trades(&self, t: i64) -> f64 {
        let mut net = 0.0;
        let mut used = 0;
        for back in 1..=self.trade_count.min(TRADES) {
            let (when, size) = self.trades[(self.trade_count - back) % TRADES];
            if when >= t {
                continue;
            }
            if when < t - HORIZON_MS || used == 16 {
                break;
            }
            net += size;
            used += 1;
        }
        net
    }

    pub fn local(&self) -> Option<[f32; LOCAL]> {
        let now = self.live.as_ref()?;
        let prev = if self.committed > 0 {
            self.tick(self.committed - 1)
        } else {
            now
        };
        let age = now.t - prev.t;
        let (pulse, micro_move) = if age <= HORIZON_MS {
            (
                now.imbalance - prev.imbalance,
                now.log_micro - prev.log_micro,
            )
        } else {
            (0.0, 0.0)
        };
        let (ofi8, mid8) = self.change(now, 8);
        let (ofi32, mid32) = self.change(now, 32);
        let width = 1.0e4 * (now.ask - now.bid) / now.mid;
        let depth = now.bid_size + now.ask_size;
        let raw = [
            now.imbalance,
            now.imbalance.powi(3),
            now.log_micro - now.log_mid,
            pulse,
            ofi8,
            ofi32,
            mid8,
            mid32,
            (self.net_trades(now.t) / depth).asinh(),
            micro_move,
            if age <= 2 { pulse } else { 0.0 },
            width.min(8.0) * now.imbalance,
        ];
        Some(raw.map(|v| v.clamp(-12.0, 12.0) as f32))
    }

    /// Decayed imbalance and 8-update move, using only ticks strictly before `t`.
    pub fn peer_leg(&self, t: i64) -> Option<(f64, f64)> {
        let live = self.live.as_ref()?;
        let mut j = self.committed;
        let mut now = live;
        while now.t >= t {
            if j == 0 || self.committed - j >= RING - 9 {
                return None;
            }
            j -= 1;
            now = self.tick(j);
        }
        if j < 8 || t - now.move8_from > HORIZON_MS {
            return None;
        }
        let decay = ((now.t - t) as f64 / 250.0).exp();
        Some((decay * now.imbalance, decay * now.move8))
    }
}

/// Mean over the peers that currently qualify, and how many did.
pub fn peer(books: &[Book], peers: &[(usize, f64)], t: i64) -> ([f32; 2], u32) {
    let (mut sum, mut n) = ([0.0; 2], 0u32);
    for &(i, sign) in peers {
        if let Some((pressure, change)) = books[i].peer_leg(t) {
            sum[0] += sign * pressure;
            sum[1] += sign * change;
            n += 1;
        }
    }
    let d = f64::from(n.max(1));
    ([(sum[0] / d) as f32, (sum[1] / d) as f32], n)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows from `tests/data/tf_mkt_factors.csv`, produced by the reference
    /// Python on an archived tape. Several quotes per millisecond are injected
    /// here to prove that only the final one counts.
    #[test]
    fn matches_the_reference_factors() {
        let raw = include_str!("../../tests/data/tf_mkt_factors.csv");
        let mut books = vec![Book::default(), Book::default()];
        let mut checked = 0;
        for line in raw.lines() {
            let f: Vec<&str> = line.split(',').collect();
            let x: Vec<f64> = f[1..].iter().map(|v| v.parse().unwrap()).collect();
            match f[0] {
                "T" => books[0].on_trade(x[0] as i64, x[1]),
                "P" => {
                    books[1].on_quote(x[0] as i64, x[1], x[2], x[3], x[4]);
                }
                "Q" => {
                    let t = x[0] as i64;
                    books[0].on_quote(t, x[1] * 0.99, x[2] * 3.0, x[3] * 1.01, x[4]);
                    assert_ne!(books[0].on_quote(t, x[1], x[2], x[3], x[4]), Update::Late);
                    let local = books[0].local().unwrap();
                    let (peers, n) = peer(&books, &[(1, 1.0)], t);
                    for (k, (got, want)) in local.iter().chain(&peers).zip(&x[5..19]).enumerate() {
                        let want = *want;
                        assert!(
                            (f64::from(*got) - want).abs() <= 1e-6 + 1e-5 * want.abs(),
                            "row {checked} factor {k}: got {got}, want {want}"
                        );
                    }
                    assert_eq!(f64::from(n), x[19], "row {checked} valid peers");
                    checked += 1;
                }
                other => panic!("unknown row {other}"),
            }
        }
        assert!(checked >= 300, "only {checked} rows");
    }

    #[test]
    fn late_quotes_and_deep_same_ms_history_are_rejected() {
        let mut book = Book::default();
        for t in 0..100 {
            book.on_quote(t, 1.0, 1.0, 1.1, 1.0);
        }
        assert_eq!(book.on_quote(50, 1.0, 1.0, 1.1, 1.0), Update::Late);
        assert!(book.peer_leg(100).is_some());
        assert!(book.peer_leg(10).is_none());
        assert!(book.peer_leg(100 + HORIZON_MS).is_none());
    }
}
