//! 只读专用 WebSocket 的消费端。明确字段白名单，避免误发布凭据或其他进程文件。
use super::*;
use anyhow::ensure;
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct AccountView {
    venue: String,
    ts: Option<u64>,
    equity: Option<f64>,
    mm: Option<f64>,
    cover: Option<f64>,
    available: Option<f64>,
    omitted: u64,
    #[serde(default)]
    rx_equity: bool,
    #[serde(default)]
    gate_query: bool,
    rx_recovery: Option<bool>,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Position {
    venue: String,
    symbol: String,
    side: char,
    amount: f64,
    received_ms: Option<u64>,
    ts: u64,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct OrderRow {
    venue: String,
    symbol: String,
    id: String,
    side: String,
    price: f64,
    quantity: f64,
    filled: f64,
    status: String,
    terminal: bool,
    ts: u64,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct View {
    schema: String,
    mode: String,
    ts: u64,
    trading: bool,
    reconciled: bool,
    reference: f64,
    equity: Option<f64>,
    nav: Option<f64>,
    accounts: [AccountView; 3],
    positions: Vec<Position>,
    orders: Vec<OrderRow>,
}
impl View {
    fn check(&self, t: u64, ttl: u64, prev: Option<&View>) -> Result<()> {
        ensure!(
            self.schema == "fair_cross"
                && self.mode == "observe"
                && !self.trading
                && !self.reconciled
                && self.reference > 0.
                && self.ts <= t
                && t - self.ts <= ttl,
            "invalid source or stale observation"
        );
        ensure!(
            prev.is_none_or(|p| self.ts > p.ts || self == p),
            "reordered or rewritten state"
        );
        let names = ["Bitget", "Gate", "Binance"];
        let mut total = Some(0.);
        for (i, a) in self.accounts.iter().enumerate() {
            ensure!(
                a.venue == names[i]
                    && (i == 2 || (!a.rx_equity && a.rx_recovery.is_none()))
                    && (!a.rx_equity || a.equity.is_some())
                    && (!a.gate_query || (i == 1 && a.equity.is_some()))
                    && a.equity.is_none_or(|e| e > 0.
                        && a.ts
                            .is_some_and(|at| at <= self.ts && self.ts - at <= 60_000)),
                "invalid source account"
            );
            total = total.zip(a.equity).map(|(s, e)| s + e);
        }
        let near = |a: Option<f64>, b: Option<f64>| match (a, b) {
            (None, None) => true,
            (Some(x), Some(y)) => (x - y).abs() <= 1e-10 * x.abs().max(1.),
            _ => false,
        };
        ensure!(
            near(total, self.equity) && near(total.map(|n| n / self.reference), self.nav),
            "inconsistent NAV"
        );
        ensure!(
            self.positions.len() <= 1536 && self.orders.len() <= 768,
            "large update"
        );
        ensure!(
            self.positions
                .iter()
                .all(|p| names.contains(&p.venue.as_str()) && p.symbol.len() <= 64)
                && self.orders.iter().all(|o| names.contains(&o.venue.as_str())
                    && o.symbol.len() <= 64
                    && o.filled >= 0.
                    && o.filled <= o.quantity
                    && o.id.parse::<i64>().is_ok_and(|id| id > 0)),
            "invalid account event"
        );
        Ok(())
    }
}
async fn load(path: &Path) -> Result<View> {
    const LIMIT: u64 = 1024 * 1024;
    ensure!(
        tokio::fs::metadata(path).await?.is_file(),
        "expected regular file"
    );
    let mut data = vec![];
    tokio::fs::File::open(path)
        .await?
        .take(LIMIT + 1)
        .read_to_end(&mut data)
        .await?;
    ensure!(data.len() <= LIMIT as usize, "oversize");
    Ok(serde_json::from_slice(&data)?)
}
pub(super) async fn publish(path: PathBuf, ttl: u64, tx: watch::Sender<Arc<String>>) {
    let mut prev = None;
    let mut tick = interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let sample = timeout(Duration::from_millis(500), load(&path)).await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let data = match sample {
            Ok(Ok(s)) if s.check(now, ttl, prev.as_ref()).is_ok() => {
                let mut msg = json!(s);
                msg["status"] = json!(if s.nav.is_some() { "ok" } else { "partial" });
                prev = Some(s);
                msg
            }
            _ => {
                json!({"schema":"fair_cross","mode":"observe","trading":false,"status":"unavailable"})
            }
        };
        if tx.send(Arc::new(data.to_string())).is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn enforce_source_age_nav_and_identity() {
        let a = ["Bitget", "Gate", "Binance"]
            .map(|v| json!({"venue":v,"ts":111,"equity":2000.,"omitted":0}));
        let mut s:View=serde_json::from_value(json!({"schema":"fair_cross","mode":"observe","ts":111,
            "trading":false,"reconciled":false,"reference":6000.,"equity":6000.,"nav":1.,"accounts":a,
            "orders":[],"positions":[]})).unwrap();
        assert!(s.check(112, 3000, None).is_ok());
        assert!(s.check(4000, 3000, None).is_err());
        s.accounts[0].gate_query = true;
        assert!(s.check(112, 3000, None).is_err());
        s.accounts[0].gate_query = false;
        let old = serde_json::from_value(json!(&s)).unwrap();
        s.accounts[0].equity = None;
        assert!(s.check(112, 3000, None).is_err());
        s.equity = None;
        s.nav = None;
        assert!(s.check(112, 3000, Some(&old)).is_err());
        s.ts = 112;
        assert!(s.check(112, 3000, Some(&old)).is_ok());
        s.trading = true;
        assert!(s.check(112, 3000, None).is_err());
    }
}
