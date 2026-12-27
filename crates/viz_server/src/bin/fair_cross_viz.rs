//! Standalone, loopback-only reader. No IPC subscription, account client or trading callback.
use anyhow::{Context, Result};
use axum::{
    extract::{
        ws::{Message, WebSocket},
        State, WebSocketUpgrade,
    },
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncReadExt,
    sync::watch,
    time::{interval, timeout, MissedTickBehavior},
};

macro_rules! web {
    ($file:literal) => {
        include_str!(concat!("../../../../web/fair_cross/", $file))
    };
}

#[path = "fair_cross_viz/accounts.rs"]
mod accounts;

#[derive(Parser)]
struct Args {
    /// Loop the five synthetic margin snapshots. Never fall back to these on input failure.
    #[arg(long, conflicts_with_all = ["input","account_state"], required_unless_present_any = ["input","account_state"])]
    demo: bool,
    /// Small complete JSON summary, atomically replaced by the external observer.
    #[arg(long, required_unless_present_any = ["demo","account_state"])]
    input: Option<PathBuf>,
    /// Dedicated read-only account view. Never falls back to simulated values.
    #[arg(long, conflicts_with = "input")]
    account_state: Option<PathBuf>,
    #[arg(long, default_value_t = 18741)]
    port: u16,
    #[arg(long, default_value_t=3000, value_parser=clap::value_parser!(u64).range(1000..=10000))]
    ttl_ms: u64,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Account {
    name: String,
    ts: u64,
    book_ts: u64,
    valid_until: u64,
    equity: f64,
    gross: f64,
    #[serde(deserialize_with = "Option::deserialize")]
    leverage: Option<f64>,
    limit: f64,
    #[serde(deserialize_with = "Option::deserialize")]
    ratio: Option<f64>,
    no_mm: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    native_ratio: Option<f64>,
    threshold: f64,
    free: f64,
    danger: String,
    halt: bool,
}
#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Transfer {
    from: String,
    to: String,
    phase: String,
    debit: f64,
    credit: Option<f64>,
}
#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Summary {
    valid: bool,
    ts: u64,
    units: f64,
    accounts: [Account; 3],
    #[serde(deserialize_with = "Option::deserialize")]
    residual: Option<f64>,
    gross: f64,
    cap: f64,
    lock: bool,
    forced: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    transfer: Option<Transfer>,
}

impl Summary {
    fn check(&self, now: u64, ttl: u64, prev: Option<&Self>) -> Result<(), &'static str> {
        if !self.valid
            || self.units <= 0.
            || self.gross < 0.
            || self.cap < 0.
            || self.residual.is_some_and(|x| x < 0.)
        {
            return Err("invalid");
        }
        if self.ts == 0
            || self.ts > now
            || prev.is_some_and(|p| self.ts < p.ts || (self.ts == p.ts && self != p))
        {
            return Err("clock");
        }
        if now - self.ts > ttl {
            return Err("stale");
        }
        let mut gross = 0.;
        let mut joint = self.gross >= self.cap;
        let mut forced = false;
        for (i, a) in self.accounts.iter().enumerate() {
            if a.name != ["Gate", "Bitget", "Binance"][i]
                || a.gross < 0.
                || a.no_mm != a.ratio.is_none()
                || (a.no_mm && a.native_ratio.is_some())
                || a.limit <= 0.
                || a.threshold <= 0.
                || !matches!(
                    a.danger.as_str(),
                    "NORMAL" | "RATIO_LOCK" | "CAPACITY_LOCK" | "DELEVERAGE" | "TAKEOVER"
                )
            {
                return Err("account");
            }
            if a.ts > self.ts
                || a.book_ts > self.ts
                || prev
                    .is_some_and(|p| a.ts < p.accounts[i].ts || a.book_ts < p.accounts[i].book_ts)
            {
                return Err("clock");
            }
            if a.ts == 0
                || a.book_ts == 0
                || now - a.ts > ttl
                || now - a.book_ts > ttl
                || now > a.valid_until
            {
                return Err("stale");
            }
            let force = matches!(a.danger.as_str(), "DELEVERAGE" | "TAKEOVER");
            if (a.halt && !force)
                || (a.danger == "NORMAL"
                    && (a.ratio.is_some_and(|r| r <= a.threshold)
                        || a.leverage.is_none_or(|l| l >= a.limit)
                        || a.free <= 0.))
                || a.leverage.is_some_and(|l| l < 0.)
            {
                return Err("conflict");
            }
            forced |= force;
            joint |= force || a.danger == "RATIO_LOCK" || a.ratio.is_some_and(|v| v <= a.threshold);
            gross += a.gross;
        }
        if let Some(t) = &self.transfer {
            if !matches!(
                (t.from.as_str(), t.to.as_str()),
                ("Gate", "Bitget") | ("Bitget", "Gate")
            ) || !matches!(
                t.phase.as_str(),
                "RESERVED" | "DEBITED" | "UNKNOWN" | "SETTLED" | "RELEASED"
            ) || t.debit <= 0.
                || t.credit.is_some_and(|n| n <= 0. || n > t.debit)
                || (t.phase == "SETTLED" && t.credit.is_none())
                || (t.credit.is_some() && !matches!(t.phase.as_str(), "DEBITED" | "SETTLED"))
            {
                return Err("transfer");
            }
            joint |= matches!(t.phase.as_str(), "RESERVED" | "DEBITED" | "UNKNOWN");
        }
        if (gross - self.gross).abs() > 1e-9 || (joint && !self.lock) || forced != self.forced {
            return Err("conflict");
        }
        Ok(())
    }
    fn nav(&self) -> Option<f64> {
        let pending = match &self.transfer {
            Some(t) if t.phase == "UNKNOWN" => return None,
            Some(t) if t.phase == "DEBITED" => t.credit?,
            _ => 0.,
        };
        let nav = (self.accounts.iter().map(|a| a.equity).sum::<f64>() + pending) / self.units;
        nav.is_finite().then_some(nav)
    }
}

const MAX_BYTES: u64 = 16384;
async fn read(path: &Path) -> Result<Summary, &'static str> {
    if !tokio::fs::metadata(path)
        .await
        .map_err(|_| "missing")?
        .is_file()
    {
        return Err("invalid");
    }
    let f = tokio::fs::File::open(path).await.map_err(|_| "missing")?;
    let mut buf = Vec::with_capacity(2048);
    f.take(MAX_BYTES + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|_| "read")?;
    if buf.len() as u64 > MAX_BYTES {
        return Err("oversize");
    }
    serde_json::from_slice(&buf).map_err(|_| "invalid")
}

type Updates = watch::Receiver<Arc<String>>;
async fn publish(args: Args, tx: watch::Sender<Arc<String>>, demo: Vec<Summary>) {
    let mut clock = interval(Duration::from_secs(1));
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut prev: Option<Summary> = None;
    let mut series = VecDeque::new();
    let mut tick = 0;
    // The demo curve is explicitly a complete replay, with a cursor on the current frame.
    for s in &demo {
        series.push_back((s.ts, s.nav()));
    }
    loop {
        clock.tick().await;
        let mut msg = if let Some(path) = &args.input {
            let sample = timeout(Duration::from_millis(500), read(path))
                .await
                .unwrap_or(Err("timeout"));
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            match sample.and_then(|s| s.check(now, args.ttl_ms, prev.as_ref()).map(|_| s)) {
                Ok(s) => {
                    let nav = s.nav();
                    if series.back().is_none_or(|(ts, v)| *ts != s.ts || *v != nav) {
                        series.push_back((s.ts, nav));
                    }
                    let value =
                        json!({"status":"ok","demo":false,"age":now-s.ts,"snapshot":s,"nav":nav});
                    prev = Some(s);
                    value
                }
                Err(reason) => {
                    if series.back().is_some_and(|(_, v)| v.is_some()) {
                        // Keep the source clock monotonic even if the next valid sample lags wall time.
                        if let Some(s) = &prev {
                            series.push_back((s.ts, None));
                        }
                    }
                    json!({"status":reason,"demo":false})
                }
            }
        } else {
            let step = tick / 4;
            let s = &demo[step];
            tick = (tick + 1) % (demo.len() * 4);
            json!({"status":"ok","demo":true,"step":step,"snapshot":s,"nav":s.nav()})
        };
        while series.len() > 300 {
            series.pop_front();
        }
        if msg["status"] == "ok" {
            msg["history"] = json!(series);
        }
        if tx.send(Arc::new(msg.to_string())).is_err() {
            return;
        }
    }
}
async fn stream(mut socket: WebSocket, mut rx: Updates) {
    loop {
        let data = rx.borrow_and_update().as_ref().clone();
        if !matches!(
            timeout(Duration::from_secs(2), socket.send(Message::Text(data))).await,
            Ok(Ok(()))
        ) {
            break;
        }
        tokio::select! {
            result = rx.changed() => if result.is_err(){break;},
            // One-way socket. No requests, subscriptions or commands are accepted.
            _ = socket.recv() => break,
        }
    }
}
async fn local_only(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|x| x.to_str().ok())
        .unwrap_or("");
    if !matches!(host.split(':').next(), Some("127.0.0.1" | "localhost")) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(req).await;
    response.headers_mut().insert(header::CONTENT_SECURITY_POLICY,header::HeaderValue::from_static(
        "default-src 'self'; connect-src 'self' ws://127.0.0.1:* ws://localhost:*; frame-ancestors 'none'; object-src 'none'"));
    response
}
async fn ws(headers: HeaderMap, upgrade: WebSocketUpgrade, State(rx): State<Updates>) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if origin.as_bytes() != format!("http://{host}").as_bytes() {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    upgrade
        .max_message_size(128)
        .max_frame_size(128)
        .on_upgrade(move |s| stream(s, rx))
}
async fn snapshot(State(rx): State<Updates>) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        rx.borrow().as_ref().clone(),
    )
}
async fn health(State(rx): State<Updates>) -> StatusCode {
    match serde_json::from_str::<Value>(&rx.borrow()) {
        Ok(v)
            if v["status"] == "ok"
                && v["nav"].is_number()
                && (v["snapshot"]["residual"].is_number() || v["schema"] == "fair_cross") =>
        {
            StatusCode::OK
        }
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut demo = vec![];
    if args.demo {
        for line in web!("margin_demo.jsonl").lines() {
            let s: Summary = serde_json::from_str(line)?;
            s.check(s.ts, args.ttl_ms, demo.last())
                .map_err(anyhow::Error::msg)?;
            demo.push(s);
        }
        anyhow::ensure!(demo.len() == 5, "incomplete demo");
    }
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, args.port))
        .await
        .context("bind fair_cross viz")?;
    eprintln!("fair_cross viz  http://{}", listener.local_addr()?);
    let (tx, rx) = watch::channel(Arc::new(
        json!({"status":"starting","demo":args.demo}).to_string(),
    ));
    let account_mode = args.account_state.is_some();
    if let Some(path) = args.account_state {
        tokio::spawn(accounts::publish(path, args.ttl_ms, tx));
    } else {
        tokio::spawn(publish(args, tx, demo));
    }
    let app = Router::new()
        .route(
            "/",
            get(move || async move {
                Html(if account_mode {
                    web!("accounts.html")
                } else {
                    web!("viz.html")
                })
            }),
        )
        .route(
            "/accounts.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript")],
                    web!("accounts.js"),
                )
            }),
        )
        .route("/ws/fair-cross", get(ws))
        .route(
            "/style.css",
            get(|| async { ([(header::CONTENT_TYPE, "text/css")], web!("style.css")) }),
        )
        .route(
            "/viz.js",
            get(|| async { ([(header::CONTENT_TYPE, "text/javascript")], web!("viz.js")) }),
        )
        .route("/ws", get(ws))
        .route("/api/snapshot", get(snapshot))
        .route("/healthz", get(health))
        .layer(axum::middleware::from_fn(local_only))
        .with_state(rx);
    axum::serve(listener, app)
        .await
        .context("serve fair_cross viz")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(i: usize) -> Summary {
        serde_json::from_str(web!("margin_demo.jsonl").lines().nth(i).unwrap()).unwrap()
    }

    #[test]
    fn demo_preserves_equity_and_delays_unlock() {
        for (i, expected) in [1., 1., 0.9999, 0.9999, 0.9999].into_iter().enumerate() {
            let s = frame(i);
            s.check(s.ts, 3000, i.checked_sub(1).map(frame).as_ref())
                .unwrap();
            assert_eq!(s.lock, i != 4);
            assert!((s.nav().unwrap() - expected).abs() < 1e-12);
        }
        assert!(frame(1).cap < frame(0).cap);
    }
    #[test]
    fn unverified_in_flight_has_no_nav() {
        let mut s = frame(2);
        s.transfer.as_mut().unwrap().credit = None;
        assert_eq!(s.nav(), None);
        s.transfer.as_mut().unwrap().phase = "UNKNOWN".into();
        assert_eq!(s.nav(), None);
        s.transfer.as_mut().unwrap().to = "Binance".into();
        assert_eq!(s.check(s.ts, 3000, None), Err("transfer"));
    }
    #[test]
    fn capital_units_do_not_create_returns() {
        let mut s = frame(0);
        s.accounts[0].equity += 0.25;
        s.units += 0.25;
        assert!((s.nav().unwrap() - 1.).abs() < 1e-12);
        s.units = 0.;
        assert_eq!(s.check(s.ts, 3000, None), Err("invalid"));
    }
    #[test]
    fn missing_fields_never_imply_clearance() {
        let mut v = serde_json::to_value(frame(4)).unwrap();
        for k in ["ratio", "leverage", "no_mm"] {
            let mut bad = v.clone();
            bad["accounts"][0].as_object_mut().unwrap().remove(k);
            assert!(serde_json::from_value::<Summary>(bad).is_err());
        }
        v.as_object_mut().unwrap().remove("transfer");
        assert!(serde_json::from_value::<Summary>(v).is_err());
        let mut s = frame(4);
        s.accounts[0].ratio = None;
        assert_eq!(s.check(s.ts, 3000, None), Err("account"));
        s.accounts[0].no_mm = true;
        s.accounts[0].native_ratio = None;
        s.check(s.ts, 3000, None).unwrap();
        s.accounts[1].name = "Gate".into();
        assert_eq!(s.check(s.ts, 3000, None), Err("account"));
    }
    #[test]
    fn stale_or_rewritten_summary_is_hidden() {
        let mut s = frame(4);
        assert_eq!(s.check(s.ts + 3001, 3000, None), Err("stale"));
        assert_eq!(s.check(s.ts - 1, 3000, None), Err("clock"));
        assert_eq!(frame(3).check(s.ts, 3000, Some(&s)), Err("clock"));
        s.accounts[0].book_ts -= 3001;
        assert_eq!(s.check(s.ts, 3000, None), Err("stale"));
        s = frame(4);
        s.accounts[2].equity += 1.;
        assert_eq!(s.check(s.ts, 3000, Some(&frame(4))), Err("clock"));
        s.accounts[0].valid_until = s.ts - 1;
        assert_eq!(s.check(s.ts, 3000, None), Err("stale"));
    }
    #[test]
    fn detect_conflicting_permissions_and_gross() {
        let mut s = frame(0);
        s.lock = false;
        assert_eq!(s.check(s.ts, 3000, None), Err("conflict"));
        s = frame(4);
        s.gross = 0.;
        assert_eq!(s.check(s.ts, 3000, None), Err("conflict"));
        s = frame(4);
        s.accounts[1].danger = "CAPACITY_LOCK".into();
        s.check(s.ts, 3000, None).unwrap();
        assert!(!s.lock);
    }
    #[tokio::test]
    async fn invalid_or_oversized_snapshot_is_not_served() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("summary");
        assert_eq!(read(&path).await.err(), Some("missing"));
        std::fs::write(&path, b"{}").unwrap();
        assert_eq!(read(&path).await.err(), Some("invalid"));
        std::fs::write(&path, vec![b'x'; MAX_BYTES as usize + 1]).unwrap();
        assert_eq!(read(&path).await.err(), Some("oversize"));
    }
}
