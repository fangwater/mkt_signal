//! Publishes each daily decision to a native Manager account, as
//! cn-futures-01 does: one strategy member per product (`<group>-<product>`)
//! in one strategy group, so each product keeps its own strategy NAV. A
//! Manager login binds the group and members and mints the group's publish
//! token; the token then carries every
//! target batch. A decision is retried until Manager acknowledges it, and the
//! acknowledged decision survives restarts.
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, NaiveDate, Weekday};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};

const RETRY: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Manager API base, e.g. `http://127.0.0.1:18211/api`.
    pub manager_url: String,
    pub source_id: String,
    /// Members are `<strategy_group>-<product>`, one per product.
    pub strategy_group: String,
    /// Environment variable (or private token file name) of the group's publish token.
    pub token_env: String,
    /// `KEY=value` file with CN_FUTURES_ADMIN_USERNAME / CN_FUTURES_ADMIN_PASSWORD.
    pub manager_login: PathBuf,
}

impl Settings {
    pub fn validate(&self) -> Result<()> {
        let url = reqwest::Url::parse(&self.manager_url).context("publication.manager_url")?;
        ensure!(
            matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
            "publication.manager_url must be HTTP(S)"
        );
        let id = |v: &str| {
            !v.is_empty()
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        };
        ensure!(
            id(&self.source_id) && id(&self.strategy_group),
            "publication source and group must be plain identifiers"
        );
        ensure!(
            !self.token_env.is_empty()
                && self
                    .token_env
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
            "publication.token_env must be an environment variable name"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Decision {
    pub signal_day: u32,
    /// The trading day the targets are for; absent means the weekday after
    /// `signal_day` (a decision taken after the close).
    pub trading_day: Option<u32>,
    pub decided_ms: i64,
    pub targets: BTreeMap<String, i64>,
}

impl Decision {
    /// The decision as recorded in positions.json.
    pub fn from_record(decided_ms: i64, decision: &Value) -> Result<Self> {
        let signal_day = decision["signal_day"]
            .as_u64()
            .and_then(|d| u32::try_from(d).ok())
            .context("decision lacks its signal day")?;
        let targets = serde_json::from_value(decision["targets"].clone())
            .context("decision targets must map contracts to lots")?;
        Ok(Self {
            signal_day,
            trading_day: None,
            decided_ms,
            targets,
        })
    }
    fn signature(&self) -> String {
        let body = json!({"signal_day": self.signal_day, "targets": self.targets});
        hex::encode(Sha256::digest(body.to_string().as_bytes()))
    }
}

/// A decision taken after day D's close targets the next weekday's session
/// (holidays only push the real trading day later).
fn next_trading_day(day: u32) -> Option<String> {
    let mut date = NaiveDate::parse_from_str(&day.to_string(), "%Y%m%d").ok()?;
    loop {
        date = date.succ_opt()?;
        if !matches!(date.weekday(), Weekday::Sat | Weekday::Sun) {
            return Some(date.format("%Y%m%d").to_string());
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Outbox {
    source_id: String,
    strategy_group: String,
    acknowledged: Option<String>,
    batch_id: Option<String>,
}

pub struct Publisher {
    tx: watch::Sender<Option<Decision>>,
    status: Arc<Mutex<Value>>,
    task: JoinHandle<()>,
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Publisher {
    /// `products` is the fixed product universe; each is one member.
    pub fn start(settings: Settings, products: &[&str], data: &Path) -> Result<Self> {
        settings.validate()?;
        let client = Client::new(settings, products, data)?;
        let status = Arc::new(Mutex::new(json!({"state": "pending"})));
        let (tx, rx) = watch::channel(None);
        let task = tokio::spawn(client.run(rx, status.clone()));
        Ok(Self { tx, status, task })
    }
    pub fn observe(&self, decision: Decision) {
        if self.tx.borrow().as_ref() != Some(&decision) {
            self.tx.send_replace(Some(decision));
        }
    }
    pub fn status(&self) -> Value {
        self.status.lock().map(|s| s.clone()).unwrap_or(Value::Null)
    }
}

struct Client {
    http: reqwest::Client,
    settings: Settings,
    /// Product code (upper case) -> member strategy name.
    members: BTreeMap<String, String>,
    base: String,
    outbox_path: PathBuf,
    tokens: PathBuf,
    outbox: Outbox,
    session: Option<String>,
}

#[derive(Deserialize)]
struct Watermark {
    source_id: String,
    strategy_group: String,
    revision: i64,
    members: BTreeSet<String>,
}

impl Client {
    fn new(settings: Settings, products: &[&str], data: &Path) -> Result<Self> {
        let members = products
            .iter()
            .map(|p| {
                (
                    p.to_ascii_uppercase(),
                    format!("{}-{}", settings.strategy_group, p.to_ascii_lowercase()),
                )
            })
            .collect();
        let outbox_path = data.join("manager_publication.json");
        let outbox = match std::fs::read(&outbox_path) {
            Ok(bytes) => {
                let outbox: Outbox =
                    serde_json::from_slice(&bytes).context("decode manager_publication.json")?;
                ensure!(
                    outbox.source_id == settings.source_id
                        && outbox.strategy_group == settings.strategy_group,
                    "manager_publication.json belongs to another account or group"
                );
                outbox
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Outbox {
                source_id: settings.source_id.clone(),
                strategy_group: settings.strategy_group.clone(),
                ..Outbox::default()
            },
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(15))
                .build()?,
            base: settings.manager_url.trim_end_matches('/').to_owned(),
            members,
            settings,
            outbox_path,
            tokens: data.join("tokens"),
            outbox,
            session: None,
        })
    }

    async fn run(mut self, mut rx: watch::Receiver<Option<Decision>>, status: Arc<Mutex<Value>>) {
        loop {
            let desired = rx.borrow_and_update().clone();
            if let Some(decision) = desired {
                let signature = decision.signature();
                if self.outbox.acknowledged.as_deref() != Some(signature.as_str()) {
                    let result = self.deliver(&decision, &signature).await;
                    let now = chrono::Utc::now().timestamp_millis();
                    let value = match result {
                        Ok(batch) => {
                            println!(
                                "{}",
                                json!({"event":"manager_published","source_id":self.settings.source_id,
                                    "batch_id":batch,"signal_day":decision.signal_day})
                            );
                            json!({"state":"ok","batch_id":batch,"signal_day":decision.signal_day,"at_ms":now})
                        }
                        Err(error) => {
                            eprintln!(
                                "{}",
                                json!({"event":"manager_publish_failed","error":format!("{error:#}")})
                            );
                            json!({"state":"error","error":format!("{error:#}"),"at_ms":now})
                        }
                    };
                    if let Ok(mut slot) = status.lock() {
                        *slot = value;
                    }
                }
            }
            tokio::select! {
                changed = rx.changed() => if changed.is_err() { return },
                _ = tokio::time::sleep(RETRY) => {}
            }
        }
    }

    fn member_names(&self) -> BTreeSet<String> {
        self.members.values().cloned().collect()
    }

    /// Each member's contracts; a product without a target trades zero, and so
    /// does a `bound` member whose product left the configuration.
    fn split(
        &self,
        bound: &BTreeSet<String>,
        targets: &BTreeMap<String, i64>,
    ) -> Result<BTreeMap<String, BTreeMap<String, i64>>> {
        let mut strategies: BTreeMap<String, BTreeMap<String, i64>> = self
            .members
            .values()
            .chain(bound)
            .map(|name| (name.clone(), BTreeMap::new()))
            .collect();
        for (market, &lots) in targets {
            let symbol = market.split_once(':').map_or(market.as_str(), |(_, s)| s);
            let product: String = symbol
                .chars()
                .take_while(char::is_ascii_alphabetic)
                .collect::<String>()
                .to_ascii_uppercase();
            let member = self
                .members
                .get(&product)
                .with_context(|| format!("{market} belongs to no configured product"))?;
            strategies
                .get_mut(member)
                .context("member roster")?
                .insert(market.clone(), lots);
        }
        Ok(strategies)
    }

    async fn deliver(&mut self, decision: &Decision, signature: &str) -> Result<String> {
        let settings = self.settings.clone();
        let members = self.member_names();
        let bound = match self.token() {
            Some(_) => self.watermark().await.ok(),
            None => None,
        };
        if bound
            .as_ref()
            .is_none_or(|w| !members.is_subset(&w.members))
        {
            // A missing or rejected token, or an incomplete roster.
            self.bind(bound.is_none()).await?;
        }
        let watermark = self.watermark().await?;
        ensure!(
            watermark.source_id == settings.source_id
                && watermark.strategy_group == settings.strategy_group
                && members.is_subset(&watermark.members),
            "Manager group {} must hold {:?}",
            settings.strategy_group,
            members
        );
        // Manager wants every bound member in each batch.
        let strategies = self.split(&watermark.members, &decision.targets)?;
        let now_us = chrono::Utc::now().timestamp_micros();
        let decided_us = (decision.decided_ms * 1000).min(now_us);
        let batch_id = format!(
            "{}-{}-{}",
            settings.strategy_group, decision.signal_day, now_us
        );
        let request = json!({
            "strategy_group": settings.strategy_group,
            "batch_id": batch_id,
            "expected_revision": watermark.revision,
            "decision_us": now_us,
            "trading_day": decision.trading_day.map_or_else(
                || next_trading_day(decision.signal_day),
                |day| Some(day.to_string()),
            ),
            "signal_times": strategies.keys().map(|m| (m.clone(), decided_us)).collect::<BTreeMap<_, _>>(),
            "strategies": strategies,
        });
        let token = self.token().context("missing publish token")?;
        let response = self
            .http
            .post(format!(
                "{}/native/sources/{}/target-batches",
                self.base, settings.source_id
            ))
            .header("X-CTA-Publish-Token", token)
            .json(&request)
            .send()
            .await
            .context("Manager target batch result unknown; retrying")?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        ensure!(
            status.is_success(),
            "Manager target batch HTTP {}: {}",
            status.as_u16(),
            error_text(&text)
        );
        let receipt: Value = serde_json::from_str(&text).context("decode batch receipt")?;
        ensure!(
            receipt["batch_id"] == json!(batch_id)
                && receipt["source_id"] == json!(settings.source_id),
            "Manager receipt identity mismatch"
        );
        self.outbox.acknowledged = Some(signature.to_owned());
        self.outbox.batch_id = Some(batch_id.clone());
        write_private(&self.outbox_path, &serde_json::to_vec_pretty(&self.outbox)?)?;
        Ok(batch_id)
    }

    async fn watermark(&self) -> Result<Watermark> {
        let token = self.token().context("missing publish token")?;
        let response = self
            .http
            .get(format!(
                "{}/native/sources/{}/netting/publication",
                self.base, self.settings.source_id
            ))
            .query(&[("strategy_group", &self.settings.strategy_group)])
            .header("X-CTA-Publish-Token", token)
            .send()
            .await
            .context("Manager publication metadata unavailable")?;
        ensure!(
            response.status().is_success(),
            "Manager publication metadata HTTP {}",
            response.status().as_u16()
        );
        response
            .json()
            .await
            .context("decode Manager group metadata")
    }

    fn token(&self) -> Option<String> {
        std::env::var(&self.settings.token_env)
            .ok()
            .filter(|t| !t.is_empty())
            .or_else(|| {
                std::fs::read_to_string(self.tokens.join(&self.settings.token_env))
                    .ok()
                    .map(|t| t.trim().to_owned())
                    .filter(|t| !t.is_empty())
            })
    }

    /// Creates the member strategies, binds the group and its members
    /// (initializing a new ledger if needed) and mints a token when none is
    /// stored or the stored one was rejected.
    async fn bind(&mut self, mint: bool) -> Result<()> {
        let s = self.settings.clone();
        let members = self.member_names();
        let note = format!("automatic binding by {}", s.strategy_group);
        let catalog = self
            .call(Method::GET, "/catalog/position-strategies", None)
            .await?;
        let known: BTreeSet<String> = catalog
            .as_array()
            .context("decode position strategies")?
            .iter()
            .filter_map(|row| row["strategy_name"].as_str().map(str::to_owned))
            .collect();
        for name in members.difference(&known) {
            self.call(
                Method::POST,
                "/catalog/position-strategies",
                Some(json!({"strategy_name": name, "targets": {}})),
            )
            .await?;
        }
        let netting_path = format!("/native/sources/{}/netting", s.source_id);
        match self.call(Method::GET, &netting_path, None).await {
            Ok(netting) => {
                let portfolio = &netting["portfolio"];
                let bound: BTreeSet<String> = portfolio["strategy_groups"][&s.strategy_group]
                    ["members"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                let missing: Vec<_> = members.difference(&bound).cloned().collect();
                if !missing.is_empty() {
                    let revision = portfolio["revision"].as_i64().context("netting revision")?;
                    self.call(
                        Method::POST,
                        &format!("{netting_path}/extend-scope"),
                        Some(json!({
                            "event_id": format!("auto-bind-{}-r{revision}", s.strategy_group),
                            "expected_revision": revision,
                            "strategy_group": s.strategy_group,
                            "members": missing,
                            "contracts": {},
                            "note": note,
                        })),
                    )
                    .await?;
                }
            }
            Err(e) if e.to_string().contains("HTTP 404") => {
                self.call(
                    Method::POST,
                    &netting_path,
                    Some(json!({
                        "strategy_groups": {&s.strategy_group: members},
                        "contracts": {}, "positions": {}, "note": note,
                    })),
                )
                .await?;
            }
            Err(e) => return Err(e),
        }
        if mint {
            let minted = self
                .call(
                    Method::POST,
                    &format!("{netting_path}/publish-token"),
                    Some(json!({"strategy_group": s.strategy_group})),
                )
                .await?;
            let token = minted["publish_token"]
                .as_str()
                .context("Manager returned no publish token")?;
            std::fs::create_dir_all(&self.tokens)?;
            write_private(&self.tokens.join(&s.token_env), token.as_bytes())?;
        }
        Ok(())
    }

    fn credentials(&self) -> Result<(String, String)> {
        use std::os::unix::fs::PermissionsExt;
        let path = &self.settings.manager_login;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("Manager login {}", path.display()))?
            .permissions()
            .mode();
        ensure!(mode & 0o077 == 0, "Manager login file must be private");
        let mut values = BTreeMap::new();
        for line in std::fs::read_to_string(path)?.lines() {
            let line = line.trim();
            if let Some((k, v)) = line.split_once('=').filter(|_| !line.starts_with('#')) {
                values.insert(
                    k.trim().trim_start_matches("export ").trim().to_owned(),
                    v.trim().trim_matches(['"', '\'']).to_owned(),
                );
            }
        }
        Ok((
            values
                .remove("CN_FUTURES_ADMIN_USERNAME")
                .context("login lacks CN_FUTURES_ADMIN_USERNAME")?,
            values
                .remove("CN_FUTURES_ADMIN_PASSWORD")
                .context("login lacks CN_FUTURES_ADMIN_PASSWORD")?,
        ))
    }

    async fn call(&mut self, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        for attempt in 0..2 {
            if self.session.is_none() {
                let (username, password) = self.credentials()?;
                let response = self
                    .http
                    .post(format!("{}/auth/login", self.base))
                    .json(&json!({"username": username, "password": password}))
                    .send()
                    .await
                    .context("Manager login unavailable")?;
                ensure!(
                    response.status().is_success(),
                    "Manager login HTTP {}",
                    response.status().as_u16()
                );
                self.session = response
                    .headers()
                    .get_all(reqwest::header::SET_COOKIE)
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .filter_map(|c| c.split(';').next().map(str::trim))
                    .find(|pair| pair.split_once('=').is_some_and(|(_, v)| !v.is_empty()))
                    .map(str::to_owned);
                ensure!(self.session.is_some(), "Manager login returned no session");
            }
            let mut request = self
                .http
                .request(method.clone(), format!("{}{path}", self.base))
                .header(
                    reqwest::header::COOKIE,
                    self.session.clone().unwrap_or_default(),
                );
            if let Some(body) = &body {
                request = request.json(body);
            }
            let response = request
                .send()
                .await
                .with_context(|| format!("Manager {path} unavailable"))?;
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && attempt == 0 {
                self.session = None;
                continue;
            }
            let text = response.text().await.unwrap_or_default();
            ensure!(
                status.is_success(),
                "Manager {path} HTTP {}: {}",
                status.as_u16(),
                error_text(&text)
            );
            return Ok(serde_json::from_str(&text).unwrap_or(Value::Null));
        }
        bail!("Manager rejected the account session")
    }
}

fn error_text(text: &str) -> String {
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|v| v["error"].as_str().map(str::to_owned))
        .unwrap_or_else(|| text.chars().take(300).collect())
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let temporary = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_trading_day_skips_weekends() {
        assert_eq!(next_trading_day(20261211).as_deref(), Some("20261214"));
        assert_eq!(next_trading_day(20261215).as_deref(), Some("20261216"));
    }

    #[test]
    fn signature_ignores_decision_time_and_settings_validate() {
        let targets = BTreeMap::from([("DCE:j2701".to_owned(), 10)]);
        let a = Decision {
            signal_day: 20261215,
            trading_day: None,
            decided_ms: 1,
            targets: targets.clone(),
        };
        let b = Decision {
            decided_ms: 2,
            ..a.clone()
        };
        assert_eq!(a.signature(), b.signature());
        let settings = Settings {
            manager_url: "http://127.0.0.1:18211/api".into(),
            source_id: "cn-futures-paper01".into(),
            strategy_group: "cn-futures-cross-sectional-01".into(),
            token_env: "CN_CTA_LINEAR_01_PUBLISH_TOKEN".into(),
            manager_login: "/tmp/login".into(),
        };
        settings.validate().unwrap();
        assert!(Settings {
            token_env: "lower".into(),
            ..settings.clone()
        }
        .validate()
        .is_err());
        let client = Client::new(settings, &["J", "JM", "SF"], Path::new("/nonexistent")).unwrap();
        let split = client
            .split(
                &BTreeSet::from(["cn-futures-cross-sectional-01-fg".to_owned()]),
                &BTreeMap::from([("DCE:j2701".to_owned(), 10), ("DCE:jm2705".to_owned(), -3)]),
            )
            .unwrap();
        assert_eq!(
            split,
            BTreeMap::from([
                // Bound in Manager but no longer configured: flat.
                (
                    "cn-futures-cross-sectional-01-fg".to_owned(),
                    BTreeMap::new()
                ),
                (
                    "cn-futures-cross-sectional-01-j".to_owned(),
                    BTreeMap::from([("DCE:j2701".to_owned(), 10)])
                ),
                (
                    "cn-futures-cross-sectional-01-jm".to_owned(),
                    BTreeMap::from([("DCE:jm2705".to_owned(), -3)])
                ),
                (
                    "cn-futures-cross-sectional-01-sf".to_owned(),
                    BTreeMap::new()
                ),
            ])
        );
        assert!(client
            .split(
                &BTreeSet::new(),
                &BTreeMap::from([("SHFE:cu2701".to_owned(), 1)])
            )
            .is_err());
        let record = json!({"signal_day": 20261215, "targets": {"DCE:j2701": 10}});
        assert_eq!(Decision::from_record(1, &record).unwrap(), a);
    }
}
