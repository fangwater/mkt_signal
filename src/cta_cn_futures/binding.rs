//! Automatic Manager binding: every frequency that trades has its Manager
//! member, every product group exists, and every group has a publish token.
//!
//! The worker signs in with an existing Manager account (operations are
//! recorded under it) and acts only on its own account source and on groups
//! named after this instance. Members are only ever added: one that stops
//! trading keeps its binding and publishes zero, so Exec flattens it.
use super::config::{Config, PublicationConfig};
use anyhow::{bail, ensure, Context, Result};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};

/// The Manager binding one product needs.
#[derive(Clone)]
pub(super) struct Want {
    pub symbol: String,
    pub group: String,
    /// Members of the frequencies that trade now.
    pub members: BTreeSet<String>,
    pub settings: PublicationConfig,
}

/// What each product needs, from the stored configurations.
pub(super) fn wanted(stored: &BTreeMap<String, Config>) -> Vec<Want> {
    use crate::cta_factor_calc::config::Interval;
    let mut wants = Vec::new();
    for cfg in stored.values() {
        let (Ok(group), Some(settings)) = (cfg.strategy_group(), cfg.publication_settings()) else {
            continue;
        };
        let trading: Vec<_> = [
            Interval::Hour,
            Interval::Minute,
            Interval::FiveMinutes,
            Interval::FifteenMinutes,
        ]
        .into_iter()
        .filter(|&interval| cfg.for_interval(interval).trading())
        .collect();
        // v3 publishes one product member; otherwise one per frequency.
        // A product decided by the day alone trades through its summary too.
        let members = if cfg.summarizes() {
            (!trading.is_empty() || cfg.trades_day())
                .then(|| format!("{group}-summary"))
                .into_iter()
                .collect()
        } else {
            trading
                .into_iter()
                .map(|interval| format!("{group}-{}", interval.name()))
                .collect()
        };
        wants.push(Want {
            symbol: cfg.symbol.clone(),
            group,
            members,
            settings: settings.clone(),
        });
    }
    wants
}

#[derive(Deserialize)]
pub(super) struct Netting {
    pub portfolio: Portfolio,
    /// Lots Exec attributes per contract and strategy.
    #[serde(default)]
    pub exec_ledger: BTreeMap<String, BTreeMap<String, i64>>,
    #[serde(default)]
    pub stopped: BTreeSet<String>,
}
#[derive(Deserialize)]
pub(super) struct Portfolio {
    pub revision: i64,
    #[serde(default)]
    pub strategy_groups: BTreeMap<String, GroupRow>,
    #[serde(default)]
    pub targets: BTreeMap<String, BTreeMap<String, i64>>,
}
#[derive(Deserialize)]
pub(super) struct GroupRow {
    #[serde(default)]
    pub members: BTreeSet<String>,
}

/// Members bound in Manager that nothing here uses any more (a frequency
/// member after the switch to v3, a disabled frequency), once both Exec and
/// Manager hold them flat. A group keeps at least one member in use, so an
/// off-roster product's group (and its publish token) stays.
pub(super) fn retirable(wanted: &[Want], netting: &Netting) -> BTreeMap<String, BTreeSet<String>> {
    let held = |name: &str| {
        netting
            .exec_ledger
            .values()
            .any(|row| row.get(name).is_some_and(|&lots| lots != 0))
            || netting
                .portfolio
                .targets
                .get(name)
                .is_some_and(|row| row.values().any(|&lots| lots != 0))
    };
    let mut retire = BTreeMap::new();
    for want in wanted {
        let Some(group) = netting.portfolio.strategy_groups.get(&want.group) else {
            continue;
        };
        if !want.members.iter().any(|name| group.members.contains(name)) {
            continue;
        }
        let idle: BTreeSet<_> = group
            .members
            .iter()
            .filter(|name| !want.members.contains(*name) && !held(name))
            .cloned()
            .collect();
        if !idle.is_empty() {
            retire.insert(want.group.clone(), idle);
        }
    }
    retire
}

/// One group's missing binding.
#[derive(Debug, PartialEq)]
pub(super) struct Step {
    pub symbol: String,
    pub group: String,
    pub missing: BTreeSet<String>,
    pub mint: bool,
    pub token_env: String,
}
/// Bindings to add: members that trade but are not bound, and a token for
/// every group without one locally. A group is created only with members.
pub(super) fn plan(
    wanted: &[Want],
    portfolio: &Portfolio,
    has_token: impl Fn(&Want) -> bool,
) -> Vec<Step> {
    let mut steps = Vec::new();
    for want in wanted {
        let bound = portfolio.strategy_groups.get(&want.group);
        let missing: BTreeSet<_> = want
            .members
            .iter()
            .filter(|name| bound.is_none_or(|group| !group.members.contains(*name)))
            .cloned()
            .collect();
        let exists = bound.is_some() || !missing.is_empty();
        let mint = exists && !has_token(want);
        if !missing.is_empty() || mint {
            steps.push(Step {
                symbol: want.symbol.clone(),
                group: want.group.clone(),
                missing,
                mint,
                token_env: want.settings.token_env.clone(),
            });
        }
    }
    steps
}

pub(super) struct Binder {
    http: reqwest::Client,
    base: String,
    source_id: String,
    instance: String,
    login: PathBuf,
    tokens: PathBuf,
    session: Option<String>,
    status: Value,
}

/// Result of one synchronisation.
pub(super) struct Outcome {
    pub status: Value,
    /// Products whose group changed and should publish again.
    pub rebound: BTreeSet<String>,
}

impl Binder {
    /// `None` when the instance publishes nowhere or has no Manager login.
    pub fn new(root: &Config) -> Result<Option<Self>> {
        let Some(settings) = root.publication.as_ref() else {
            return Ok(None);
        };
        let Some(login) = settings.manager_login.clone() else {
            return Ok(None);
        };
        Ok(Some(Self {
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .context("create Manager binding client")?,
            base: settings.manager_url.trim_end_matches('/').to_owned(),
            source_id: settings.source_id.clone(),
            instance: root.strategy_group()?,
            login,
            tokens: root.token_directory(),
            session: None,
            status: json!({"state":"pending"}),
        }))
    }
    pub fn status(&self) -> Value {
        self.status.clone()
    }
    fn in_scope(&self, step: &Step) -> bool {
        let prefix = format!("{}-", self.instance);
        (step.group == self.instance || step.group.starts_with(&prefix))
            && step
                .missing
                .iter()
                .all(|name| name.starts_with(&format!("{}-", step.group)))
    }
    fn credentials(&self) -> Result<(String, String)> {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(&self.login)
            .with_context(|| format!("Manager login {}", self.login.display()))?;
        ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "Manager login file must be private"
        );
        let mut values = BTreeMap::new();
        for line in std::fs::read_to_string(&self.login)?.lines() {
            let line = line.trim();
            if line.starts_with('#') {
                continue;
            }
            if let Some((key, value)) = line.split_once('=') {
                let key = key.trim().trim_start_matches("export ").trim();
                values.insert(
                    key.to_owned(),
                    value.trim().trim_matches(['"', '\'']).to_owned(),
                );
            }
        }
        Ok((
            values
                .remove("CN_FUTURES_ADMIN_USERNAME")
                .context("Manager login lacks CN_FUTURES_ADMIN_USERNAME")?,
            values
                .remove("CN_FUTURES_ADMIN_PASSWORD")
                .context("Manager login lacks CN_FUTURES_ADMIN_PASSWORD")?,
        ))
    }
    async fn sign_in(&mut self) -> Result<()> {
        let (username, password) = self.credentials()?;
        let response = self
            .http
            .post(format!("{}/auth/login", self.base))
            .json(&json!({"username":username,"password":password}))
            .send()
            .await
            .context("Manager login unavailable")?;
        ensure!(
            response.status().is_success(),
            "Manager login HTTP {}",
            response.status().as_u16()
        );
        // The session cookie's name differs between Manager services
        // (`cn_cta_session` natively): send back whatever pair it set.
        let session = response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .filter_map(|cookie| cookie.split(';').next().map(str::trim))
            .find(|pair| {
                pair.split_once('=')
                    .is_some_and(|(_, value)| !value.is_empty())
            })
            .map(str::to_owned)
            .context("Manager login returned no session")?;
        self.session = Some(session);
        Ok(())
    }
    /// One Manager call with the account session; signs in again once when
    /// the session expired.
    async fn call(&mut self, method: Method, path: &str, body: Option<&Value>) -> Result<Value> {
        for attempt in 0..2 {
            if self.session.is_none() {
                self.sign_in().await?;
            }
            let mut request = self
                .http
                .request(method.clone(), format!("{}{path}", self.base))
                .header(
                    reqwest::header::COOKIE,
                    self.session.as_deref().unwrap_or_default(),
                );
            if let Some(body) = body {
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
            if !status.is_success() {
                let reason = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v["error"].as_str().map(str::to_owned))
                    .unwrap_or(text);
                bail!("Manager {path} HTTP {}: {reason}", status.as_u16());
            }
            return Ok(serde_json::from_str(&text).unwrap_or(Value::Null));
        }
        bail!("Manager rejected the account session")
    }
    fn has_token(&self, want: &Want) -> bool {
        super::publication::publish_token(&want.settings, &self.tokens).is_some()
    }
    /// Adds every missing binding; failures leave the rest for the next round.
    pub async fn sync(&mut self, wanted: &[Want]) -> Outcome {
        let mut rebound = BTreeSet::new();
        let result = self.run(wanted, &mut rebound).await;
        let now = chrono::Utc::now().timestamp_micros();
        self.status = match result {
            Ok(changes) => json!({"state":"ok","synced_us":now,
                "added":changes["added"],"retired":changes["retired"]}),
            Err(error) => json!({"state":"error","synced_us":now,"error":format!("{error:#}"),
                "rebound":rebound}),
        };
        Outcome {
            status: self.status.clone(),
            rebound,
        }
    }
    async fn netting(&mut self) -> Result<Netting> {
        serde_json::from_value(
            self.call(
                Method::GET,
                &format!("/native/sources/{}/netting", self.source_id),
                None,
            )
            .await?,
        )
        .context("decode Manager netting state")
    }
    async fn run(&mut self, wanted: &[Want], rebound: &mut BTreeSet<String>) -> Result<Value> {
        let added = self.add(wanted, rebound).await?;
        let retired = self.retire(wanted, rebound).await?;
        Ok(json!({"added":added,"retired":retired}))
    }
    /// Stops, then deletes, every bound member nothing uses any more once it
    /// is flat; a later need binds it again (Manager admits deleted names).
    async fn retire(&mut self, wanted: &[Want], rebound: &mut BTreeSet<String>) -> Result<Value> {
        let netting = self.netting().await?;
        let idle = retirable(wanted, &netting);
        let mut revision = netting.portfolio.revision;
        let mut retired = BTreeMap::new();
        for (group, members) in idle {
            let step = Step {
                symbol: String::new(),
                group: group.clone(),
                missing: members.clone(),
                mint: false,
                token_env: String::new(),
            };
            ensure!(
                self.in_scope(&step),
                "group {group} is outside this instance's scope {}",
                self.instance
            );
            let running: BTreeSet<_> = members.difference(&netting.stopped).cloned().collect();
            let note = format!("automatic cleanup by {}", self.instance);
            if !running.is_empty() {
                let receipt = self
                    .call(
                        Method::POST,
                        &format!("/native/sources/{}/netting/stop", self.source_id),
                        Some(&json!({"event_id":format!("auto-stop-{group}-r{revision}"),
                            "expected_revision":revision,"strategy_group":group,
                            "members":running,"note":note})),
                    )
                    .await?;
                revision = receipt["revision"]
                    .as_i64()
                    .context("Manager stop receipt lacks its revision")?;
            }
            let receipt = self
                .call(
                    Method::POST,
                    &format!("/native/sources/{}/netting/retire", self.source_id),
                    Some(
                        &json!({"event_id":format!("auto-retire-{group}-r{revision}"),
                        "expected_revision":revision,"strategy_group":group,
                        "members":members,"note":note}),
                    ),
                )
                .await?;
            revision = receipt["revision"]
                .as_i64()
                .context("Manager retire receipt lacks its revision")?;
            if let Some(want) = wanted.iter().find(|want| want.group == group) {
                rebound.insert(want.symbol.clone());
            }
            retired.insert(group, json!(members));
        }
        Ok(json!(retired))
    }
    async fn add(&mut self, wanted: &[Want], rebound: &mut BTreeSet<String>) -> Result<Value> {
        let netting = self.netting().await?;
        let steps = plan(wanted, &netting.portfolio, |want| self.has_token(want));
        if steps.is_empty() {
            return Ok(json!({}));
        }
        for step in &steps {
            ensure!(
                self.in_scope(step),
                "group {} is outside this instance's scope {}",
                step.group,
                self.instance
            );
        }
        let missing: BTreeSet<_> = steps.iter().flat_map(|step| step.missing.iter()).collect();
        if !missing.is_empty() {
            let catalog = self
                .call(Method::GET, "/catalog/position-strategies", None)
                .await?;
            let known: BTreeSet<_> = catalog
                .as_array()
                .context("decode Manager position strategies")?
                .iter()
                .filter_map(|row| row["strategy_name"].as_str())
                .map(str::to_owned)
                .collect();
            for name in missing.into_iter().filter(|name| !known.contains(*name)) {
                self.call(
                    Method::POST,
                    "/catalog/position-strategies",
                    Some(&json!({"strategy_name":name,"targets":{}})),
                )
                .await?;
            }
        }
        let mut revision = netting.portfolio.revision;
        let mut added = BTreeMap::new();
        for step in &steps {
            if !step.missing.is_empty() {
                let receipt = self
                    .call(
                        Method::POST,
                        &format!("/native/sources/{}/netting/extend-scope", self.source_id),
                        Some(&json!({
                            "event_id": format!("auto-bind-{}-r{revision}", step.group),
                            "expected_revision": revision,
                            "strategy_group": step.group,
                            "members": step.missing,
                            "contracts": {},
                            "note": format!("automatic binding by {}", self.instance),
                        })),
                    )
                    .await?;
                revision = receipt["revision"]
                    .as_i64()
                    .context("Manager scope receipt lacks its revision")?;
                rebound.insert(step.symbol.clone());
                added.insert(step.group.clone(), json!(step.missing));
            }
            if step.mint {
                let minted = self
                    .call(
                        Method::POST,
                        &format!("/native/sources/{}/netting/publish-token", self.source_id),
                        Some(&json!({"strategy_group":step.group})),
                    )
                    .await?;
                let token = minted["publish_token"]
                    .as_str()
                    .context("Manager returned no publish token")?;
                write_token(&self.tokens, &step.token_env, token)?;
                rebound.insert(step.symbol.clone());
            }
        }
        Ok(json!(added))
    }
}

fn write_token(directory: &Path, name: &str, token: &str) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(directory)?;
    let temporary = directory.join(format!(".{name}.tmp"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temporary, directory.join(name))?;
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}
