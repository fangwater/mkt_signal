//! Factors another local process computes and this product votes on like its
//! own 1-minute rules: the two IM option factors of `cta-cn-index-option`.
//!
//! The votes arrive a few seconds after a minute closes. Until a newer view
//! arrives, and while that process is down or stale, the last votes stand:
//! missing input never moves the position.
use super::atomic;
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Duration,
};

/// A view not refreshed for this long comes from a stalled process.
const STALE_MS: i64 = 60_000;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// `/state` of the computing process, on this host.
    pub url: String,
    /// The factors voted on; the process must report every one of them.
    pub factors: Vec<String>,
}
impl Settings {
    pub fn validate(&self) -> Result<()> {
        let url = reqwest::Url::parse(&self.url).context("invalid option votes URL")?;
        ensure!(
            url.scheme() == "http" && url.host_str() == Some("127.0.0.1"),
            "option votes come from this host only"
        );
        ensure!(
            !self.factors.is_empty()
                && self.factors.iter().collect::<BTreeSet<_>>().len() == self.factors.len(),
            "option votes need distinct factors"
        );
        Ok(())
    }
}

/// The part of the process's `/state` that is read here.
#[derive(Clone, Debug, Deserialize)]
pub struct View {
    archive_day: u32,
    trading_day: Option<u32>,
    /// The last minute decided on `trading_day`, Unix seconds.
    minute: Option<i64>,
    error: Option<String>,
    checked_ms: i64,
    rules: Vec<Rule>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
struct Rule {
    factor: String,
    sign: i8,
    position: i8,
    raw: Option<f64>,
    z: Option<f64>,
    quantile: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
struct Held {
    day: u32,
    /// `i64::MAX` once the archive settled the day.
    minute: i64,
    /// In the order of the settings.
    rules: Vec<Rule>,
}
impl Held {
    fn of(view: &View, factors: &[String]) -> Result<Self> {
        // Before its first minute of a day the process shows the archive's
        // positions; after a restart within the day those are yesterday's.
        let (day, minute) = match (view.trading_day, view.minute) {
            (Some(day), Some(minute)) => (day, minute),
            _ => (view.archive_day, i64::MAX),
        };
        let rules = factors
            .iter()
            .map(|factor| {
                let rule = view
                    .rules
                    .iter()
                    .find(|rule| rule.factor == *factor)
                    .with_context(|| format!("option factor {factor} is not reported"))?;
                ensure!(
                    (-1..=1).contains(&rule.position),
                    "option factor {factor} holds {}",
                    rule.position
                );
                Ok(rule.clone())
            })
            .collect::<Result<_>>()?;
        Ok(Self { day, minute, rules })
    }
    fn positions(&self) -> impl Iterator<Item = i8> + '_ {
        self.rules.iter().map(|rule| rule.position)
    }
}

type Latest = std::result::Result<View, String>;

/// Reads the process in the background so the product never waits for it.
pub struct Feed(Arc<RwLock<Option<Latest>>>);
impl Feed {
    pub fn start(settings: &Settings) -> Result<Self> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let latest = Arc::new(RwLock::new(None));
        let (url, shared) = (settings.url.clone(), Arc::downgrade(&latest));
        tokio::spawn(async move {
            loop {
                let view = async {
                    let response = client.get(&url).send().await?.error_for_status()?;
                    response.json::<View>().await
                }
                .await
                .map_err(|error| format!("option factor process: {error:#}"));
                let Some(shared) = shared.upgrade() else {
                    return;
                };
                *shared.write().unwrap_or_else(|p| p.into_inner()) = Some(view);
                drop(shared);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
        Ok(Self(latest))
    }
    pub fn latest(&self) -> Option<Latest> {
        self.0.read().unwrap_or_else(|p| p.into_inner()).clone()
    }
}

#[derive(Default)]
pub struct Votes {
    settings: Option<Settings>,
    path: PathBuf,
    held: Option<Held>,
    error: Option<String>,
    /// The votes changed since the product position was last formed.
    pub pending: bool,
}
impl Votes {
    pub fn new(settings: Option<&Settings>, directory: &std::path::Path) -> Result<Self> {
        let path = directory.join("option_votes.json");
        let held = match settings {
            Some(settings) if path.exists() => {
                let held: Held = serde_json::from_slice(&std::fs::read(&path)?)
                    .with_context(|| format!("decode {}", path.display()))?;
                // Another factor list starts without votes.
                let same = held.rules.iter().map(|rule| &rule.factor);
                same.eq(settings.factors.iter()).then_some(held)
            }
            _ => None,
        };
        Ok(Self {
            settings: settings.cloned(),
            path,
            held,
            error: None,
            pending: false,
        })
    }
    /// Configured but never received: the product must not decide without them.
    pub fn missing(&self) -> bool {
        self.settings.is_some() && self.held.is_none()
    }
    pub fn positions(&self) -> Vec<i8> {
        self.held.iter().flat_map(|held| held.positions()).collect()
    }
    /// Takes the newest view; an older or unusable one leaves the votes.
    pub fn observe(&mut self, latest: Option<Latest>, now_ms: i64) -> Result<()> {
        let (Some(settings), Some(latest)) = (&self.settings, latest) else {
            return Ok(());
        };
        let next = latest.and_then(|view| {
            if now_ms - view.checked_ms > STALE_MS {
                return Err("option factor process has stalled".to_owned());
            }
            let held = Held::of(&view, &settings.factors).map_err(|e| format!("{e:#}"))?;
            Ok((held, view.error))
        });
        let error = match next {
            Ok((next, error)) => {
                self.adopt(next)?;
                error
            }
            Err(error) => Some(error),
        };
        if self.error != error {
            if let Some(error) = &error {
                eprintln!("{}", json!({"type":"option_votes_input","error":error}));
            }
            self.error = error;
        }
        Ok(())
    }
    fn adopt(&mut self, next: Held) -> Result<()> {
        let held = self.held.as_ref();
        if held
            .is_some_and(|held| *held == next || (next.day, next.minute) < (held.day, held.minute))
        {
            return Ok(());
        }
        let moved = held.is_none_or(|held| !held.positions().eq(next.positions()));
        if moved || held.is_none_or(|held| held.day != next.day) {
            atomic(&self.path, &next)?;
        }
        if moved {
            self.pending = true;
            println!("{}", json!({"type":"option_votes","votes":next}));
        }
        self.held = Some(next);
        Ok(())
    }
    /// The factors as rows of the 1-minute rule report.
    pub fn rules(&self) -> Vec<Value> {
        let Some(settings) = &self.settings else {
            return Vec::new();
        };
        let Some(held) = &self.held else {
            return settings
                .factors
                .iter()
                .map(|factor| json!({"factor":factor,"ready":false}))
                .collect();
        };
        held.rules
            .iter()
            .map(|rule| {
                json!({"factor":rule.factor,"raw":rule.raw,
                "value":rule.z.map(|z| z * f64::from(rule.sign)),
                "quantile":rule.quantile,"flag":rule.position,
                "target_lots":rule.position,"ready":true})
            })
            .collect()
    }
    pub fn view(&self) -> Value {
        json!({"error":self.error,"trading_day":self.held.as_ref().map(|held| held.day),
            "minute":self.held.as_ref().map(|held| held.minute).filter(|m| *m != i64::MAX),
            "factors":self.settings.as_ref().map(|settings| &settings.factors)})
    }
    pub fn configured(&self) -> bool {
        self.settings.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Settings {
        Settings {
            url: "http://127.0.0.1:19404/state".into(),
            factors: vec!["qlib158_STD60".into(), "oi_corr60".into()],
        }
    }
    fn view(archive: u32, live: Option<(u32, i64)>, positions: [i8; 2]) -> Option<Latest> {
        let rule = |factor: &str, position| {
            json!({"factor":factor,"sign":1,"smoothing":60,"raw":null,"z":0.5,
                "quantile":0.4,"position":position})
        };
        let view = json!({"archive_day":archive,"trading_day":live.map(|l| l.0),
            "minute":live.map(|l| l.1),"error":null,"checked_ms":1_000,
            // The order of the process does not matter.
            "rules":[rule("oi_corr60", positions[1]), rule("qlib158_STD60", positions[0])]});
        Some(Ok(serde_json::from_value(view).unwrap()))
    }

    #[test]
    fn votes_follow_newer_views_only_and_survive_restarts() {
        let directory = tempfile::tempdir().unwrap();
        let open = || Votes::new(Some(&settings()), directory.path()).unwrap();
        let mut votes = open();
        assert!(votes.missing() && votes.positions().is_empty());
        votes.observe(view(20261228, None, [1, 0]), 1_000).unwrap();
        assert!(!votes.missing() && std::mem::take(&mut votes.pending));
        votes
            .observe(view(20261228, Some((20261229, 60)), [-1, 0]), 1_000)
            .unwrap();
        assert_eq!(votes.positions(), [-1, 0]);
        // The computing process restarted: yesterday's positions are ignored.
        votes.pending = false;
        votes.observe(view(20261228, None, [1, 1]), 1_000).unwrap();
        votes
            .observe(view(20261228, Some((20261229, 0)), [1, 1]), 1_000)
            .unwrap();
        assert_eq!((votes.positions(), votes.pending), (vec![-1, 0], false));
        let mut votes = open();
        assert_eq!(votes.positions(), [-1, 0]);
        // Down, stalled, or without a factor: the votes stand.
        votes.observe(Some(Err("down".into())), 1_000).unwrap();
        assert_eq!(votes.view()["error"], "down");
        votes
            .observe(view(20261229, None, [1, 1]), 1_001 + STALE_MS)
            .unwrap();
        assert_eq!(votes.positions(), [-1, 0]);
        // The archive settles the day.
        votes.observe(view(20261229, None, [-1, 1]), 1_000).unwrap();
        assert_eq!(votes.positions(), [-1, 1]);
        assert!(votes.pending && votes.view()["error"].is_null());
        assert_eq!(votes.rules()[1]["flag"], 1);
    }
}
