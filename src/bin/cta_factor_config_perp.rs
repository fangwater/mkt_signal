//! Perp S41 and Top6 page. The combination method and the factor list are
//! fixed; only `symbol_max_pos_u` and the rank thresholds in Redis can be edited.
use super::*;
use mkt_signal::cta_perp::symbol::{
    config::{Config as SignalConfig, Profile},
    params::{self, Params, Stored, Thresholds},
    FactorBook,
};
use runtime_common::redis_client::RedisSettings;
use std::{collections::BTreeMap, fs};

pub(super) struct Panel {
    path: PathBuf,
    audit: PathBuf,
    pub(super) profile: Profile,
    book: FactorBook,
    redis: RedisSettings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    expected_revision: String,
    params: Params,
}

impl Panel {
    pub(super) fn open(path: PathBuf, audit: PathBuf, redis: RedisSettings) -> Result<Self> {
        let path = path.canonicalize()?;
        let cfg = SignalConfig::load(&path)?;
        let profile = cfg.profile()?;
        let filename = format!("{}.toml", profile.environment.replace('-', "_"));
        ensure!(
            path.file_name().and_then(|s| s.to_str()) == Some(&filename),
            "Perp configuration path does not match its publisher"
        );
        Ok(Self {
            book: cfg.load_book()?,
            path,
            profile,
            audit: audit.join(profile.environment),
            redis,
        })
    }

    fn stored(&self) -> Result<Stored> {
        params::read(&mut params::connect(&self.redis)?, self.profile.environment)
    }

    fn view(&self, stored: &Stored) -> Value {
        let parsed = stored.parse(self.book.symbols.keys());
        json!({
            "label": self.profile.label,
            "strategy": self.profile.strategy,
            "revision": stored.revision(),
            "symbols": self.book.symbols.iter()
                .map(|(symbol, rules)| json!({"symbol": symbol, "factors": rules.count}))
                .collect::<Vec<_>>(),
            "params": parsed.as_ref().ok(),
            "error": parsed.as_ref().err().map(|e| e.to_string()),
            "default_thresholds": Thresholds::default(),
        })
    }

    fn save(&self, headers: &HeaderMap, edit: Edit) -> Result<Value> {
        edit.params
            .validate(self.book.symbols.keys())
            .map_err(|e| InputError(e.to_string()))?;
        let environment = self.profile.environment;
        let conflict = || CatalogConflict("参数已变更，请重新读取后保存");
        let stored = self.stored()?;
        if stored.revision() != edit.expected_revision {
            return Err(conflict().into());
        }
        parameter_audit::apply(
            &self.audit,
            request_metadata(headers, "cta_prep", environment, "/api/params"),
            "redis",
            || {
                let stored = self.stored()?;
                Ok(params::keys(environment)
                    .into_iter()
                    .zip([stored.symbol_max_pos_u, stored.thresholds])
                    .map(|(key, value)| (key, json!(value)))
                    .collect::<BTreeMap<_, _>>())
            },
            || {
                let mut connection = params::connect(&self.redis)?;
                if !params::replace(&mut connection, environment, &stored, &edit.params)? {
                    return Err(conflict().into());
                }
                Ok(())
            },
        )?;
        Ok(self.view(&self.stored()?))
    }

    fn status(&self) -> Result<Value> {
        let cfg = SignalConfig::load(&self.path)?;
        let Some(state) = fs::read(cfg.history_dir.join("state.json"))
            .ok()
            .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
            .filter(|v| v["strategy"] == cfg.strategy_name)
        else {
            return Ok(json!({"live": false}));
        };
        // Private Manager addresses and error details never enter the response.
        let errors: Vec<_> = state["errors"]
            .as_object()
            .into_iter()
            .flat_map(|m| m.keys())
            .collect();
        Ok(json!({
            "updated_ms": state["updated_ms"], "live": state["live"], "ready": state["ready"],
            "publication": state["publication"], "params": state["params"],
            "holdings": state["holdings"], "symbols": state["symbols"], "errors": errors,
        }))
    }

    pub(super) fn router(self) -> Router {
        Router::new()
            .route(
                "/",
                get(|| async { Html(include_str!("../../web/cta_factor_config/perp.html")) }),
            )
            .route("/api/config", get(config))
            .route("/api/params", post(save))
            .route("/api/status", get(status))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .with_state(Arc::new(self))
    }
}

#[derive(Debug)]
struct InputError(String);
impl std::fmt::Display for InputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InputError {}

fn failure(err: anyhow::Error) -> (StatusCode, Json<Value>) {
    if err.is::<CatalogConflict>() || err.is::<parameter_audit::Busy>() {
        return error(err);
    }
    // Never return file names, internal endpoints or raw I/O errors.
    let public = err
        .downcast_ref::<InputError>()
        .map(|msg| msg.0.as_str())
        .unwrap_or("参数读取或保存失败，请重新读取");
    (StatusCode::BAD_REQUEST, Json(json!({"error": public})))
}

/// Redis and file access stay off the async workers.
async fn blocking(work: impl FnOnce() -> Result<Value> + Send + 'static) -> ApiResult {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| failure(e.into()))?
        .map(Json)
        .map_err(failure)
}

async fn config(State(p): State<Arc<Panel>>) -> ApiResult {
    blocking(move || Ok(p.view(&p.stored()?))).await
}

async fn status(State(p): State<Arc<Panel>>) -> ApiResult {
    blocking(move || p.status()).await
}

async fn save(
    State(p): State<Arc<Panel>>,
    headers: HeaderMap,
    Json(edit): Json<Edit>,
) -> ApiResult {
    if !headers.contains_key("origin") || same_origin(&headers).is_err() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error": "仅允许同源保存"})),
        ));
    }
    blocking(move || p.save(&headers, edit)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_signal::cta_perp::symbol::config::PROFILES;

    fn fixture(profile: Profile, redis: RedisSettings) -> (tempfile::TempDir, Panel) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join("config")
            .join(format!("{}.toml", profile.environment.replace('-', "_")));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::copy(
            PathBuf::from("config/cta_perp").join(path.file_name().unwrap()),
            &path,
        )
        .unwrap();
        fs::write(SignalConfig::load(&path).unwrap().book, profile.book).unwrap();
        let panel = Panel::open(path, dir.path().join("audit"), redis).unwrap();
        (dir, panel)
    }

    #[test]
    fn edits_are_revision_checked_scoped_and_audited() {
        let redis = account_risk::test_redis();
        for profile in PROFILES {
            let (_dir, p) = fixture(profile, redis.settings());
            let before = p.view(&p.stored().unwrap());
            assert!(before["params"].is_null() && before["error"].is_string());
            let amounts = |u: f64| {
                p.book
                    .symbols
                    .keys()
                    .map(|s| (s.clone(), u))
                    .collect::<BTreeMap<_, _>>()
            };
            let send = |revision: &Value, params: Value| {
                p.save(
                    &HeaderMap::new(),
                    serde_json::from_value(json!({"expected_revision":revision,"params":params}))
                        .unwrap(),
                )
            };
            let thresholds =
                json!({"open_long":0.85,"open_short":0.1,"close_long":0.3,"close_short":0.7});
            let good = json!({"symbol_max_pos_u":amounts(1000.0),"thresholds":thresholds});
            let mut bad = good.clone();
            bad["symbol_max_pos_u"]["UNKNOWN"] = json!(1);
            assert!(send(&before["revision"], bad)
                .unwrap_err()
                .is::<InputError>());
            assert_eq!(p.stored().unwrap(), Stored::default());
            let after = send(&before["revision"], good.clone()).unwrap();
            assert_eq!(after["params"], good);
            assert!(send(&before["revision"], good)
                .unwrap_err()
                .is::<CatalogConflict>());
            let mut connection = params::connect(&redis.settings()).unwrap();
            let edited: Params = serde_json::from_value(after["params"].clone()).unwrap();
            assert!(!params::replace(
                &mut connection,
                profile.environment,
                &Stored::default(),
                &edited
            )
            .unwrap());
            assert_eq!(
                parameter_audit::read_batch(&p.audit, 0)
                    .unwrap()
                    .records
                    .len(),
                1
            );
        }
    }

    #[tokio::test]
    async fn page_offers_only_amounts_and_thresholds_and_hides_private_data() {
        let (_dir, p) = fixture(PROFILES[2], RedisSettings::default());
        let cfg = SignalConfig::load(&p.path).unwrap();
        fs::create_dir_all(&cfg.history_dir).unwrap();
        fs::write(
            cfg.history_dir.join("state.json"),
            json!({
                "strategy":cfg.strategy_name,"live":true,"errors":{"feed":"private error"},
                "manager":[{"manager_url":"private address"}],"symbols":{}
            })
            .to_string(),
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, p.router()).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let read = |path: &str| client.get(format!("{base}/{path}")).send();
        let page = read("").await.unwrap().text().await.unwrap();
        for name in ["open_long", "open_short", "close_long", "close_short"] {
            assert!(page.contains(&format!(r#"id="{name}""#)));
        }
        for removed in ["position_algorithm", "factor-json", "min_change"] {
            assert!(!page.contains(removed), "{removed}");
        }
        let state: Value = read("api/status").await.unwrap().json().await.unwrap();
        assert!(!state.to_string().contains("private"));
        assert_eq!(state["errors"], json!(["feed"]));
        let body = json!({"expected_revision":"","params":{"symbol_max_pos_u":{},
            "thresholds":Thresholds::default()}});
        for (origin, status) in [
            (None, StatusCode::FORBIDDEN),
            (Some("https://other.invalid"), StatusCode::FORBIDDEN),
            // Same origin reaches validation, which rejects the missing symbols.
            (Some(base.as_str()), StatusCode::BAD_REQUEST),
        ] {
            let mut request = client.post(format!("{base}/api/params")).json(&body);
            if let Some(origin) = origin {
                request = request.header("origin", origin);
            }
            assert_eq!(request.send().await.unwrap().status(), status);
        }
    }
}
