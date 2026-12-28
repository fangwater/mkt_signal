//! Perp adapter for the existing CTA configuration editor. Each listener owns
//! one strategy, one warmed book and a separate parameter audit directory.
use super::*;
use mkt_signal::cta_perp::symbol::{
    config::{Config as SignalConfig, Profile},
    FactorBook,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io::Write};
use toml_edit::DocumentMut;

pub(super) struct Panel {
    path: PathBuf,
    audit: PathBuf,
    pub(super) profile: Profile,
    book: FactorBook,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    expected_revision: String,
    worker: String,
    combination: Combination,
}

fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Panel {
    pub(super) fn open(path: PathBuf, audit: PathBuf) -> Result<Self> {
        let path = path.canonicalize()?;
        let cfg = SignalConfig::parse(&path, &fs::read_to_string(&path)?)?;
        let profile = cfg.profile()?;
        let filename = format!("{}.toml", profile.environment.replace('-', "_"));
        ensure!(
            path.file_name().and_then(|s| s.to_str()) == Some(&filename),
            "Perp configuration path does not match its publisher"
        );
        let book = cfg.base_book()?;
        cfg.combinations(&book)?;
        Ok(Self {
            path,
            profile,
            audit: audit.join(profile.environment),
            book,
        })
    }

    fn read(&self) -> Result<(String, SignalConfig)> {
        let text = fs::read_to_string(&self.path)?;
        let cfg = SignalConfig::parse(&self.path, &text)?;
        ensure!(
            cfg.strategy_name == self.profile.strategy,
            "Perp publisher changed"
        );
        ensure!(cfg.base_book()? == self.book, "Perp baseline changed");
        Ok((text, cfg))
    }

    fn view(&self, text: &str, cfg: &SignalConfig) -> Result<Value> {
        let combinations = cfg.combinations(&self.book)?;
        Ok(json!({
            "worker":self.profile.environment,"label":self.profile.label,"strategy":cfg.strategy_name,"revision":hash(text.as_bytes()),
            "symbols":self.book.symbols.keys().collect::<Vec<_>>(),
            "plan":{"combinations":combinations,"symbol_groups":{}}
        }))
    }

    fn edit(&self, headers: &HeaderMap, req: Edit, save: bool) -> Result<Value> {
        let (text, mut cfg) = self.read()?;
        if hash(text.as_bytes()) != req.expected_revision {
            return Err(CatalogConflict("配置已变更，请重新读取后保存").into());
        }
        ensure!(
            req.worker == self.profile.environment,
            InputError("策略不匹配".into())
        );
        let interval = req.combination.interval;
        let original = cfg.clone();
        cfg.replace(&self.book, req.combination)
            .map_err(|e| InputError(e.to_string()))?;
        if original.signals == cfg.signals && original.factor_rules == cfg.factor_rules {
            return self.view(&text, &cfg);
        }
        // Keep the host's market feed, history paths and other frequencies intact.
        let mut doc = text.parse::<DocumentMut>()?;
        let key = interval.name();
        let signal = toml::to_string(&cfg.signals[&interval])?.parse::<DocumentMut>()?;
        doc["signals"][key] = toml_edit::Item::Table(signal.into_table());
        if cfg.factor_rules != original.factor_rules {
            doc.remove("factor_rules");
            if !cfg.factor_rules.is_empty() {
                let rules = cfg
                    .factor_rules
                    .iter()
                    .map(|(i, rows)| (i.name(), rows))
                    .collect::<BTreeMap<_, _>>();
                let rules = toml::to_string(&rules)?.parse::<DocumentMut>()?;
                doc["factor_rules"] = toml_edit::Item::Table(rules.into_table());
            }
        }
        let updated = doc.to_string();
        let next = SignalConfig::parse(&self.path, &updated)?;
        ensure!(
            next.signals == cfg.signals && next.factor_rules == cfg.factor_rules,
            "配置校验失败"
        );
        let result = self.view(&updated, &next)?;
        if !save {
            return Ok(result);
        }
        let object = format!("{}/{}", self.profile.environment, key);
        parameter_audit::apply(
            &self.audit,
            request_metadata(headers, "cta_prep", self.profile.environment, &object),
            "cta",
            || {
                let (_, current) = self.read()?;
                Ok(BTreeMap::from([(
                    object.clone(),
                    json!({"signal":current.signals[&interval],"factor_rules":current.factor_rules.get(&interval)}),
                )]))
            },
            || {
                let dir = self.path.parent().context("config directory")?;
                let mut file = tempfile::NamedTempFile::new_in(dir)?;
                file.write_all(updated.as_bytes())?;
                file.as_file()
                    .set_permissions(fs::metadata(&self.path)?.permissions())?;
                file.as_file().sync_all()?;
                if self.read()?.0 != text {
                    return Err(CatalogConflict("配置已变更，请重新读取后保存").into());
                }
                file.persist(&self.path)?;
                fs::File::open(dir)?.sync_all()?;
                Ok(())
            },
        )?;
        Ok(result)
    }

    pub(super) fn router(self) -> Router {
        Router::new()
            .route(
                "/",
                get(|| async {
                    Html(
                        include_str!("../../web/cta_factor_config/index.html").replacen(
                            "<body>",
                            r#"<body data-perp="true">"#,
                            1,
                        ),
                    )
                }),
            )
            .route("/api/config", get(config))
            .route("/api/preview", post(preview))
            .route("/api/combinations", post(save))
            .route("/api/status", get(status))
            .layer(DefaultBodyLimit::max(256 * 1024))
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
    // Never return TOML fragments, file names, internal endpoints or raw I/O errors.
    let public = err
        .downcast_ref::<InputError>()
        .map(|msg| msg.0.as_str())
        .unwrap_or("配置读取或校验失败，请重新读取并检查参数");
    (StatusCode::BAD_REQUEST, Json(json!({"error":public})))
}
async fn config(State(p): State<Arc<Panel>>) -> ApiResult {
    let (text, cfg) = p.read().map_err(failure)?;
    Ok(Json(p.view(&text, &cfg).map_err(failure)?))
}

async fn status(State(p): State<Arc<Panel>>) -> ApiResult {
    let (_, cfg) = p.read().map_err(failure)?;
    let Some(state) = fs::read(cfg.history_dir.join("state.json"))
        .ok()
        .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
        .filter(|v| v["strategy"] == cfg.strategy_name)
    else {
        return Ok(Json(json!({"live":false})));
    };
    // Private Manager addresses and error details never enter the response.
    let keys: Vec<_> = state["errors"]
        .as_object()
        .into_iter()
        .flat_map(|m| m.keys())
        .collect();
    Ok(Json(
        json!({"strategy":cfg.strategy_name,"updated_ms":state["updated_ms"],
        "live":state["live"],"ready":state["ready"],"publication":state["publication"],
        "symbols":state["symbols"],"observations":state["observations"],"errors":keys}),
    ))
}

fn update(p: &Panel, headers: &HeaderMap, req: Edit, save: bool) -> ApiResult {
    if !headers.contains_key("origin") || same_origin(headers).is_err() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error":"仅允许同源保存"})),
        ));
    }
    p.edit(headers, req, save).map(Json).map_err(failure)
}
async fn preview(
    State(p): State<Arc<Panel>>,
    headers: HeaderMap,
    Json(req): Json<Edit>,
) -> ApiResult {
    update(&p, &headers, req, false)
}
async fn save(State(p): State<Arc<Panel>>, headers: HeaderMap, Json(req): Json<Edit>) -> ApiResult {
    update(&p, &headers, req, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mkt_signal::cta_perp::symbol::config::PROFILES;

    fn fixture(profile: Profile) -> (tempfile::TempDir, Panel) {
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
        let cfg = SignalConfig::parse(&path, &fs::read_to_string(&path).unwrap()).unwrap();
        fs::write(cfg.book, profile.book).unwrap();
        let panel = Panel::open(path, dir.path().join("audit")).unwrap();
        (dir, panel)
    }

    fn body(view: &Value, name: &str) -> Value {
        let doc = &view["plan"]["combinations"][name];
        json!({"worker":view["worker"],"expected_revision":view["revision"],"combination":doc})
    }
    fn name(view: &Value, interval: &str) -> String {
        view["plan"]["combinations"]
            .as_object()
            .unwrap()
            .iter()
            .find(|(_, c)| c["interval"] == interval)
            .unwrap()
            .0
            .clone()
    }

    #[test]
    fn edits_are_scoped_revision_checked_and_audited() {
        for profile in PROFILES {
            let (_dir, p) = fixture(profile);
            let (text, cfg) = p.read().unwrap();
            let before = p.view(&text, &cfg).unwrap();
            let other = name(&before, "5min");
            let name = name(&before, "1h");
            let mut request = body(&before, &name);
            let send = |v: &Value, save| {
                p.edit(
                    &HeaderMap::new(),
                    serde_json::from_value(v.clone()).unwrap(),
                    save,
                )
            };
            assert_eq!(send(&request, true).unwrap(), before);
            assert_eq!(p.read().unwrap().0, text);
            let mut invalid = request.clone();
            invalid["combination"]["signal"]["max_pos_u"] = json!(0);
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["worker"] = json!("wrong");
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["combination"]["factor_rules"][0]["标的"] = json!("UNKNOWN");
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["combination"]["factor_rules"] = request["combination"]["factor_rules"].clone();
            let rows = invalid["combination"]["factor_rules"]
                .as_array_mut()
                .unwrap();
            rows.push(rows[0].clone());
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["combination"]["signal"]["execution"]["factor_exit_quantile_long"] =
                json!(0.95);
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["combination"]["factor_rules"][0]["nq"] = json!("invalid");
            assert!(send(&invalid, true).is_err());
            invalid = request.clone();
            invalid["combination"]["interval"] = json!("5min");
            assert!(send(&invalid, true).is_err());
            let row = &mut request["combination"]["factor_rules"][0];
            row["nq"] = json!("0.2/0.8");
            row["符号"] = json!(-row["符号"].as_f64().unwrap());
            request["combination"]["signal"]["max_pos_u"] = json!(555.);
            request["combination"]["signal"]["entry"]["factor_long_quantile"] = json!(0.85);
            request["combination"]["signal"]["execution"]["factor_exit_quantile_long"] =
                json!(0.25);
            let preview = send(&request, false).unwrap();
            assert_eq!(p.read().unwrap().0, text);
            let after = send(&request, true).unwrap();
            assert_eq!(preview, after);
            assert_eq!(
                after["plan"]["combinations"][&other],
                before["plan"]["combinations"][&other]
            );
            assert_eq!(after["plan"]["combinations"][&name], request["combination"]);
            let (written, loaded) = p.read().unwrap();
            assert_eq!(after, p.view(&written, &loaded).unwrap());
            assert_eq!(loaded.factor_rules.len(), 1);
            assert!(send(&request, true).unwrap_err().is::<CatalogConflict>());
            assert_eq!(
                parameter_audit::read_batch(&p.audit, 0)
                    .unwrap()
                    .records
                    .len(),
                1
            );
            let mut restore = body(&before, &name);
            restore["expected_revision"] = after["revision"].clone();
            send(&restore, true).unwrap();
            assert!(p.read().unwrap().1.factor_rules.is_empty());
        }
    }

    #[tokio::test]
    async fn shared_editor_forbids_cross_origin_and_omits_private_worker_data() {
        let (_dir, p) = fixture(PROFILES[2]);
        let (_, cfg) = p.read().unwrap();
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
        let name = name(&p.view(&p.read().unwrap().0, &cfg).unwrap(), "5min");
        tokio::spawn(async move { axum::serve(listener, p.router()).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let page = client
            .get(&base)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(page.contains("CTA 配置中心") && page.contains("保存当前频段"));
        for id in [
            "entry-long",
            "entry-short",
            "exit-long",
            "exit-short",
            "max-pos",
        ] {
            assert!(page.contains(&format!(r#"id="{id}""#)));
        }
        assert!(!page.contains("min-change") && !page.contains("最小调仓金额"));
        let read = |path| client.get(format!("{base}/api/{path}")).send();
        let state: Value = read("status").await.unwrap().json().await.unwrap();
        assert!(!state.to_string().contains("private"));
        assert_eq!(state["errors"], json!(["feed"]));
        let config: Value = read("config").await.unwrap().json().await.unwrap();
        assert_eq!(config["symbols"].as_array().unwrap().len(), 4);
        assert!(!config.to_string().contains("kafka"));
        let url = format!("{base}/api/combinations");
        let request = body(&config, &name);
        for origin in [None, Some("https://other.invalid")] {
            let mut r = client.post(&url).json(&request);
            if let Some(origin) = origin {
                r = r.header("origin", origin);
            }
            assert_eq!(r.send().await.unwrap().status(), StatusCode::FORBIDDEN);
        }
        assert!(client
            .post(&url)
            .header("origin", &base)
            .json(&request)
            .send()
            .await
            .unwrap()
            .status()
            .is_success());
    }
}
