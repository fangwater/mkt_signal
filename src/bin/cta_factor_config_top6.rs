//! The Top6 worker reloads only its position settings. Do not expose its Kafka
//! configuration, raw Manager URLs or errors containing connection details.
use super::*;
use mkt_signal::cta_top6::live::{Config as Top6Config, PositionConfig};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io::Write};
use toml_edit::DocumentMut;

const STRATEGY: &str = "cta-top6-bn-pos";
const OBJECT: &str = "cta-top6/position";
pub(super) struct Panel {
    path: PathBuf,
    audit: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    expected_revision: String,
    position: PositionConfig,
}

fn revision(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

impl Panel {
    pub(super) fn open(path: PathBuf, audit: PathBuf) -> Result<Self> {
        let panel = Self {
            path: path.canonicalize()?,
            // The shared Delist reader accepts only its own registered workers.
            // Maintain the Top6 journal separately, as for other standalone CTAs.
            audit: audit.join("cta-top6"),
        };
        panel.read()?;
        Ok(panel)
    }

    fn read(&self) -> Result<(String, Top6Config)> {
        let text = fs::read_to_string(&self.path)?;
        let cfg = Top6Config::parse(&self.path, &text)?;
        ensure!(cfg.strategy_name == STRATEGY, "unexpected Top6 publisher");
        Ok((text, cfg))
    }

    fn view(&self) -> Result<Value> {
        let (text, cfg) = self.read()?;
        let state = fs::read(cfg.history_dir.join("state.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .map(|s| {
                let errors: Vec<_> = s["errors"]
                    .as_object()
                    .into_iter()
                    .flat_map(|m| m.keys())
                    .collect();
                let publisher = &s["manager"][0];
                json!({
                    "updated_ms":s["updated_ms"], "live":s["live"],
                    "position":s["position"], "symbols":s["symbols"], "holdings":s["holdings"],
                    "errors":errors, "last_success_ts_us":publisher["last_success_ts_us"],
                    "publishing_error":!publisher["error"].is_null(),
                    "pending":publisher["pending_strategies"].as_array().map(Vec::len)
                })
            });
        Ok(
            json!({"strategy":STRATEGY,"revision":revision(&text),"position":cfg.position,"state":state}),
        )
    }

    fn update(&self, headers: &HeaderMap, request: Edit) -> Result<()> {
        let (text, current) = self.read()?;
        if revision(&text) != request.expected_revision {
            return Err(CatalogConflict("配置已变更，请刷新后重试").into());
        }
        if request.position == current.position {
            return Ok(());
        }
        let mut doc = text.parse::<DocumentMut>()?;
        let p = &request.position;
        for (name, value) in [
            ("enabled", toml_edit::value(p.enabled)),
            ("max_pos_u", toml_edit::value(p.max_pos_u)),
            ("min_change_u", toml_edit::value(p.min_change_u)),
        ] {
            let item = &mut doc["position"][name];
            let decor = item
                .as_value()
                .context("invalid Top6 field")?
                .decor()
                .clone();
            *item = value;
            *item
                .as_value_mut()
                .context("invalid Top6 value")?
                .decor_mut() = decor;
        }
        let edited = doc.to_string();
        ensure!(
            Top6Config::parse(&self.path, &edited)?.position == *p,
            "Top6 参数无效"
        );
        // The audit lock serializes editors. Check the complete revision again
        // under that lock, including changes made outside the position table.
        parameter_audit::apply(
            &self.audit,
            request_metadata(headers, "cta_prep", "cta-top6", OBJECT),
            "cta",
            || {
                Ok(BTreeMap::from([(
                    OBJECT.into(),
                    json!(self.read()?.1.position),
                )]))
            },
            || {
                let dir = self.path.parent().context("missing config directory")?;
                let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
                tmp.write_all(edited.as_bytes())?;
                tmp.as_file()
                    .set_permissions(fs::metadata(&self.path)?.permissions())?;
                tmp.as_file().sync_all()?;
                if fs::read_to_string(&self.path)? != text {
                    return Err(CatalogConflict("配置已变更，请刷新后重试").into());
                }
                tmp.persist(&self.path)?;
                fs::File::open(dir)?.sync_all()?;
                Ok(())
            },
        )
    }

    pub(super) fn router(self) -> Router {
        Router::new()
            .route(
                "/",
                get(|| async { Html(include_str!("../../web/cta_factor_config/top6.html")) }),
            )
            .route("/api/config", get(view).put(save_position))
            .layer(DefaultBodyLimit::max(4096))
            .with_state(Arc::new(self))
    }
}

fn panel_error(e: anyhow::Error) -> (StatusCode, Json<Value>) {
    if e.is::<CatalogConflict>() || e.is::<parameter_audit::Busy>() {
        return error(e);
    }
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":"Top6 配置读写失败，请核对参数并刷新"})),
    )
}

async fn view(State(panel): State<Arc<Panel>>) -> ApiResult {
    Ok(Json(panel.view().map_err(panel_error)?))
}

async fn save_position(
    State(panel): State<Arc<Panel>>,
    headers: HeaderMap,
    Json(request): Json<Edit>,
) -> ApiResult {
    if !headers.contains_key("origin") || same_origin(&headers).is_err() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error":"仅允许同源保存"})),
        ));
    }
    panel.update(&headers, request).map_err(panel_error)?;
    view(State(panel)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEMPLATE: &str = include_str!("../../config/cta_top6/cta_top6.toml");
    fn fixture() -> (tempfile::TempDir, Panel) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("config/cta_top6.toml");
        fs::create_dir(cfg.parent().unwrap()).unwrap();
        fs::write(&cfg, TEMPLATE).unwrap();
        let panel = Panel::open(cfg, dir.path().join("audit")).unwrap();
        (dir, panel)
    }

    #[test]
    fn changes_only_hot_fields_and_rejects_stale_or_invalid_edits() {
        let (_dir, panel) = fixture();
        let before = panel.view().unwrap();
        assert_eq!(before["state"], Value::Null);
        let make_edit = |rev: &Value, max_pos_u| Edit {
            expected_revision: rev["revision"].as_str().unwrap().into(),
            position: PositionConfig {
                enabled: true,
                max_pos_u,
                min_change_u: 0.5,
            },
        };
        let headers = HeaderMap::new();
        panel.update(&headers, make_edit(&before, 543.25)).unwrap();
        let (text, cfg) = panel.read().unwrap();
        assert_eq!(cfg.position.max_pos_u, 543.25);
        assert_eq!(cfg.position.min_change_u, 0.5);
        assert_eq!(
            text.split("[kafka]").last(),
            TEMPLATE.split("[kafka]").last()
        );
        assert!(text.contains("# A symbol is resized"));
        let now = panel.view().unwrap();
        assert_ne!(now["revision"], before["revision"]);
        assert!(panel
            .update(&headers, make_edit(&before, 900.))
            .unwrap_err()
            .is::<CatalogConflict>());
        assert!(panel.update(&headers, make_edit(&now, 0.)).is_err());
        assert_eq!(panel.read().unwrap().0, text);
        let shared = parameter_audit::read_batch(panel.audit.parent().unwrap(), 0).unwrap();
        assert!(shared.records.is_empty());
        let batch = parameter_audit::read_batch(&panel.audit, 0).unwrap();
        assert_eq!(batch.records.len(), 1);
        assert_eq!(
            batch.records[0].event.objects[OBJECT].after["max_pos_u"],
            543.25
        );
    }

    #[tokio::test]
    async fn config_api_restricts_writes_and_omits_private_state() {
        let (_dir, panel) = fixture();
        let (_, cfg) = panel.read().unwrap();
        fs::create_dir_all(&cfg.history_dir).unwrap();
        fs::write(cfg.history_dir.join("state.json"), json!({
            "live":true,"errors":{"thresholds":"private detail"},
            "manager":[{"manager_url":"private address","error":"private reason","pending_strategies":[]}],
            "holdings":{"BTCUSDT":1.5},"symbols":{"BTCUSDT":{"price":100.}}
        }).to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, panel.router()).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("{base}/api/config");
        let view: Value = client.get(&url).send().await.unwrap().json().await.unwrap();
        assert!(!view.to_string().contains("private"));
        assert!(view.get("kafka").is_none());
        assert_eq!(view["state"]["errors"], json!(["thresholds"]));
        assert_eq!(view["state"]["holdings"]["BTCUSDT"], 1.5);
        let mut body = json!({"expected_revision":view["revision"],"position":view["position"]});
        body["position"]["enabled"] = json!(!view["position"]["enabled"].as_bool().unwrap());
        for origin in [None, Some("https://other.invalid")] {
            let mut req = client.put(&url).json(&body);
            if let Some(origin) = origin {
                req = req.header("origin", origin);
            }
            assert_eq!(req.send().await.unwrap().status(), StatusCode::FORBIDDEN);
        }
        let put = |body: &Value| client.put(&url).header("origin", &base).json(body);
        let mut extra = body.clone();
        extra["position"]["strategy_name"] = json!("other");
        assert!(!put(&extra).send().await.unwrap().status().is_success());
        let saved: Value = put(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(saved["position"], body["position"]);
        assert_eq!(
            put(&body).send().await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            client
                .get(format!("{base}/api/combinations"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
}
