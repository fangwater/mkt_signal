//! The configuration page and its access credential. Every read and write the
//! page performs goes through the instance API (`super::api`).
use anyhow::{ensure, Context, Result};
use axum::{
    http::{HeaderMap, StatusCode},
    response::Html,
    routing::get,
    Json, Router,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

type Failure = (StatusCode, Json<Value>);

/// Fixed factor and NQ windows of each frequency, shown on the page.
pub(super) fn window_parameters() -> Value {
    use crate::cta_factor_calc::config::Interval;
    let windows: BTreeMap<_, _> = [
        Interval::Minute,
        Interval::FiveMinutes,
        Interval::FifteenMinutes,
        Interval::Hour,
    ]
    .into_iter()
    .map(|interval| {
        (
            interval.name(),
            json!({
                "factor": super::engine::parameters(interval, false),
                "nq": super::engine::parameters(interval, true),
                "factor_rank_ties": if interval == Interval::Hour { "inclusive" } else { "midpoint" },
            }),
        )
    })
    .collect();
    json!(windows)
}
/// Bearer check against the instance's private panel credential.
pub(super) fn check_token(
    access_digest: &[u8; 32],
    headers: &HeaderMap,
) -> std::result::Result<(), Failure> {
    let token = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    if token
        .is_none_or(|token| <[u8; 32]>::from(Sha256::digest(token.as_bytes())) != *access_digest)
    {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"请使用配置面板的专用访问链接"})),
        ));
    }
    Ok(())
}
pub(super) fn same_origin(headers: &HeaderMap) -> Result<()> {
    ensure!(
        headers.get("sec-fetch-site").and_then(|h| h.to_str().ok()) != Some("cross-site"),
        "cross-origin writes are forbidden"
    );
    if let Some(origin) = headers.get("origin") {
        let origin = reqwest::Url::parse(origin.to_str()?)?;
        let host = headers.get("host").context("Host is required")?.to_str()?;
        let request = reqwest::Url::parse(&format!("{}://{host}", origin.scheme()))?;
        ensure!(
            matches!(origin.scheme(), "http" | "https")
                && origin.host_str() == request.host_str()
                && origin.port_or_known_default() == request.port_or_known_default(),
            "cross-origin writes are forbidden"
        );
    }
    Ok(())
}

/// Panel write credential shared by every product of one CTA instance; returns its digest.
pub(super) fn access_digest(root: &super::config::Config) -> Result<[u8; 32]> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let path = root.data_directory.join("config-access-token");
    if !path.exists() {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        write!(
            file,
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        )?;
        file.sync_all()?;
    }
    let metadata = std::fs::symlink_metadata(&path)?;
    ensure!(
        metadata.is_file()
            && !metadata.file_type().is_symlink()
            && metadata.permissions().mode() & 0o077 == 0,
        "panel access file must be private"
    );
    let token = std::fs::read_to_string(&path)?;
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid panel access file"
    );
    Ok(Sha256::digest(token.as_bytes()).into())
}
async fn page() -> Html<&'static str> {
    static PAGE: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        include_str!("../../web/cta_factor_config/index.html").replacen(
            "<body>",
            "<body data-native-futures=\"true\">",
            1,
        )
    });
    Html(PAGE.as_str())
}
/// The page at the instance root.
pub(super) fn router() -> Router {
    Router::new().route("/", get(page))
}
/// Mounts a product's page at `prefix` (with and without the trailing slash)
/// next to its read-only `product` routes.
pub(super) fn mount_product(app: Router, prefix: &str, product: Router) -> Router {
    app.route(prefix, get(page))
        .route(&format!("{prefix}/"), get(page))
        .nest(prefix, product)
}
