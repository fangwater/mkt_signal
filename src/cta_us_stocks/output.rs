use super::{
    analytics::{History, MINUTE_US},
    engine::PositionSnapshot,
    storage::PgStatus,
    Latest, SharedReport,
};
use axum::{
    extract::{Query, State},
    http::{header, StatusCode},
    response::{Html, IntoResponse},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::watch;
use us_stocks_position::{
    position_snapshots_server::{PositionSnapshots, PositionSnapshotsServer},
    GetLatestRequest,
};

#[derive(Clone)]
struct Web {
    latest: Latest,
    storage: watch::Receiver<PgStatus>,
    report: SharedReport,
    history: Arc<History>,
}

#[derive(Serialize)]
struct PositionView {
    strategy_name: String,
    snapshot: Option<PositionSnapshot>,
    storage: PgStatus,
    source_error: Option<String>,
}

async fn page() -> Html<&'static str> {
    Html(include_str!("../../web/us_stocks/index.html"))
}

#[derive(Deserialize)]
struct ChartQuery {
    instrument: Option<String>,
    #[serde(default = "one_day")]
    days: u8,
}

fn one_day() -> u8 {
    1
}

fn bounds(days: u8) -> Option<(i64, i64)> {
    if !(1..=30).contains(&days) {
        return None;
    }
    let end = runtime_common::time_util::get_timestamp_us().div_euclid(MINUTE_US) * MINUTE_US;
    Some((end - i64::from(days) * 1_440 * MINUTE_US, end))
}

fn history_error(error: anyhow::Error) -> (StatusCode, Json<serde_json::Value>) {
    log::warn!("US stock chart history unavailable: {error:#}");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({"error": "历史数据暂不可用"})),
    )
}

async fn instruments(State(web): State<Web>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "strategy_name": web.history.strategy,
        "instruments": web.history.instruments,
    }))
}

async fn kline(State(web): State<Web>, Query(query): Query<ChartQuery>) -> impl IntoResponse {
    let Some((from, to)) = bounds(query.days) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(instrument) = query.instrument else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !web.history.instruments.contains(&instrument) {
        return StatusCode::NOT_FOUND.into_response();
    }
    match web.history.kline(&instrument, from, to).await {
        Ok(view) => Json(view).into_response(),
        Err(error) => history_error(error).into_response(),
    }
}

async fn nav(State(web): State<Web>, Query(query): Query<ChartQuery>) -> impl IntoResponse {
    let Some((from, to)) = bounds(query.days) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match web.history.nav(from, to).await {
        Ok(view) => Json(view).into_response(),
        Err(error) => history_error(error).into_response(),
    }
}

async fn positions(State(web): State<Web>) -> Json<PositionView> {
    let report = super::report_lock(&web.report);
    Json(PositionView {
        strategy_name: report.targets.strategy_name.clone(),
        source_error: report.source_error.clone(),
        snapshot: web.latest.borrow().as_deref().cloned(),
        storage: web.storage.borrow().clone(),
    })
}

struct ReadPositions(Latest);

#[tonic::async_trait]
impl PositionSnapshots for ReadPositions {
    async fn get_latest(
        &self,
        _: tonic::Request<GetLatestRequest>,
    ) -> Result<tonic::Response<us_stocks_position::PositionSnapshot>, tonic::Status> {
        let latest = self.0.borrow();
        let snapshot = latest
            .as_ref()
            .ok_or_else(|| tonic::Status::unavailable("first minute snapshot is pending"))?;
        Ok(tonic::Response::new(us_stocks_position::PositionSnapshot {
            strategy_name: snapshot.strategy_name.clone(),
            bar_end_us: snapshot.bar_end_us,
            published_us: snapshot.published_us,
            ready: snapshot.ready,
            rows: snapshot
                .rows
                .iter()
                .map(|row| us_stocks_position::PositionRow {
                    instrument: row.instrument.clone(),
                    target_shares: row.target_shares,
                    decision_us: row.decision_us,
                    ready: row.ready,
                })
                .collect(),
        }))
    }
}

pub(super) fn routes(
    latest: Latest,
    storage: watch::Receiver<PgStatus>,
    report: SharedReport,
    history: Arc<History>,
) -> Router {
    Router::new()
        .route("/", get(page))
        .route_service(
            "/us_stocks_position.PositionSnapshots/GetLatest",
            PositionSnapshotsServer::new(ReadPositions(latest.clone())),
        )
        .route(
            "/kline",
            get(|| async { Html(include_str!("../../web/us_stocks/kline.html")) }),
        )
        .route(
            "/nav",
            get(|| async { Html(include_str!("../../web/us_stocks/nav.html")) }),
        )
        .route(
            "/pb",
            get(|| async { Html(include_str!("../../web/us_stocks/pb.html")) }),
        )
        .route(
            "/position_snapshot.proto",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                    include_str!("../../crates/us_stocks_position/proto/position_snapshot.proto"),
                )
            }),
        )
        .route(
            "/assets/us-stocks.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../../web/us_stocks/style.css"),
                )
            }),
        )
        .route(
            "/assets/us-stocks-charts.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../../web/us_stocks/charts.js"),
                )
            }),
        )
        .route(
            "/assets/echarts.min.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../../web/vendor/echarts.min.js"),
                )
            }),
        )
        .route("/api/positions", get(positions))
        .route("/api/instruments", get(instruments))
        .route("/api/kline", get(kline))
        .route("/api/nav", get(nav))
        .with_state(Web {
            latest,
            storage,
            report,
            history,
        })
}
