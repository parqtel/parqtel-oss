//! Prometheus endpoints that depend on a scrape or alerting model Parqtel does not have. They answer
//! with the Prometheus error envelope (`{status, errorType: "unavailable", error}`) and HTTP 500, the
//! status Prometheus uses for `unavailable` (web/api/v1/api.go getDefaultErrorCode). Clients that
//! switch on the status see the same code Prometheus sends.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

fn unsupported(reason: &'static str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"status": "error", "errorType": "unavailable", "error": reason})),
    )
        .into_response()
}

/// GET /api/v1/targets: Parqtel does not scrape targets; it receives pushed OTLP and remote-write data.
pub async fn targets() -> Response {
    unsupported(
        "targets are not supported: Parqtel receives pushed data and does not scrape targets",
    )
}

/// GET /api/v1/targets/metadata: no scrape targets, so no target metadata.
pub async fn targets_metadata() -> Response {
    unsupported("target metadata is not supported: Parqtel does not scrape targets")
}

/// GET /api/v1/scrape_pools: Parqtel has no scrape pools.
pub async fn scrape_pools() -> Response {
    unsupported("scrape pools are not supported: Parqtel does not scrape targets")
}

/// GET /api/v1/alertmanagers: Parqtel routes alerts through its own alert engine, not Alertmanager.
pub async fn alertmanagers() -> Response {
    unsupported(
        "alertmanagers are not supported: Parqtel routes alerts through its own alert engine",
    )
}

/// GET /api/v1/status/walreplay: Parqtel's WAL is internal and does not report a Prometheus replay state.
pub async fn walreplay() -> Response {
    unsupported(
        "walreplay is not supported: Parqtel's WAL is internal and not reported in this form",
    )
}

/// GET /api/v1/status/tsdb: Parqtel's storage is Parquet blocks, not a Prometheus TSDB head.
pub async fn tsdb() -> Response {
    unsupported(
        "status/tsdb is not supported: Parqtel stores Parquet blocks, not a Prometheus TSDB",
    )
}
