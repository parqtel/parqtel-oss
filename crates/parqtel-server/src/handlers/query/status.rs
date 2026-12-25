//! Prometheus-compatible status endpoints: `status/buildinfo` and `features`.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

/// Handler for GET /api/v1/status/buildinfo (web/api/v1/api.go:2459). Reports Parqtel's own build
/// version; the Prometheus-specific fields (revision, branch, build user and date, Go version) are
/// empty because Parqtel does not record them at build time.
pub async fn status_buildinfo() -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "data": {
                "version": env!("CARGO_PKG_VERSION"),
                "revision": "",
                "branch": "",
                "buildUser": "",
                "buildDate": "",
                "goVersion": "",
                "tags": "",
            }
        })),
    )
        .into_response()
}

/// Handler for GET /api/v1/features (web/api/v1/api.go:2490). Parqtel has no feature registry, so the
/// reported feature set is empty rather than a copy of Prometheus's flags.
pub async fn features() -> Response {
    #[cfg(feature = "sql")]
    let data = json!({"parqtel_sql": true});
    #[cfg(not(feature = "sql"))]
    let data = json!({});
    (
        StatusCode::OK,
        Json(json!({"status": "success", "data": data})),
    )
        .into_response()
}
