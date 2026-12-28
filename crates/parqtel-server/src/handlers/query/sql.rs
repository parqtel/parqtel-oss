//! `POST /api/v1/sql`: read-only SQL over the metrics, logs and traces views.
//! Compiled only with the `sql` feature.

use crate::state::AppState;
use axum::{
    extract::{rejection::JsonRejection, State},
    http::{header::RETRY_AFTER, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;

/// Largest accepted request body, in bytes. Enforced by the route's body limit layer.
pub const SQL_BODY_LIMIT: usize = 64 * 1024;
/// Largest accepted SQL text, in bytes.
const MAX_SQL_BYTES: usize = 32 * 1024;

#[derive(Debug, Deserialize)]
pub struct SqlRequest {
    pub query: String,
    pub start: i64,
    pub end: i64,
    /// Adds `data.explain`: the work the query did.
    #[serde(default)]
    pub explain: bool,
}

fn error_response(status: StatusCode, error_type: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"status": "error", "errorType": error_type, "error": message.into()})),
    )
        .into_response()
}

fn bad_data(message: impl Into<String>) -> Response {
    error_response(StatusCode::BAD_REQUEST, "bad_data", message)
}

/// Handler for POST /api/v1/sql. `start`/`end` are Unix seconds; the range is
/// `[start, end)`.
pub async fn run_sql(
    State(state): State<AppState>,
    body: Result<Json<SqlRequest>, JsonRejection>,
) -> Response {
    let Json(req) = match body {
        Ok(body) => body,
        Err(e) => {
            let status = if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return error_response(status, "bad_data", e.body_text());
        }
    };
    if req.query.trim().is_empty() {
        return bad_data("query must not be empty");
    }
    if req.query.len() > MAX_SQL_BYTES {
        return bad_data("query exceeds 32 KiB");
    }
    if req.start < 0 || req.start >= req.end {
        return bad_data("require 0 <= start < end (Unix seconds)");
    }
    let (Some(start_ns), Some(end_ns)) = (
        req.start.checked_mul(1_000_000_000),
        req.end.checked_mul(1_000_000_000),
    ) else {
        return bad_data("time range out of bounds");
    };
    match state
        .inner
        .query_executor
        .execute_sql(&req.query, start_ns, end_ns)
        .await
    {
        Ok(result) => {
            let mut data = json!(result);
            super::common::add_explain(&mut data, req.explain);
            (
                StatusCode::OK,
                Json(json!({"status": "success", "data": data})),
            )
                .into_response()
        }
        Err(e @ parqtel_core::Error::Overloaded(_)) => {
            let mut response =
                error_response(StatusCode::TOO_MANY_REQUESTS, "unavailable", e.to_string());
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
            response
        }
        Err(e) => crate::handlers::query::common::map_error(e),
    }
}
