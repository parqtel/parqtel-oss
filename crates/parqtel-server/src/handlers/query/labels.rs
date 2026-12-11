//! Metric name, label name and label value listing endpoints.

use super::common::PrometheusResponse;
use crate::state::AppState;
use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;

/// Handler for GET /api/v1/label/__name__/values.
pub async fn list_metric_names(State(state): State<AppState>) -> Response {
    let names = state.inner.query_executor.list_metrics().await;
    (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: names.into_iter().collect::<Vec<_>>(),
            warnings: Vec::new(),
        }),
    )
        .into_response()
}

/// Handler for GET /api/v1/labels.
pub async fn list_label_names(State(state): State<AppState>) -> Response {
    let names = state.inner.query_executor.list_labels(None).await;
    (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: names.into_iter().collect::<Vec<_>>(),
            warnings: Vec::new(),
        }),
    )
        .into_response()
}

/// Handler for GET /api/v1/label/{name}/values.
///
/// Query params (builder autocomplete):
/// - `limit`  — cap the number of values returned (default: all; clamped
///   server-side to 100 when combined with a prefix/match filter or used
///   alone by the UI, which always asks for a bounded top-N).
/// - `match`  — prefix filter applied server-side so high-cardinality
///   labels return only values the user is typing toward (e.g.
///   `match=us-` while the user types `user_id="us-…"`).
///
/// Without any params this remains the full Prometheus-compatible listing.
/// With `limit` it switches to the recency-bounded path (in-memory buffer
/// first, then the newest blocks' flush-time label-value index) — safe for
/// labels with tens of thousands of distinct values.
#[derive(Deserialize)]
pub struct LabelValuesQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default, rename = "match")]
    match_prefix: Option<String>,
}

pub async fn list_label_values(
    State(state): State<AppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
    params: Result<Query<LabelValuesQuery>, QueryRejection>,
) -> Response {
    let Query(params) = match params {
        Ok(q) => q,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": e.to_string()})),
            )
                .into_response()
        }
    };
    // Full listing unless the caller explicitly bounds it.
    let values: Vec<String> = match params.limit {
        Some(limit) => {
            state
                .inner
                .query_executor
                .recent_label_values(&name, params.match_prefix.as_deref(), limit, 5)
                .await
        }
        None => state
            .inner
            .query_executor
            .list_label_values(&name)
            .await
            .into_iter()
            .collect(),
    };
    (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: values.into_iter().collect::<Vec<_>>(),
            warnings: Vec::new(),
        }),
    )
        .into_response()
}

/// Series that have a sample in `[start_ns, end_ns]` and match `selector`, as their label sets. Runs
/// `count_over_time(selector[window])` through the AST engine at `end_ns`; a series with only stale
/// markers in the window is dropped (see `stale_only_series_has_no_range_window`).
pub(super) async fn matching_series_labels(
    state: &AppState,
    selector: &str,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<parqtel_core::LabelSet>, String> {
    // PromQL durations are seconds (the parser truncates to whole milliseconds), not ns.
    let window_secs = (end_ns.saturating_sub(start_ns).max(1_000_000)) as f64 / 1e9;
    let wrapped = format!("count_over_time({selector}[{window_secs}s])");
    let expr =
        parqtel_query::parser::parse_expr_in(&wrapped, parqtel_query::lang::QueryLanguage::PromQl)
            .map_err(|e| e.to_string())?;
    let result = state
        .inner
        .query_executor
        .execute_ast(&expr, end_ns, end_ns, None)
        .await
        .map_err(|e| e.to_string())?;
    Ok(result.series.into_iter().map(|ts| ts.labels).collect())
}

/// Query params for the Prometheus `series` endpoint (`match[]` repeats; parsed from the raw query).
#[derive(Deserialize, Default)]
pub struct SeriesQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    start: Option<f64>,
    #[serde(default)]
    end: Option<f64>,
}

/// Handler for GET and POST /api/v1/series (Prometheus `series`, web/api/v1/api.go:1599). Returns the
/// label set of every series matching any `match[]` selector with a sample in `[start, end]`.
pub async fn series(
    State(state): State<AppState>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
    params: Result<Query<SeriesQuery>, QueryRejection>,
) -> Response {
    let params = match params {
        Ok(Query(p)) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "errorType": "bad_data", "error": e.to_string()})),
            )
                .into_response()
        }
    };
    // serde_urlencoded keeps only the last value of a repeated key, so every match[] is read here.
    let matchers: Vec<String> = form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
        .filter(|(k, _)| k == "match[]")
        .map(|(_, v)| v.into_owned())
        .collect();
    if matchers.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "errorType": "bad_data", "error": "no match[] parameter provided"})),
        )
            .into_response();
    }
    let now_ns = (chrono::Utc::now().timestamp() as f64 * 1e9) as i64;
    let start_ns = params.start.map(|s| (s * 1e9) as i64).unwrap_or(0);
    let end_ns = params.end.map(|e| (e * 1e9) as i64).unwrap_or(now_ns);
    // One label map per distinct series; BTreeMap keeps each series' label order stable.
    let mut seen: std::collections::BTreeSet<Vec<(String, String)>> =
        std::collections::BTreeSet::new();
    for m in &matchers {
        match matching_series_labels(&state, m, start_ns, end_ns).await {
            Ok(labels) => seen.extend(labels.into_iter().map(|l| {
                let mut pairs: Vec<(String, String)> = l
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                pairs.sort();
                pairs
            })),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"status": "error", "errorType": "bad_data", "error": e})),
                )
                    .into_response()
            }
        }
    }
    let limit = params.limit.filter(|&l| l > 0).unwrap_or(usize::MAX);
    let data: Vec<std::collections::BTreeMap<String, String>> = seen
        .into_iter()
        .take(limit)
        .map(|pairs| pairs.into_iter().collect())
        .collect();
    (
        StatusCode::OK,
        Json(json!({"status": "success", "data": data})),
    )
        .into_response()
}
