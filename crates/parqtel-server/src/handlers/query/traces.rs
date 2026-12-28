//! Trace search and cross-signal correlation endpoints.

use super::common::{add_explain, map_error, with_truncation_header};
use crate::state::AppState;
use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;

/// Largest `anchor_labels` JSON a correlate request may carry. A correlate
/// anchor has a few labels, so 4 KiB is generous and keeps the parse bounded.
const MAX_ANCHOR_LABELS_BYTES: usize = 4096;

#[derive(Debug, Deserialize)]
pub struct CorrelateQuery {
    pub anchor_signal: String,
    pub anchor_timestamp_ns: i64,
    pub anchor_labels: String, // JSON
    pub target_signal: String,
    pub window_ns: Option<i64>,
    pub limit: Option<usize>,
    /// Adds `data.explain`: the work the query did.
    #[serde(default)]
    pub explain: bool,
}

/// Handler for GET /v1/correlate.
pub async fn correlate(
    State(state): State<AppState>,
    params: Result<Query<CorrelateQuery>, QueryRejection>,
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

    if params.anchor_labels.len() > MAX_ANCHOR_LABELS_BYTES {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "error": "anchor_labels is too large"})),
        )
            .into_response();
    }
    let labels: parqtel_core::LabelSet = match serde_json::from_str(&params.anchor_labels) {
        Ok(l) => l,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": "Invalid anchor_labels JSON"})),
            )
                .into_response()
        }
    };

    match state
        .inner
        .query_executor
        .correlate(
            &params.anchor_signal,
            params.anchor_timestamp_ns,
            labels,
            &params.target_signal,
            params.window_ns.unwrap_or(5_000_000_000),
            params.limit.unwrap_or(50),
        )
        .await
    {
        Ok(res) => {
            let mut data = json!(res);
            add_explain(&mut data, params.explain);
            (
                StatusCode::OK,
                Json(json!({ "status": "success", "data": data })),
            )
                .into_response()
        }
        Err(e) => map_error(e),
    }
}

/// Handler for GET /v1/traces/search.
pub async fn search_traces(
    State(state): State<AppState>,
    params: Query<serde_json::Value>,
) -> Response {
    let trace_id = params
        .get("trace_id")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let start = params
        .get("start")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    let end = params
        .get("end")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or_else(|| chrono::Utc::now().timestamp() as f64);

    let start_ns = (start * 1_000_000_000.0) as i64;
    let end_ns = (end * 1_000_000_000.0) as i64;
    // Configurable result cap (default 200). Traces search semantics are
    // per-span; the UI groups into traces client-side.
    let limit = params
        .get("limit")
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(200)
        .min(10_000) as usize;
    let filter = if trace_id.is_empty() {
        None
    } else {
        Some(trace_id)
    };
    // ParqtelQL span predicates: pushed down INTO the scan
    // pipeline (before the result cap), so q-filters don't lose matches.
    let search = params
        .get("q")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(parqtel_query::logql::parse_search);

    match state
        .inner
        .query_executor
        .query_traces_filtered_counted(start_ns, end_ns, filter, limit, search.as_ref())
        .await
    {
        Ok(result) => {
            let spans = &result.spans;
            // Predicates already applied in the scan (push-down).
            let tid = if let Some(first) = spans.first() {
                hex::encode(first.trace_id)
            } else {
                trace_id.to_string()
            };
            let span_json: Vec<serde_json::Value> = spans.iter().map(|s| {
                let svc = s.attributes.get("service.name").unwrap_or("unknown").to_string();
                let parent = hex::encode(s.parent_span_id);
                let events: Vec<serde_json::Value> = s.events.iter().map(|e| {
                    json!({ "time_ns": e.time_ns, "name": e.name, "attributes": e.attributes })
                }).collect();
                let links: Vec<serde_json::Value> = s.links.iter().map(|l| {
                    json!({ "trace_id": hex::encode(l.trace_id), "span_id": hex::encode(l.span_id), "attributes": l.attributes })
                }).collect();
                let mut obj = json!({
                    "trace_id": hex::encode(s.trace_id),
                    "span_id": hex::encode(s.span_id),
                    "operation_name": s.name,
                    "service_name": svc,
                    "start_timestamp_ns": s.start_time_ns,
                    "end_timestamp_ns": s.end_time_ns,
                    "attributes": s.attributes,
                    "status": { "code": s.status.code, "message": s.status.message },
                    "kind": s.kind,
                    "events": events,
                    "links": links,
                });
                if s.parent_span_id != [0u8; 8] {
                    if let Some(map) = obj.as_object_mut() {
                        map.insert("parent_span_id".into(), json!(parent));
                    }
                }
                obj
            }).collect();

            // Two separate facts: `truncated` says more matches exist than the
            // limit returned; `scan_complete` says the scan read the whole
            // range. A rare match in an unread part is missing from the result
            // whatever `truncated` says.
            let warnings = if result.scan_complete {
                Vec::new()
            } else {
                vec![format!(
                    "trace search stopped after examining {} spans; matches in the unread part of the range are not included",
                    result.spans_examined
                )]
            };
            let mut data = json!({
                "trace_id": tid,
                "spans": span_json,
                "total_spans_in_range": result.total_spans_in_range,
                "spans_matched": result.spans_matched,
                "truncated": result.truncated,
                "scan_complete": result.scan_complete,
                "spans_examined": result.spans_examined,
                "limit": limit,
            });
            let explain = params
                .get("explain")
                .is_some_and(|v| v.as_bool() == Some(true) || v.as_str() == Some("true"));
            add_explain(&mut data, explain);
            let response = (
                StatusCode::OK,
                Json(json!({
                    "status": "success",
                    "warnings": warnings,
                    "data": data,
                })),
            )
                .into_response();
            with_truncation_header(response, usize::from(!result.scan_complete))
        }
        Err(e) => map_error(e),
    }
}
