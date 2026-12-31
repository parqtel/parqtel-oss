//! Internal endpoints served by writers to the reader tier.
//!
//! These routes are not part of the public API: they carry a shared bearer
//! token and expose the writer's in-memory buffer so a reader can see the
//! seconds that have not been flushed to object storage yet.

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parqtel_core::models::storage::SignalType;
use parqtel_query::remote::{RemoteBufferRequest, RemoteBufferRows, RemoteSignal, MAX_BUFFER_ROWS};

use crate::state::AppState;

/// `POST /internal/v1/buffer` — rows buffered on this writer, newer than the
/// reader's query.
///
/// Every buffered row in the window is returned: a row leaves the buffer once its
/// block is published.
// A reader names the blocks it has, so their rows are left out, and a writer
// keeps flushed rows for three catalog intervals. A reader older than that says so.
pub async fn buffer_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<RemoteBufferRequest>,
) -> Response {
    let Some(expected) = state.inner.config.query.internal_auth_token.as_deref() else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "status": "error",
                "error": "internal endpoints are disabled without query.internal_auth_token"
            })),
        )
            .into_response();
    };
    if !bearer_matches(&headers, expected) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"status": "error", "error": "unauthorized"})),
        )
            .into_response();
    }
    if request.start_ns > request.end_ns {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "status": "error",
                "error": "start_ns must not be after end_ns"
            })),
        )
            .into_response();
    }

    let limit = request.limit.clamp(1, MAX_BUFFER_ROWS);
    let (start_ns, end_ns) = (request.start_ns, request.end_ns);
    let buffer = state.inner.query_executor.memory_buffer();
    let listed: std::collections::HashSet<String> = request.listed.into_iter().collect();

    // A dropped row shows again once its block is flushed and readers have it.
    let config = &state.inner.config;
    let trace_secs = config
        .storage
        .for_traces(Default::default())
        .block_duration_secs;
    let (signal, flush_secs) = match request.signal {
        RemoteSignal::Metrics => (SignalType::Metrics, config.storage.block_duration_secs),
        RemoteSignal::Logs => (SignalType::Logs, config.logs.block_duration_secs),
        RemoteSignal::Traces => (SignalType::Traces, trace_secs),
    };
    let overflowed = buffer.lost_rows(
        signal,
        start_ns,
        end_ns,
        std::time::Duration::from_secs(flush_secs) + buffer.linger(),
    );
    let keeps_flushed_secs = Some(buffer.linger().as_secs()).filter(|&secs| secs > 0);

    let mut rows = match request.signal {
        RemoteSignal::Metrics => {
            let Some(metric) = request.metric.as_deref() else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "status": "error",
                        "error": "signal=metrics requires a metric name"
                    })),
                )
                    .into_response();
            };
            let points = buffer
                .scan_metrics_outside(metric, start_ns, end_ns, &listed)
                .await;
            let mut out: Vec<(String, parqtel_core::DataPoint)> = points
                .into_iter()
                .map(|point| (metric.to_string(), point))
                .collect();
            let truncated = out.len() > limit;
            out.truncate(limit);
            RemoteBufferRows {
                truncated,
                points: out,
                ..Default::default()
            }
        }
        RemoteSignal::Logs => {
            let mut logs = buffer.scan_logs_outside(start_ns, end_ns, &listed).await;
            let truncated = logs.len() > limit;
            logs.truncate(limit);
            RemoteBufferRows {
                truncated,
                logs,
                ..Default::default()
            }
        }
        RemoteSignal::Traces => {
            let mut spans = buffer.scan_spans_outside(start_ns, end_ns, &listed).await;
            let truncated = spans.len() > limit;
            spans.truncate(limit);
            RemoteBufferRows {
                truncated,
                spans,
                ..Default::default()
            }
        }
    };

    rows.overflowed = overflowed;
    rows.keeps_flushed_secs = keeps_flushed_secs;
    Json(rows).into_response()
}

/// Compares the bearer token without an early exit on the first wrong byte.
fn bearer_matches(headers: &HeaderMap, expected: &str) -> bool {
    let Some(value) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some(provided) = value.strip_prefix("Bearer ") else {
        return false;
    };
    if provided.len() != expected.len() {
        return false;
    }
    provided
        .bytes()
        .zip(expected.bytes())
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}
