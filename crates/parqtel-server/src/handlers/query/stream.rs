//! Chunked NDJSON log streaming.
//!
//! Each time slice is executed through the normal log query path, so filters,
//! ordering, and limits stay identical; only the response is streamed instead
//! of materialised as one JSON array. A 10M-row query is still bounded by the
//! per-slice limit, not by the whole result set. Streams are bulk exports and
//! leave half of the scan slots to other queries.

use super::logs::{query_logs, LogQuery};
use crate::auth::Principal;
use crate::state::AppState;
use async_stream::stream;
use axum::Extension;
use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use std::time::Duration;

/// Runs one slice under the query deadline. The body outlives the request's
/// timeout layer, so without this a slice could run, and keep its block reads
/// running, for as long as it liked.
async fn bounded_slice(
    deadline: Duration,
    query: impl std::future::Future<Output = Response>,
) -> Response {
    let query = parqtel_core::storage::scanner::as_bulk(query);
    let query = parqtel_core::storage::scanner::cancel_on_drop(query);
    match tokio::time::timeout(deadline, query).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            "{\"error\":\"query timed out\"}\n",
        )
            .into_response(),
    }
}

pub async fn stream_logs(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    params: Result<Query<LogQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Query(params) = match params {
        Ok(params) => params,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": e.to_string()})),
            )
                .into_response()
        }
    };
    let start = params.start;
    let end = params.end;
    if !(start.is_finite() && end.is_finite()) || end <= start {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "error": "start/end must be finite and end > start"})),
        )
            .into_response();
    }
    // One slice per 5 minutes, rounded up; cap each slice's rows so the
    // stream's working set is bounded.
    let slice_secs = 300.0_f64.min((end - start).max(0.001));
    let per_slice = params.limit.unwrap_or(1000).clamp(1, 10_000);
    let deadline = Duration::from_secs(state.inner.config.query.timeout_secs.max(1));
    let stream = stream! {
        let mut cursor = start;
        while cursor < end {
            let slice_end = (cursor + slice_secs).min(end);
            let chunk = LogQuery {
                query: params.query.clone(),
                start: cursor,
                end: slice_end,
                limit: Some(per_slice),
                order: params.order.clone(),
                severity_min: params.severity_min,
                search: params.search.clone(),
                explain: false,
                count: None,
            };
            let slice = query_logs(State(state.clone()), Ok(Query(chunk)));
            // The body runs after the middleware has returned, so each slice
            // takes the principal's limits itself.
            let principal = principal.as_ref().map(|Extension(p)| p.0.as_str());
            // Held until the slice's rows have been taken by the client.
            let mut _query = None;
            let memory = state.inner.memory_shares.memory(principal);
            let mut incomplete = Vec::new();
            let limited = async {
                _query = state.inner.query_shares.permit(principal).await;
                let run = Box::pin(state.inner.scan_shares.run(principal, slice));
                let run = async {
                    let response = run.await;
                    incomplete = parqtel_core::storage::scanner::incomplete_reasons();
                    response
                };
                match &memory {
                    Some(memory) => {
                        parqtel_core::storage::scanner::with_query_memory(memory.clone(), run).await
                    }
                    None => run.await,
                }
            };
            let mut response = bounded_slice(deadline, limited).await;
            if memory.as_ref().is_some_and(|m| m.exceeded()) {
                response = crate::router::over_memory();
            }
            for why in std::mem::take(&mut incomplete) {
                yield Ok(format!("{}\n", json!({ "warning": why })).into_bytes().into());
            }
            let status = response.status();
            if !status.is_success() {
                let body = axum::body::to_bytes(response.into_body(), 1 << 20)
                    .await
                    .unwrap_or_default();
                yield Ok::<_, std::convert::Infallible>(body);
                return;
            }
            let body = match axum::body::to_bytes(response.into_body(), 16 << 20).await {
                Ok(body) => body,
                Err(e) => {
                    let line = format!("{{\"error\":\"{e}\"}}\n");
                    yield Ok(line.into_bytes().into());
                    return;
                }
            };
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&body) {
                if let Some(logs) = value["data"]["logs"].as_array() {
                    for log in logs {
                        if let Ok(line) = serde_json::to_string(log) {
                            yield Ok(format!("{line}\n").into_bytes().into());
                        }
                    }
                }
            }
            cursor = slice_end;
        }
    };
    let mut response = Body::from_stream(stream).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-ndjson"),
    );
    response
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use parqtel_core::storage::scanner::{carry_cancel, check_cancelled};

    #[tokio::test]
    async fn a_slice_past_its_deadline_stops_its_block_reads() {
        let (stopped, seen) = tokio::sync::oneshot::channel();
        let slice = async move {
            let read = carry_cancel(move || {
                while check_cancelled().is_ok() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let _ = stopped.send(());
            });
            let _ = tokio::task::spawn_blocking(read).await;
            StatusCode::OK.into_response()
        };
        let response = bounded_slice(Duration::from_millis(20), slice).await;
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        tokio::time::timeout(Duration::from_secs(5), seen)
            .await
            .unwrap()
            .unwrap();
    }
}
