use crate::state::AppState;
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;

/// Handler for GET /health — **liveness**.
///
/// Deliberately static. Liveness answers "is this process wedged?", and a
/// process that is merely busy ingesting is not wedged: restarting it would drop
/// the in-flight work and replay it. Anything that could make this fail
/// transiently belongs in [`ready`], not here.
pub async fn health() -> impl IntoResponse {
    Json(serde_json::json!({"status": "ok"}))
}

/// Handler for GET /ready — **readiness**.
///
/// Answers "should this instance receive traffic?", which is a different
/// question and was previously answered with the same static 200. That marked
/// a pod ready while storage was failing, so collectors and MCP clients were
/// routed to an instance that could not serve them.
///
/// The check is deliberately cheap and non-destructive: it reads block-index
/// metadata only, with no Parquet decode and no buffer mutation. It needs the
/// index lock, so a process that cannot reach its own storage reports
/// unready rather than claiming health.
pub async fn ready(State(state): State<AppState>) -> Response {
    if state
        .inner
        .object_catalog
        .as_ref()
        .is_some_and(|c| c.is_fenced())
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status": "not ready", "error": "writer lease lost"})),
        )
            .into_response();
    }
    match state.inner.query_executor.storage_stats().await {
        Ok(_) => Json(serde_json::json!({"status": "ready"})).into_response(),
        Err(e) => {
            tracing::warn!(error = %e, "readiness check failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"status": "not ready", "error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// Handler for GET /api/v1/stats — storage, block, buffer, and config
/// snapshot for the UI overview and settings panels. Reads block-index
/// metadata only (no Parquet decode), plus live buffer counts.
#[derive(Debug, Deserialize)]
pub struct StatsParams {
    /// `service.name` to summarize. Omit for the global snapshot only.
    pub dataset: Option<String>,
}

pub async fn stats(State(state): State<AppState>, Query(params): Query<StatsParams>) -> Response {
    tracing::debug!("stats request received");
    let cfg = &state.inner.config;
    let [metrics, logs, traces] = match state.inner.query_executor.storage_stats().await {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "status": "error",
                    "error": e.to_string()
                })),
            )
                .into_response()
        }
    };
    let (buf_metrics, buf_logs, buf_spans) =
        state.inner.query_executor.memory_buffer().stats().await;
    let dataset = match params.dataset.as_deref() {
        Some(dataset) => {
            let result = state.inner.index.read().await.dataset_stats(dataset);
            let sidecar_bytes = std::fs::metadata(cfg.storage.data_dir.join("index.json"))
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            Some(match result {
                Ok(stats) => {
                    let lag_secs = if stats.newest_timestamp_ns == 0 {
                        0
                    } else {
                        ((chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
                            - stats.newest_timestamp_ns)
                            / 1_000_000_000)
                            .max(0)
                    };
                    serde_json::json!({
                        "name": dataset,
                        "available": true,
                        "blocks": stats.blocks,
                        "rows": stats.rows,
                        "bytes": stats.bytes,
                        "metrics": stats.metrics.len(),
                        "sidecar_bytes_global": sidecar_bytes,
                        "compaction_lag_secs": lag_secs,
                    })
                }
                // Some blocks do not say which services they hold, so any count
                // would be low. Report that, not a number.
                Err(unknown_blocks) => serde_json::json!({
                    "name": dataset,
                    "available": false,
                    "unknown_blocks": unknown_blocks,
                    "sidecar_bytes_global": sidecar_bytes,
                }),
            })
        }
        None => None,
    };

    Json(serde_json::json!({
        "status": "success",
        "data": {
            "replica_id": cfg.server.replica_id,
            "storage": {
                "metrics": metrics,
                "logs": logs,
                "traces": traces,
            },
            "buffer": {
                "metrics_points": buf_metrics,
                "logs": buf_logs,
                "spans": buf_spans,
            },
            "dataset": dataset,
            "object_store": object_store_status(&state),
            "config": {
                "storage": {
                    "data_dir": cfg.storage.data_dir,
                    "block_duration_secs": cfg.storage.block_duration_secs,
                    "max_rows_per_block": cfg.storage.max_rows_per_block,
                    "compression": cfg.storage.compression,
                    "retention_days": cfg.storage.retention_days,
                },
                "logs": {
                    "data_dir": cfg.logs.data_dir,
                    "block_duration_secs": cfg.logs.block_duration_secs,
                    "max_rows_per_block": cfg.logs.max_rows_per_block,
                    "compression": cfg.logs.compression,
                    "retention_days": cfg.logs.retention_days,
                },
                "ingest": {
                    "max_body_size": cfg.ingest.max_body_size,
                    "tail_sampling": cfg.ingest.tail_sampling,
                },
                "query": {
                    "max_series": cfg.query.max_series,
                    "max_samples_per_series": cfg.query.max_samples_per_series,
                    "max_raw_samples": cfg.query.max_raw_samples,
                    "max_pipeline_rows": cfg.query.max_pipeline_rows,
                    "timeout_secs": cfg.query.timeout_secs,
                    "footer_cache_bytes": cfg.query.footer_cache_bytes,
                    "index_cache_bytes": cfg.query.index_cache_bytes,
                },
            },
        }
    }))
    .into_response()
}

/// Where blocks live and what this process has moved to and from it since it
/// started. Never the credentials.
fn object_store_status(state: &AppState) -> serde_json::Value {
    let config = &state.inner.config.object_store;
    if !config.enabled {
        return serde_json::json!({ "enabled": false });
    }
    let io = parqtel_core::storage::object_io::snapshot();
    serde_json::json!({
        "enabled": true,
        "provider": config.provider,
        "bucket": config.bucket,
        "prefix": config.prefix,
        "endpoint": config.public_endpoint(),
        "writer_lease_lost": state.inner.object_catalog.as_ref().is_some_and(|c| c.is_fenced()),
        "io": {
            "get_requests": io.get_requests,
            "get_bytes": io.get_bytes,
            "put_requests": io.put_requests,
            "put_bytes": io.put_bytes,
            "catalog_reads": io.catalog_reads,
            "catalog_publish_retries": io.catalog_publish_retries,
            "catalog_manifest_bytes": io.catalog_manifest_bytes,
        },
    })
}

/// Handler for GET /api/v1/ingest_rates — live per-signal ingestion rates
/// for the UI overview. Returns current/60s/5m/15m rates, the seconds since
/// the last item (gap), and the last `history_secs` seconds of per-second
/// counts for sparklines. `history_secs` defaults to 180 and may be raised
/// up to the full 15-minute in-memory wheel (`RATE_WINDOW_BUCKETS` = 900).
/// Reads in-memory counters only — no locks, no Parquet access — so it
/// stays cheap at any ingest volume.
#[derive(Debug, Deserialize)]
pub struct RateHistoryParams {
    history_secs: Option<usize>,
}

pub async fn ingest_rates(
    State(state): State<AppState>,
    Query(params): Query<RateHistoryParams>,
) -> Response {
    const DEFAULT_HISTORY_SECS: usize = 180;
    let history_secs = params
        .history_secs
        .unwrap_or(DEFAULT_HISTORY_SECS)
        .clamp(1, crate::metrics::RATE_WINDOW_BUCKETS);
    let now = crate::metrics::now_secs();
    let [metrics, logs, spans] = state.inner.metrics.rates.snapshot(now);
    let [h_metrics, h_logs, h_spans] = state.inner.metrics.rates.history(history_secs, now);

    Json(serde_json::json!({
        "status": "success",
        "data": {
            "now": now,
            "history_secs": history_secs,
            "metrics": metrics,
            "logs": logs,
            "traces": spans,
            "history": {
                "metrics": h_metrics,
                "logs": h_logs,
                "traces": h_spans,
            },
        }
    }))
    .into_response()
}

/// Handler for GET /metrics (Prometheus text format).
pub async fn metrics(State(state): State<AppState>) -> (StatusCode, String) {
    let mut body = state
        .inner
        .metrics
        .render_with_replica(&state.inner.index, &state.inner.config.server.replica_id)
        .await;
    body.push_str(&state.inner.query_executor.memory_buffer().render_metrics());
    body.push_str(&state.inner.ingestion_service.render_series_metrics());
    let scans = parqtel_core::Scanner::scan_metrics_snapshot();
    body.push_str(&format!(
        "# HELP parqtel_scan_footer_cache_budget_bytes Maximum estimated bytes held by the block footer cache\n# TYPE parqtel_scan_footer_cache_budget_bytes gauge\nparqtel_scan_footer_cache_budget_bytes {}\n",
        scans.footer_cache_budget_bytes
    ));
    body.push_str(&format!(
        "# HELP parqtel_scan_index_cache_budget_bytes Maximum estimated bytes held by the parsed block index cache\n# TYPE parqtel_scan_index_cache_budget_bytes gauge\nparqtel_scan_index_cache_budget_bytes {}\n",
        scans.index_cache_budget_bytes
    ));
    body.push_str(&format!(
        "# HELP parqtel_scan_missing_blocks_total Reads of an indexed block that was not there\n# TYPE parqtel_scan_missing_blocks_total counter\nparqtel_scan_missing_blocks_total {}\n",
        parqtel_core::storage::scanner::missing_block_reads()
    ));
    (StatusCode::OK, body)
}

/// Handler for GET /ui (Embedded Dashboard).
///
/// Serves gzip-compressed HTML with ETag caching.
pub async fn ui(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let etag = &state.inner.ui_etag;

    // Check if client has matching ETag
    if let Some(if_none_match) = headers.get(header::IF_NONE_MATCH) {
        if if_none_match == etag {
            return StatusCode::NOT_MODIFIED.into_response();
        }
    }

    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CONTENT_ENCODING, "gzip"),
            (header::ETAG, etag),
            (header::CACHE_CONTROL, "public, max-age=3600"),
        ],
        state.inner.ui_content.clone(),
    )
        .into_response()
}

const OPENAPI_SPEC: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/api/openapi.yaml"
));

/// Handler for GET /openapi.yaml
pub async fn openapi_spec() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/yaml; charset=utf-8")],
        OPENAPI_SPEC,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn stats_reports_the_object_store_without_credentials() {
        let mut config = parqtel_core::Config::default();
        let store = &mut config.object_store;
        store.bucket = "blocks".into();
        store.access_key = Some("AKID-not-to-leak".into());
        store.secret_key = Some("SECRET-not-to-leak".into());
        // Reporting reads the config; the test state keeps its local store.
        let mut state = AppState::default_for_tests_with_config(config).await;
        let report = |state: AppState| async {
            let response = stats(State(state), Query(StatsParams { dataset: None })).await;
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            String::from_utf8(body.to_vec()).unwrap()
        };
        assert!(report(state.clone())
            .await
            .contains(r#""object_store":{"enabled":false}"#));
        std::sync::Arc::get_mut(&mut state.inner)
            .unwrap()
            .config
            .object_store
            .enabled = true;
        let body = report(state).await;
        assert!(body.contains(r#""bucket":"blocks""#), "{body}");
        assert!(body.contains(r#""provider":"s3""#), "{body}");
        assert!(!body.contains("not-to-leak"), "{body}");
    }

    #[tokio::test]
    async fn stats_includes_replica_identity() {
        let mut config = parqtel_core::Config::default();
        config.server.replica_id = "parqtel-1".into();
        let state = AppState::default_for_tests_with_config(config).await;
        let response = stats(State(state), Query(StatsParams { dataset: None })).await;
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(json["data"]["replica_id"], "parqtel-1");
        assert_eq!(
            json["data"]["config"]["query"]["footer_cache_bytes"],
            parqtel_core::config::QueryConfig::DEFAULT_FOOTER_CACHE_BYTES
        );
    }

    #[tokio::test]
    async fn metrics_exposes_footer_cache_budget() {
        let state = AppState::default_for_tests().await;
        let (_, body) = metrics(State(state)).await;

        assert!(body.contains("parqtel_scan_footer_cache_budget_bytes"));
    }
}
