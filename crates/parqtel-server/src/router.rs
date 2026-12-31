use crate::handlers;
use crate::state::AppState;
use axum::body::HttpBody as _;
use axum::{
    extract::State,
    http::{header, HeaderValue, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Redirect, Response},
    routing::{delete, get, post, put},
    Json, Router,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tower_http::{
    cors::{Any, CorsLayer},
    limit::RequestBodyLimitLayer,
    trace::TraceLayer,
};

/// Paths that execute scans and therefore honor `query.timeout_secs`. Ingest
/// is deliberately excluded: a slow ingest is backpressure, not a query error.
pub(crate) fn is_query_path(path: &str) -> bool {
    path.starts_with("/api/v1/query")
        || path.starts_with("/promql/api/v1/query")
        || path.starts_with("/parql/api/v1/query")
        || path.starts_with("/api/v1/label")
        || path == "/api/v1/labels"
        || path == "/api/v1/series"
        || path == "/api/v1/metadata"
        || path == "/api/v1/logs"
        || path.starts_with("/api/v1/logs/tail")
        || path == "/v1/logs/count"
        || path == "/v1/logs/fields"
        || path == "/v1/logs/field_values"
        || path == "/v1/traces/search"
        || path == "/v1/correlate"
        || path == "/v1/search"
        || path == "/api/v1/sql"
        // Grafana SimpleJSON queries scan the same blocks.
        || path == "/query"
        || path == "/search"
        || path == "/tag-keys"
        // Dashboard rendering runs each panel's query.
        || (path.starts_with("/api/v1/dashboards/") && path.ends_with("/render"))
}

/// OTLP/HTTP ingest paths guarded by the concurrency limit.
pub(crate) fn is_ingest_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/metrics"
            | "/v1/metrics/json"
            | "/v1/logs"
            | "/v1/logs/json"
            | "/v1/traces"
            | "/v1/traces/json"
            | "/api/v1/ingest"
            | "/api/v1/write"
    )
}

async fn query_timeout(
    State(seconds): State<u64>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if !is_query_path(req.uri().path()) {
        return next.run(req).await;
    }
    // shortcut: the count is process-wide, so a query running beside the one
    // that hit a missing block is marked too.
    let missing = parqtel_core::storage::scanner::missing_block_reads();
    let query = parqtel_core::storage::scanner::cancel_on_drop(next.run(req));
    match tokio::time::timeout(Duration::from_secs(seconds.max(1)), query).await {
        Ok(mut response) => {
            if parqtel_core::storage::scanner::missing_block_reads() != missing {
                response
                    .headers_mut()
                    .insert("x-parqtel-missing-blocks", HeaderValue::from_static("true"));
            }
            response
        }
        Err(_) => (StatusCode::REQUEST_TIMEOUT, "query timed out").into_response(),
    }
}

/// Keeps a principal's queries within its limit and their scans within its
/// share of the slots. Inner to authentication, which names the principal.
/// Says so when an answer may be missing rows: a header on every response, and
/// Prometheus-style `warnings` on a JSON object body.
pub(crate) async fn report_incomplete(response: Response, reasons: Vec<String>) -> Response {
    if reasons.is_empty() || !response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    parts
        .headers
        .insert("x-parqtel-incomplete", HeaderValue::from_static("true"));
    // Anything else may be an endless stream, so only JSON is read back.
    let json_body = parts
        .headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    if !json_body {
        return Response::from_parts(parts, body);
    }
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let Ok(serde_json::Value::Object(mut json)) = serde_json::from_slice(&bytes) else {
        // Grafana SimpleJSON answers are arrays with nowhere to say why.
        tracing::warn!(?reasons, "a query answer may be missing rows");
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    let warnings = json
        .entry("warnings")
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    if let Some(warnings) = warnings.as_array_mut() {
        warnings.extend(reasons.into_iter().map(serde_json::Value::String));
    }
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    let body = serde_json::Value::Object(json).to_string();
    Response::from_parts(parts, axum::body::Body::from(body))
}

async fn scan_share(
    State(state): State<AppState>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let principal = req.extensions().get::<crate::auth::Principal>().cloned();
    let principal = principal.as_ref().map(|p| p.0.as_str());
    let queries = principal.filter(|_| is_query_path(req.uri().path()));
    let query = state.inner.query_shares.permit(queries).await;
    let memory = state.inner.memory_shares.memory(queries);
    // Boxed: held in both arms below, it overflowed a debug build's stack.
    let run = Box::pin(state.inner.scan_shares.run(principal, next.run(req)));
    let response = match &memory {
        Some(memory) => {
            let response =
                parqtel_core::storage::scanner::with_query_memory(memory.clone(), run).await;
            // Whatever a handler made of the failed reads, it is not complete.
            if memory.exceeded() {
                over_memory()
            } else {
                response
            }
        }
        None => run.await,
    };
    // Here, so the permits below still cover the rewritten body.
    let reasons = parqtel_core::storage::scanner::incomplete_reasons();
    let response = report_incomplete(response, reasons).await;
    if query.is_none() && memory.is_none() {
        return response;
    }
    hold_until_sent(response, (query, memory)).await
}

pub(crate) fn over_memory() -> Response {
    let body = serde_json::json!({
        "status": "error",
        "errorType": "bad_data",
        "error": "query exceeds query.max_bytes_per_principal; narrow it, or retry when your \
                  other queries have finished",
    });
    (StatusCode::BAD_REQUEST, axum::Json(body)).into_response()
}

/// Keeps `held` until a buffered body has been written out or dropped: a
/// slow client holds the response's memory long after the handler returned.
/// Streamed bodies are left as they are; they take their own permits.
async fn hold_until_sent<G: Send + 'static>(response: Response, held: G) -> Response {
    struct Held<G> {
        data: bytes::Bytes,
        _held: G,
    }
    impl<G> AsRef<[u8]> for Held<G> {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }
    if response.body().size_hint().exact().is_none() {
        return response;
    }
    let (parts, body) = response.into_parts();
    match axum::body::to_bytes(body, usize::MAX).await {
        Ok(data) => {
            let held = Held { data, _held: held };
            let data = bytes::Bytes::from_owner(held);
            Response::from_parts(parts, axum::body::Body::from(data))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Clone)]
struct IngestGuard {
    permits: Arc<Semaphore>,
    state: AppState,
    retry_after_secs: u64,
}

async fn shed_ingest(
    State(guard): State<IngestGuard>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if !is_ingest_path(req.uri().path()) {
        return next.run(req).await;
    }
    let permit = match guard.permits.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            guard.state.inner.metrics.record_ingest_rejected();
            let mut response = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(serde_json::json!({
                    "status": "error",
                    "error": "ingest concurrency limit reached; retry shortly"
                })),
            )
                .into_response();
            if let Ok(value) = HeaderValue::from_str(&guard.retry_after_secs.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
            return response;
        }
    };
    let response = next.run(req).await;
    drop(permit);
    response
}

/// Builds the axum [Router] with all routes and middleware.
pub fn build_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let query_config = state.inner.config.query.clone();
    let ingest_config = state.inner.config.ingest.clone();
    let auth = state.inner.auth.clone();
    let ingest_guard = IngestGuard {
        permits: Arc::new(Semaphore::new(ingest_config.max_concurrent_requests.max(1))),
        state: state.clone(),
        retry_after_secs: ingest_config.load_shed_retry_after_secs.max(1),
    };

    // Every role keeps liveness, readiness, metrics and the debugging probes;
    // an operator scrapes the same endpoints regardless of what the pod does.
    let mut routes = Router::new()
        .route("/health", get(handlers::misc::health))
        .route("/auth/login", get(crate::auth::login))
        .route("/auth/callback", get(crate::auth::callback))
        // Readiness is separate from liveness: /health is a static liveness
        // probe, /ready checks the storage path is actually usable.
        .route("/ready", get(handlers::misc::ready))
        .route("/metrics", get(handlers::misc::metrics))
        .route("/api/v1/stats", get(handlers::misc::stats))
        .route("/api/v1/ingest_rates", get(handlers::misc::ingest_rates))
        // Self-profiling (CPU bottleneck analysis; 404s when disabled).
        // Flamegraph views: `go tool pprof -http=:0` on the protobuf profile.
        .route("/debug/pprof/profile", get(crate::otel_sli::pprof_profile))
        .route("/debug/pprof/summary", get(crate::otel_sli::pprof_summary))
        .route("/debug/pprof/memory", get(crate::otel_sli::pprof_memory));

    let role = state.inner.config.server.role;

    // Ingest routes exist only where an ingest service does; elsewhere the
    // path is simply not mounted and axum answers 404.
    if role.runs_ingest() {
        routes = routes
            // OTLP Ingestion
            .route("/v1/metrics", post(handlers::ingest::ingest_otlp_metrics))
            .route("/v1/metrics/json", post(handlers::ingest::ingest_json))
            .route("/v1/logs", post(handlers::ingest::ingest_otlp_logs))
            .route("/v1/logs/json", post(handlers::ingest::ingest_logs_json))
            .route(
                "/api/v1/ingest",
                post(handlers::ingest::ingest_generic_json),
            )
            .route("/api/v1/write", post(handlers::remote_write::remote_write))
            .route("/v1/traces", post(handlers::ingest::ingest_otlp_traces))
            .route(
                "/v1/traces/json",
                post(handlers::ingest::ingest_traces_json),
            );
    }

    // The public query API and console. Writers and compactors answer 404 so a
    // client cannot accidentally send reads to a write-only pod.
    if role.runs_query() {
        routes = routes
            .route("/", get(|| async { Redirect::to("/ui") }))
            .route("/ui", get(handlers::misc::ui))
            .route("/oas", get(handlers::misc::openapi_spec))
            // Prometheus API v1
            .route("/api/v1/query", get(handlers::query::query_instant))
            .route("/api/v1/query_range", get(handlers::query::query_range))
            .route(
                "/api/v1/query_exemplars",
                get(handlers::query::query_exemplars),
            )
            .route(
                "/promql/api/v1/query",
                get(handlers::query::query_instant_promql),
            )
            .route(
                "/parql/api/v1/query",
                get(handlers::query::query_instant_parql),
            )
            .route(
                "/promql/api/v1/query_range",
                get(handlers::query::query_range_promql),
            )
            .route(
                "/parql/api/v1/query_range",
                get(handlers::query::query_range_parql),
            )
            .route("/api/v1/logs", get(handlers::query::query_logs))
            .route("/api/v1/logs/stream", get(handlers::query::stream_logs))
            .route("/api/v1/logs/tail", get(handlers::tail::tail_logs))
            .route(
                "/api/v1/label/__name__/values",
                get(handlers::query::list_metric_names),
            )
            .route(
                "/api/v1/label/:name/values",
                get(handlers::query::list_label_values),
            )
            .route("/api/v1/labels", get(handlers::query::list_label_names))
            .route(
                "/api/v1/status/buildinfo",
                get(handlers::query::status_buildinfo),
            )
            .route("/api/v1/features", get(handlers::query::features))
            .route(
                "/api/v1/format_query",
                get(handlers::query::format_query).post(handlers::query::format_query),
            )
            .route(
                "/api/v1/parse_query",
                get(handlers::query::parse_query).post(handlers::query::parse_query),
            )
            // Scrape- and alert-model endpoints Parqtel does not have: explicit 500 `unavailable` with the reason.
            .route("/api/v1/targets", get(handlers::query::targets))
            .route(
                "/api/v1/targets/metadata",
                get(handlers::query::targets_metadata),
            )
            .route("/api/v1/scrape_pools", get(handlers::query::scrape_pools))
            .route("/api/v1/alertmanagers", get(handlers::query::alertmanagers))
            .route("/api/v1/status/walreplay", get(handlers::query::walreplay))
            .route("/api/v1/status/tsdb", get(handlers::query::tsdb))
            .route(
                "/api/v1/series",
                get(handlers::query::series).post(handlers::query::series),
            )
            .route("/api/v1/metadata", get(handlers::query::metric_metadata))
            // Log API
            .route("/v1/logs/count", get(handlers::query::query_logs_count))
            .route("/v1/logs/fields", get(handlers::query::list_log_fields))
            .route(
                "/v1/logs/field_values",
                get(handlers::query::list_log_field_values),
            )
            // Correlation & Traces
            .route("/v1/correlate", get(handlers::query::correlate))
            .route("/v1/traces/search", get(handlers::query::search_traces))
            // Grafana SimpleJSON
            .route("/search", post(handlers::simplejson::search))
            .route("/query", post(handlers::simplejson::query))
            .route("/annotations", post(handlers::simplejson::annotations))
            .route("/tag-keys", post(handlers::simplejson::tag_keys))
            .route("/tag-values", post(handlers::simplejson::tag_values))
            .route("/v1/search", post(handlers::query::run_pipeline_search))
            .route(
                "/api/v1/saved_searches",
                get(handlers::query::list_saved_searches)
                    .post(handlers::query::create_saved_search),
            )
            .route(
                "/api/v1/saved_searches/:id",
                delete(handlers::query::delete_saved_search),
            )
            .route(
                "/api/v1/dashboards",
                get(handlers::dashboards::list_dashboards)
                    .post(handlers::dashboards::create_dashboard),
            )
            .route(
                "/api/v1/dashboards/:id",
                put(handlers::dashboards::update_dashboard)
                    .delete(handlers::dashboards::delete_dashboard),
            )
            .route(
                "/api/v1/dashboards/:id/render",
                get(handlers::dashboards::render_dashboard),
            )
            // Pipeline & Recording Rules API
            .route(
                "/api/v1/recording_rules",
                get(handlers::pipeline::list_recording_rules),
            )
            .route(
                "/api/v1/recording_rules",
                post(handlers::pipeline::create_recording_rule),
            )
            .route(
                "/api/v1/recording_rules/:name",
                delete(handlers::pipeline::delete_recording_rule),
            )
            .route("/api/v1/pipelines", get(handlers::pipeline::list_pipelines))
            .route(
                "/api/v1/pipelines",
                post(handlers::pipeline::create_pipeline),
            )
            .route(
                "/api/v1/pipelines/:name",
                delete(handlers::pipeline::delete_pipeline),
            );
        // SQL reads only this node's blocks and buffer, so it is served only by
        // the `all` role. A reader would return a partial table for unflushed
        // writer rows.
        #[cfg(feature = "sql")]
        if role == parqtel_core::config::NodeRole::All {
            routes = routes.route(
                "/api/v1/sql",
                post(handlers::query::run_sql).layer(axum::extract::DefaultBodyLimit::max(
                    handlers::query::SQL_BODY_LIMIT,
                )),
            );
        }
    }

    // Writers serve the reader tier's buffer fan-out. The handler itself
    // refuses when `query.internal_auth_token` is unset.
    if role.runs_ingest() {
        routes = routes.route(
            "/internal/v1/buffer",
            post(handlers::internal::buffer_query),
        );
    }

    // Alert rule and notification APIs exist only where alert evaluation runs.
    if role.runs_alert_evaluator(state.inner.config.server.alert_evaluator) {
        routes = routes
            // Alert Engine API (basic)
            .route("/api/v1/alerts", get(handlers::alerts::list_alerts))
            .route("/api/v1/alerts/:id", get(handlers::alerts::get_alert))
            .route(
                "/api/v1/alerts/:id/evidence.json",
                get(handlers::alerts::get_alert_evidence),
            )
            .route(
                "/api/v1/alerts/:id/evidence.svg",
                get(handlers::alerts::get_alert_evidence_svg),
            )
            .route(
                "/api/v1/alerts/:id/acknowledge",
                post(handlers::alerts::acknowledge_alert),
            )
            .route(
                "/api/v1/alerts/routes",
                get(handlers::alerts::list_routes).post(handlers::alerts::set_routes),
            )
            .route(
                "/api/v1/alerts/test_route",
                post(handlers::alerts::test_route),
            )
            .route(
                "/api/v1/alerts/silences",
                get(handlers::alerts::list_silences).post(handlers::alerts::create_silence),
            )
            .route(
                "/api/v1/alerts/silences/:name",
                delete(handlers::alerts::delete_silence),
            )
            .route(
                "/api/v1/alerts/:id/resolve",
                post(handlers::alerts::resolve_alert),
            )
            .route(
                "/api/v1/alerts/:id/noise",
                post(handlers::alerts::mark_alert_noise),
            )
            .route(
                "/api/v1/alerts/:id/signal",
                post(handlers::alerts::mark_alert_signal),
            )
            .route("/api/v1/rules", get(handlers::alerts::list_rules))
            .route(
                "/api/v1/rules/status",
                get(handlers::pipeline::rules_status),
            )
            .route("/api/v1/rules", post(handlers::alerts::create_rule))
            .route("/api/v1/rules/:id", put(handlers::alerts::update_rule))
            .route("/api/v1/rules/:id", delete(handlers::alerts::delete_rule));
    }

    routes
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            scan_share,
        ))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        // Only scan endpoints get the query timeout. Ingest overload must
        // surface as 429/503, not as a misleading query timeout.
        .layer(axum::middleware::from_fn_with_state(
            query_config.timeout_secs,
            query_timeout,
        ))
        // axum's own `DefaultBodyLimit` is 2 MB and applies to every route that
        // does not override it. It was silently the *effective* ingest limit:
        // a 2.15 MB OTLP batch was rejected with 413 even though
        // `ingest.max_body_size` defaults to 10 MB, so raising the setting
        // appeared to do nothing. Both layers are applied so the configured
        // value is authoritative.
        .layer(axum::extract::DefaultBodyLimit::max(
            ingest_config.max_body_size,
        ))
        .layer(RequestBodyLimitLayer::new(ingest_config.max_body_size))
        // OTLP/HTTP exporters gzip their bodies (the Collector's `otlphttp`
        // exporter does by default). Placed outside the limits above so they
        // bound the *decompressed* size: a small gzip bomb is refused with 413
        // rather than inflated into memory. Other encodings get 415.
        .layer(tower_http::decompression::RequestDecompressionLayer::new().gzip(true))
        // Prometheus remote-write sends `Content-Encoding: snappy`, which the gzip layer above
        // refuses with 415. Strip that header on the write route only, so the handler reads the
        // body as snappy (its default when the header is absent). Every other route keeps the
        // strict 415 for encodings it does not implement.
        .layer(axum::middleware::from_fn(strip_snappy_on_remote_write))
        // Bounded ingest concurrency: when every permit is held, reject the
        // request instead of letting the per-request work queue grow.
        .layer(axum::middleware::from_fn_with_state(
            ingest_guard,
            shed_ingest,
        ))
        // Outermost layer: records the golden signals (count + latency
        // histogram) for the whole request, including any inner middleware.
        .layer(axum::middleware::from_fn(
            crate::otel_sli::http_sli_middleware,
        ))
        // Outermost: reject unauthenticated requests before any scan or body
        // work. Disabled by default for the single-user deployment.
        .layer(axum::middleware::from_fn_with_state(
            auth,
            crate::auth::require_auth,
        ))
        .with_state(state)
}

/// Removes `Content-Encoding: snappy` from `/api/v1/write` requests so the gzip-only decompression
/// layer passes them to the remote-write handler, which decodes snappy itself.
async fn strip_snappy_on_remote_write(
    mut request: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if request.uri().path() == "/api/v1/write" {
        let is_snappy = request
            .headers()
            .get(axum::http::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("snappy"));
        if is_snappy {
            request
                .headers_mut()
                .remove(axum::http::header::CONTENT_ENCODING);
        }
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_paths_are_timed() {
        for path in [
            "/api/v1/query",
            "/api/v1/query_range",
            "/api/v1/labels",
            "/api/v1/metadata",
            "/api/v1/label/service.name/values",
            "/api/v1/logs",
            "/v1/logs/count",
            "/v1/traces/search",
            "/v1/correlate",
            "/v1/search",
            "/api/v1/sql",
        ] {
            assert!(is_query_path(path), "{path} should be timed");
        }
        for path in ["/health", "/metrics", "/api/v1/stats", "/v1/metrics"] {
            assert!(!is_query_path(path), "{path} should not be timed");
        }
    }

    #[test]
    fn ingest_paths_are_load_shed() {
        for path in [
            "/v1/metrics",
            "/v1/metrics/json",
            "/v1/logs",
            "/v1/logs/json",
            "/v1/traces",
            "/v1/traces/json",
        ] {
            assert!(is_ingest_path(path), "{path} should be shed");
        }
        for path in ["/api/v1/query", "/health", "/v1/logs/count"] {
            assert!(!is_ingest_path(path), "{path} should not be shed");
        }
    }
}
