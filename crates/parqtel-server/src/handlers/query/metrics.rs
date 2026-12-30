//! Prometheus-compatible instant and range query endpoints.

use super::common::{
    effective_step, fallback_query_language, map_error, parse_step_duration,
    resolve_query_language, truncation_warnings, with_query_language, with_truncation_header,
    PrometheusData, PrometheusResponse, PrometheusResult, PrometheusScalarData,
};
use crate::state::AppState;
use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parqtel_query::lang::QueryLanguage;
use parqtel_query::{parse_query, AggregationOp, QueryPlan};
use serde::Deserialize;
use serde_json::json;
use std::sync::atomic::Ordering;

#[derive(Debug, Deserialize)]
pub struct InstantQuery {
    pub query: String,
    pub time: Option<f64>,
    /// Per-request override for the instant-selector lookback, e.g. `1h`.
    /// Bounded to 30 days; absent uses `query.lookback_delta_ns`.
    pub lookback_delta: Option<String>,
    /// `promql` or `parql`. Absent uses the header, route prefix, then server default.
    pub lang: Option<String>,
    /// Adds `data.explain`: the work the query did.
    #[serde(default)]
    pub explain: bool,
}

#[derive(Debug, Deserialize)]
pub struct RangeQuery {
    pub query: String,
    pub start: f64,
    pub end: f64,
    pub step: String,
    /// `promql` or `parql`. Absent uses the header, route prefix, then server default.
    pub lang: Option<String>,
    /// Adds `data.explain`: the work the query did.
    #[serde(default)]
    pub explain: bool,
    /// Moves `start`, `end` and `step` onto 5-minute boundaries, where the
    /// answer can come from each block's pre-aggregated samples.
    #[serde(default)]
    pub preaggregated: bool,
}

/// `start` and `end` move down and `step` up to multiples of 5 minutes. Says so
/// when that changed anything.
fn on_boundaries(start_ns: i64, end_ns: i64, step_ns: i64) -> (i64, i64, i64, Option<String>) {
    const W: i64 = parqtel_core::storage::scanner::STEP_CACHE_NS;
    let down = |t: i64| t.div_euclid(W).saturating_mul(W);
    let aligned = (
        down(start_ns),
        down(end_ns),
        step_ns.max(1).saturating_add(W - 1) / W * W,
    );
    let note = (aligned != (start_ns, end_ns, step_ns)).then(|| {
        format!(
            "preaggregated: evaluated from {} to {} every {}s, on 5-minute boundaries",
            aligned.0 / 1_000_000_000,
            aligned.1 / 1_000_000_000,
            aligned.2 / 1_000_000_000
        )
    });
    (aligned.0, aligned.1, aligned.2, note)
}

/// `scalar()` and `time()` return a scalar, not an instant vector.
/// Renders a sample value as Prometheus's HTTP API does (`jsonutil.MarshalFloat`): `+Inf`, `-Inf`
/// and `NaN` for the specials; `e` form with a signed two-digit exponent outside `[1e-6, 1e21)`;
/// otherwise the shortest fixed-point form.
fn prom_value(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v == f64::INFINITY {
        return "+Inf".to_string();
    }
    if v == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    let abs = v.abs();
    if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
        // Go 'e' with shortest digits: Rust's `{:e}` is `1e21` / `1.5e-7`; Go writes a sign and at
        // least two exponent digits (`1e+21`, `1.5e-07`).
        let s = format!("{v:e}");
        let (mant, exp) = s.split_once('e').unwrap_or((&s, "0"));
        let exp: i32 = exp.parse().unwrap_or(0);
        let sign = if exp < 0 { '-' } else { '+' };
        return format!("{mant}e{sign}{:02}", exp.abs());
    }
    // Go 'f' with shortest digits; Rust's `Display` for finite values matches it in this range.
    format!("{v}")
}

/// Whether a top-level expression has scalar type, so the response uses resultType "scalar". The
/// query crate's `is_scalar` is the one rule (literals, unary and binary over scalars, and the
/// scalar-returning calls).
fn is_scalar_expr(expr: &parqtel_query::ast::Expr) -> bool {
    parqtel_query::parser::is_scalar(expr)
}

/// Renders a scalar result as Prometheus `resultType: "scalar"`: a single
/// `[timestamp, "value"]` pair taken from the evaluated series.
fn render_scalar_result(result: parqtel_query::QueryResult) -> Response {
    let warnings = truncation_warnings(result.scanned_blocks, result.truncated_blocks);
    let truncated = result.truncated_blocks;
    let point = result
        .series
        .first()
        .and_then(|ts| ts.samples.last())
        .map(|s| (s.timestamp_ns as f64 / 1_000_000_000.0, prom_value(s.value)))
        .unwrap_or_else(|| (0.0, "NaN".to_string()));
    let response = (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: PrometheusScalarData {
                result_type: "scalar",
                result: point,
            },
            warnings,
        }),
    )
        .into_response();
    with_truncation_header(response, truncated)
}

/// The `data.explain` object: counts and timings, never query or label values.
fn explain_of(result: &parqtel_query::QueryResult) -> serde_json::Value {
    let mut out = json!(parqtel_core::storage::scanner::query_cost().unwrap_or_default());
    out["scanned_blocks"] = json!(result.scanned_blocks);
    out["truncated_blocks"] = json!(result.truncated_blocks);
    out["points_scanned"] = json!(result.points_scanned);
    out["series"] = json!(result.total_series_count);
    out["execution_us"] = json!(result.execution_time.as_micros() as u64);
    out
}

/// Renders a QueryResult as a Prometheus instant-vector response.
fn render_vector_result(result: parqtel_query::QueryResult, explain: bool) -> Response {
    let explain = explain.then(|| explain_of(&result));
    let mut warnings = truncation_warnings(result.scanned_blocks, result.truncated_blocks);
    warnings.extend(result.warnings);
    let truncated = result.truncated_blocks;
    let mut res = Vec::new();
    for ts in result.series {
        let values: Vec<(f64, String)> = ts
            .samples
            .into_iter()
            .map(|s| (s.timestamp_ns as f64 / 1_000_000_000.0, prom_value(s.value)))
            .collect();
        // Instant vector: expose the (single) evaluation-timestamp sample in
        // the spec-required `value` field. The AST path evaluates one step
        // per series, so the last sample is the value at query time.
        let value = values.last().cloned();
        res.push(PrometheusResult {
            metric: serde_json::to_value(&ts.labels).unwrap_or_default(),
            value,
            values,
        });
    }
    let response = (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: PrometheusData {
                result_type: "vector".into(),
                result: res,
                total_series_count: Some(result.total_series_count),
                volume_summary: result.volume_summary,
                explain,
            },
            warnings,
        }),
    )
        .into_response();
    with_truncation_header(response, truncated)
}

/// Renders a QueryResult as a Prometheus matrix (range) response.
fn render_range_result(
    result: parqtel_query::QueryResult,
    step_warning: Option<String>,
    explain: bool,
) -> Response {
    let explain = explain.then(|| explain_of(&result));
    let mut warnings = truncation_warnings(result.scanned_blocks, result.truncated_blocks);
    warnings.extend(step_warning);
    warnings.extend(result.warnings);
    let truncated = result.truncated_blocks;
    let mut res = Vec::new();
    for ts in result.series {
        let values = ts
            .samples
            .into_iter()
            .map(|s| (s.timestamp_ns as f64 / 1_000_000_000.0, prom_value(s.value)))
            .collect();
        res.push(PrometheusResult {
            metric: serde_json::to_value(&ts.labels).unwrap_or_default(),
            value: None,
            values,
        });
    }
    let response = (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: PrometheusData {
                result_type: "matrix".into(),
                result: res,
                total_series_count: Some(result.total_series_count),
                volume_summary: result.volume_summary,
                explain,
            },
            warnings,
        }),
    )
        .into_response();
    with_truncation_header(response, truncated)
}

/// Handler for GET /api/v1/query (instant).
pub async fn query_instant(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<InstantQuery>, QueryRejection>,
) -> Response {
    instant_in(state, None, &headers, params).await
}

/// Handler for GET /promql/api/v1/query. Request language overrides the route.
pub async fn query_instant_promql(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<InstantQuery>, QueryRejection>,
) -> Response {
    instant_in(state, Some(QueryLanguage::PromQl), &headers, params).await
}

/// Handler for GET /parql/api/v1/query. Request language overrides the route.
pub async fn query_instant_parql(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<InstantQuery>, QueryRejection>,
) -> Response {
    instant_in(state, Some(QueryLanguage::ParQl), &headers, params).await
}

async fn instant_in(
    state: AppState,
    pinned: Option<QueryLanguage>,
    headers: &HeaderMap,
    params: Result<Query<InstantQuery>, QueryRejection>,
) -> Response {
    let lang_param = params.as_ref().ok().and_then(|Query(p)| p.lang.as_deref());
    let query_config = &state.inner.config.query;
    let lang = match resolve_query_language(query_config, pinned, lang_param, headers) {
        Ok(lang) => lang,
        Err(e) => {
            return with_query_language(map_error(e), fallback_query_language(query_config, pinned))
        }
    };
    let Query(params) = match params {
        Ok(q) => q,
        Err(e) => {
            tracing::debug!(error = %e, "query_instant: invalid params");
            let e = parqtel_core::Error::Validation(e.body_text());
            return with_query_language(map_error(e), lang);
        }
    };
    with_query_language(instant_query(state, lang, params).await, lang)
}

async fn instant_query(state: AppState, lang: QueryLanguage, params: InstantQuery) -> Response {
    tracing::debug!(query = %params.query, time = params.time, ?lang, "query_instant received");

    let now = params
        .time
        .unwrap_or_else(|| chrono::Utc::now().timestamp() as f64);

    // Composed queries (nesting, binary ops, subqueries, ALL
    // aggregations) go through the AST evaluator; simple selector shapes
    // keep the legacy plan path. The AST parse is attempted FIRST: the
    // legacy parse_query() mis-handles nested braced selectors — e.g. for
    // sum(rate(x{a="b"}[5m])) its strip_fn() hands
    // `x{a="b"}[5m]` to parse_selector(), which rejects the `[5m]` with
    // "Selector missing closing brace" — so a legacy-first order would
    // return that error and never reach the AST engine that parses it fine.
    // PromQL is validated by the strict parser before either engine is picked, so the
    // legacy parser never sees a query the strict grammar rejects. ParQL keeps its
    // existing parse, which runs only on the AST branch.
    let instant_ns = (now * 1_000_000_000.0) as i64;
    let strict_expr = match lang {
        QueryLanguage::PromQl => match parqtel_query::parser::parse_expr_experimental_ctx(
            &params.query,
            lang,
            (instant_ns, instant_ns, 0),
            state.inner.config.query.experimental_functions,
        ) {
            Ok(e) => Some(e),
            Err(e) => return map_error(e),
        },
        QueryLanguage::ParQl => None,
    };
    let needs_ast_instant = match &strict_expr {
        Some(e) => parqtel_query::needs_ast_expr(e, lang),
        None => parqtel_query::needs_ast_in(&params.query, lang),
    };
    if needs_ast_instant {
        let expr = match strict_expr.map_or_else(
            || {
                parqtel_query::parser::parse_expr_ctx(
                    &params.query,
                    lang,
                    (instant_ns, instant_ns, 0),
                )
            },
            Ok,
        ) {
            Ok(e) => e,
            Err(e) => return map_error(e),
        };
        let end_ns = (now * 1_000_000_000.0) as i64;
        let query_start = std::time::Instant::now();
        let result = state
            .inner
            .query_executor
            .execute_ast(&expr, end_ns, end_ns + 1, None)
            .await;
        state
            .inner
            .metrics
            .queries_executed
            .fetch_add(1, Ordering::Relaxed);
        if let Ok(mut hist) = state.inner.metrics.query_duration_ms.lock() {
            hist.record(query_start.elapsed().as_millis() as f64);
        }
        match result {
            Ok(result) if lang == QueryLanguage::PromQl && is_scalar_expr(&expr) => {
                return render_scalar_result(result)
            }
            Ok(result) => return render_vector_result(result, params.explain),
            Err(e) => {
                state
                    .inner
                    .metrics
                    .query_errors
                    .fetch_add(1, Ordering::Relaxed);
                return map_error(e);
            }
        }
    }

    let (
        metric_name,
        matchers,
        aggregation,
        quantile,
        topk_n,
        group_by,
        group_without,
        label_replace,
        scalar_param,
        clamp,
        range_ns,
    ) = match parse_query(&params.query) {
        Ok(res) => res,
        Err(e) => return map_error(e),
    };

    let lookback_ns = match params.lookback_delta.as_deref() {
        Some(raw) => match parse_step_duration(raw) {
            Ok(ns) if ns <= 30 * 24 * 3600 * 1_000_000_000 => ns,
            _ => {
                return map_error(parqtel_core::Error::Validation(
                    "lookback_delta must be a positive duration no longer than 30d".into(),
                ))
            }
        },
        None => state.inner.config.query.lookback_delta_ns,
    };
    let plan = match QueryPlan::new_full(
        metric_name,
        matchers,
        (now * 1_000_000_000.0) as i64 - lookback_ns,
        (now * 1_000_000_000.0) as i64,
        None,
        state.inner.config.query.max_series,
        state.inner.config.query.max_samples_per_series,
        aggregation.or(Some(AggregationOp::Avg)),
        quantile,
        topk_n,
        group_by,
        group_without,
        label_replace,
        scalar_param,
        clamp,
        range_ns,
    ) {
        Ok(p) => p,
        Err(e) => return map_error(e),
    };

    let query_start = std::time::Instant::now();
    let result = state.inner.query_executor.execute(plan).await;
    state
        .inner
        .metrics
        .queries_executed
        .fetch_add(1, Ordering::Relaxed);
    if let Ok(mut hist) = state.inner.metrics.query_duration_ms.lock() {
        hist.record(query_start.elapsed().as_millis() as f64);
    }
    match result {
        Ok(result) => {
            let mut warnings = truncation_warnings(result.scanned_blocks, result.truncated_blocks);
            let truncated = result.truncated_blocks;
            let explain = params.explain.then(|| explain_of(&result));
            warnings.extend(result.warnings);
            let mut res = Vec::new();
            for ts in result.series {
                let values: Vec<(f64, String)> = ts
                    .samples
                    .into_iter()
                    .map(|s| (s.timestamp_ns as f64 / 1_000_000_000.0, prom_value(s.value)))
                    .collect();

                res.push(PrometheusResult {
                    metric: serde_json::to_value(&ts.labels).unwrap_or_default(),
                    value: values.last().cloned(),
                    values,
                });
            }

            let response = (
                StatusCode::OK,
                Json(PrometheusResponse {
                    status: "success".into(),
                    data: PrometheusData {
                        result_type: "vector".into(),
                        result: res,
                        total_series_count: Some(result.total_series_count),
                        volume_summary: result.volume_summary,
                        explain,
                    },
                    warnings,
                }),
            )
                .into_response();
            with_truncation_header(response, truncated)
        }
        Err(e) => {
            state
                .inner
                .metrics
                .query_errors
                .fetch_add(1, Ordering::Relaxed);
            map_error(e)
        }
    }
}

/// Handler for GET /api/v1/query_range.
pub async fn query_range(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<RangeQuery>, QueryRejection>,
) -> Response {
    range_in(state, None, &headers, params).await
}

/// Handler for GET /promql/api/v1/query_range. Request language overrides the route.
pub async fn query_range_promql(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<RangeQuery>, QueryRejection>,
) -> Response {
    range_in(state, Some(QueryLanguage::PromQl), &headers, params).await
}

/// Handler for GET /parql/api/v1/query_range. Request language overrides the route.
pub async fn query_range_parql(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<RangeQuery>, QueryRejection>,
) -> Response {
    range_in(state, Some(QueryLanguage::ParQl), &headers, params).await
}

async fn range_in(
    state: AppState,
    pinned: Option<QueryLanguage>,
    headers: &HeaderMap,
    params: Result<Query<RangeQuery>, QueryRejection>,
) -> Response {
    let lang_param = params.as_ref().ok().and_then(|Query(p)| p.lang.as_deref());
    let query_config = &state.inner.config.query;
    let lang = match resolve_query_language(query_config, pinned, lang_param, headers) {
        Ok(lang) => lang,
        Err(e) => {
            return with_query_language(map_error(e), fallback_query_language(query_config, pinned))
        }
    };
    let Query(params) = match params {
        Ok(q) => q,
        Err(e) => {
            let e = parqtel_core::Error::Validation(e.body_text());
            return with_query_language(map_error(e), lang);
        }
    };
    with_query_language(range_query(state, lang, params).await, lang)
}

async fn range_query(state: AppState, lang: QueryLanguage, params: RangeQuery) -> Response {
    tracing::debug!(
        query = %params.query,
        start = params.start,
        end = params.end,
        step = params.step,
        ?lang,
        "query_range received"
    );

    if !params.start.is_finite() || !params.end.is_finite() {
        return map_error(parqtel_core::Error::Validation(
            "start and end must be finite timestamps".into(),
        ));
    }
    let start_ns = (params.start * 1_000_000_000.0) as i64;
    let end_ns = (params.end * 1_000_000_000.0) as i64;

    let requested_step_ns = match parse_step_duration(&params.step) {
        Ok(d) => d,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": "Invalid step duration"})),
            )
                .into_response()
        }
    };
    // An invalid range or step stays as it is, to be rejected below.
    let align = params.preaggregated && start_ns <= end_ns && requested_step_ns > 0;
    let (start_ns, end_ns, requested_step_ns, aligned_warning) = if align {
        on_boundaries(start_ns, end_ns, requested_step_ns)
    } else {
        (start_ns, end_ns, requested_step_ns, None)
    };
    // One bound for both engines, applied before either starts work.
    let (step_ns, step_warning) = match effective_step(
        start_ns,
        end_ns,
        requested_step_ns,
        state.inner.config.query.max_samples_per_series,
    ) {
        Ok(v) => v,
        Err(e) => return map_error(e),
    };
    // A widened step (query.max_samples_per_series) can leave the boundaries.
    let step_warning = [aligned_warning, step_warning]
        .into_iter()
        .flatten()
        .reduce(|a, b| format!("{a}; {b}"));

    // Composed queries via the AST evaluator — attempted FIRST,
    // before the legacy parse_query() (which rejects nested braced range
    // selectors like sum(rate(x{a="b"}[5m])) with "Selector missing closing
    // brace" even though the AST parser accepts them).
    //
    // The legacy engine reads raw blocks only. A simple query that starts past raw
    // retention (or spans over 30 days) runs on the AST engine, which also reads
    // the rollup tiers; inside raw retention it keeps legacy semantics.
    let cfg = &state.inner.config;
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
    let retention_ns = (cfg.storage.retention_days as i64).saturating_mul(86_400_000_000_000);
    let beyond_legacy = end_ns - start_ns > 30 * 86_400_000_000_000
        || (cfg.rollup.enabled && start_ns < now_ns.saturating_sub(retention_ns));
    let strict_expr = match lang {
        QueryLanguage::PromQl => match parqtel_query::parser::parse_expr_experimental_ctx(
            &params.query,
            lang,
            (start_ns, end_ns, requested_step_ns),
            state.inner.config.query.experimental_functions,
        ) {
            Ok(e) => Some(e),
            Err(e) => return map_error(e),
        },
        QueryLanguage::ParQl => None,
    };
    let needs_ast = match &strict_expr {
        Some(e) => parqtel_query::needs_ast_expr(e, lang),
        None => parqtel_query::needs_ast_in(&params.query, lang),
    };
    let ast = if needs_ast || beyond_legacy {
        match strict_expr.map_or_else(
            || {
                parqtel_query::parser::parse_expr_ctx(
                    &params.query,
                    lang,
                    (start_ns, end_ns, requested_step_ns),
                )
            },
            Ok,
        ) {
            Ok(e) => Some(e),
            Err(e) if needs_ast => return map_error(e),
            Err(_) => None,
        }
    } else {
        None
    };
    if let Some(expr) = ast {
        let query_start = std::time::Instant::now();
        let execution = state.inner.query_executor.execute_ast_requested(
            &expr,
            start_ns,
            end_ns,
            Some(step_ns),
            Some(requested_step_ns),
        );
        let result = if params.preaggregated {
            parqtel_core::storage::scanner::with_step_cache(execution).await
        } else {
            execution.await
        };
        state
            .inner
            .metrics
            .queries_executed
            .fetch_add(1, Ordering::Relaxed);
        if let Ok(mut hist) = state.inner.metrics.query_duration_ms.lock() {
            hist.record(query_start.elapsed().as_millis() as f64);
        }
        match result {
            Ok(result) => return render_range_result(result, step_warning, params.explain),
            Err(e) => {
                state
                    .inner
                    .metrics
                    .query_errors
                    .fetch_add(1, Ordering::Relaxed);
                return map_error(e);
            }
        }
    }

    let (
        metric_name,
        matchers,
        aggregation,
        quantile,
        topk_n,
        group_by,
        group_without,
        label_replace,
        scalar_param,
        clamp,
        range_ns,
    ) = match parse_query(&params.query) {
        Ok(res) => res,
        Err(e) => return map_error(e),
    };

    let plan = match QueryPlan::new_full(
        metric_name,
        matchers,
        start_ns,
        end_ns,
        Some(step_ns),
        state.inner.config.query.max_series,
        state.inner.config.query.max_samples_per_series,
        aggregation.or(Some(AggregationOp::Avg)),
        quantile,
        topk_n,
        group_by,
        group_without,
        label_replace,
        scalar_param,
        clamp,
        range_ns,
    ) {
        Ok(p) => p,
        Err(e) => return map_error(e),
    };

    let query_start = std::time::Instant::now();
    let result = state.inner.query_executor.execute(plan).await;
    state
        .inner
        .metrics
        .queries_executed
        .fetch_add(1, Ordering::Relaxed);
    if let Ok(mut hist) = state.inner.metrics.query_duration_ms.lock() {
        hist.record(query_start.elapsed().as_millis() as f64);
    }
    match result {
        Ok(result) => render_range_result(result, step_warning, params.explain),
        Err(e) => {
            state
                .inner
                .metrics
                .query_errors
                .fetch_add(1, Ordering::Relaxed);
            map_error(e)
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use parqtel_core::LabelSet;
    use parqtel_query::models::{QueryResult, Sample, TimeSeries};

    fn result_of(value: f64) -> QueryResult {
        QueryResult {
            series: vec![TimeSeries {
                labels: LabelSet::default(),
                samples: vec![Sample {
                    timestamp_ns: 1_500_000_000,
                    value,
                }],
            }],
            execution_time: std::time::Duration::ZERO,
            points_scanned: 0,
            total_series_count: 1,
            volume_summary: vec![],
            scanned_blocks: 0,
            truncated_blocks: 0,
            warnings: vec![],
        }
    }

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn scalar_result_is_one_pair_with_nan_as_string() {
        let v = body_json(render_scalar_result(result_of(f64::NAN))).await;
        assert_eq!(v["data"]["resultType"], "scalar");
        assert_eq!(v["data"]["result"], json!([1.5, "NaN"]));
        let v = body_json(render_scalar_result(result_of(21.5))).await;
        assert_eq!(v["data"]["result"], json!([1.5, "21.5"]));
    }

    /// Parser-level only: `parse_expr_experimental_ctx` rejects an experimental function and an
    /// `anchored` modifier when the flag is off, and accepts them when on. It does not cover the
    /// handlers' wiring; the router tests in `crate::tests` do that.
    #[test]
    fn parse_ctx_gates_experimental_by_flag() {
        use parqtel_query::parser::parse_expr_experimental_ctx;
        let window = (1_500_000_000, 1_500_000_000, 0);
        let parse =
            |q: &str, on: bool| parse_expr_experimental_ctx(q, QueryLanguage::PromQl, window, on);
        assert!(parse("info(up)", false).is_err());
        assert!(parse("info(up)", true).is_ok());
        assert!(parse("rate(up[5m] anchored)", false).is_err());
        assert!(parse("rate(up[5m] anchored)", true).is_ok());
    }

    /// Pins `prom_value` to `jsonutil.MarshalFloat` (the HTTP API's sample encoder, web/api/v1
    /// json_codec.go): `+Inf`/`-Inf`/`NaN` for the specials, the `e` form with a signed two-digit
    /// exponent outside `[1e-6, 1e21)`, and fixed-point otherwise. Rust's `to_string` alone differs
    /// (it prints `inf` and never switches to the exponent form).
    #[test]
    fn sample_values_render_as_prometheus_does() {
        assert_eq!(prom_value(f64::INFINITY), "+Inf");
        assert_eq!(prom_value(f64::NEG_INFINITY), "-Inf");
        assert_eq!(prom_value(f64::NAN), "NaN");
        assert_eq!(prom_value(1.5), "1.5");
        // Go's MarshalFloat switches to exponent form outside [1e-6, 1e21).
        assert_eq!(prom_value(1e21), "1e+21");
        assert_eq!(prom_value(1.5e-7), "1.5e-07");
        assert_eq!(prom_value(0.0), "0");
        assert_eq!(prom_value(-0.0), "-0");
        assert_eq!(prom_value(123456.0), "123456");
        assert_eq!(prom_value(123.456), "123.456");
    }

    #[test]
    fn scalar_exprs_follow_the_go_scalar_rule() {
        let is = |q: &str| {
            is_scalar_expr(&parqtel_query::parser::parse_expr_in(q, QueryLanguage::PromQl).unwrap())
        };
        // Every Go ReturnType: ValueTypeScalar function (functions.go).
        for q in [
            "time()",
            "pi()",
            "scalar(up)",
            "step()",
            "range()",
            "start()",
            "end()",
            "max_of(1, 2)",
            "min_of(1, 2)",
        ] {
            assert!(is(q), "{q}");
        }
        // Literals, unary and binary over scalars, and parentheses (parse.go, value.go).
        for q in ["1", "-1", "1 + 1", "scalar(up) + 1", "pi() * 2", "(time())"] {
            assert!(is(q), "{q}");
        }
        assert!(!is("vector(1)"));
        assert!(!is("up"));
    }

    #[test]
    fn preaggregated_range_moves_onto_five_minute_boundaries() {
        const S: i64 = 1_000_000_000;
        let (start, end, step, note) = super::on_boundaries(301 * S, 1_199 * S, 301 * S);
        assert_eq!((start, end, step), (300 * S, 900 * S, 600 * S));
        assert!(note.is_some());
        let (start, end, step, _) = super::on_boundaries(-S, 600 * S, 300 * S);
        assert_eq!((start, end, step), (-300 * S, 600 * S, 300 * S));
        assert_eq!(super::on_boundaries(0, 600 * S, 300 * S).3, None);
    }
}
