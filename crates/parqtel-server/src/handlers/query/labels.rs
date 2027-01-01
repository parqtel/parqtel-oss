//! Metric name, label name and label value listing endpoints.

use super::common::PrometheusResponse;
use crate::state::AppState;
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

/// Handler for GET /api/v1/label/__name__/values.
/// Parses the Prometheus `match[]`, `start` and `end` parameters from the raw query and form-body pairs
/// (repeated keys kept). A malformed time is a `bad_data` error, as Prometheus rejects it; missing times
/// default to the full range `[0, now]`.
pub(super) fn parse_match_params(
    pairs: &[(String, String)],
) -> Result<(Vec<String>, i64, i64), String> {
    let matchers: Vec<String> = pairs
        .iter()
        .filter(|(k, _)| k == "match[]")
        .map(|(_, v)| v.clone())
        .collect();
    let find = |key: &str| {
        pairs
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let time = |key: &str| -> Result<Option<i64>, String> {
        match find(key) {
            None => Ok(None),
            Some(v) => v
                .parse::<f64>()
                .map(|secs| Some((secs * 1e9) as i64))
                .map_err(|_| format!("invalid parameter {key}: {v}")),
        }
    };
    let now_ns = (chrono::Utc::now().timestamp() as f64 * 1e9) as i64;
    let start_ns = time("start")?.unwrap_or(0);
    let end_ns = time("end")?.unwrap_or(now_ns);
    Ok((matchers, start_ns, end_ns))
}
/// Prometheus metadata type for a stored metric kind (api.go `metricMetadata` reads the target's
/// `ListMetadata`; Parqtel stores only the kind, so help and unit stay empty).
fn prometheus_type(kind: &str) -> &'static str {
    match kind {
        "Gauge" => "gauge",
        "Sum" => "counter",
        "Histogram" | "ExponentialHistogram" => "histogram",
        "Summary" => "summary",
        _ => "unknown",
    }
}

/// `GET|POST /api/v1/metadata`: metric name → `[{type, help, unit}]` (api.go `metricMetadata`).
pub async fn metric_metadata(
    State(state): State<AppState>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    let pairs: Vec<(String, String)> = form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let find = |key: &str| {
        pairs
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let bad = |msg: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "errorType": "bad_data", "error": msg})),
        )
            .into_response()
    };
    let limit = match find("limit") {
        None => None,
        Some(v) => match v.parse::<i64>() {
            Ok(n) => Some(n),
            Err(_) => return bad("limit must be a number".into()),
        },
    };
    // Each name has one stored kind, so the per-name cap never removes an entry; only validate.
    if let Some(v) = find("limit_per_metric") {
        if v.parse::<i64>().is_err() {
            return bad("limit_per_metric must be a number".into());
        }
    }
    let metric = find("metric").unwrap_or_default();
    let kinds = match state.inner.query_executor.list_metric_kinds().await {
        Ok(kinds) => kinds,
        Err(e) => return super::common::map_error(e),
    };
    let mut names: Vec<&String> = kinds
        .keys()
        .filter(|n| metric.is_empty() || *n == &metric)
        .collect();
    names.sort();
    // api.go caps entries per name only when limit_per_metric > 0; each name has one stored kind.
    let mut data = serde_json::Map::new();
    for name in names {
        if matches!(limit, Some(l) if l >= 0 && data.len() as i64 >= l) {
            break;
        }
        let kind = kinds.get(name).map(String::as_str).unwrap_or("");
        data.insert(
            name.clone(),
            json!([{"type": prometheus_type(kind), "help": "", "unit": ""}]),
        );
    }
    Json(json!({"status": "success", "data": data})).into_response()
}

pub async fn list_metric_names(
    State(state): State<AppState>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    // `match[]` on the __name__ route (Grafana's metric browser) lists the metric names the selectors
    // match: the `__name__` values of the matched series, via the same path as label/:name/values.
    let pairs: Vec<(String, String)> = form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let (matchers, start_ns, end_ns) = match parse_match_params(&pairs) {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "errorType": "bad_data", "error": e})),
            )
                .into_response()
        }
    };
    if !matchers.is_empty() {
        let mut names = std::collections::BTreeSet::new();
        for m in &matchers {
            match matching_series_labels(&state, m, start_ns, end_ns).await {
                Ok(series) => {
                    for labels in series {
                        if let Some(n) = labels.get("__name__") {
                            names.insert(n.to_string());
                        }
                    }
                }
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"status": "error", "errorType": "bad_data", "error": e})),
                    )
                        .into_response()
                }
            }
        }
        return (
            StatusCode::OK,
            Json(PrometheusResponse {
                status: "success".into(),
                data: names.into_iter().collect::<Vec<_>>(),
                warnings: Vec::new(),
            }),
        )
            .into_response();
    }
    // Sorted, as Prometheus lists them; the store's set has no order.
    let mut names: Vec<String> = state
        .inner
        .query_executor
        .list_metrics()
        .await
        .into_iter()
        .collect();
    names.sort();
    (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: names,
            warnings: Vec::new(),
        }),
    )
        .into_response()
}

/// Handler for GET /api/v1/labels.
///
/// `signal=metrics|logs` lists that signal's names in `[start, end]` only.
/// Without it the response is every indexed name of both, as before.
pub async fn list_label_names(
    State(state): State<AppState>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    let pairs: Vec<(String, String)> = form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let bad = |msg: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "errorType": "bad_data", "error": msg})),
        )
            .into_response()
    };
    let signal = match pairs.iter().rev().find(|(k, _)| k == "signal") {
        None => None,
        Some((_, v)) if v == "metrics" => Some(parqtel_core::SignalType::Metrics),
        Some((_, v)) if v == "logs" => Some(parqtel_core::SignalType::Logs),
        Some((_, v)) => return bad(format!("invalid signal: {v}")),
    };
    let executor = &state.inner.query_executor;
    let names: Vec<String> = match signal {
        None => executor.list_labels(None).await.into_iter().collect(),
        Some(signal) => match parse_match_params(&pairs) {
            Ok((_, start_ns, end_ns)) => executor
                .label_names_in(signal, start_ns, end_ns)
                .await
                .into_iter()
                .collect(),
            Err(e) => return bad(e),
        },
    };
    (
        StatusCode::OK,
        Json(PrometheusResponse {
            status: "success".into(),
            data: names,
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
pub async fn list_label_values(
    State(state): State<AppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    // One parsing path, as `series`: every parameter comes from the raw pairs, so repeated keys are kept.
    let pairs: Vec<(String, String)> = form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let find = |key: &str| {
        pairs
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let limit = match find("limit") {
        None => None,
        Some(v) => match v.parse::<usize>() {
            Ok(n) => Some(n),
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"status": "error", "errorType": "bad_data", "error": format!("invalid limit: {v}")})),
                )
                    .into_response()
            }
        },
    };
    let (matchers, start_ns, end_ns) = match parse_match_params(&pairs) {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "errorType": "bad_data", "error": e})),
            )
                .into_response()
        }
    };
    let match_prefix = find("match");
    if !matchers.is_empty() {
        let mut values = std::collections::BTreeSet::new();
        for m in &matchers {
            match matching_series_labels(&state, m, start_ns, end_ns).await {
                Ok(series) => {
                    for labels in series {
                        if let Some(v) = labels.get(&name) {
                            values.insert(v.to_string());
                        }
                    }
                }
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"status": "error", "errorType": "bad_data", "error": e})),
                    )
                        .into_response()
                }
            }
        }
        return (
            StatusCode::OK,
            Json(PrometheusResponse {
                status: "success".into(),
                data: values.into_iter().collect::<Vec<_>>(),
                warnings: Vec::new(),
            }),
        )
            .into_response();
    }
    // Full listing unless the caller explicitly bounds it.
    let values: Vec<String> = match limit {
        Some(limit) => {
            state
                .inner
                .query_executor
                .recent_label_values(&name, match_prefix.as_deref(), limit, 5)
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

/// Most metrics one unbounded `match[]` may resolve to; each runs its own scan.
const MAX_SERIES_METRICS: usize = 1000;

/// Refuses an unbounded `match[]` that resolves to more metrics than `cap`: each metric runs its own
/// scan, so the request must be narrowed with a `__name__` matcher instead.
pub(super) fn check_metric_cap(n: usize, cap: usize) -> Result<(), String> {
    if n > cap {
        return Err(format!(
            "selects {n} metrics, over the limit of {cap}; add a __name__ matcher"
        ));
    }
    Ok(())
}

/// Series that have a sample in `[start_ns, end_ns]` and match `selector`, as label sets.
/// The selector must parse as a bare vector selector (Prometheus parseMatchersParam rejects anything
/// else), and the query is built from the parsed selector, never spliced from text.
///
/// `__name__` handling: the engine drops a series' name unless the selector fixes it, and two metrics
/// that differ only by name would collide. So the metric names the selector can match are resolved
/// first (a fixed name, or every known metric accepted by its `__name__` matchers), and
/// `last_over_time(name{other matchers}[w])` runs once per name, which keeps that name.
/// A series with only stale markers in the window is dropped (see `stale_only_series_has_no_range_window`).
pub(super) async fn matching_series_labels(
    state: &AppState,
    selector: &str,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<parqtel_core::LabelSet>, String> {
    use parqtel_query::ast::{CallExpr, Expr, RangeExpr};
    let parsed =
        parqtel_query::parser::parse_expr_in(selector, parqtel_query::lang::QueryLanguage::PromQl)
            .map_err(|e| e.to_string())?;
    let Expr::Selector(sel) = parsed else {
        return Err(format!("match[] must be a vector selector: {selector}"));
    };
    // Candidate metric names: the fixed name, or every metric the __name__ matchers accept.
    let names: Vec<String> = match &sel.metric_name {
        Some(n) => vec![n.clone()],
        None => {
            let mut all: Vec<String> = state
                .inner
                .query_executor
                .list_metrics()
                .await
                .into_iter()
                .filter(|m| {
                    sel.matchers
                        .iter()
                        .filter(|lm| lm.name == "__name__")
                        .all(|lm| lm.matches(Some(m)))
                })
                .collect();
            all.sort();
            // Each name runs its own scan, so an unbounded selector over a large store is capped
            // (Prometheus bounds series queries the same way); narrow the selector to proceed.
            check_metric_cap(all.len(), MAX_SERIES_METRICS)
                .map_err(|e| format!("match[] {selector}: {e}"))?;
            all
        }
    };
    // The engine's range is left-open (start, end]; Prometheus includes a sample at exactly `start`,
    // so the window is widened by 1 ms to include it.
    let window_ns = end_ns.saturating_sub(start_ns).max(1_000_000) + 1_000_000;
    let mut out = Vec::new();
    for name in names {
        // The remaining matchers apply per metric; the __name__ ones were resolved above.
        let mut per_metric = sel.clone();
        per_metric.metric_name = Some(name);
        per_metric.matchers.retain(|lm| lm.name != "__name__");
        let expr = Expr::Call(CallExpr {
            name: "last_over_time".into(),
            args: vec![Expr::Range(RangeExpr {
                expr: Box::new(Expr::Selector(per_metric)),
                range_ns: parqtel_query::ast::Dur::resolved(window_ns),
                step_ns: None,
                subquery_omitted: false,
                offset_ns: parqtel_query::ast::Dur::resolved(0),
                at_ns: None,
                modifier: None,
            })],
        });
        let result = state
            .inner
            .query_executor
            .execute_ast(&expr, end_ns, end_ns, None)
            .await
            .map_err(|e| e.to_string())?;
        out.extend(result.series.into_iter().map(|ts| ts.labels));
    }
    Ok(out)
}

/// Handler for GET and POST /api/v1/series (Prometheus `series`, web/api/v1/api.go:1599). Returns the
/// label set of every series matching any `match[]` selector with a sample in `[start, end]`.
/// Parameters come from the URL query and, for POST, the `application/x-www-form-urlencoded` body
/// (Grafana sends the form body). Repeated `match[]` values are all read.
pub async fn series(
    State(state): State<AppState>,
    method: axum::http::Method,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
    body: axum::body::Bytes,
) -> Response {
    let bad = |msg: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "errorType": "bad_data", "error": msg})),
        )
            .into_response()
    };
    let mut pairs: Vec<(String, String)> =
        form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
    if method == axum::http::Method::POST {
        pairs.extend(form_urlencoded::parse(&body).map(|(k, v)| (k.into_owned(), v.into_owned())));
    }
    let (matchers, start_ns, end_ns) = match parse_match_params(&pairs) {
        Ok(p) => p,
        Err(e) => return bad(e),
    };
    if matchers.is_empty() {
        return bad("no match[] parameter provided".into());
    }
    let find = |key: &str| {
        pairs
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let limit = match find("limit") {
        None => None,
        Some(v) => match v.parse::<usize>() {
            Ok(n) => Some(n),
            Err(_) => return bad(format!("invalid limit: {v}")),
        },
    };
    // One label map per distinct series; BTreeSet dedupes series matched by several selectors.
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
            Err(e) => return bad(e),
        }
    }
    let limit = limit.filter(|&l| l > 0).unwrap_or(usize::MAX);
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

#[cfg(test)]
mod cap_tests {
    use super::check_metric_cap;

    #[test]
    fn metric_cap_refuses_only_above_the_limit() {
        assert!(
            check_metric_cap(2, 1).is_err(),
            "two metrics over a cap of one"
        );
        assert!(check_metric_cap(1, 1).is_ok(), "exactly the cap is allowed");
        assert!(check_metric_cap(0, 1).is_ok());
    }
}
