//! Prometheus response envelope and shared query-parameter parsing.

use axum::{
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parqtel_core::config::{QueryConfig, QueryLanguageSetting};
use parqtel_query::lang::QueryLanguage;
use serde::Serialize;
use serde_json::json;

#[derive(Serialize)]
pub struct PrometheusResponse<T> {
    pub status: String,
    pub data: T,
    /// Prometheus-style warnings. Omitted when empty so successful responses
    /// keep their existing JSON shape.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Warning text for a truncated scan. `scanned` blocks ran; `truncated` were
/// dropped by `query.max_scan_blocks`.
pub(crate) fn truncation_warnings(scanned_blocks: usize, truncated_blocks: usize) -> Vec<String> {
    if truncated_blocks == 0 {
        return Vec::new();
    }
    vec![format!(
        "scan truncated to {} of {} blocks",
        scanned_blocks,
        scanned_blocks + truncated_blocks
    )]
}

/// Adds `data.explain` to a response body when asked for: the work the query
/// did, in counts and times, never values.
pub(super) fn add_explain(data: &mut serde_json::Value, explain: bool) {
    if explain {
        data["explain"] = json!(parqtel_core::storage::scanner::query_cost().unwrap_or_default());
    }
}

/// The step a range query runs at, plus a warning when it was widened to keep
/// the response within `query.max_samples_per_series` points per series.
pub(super) fn effective_step(
    start_ns: i64,
    end_ns: i64,
    requested_ns: i64,
    max_points: usize,
) -> parqtel_core::Result<(i64, Option<String>)> {
    let mut step = parqtel_query::bounded_step(start_ns, end_ns, requested_ns, max_points)?;
    // A step longer than the range evaluates `start` only: keep it past the inclusive end.
    if requested_ns > end_ns - start_ns {
        step = (end_ns - start_ns) + 1;
    }
    let warning = (step != requested_ns).then(|| {
        format!(
            "step widened from {}s to {}s to stay within {max_points} points per series",
            requested_ns as f64 / 1e9,
            step as f64 / 1e9,
        )
    });
    Ok((step, warning))
}

/// Marks a response whose scan dropped blocks. Absent when nothing was
/// truncated, so untruncated responses are byte-identical to before.
pub(crate) fn with_truncation_header(response: Response, truncated_blocks: usize) -> Response {
    if truncated_blocks == 0 {
        return response;
    }
    let mut response = response;
    response
        .headers_mut()
        .insert("x-parqtel-truncated", HeaderValue::from_static("true"));
    response
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PrometheusData {
    pub result_type: String,
    pub result: Vec<PrometheusResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_series_count: Option<usize>,
    pub volume_summary: Vec<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explain: Option<serde_json::Value>,
}

/// Envelope for resultType=scalar: `result` is one `[timestamp, "value"]` pair.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PrometheusScalarData {
    pub result_type: &'static str,
    pub result: (f64, String),
}

#[derive(Serialize)]
pub struct PrometheusResult {
    pub metric: serde_json::Value,
    /// Instant-vector sample: `[timestamp, "value"]` — the Prometheus API
    /// shape for resultType=vector. Present when the series carries exactly
    /// one sample (instant queries).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<(f64, String)>,
    /// Matrix sample list — the Prometheus API shape for resultType=matrix
    /// (range queries). Also populated for instant results so the embedded
    /// UI (which charts `values` from either query kind) keeps working.
    pub values: Vec<(f64, String)>,
}

pub(crate) fn map_error(e: parqtel_core::Error) -> Response {
    let status = match &e {
        parqtel_core::Error::Validation(_) => StatusCode::BAD_REQUEST,
        parqtel_core::Error::InvalidOtlp(_) => StatusCode::BAD_REQUEST,
        parqtel_core::Error::SourceChanged(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };

    (
        status,
        Json(json!({
            "status": "error",
            "errorType": "bad_data",
            "error": e.to_string()
        })),
    )
        .into_response()
}

/// Parse a `step` query parameter per the Prometheus HTTP API: a duration
/// string (e.g. `1m`, `30s`, `1h30m`) or a float number of seconds
/// (e.g. `15`, `0.5`). Grafana's Prometheus datasource sends plain float
/// seconds for range panels, so rejecting them breaks every Grafana range
/// query. Rejects non-positive values: the range evaluator advances sample
/// timestamps with `ts += step_ns`, so `0` would loop forever.
pub(super) fn parse_step_duration(s: &str) -> Result<i64, ()> {
    let s = s.trim();
    if s.is_empty() {
        return Err(());
    }
    // Float seconds first (spec: "duration format or float seconds").
    if let Ok(secs) = s.parse::<f64>() {
        let ns = (secs * 1_000_000_000.0) as i64;
        if secs.is_finite() && ns > 0 {
            return Ok(ns);
        }
        return Err(());
    }
    // Duration units — parse_duration itself accepts negative values
    // (e.g. "-1m"), which would loop the range evaluator forever.
    match parse_duration(s) {
        Ok(ns) if ns > 0 => Ok(ns),
        _ => Err(()),
    }
}

fn parse_duration(s: &str) -> Result<i64, ()> {
    if s.is_empty() {
        return Err(());
    }
    let val: f64 = s[..s.len() - 1].parse().map_err(|_| ())?;
    let unit = &s[s.len() - 1..];
    let multiplier: i64 = match unit {
        "s" => 1_000_000_000,
        "m" => 60 * 1_000_000_000,
        "h" => 3600 * 1_000_000_000,
        "d" => 24 * 3600 * 1_000_000_000,
        _ => return Err(()),
    };
    Ok((val * multiplier as f64) as i64)
}

/// Request and response header naming the query language (`promql` or `parql`).
const QUERY_LANGUAGE_HEADER: &str = "x-parqtel-query-language";

fn language_name(lang: QueryLanguage) -> &'static str {
    match lang {
        QueryLanguage::PromQl => "promql",
        QueryLanguage::ParQl => "parql",
    }
}

/// Server default language from `[query] language`.
pub(super) fn default_query_language(query: &QueryConfig) -> QueryLanguage {
    match query.language {
        QueryLanguageSetting::Parql => QueryLanguage::ParQl,
        QueryLanguageSetting::Promql => QueryLanguage::PromQl,
    }
}

/// Effective language. With overrides disabled, the server default applies and request
/// params, headers and route pins are ignored. With overrides enabled, the `lang` param
/// or header picks the language, falling back to the route pin, then the server default.
/// A param and header that name different languages are rejected.
pub(super) fn resolve_query_language(
    query: &QueryConfig,
    pinned: Option<QueryLanguage>,
    param: Option<&str>,
    headers: &HeaderMap,
) -> parqtel_core::Result<QueryLanguage> {
    if !query.allow_language_override {
        return Ok(default_query_language(query));
    }
    let parse = |raw: &str| match raw {
        "promql" => Ok(QueryLanguage::PromQl),
        "parql" => Ok(QueryLanguage::ParQl),
        other => Err(parqtel_core::Error::Validation(format!(
            "unknown query language {other:?}; use promql or parql"
        ))),
    };
    let header = headers
        .get(QUERY_LANGUAGE_HEADER)
        .map(|v| {
            v.to_str()
                .map_err(|_| {
                    parqtel_core::Error::Validation("query language header must be ASCII".into())
                })
                .and_then(parse)
        })
        .transpose()?;
    let param = param.map(parse).transpose()?;
    if let (Some(p), Some(h)) = (param, header) {
        if p != h {
            return Err(parqtel_core::Error::Validation(format!(
                "conflicting query languages {} and {}; send one",
                language_name(p),
                language_name(h)
            )));
        }
    }
    Ok(param
        .or(header)
        .or(pinned)
        .unwrap_or_else(|| default_query_language(query)))
}

/// Language reported on an error response, when the request's own selection failed.
pub(super) fn fallback_query_language(
    query: &QueryConfig,
    pinned: Option<QueryLanguage>,
) -> QueryLanguage {
    match (query.allow_language_override, pinned) {
        (true, Some(lang)) => lang,
        _ => default_query_language(query),
    }
}

/// Reports the effective language on a response, success or error.
pub(super) fn with_query_language(mut response: Response, lang: QueryLanguage) -> Response {
    response.headers_mut().insert(
        QUERY_LANGUAGE_HEADER,
        HeaderValue::from_static(language_name(lang)),
    );
    response
}

#[cfg(test)]
mod step_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::parse_step_duration;

    #[test]
    fn accepts_float_seconds() {
        assert_eq!(parse_step_duration("60").unwrap(), 60_000_000_000);
        assert_eq!(parse_step_duration("15").unwrap(), 15_000_000_000);
        assert_eq!(parse_step_duration("0.5").unwrap(), 500_000_000);
    }

    #[test]
    fn accepts_duration_units() {
        assert_eq!(parse_step_duration("60s").unwrap(), 60_000_000_000);
        assert_eq!(parse_step_duration("5m").unwrap(), 300_000_000_000);
        assert_eq!(parse_step_duration("1h").unwrap(), 3_600_000_000_000);
        assert_eq!(parse_step_duration("1d").unwrap(), 86_400_000_000_000);
        assert_eq!(parse_step_duration("30m").unwrap(), 1_800_000_000_000);
    }

    #[test]
    fn rejects_invalid_and_dangerous_values() {
        // Zero / negative would make the range evaluator loop forever (ts += step_ns).
        assert!(parse_step_duration("0").is_err());
        assert!(parse_step_duration("-15").is_err());
        assert!(parse_step_duration("-1m").is_err());
        // Garbage and empty.
        assert!(parse_step_duration("").is_err());
        assert!(parse_step_duration("abc").is_err());
        assert!(parse_step_duration("1x").is_err());
        // NaN / Infinity must not reach the evaluator either.
        assert!(parse_step_duration("NaN").is_err());
        assert!(parse_step_duration("inf").is_err());
        // Sub-nanosecond steps that truncate to 0 ns are rejected too.
        assert!(parse_step_duration("1e-12").is_err());
    }

    #[test]
    fn trims_whitespace() {
        assert_eq!(parse_step_duration(" 60s ").unwrap(), 60_000_000_000);
        assert_eq!(parse_step_duration(" 60 ").unwrap(), 60_000_000_000);
    }
}
