//! `GET /api/v1/query_exemplars`, the Prometheus exemplar API.

use super::common::map_error;
use crate::state::AppState;
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use parqtel_query::matcher::evaluate_matchers;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

#[derive(Debug, Deserialize)]
pub struct ExemplarQuery {
    pub query: String,
    pub start: f64,
    pub end: f64,
}

/// One series' labels and its exemplars.
type Entry = (Map<String, Value>, Vec<Value>);

/// Exemplars of every series the query's selectors match, within `[start, end]`.
pub async fn query_exemplars(
    State(state): State<AppState>,
    Query(params): Query<ExemplarQuery>,
) -> Response {
    let expr = match parqtel_query::parser::parse_expr(&params.query) {
        Ok(expr) => expr,
        Err(e) => return map_error(e),
    };
    let Some(store) = state.inner.ingestion_service.exemplars() else {
        return (
            StatusCode::OK,
            Json(json!({
                "status": "success",
                "data": [],
                "warnings": ["this node keeps no exemplars: ask an ingest node with ingest.max_exemplars > 0"],
            })),
        )
            .into_response();
    };
    let (start_ns, end_ns) = ((params.start * 1e9) as i64, (params.end * 1e9) as i64);
    let selectors = expr.selectors();
    let found = store.select(|e| {
        (start_ns..=end_ns).contains(&e.timestamp_ns)
            && selectors.iter().any(|s| {
                s.metric_name.as_ref().is_none_or(|n| *n == e.metric)
                    && evaluate_matchers(&s.matchers, &e.series, &e.metric)
            })
    });

    // Keyed by metric and label set; the value is the response entry.
    let mut series: BTreeMap<(String, String), Entry> = BTreeMap::new();
    for e in found {
        let entry = series
            .entry((e.metric.clone(), e.series.json_str().to_string()))
            .or_insert_with(|| {
                let mut labels: Map<String, Value> = e
                    .series
                    .iter()
                    .map(|(k, v)| (k.to_string(), json!(v)))
                    .collect();
                labels.insert("__name__".into(), json!(e.metric));
                (labels, Vec::new())
            });
        entry.1.push(json!({
            "labels": e.labels,
            "value": e.value.to_string(),
            "timestamp": e.timestamp_ns as f64 / 1e9,
        }));
    }
    let data: Vec<Value> = series
        .into_values()
        .map(|(labels, exemplars)| json!({ "seriesLabels": labels, "exemplars": exemplars }))
        .collect();
    Json(json!({ "status": "success", "data": data })).into_response()
}
