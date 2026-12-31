//! Live tool handlers wired to a [`ParqtelClient`].
//!
//! Each `handle_*` function takes the tool params and returns the MCP
//! result payload. They are plain async functions over the client so they
//! are unit-testable without the HTTP server layer; `make_*_handler`
//! constructors adapt them into `ToolHandler` closures for registration.

use serde_json::{json, Value};

use parqtel_mcp_core::error::McpError;

use crate::client::ParqtelClient;

/// Hard cap on returned log records — keeps agent context windows (and
/// MCP server memory) bounded; matches the UI's fetch cap.
pub const MAX_LOG_LIMIT: usize = 2000;

/// Cap on relative `window_secs` — 30 days.
pub const MAX_WINDOW_SECS: u64 = 30 * 24 * 3600;

/// Server-side ingest-rates wheel is 900 one-second buckets.
pub const MAX_HISTORY_SECS: usize = 900;

// ── param extraction helpers ────────────────────────────────────────────

fn p_str<'a>(params: &'a Value, key: &str) -> Option<&'a str> {
    params.get(key).and_then(|v| v.as_str())
}

/// Numeric param as f64; errors on wrong types instead of silently
/// ignoring them (bad types from an agent are a request problem).
fn p_f64(params: &Value, key: &str) -> Result<Option<f64>, McpError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_f64()
            .map(Some)
            .ok_or_else(|| McpError::InvalidRequest(format!("'{key}' must be a number"))),
    }
}

fn p_u64(params: &Value, key: &str) -> Result<Option<u64>, McpError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| {
            McpError::InvalidRequest(format!("'{key}' must be a non-negative integer"))
        }),
    }
}

fn p_usize(params: &Value, key: &str) -> Result<Option<usize>, McpError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().map(|u| Some(u as usize)).ok_or_else(|| {
            McpError::InvalidRequest(format!("'{key}' must be a non-negative integer"))
        }),
    }
}

/// Resolve the range bounds from `start`/`end` (epoch seconds) or their
/// legacy `start_ns`/`end_ns` (nanoseconds) aliases.
fn resolve_bounds(params: &Value) -> Result<Option<(f64, f64)>, McpError> {
    let start = p_f64(params, "start")?;
    let end = p_f64(params, "end")?;
    if start.is_some() || end.is_some() {
        return Ok(Some((
            start.ok_or_else(|| too_partial("start"))?,
            end.ok_or_else(|| too_partial("end"))?,
        )));
    }
    let start_ns = p_f64(params, "start_ns")?;
    let end_ns = p_f64(params, "end_ns")?;
    if start_ns.is_some() || end_ns.is_some() {
        return Ok(Some((
            start_ns.ok_or_else(|| too_partial("start_ns"))? / 1e9,
            end_ns.ok_or_else(|| too_partial("end_ns"))? / 1e9,
        )));
    }
    Ok(None)
}

fn too_partial(name: &str) -> McpError {
    McpError::InvalidRequest(format!("provide both '{name}' and its pair, or neither"))
}

pub(crate) fn now_secs() -> f64 {
    chrono::Utc::now().timestamp() as f64
}

// ── query_metrics ───────────────────────────────────────────────────────

/// Query metrics: instant (query only), explicit range (start+end) or
/// trailing window (window_secs). Range results carry the per-bucket
/// `volumeSummary` and `totalSeriesCount` provided by the server.
pub async fn handle_query_metrics(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let query = p_str(params, "query")
        .map(str::trim)
        .filter(|q| !q.is_empty())
        .ok_or_else(|| McpError::InvalidRequest("'query' is required (PromQL expression)".into()))?
        .to_string();
    let step = p_u64(params, "step_secs")?.map(|s| s.max(1));

    if let Some((start, end)) = resolve_bounds(params)? {
        if end < start {
            return Err(McpError::InvalidRequest("'end' must be >= 'start'".into()));
        }
        let step = step.unwrap_or(60);
        let out = client.query_range(&query, start, end, step).await?;
        return Ok(json!({
            "mode": "range",
            "query": query,
            "start": start,
            "end": end,
            "step_secs": step,
            "data": out.get("data").cloned().unwrap_or(Value::Null),
        }));
    }

    if let Some(window) = p_u64(params, "window_secs")? {
        if window == 0 {
            return Err(McpError::InvalidRequest(
                "'window_secs' must be >= 1".into(),
            ));
        }
        if window > MAX_WINDOW_SECS {
            return Err(McpError::InvalidRequest(format!(
                "'window_secs' must be <= {MAX_WINDOW_SECS} (30 days)"
            )));
        }
        let step = step.unwrap_or(60);
        let now = now_secs();
        let start = now - window as f64;
        let out = client.query_range(&query, start, now, step).await?;
        return Ok(json!({
            "mode": "range",
            "query": query,
            "window_secs": window,
            "start": start,
            "end": now,
            "step_secs": step,
            "data": out.get("data").cloned().unwrap_or(Value::Null),
        }));
    }

    let out = client.query_instant(&query).await?;
    Ok(json!({
        "mode": "instant",
        "query": query,
        "data": out.get("data").cloned().unwrap_or(Value::Null),
    }))
}

// ── query_metrics_labels ────────────────────────────────────────────────

/// List all label names, or the indexed values of one label.
pub async fn handle_query_metrics_labels(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    match p_str(params, "label") {
        Some(name) => {
            let out = client.label_values(name).await?;
            Ok(json!({
                "label": name,
                "data": out.get("data").cloned().unwrap_or(Value::Null),
            }))
        }
        None => {
            let out = client.labels().await?;
            Ok(json!({
                "data": out.get("data").cloned().unwrap_or(Value::Null),
            }))
        }
    }
}

// ── query_logs ──────────────────────────────────────────────────────────

/// Search logs: default last hour, newest first, capped at
/// [`MAX_LOG_LIMIT`] records.
pub async fn handle_query_logs(client: &ParqtelClient, params: &Value) -> Result<Value, McpError> {
    let query = p_str(params, "query").unwrap_or("{}");
    let now = now_secs();
    let start = p_f64(params, "start")?.unwrap_or(now - 3600.0);
    let end = p_f64(params, "end")?.unwrap_or(now);
    if end < start {
        return Err(McpError::InvalidRequest("'end' must be >= 'start'".into()));
    }
    let limit = p_usize(params, "limit")?.unwrap_or(100).min(MAX_LOG_LIMIT);
    let order = p_str(params, "order");
    let severity_min = p_str(params, "severity_min");

    let out = client
        .logs(query, start, end, limit, order, severity_min)
        .await?;
    Ok(json!({
        "query": query,
        "start": start,
        "end": end,
        "limit": limit,
        "data": out.get("data").cloned().unwrap_or(Value::Null),
    }))
}

// ── query_traces ────────────────────────────────────────────────────────

/// Span search with ParqtelQL predicates, bounded by `MAX_LOG_LIMIT`.
pub async fn handle_query_traces(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let query = p_str(params, "query").unwrap_or("");
    let now = now_secs();
    let start = p_f64(params, "start")?.unwrap_or(now - 3600.0);
    let end = p_f64(params, "end")?.unwrap_or(now);
    if end < start {
        return Err(McpError::InvalidRequest("'end' must be >= 'start'".into()));
    }
    let limit = p_usize(params, "limit")?.unwrap_or(200).min(MAX_LOG_LIMIT);
    let trace_id = p_str(params, "trace_id");
    let out = client.traces(query, start, end, limit, trace_id).await?;
    Ok(json!({
        "query": query,
        "start": start,
        "end": end,
        "limit": limit,
        "data": out.get("data").cloned().unwrap_or(Value::Null),
    }))
}

// ── get_storage_stats ───────────────────────────────────────────────────

/// Storage/buffer/config snapshot, optionally scoped to a service.
pub async fn handle_get_storage_stats(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let dataset = p_str(params, "dataset");
    let out = client.stats_for(dataset).await?;
    Ok(out.get("data").cloned().unwrap_or(Value::Null))
}

// ── correlate ───────────────────────────────────────────────────────────

/// Cross-signal correlation around one anchor record.
pub async fn handle_correlate(client: &ParqtelClient, params: &Value) -> Result<Value, McpError> {
    let required = |key: &str| {
        p_str(params, key)
            .map(str::to_string)
            .ok_or_else(|| McpError::InvalidRequest(format!("'{key}' is required")))
    };
    let labels = params
        .get("anchor_labels")
        .filter(|v| v.is_object())
        .ok_or_else(|| McpError::InvalidRequest("'anchor_labels' must be an object".into()))?;
    let timestamp = params
        .get("anchor_timestamp_ns")
        .and_then(Value::as_i64)
        .ok_or_else(|| {
            McpError::InvalidRequest("'anchor_timestamp_ns' must be an integer".into())
        })?;
    let window_ns = (p_f64(params, "window_secs")?.unwrap_or(5.0) * 1e9) as i64;
    let limit = p_usize(params, "limit")?.unwrap_or(50).min(2000);
    let out = client
        .correlate(&[
            ("anchor_signal", required("anchor_signal")?),
            ("anchor_timestamp_ns", timestamp.to_string()),
            ("anchor_labels", labels.to_string()),
            ("target_signal", required("target_signal")?),
            ("window_ns", window_ns.to_string()),
            ("limit", limit.to_string()),
        ])
        .await?;
    Ok(out.get("data").cloned().unwrap_or(Value::Null))
}

// ── get_pipelines ───────────────────────────────────────────────────────

/// Recording-rule and pipeline registry status.
pub async fn handle_get_pipelines(
    client: &ParqtelClient,
    _params: &Value,
) -> Result<Value, McpError> {
    let out = client.pipelines().await?;
    Ok(out.get("data").cloned().unwrap_or(Value::Null))
}

// ── ingest_rates ────────────────────────────────────────────────────────

/// Live ingestion rates with the per-second history window clamped to
/// the server's 15-minute wheel.
pub async fn handle_ingest_rates(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let history = p_usize(params, "history_secs")?.map(|h| h.clamp(1, MAX_HISTORY_SECS));
    let out = client.ingest_rates(history).await?;
    Ok(json!({
        "history_secs": history,
        "data": out.get("data").cloned().unwrap_or(Value::Null),
    }))
}

// ── get_alert_history ───────────────────────────────────────────────────

/// True when the alert's labels carry `want` on any of the common
/// service/pod label keys.
fn label_matches(labels: &Value, keys: &[&str], want: &str) -> bool {
    keys.iter()
        .any(|k| labels.get(k).and_then(|v| v.as_str()) == Some(want))
}

/// Alert instances within the lookback window, optionally filtered by
/// service or pod. Alerts are matched on the usual service/pod label keys.
pub async fn handle_get_alert_history(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let service = p_str(params, "service_name");
    let pod = p_str(params, "pod_name");
    let since_hours = p_f64(params, "since_hours")?.unwrap_or(24.0);
    if since_hours < 0.0 {
        return Err(McpError::InvalidRequest(
            "'since_hours' must be >= 0".into(),
        ));
    }
    let cutoff =
        chrono::Utc::now() - chrono::Duration::milliseconds((since_hours * 3600.0 * 1000.0) as i64);

    let out = client.alerts().await?;
    let all = out
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();
    let mut matched = Vec::new();
    for alert in all {
        // started_at is RFC3339; unparseable/missing timestamps are kept
        // only when no lookback filter was requested.
        let started = alert
            .get("started_at")
            .and_then(|v| v.as_str())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&chrono::Utc));
        if let Some(t) = started {
            if t < cutoff {
                continue;
            }
        } else if since_hours > 0.0 {
            continue;
        }
        let labels = alert.get("labels").cloned().unwrap_or(json!({}));
        if let Some(svc) = service {
            if !label_matches(&labels, &["service.name", "service_name", "service"], svc) {
                continue;
            }
        }
        if let Some(pod) = pod {
            if !label_matches(&labels, &["pod", "pod_name", "k8s.pod.name"], pod) {
                continue;
            }
        }
        matched.push(alert);
    }

    Ok(json!({
        "since_hours": since_hours,
        "service_name": service,
        "pod_name": pod,
        "count": matched.len(),
        "alerts": matched,
    }))
}

// ── get_noise_statistics ────────────────────────────────────────────────

/// Per-rule noise statistics derived from the live alert stream: alert
/// counts by state plus noise-score aggregates.
pub async fn handle_get_noise_statistics(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let rule_filter = p_str(params, "rule_id");
    let out = client.alerts().await?;
    let all = out
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();

    // rule_id → (name, total, firing, resolved, score_sum, score_max)
    use std::collections::BTreeMap;
    let mut stats: BTreeMap<String, (String, u64, u64, u64, f64, f32)> = BTreeMap::new();
    for alert in &all {
        let rid = alert
            .get("rule_id")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        if let Some(f) = rule_filter {
            if rid != f {
                continue;
            }
        }
        let name = alert
            .get("rule_name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let state = alert.get("state").and_then(|v| v.as_str()).unwrap_or("");
        let score = alert
            .get("noise_score")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let entry = stats
            .entry(rid.to_string())
            .or_insert((name, 0, 0, 0, 0.0, 0.0));
        entry.1 += 1; // total
        if state.eq_ignore_ascii_case("firing") {
            entry.2 += 1;
        } else if state.eq_ignore_ascii_case("resolved") {
            entry.3 += 1;
        }
        entry.4 += score;
        entry.5 = entry.5.max(score as f32);
    }

    let rules: Vec<Value> = stats
        .into_iter()
        .map(
            |(rid, (name, total, firing, resolved, score_sum, score_max))| {
                json!({
                    "rule_id": rid,
                    "rule_name": name,
                    "total_alerts": total,
                    "firing": firing,
                    "resolved": resolved,
                    "avg_noise_score": if total > 0 { score_sum / total as f64 } else { 0.0 },
                    "max_noise_score": score_max,
                })
            },
        )
        .collect();

    Ok(json!({
        "rule_id": rule_filter,
        "rules": rules,
        "total_alerts_seen": all.len(),
    }))
}

// ── get_topology ────────────────────────────────────────────────────────

/// Observed services (from the service_name label index) plus a storage
/// and buffer snapshot — the "lay of the land" view for agents.
pub async fn handle_get_topology(
    client: &ParqtelClient,
    params: &Value,
) -> Result<Value, McpError> {
    let namespace = p_str(params, "namespace");

    let stats_out = client.stats().await?;
    let storage = stats_out
        .pointer("/data/storage")
        .cloned()
        .unwrap_or(Value::Null);
    let buffer = stats_out
        .pointer("/data/buffer")
        .cloned()
        .unwrap_or(Value::Null);

    // service_name is the canonical dedicated column; fall back to the
    // generic `service` label for older data.
    let mut services: Vec<String> = label_list(client, "service_name").await;
    if services.is_empty() {
        services = label_list(client, "service").await;
    }
    if let Some(ns) = namespace {
        services.retain(|s| s.contains(ns));
    }

    Ok(json!({
        "namespace": namespace,
        "services": services,
        "service_count": services.len(),
        "storage": storage,
        "buffer": buffer,
        "generated_at": chrono::Utc::now().to_rfc3339(),
    }))
}

async fn label_list(client: &ParqtelClient, label: &str) -> Vec<String> {
    match client.label_values(label).await {
        Ok(v) => v
            .get("data")
            .and_then(|d| d.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        Err(_) => Vec::new(),
    }
}

// ── ToolHandler constructors ────────────────────────────────────────────

use std::sync::Arc;

use parqtel_mcp_core::tool::{BoxToolFuture, ToolHandler};

/// Adapt a `handle_*` function into a registerable [`ToolHandler`].
macro_rules! handler_for {
    ($client:expr, $handle:ident) => {{
        let client = Arc::new($client);
        Arc::new(move |params: Value| {
            let client = client.clone();
            Box::pin(async move { crate::client::with_warnings($handle(&client, &params)).await })
                as BoxToolFuture
        })
    }};
}

/// `query_metrics` handler
pub fn make_query_metrics_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_query_metrics)
}

/// `query_metrics_labels` handler
pub fn make_query_metrics_labels_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_query_metrics_labels)
}

/// `query_logs` handler
pub fn make_query_logs_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_query_logs)
}

/// `ingest_rates` handler
pub fn make_ingest_rates_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_ingest_rates)
}

/// `get_alert_history` handler
pub fn make_get_alert_history_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_get_alert_history)
}

/// `get_noise_statistics` handler
pub fn make_get_noise_statistics_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_get_noise_statistics)
}

/// `get_topology` handler
pub fn make_get_topology_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_get_topology)
}

/// `query_traces` handler
pub fn make_query_traces_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_query_traces)
}

/// `get_storage_stats` handler
pub fn make_get_storage_stats_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_get_storage_stats)
}

/// `correlate` handler
pub fn make_correlate_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_correlate)
}

/// `get_pipelines` handler
pub fn make_get_pipelines_handler(client: ParqtelClient) -> ToolHandler {
    handler_for!(client, handle_get_pipelines)
}

#[cfg(test)]
mod tests;
