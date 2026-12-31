//! Live HTTP client for the Parqtel server API.
//!
//! Every tool handler shares one [`ParqtelClient`]; it wraps Parqtel's
//! `{status, data|error}` JSON envelope and surfaces query-level failures
//! (HTTP 200 with `status:"error"`, which is how the Prometheus-compatible
//! API reports bad queries) as MCP application errors carrying the
//! server's message.

use serde_json::Value;
use std::time::Duration;

use parqtel_mcp_core::McpError;

/// Translate a severity name into the numeric OTLP `severity_number` floor
/// that the server's `/api/v1/logs` endpoint expects.
///
/// OTLP groups severities into bands of four (`ERROR` = 17..=20), so the
/// threshold is the low end of the requested band. A bare number is accepted
/// verbatim so callers that already speak OTLP numbers keep working.
fn severity_threshold(name: &str) -> Result<i32, McpError> {
    let key = name.trim().to_ascii_uppercase();
    match key.as_str() {
        "TRACE" | "TRACE1" => Ok(1),
        "DEBUG" => Ok(5),
        "INFO" | "INFORMATION" => Ok(9),
        "WARN" | "WARNING" => Ok(13),
        "ERROR" | "ERR" => Ok(17),
        "FATAL" | "CRITICAL" => Ok(21),
        "" => Err(McpError::InvalidRequest(
            "'severity_min' must not be empty".to_string(),
        )),
        other => other
            .parse::<i32>()
            .map_err(|_| {
                McpError::InvalidRequest(format!(
                    "unknown severity_min {other:?} (expected TRACE, DEBUG, INFO, WARN, ERROR, \
                     FATAL or a numeric OTLP severity 1-24)"
                ))
            })
            .and_then(|n| {
                if (1..=24).contains(&n) {
                    Ok(n)
                } else {
                    Err(McpError::InvalidRequest(format!(
                        "severity_min {n} out of range (expected 1-24)"
                    )))
                }
            }),
    }
}

/// Live HTTP client for Parqtel's Prometheus-compatible query API and
/// operational endpoints (stats, ingest rates, alerts, rules).
///
/// Cheap to clone: the reqwest pool and base URL are shared behind an
/// `Arc`, so every tool handler can own one handle.
#[derive(Clone)]
pub struct ParqtelClient {
    http: reqwest::Client,
    base_url: String,
}

impl ParqtelClient {
    /// Build a client for the Parqtel server at `base_url`
    /// (e.g. `http://parqtel:9090`). Trailing slashes are trimmed.
    pub fn new(base_url: &str) -> Result<Self, McpError> {
        Self::with_token(base_url, None)
    }

    /// Like [`Self::new`], sending `token` as a bearer token on every request,
    /// for a server with `[auth]` enabled.
    pub fn with_token(base_url: &str, token: Option<&str>) -> Result<Self, McpError> {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(token) = token.map(str::trim).filter(|t| !t.is_empty()) {
            let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| {
                    McpError::ApplicationError("PARQTEL_API_TOKEN is not a valid header".into())
                })?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .default_headers(headers)
            .build()
            .map_err(|e| McpError::ApplicationError(format!("http client init failed: {e}")))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
        })
    }

    /// Build a client from the `PARQTEL_API_URL` environment variable,
    /// defaulting to the local dev server (`http://127.0.0.1:8080`).
    pub fn from_env() -> Result<Self, McpError> {
        let base = std::env::var("PARQTEL_API_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
        Self::with_token(&base, std::env::var("PARQTEL_API_TOKEN").ok().as_deref())
    }

    /// Base URL this client talks to (diagnostics/logging).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// GET `{base}{path}` with query params, unwrapping the Parqtel
    /// envelope. Returns the full response body; handlers pick the
    /// `data` field they need.
    pub async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Value, McpError> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .http
            .get(&url)
            .query(query)
            .send()
            .await
            .map_err(|e| McpError::ApplicationError(format!("parqtel request failed: {e}")))?;
        let status = resp.status();
        let body: Value = resp.json().await.map_err(|e| {
            McpError::ApplicationError(format!(
                "parqtel returned a non-JSON response ({status}): {e}"
            ))
        })?;
        let body = parse_envelope(status, body)?;
        note_warnings(&body);
        Ok(body)
    }

    /// Instant (Prometheus `query`) evaluation of `query`.
    pub async fn query_instant(&self, query: &str) -> Result<Value, McpError> {
        self.get("/api/v1/query", &[("query", query.to_string())])
            .await
    }

    /// Range evaluation of `query` over `[start, end]` (epoch seconds)
    /// with a `step_secs` interval.
    pub async fn query_range(
        &self,
        query: &str,
        start: f64,
        end: f64,
        step_secs: u64,
    ) -> Result<Value, McpError> {
        self.get(
            "/api/v1/query_range",
            &[
                ("query", query.to_string()),
                ("start", format!("{start}")),
                ("end", format!("{end}")),
                ("step", step_secs.to_string()),
            ],
        )
        .await
    }

    /// All indexed label names (`/api/v1/labels`).
    pub async fn labels(&self) -> Result<Value, McpError> {
        self.get("/api/v1/labels", &[]).await
    }

    /// Indexed values for one label (`/api/v1/label/{name}/values`).
    /// Dotted Prometheus-style names (`service.name`,
    /// `app.kubernetes.io/name`) are percent-encoded into the path segment;
    /// anything outside `[a-zA-Z0-9_.]` plus a short denylist of traversal
    /// and delimiter characters is rejected so the segment cannot escape
    /// the route or smuggle extra path/query parts.
    pub async fn label_values(&self, name: &str) -> Result<Value, McpError> {
        if name.is_empty() || name.len() > 256 {
            return Err(McpError::InvalidRequest(format!(
                "invalid label name '{name}': must be 1-256 chars"
            )));
        }
        if name == "."
            || name == ".."
            || name.contains("/../")
            || name.starts_with("../")
            || name.ends_with("/..")
            || name.contains(['/', '\\', '?', '#', '%', '\0'])
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
        {
            return Err(McpError::InvalidRequest(format!(
                "invalid label name '{name}': expected [a-zA-Z0-9_.-] with no path separators"
            )));
        }
        self.get(&format!("/api/v1/label/{}/values", encode(name)), &[])
            .await
    }

    /// Log search (`/api/v1/logs`) with an optional severity floor.
    #[allow(clippy::too_many_arguments)]
    /// Query logs.
    ///
    /// `severity_min` is a *string* severity name here; it is translated to
    /// the numeric OTLP threshold the server expects (see
    /// `severity_threshold`).
    pub async fn logs(
        &self,
        query: &str,
        start: f64,
        end: f64,
        limit: usize,
        order: Option<&str>,
        severity_min: Option<&str>,
    ) -> Result<Value, McpError> {
        // `query`, `start` and `end` are non-optional in the server's
        // LogQuery extractor — omitting any of them is a 400.
        let mut params: Vec<(&str, String)> = vec![
            ("query", query.to_string()),
            ("start", format!("{start}")),
            ("end", format!("{end}")),
            ("limit", limit.to_string()),
        ];
        if let Some(o) = order {
            params.push(("order", o.to_string()));
        }
        if let Some(s) = severity_min {
            params.push(("severity_min", severity_threshold(s)?.to_string()));
        }
        self.get("/api/v1/logs", &params).await
    }

    /// Live per-signal ingestion rates with a per-second history window
    /// (`/api/v1/ingest_rates?history_secs=N`; server clamps to 1..=900).
    pub async fn ingest_rates(&self, history_secs: Option<usize>) -> Result<Value, McpError> {
        let params: Vec<(&str, String)> = history_secs
            .map(|h| vec![("history_secs", h.to_string())])
            .unwrap_or_default();
        self.get("/api/v1/ingest_rates", &params).await
    }

    /// Current alert instances (`/api/v1/alerts`).
    pub async fn alerts(&self) -> Result<Value, McpError> {
        self.get("/api/v1/alerts", &[]).await
    }

    /// Alert rule definitions (`/api/v1/rules`).
    pub async fn rules(&self) -> Result<Value, McpError> {
        self.get("/api/v1/rules", &[]).await
    }

    /// Storage/buffer/config snapshot (`/api/v1/stats`).
    pub async fn stats(&self) -> Result<Value, McpError> {
        self.get("/api/v1/stats", &[]).await
    }

    /// Span search (`/v1/traces/search`).
    pub async fn traces(
        &self,
        query: &str,
        start: f64,
        end: f64,
        limit: usize,
        trace_id: Option<&str>,
    ) -> Result<Value, McpError> {
        let mut params: Vec<(&str, String)> = vec![
            ("q", query.to_string()),
            ("start", format!("{start}")),
            ("end", format!("{end}")),
            ("limit", limit.to_string()),
        ];
        if let Some(trace_id) = trace_id.filter(|id| !id.is_empty()) {
            params.push(("trace_id", trace_id.to_string()));
        }
        self.get("/v1/traces/search", &params).await
    }

    /// Records of `target_signal` around one anchor (`/v1/correlate`).
    pub async fn correlate(&self, params: &[(&str, String)]) -> Result<Value, McpError> {
        self.get("/v1/correlate", params).await
    }

    /// Storage snapshot, optionally scoped to a service (`dataset`).
    pub async fn stats_for(&self, dataset: Option<&str>) -> Result<Value, McpError> {
        let params: Vec<(&str, String)> = dataset
            .map(|dataset| vec![("dataset", dataset.to_string())])
            .unwrap_or_default();
        self.get("/api/v1/stats", &params).await
    }

    /// Recording-rule and pipeline registry status.
    pub async fn pipelines(&self) -> Result<Value, McpError> {
        self.get("/api/v1/rules/status", &[]).await
    }
}

/// Percent-encode one URL path segment (RFC 3986 unreserved set passes
/// through; everything else — including `.` only when it would form a
/// traversal — becomes `%XX`). Dots are safe mid-segment so Prometheus
/// names like `service.name` reach the server intact.
fn encode(segment: &str) -> String {
    const UNRESERVED: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if UNRESERVED.contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

tokio::task_local! {
    static WARNINGS: std::cell::RefCell<std::collections::BTreeSet<String>>;
}

fn note_warnings(body: &Value) {
    let found = body["warnings"].as_array().into_iter().flatten();
    let _ = WARNINGS.try_with(|seen| {
        let found = found.filter_map(Value::as_str).map(str::to_string);
        seen.borrow_mut().extend(found);
    });
}

/// Runs a tool and adds Parqtel's `warnings` to its result, so a partial
/// answer is not read as a complete one.
pub(crate) async fn with_warnings(
    tool: impl std::future::Future<Output = Result<Value, McpError>>,
) -> Result<Value, McpError> {
    WARNINGS
        .scope(Default::default(), async {
            let mut out = tool.await?;
            let warnings = WARNINGS.with(|seen| seen.take());
            if !warnings.is_empty() {
                if let Some(out) = out.as_object_mut() {
                    out.insert("warnings".into(), serde_json::json!(warnings));
                }
            }
            Ok(out)
        })
        .await
}

/// Unwrap Parqtel's `{status, data|error}` envelope. HTTP-level failures
/// and query-level failures (`status:"error"` with HTTP 200) both become
/// MCP application errors that carry the server's message.
fn parse_envelope(status: reqwest::StatusCode, body: Value) -> Result<Value, McpError> {
    let server_error = body.get("error").and_then(|v| v.as_str());
    if !status.is_success() {
        let msg = server_error.unwrap_or("unknown error");
        // A 4xx from Parqtel means it rejected *our* request (bad params,
        // unknown route); that is the caller's to fix, so surface it as an
        // invalid request rather than a 500. Genuine 5xx stays application.
        return Err(if status.is_client_error() {
            McpError::InvalidRequest(format!("parqtel {status}: {msg}"))
        } else {
            McpError::ApplicationError(format!("parqtel {status}: {msg}"))
        });
    }
    if body.get("status").and_then(|v| v.as_str()) == Some("error") {
        // HTTP 200 with `status:"error"` is how the Prometheus-compatible API
        // reports a rejected query (parse failure, unknown function) — the
        // query itself is what needs fixing.
        let msg = server_error.unwrap_or("unknown error");
        return Err(McpError::InvalidRequest(format!(
            "parqtel query failed: {msg}"
        )));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use axum::extract::Query as AxumQuery;
    use axum::{routing::get, Json, Router};
    use serde_json::json;
    use std::collections::HashMap;

    // ── Envelope parsing (pure) ─────────────────────────────────────────

    #[test]
    fn envelope_success_passthrough() {
        let body = json!({"status": "success", "data": {"result": [1, 2, 3]}});
        let out = parse_envelope(reqwest::StatusCode::OK, body).unwrap();
        assert_eq!(out["data"]["result"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn envelope_http_error_carries_server_message() {
        let body = json!({"status": "error", "error": "parse error: unexpected }"});
        let err = parse_envelope(reqwest::StatusCode::BAD_REQUEST, body).unwrap_err();
        assert!(err.to_string().contains("parse error: unexpected }"));
        // A 4xx from Parqtel is our request's fault, not a server failure.
        assert_eq!(
            err.to_code(),
            parqtel_mcp_core::error::ERROR_INVALID_REQUEST
        );
    }

    #[test]
    fn envelope_upstream_5xx_is_application_error() {
        let body = json!({"status": "error", "error": "internal boo-boo"});
        let err = parse_envelope(reqwest::StatusCode::INTERNAL_SERVER_ERROR, body).unwrap_err();
        assert_eq!(
            err.to_code(),
            parqtel_mcp_core::error::ERROR_APPLICATION_START
        );
    }

    #[test]
    fn envelope_query_error_with_http_200() {
        // Parqtel reports bad queries as HTTP 200 + status:"error"; the query
        // is what needs fixing, so this must be an invalid request (-32600).
        let body = json!({"status": "error", "error": "unknown function nope()"});
        let err = parse_envelope(reqwest::StatusCode::OK, body).unwrap_err();
        assert!(err.to_string().contains("unknown function nope()"));
        assert_eq!(
            err.to_code(),
            parqtel_mcp_core::error::ERROR_INVALID_REQUEST
        );
    }

    #[test]
    fn envelope_error_without_message_falls_back() {
        let err =
            parse_envelope(reqwest::StatusCode::INTERNAL_SERVER_ERROR, json!({})).unwrap_err();
        assert!(err.to_string().contains("unknown error"));
    }

    // ── Live wire format against a local stub server ────────────────────

    /// Spawn a stub axum server that echoes the received query params
    /// back inside the Parqtel envelope; returns its base URL.
    async fn spawn_stub() -> String {
        let app = Router::new()
            .route(
                "/api/v1/query_range",
                get(
                    |AxumQuery(q): AxumQuery<HashMap<String, String>>| async move {
                        Json(json!({"status": "success", "data": {"received": q}}))
                    },
                ),
            )
            .route(
                "/api/v1/ingest_rates",
                get(
                    |AxumQuery(q): AxumQuery<HashMap<String, String>>| async move {
                        Json(json!({"status": "success", "data": {"received": q}}))
                    },
                ),
            )
            .route(
                "/api/v1/logs",
                get(
                    |AxumQuery(q): AxumQuery<HashMap<String, String>>| async move {
                        Json(json!({"status": "success", "data": {"received": q}}))
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn query_range_sends_expected_params() {
        let base = spawn_stub().await;
        let client = ParqtelClient::new(&base).unwrap();

        let out = client
            .query_range("sum(rate(x[5m]))", 1000.5, 2000.0, 60)
            .await
            .unwrap();

        let received = &out["data"]["received"];
        assert_eq!(received["query"], "sum(rate(x[5m]))");
        assert_eq!(received["start"], "1000.5");
        assert_eq!(received["end"], "2000");
        assert_eq!(received["step"], "60");
    }

    #[tokio::test]
    async fn base_url_trailing_slash_is_trimmed() {
        let client = ParqtelClient::new("http://127.0.0.1:9/").unwrap();
        assert_eq!(client.base_url(), "http://127.0.0.1:9");
    }

    #[tokio::test]
    async fn label_values_rejects_unsafe_names() {
        let client = ParqtelClient::new("http://127.0.0.1:1").unwrap();
        for bad in [
            "",
            "../etc",
            "a/b",
            "..",
            ".",
            "a/../b",
            "x y",
            "a?b",
            "a#b",
            "a%b",
            "x".repeat(257).as_str(),
        ] {
            assert!(
                client.label_values(bad).await.is_err(),
                "'{bad}' must be rejected by validation"
            );
        }
        // Valid name passes validation and reaches the (nonexistent)
        // server — the failure is connection-level, not validation.
        let err = client.label_values("__name__").await.unwrap_err();
        assert!(err.to_string().contains("parqtel request failed"));
    }

    #[test]
    fn encode_passes_rfc3986_unreserved() {
        assert_eq!(encode("service.name"), "service.name");
        assert_eq!(encode("__name__"), "__name__");
        assert_eq!(encode("a-b_c~d"), "a-b_c~d");
    }

    #[tokio::test]
    async fn label_values_encodes_dotted_names() {
        // Dotted names must reach the server as one path segment: spin a
        // stub that captures the raw path and assert no traversal happened.
        use axum::extract::Path as AxumPath;
        let app = Router::new().route(
            "/api/v1/label/:name/values",
            get(|AxumPath(name): AxumPath<String>| async move {
                Json(json!({"status": "success", "data": {"segment": name}}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        // Give the server time to start (borne from the same runtime).
        tokio::time::sleep(Duration::from_millis(100)).await;
        let client = ParqtelClient::new(&format!("http://{addr}")).unwrap();
        let out = client.label_values("service.name").await.unwrap();
        assert_eq!(out["data"]["segment"], "service.name");
        server.abort();
    }

    #[tokio::test]
    async fn ingest_rates_encodes_optional_history_secs() {
        let base = spawn_stub().await;
        let client = ParqtelClient::new(&base).unwrap();

        let with = client.ingest_rates(Some(900)).await.unwrap();
        assert_eq!(with["data"]["received"]["history_secs"], "900");

        let without = client.ingest_rates(None).await.unwrap();
        assert!(without["data"]["received"].get("history_secs").is_none());
    }

    /// Regression: severity names must be translated to the numeric OTLP
    /// threshold the server's `severity_min: Option<i32>` expects — sending
    /// "ERROR" verbatim made the query-string extractor 400.
    #[test]
    fn severity_names_map_to_otlp_band_floors() {
        for (name, want) in [
            ("TRACE", 1),
            ("debug", 5),
            ("Info", 9),
            ("warn", 13),
            ("WARNING", 13),
            ("ERROR", 17),
            ("error", 17),
            ("FATAL", 21),
            ("critical", 21),
            ("  error  ", 17),
        ] {
            assert_eq!(severity_threshold(name).unwrap(), want, "name={name}");
        }
        // Bare OTLP numbers pass through.
        assert_eq!(severity_threshold("17").unwrap(), 17);
        for bad in ["", "nope", "0", "25", "-1"] {
            assert!(severity_threshold(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[tokio::test]
    async fn logs_sends_required_params_and_numeric_severity() {
        let base = spawn_stub().await;
        let client = ParqtelClient::new(&base).unwrap();

        let out = client
            .logs("{}", 100.0, 200.0, 50, None, Some("ERROR"))
            .await
            .unwrap();
        let got = &out["data"]["received"];
        // query/start/end are non-optional server-side; all must be present.
        assert_eq!(got["query"], "{}");
        assert_eq!(got["start"], "100");
        assert_eq!(got["end"], "200");
        assert_eq!(got["limit"], "50");
        assert_eq!(got["severity_min"], "17");

        let err = client
            .logs("{}", 100.0, 200.0, 50, None, Some("bogus"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unknown severity_min"));
    }

    #[tokio::test]
    async fn warnings_reach_the_tool_result() {
        let out = with_warnings(async {
            note_warnings(&serde_json::json!({"warnings": ["rows are missing"]}));
            Ok(serde_json::json!({"data": []}))
        })
        .await
        .unwrap();
        assert_eq!(out["warnings"], serde_json::json!(["rows are missing"]));
    }
}
