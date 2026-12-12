//! Prometheus-compatible `format_query` and `parse_query`: parse a PromQL expression and return
//! its canonical form, as Prometheus `web/api/v1/api.go` does (`formatQuery`, `parseQuery`).
//!
//! Both endpoints answer GET and POST. A missing or parse-failing `query` returns `bad_data`, the
//! Prometheus envelope. The language and the experimental-functions flag come from the server
//! config, the same way the query handlers resolve them.

use axum::{
    extract::{Form, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parqtel_query::format::{format_query_with_limit, MAX_CHARACTERS_PER_LINE};
use parqtel_query::parser::parse_expr_experimental;
use parqtel_query::translate_ast::translate_ast;
use serde::Deserialize;
use serde_json::json;

use super::common::{resolve_query_language, with_query_language};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct FormatQueryParams {
    pub query: Option<String>,
    /// `promql` or `parql`. Honoured only when the server allows overrides.
    pub lang: Option<String>,
}

/// `bad_data` with the message Prometheus uses: `invalid parameter "query": <cause>`.
fn bad_data(message: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "status": "error",
            "errorType": "bad_data",
            "error": message,
        })),
    )
        .into_response()
}

/// GET and POST /api/v1/format_query: the query's multi-line canonical form, as one string.
///
/// Prometheus reads `query` with `FormValue`, which takes the form body first and the URL query
/// second, so a POST form value wins over the same parameter in the URL.
pub async fn format_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(url): Query<FormatQueryParams>,
    form: Option<Form<FormatQueryParams>>,
) -> Response {
    let form = form.map(|Form(f)| f);
    let query_config = &state.inner.config.query;
    let lang_param = form
        .as_ref()
        .and_then(|f| f.lang.as_deref())
        .or(url.lang.as_deref());
    let lang = match resolve_query_language(query_config, None, lang_param, &headers) {
        Ok(lang) => lang,
        Err(e) => return bad_data(e.to_string()),
    };
    let Some(query) = form.and_then(|f| f.query).or(url.query) else {
        return bad_data("invalid parameter \"query\": missing query parameter".into());
    };
    let experimental = query_config.experimental_functions;
    match parse_expr_experimental(&query, lang, experimental) {
        Ok(expr) => with_query_language(
            (
                StatusCode::OK,
                Json(json!({
                    "status": "success",
                    "data": format_query_with_limit(&expr, MAX_CHARACTERS_PER_LINE),
                })),
            )
                .into_response(),
            lang,
        ),
        Err(e) => bad_data(format!("invalid parameter \"query\": {e}")),
    }
}

/// GET and POST /api/v1/parse_query: the query's parse tree as typed JSON nodes, the shape
/// Prometheus `web/api/v1/api.go` `parseQuery` returns from `translateAST`.
pub async fn parse_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(url): Query<FormatQueryParams>,
    form: Option<Form<FormatQueryParams>>,
) -> Response {
    let form = form.map(|Form(f)| f);
    let query_config = &state.inner.config.query;
    let lang_param = form
        .as_ref()
        .and_then(|f| f.lang.as_deref())
        .or(url.lang.as_deref());
    let lang = match resolve_query_language(query_config, None, lang_param, &headers) {
        Ok(lang) => lang,
        Err(e) => return bad_data(e.to_string()),
    };
    let Some(query) = form.and_then(|f| f.query).or(url.query) else {
        return bad_data("invalid parameter \"query\": missing query parameter".into());
    };
    let experimental = query_config.experimental_functions;
    match parse_expr_experimental(&query, lang, experimental) {
        Ok(expr) => with_query_language(
            (
                StatusCode::OK,
                Json(json!({
                    "status": "success",
                    "data": translate_ast(&expr),
                })),
            )
                .into_response(),
            lang,
        ),
        Err(e) => bad_data(format!("invalid parameter \"query\": {e}")),
    }
}
