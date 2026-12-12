//! Prometheus-compatible `format_query` and `parse_query`: parse a PromQL expression and return
//! its canonical form, as Prometheus `web/api/v1/api.go` does (`formatQuery`, `parseQuery`).
//!
//! Both endpoints answer GET and POST. A parse failure returns `bad_data` naming the parameter,
//! with the parser's message, the same envelope Prometheus sends.

use axum::{
    extract::{Form, Query},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use parqtel_query::format::format_query_with_limit;
use parqtel_query::format::MAX_CHARACTERS_PER_LINE;
use parqtel_query::lang::QueryLanguage;
use parqtel_query::parser::parse_expr_in;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize)]
pub struct FormatQueryParams {
    pub query: Option<String>,
}

/// Prometheus `invalidParamError`: `bad_data` with `invalid parameter "query": <cause>`.
fn bad_query(cause: impl std::fmt::Display) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "status": "error",
            "errorType": "bad_data",
            "error": format!("invalid parameter \"query\": {cause}"),
        })),
    )
        .into_response()
}

/// GET and POST /api/v1/format_query: the query's multi-line canonical form, as one string.
///
/// Prometheus reads `query` with `FormValue`, which takes the form body first and the URL query
/// second, so a POST form value wins over the same parameter in the URL.
pub async fn format_query(
    Query(url): Query<FormatQueryParams>,
    form: Option<Form<FormatQueryParams>>,
) -> Response {
    let form = form.map(|Form(f)| f);
    let query = form.and_then(|f| f.query).or(url.query).unwrap_or_default();
    match parse_expr_in(&query, QueryLanguage::PromQl) {
        Ok(expr) => (
            StatusCode::OK,
            Json(json!({
                "status": "success",
                "data": format_query_with_limit(&expr, MAX_CHARACTERS_PER_LINE),
            })),
        )
            .into_response(),
        Err(e) => bad_query(e),
    }
}
