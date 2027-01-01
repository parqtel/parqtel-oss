//! Query API handlers.
//!
//! - `metrics` serves the Prometheus-compatible instant and range queries.
//! - `labels` lists metric names, label names and label values.
//! - `logs` serves log search, counts and field discovery.
//! - `traces` serves trace search and cross-signal correlation.
//! - `searches` stores saved searches.
//! - `pipeline_search` runs pipeline queries across signals.
//! - `common` holds the response envelope and the shared parsing helpers.

pub(crate) mod common;
mod exemplars;
mod format;
mod labels;
mod logs;
mod metrics;
mod pipeline_search;
mod searches;
#[cfg(feature = "sql")]
mod sql;
mod status;
mod stream;
mod traces;
mod unsupported;

pub use exemplars::query_exemplars;
pub use format::{format_query, parse_query};
pub use labels::{list_label_names, list_label_values, list_metric_names, metric_metadata, series};
pub(crate) use logs::run_log_query;
pub use logs::{list_log_field_values, list_log_fields, query_logs, query_logs_count};
pub use metrics::{
    query_instant, query_instant_parql, query_instant_promql, query_range, query_range_parql,
    query_range_promql,
};
pub use pipeline_search::run_pipeline_search;
pub use searches::{create_saved_search, delete_saved_search, list_saved_searches};
#[cfg(feature = "sql")]
pub use sql::{run_sql, SQL_BODY_LIMIT};
pub use status::{features, status_buildinfo};
pub use stream::stream_logs;
pub use traces::{correlate, search_traces};
pub use unsupported::{alertmanagers, scrape_pools, targets, targets_metadata, tsdb, walreplay};
