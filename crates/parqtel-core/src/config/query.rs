use serde::{Deserialize, Serialize};

/// Configuration for the query engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryConfig {
    /// Maximum estimated bytes held by the process-wide block footer cache.
    #[serde(
        default = "default_footer_cache_bytes",
        deserialize_with = "deserialize_nonzero_footer_cache_bytes"
    )]
    pub footer_cache_bytes: usize,
    /// Maximum estimated bytes held by the process-wide cache of parsed block
    /// indexes (series tables and log skip indexes). Separate from the footer
    /// cache so a few large indexes cannot evict every hot footer.
    #[serde(
        default = "default_index_cache_bytes",
        deserialize_with = "deserialize_nonzero_index_cache_bytes"
    )]
    pub index_cache_bytes: usize,
    /// Maximum number of series returned by one query.
    pub max_series: usize,
    /// Maximum number of points per series in a range-query response. A
    /// finer `step` is widened so the response stays within it.
    pub max_samples_per_series: usize,
    /// Maximum raw samples one query may read from storage, summed over every
    /// metric it references. A query that needs more fails instead of
    /// returning partial data.
    #[serde(
        default = "default_max_raw_samples",
        deserialize_with = "deserialize_nonzero_max_raw_samples"
    )]
    pub max_raw_samples: usize,
    /// Maximum rows one ParqtelQL pipeline may materialize, and spans a
    /// `correlate traces` stage may load. A pipeline that needs more fails
    /// instead of aggregating a partial set.
    #[serde(
        default = "default_max_pipeline_rows",
        deserialize_with = "deserialize_nonzero_max_pipeline_rows"
    )]
    pub max_pipeline_rows: usize,
    /// Default query timeout in seconds.
    pub timeout_secs: u64,
    /// Instant-query lookback window in nanoseconds: the newest sample
    /// within `[time - lookback, time]` is used for instant selectors.
    /// Prometheus semantics default: 5 minutes.
    #[serde(default = "default_lookback_delta_ns")]
    pub lookback_delta_ns: i64,
    /// Server default language for metric queries when a request names none.
    #[serde(default)]
    pub language: QueryLanguageSetting,
    /// When false, request params, headers and route prefixes are ignored for
    /// language selection and `language` always applies.
    #[serde(default = "default_allow_language_override")]
    pub allow_language_override: bool,
    /// Enables Prometheus experimental functions and range modifiers
    /// (`anchored`, `smoothed`). Off by default, matching Prometheus.
    #[serde(default = "default_experimental_functions")]
    pub experimental_functions: bool,
    /// Maximum number of blocks one query scans. Blocks past this limit are
    /// dropped from the result and reported as a truncation warning.
    #[serde(
        default = "default_max_scan_blocks",
        deserialize_with = "deserialize_nonzero_max_scan_blocks"
    )]
    pub max_scan_blocks: usize,
    /// Scan slots one authenticated principal (token name or OIDC subject) may
    /// hold at once, so one client cannot take them all. `0` (the default) sets
    /// no limit; without authentication there is no principal to limit.
    #[serde(default)]
    pub max_scans_per_principal: usize,
    /// Queries one authenticated principal may run at once; more wait. `0` (the
    /// default) sets no limit. Bounds the memory one client's queries hold to
    /// this many times what a single query may.
    #[serde(default)]
    pub max_queries_per_principal: usize,
    /// Bytes of records one principal's running queries may have decoded from
    /// blocks between them; a query that would pass it fails. `0` (the default)
    /// sets no limit.
    #[serde(default)]
    pub max_bytes_per_principal: usize,
    /// Maximum number of blocks scanned concurrently by queries.
    #[serde(
        default = "default_max_concurrent_scans",
        deserialize_with = "deserialize_nonzero_max_concurrent_scans"
    )]
    pub max_concurrent_scans: usize,
    /// Scan slots reserved for background compaction, separate from the query
    /// pool so neither workload starves the other.
    #[serde(
        default = "default_compaction_scan_slots",
        deserialize_with = "deserialize_nonzero_compaction_scan_slots"
    )]
    pub compaction_scan_slots: usize,
    /// Writer base URLs a reader queries for unflushed rows, e.g.
    /// `["http://parqtel-writer-0:8080"]`. Empty means no fan-out: a reader
    /// answers from block storage only.
    #[serde(default)]
    pub writer_endpoints: Vec<String>,
    /// Bearer token the writers require on `/internal/v1/buffer`. Both sides
    /// must agree; an unset token disables the endpoint entirely.
    #[serde(default)]
    pub internal_auth_token: Option<String>,
    /// Per-writer timeout for a buffer query, in milliseconds.
    #[serde(default = "default_writer_fanout_timeout_ms")]
    pub writer_fanout_timeout_ms: u64,
}

impl QueryConfig {
    pub const DEFAULT_FOOTER_CACHE_BYTES: usize = 192 * 1024 * 1024;
    /// Parsed block indexes. A 280 K-series block costs about 37 MB parsed.
    pub const DEFAULT_INDEX_CACHE_BYTES: usize = 192 * 1024 * 1024;
    /// Blocks one query may scan before truncating.
    pub const DEFAULT_MAX_SCAN_BLOCKS: usize = 1024;
    /// Raw samples one query may materialise: about 100 bytes each while a
    /// query is grouping them, so roughly 0.5 GiB.
    pub const DEFAULT_MAX_RAW_SAMPLES: usize = 5_000_000;
    /// Pipeline rows: each is a map of JSON values, far heavier than a sample.
    pub const DEFAULT_MAX_PIPELINE_ROWS: usize = 250_000;
    /// Compaction's own scan budget.
    pub const DEFAULT_COMPACTION_SCAN_SLOTS: usize = 2;

    /// Query scan concurrency: one slot per available core, capped at 8 so a
    /// large host does not oversubscribe the blocking pool.
    pub fn default_max_concurrent_scans() -> usize {
        std::thread::available_parallelism()
            .map(|cpus| cpus.get())
            .unwrap_or(4)
            .clamp(1, 8)
    }
}

fn default_max_raw_samples() -> usize {
    QueryConfig::DEFAULT_MAX_RAW_SAMPLES
}

fn deserialize_nonzero_max_raw_samples<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let samples = usize::deserialize(deserializer)?;
    if samples == 0 {
        return Err(serde::de::Error::custom(
            "max_raw_samples must be greater than 0",
        ));
    }
    Ok(samples)
}

fn default_max_pipeline_rows() -> usize {
    QueryConfig::DEFAULT_MAX_PIPELINE_ROWS
}

fn deserialize_nonzero_max_pipeline_rows<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let rows = usize::deserialize(deserializer)?;
    if rows == 0 {
        return Err(serde::de::Error::custom(
            "max_pipeline_rows must be greater than 0",
        ));
    }
    Ok(rows)
}

fn default_max_scan_blocks() -> usize {
    QueryConfig::DEFAULT_MAX_SCAN_BLOCKS
}

fn default_max_concurrent_scans() -> usize {
    QueryConfig::default_max_concurrent_scans()
}

fn default_compaction_scan_slots() -> usize {
    QueryConfig::DEFAULT_COMPACTION_SCAN_SLOTS
}

fn deserialize_nonzero_max_scan_blocks<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let blocks = usize::deserialize(deserializer)?;
    if blocks == 0 {
        return Err(serde::de::Error::custom(
            "max_scan_blocks must be greater than 0",
        ));
    }
    Ok(blocks)
}

fn deserialize_nonzero_max_concurrent_scans<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let slots = usize::deserialize(deserializer)?;
    if slots == 0 {
        return Err(serde::de::Error::custom(
            "max_concurrent_scans must be greater than 0",
        ));
    }
    Ok(slots)
}

fn deserialize_nonzero_compaction_scan_slots<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let slots = usize::deserialize(deserializer)?;
    if slots == 0 {
        return Err(serde::de::Error::custom(
            "compaction_scan_slots must be greater than 0",
        ));
    }
    Ok(slots)
}

fn default_footer_cache_bytes() -> usize {
    QueryConfig::DEFAULT_FOOTER_CACHE_BYTES
}

fn default_index_cache_bytes() -> usize {
    QueryConfig::DEFAULT_INDEX_CACHE_BYTES
}

fn deserialize_nonzero_index_cache_bytes<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let bytes = usize::deserialize(deserializer)?;
    if bytes == 0 {
        return Err(serde::de::Error::custom("must be greater than 0"));
    }
    Ok(bytes)
}

fn deserialize_nonzero_footer_cache_bytes<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let bytes = usize::deserialize(deserializer)?;
    if bytes == 0 {
        return Err(serde::de::Error::custom("must be greater than 0"));
    }
    Ok(bytes)
}

fn default_writer_fanout_timeout_ms() -> u64 {
    2000
}

fn default_lookback_delta_ns() -> i64 {
    5 * 60 * 1_000_000_000
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            footer_cache_bytes: default_footer_cache_bytes(),
            index_cache_bytes: default_index_cache_bytes(),
            max_series: 1000,
            max_samples_per_series: 10000,
            max_raw_samples: default_max_raw_samples(),
            max_pipeline_rows: default_max_pipeline_rows(),
            timeout_secs: 30,
            lookback_delta_ns: default_lookback_delta_ns(),
            language: QueryLanguageSetting::default(),
            allow_language_override: default_allow_language_override(),
            experimental_functions: default_experimental_functions(),
            writer_endpoints: Vec::new(),
            internal_auth_token: None,
            writer_fanout_timeout_ms: default_writer_fanout_timeout_ms(),
            max_scan_blocks: default_max_scan_blocks(),
            max_scans_per_principal: 0,
            max_queries_per_principal: 0,
            max_bytes_per_principal: 0,
            max_concurrent_scans: default_max_concurrent_scans(),
            compaction_scan_slots: default_compaction_scan_slots(),
        }
    }
}

fn default_allow_language_override() -> bool {
    true
}

fn default_experimental_functions() -> bool {
    false
}

/// Metric query language the server uses by default. `parql` is the superset and
/// the default; `promql` is strict Prometheus syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QueryLanguageSetting {
    #[default]
    Parql,
    Promql,
}

/// Configuration for the embedded UI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UIConfig {
    /// Whether to serve the embedded dashboard at /ui.
    pub enabled: bool,
}

impl Default for UIConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn footer_cache_budget_defaults_to_192_mib() {
        assert_eq!(QueryConfig::default().footer_cache_bytes, 192 * 1024 * 1024);
        let config: QueryConfig = serde_json::from_str(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        )
        .unwrap();
        assert_eq!(config.footer_cache_bytes, 192 * 1024 * 1024);
    }

    #[test]
    fn index_cache_budget_defaults_and_rejects_zero() {
        assert_eq!(QueryConfig::default().index_cache_bytes, 192 * 1024 * 1024);
        let config: QueryConfig = serde_json::from_str(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        )
        .unwrap();
        assert_eq!(config.index_cache_bytes, 192 * 1024 * 1024);
        let result = serde_json::from_str::<QueryConfig>(
            r#"{"index_cache_bytes":0,"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn footer_cache_budget_rejects_zero() {
        let result = serde_json::from_str::<QueryConfig>(
            r#"{"footer_cache_bytes":0,"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn scan_limits_default_when_absent() {
        let config = QueryConfig::default();
        assert_eq!(config.max_scan_blocks, 1024);
        assert_eq!(config.compaction_scan_slots, 2);
        let expected = std::thread::available_parallelism()
            .map(|cpus| cpus.get())
            .unwrap_or(4)
            .clamp(1, 8);
        assert_eq!(config.max_concurrent_scans, expected);

        // Old JSON without the new keys still parses to the defaults.
        let parsed: QueryConfig = serde_json::from_str(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        )
        .unwrap();
        assert_eq!(parsed.max_scan_blocks, 1024);
        assert_eq!(parsed.compaction_scan_slots, 2);
        assert_eq!(parsed.max_concurrent_scans, expected);
    }

    #[test]
    fn language_defaults_and_rejects_unknown_values() {
        let defaults = QueryConfig::default();
        assert_eq!(defaults.language, QueryLanguageSetting::Parql);
        assert!(defaults.allow_language_override);

        let parsed: QueryConfig = serde_json::from_str(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30}"#,
        )
        .unwrap();
        assert_eq!(parsed.language, QueryLanguageSetting::Parql);
        assert!(parsed.allow_language_override);
        assert!(!defaults.experimental_functions);
        assert!(!parsed.experimental_functions);

        let parsed: QueryConfig = serde_json::from_str(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30,"language":"promql","allow_language_override":false}"#,
        )
        .unwrap();
        assert_eq!(parsed.language, QueryLanguageSetting::Promql);
        assert!(!parsed.allow_language_override);
        assert!(serde_json::from_str::<QueryConfig>(
            r#"{"max_series":1000,"max_samples_per_series":10000,"timeout_secs":30,"language":"sql"}"#
        )
        .is_err());
    }

    #[test]
    fn scan_limits_reject_zero() {
        for body in [
            r#"{"max_raw_samples":0}"#,
            r#"{"max_pipeline_rows":0}"#,
            r#"{"max_scan_blocks":0}"#,
            r#"{"max_concurrent_scans":0}"#,
            r#"{"compaction_scan_slots":0}"#,
        ] {
            let result = serde_json::from_str::<QueryConfig>(body);
            assert!(result.is_err(), "{body} must be rejected");
        }
    }
}
