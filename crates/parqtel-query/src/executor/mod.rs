//! Query execution against block storage and the memory buffer.
//!
//! [`QueryExecutor`] is defined here with its constructors; the queries are
//! methods spread over the submodules by signal.

use parqtel_core::storage::scanner::mark_incomplete;
use parqtel_core::storage::Listed;
use parqtel_core::{BlockIndex, MemoryBuffer};
use std::sync::Arc;
use tokio::sync::RwLock;

mod correlate;
mod labels;
mod logs;
mod metrics;
mod pipeline;
mod rank;
mod rollup_plan;
pub(crate) mod series;
#[cfg(feature = "sql")]
mod sql;
mod traces;

/// The 5-minute and 1-hour rollup tier indexes.
type RollupIndexes = (Arc<RwLock<BlockIndex>>, Arc<RwLock<BlockIndex>>);

/// Executes queries against the storage engine.
pub struct QueryExecutor {
    index: Arc<RwLock<BlockIndex>>,
    log_index: Arc<RwLock<BlockIndex>>,
    trace_index: Arc<RwLock<BlockIndex>>,
    buffer: MemoryBuffer,
    #[allow(dead_code)]
    trace_data_dir: std::path::PathBuf,
    /// Instant-selector lookback (Prometheus lookback-delta). 5m default.
    lookback_ns: i64,
    /// Maximum distinct series a single query may materialise.
    max_series: usize,
    /// Maximum points per series in a range response; a finer step is widened.
    max_samples_per_series: usize,
    /// Maximum raw samples one query may read from storage.
    max_raw_samples: usize,
    /// Maximum rows one ParqtelQL pipeline may materialize, and the bound on the
    /// comparisons one `correlate` stage may make.
    max_pipeline_rows: usize,
    /// Comparisons one `correlate` stage may make before it fails.
    max_correlate_work: usize,
    /// Writers to ask for unflushed rows. `None` on a writer or a single node.
    remote: Option<Arc<dyn crate::remote::RemoteBuffer>>,
    /// Indexes of the 5-minute and 1-hour rollup tiers, when rollups run.
    rollups: Option<RollupIndexes>,
    /// Admission for SQL requests: each holds a permit for its whole run.
    #[cfg(feature = "sql")]
    sql_slots: Arc<tokio::sync::Semaphore>,
}

/// Snapshot of per-signal storage stats for ops surfaces (UI overview,
/// /api/v1/stats): block counts, stored row counts, on-disk bytes —
/// all from block metadata, no Parquet decoding.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SignalStats {
    pub blocks: usize,
    pub rows: usize,
    pub bytes: u64,
}

impl QueryExecutor {
    /// Default instant-selector lookback: the Prometheus lookback-delta.
    const DEFAULT_LOOKBACK_NS: i64 = 5 * 60 * 1_000_000_000;
    /// Default per-query series cap, matching `query.max_series`.
    const DEFAULT_MAX_SERIES: usize = 1000;
    /// Default per-series point cap, matching `query.max_samples_per_series`.
    const DEFAULT_MAX_SAMPLES_PER_SERIES: usize = 10_000;
    /// Default raw-sample budget, matching `query.max_raw_samples`.
    const DEFAULT_MAX_RAW_SAMPLES: usize = 5_000_000;
    /// Default pipeline row budget, matching `query.max_pipeline_rows`.
    const DEFAULT_MAX_PIPELINE_ROWS: usize = 250_000;
    /// Default comparisons one `correlate` stage may make before it fails.
    const DEFAULT_MAX_CORRELATE_WORK: usize = 200_000_000;

    /// Sets the instant-selector lookback window (builder).
    pub fn with_query_lookback(mut self, lookback_ns: i64) -> Self {
        self.lookback_ns = lookback_ns.max(1);
        self
    }

    /// Sets the per-query result limits (builder).
    ///
    /// The AST path applies the same caps as the plan path, so a query
    /// cannot escape its configured memory bound by using PromQL features
    /// rather than the legacy shape. A range query asking for more than
    /// `max_samples_per_series` points per series is evaluated at a coarser
    /// step. Both values are clamped to at least 1: a zero cap would silently
    /// return nothing.
    pub fn with_result_limits(mut self, max_series: usize, max_samples_per_series: usize) -> Self {
        self.max_series = max_series.max(1);
        self.max_samples_per_series = max_samples_per_series.max(1);
        self
    }

    /// Sets the raw-sample budget of one query (builder). A query that would
    /// read more fails with a validation error instead of returning partial
    /// data. Clamped to at least 1.
    pub fn with_max_raw_samples(mut self, max_raw_samples: usize) -> Self {
        self.max_raw_samples = max_raw_samples.max(1);
        self
    }

    /// Sets the row budget of one ParqtelQL pipeline (builder). A pipeline that
    /// would materialize more rows fails instead of aggregating a partial set.
    /// Clamped to at least 1.
    pub fn with_max_pipeline_rows(mut self, max_pipeline_rows: usize) -> Self {
        self.max_pipeline_rows = max_pipeline_rows.max(1);
        self
    }

    /// Sets how many row-by-candidate comparisons one `correlate` stage may make
    /// before it fails (builder). Clamped to at least 1.
    pub fn with_max_correlate_work(mut self, max_correlate_work: usize) -> Self {
        self.max_correlate_work = max_correlate_work.max(1);
        self
    }

    /// Single construction point shared by every public constructor.
    ///
    /// The variants differ only in which optional pieces the caller supplies
    /// (a pre-built storage engine, an externally owned trace index, a shared
    /// memory buffer); everything derived — including the trace index, which
    /// must be built from the caller's data dir rather than any fixed path —
    /// happens here so the variants cannot drift apart.
    fn build(
        index: Arc<RwLock<BlockIndex>>,
        log_index: Arc<RwLock<BlockIndex>>,
        trace_index: Option<Arc<RwLock<BlockIndex>>>,
        buffer: Option<MemoryBuffer>,
        trace_data_dir: std::path::PathBuf,
    ) -> Self {
        let trace_index = trace_index.unwrap_or_else(|| {
            let mut idx = BlockIndex::new(&trace_data_dir);
            idx.load().ok();
            Arc::new(RwLock::new(idx))
        });
        Self {
            index,
            log_index,
            trace_index,
            buffer: buffer.unwrap_or_default(),
            trace_data_dir,
            lookback_ns: Self::DEFAULT_LOOKBACK_NS,
            max_series: Self::DEFAULT_MAX_SERIES,
            max_samples_per_series: Self::DEFAULT_MAX_SAMPLES_PER_SERIES,
            max_raw_samples: Self::DEFAULT_MAX_RAW_SAMPLES,
            max_pipeline_rows: Self::DEFAULT_MAX_PIPELINE_ROWS,
            max_correlate_work: Self::DEFAULT_MAX_CORRELATE_WORK,
            remote: None,
            rollups: None,
            #[cfg(feature = "sql")]
            sql_slots: Arc::new(tokio::sync::Semaphore::new(sql::SQL_CONCURRENCY)),
        }
    }

    /// Creates a new [QueryExecutor] with shared block indexes.
    pub fn new(
        index: Arc<RwLock<BlockIndex>>,
        log_index: Arc<RwLock<BlockIndex>>,
        trace_data_dir: std::path::PathBuf,
    ) -> Self {
        Self::build(index, log_index, None, None, trace_data_dir)
    }

    /// Creates a new [QueryExecutor] with a memory buffer for stream-queryable data.
    pub fn with_buffer(
        index: Arc<RwLock<BlockIndex>>,
        log_index: Arc<RwLock<BlockIndex>>,
        buffer: MemoryBuffer,
        trace_data_dir: std::path::PathBuf,
    ) -> Self {
        Self::build(index, log_index, None, Some(buffer), trace_data_dir)
    }

    /// Creates a new [QueryExecutor] with a trace index and memory buffer.
    pub fn with_trace_index(
        index: Arc<RwLock<BlockIndex>>,
        log_index: Arc<RwLock<BlockIndex>>,
        trace_index: Arc<RwLock<BlockIndex>>,
        buffer: MemoryBuffer,
        trace_data_dir: std::path::PathBuf,
    ) -> Self {
        Self::build(
            index,
            log_index,
            Some(trace_index),
            Some(buffer),
            trace_data_dir,
        )
    }

    /// Handles to the log and trace block indexes, for `/metrics` block counts.
    pub fn signal_indexes(&self) -> (Arc<RwLock<BlockIndex>>, Arc<RwLock<BlockIndex>>) {
        (self.log_index.clone(), self.trace_index.clone())
    }

    /// The log block index this executor reads.
    #[must_use]
    pub fn log_blocks(&self) -> Arc<RwLock<BlockIndex>> {
        self.log_index.clone()
    }

    /// Returns a clone of the memory buffer for use by ingestion services.
    pub fn memory_buffer(&self) -> MemoryBuffer {
        self.buffer.clone()
    }

    /// Reads history older than the raw blocks from the rollup tiers (builder).
    pub fn with_rollups(
        mut self,
        five_minute: Arc<RwLock<BlockIndex>>,
        one_hour: Arc<RwLock<BlockIndex>>,
    ) -> Self {
        self.rollups = Some((five_minute, one_hour));
        self
    }

    /// Installs the writer fan-out used by a reader node (builder).
    pub fn with_remote_buffer(mut self, remote: Arc<dyn crate::remote::RemoteBuffer>) -> Self {
        self.remote = Some(remote);
        self
    }

    /// Marks an answer built without asking the writers, on a node that has them.
    pub fn mark_without_writers(&self, what: &str) {
        if self.remote.is_some() {
            mark_incomplete(format!("{what} does not include writers' unflushed rows"));
        }
    }

    /// Buffered rows from every configured writer. An unreachable writer is a
    /// warning, not a failed query: the reader still answers from block
    /// storage plus whichever writers did respond.
    pub(crate) async fn remote_rows(
        &self,
        signal: crate::remote::RemoteSignal,
        metric: Option<String>,
        start_ns: i64,
        end_ns: i64,
        // `BlockIndex::names_for` the blocks the query reads.
        listed: Listed,
    ) -> crate::remote::RemoteBufferRows {
        let Some(remote) = self.remote.clone() else {
            return Default::default();
        };
        let synced_at = listed.synced_at;
        let request = crate::remote::RemoteBufferRequest {
            signal,
            metric,
            since_ns: 0,
            start_ns,
            end_ns,
            // Every candidate: a scan that completes read it or ruled it out, and
            // one past the scan limit reports its answer as incomplete.
            // shortcut: at ~90 bytes a name, some 100k blocks fill a request.
            listed: listed.names,
            limit: crate::remote::MAX_BUFFER_ROWS,
        };
        let reply = remote.fetch(request).await;
        // Judged after the reply: a row is gone only if it was dropped by then.
        // The writers say how long they keep rows; the node's own setting is
        // the fallback for one that does not.
        let reported = reply.as_ref().ok().and_then(|rows| rows.keeps_flushed_secs);
        let max_age = remote
            .max_view_age()
            .map(|own| reported.map_or(own, std::time::Duration::from_secs));
        if let Some(max_age) = max_age {
            if synced_at.is_none_or(|at| at.elapsed() >= max_age) {
                mark_incomplete("this reader's catalog view is stale: recent rows may be missing");
            }
        }
        match reply {
            Ok(rows) => {
                if rows.missing_writers > 0 {
                    mark_incomplete(format!(
                        "{} writer(s) did not answer: their unflushed rows are missing",
                        rows.missing_writers
                    ));
                }
                if rows.overflowed {
                    mark_incomplete(
                        "a writer's query buffer overflowed: recent rows may be missing",
                    );
                }
                if rows.truncated {
                    mark_incomplete("a writer held more unflushed rows than one reply carries");
                }
                rows
            }
            Err(error) => {
                tracing::warn!(
                    signal = ?signal,
                    error = %error,
                    "writer buffer fan-out failed; answering from block storage only"
                );
                mark_incomplete("writers did not answer: their unflushed rows are missing");
                Default::default()
            }
        }
    }

    /// One metric's unflushed points, matching `filter`, ready for a scan.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn buffered_series(
        &self,
        name: &str,
        start_ns: i64,
        end_ns: i64,
        filter: Option<&parqtel_core::storage::scanner::SeriesFilter>,
        grid: Option<parqtel_core::storage::scanner::StepGrid>,
        volume_start_ns: i64,
        volume_window_ns: i64,
        // Held since the block list was taken, so no flush lists a block in
        // between; released before any network call.
        listed: tokio::sync::RwLockReadGuard<'_, parqtel_core::storage::BlockIndex>,
        blocks: &[parqtel_core::models::storage::BlockMetadata],
    ) -> parqtel_core::storage::scanner::BufferedSeries {
        let mut out = parqtel_core::storage::scanner::BufferedSeries::new(
            grid,
            volume_start_ns,
            volume_window_ns,
        );
        if self.remote.is_none() {
            out.rows_considered = self
                .buffer
                .visit_metrics_filtered(name, start_ns, end_ns, filter, |p| out.add(p))
                .await;
            return out;
        }
        // A reader merges the writers' unflushed seconds, which needs the local
        // points themselves to tell duplicates apart.
        let mut points = Vec::new();
        let considered = self
            .buffer
            .visit_metrics_filtered(name, start_ns, end_ns, filter, |p| points.push(p.clone()))
            .await;
        let names = listed.names_for(blocks);
        drop(listed);
        let remote = self
            .remote_points_for(name, start_ns, end_ns, filter, names)
            .await;
        out.rows_considered = considered + Self::merge_remote_points(&mut points, remote) as u64;
        for point in &points {
            out.add(point);
        }
        out
    }

    /// Appends remote points, skipping identities the local buffer already
    /// holds: a retried OTLP export can land one row on a writer and on the
    /// local buffer, and the same sample must not be counted twice.
    pub(crate) fn merge_remote_points(
        local: &mut Vec<parqtel_core::DataPoint>,
        remote: Vec<parqtel_core::DataPoint>,
    ) -> usize {
        // The set below holds every local point; without writers to merge it
        // would be built for nothing, on every query.
        if remote.is_empty() {
            return 0;
        }
        let mut seen: std::collections::HashSet<(u64, i64)> = local
            .iter()
            .map(|point| (point.labels.fingerprint(), point.timestamp_ns))
            .collect();
        let before = local.len();
        for point in remote {
            if seen.insert((point.labels.fingerprint(), point.timestamp_ns)) {
                local.push(point);
            }
        }
        local.len() - before
    }

    /// Remote metric points for one series name, keeping only rows that match
    /// the selector .
    pub(crate) async fn remote_points_for(
        &self,
        name: &str,
        start_ns: i64,
        end_ns: i64,
        filter: Option<&parqtel_core::storage::scanner::SeriesFilter>,
        listed: Listed,
    ) -> Vec<parqtel_core::DataPoint> {
        let rows = self
            .remote_rows(
                crate::remote::RemoteSignal::Metrics,
                Some(name.to_string()),
                start_ns,
                end_ns,
                listed,
            )
            .await;
        rows.points
            .into_iter()
            .filter(|(metric, _)| metric == name)
            .filter(|(_, point)| point.timestamp_ns >= start_ns && point.timestamp_ns <= end_ns)
            .filter(|(_, point)| filter.is_none_or(|keep| keep(&point.labels)))
            .map(|(_, point)| point)
            .collect()
    }

    /// Remote logs in range. The caller applies its own row predicate: the
    /// transport cannot carry a closure, and the predicated paths re-check
    /// every buffered row anyway.
    pub(crate) async fn remote_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        listed: Listed,
    ) -> Vec<parqtel_core::LogRecord> {
        let rows = self
            .remote_rows(
                crate::remote::RemoteSignal::Logs,
                None,
                start_ns,
                end_ns,
                listed,
            )
            .await;
        rows.logs
            .into_iter()
            .filter(|log| log.timestamp_ns >= start_ns && log.timestamp_ns <= end_ns)
            .collect()
    }

    /// Remote spans in range, deduplicated by span id so a span that reaches
    /// two writers' buffers (a retried export) still counts once.
    pub(crate) async fn remote_spans(
        &self,
        start_ns: i64,
        end_ns: i64,
        listed: Listed,
    ) -> Vec<parqtel_core::Span> {
        let rows = self
            .remote_rows(
                crate::remote::RemoteSignal::Traces,
                None,
                start_ns,
                end_ns,
                listed,
            )
            .await;
        let mut seen = std::collections::HashSet::new();
        rows.spans
            .into_iter()
            .filter(|span| span.start_time_ns >= start_ns && span.start_time_ns <= end_ns)
            .filter(|span| seen.insert((span.trace_id, span.span_id)))
            .collect()
    }

    /// Snapshot of per-signal storage stats for ops surfaces (UI overview,
    /// /api/v1/stats): block counts, stored row counts, on-disk bytes —
    /// all from block metadata, no Parquet decoding.
    ///
    /// Per-signal storage stats (metrics, logs, traces) from block index
    /// metadata. O(#blocks) over three in-memory indexes; never decodes
    /// Parquet or hits the filesystem.
    pub async fn storage_stats(&self) -> parqtel_core::Result<[SignalStats; 3]> {
        let (m, l, t) = {
            let metrics = self.index.read().await;
            let logs = self.log_index.read().await;
            let traces = self.trace_index.read().await;
            (
                (
                    metrics.total_blocks(),
                    metrics.total_rows(),
                    metrics.total_bytes(),
                ),
                (logs.total_blocks(), logs.total_rows(), logs.total_bytes()),
                (
                    traces.total_blocks(),
                    traces.total_rows(),
                    traces.total_bytes(),
                ),
            )
        };
        Ok([
            SignalStats {
                blocks: m.0,
                rows: m.1,
                bytes: m.2,
            },
            SignalStats {
                blocks: l.0,
                rows: l.1,
                bytes: l.2,
            },
            SignalStats {
                blocks: t.0,
                rows: t.1,
                bytes: t.2,
            },
        ])
    }

    /// The in-memory buffer (freshest, pre-flush data source).
    pub fn buffer(&self) -> &MemoryBuffer {
        &self.buffer
    }
}

#[cfg(test)]
mod tests;
