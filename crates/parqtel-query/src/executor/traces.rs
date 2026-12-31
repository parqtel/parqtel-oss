//! Trace queries.

use super::QueryExecutor;
use crate::pipeline_exec::Row;
use parqtel_core::storage::SpanColumns;
use parqtel_core::storage::{SpanParts, SpanScan};
use parqtel_core::{Result, Scanner};
use std::time::Instant;

impl QueryExecutor {
    /// Traces → rows: one row per span (G9b).
    pub(super) async fn fetch_trace_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        first_filter: &Option<crate::logql::Predicate>,
    ) -> Result<Vec<Row>> {
        // Every span in range, or an error: a pipeline that aggregates over a
        // silently partial set would report numbers that look complete.
        let filter = first_filter
            .as_ref()
            .map(crate::pipeline_exec::PreparedRowPredicate::new);
        let spans = self
            .pipeline_spans(start_ns, end_ns, filter.map(std::sync::Arc::new))
            .await?;
        let mut rows = Vec::with_capacity(spans.len());
        for s in spans {
            rows.push(span_row(&s));
        }
        Ok(rows)
    }

    pub async fn query_traces(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<parqtel_core::Span>> {
        self.query_traces_filtered(start_ns, end_ns, trace_id_filter, limit, None)
            .await
    }

    /// Trace search with ParqtelQL span predicates pushed down INTO the
    /// scan pipeline (before the result cap), so `filter` no longer loses
    /// matches to the pre-filter span cap.
    pub async fn query_traces_filtered(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<&str>,
        limit: usize,
        filter: Option<&crate::logql::SearchQuery>,
    ) -> Result<Vec<parqtel_core::Span>> {
        Ok(self
            .query_traces_filtered_counted(start_ns, end_ns, trace_id_filter, limit, filter)
            .await?
            .spans)
    }

    /// `query_traces_filtered` with volume stats: the true span total for
    /// the range (exact, from block metadata — no Parquet decode), the
    /// bounded-scan match count, and whether the result was truncated.
    pub async fn query_traces_filtered_counted(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<&str>,
        limit: usize,
        filter: Option<&crate::logql::SearchQuery>,
    ) -> Result<crate::models::TraceQueryResult> {
        filter.map_or(Ok(()), crate::logql::SearchQuery::check_patterns)?;
        let prepared = std::sync::Arc::new(filter.map(crate::logql::PreparedSpanQuery::new));
        let columns = prepared.as_ref().as_ref().map(|p| p.columns());
        let keep = move |span: &parqtel_core::Span| match prepared.as_ref() {
            Some(p) => p.matches(span),
            None => true,
        };
        self.search_spans(start_ns, end_ns, trace_id_filter, limit, columns, keep)
            .await
    }

    /// Spans whose trace id is in `trace_ids`, newest first, for a pipeline.
    ///
    /// The ids reach the scanner, which drops row groups where none can be by
    /// statistics and bloom filter before decoding them. As for every pipeline
    /// scan the result is complete or an error, never silently partial.
    pub(super) async fn pipeline_spans_for_ids(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_ids: Vec<[u8; 16]>,
    ) -> Result<Vec<parqtel_core::Span>> {
        let found = self
            .search_spans_in(
                start_ns,
                end_ns,
                Some(trace_ids),
                self.max_pipeline_rows,
                None,
                |_| true,
            )
            .await?;
        if found.truncated || !found.scan_complete {
            return Err(parqtel_core::Error::Validation(format!(
                "pipeline reads more than {} spans or the span scan was cut short \
                 (query.max_pipeline_rows); narrow the time range",
                self.max_pipeline_rows
            )));
        }
        Ok(found.spans)
    }

    /// The trace search over any span predicate: it runs on every candidate span
    /// on disk, in the live buffer and from remote writers, before the limit.
    /// `columns` names what `keep` looks at (`None` if it keeps everything), so
    /// disk rows it rejects are not decoded in full.
    pub(super) async fn search_spans(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<&str>,
        limit: usize,
        columns: Option<SpanColumns>,
        keep: impl Fn(&parqtel_core::Span) -> bool + Clone + Send + Sync + 'static,
    ) -> Result<crate::models::TraceQueryResult> {
        let ids = match trace_id_filter {
            Some(value) => match parse_trace_id(value) {
                Some(id) => Some(vec![id]),
                None => {
                    let total: usize = {
                        let idx = self.trace_index.read().await;
                        idx.query(start_ns, end_ns, None)
                            .iter()
                            .map(|b| b.row_count)
                            .sum()
                    };
                    return Ok(crate::models::TraceQueryResult {
                        spans: Vec::new(),
                        execution_time: Instant::now().elapsed(),
                        total_spans_in_range: total,
                        spans_matched: 0,
                        truncated: false,
                        scan_complete: true,
                        spans_examined: 0,
                    });
                }
            },
            None => None,
        };
        self.search_spans_in(start_ns, end_ns, ids, limit, columns, keep)
            .await
    }

    /// As [`Self::search_spans`], restricted to the given trace ids.
    pub(super) async fn search_spans_in(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_ids: Option<Vec<[u8; 16]>>,
        limit: usize,
        columns: Option<SpanColumns>,
        keep: impl Fn(&parqtel_core::Span) -> bool + Clone + Send + Sync + 'static,
    ) -> Result<crate::models::TraceQueryResult> {
        let start_time = Instant::now();
        // Cap blocks scanned to bound I/O — most recent blocks first for
        // relevance. 256 covers a week of hourly blocks or a day of
        // 5-minute log-trace flush intervals (raised from 64 after the
        // multi-block baseline showed coverage loss at scale).
        const MAX_BLOCKS: usize = 256;
        // Physical work cap: spans decoded across all blocks for one search.
        const MAX_SPANS_EXAMINED: usize = 1_000_000;
        let (mut blocks, names) = {
            let idx = self.trace_index.read().await;
            let blocks = idx.query(start_ns, end_ns, None);
            let names = idx.names_for(&blocks);
            (blocks, names)
        };
        // Exact volume from block metadata — the row_count of every block
        // overlapping the range. Never requires decoding a single span.
        let total_spans_in_range: usize = blocks.iter().map(|b| b.row_count).sum();
        // Probed once per buffered span, so the hasher matters.
        let id_set: Option<std::collections::HashSet<[u8; 16], ahash::RandomState>> =
            trace_ids.as_ref().map(|ids| ids.iter().copied().collect());
        // The predicate runs on every candidate while scanning, before any limit.
        // A trace-id lookup is the same idea at row level: the scanner prunes on
        // it before decoding.
        blocks.reverse();
        let dropped_blocks = blocks.len().saturating_sub(MAX_BLOCKS);
        blocks.truncate(MAX_BLOCKS);

        // The newest `limit + 1` matches: one extra tells a full result from a
        // result that merely has more matches than the limit.
        let want = limit.saturating_add(1);
        let disk = if blocks.is_empty() {
            parqtel_core::storage::TraceSearch {
                complete: true,
                ..Default::default()
            }
        } else {
            Scanner::search_traces_in(
                blocks,
                SpanScan {
                    start_ns,
                    end_ns,
                    limit: want,
                    signal: SpanParts {
                        trace_ids: trace_ids.clone(),
                        examine_cap: MAX_SPANS_EXAMINED,
                        residual: columns,
                        requested: None,
                        keep: std::sync::Arc::new(keep.clone()),
                    },
                },
            )
            .await?
        };

        // Live spans. Buffered spans cannot overlap flushed blocks: the buffer is
        // drained once a flush is indexed. Remote rows are another node's unflushed
        // spans. Both pass the same trace-id and span predicate as disk rows.
        let mut spans = disk.spans;
        // Live spans are de-duplicated against each other and the disk result by
        // (trace, span) before they are counted: a span on this node and on a
        // writer, from a retried export, is one span.
        let mut seen: parqtel_core::buffer::SeenSpans =
            spans.iter().map(|s| (s.trace_id, s.span_id)).collect();
        let wanted = |span: &parqtel_core::Span| {
            id_set
                .as_ref()
                .is_none_or(|ids| ids.contains(&span.trace_id))
                && keep(span)
        };
        // Only the newest `want` buffered matches are copied out.
        let (buffered, mut live_matched) = self
            .buffer
            .scan_newest_spans(start_ns, end_ns, want, &mut seen, wanted)
            .await;
        spans.extend(buffered);
        for span in self.remote_spans(start_ns, end_ns, names).await {
            if wanted(&span) && seen.insert((span.trace_id, span.span_id)) {
                live_matched += 1;
                spans.push(span);
            }
        }
        // Newest first; equal start times fall back to trace and span id, so the
        // same data always keeps the same spans.
        spans.sort_by(|a, b| {
            b.start_time_ns
                .cmp(&a.start_time_ns)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
                .then_with(|| a.span_id.cmp(&b.span_id))
        });

        // Incomplete means the scan did not read everything in range: blocks were
        // cut by the block cap, a block could not be read, or the examine cap
        // ended it. That is independent of whether more matches than `limit` exist.
        let complete = disk.complete && dropped_blocks == 0;
        let truncated = spans.len() > limit;
        // Blocks that cannot hold a newer match than the `limit + 1` already in
        // hand are skipped, so the disk count is the matches among the spans read.
        // It is exact only when every candidate was read, which an early stop does
        // not do. What is safe to say: at least this many matched.
        let spans_matched = disk.matched + live_matched;
        spans.truncate(limit);

        Ok(crate::models::TraceQueryResult {
            spans,
            execution_time: start_time.elapsed(),
            total_spans_in_range,
            spans_matched,
            truncated,
            scan_complete: complete,
            spans_examined: disk.examined,
        })
    }
}

/// A span as a pipeline row, with the fields ParqtelQL names.
pub(super) fn span_row(s: &parqtel_core::Span) -> Row {
    use serde_json::json;
    let mut fields = std::collections::BTreeMap::new();
    fields.insert("timestamp_ns".to_string(), json!(s.start_time_ns));
    fields.insert("name".to_string(), json!(s.name));
    fields.insert("trace_id".to_string(), json!(hex::encode(s.trace_id)));
    fields.insert(
        "duration_ms".to_string(),
        json!(s.duration_ns() as f64 / 1_000_000.0),
    );
    fields.insert(
        "status".to_string(),
        json!(match s.status.code {
            2 => "ERROR",
            1 => "OK",
            _ => "UNSET",
        }),
    );
    fields.insert(
        "kind".to_string(),
        json!(match s.kind {
            1 => "internal",
            2 => "server",
            3 => "client",
            4 => "producer",
            5 => "consumer",
            _ => "unspecified",
        }),
    );
    for (k, v) in s.attributes.iter() {
        fields.insert(k.to_string(), json!(v));
    }
    if let Some(svc) = s.attributes.get("service.name") {
        fields.insert("service".to_string(), json!(svc));
    }
    Row { fields }
}

fn parse_trace_id(value: &str) -> Option<[u8; 16]> {
    hex::decode(value).ok()?.try_into().ok()
}
