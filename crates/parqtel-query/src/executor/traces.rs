//! Trace queries.

use super::QueryExecutor;
use crate::pipeline_exec::Row;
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
        use serde_json::json;
        // Every span in range, or an error: a pipeline that aggregates over a
        // silently partial set would report numbers that look complete.
        let spans = self.pipeline_spans(start_ns, end_ns).await?;
        let filter = first_filter
            .as_ref()
            .map(crate::pipeline_exec::PreparedRowPredicate::new);
        let mut rows = Vec::with_capacity(spans.len());
        for s in spans {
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
            let row = Row { fields };
            if filter.as_ref().is_none_or(|f| f.matches(&row)) {
                rows.push(row);
            }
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
        let start_time = Instant::now();
        // Cap blocks scanned to bound I/O — most recent blocks first for
        // relevance. 256 covers a week of hourly blocks or a day of
        // 5-minute log-trace flush intervals (raised from 64 after the
        // multi-block baseline showed coverage loss at scale).
        const MAX_BLOCKS: usize = 256;
        // Physical work cap: spans decoded across all blocks for one search.
        const MAX_SPANS_EXAMINED: usize = 1_000_000;
        let mut blocks = {
            let idx = self.trace_index.read().await;
            idx.query(start_ns, end_ns, None)
        };
        // Exact volume from block metadata — the row_count of every block
        // overlapping the range. Never requires decoding a single span.
        let total_spans_in_range: usize = blocks.iter().map(|b| b.row_count).sum();
        let trace_id = match trace_id_filter {
            Some(value) => match parse_trace_id(value) {
                Some(id) => Some(id),
                None => {
                    return Ok(crate::models::TraceQueryResult {
                        spans: Vec::new(),
                        execution_time: start_time.elapsed(),
                        total_spans_in_range,
                        spans_matched: 0,
                        truncated: false,
                        scan_complete: true,
                        spans_examined: 0,
                    });
                }
            },
            None => None,
        };

        // The span predicate runs on every candidate while scanning, before any
        // limit. It is prepared once, so clause regexes compile once, not per
        // span. A trace-id lookup is the same idea at row level: the scanner
        // prunes on it before decoding.
        let prepared = std::sync::Arc::new(filter.map(crate::logql::PreparedSpanQuery::new));
        let keep = {
            let prepared = std::sync::Arc::clone(&prepared);
            move |span: &parqtel_core::Span| match prepared.as_ref() {
                Some(p) => p.matches(span),
                None => true,
            }
        };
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
            Scanner::search_traces(
                blocks,
                start_ns,
                end_ns,
                trace_id,
                want,
                MAX_SPANS_EXAMINED,
                std::sync::Arc::new(keep.clone()),
            )
            .await?
        };

        // Live spans. Buffered spans cannot overlap flushed blocks: the buffer is
        // drained once a flush is indexed. Remote rows are another node's unflushed
        // spans. Both pass the same trace-id and span predicate as disk rows.
        let mut spans = disk.spans;
        let mut matched = disk.matched;
        for span in self
            .buffer
            .scan_spans(start_ns, end_ns)
            .await
            .into_iter()
            .chain(self.remote_spans(start_ns, end_ns).await)
        {
            if trace_id.is_some_and(|id| span.trace_id != id) || !keep(&span) {
                continue;
            }
            matched += 1;
            spans.push(span);
        }
        // Newest first; equal start times fall back to trace and span id, so the
        // same data always keeps the same spans.
        spans.sort_by(|a, b| {
            b.start_time_ns
                .cmp(&a.start_time_ns)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
                .then_with(|| a.span_id.cmp(&b.span_id))
        });
        // The same span can be on this node and a writer when an export is retried.
        let mut seen = std::collections::HashSet::new();
        spans.retain(|s| seen.insert((s.trace_id, s.span_id)));

        // Incomplete means the scan did not read everything in range: blocks were
        // cut by the block cap or the examine cap. That is independent of whether
        // more matches than `limit` exist.
        let complete = disk.complete && dropped_blocks == 0;
        let truncated = spans.len() > limit;
        let spans_matched = spans.len().max(if complete { matched } else { 0 });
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

fn parse_trace_id(value: &str) -> Option<[u8; 16]> {
    hex::decode(value).ok()?.try_into().ok()
}
