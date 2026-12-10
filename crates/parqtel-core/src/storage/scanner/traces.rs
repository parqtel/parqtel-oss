//! Trace scans.

use super::pruning::{
    page_ranges_in_time, project_present, restrict_to_ranges, row_groups_in_range,
};
use super::Scanner;
use super::{acquire_scan_slot, record_scan_block, record_scan_output, scan_slot_limit};
use crate::error::{Error, Result};
use crate::models::storage::{BlockMetadata, StorageModel};
use crate::models::traces::Span;
use arrow_array::{Array, BinaryArray, FixedSizeBinaryArray, TimestampNanosecondArray};
use futures::{stream, StreamExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::PageIndexPolicy;

/// What phase one of a trace block scan found: the open block and the file rows
/// (timestamp, row) inside the window.
struct TracePhaseOne {
    file: std::fs::File,
    metadata: std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
    options: ArrowReaderOptions,
    selected: Vec<(i64, u64)>,
}

/// Coalesces sorted file-row indices into ascending, non-overlapping ranges.
fn row_ranges(rows: &[(i64, u64)]) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (_, row) in rows {
        match out.last_mut() {
            Some(last) if last.1 == *row => last.1 = *row + 1,
            _ => out.push((*row, *row + 1)),
        }
    }
    out
}

impl Scanner {
    /// Scans a set of blocks for spans matching a time range.
    /// Uses bounded concurrency and graceful error handling — a single corrupted
    /// block will not crash the process or abort the entire query.
    pub async fn scan_traces(
        blocks: Vec<BlockMetadata>,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
    ) -> Result<Vec<Span>> {
        Self::scan_traces_filtered(blocks, start_ns, end_ns, limit, None).await
    }

    /// Scans spans, applying an optional trace-ID predicate before the result cap.
    pub async fn scan_traces_filtered(
        blocks: Vec<BlockMetadata>,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
        trace_id_filter: Option<[u8; 16]>,
    ) -> Result<Vec<Span>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let block_count = blocks.len();
        let started = std::time::Instant::now();
        let mut admission_wait = std::time::Duration::ZERO;
        // Keep block priority without starting the rest of a wide search after
        // the result cap is filled. Only this window can have work in flight.
        let tasks = stream::iter(blocks)
            .map(|block| async move {
                let waiting = std::time::Instant::now();
                let permit = acquire_scan_slot().await?;
                let waited = waiting.elapsed();
                let spans = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    record_scan_block(&block.path);
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        Self::scan_trace_block(&block, start_ns, end_ns, limit, trace_id_filter)
                    }))
                    .unwrap_or_else(|_| {
                        tracing::error!("Panic scanning trace block: {:?} — skipping", block.path);
                        Ok(Vec::new())
                    })
                })
                .await
                .map_err(|e| Error::Internal(e.to_string()))??;
                Ok::<_, Error>((spans, waited))
            })
            .buffered(scan_slot_limit());
        tokio::pin!(tasks);

        let mut all_spans = Vec::with_capacity(limit.min(10_000));
        while let Some(result) = tasks.next().await {
            let (spans, waited) = result?;
            admission_wait += waited;
            all_spans.extend(spans);
            if all_spans.len() >= limit {
                break;
            }
        }
        all_spans.sort_by_key(|s| s.start_time_ns);
        all_spans.truncate(limit);
        record_scan_output(0, all_spans.len());
        tracing::debug!(
            blocks = block_count,
            spans = all_spans.len(),
            trace_id_filtered = trace_id_filter.is_some(),
            admission_wait_ms = admission_wait.as_millis(),
            duration_ms = started.elapsed().as_millis(),
            "trace scan complete"
        );
        Ok(all_spans)
    }

    /// Phase one of a block scan: finds the file rows whose start time is in the
    /// window (and whose trace id matches, when given), reading only those two
    /// columns.
    ///
    /// `stop_at` ends the pass once that many rows were taken, in file order. A
    /// caller that must judge every candidate, or needs the newest rows, passes
    /// `None`: stopping early would cap candidates before they are tested.
    /// `None` back means the block is missing or holds nothing in range.
    fn trace_phase_one(
        meta: &BlockMetadata,
        start_ns: i64,
        end_ns: i64,
        stop_at: Option<usize>,
        trace_id_filter: Option<[u8; 16]>,
    ) -> Result<Option<TracePhaseOne>> {
        let file = match crate::storage::block_store::open(&meta.path) {
            Ok(f) => f,
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!("Trace block file not found, skipping: {:?}", meta.path);
                return Ok(None);
            }
            Err(e) => return Err(e),
        };

        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let base = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file.try_clone().map_err(Error::Io)?,
            options.clone(),
        )
        .map_err(|e| Error::Parquet(e.to_string()))?;
        let metadata = base.metadata().clone();
        let parquet_schema = base.parquet_schema().clone();

        // Row groups and pages that can hold a row in the window.
        let groups = match row_groups_in_range(&metadata, "start_time_ns", start_ns, end_ns) {
            Some(groups) if groups.is_empty() => return Ok(None),
            Some(groups) => Some(groups),
            None => None,
        };
        let page_ranges = groups.as_ref().and_then(|groups| {
            page_ranges_in_time(&metadata, "start_time_ns", start_ns, end_ns, groups)
        });
        if matches!(&page_ranges, Some(ranges) if ranges.is_empty()) {
            return Ok(None);
        }

        // File-row ranges the reader will yield, used to turn a batch row back
        // into a file row for the second pass.
        let source_ranges: Vec<(u64, u64)> = if let Some(ranges) = &page_ranges {
            ranges.clone()
        } else if let Some(groups) = &groups {
            let mut starts = Vec::with_capacity(metadata.num_row_groups());
            let mut at = 0u64;
            for rg in metadata.row_groups() {
                starts.push(at);
                at += rg.num_rows().max(0) as u64;
            }
            groups
                .iter()
                .map(|g| {
                    let start = starts[*g];
                    (
                        start,
                        start + metadata.row_group(*g).num_rows().max(0) as u64,
                    )
                })
                .collect()
        } else {
            let rows = metadata.file_metadata().num_rows().max(0) as u64;
            vec![(0, rows)]
        };

        // Phase one: timestamp and trace id only. Attributes, events and links
        // stay encoded for rows that cannot match.
        let columns = project_present(&parquet_schema, &["start_time_ns", "trace_id"]);
        if columns.len() != 2 {
            return Err(Error::Arrow(
                "trace block is missing start_time_ns or trace_id".into(),
            ));
        }
        let mask = parquet::arrow::ProjectionMask::leaves(&parquet_schema, columns);
        let phase_one = if let Some(ranges) = &page_ranges {
            restrict_to_ranges(base, ranges)
        } else if let Some(groups) = &groups {
            base.with_row_groups(groups.clone())
        } else {
            base
        };
        let reader = phase_one
            .with_projection(mask)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut selected: Vec<(i64, u64)> = Vec::new();
        let mut source_idx = 0usize;
        let mut next_row = source_ranges.first().map_or(0, |r| r.0);
        for record_batch in reader {
            let record_batch = match record_batch {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("Error reading chunk from {:?}: {} — skipping", meta.path, e);
                    continue;
                }
            };
            let ts_idx = record_batch
                .schema()
                .index_of("start_time_ns")
                .map_err(|_| Error::Arrow("Missing start_time_ns column".into()))?;
            let ts_arr = record_batch
                .column(ts_idx)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid start_time_ns column".into()))?;
            let trace_ids = match trace_id_filter {
                Some(_) => {
                    let index = record_batch
                        .schema()
                        .index_of("trace_id")
                        .map_err(|_| Error::Arrow("Missing trace_id column".into()))?;
                    Some(record_batch.column(index))
                }
                None => None,
            };
            for row in 0..record_batch.num_rows() {
                while source_idx + 1 < source_ranges.len()
                    && next_row >= source_ranges[source_idx].1
                {
                    source_idx += 1;
                    next_row = source_ranges[source_idx].0;
                }
                let file_row = next_row;
                next_row += 1;
                let start_time_ns = ts_arr.value(row);
                if start_time_ns < start_ns || start_time_ns > end_ns {
                    continue;
                }
                if let (Some(target), Some(column)) = (trace_id_filter, trace_ids) {
                    let matches =
                        if let Some(ids) = column.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                            !ids.is_null(row) && ids.value(row) == target.as_slice()
                        } else if let Some(ids) = column.as_any().downcast_ref::<BinaryArray>() {
                            !ids.is_null(row) && ids.value(row) == target.as_slice()
                        } else {
                            return Err(Error::Arrow("Invalid trace_id column".into()));
                        };
                    if !matches {
                        continue;
                    }
                }
                selected.push((start_time_ns, file_row));
                if stop_at.is_some_and(|n| selected.len() >= n) {
                    break;
                }
            }
            if stop_at.is_some_and(|n| selected.len() >= n) {
                break;
            }
        }
        if selected.is_empty() {
            return Ok(None);
        }
        Ok(Some(TracePhaseOne {
            file,
            metadata,
            options,
            selected,
        }))
    }

    fn scan_trace_block(
        meta: &BlockMetadata,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
        trace_id_filter: Option<[u8; 16]>,
    ) -> Result<Vec<Span>> {
        let Some(TracePhaseOne {
            file,
            metadata,
            options,
            mut selected,
        }) = Self::trace_phase_one(
            meta,
            start_ns,
            end_ns,
            trace_id_filter.is_none().then_some(limit),
            trace_id_filter,
        )?
        else {
            return Ok(Vec::new());
        };
        if trace_id_filter.is_some() && selected.len() > limit {
            selected.sort_by_key(|(ts, row)| (std::cmp::Reverse(*ts), *row));
            selected.truncate(limit);
        }
        selected.sort_by_key(|(_, row)| *row);
        let selected_ranges = row_ranges(&selected);

        let mut spans = Self::decode_trace_rows(meta, file, metadata, options, &selected_ranges)?;
        spans.sort_by_key(|s| s.start_time_ns);
        if trace_id_filter.is_some() && spans.len() > limit {
            spans.truncate(limit);
        }
        Ok(spans)
    }

    /// Phase two: decodes every column of exactly the rows in `ranges`.
    fn decode_trace_rows(
        meta: &BlockMetadata,
        file: std::fs::File,
        metadata: std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
        options: ArrowReaderOptions,
        selected_ranges: &[(u64, u64)],
    ) -> Result<Vec<Span>> {
        let arrow_meta = ArrowReaderMetadata::try_new(metadata, options)
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, arrow_meta);
        let builder = if !selected_ranges.is_empty() {
            restrict_to_ranges(builder, selected_ranges)
        } else {
            builder
        };
        let reader = builder.build().map_err(|e| Error::Parquet(e.to_string()))?;

        let mut spans = Vec::new();
        for record_batch in reader {
            let record_batch = match record_batch {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("Error reading chunk from {:?}: {} - skipping", meta.path, e);
                    continue;
                }
            };
            for row in 0..record_batch.num_rows() {
                match StorageModel::row_to_span(&record_batch, row) {
                    Ok(span) => spans.push(span),
                    Err(e) => {
                        tracing::debug!("Skipping malformed span row in {:?}: {}", meta.path, e);
                    }
                }
            }
        }
        Ok(spans)
    }

    /// Searches spans, applying `keep` to every candidate **before** any limit.
    ///
    /// Each block's in-window rows are decoded in chunks of `chunk_rows` and
    /// tested; only matches are retained, as the `want` newest (start time, then
    /// trace id and span id as a deterministic tie-break). `examine_cap` bounds
    /// the spans decoded across all blocks. Hitting it stops the scan and reports
    /// `complete = false`; the result is then a correct answer over the blocks
    /// examined so far, not over the whole range. `keep` runs on the blocking
    /// pool, so it must be cheap and must not block.
    pub async fn search_traces<F>(
        blocks: Vec<BlockMetadata>,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<[u8; 16]>,
        want: usize,
        examine_cap: usize,
        keep: std::sync::Arc<F>,
    ) -> Result<TraceSearch>
    where
        F: Fn(&Span) -> bool + Send + Sync + 'static,
    {
        const CHUNK_ROWS: usize = 4096;
        if want == 0 {
            return Ok(TraceSearch::default());
        }
        // One budget for the whole search: every block claims the rows it will
        // decode from it first, so concurrent blocks cannot each spend a full cap.
        let budget = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(examine_cap));
        let tasks = stream::iter(blocks)
            .map(|block| {
                let keep = std::sync::Arc::clone(&keep);
                let budget = std::sync::Arc::clone(&budget);
                async move {
                    // Nothing left to spend: leave the block unopened. Whether it
                    // held a match is unknown, so it counts as unread.
                    if budget.load(std::sync::atomic::Ordering::Acquire) == 0 {
                        return Ok(BlockSearch {
                            exhausted: true,
                            ..Default::default()
                        });
                    }
                    let permit = acquire_scan_slot().await?;
                    tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        record_scan_block(&block.path);
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            Self::search_trace_block(
                                &block,
                                start_ns,
                                end_ns,
                                trace_id_filter,
                                want,
                                CHUNK_ROWS,
                                &budget,
                                &*keep,
                            )
                        }))
                        .unwrap_or_else(|_| {
                            tracing::error!(
                                "Panic scanning trace block: {:?} - skipping",
                                block.path
                            );
                            // A block that panicked was not read: say so rather
                            // than let the search count it as scanned.
                            Ok(BlockSearch {
                                exhausted: true,
                                ..Default::default()
                            })
                        })
                    })
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))?
                }
            })
            .buffered(scan_slot_limit());
        tokio::pin!(tasks);

        let mut out = TraceSearch {
            complete: true,
            ..Default::default()
        };
        let mut best: Vec<Span> = Vec::new();
        while let Some(result) = tasks.next().await {
            let block = result?;
            out.examined += block.examined;
            out.matched += block.matched;
            best.extend(block.best);
            newest_first(&mut best);
            best.truncate(want);
            if block.exhausted {
                // Rows in range were left undecoded, by the shared budget or a
                // failure. What remains unread can hold a match.
                out.complete = false;
            }
        }
        out.spans = best;
        record_scan_output(0, out.spans.len());
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn search_trace_block(
        meta: &BlockMetadata,
        start_ns: i64,
        end_ns: i64,
        trace_id_filter: Option<[u8; 16]>,
        want: usize,
        chunk_rows: usize,
        budget: &std::sync::atomic::AtomicUsize,
        keep: &dyn Fn(&Span) -> bool,
    ) -> Result<BlockSearch> {
        use std::sync::atomic::Ordering;
        let Some(TracePhaseOne {
            file,
            metadata,
            options,
            mut selected,
        }) = Self::trace_phase_one(meta, start_ns, end_ns, None, trace_id_filter)?
        else {
            return Ok(BlockSearch::default());
        };
        // Newest rows first, so the examine cap spends its budget where a debug
        // session looks first. Ties break on file row for determinism.
        selected.sort_by_key(|(ts, row)| (std::cmp::Reverse(*ts), *row));
        let mut found = BlockSearch::default();
        for chunk in selected.chunks(chunk_rows.max(1)) {
            // Claim rows from the shared budget before decoding them.
            let take = budget
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                    Some(left.saturating_sub(chunk.len()))
                })
                .map_or(0, |left| left.min(chunk.len()));
            if take == 0 {
                break;
            }
            let mut rows: Vec<(i64, u64)> = chunk[..take].to_vec();
            rows.sort_by_key(|(_, row)| *row);
            let ranges = row_ranges(&rows);
            let spans = Self::decode_trace_rows(
                meta,
                file.try_clone().map_err(Error::Io)?,
                metadata.clone(),
                options.clone(),
                &ranges,
            )?;
            found.examined += take;
            for span in spans.into_iter().filter(|s| keep(s)) {
                found.matched += 1;
                found.best.push(span);
            }
            newest_first(&mut found.best);
            found.best.truncate(want);
        }
        // Rows in the window that were never decoded: the budget ended first.
        found.exhausted = found.examined < selected.len();
        Ok(found)
    }
}

/// Orders spans newest first; equal start times fall back to trace and span id so
/// the same input always keeps the same spans.
fn newest_first(spans: &mut [Span]) {
    spans.sort_by(|a, b| {
        b.start_time_ns
            .cmp(&a.start_time_ns)
            .then_with(|| a.trace_id.cmp(&b.trace_id))
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
}

/// One block's contribution to a trace search.
#[derive(Debug, Default)]
struct BlockSearch {
    best: Vec<Span>,
    examined: usize,
    matched: usize,
    /// In-window rows were left undecoded (budget) or the block was not read at
    /// all (panic).
    exhausted: bool,
}

/// Result of [`Scanner::search_traces`].
#[derive(Debug, Default)]
pub struct TraceSearch {
    /// The newest `want` matching spans, newest first.
    pub spans: Vec<Span>,
    /// Spans decoded and tested.
    pub examined: usize,
    /// Spans that matched among those examined. Exact only when `complete`.
    pub matched: usize,
    /// False when `examine_cap` ended the scan before every block was read.
    pub complete: bool,
}
