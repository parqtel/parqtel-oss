//! Trace scans.

use super::pruning::{
    page_ranges_in_time, prefetch_columns, project_present, restrict_to_ranges,
    row_groups_in_range, row_groups_matching_trace_ids,
};
use super::ScanRequest;
use super::Scanner;
use super::{
    acquire_scan_slot, check_cancelled, record_scan_block, record_scan_output, scan_slot_limit,
};
use crate::error::{Error, Result};
use crate::models::storage::{BlockMetadata, StorageModel};
use crate::models::traces::Span;
use arrow_array::{Array, BinaryArray, FixedSizeBinaryArray, TimestampNanosecondArray};
use futures::{stream, StreamExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowFilter,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

/// A span search's row filter.
type SpanFilter = std::sync::Arc<dyn Fn(&Span) -> bool + Send + Sync>;

/// What phase one of a trace block scan found: the open block and the file rows
/// (timestamp, row) inside the window.
struct TracePhaseOne {
    file: crate::storage::block_source::BlockSource,
    metadata: std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
    options: ArrowReaderOptions,
    selected: Vec<(i64, u64)>,
}

/// The columns a span filter may look at without the attributes.
const SPAN_CORE_COLUMNS: [&str; 8] = [
    "parent_span_id",
    "span_id",
    "span_name",
    "span_kind",
    "start_time_ns",
    "end_time_ns",
    "status_code",
    "trace_id",
];

/// Span columns short of the whole row, for filters and for callers that read
/// only part of a span. Neither includes events, links, the status message,
/// trace state or flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SpanColumns {
    /// Ids (parent included), name, kind, times and status code.
    Core,
    /// The above and the attributes.
    Attributes,
}

impl SpanColumns {
    fn names(self) -> Vec<&'static str> {
        let mut names = SPAN_CORE_COLUMNS.to_vec();
        if self == Self::Attributes {
            names.push("attributes");
            // The correlation columns are attributes too.
            names.extend(
                super::LOG_LABEL_COLUMNS
                    .iter()
                    .filter(|c| !matches!(**c, "attributes" | "resource_attributes")),
            );
        }
        names
    }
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
                    let _permit = permit.enter();
                    record_scan_block(&block.path, block.row_count);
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
        trace_ids: Option<&[[u8; 16]]>,
    ) -> Result<Option<TracePhaseOne>> {
        let file = match crate::storage::block_store::open_source(&meta.path, meta.size_bytes) {
            Ok(f) => f,
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                super::record_missing_block(&meta.path);
                return Ok(None);
            }
            Err(e) => return Err(e),
        };

        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let base =
            ParquetRecordBatchReaderBuilder::try_new_with_options(file.clone(), options.clone())
                .map_err(|e| Error::Parquet(e.to_string()))?;
        let metadata = base.metadata().clone();
        let parquet_schema = base.parquet_schema().clone();

        // Row groups and pages that can hold a row in the window.
        let groups = match row_groups_in_range(&metadata, "start_time_ns", start_ns, end_ns) {
            Some(groups) if groups.is_empty() => return Ok(None),
            Some(groups) => Some(groups),
            None => None,
        };
        // A trace-id lookup also drops row groups whose bloom filter rules the
        // id out. The decoded comparison below stays the final judge.
        let groups = match trace_ids {
            Some(ids) => {
                let candidates = groups
                    .unwrap_or_else(|| (0..metadata.num_row_groups()).collect::<Vec<usize>>());
                let kept = row_groups_matching_trace_ids(&base, &candidates, "trace_id", ids);
                if kept.is_empty() {
                    return Ok(None);
                }
                Some(kept)
            }
            None => groups,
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
        // A pass that stops at `stop_at` rows reads no further than them.
        let mut left = stop_at.map_or(u64::MAX, |n| n as u64);
        let planned: Vec<(u64, u64)> = source_ranges
            .iter()
            .map(|&(a, b)| {
                let end = b.min(a.saturating_add(left));
                left -= end - a;
                (a, end)
            })
            .filter(|(a, b)| a < b)
            .collect();
        prefetch_columns(&file, &metadata, &planned, Some(&columns))?;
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
            check_cancelled()?;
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
            let id_column = match trace_ids {
                Some(_) => {
                    let index = record_batch
                        .schema()
                        .index_of("trace_id")
                        .map_err(|_| Error::Arrow("Missing trace_id column".into()))?;
                    Some(record_batch.column(index))
                }
                None => None,
            };
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                record_batch.num_rows() as u64,
            );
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
                if let (Some(targets), Some(column)) = (trace_ids, id_column) {
                    let value: Option<&[u8]> =
                        if let Some(ids) = column.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                            (!ids.is_null(row)).then(|| ids.value(row))
                        } else if let Some(ids) = column.as_any().downcast_ref::<BinaryArray>() {
                            (!ids.is_null(row)).then(|| ids.value(row))
                        } else {
                            return Err(Error::Arrow("Invalid trace_id column".into()));
                        };
                    // `targets` is sorted: the single-id callers pass one id and
                    // `search_traces_in` sorts and dedups the set once.
                    let found = value
                        .and_then(|v| <[u8; 16]>::try_from(v).ok())
                        .is_some_and(|id| targets.binary_search(&id).is_ok());
                    if !found {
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
        // Flushed blocks are written in start-time order, so the first `limit`
        // in-window rows are the oldest. Compacted blocks are not.
        let time_sorted = !meta
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("traces_l1_"));
        let Some(TracePhaseOne {
            file,
            metadata,
            options,
            mut selected,
        }) = Self::trace_phase_one(
            meta,
            start_ns,
            end_ns,
            (trace_id_filter.is_none() && time_sorted).then_some(limit),
            trace_id_filter.as_ref().map(std::slice::from_ref),
        )?
        else {
            return Ok(Vec::new());
        };
        if selected.len() > limit {
            if trace_id_filter.is_some() {
                selected.sort_by_key(|(ts, row)| (std::cmp::Reverse(*ts), *row));
            } else if !time_sorted {
                // A compacted block is ordered by trace, so file order says
                // nothing about time. An unfiltered scan keeps the oldest rows,
                // as it does on a flushed block.
                selected.sort_by_key(|(ts, row)| (*ts, *row));
            }
            selected.truncate(limit);
        }
        selected.sort_by_key(|(_, row)| *row);
        let selected_ranges = row_ranges(&selected);

        let mut spans =
            Self::decode_trace_rows(meta, file, metadata, options, &selected_ranges, None, None)?;
        spans.sort_by_key(|s| s.start_time_ns);
        if (trace_id_filter.is_some() || !time_sorted) && spans.len() > limit {
            spans.truncate(limit);
        }
        Ok(spans)
    }

    /// Phase two: decodes every column of exactly the rows in `ranges`.
    fn decode_trace_rows(
        meta: &BlockMetadata,
        file: crate::storage::block_source::BlockSource,
        metadata: std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
        options: ArrowReaderOptions,
        selected_ranges: &[(u64, u64)],
        filter: Option<(SpanColumns, SpanFilter)>,
        requested: Option<SpanColumns>,
    ) -> Result<Vec<Span>> {
        let arrow_meta = ArrowReaderMetadata::try_new(metadata, options)
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let source = file.clone();
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, arrow_meta);
        // Columns every selected row is read for: the filtered ones when the
        // read filters first, else all it decodes.
        let first = match (&filter, &requested) {
            (Some((columns, _)), _) | (None, Some(columns)) => {
                Some(project_present(builder.parquet_schema(), &columns.names()))
            }
            (None, None) => None,
        };
        if !selected_ranges.is_empty() {
            prefetch_columns(
                &source,
                builder.metadata(),
                selected_ranges,
                first.as_deref(),
            )?;
        }
        let builder = if !selected_ranges.is_empty() {
            restrict_to_ranges(builder, selected_ranges)
        } else {
            builder
        };
        let predicate = filter.and_then(|(columns, keep)| {
            super::logs::residual_predicate(
                builder.parquet_schema(),
                &columns.names(),
                StorageModel::row_to_span_partial,
                keep,
            )
        });
        let builder = match predicate {
            Some(predicate) => builder.with_row_filter(RowFilter::new(vec![Box::new(predicate)])),
            None => builder,
        };
        // A block lacking a requested column is read whole.
        let projected = requested.and_then(|columns| {
            let names = columns.names();
            let found = project_present(builder.parquet_schema(), &names);
            (found.len() == names.len())
                .then(|| ProjectionMask::leaves(builder.parquet_schema(), found))
        });
        let (builder, decode): (_, fn(&_, usize) -> Result<Span>) = match projected {
            Some(mask) => (
                builder.with_projection(mask),
                StorageModel::row_to_span_partial,
            ),
            None => (builder, StorageModel::row_to_span),
        };
        let reader = builder.build().map_err(|e| Error::Parquet(e.to_string()))?;

        let mut spans = Vec::new();
        for record_batch in reader {
            check_cancelled()?;
            let record_batch = match record_batch {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("Error reading chunk from {:?}: {} - skipping", meta.path, e);
                    continue;
                }
            };
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                record_batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(
                record_batch.get_array_memory_size()
                    + record_batch.num_rows() * std::mem::size_of::<Span>(),
            );
            for row in 0..record_batch.num_rows() {
                match decode(&record_batch, row) {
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
    /// Each block's in-window rows are located first from timestamps alone, and
    /// the blocks are then read newest-first by their own newest in-window start.
    /// A block is decoded in chunks, newest rows first, and only matches are
    /// kept, as the `want` newest (start time, then trace id and span id as a
    /// deterministic tie-break).
    ///
    /// Once `want` matches are held, a block whose newest in-window start is older
    /// than the `want`-th best cannot change the answer, so it and every block
    /// after it are skipped: a common match stops early, a rare one reads on.
    /// That bound comes from the rows themselves, not from block metadata, whose
    /// end time is the *end* of a span and says nothing about the newest *start*.
    ///
    /// `examine_cap` bounds the spans decoded across all blocks. Hitting it, a
    /// block that fails to read, or a panic leaves `complete = false`; the result
    /// is then the newest matches among what was read. Blocks skipped because
    /// they cannot hold a newer match do not make the scan incomplete.
    ///
    /// `keep` may read what [`SpanColumns::Attributes`] names and nothing else;
    /// use [`Self::search_traces_in`] to choose.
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
        let ids = trace_id_filter.map(|id| vec![id]);
        let columns = Some(SpanColumns::Attributes);
        Self::search_traces_in(
            blocks,
            SpanScan {
                start_ns,
                end_ns,
                limit: want,
                signal: SpanParts {
                    trace_ids: ids,
                    examine_cap,
                    residual: columns,
                    requested: None,
                    keep,
                },
            },
        )
        .await
    }

    /// As [`Self::search_traces`], for a full [`SpanScan`] request. Row groups
    /// where none of the trace ids can be are dropped by statistics and bloom
    /// filter before they are decoded; the decoded comparison stays the final
    /// judge.
    pub async fn search_traces_in<F>(
        blocks: Vec<BlockMetadata>,
        scan: SpanScan<F>,
    ) -> Result<TraceSearch>
    where
        F: Fn(&Span) -> bool + Send + Sync + 'static,
    {
        let SpanScan {
            start_ns,
            end_ns,
            limit: want,
            signal:
                SpanParts {
                    trace_ids,
                    examine_cap,
                    residual,
                    requested,
                    keep,
                },
        } = scan;
        const CHUNK_ROWS: usize = 4096;
        if want == 0 {
            return Ok(TraceSearch {
                complete: true,
                ..Default::default()
            });
        }
        // Plan: phase one of every block, concurrently, bounded by scan slots.
        let trace_ids = trace_ids.map(|mut ids| {
            ids.sort_unstable();
            ids.dedup();
            std::sync::Arc::new(ids)
        });
        let planned = stream::iter(blocks)
            .map(|block| {
                let trace_ids = trace_ids.clone();
                async move {
                    let permit = acquire_scan_slot().await?;
                    tokio::task::spawn_blocking(move || {
                        let _permit = permit.enter();
                        record_scan_block(&block.path, block.row_count);
                        let plan = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            Self::trace_phase_one(
                                &block,
                                start_ns,
                                end_ns,
                                None,
                                trace_ids.as_deref().map(Vec::as_slice),
                            )
                        }));
                        (block, plan)
                    })
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))
                }
            })
            .buffered(scan_slot_limit())
            .collect::<Vec<_>>()
            .await;

        let mut out = TraceSearch {
            complete: true,
            ..Default::default()
        };
        let mut plans: Vec<(BlockMetadata, TracePhaseOne, i64)> = Vec::new();
        for result in planned {
            match result? {
                (block, Ok(Ok(Some(mut plan)))) => {
                    // Newest rows first, ties on file row, so a block decodes its
                    // best candidates first and the examine cap spends its budget
                    // where a debug session looks first.
                    plan.selected
                        .sort_by_key(|(ts, row)| (std::cmp::Reverse(*ts), *row));
                    let newest = plan.selected[0].0;
                    plans.push((block, plan, newest));
                }
                (_, Ok(Ok(None))) => {}
                (block, Ok(Err(error))) => {
                    tracing::warn!("trace block {:?} unreadable: {error}", block.path);
                    out.complete = false;
                }
                (block, Err(_)) => {
                    tracing::error!("Panic scanning trace block: {:?} - skipping", block.path);
                    out.complete = false;
                }
            }
        }
        // Newest block first. Equal newest starts keep their given order.
        plans.sort_by_key(|(_, _, newest)| std::cmp::Reverse(*newest));

        let mut best: Vec<Span> = Vec::new();
        let mut budget = examine_cap;
        for (block, plan, newest) in plans {
            // The want-th best match so far is newer than anything this block
            // (and, being sorted, every later one) can offer.
            if best.len() >= want && best[want - 1].start_time_ns > newest {
                break;
            }
            if budget == 0 {
                out.complete = false;
                break;
            }
            let keep: SpanFilter = keep.clone();
            let spend = budget;
            let permit = acquire_scan_slot().await?;
            let found = tokio::task::spawn_blocking(move || {
                let _permit = permit.enter();
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let columns = (residual, requested);
                    Self::search_planned_block(
                        &block, plan, want, CHUNK_ROWS, spend, columns, &keep,
                    )
                }))
            })
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
            match found {
                Ok(Ok(found)) => {
                    budget -= found.examined;
                    out.examined += found.examined;
                    out.matched += found.matched;
                    best.extend(found.best);
                    newest_first(&mut best);
                    best.truncate(want);
                    if found.exhausted {
                        out.complete = false;
                    }
                }
                Ok(Err(error)) => {
                    tracing::warn!("trace block unreadable during search: {error}");
                    out.complete = false;
                }
                Err(_) => {
                    tracing::error!("Panic searching a trace block - skipping");
                    out.complete = false;
                }
            }
        }
        out.spans = best;
        record_scan_output(0, out.spans.len());
        Ok(out)
    }

    /// Decodes one planned block's candidates, newest first, in chunks, spending
    /// at most `budget` rows. `exhausted` is set when in-window rows were left
    /// undecoded.
    fn search_planned_block(
        meta: &BlockMetadata,
        plan: TracePhaseOne,
        want: usize,
        chunk_rows: usize,
        budget: usize,
        (residual, requested): (Option<SpanColumns>, Option<SpanColumns>),
        keep: &SpanFilter,
    ) -> Result<BlockSearch> {
        let TracePhaseOne {
            file,
            metadata,
            options,
            selected,
        } = plan;
        let mut found = BlockSearch::default();
        for chunk in selected.chunks(chunk_rows.max(1)) {
            check_cancelled()?;
            // Once want matches are held, rows older than the want-th cannot
            // improve the answer; the block is sorted, so none after do either.
            if found.best.len() >= want && found.best[want - 1].start_time_ns > chunk[0].0 {
                return Ok(found);
            }
            let take = chunk.len().min(budget - found.examined);
            if take == 0 {
                break;
            }
            let mut rows: Vec<(i64, u64)> = chunk[..take].to_vec();
            rows.sort_by_key(|(_, row)| *row);
            let spans = Self::decode_trace_rows(
                meta,
                file.clone(),
                metadata.clone(),
                options.clone(),
                &row_ranges(&rows),
                residual
                    .filter(|_| found.matched * 2 <= found.examined)
                    .map(|columns| (columns, keep.clone())),
                // The full decode carries what `keep` judges again.
                requested.map(|columns| columns.max(residual.unwrap_or(columns))),
            )?;
            found.examined += take;
            for span in spans.into_iter().filter(|s| keep(s)) {
                found.matched += 1;
                found.best.push(span);
            }
            newest_first(&mut found.best);
            found.best.truncate(want);
        }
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

/// A span search. `limit` is the newest matching spans returned.
pub type SpanScan<F> = ScanRequest<SpanParts<F>>;

/// The span side of a [`ScanRequest`].
pub struct SpanParts<F> {
    /// Only spans of these traces; `None` means no id restriction. Keep the set
    /// small (the pipeline caps it): each row group's bloom check costs one
    /// lookup per id.
    pub trace_ids: Option<Vec<[u8; 16]>>,
    /// Spans decoded and tested across all blocks, at most.
    pub examine_cap: usize,
    /// What `keep` looks at, so it can run before the other columns are read.
    /// `None` skips that pass.
    pub residual: Option<SpanColumns>,
    /// What the caller reads from the spans returned; the rest stays empty.
    /// `None` returns whole spans. `keep` sees no more than this and
    /// `residual` name.
    pub requested: Option<SpanColumns>,
    /// Decides each span.
    pub keep: std::sync::Arc<F>,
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
