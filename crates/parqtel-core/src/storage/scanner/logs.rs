//! Log scans: column prefilter, skip-index ranges and the two-phase scan.

use super::block::{open_block, OpenedBlock};
use super::keep_newest_blocks;
use super::pruning::{
    page_ranges_in_time, plan_row_selection, project_present, restrict_to_ranges,
    row_groups_in_range,
};
use super::ScanRequest;
use super::Scanner;
use super::{
    acquire_scan_slot, check_cancelled, max_scan_blocks, prefetch_block_footers, probe_blocks,
    record_scan_block, record_scan_output, scan_slot_limit, ScanPermit, SCAN_BATCH_ROWS,
};
use crate::error::{Error, Result};
use crate::models::logs::LogRecord;
use crate::models::storage::{BlockMetadata, StorageModel};
use arrow_array::{Array, TimestampNanosecondArray};
use futures::{stream, StreamExt};
use parquet::arrow::arrow_reader::{
    ArrowPredicate, ArrowPredicateFn, ParquetRecordBatchReaderBuilder, RowFilter,
};
use parquet::arrow::ProjectionMask;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;

/// Drops the blocks whose skip index rules the conditions out, so that only
/// blocks which may hold a match count against `limit`. Returns the survivors in
/// their given (oldest first) order and how many blocks were ruled out. Blocks
/// beyond the probe bound are kept unprobed, so the limit reports them.
async fn prune_blocks(
    blocks: Vec<BlockMetadata>,
    start_ns: i64,
    end_ns: i64,
    prefilter: Option<&LogColumnPrefilter>,
    limit: usize,
) -> Result<(Vec<BlockMetadata>, usize)> {
    // Severity and time alone rarely rule out a whole block, and a list within
    // the limit is read anyway.
    let selective = prefilter.is_some_and(|p| {
        !p.attr_equals.is_empty() || p.body_contains_lower.iter().any(|n| n.len() >= 3)
    });
    let Some(pre) = prefilter.filter(|_| selective && blocks.len() > limit) else {
        return Ok((blocks, 0));
    };
    // The filter files first: a few bytes each, where a footer is a parse.
    let total = blocks.len();
    let pre = pre.clone();
    let permit = acquire_scan_slot().await?;
    let (blocks, pre) = tokio::task::spawn_blocking(move || {
        let _permit = permit.enter();
        let blocks = super::retain_blocks(blocks, |b| {
            crate::storage::block_filter::rules_out(&b.path, b.source(), &pre)
        });
        (blocks, pre)
    })
    .await
    .map_err(|e| Error::Internal(e.to_string()))?;
    let blocks = blocks?;
    let filtered = total - blocks.len();
    super::count(super::Count::BlocksPruned, filtered as u64);
    if blocks.len() <= limit {
        return Ok((blocks, filtered));
    }
    let (blocks, probed) = probe_blocks(blocks, limit, move |opened| {
        log_row_ranges(opened, (0, u64::MAX), start_ns, end_ns, Some(&pre)).is_empty()
    })
    .await?;
    super::count(super::Count::BlocksPruned, probed as u64);
    Ok((blocks, filtered + probed))
}

/// Most rows for which a query takes its counts from the block index.
const MAX_SUMMARY_KEEP: usize = 10_000;

/// Smallest share of a block worth a scan slot of its own. Small under test, so
/// the scan tests run split into parts.
const PART_ROWS: usize = if cfg!(test) {
    4_000
} else {
    16 * SCAN_BATCH_ROWS
};

/// Cuts a block into file-row windows that are scanned side by side, at most
/// `max_parts` of them. The last window is open-ended, so a block whose recorded
/// row count is short loses nothing.
fn row_windows(rows: usize, max_parts: usize) -> impl Iterator<Item = (u64, u64)> {
    let parts = (rows / PART_ROWS).clamp(1, max_parts.max(1));
    let step = rows.div_ceil(parts) as u64;
    (0..parts as u64).map(move |i| {
        let end = if i + 1 == parts as u64 {
            u64::MAX
        } else {
            (i + 1) * step
        };
        (i * step, end)
    })
}

/// Row predicate pushed down into blocking scan tasks.
pub type LogRowFilter = Arc<dyn Fn(&LogRecord) -> bool + Send + Sync>;

/// Conditions on log columns that every matching row must satisfy, so a block
/// scan can reject rows from a few columns before decoding the other sixteen.
///
/// This is a *necessary* condition only: the row predicate still decides every
/// row that passes. Whoever builds one must derive it from conjuncts of that
/// predicate, never from an `OR` or a negation.
#[derive(Debug, Clone, Default)]
pub struct LogColumnPrefilter {
    /// `severity_number >= n`.
    pub min_severity: Option<i32>,
    /// Lowercase needles; the body must contain every one, ASCII-case-insensitively.
    pub body_contains_lower: Vec<String>,
    /// The `service.name` resource attribute must equal every one of these, as
    /// stored in the `service_name` column.
    pub service_equals: Vec<String>,
    /// `name = value` pairs that the row's attributes or resource attributes must
    /// contain. Used only to skip granules; they never decide a row.
    pub attr_equals: Vec<(String, String)>,
    /// The row predicate is *equivalent* to the conditions above, not merely
    /// implied by them. The scan may then count, bucket and rank matching rows
    /// from the prefilter columns alone, and decode the other
    /// columns only for the rows it returns. Set it only when nothing else
    /// constrains a row.
    pub exact: bool,
    /// As `exact`, once the rows are narrowed to those the block's attribute
    /// lists give and the lists are exact for them.
    pub exact_with_lists: bool,
    /// Every column the row filter looks at, besides the time. When set, the
    /// filter first runs on these alone and only passing rows are decoded in
    /// full. A column left out reads as empty there, so list all of them.
    /// Empty runs the filter on whole records only.
    pub residual: Vec<&'static str>,
}

impl LogColumnPrefilter {
    /// Whether this rules nothing out.
    pub fn is_empty(&self) -> bool {
        self.min_severity.is_none()
            && self.body_contains_lower.is_empty()
            && self.service_equals.is_empty()
            && self.attr_equals.is_empty()
    }

    /// The columns a row is judged on before the rest are decoded: the time,
    /// and only what the conditions look at. Bodies are the expensive one.
    fn columns(&self) -> Vec<&'static str> {
        let mut columns = vec!["timestamp_ns"];
        if self.min_severity.is_some() {
            columns.push("severity_number");
        }
        if !self.body_contains_lower.is_empty() {
            columns.push("body");
        }
        if !self.service_equals.is_empty() {
            columns.push("service_name");
        }
        columns
    }
}

/// The columns that make up a record's attributes and resource attributes.
pub const LOG_LABEL_COLUMNS: [&str; 9] = [
    "attributes",
    "resource_attributes",
    "service_name",
    "service_version",
    "k8s_namespace",
    "k8s_pod_name",
    "k8s_pod_uid",
    "k8s_container_name",
    "k8s_node_name",
];

/// Runs a row filter on a few columns first, so only the rows it passes are
/// decoded in full. `decode` builds the record the filter sees from `names`.
/// `None` when the block lacks one of them.
///
/// Once most rows of the block pass, checking them twice costs more than it
/// saves, so the rest are let through for the filter to judge after decoding.
pub(super) fn residual_predicate<R: 'static>(
    schema: &parquet::schema::types::SchemaDescriptor,
    names: &[&'static str],
    mut decode: impl FnMut(&arrow_array::RecordBatch, usize) -> Result<R> + Send + 'static,
    filter: std::sync::Arc<dyn Fn(&R) -> bool + Send + Sync>,
) -> Option<
    ArrowPredicateFn<
        impl FnMut(
                arrow_array::RecordBatch,
            )
                -> std::result::Result<arrow_array::BooleanArray, arrow_schema::ArrowError>
            + Send
            + 'static,
    >,
> {
    let cols = project_present(schema, names);
    if cols.len() != names.len() {
        return None;
    }
    let mask = ProjectionMask::leaves(schema, cols);
    let (mut seen, mut passed) = (0usize, 0usize);
    Some(ArrowPredicateFn::new(mask, move |batch| {
        if passed * 2 > seen {
            return Ok(vec![true; batch.num_rows()].into());
        }
        let mask = (0..batch.num_rows())
            .map(|row| {
                // A row that will not decode is let through, for the full
                // decode to report.
                Some(decode(&batch, row).map_or(true, |record| filter(&record)))
            })
            .collect::<arrow_array::BooleanArray>();
        seen += mask.len();
        passed += mask.true_count();
        Ok(mask)
    }))
}

/// A log scan. `limit` bounds the records returned; the counts still cover
/// every match. Records are always decoded whole: every caller returns them.
pub type LogScan = ScanRequest<LogParts>;

/// The log side of a [`ScanRequest`].
pub struct LogParts {
    /// Keep the newest `limit` rather than the oldest.
    pub keep_newest: bool,
    /// Decides each row.
    pub filter: Option<LogRowFilter>,
    /// Conditions every matching row meets, used to skip data.
    pub prefilter: Option<LogColumnPrefilter>,
    /// Decode only these columns, for a `filter` that keeps nothing: the
    /// others read as empty. `None` decodes records whole. The prefilter must
    /// then have no `residual`, or the filter would see a row twice.
    pub project: Option<Vec<&'static str>>,
}

/// Aggregate statistics for a counted log scan: the true match count
/// (never capped by `keep`) and 60 ingestion-volume buckets spread over
/// `[start_ns, end_ns]`.
#[derive(Debug, Default)]
pub struct LogScanStats {
    pub total_matched: usize,
    pub volume_buckets: Vec<u64>,
    /// Blocks this scan dispatched (at most the configured limit).
    pub scanned_blocks: usize,
    /// Blocks the query asked for but the scan limit dropped. Nonzero means
    /// the result is incomplete and the query layer must warn.
    pub truncated_blocks: usize,
    pub cost: LogScanCost,
}

/// The work a log scan did, for query diagnostics. Counts only: no values.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct LogScanCost {
    /// Rows the scanned blocks hold, as the block index records them.
    pub block_rows: u64,
    /// Rows left after time statistics and the skip index ruled ranges out.
    pub candidate_rows: u64,
    /// Rows decoded with every column.
    pub decoded_rows: u64,
    /// Block parts scanned.
    pub parts: u64,
    /// Parts answered by the column path, which decodes only the returned rows.
    pub column_path_parts: u64,
    /// Blocks ruled out by their footers, which do not count against the limit.
    pub pruned_blocks: u64,
    /// Blocks answered from their word index, not opened for searching.
    pub indexed_blocks: u64,
    /// Indexed blocks a ranked search did not load again: none of their rows
    /// could reach the best.
    pub bound_skipped_blocks: u64,
    /// Blocks counted from the block index without being opened.
    pub summarised_blocks: u64,
    /// Time spent waiting for a scan slot.
    pub slot_wait_us: u64,
}

impl LogScanCost {
    pub fn add(&mut self, other: LogScanCost) {
        self.block_rows += other.block_rows;
        self.candidate_rows += other.candidate_rows;
        self.decoded_rows += other.decoded_rows;
        self.parts += other.parts;
        self.column_path_parts += other.column_path_parts;
        self.slot_wait_us += other.slot_wait_us;
        self.summarised_blocks += other.summarised_blocks;
        self.pruned_blocks += other.pruned_blocks;
        self.indexed_blocks += other.indexed_blocks;
        self.bound_skipped_blocks += other.bound_skipped_blocks;
    }
}

#[derive(Debug)]
struct RankedLog {
    timestamp_ns: i64,
    order: usize,
    log: LogRecord,
}

impl PartialEq for RankedLog {
    fn eq(&self, other: &Self) -> bool {
        (self.timestamp_ns, self.order) == (other.timestamp_ns, other.order)
    }
}

impl Eq for RankedLog {}

impl PartialOrd for RankedLog {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedLog {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.timestamp_ns, self.order).cmp(&(other.timestamp_ns, other.order))
    }
}

struct LogResultMerger {
    keep: usize,
    keep_newest: bool,
    newest: BinaryHeap<std::cmp::Reverse<RankedLog>>,
    oldest: BinaryHeap<RankedLog>,
    next_order: usize,
    stats: LogScanStats,
}

impl LogResultMerger {
    fn new(keep: usize, keep_newest: bool) -> Self {
        Self {
            keep,
            keep_newest,
            newest: BinaryHeap::new(),
            oldest: BinaryHeap::new(),
            next_order: 0,
            stats: LogScanStats {
                total_matched: 0,
                volume_buckets: vec![0; 60],
                scanned_blocks: 0,
                truncated_blocks: 0,
                cost: LogScanCost::default(),
            },
        }
    }

    fn add(&mut self, logs: Vec<LogRecord>, matched: usize, buckets: Vec<u64>) {
        self.stats.total_matched += matched;
        for (acc, bucket) in self.stats.volume_buckets.iter_mut().zip(buckets) {
            *acc += bucket;
        }

        for log in logs {
            let candidate = RankedLog {
                timestamp_ns: log.timestamp_ns,
                order: self.next_order,
                log,
            };
            self.next_order += 1;

            if self.keep == 0 {
                continue;
            }
            if self.keep_newest {
                if self.newest.len() < self.keep {
                    self.newest.push(std::cmp::Reverse(candidate));
                } else if self.newest.peek().is_some_and(|worst| candidate > worst.0) {
                    let _ = self.newest.pop();
                    self.newest.push(std::cmp::Reverse(candidate));
                }
            } else if self.oldest.len() < self.keep {
                self.oldest.push(candidate);
            } else if self.oldest.peek().is_some_and(|worst| candidate < *worst) {
                let _ = self.oldest.pop();
                self.oldest.push(candidate);
            }
        }
    }

    fn finish(self) -> (Vec<LogRecord>, LogScanStats) {
        let mut retained: Vec<RankedLog> = if self.keep_newest {
            self.newest
                .into_iter()
                .map(|std::cmp::Reverse(log)| log)
                .collect()
        } else {
            self.oldest.into_vec()
        };
        retained.sort_unstable();
        (
            retained
                .into_iter()
                .map(|candidate| candidate.log)
                .collect(),
            self.stats,
        )
    }
}

/// Row mask for a [`LogColumnPrefilter`] over a batch holding
/// [`LogColumnPrefilter::columns`].
fn log_prefilter_mask(
    batch: &arrow_array::RecordBatch,
    pre: &LogColumnPrefilter,
    start_ns: i64,
    end_ns: i64,
) -> std::result::Result<arrow_array::BooleanArray, arrow_schema::ArrowError> {
    let bad = |what: &str| arrow_schema::ArrowError::SchemaError(format!("log prefilter: {what}"));
    let schema = batch.schema();
    let col = |name: &str| {
        schema
            .index_of(name)
            .map(|i| batch.column(i))
            .map_err(|_| bad(name))
    };
    let ts = col("timestamp_ns")?
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| bad("timestamp_ns type"))?;
    let severity = match pre.min_severity {
        Some(min) => Some((
            col("severity_number")?
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .ok_or_else(|| bad("severity_number type"))?,
            min,
        )),
        None => None,
    };
    let body = if pre.body_contains_lower.is_empty() {
        None
    } else {
        Some(
            col("body")?
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| bad("body type"))?,
        )
    };
    // Prepared once per batch, not once per row.
    let needles: Vec<crate::text::CiNeedle> = pre
        .body_contains_lower
        .iter()
        .map(|n| crate::text::CiNeedle::new(n))
        .collect();
    // Each dictionary value is judged once; rows then compare a key.
    let service = if pre.service_equals.is_empty() {
        None
    } else {
        let dict = col("service_name")?
            .as_any()
            .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
            .ok_or_else(|| bad("service_name type"))?;
        let values = dict
            .values()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| bad("service_name values"))?;
        let wanted: Vec<bool> = values
            .iter()
            .map(|v| v.is_some_and(|v| pre.service_equals.iter().all(|s| s == v)))
            .collect();
        Some((dict.keys(), wanted))
    };
    let service_matches = |i: usize| {
        service.as_ref().is_none_or(|(keys, wanted)| {
            !keys.is_null(i)
                && usize::try_from(keys.value(i))
                    .is_ok_and(|k| wanted.get(k).copied().unwrap_or(false))
        })
    };
    Ok((0..batch.num_rows())
        .map(|i| {
            let t = ts.value(i);
            t >= start_ns
                && t <= end_ns
                && severity.is_none_or(|(sev, min)| sev.value(i) >= min)
                && service_matches(i)
                && body.is_none_or(|body| needles.iter().all(|n| n.is_in(body.value(i))))
        })
        .collect())
}

/// File row ranges a log scan has to read for `[start_ns, end_ns]`.
///
/// With the block's skip index these are the granules that might hold a match
/// (see [`LogSkipIndex::candidate_ranges`]); without one, the row groups whose
/// timestamp statistics overlap the window.
/// The rows in both of two ascending lists of half-open ranges.
fn intersect_ranges(a: &[(u64, u64)], b: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while let (Some(&x), Some(&y)) = (a.get(i), b.get(j)) {
        let both = (x.0.max(y.0), x.1.min(y.1));
        if both.0 < both.1 {
            out.push(both);
        }
        if x.1 < y.1 {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// Plans the reads of `columns` (all when `None`) for `ranges` of the block:
/// see [`crate::storage::block_source::BlockSource::prefetch`].
fn prefetch_columns(
    opened: &OpenedBlock,
    ranges: &[(u64, u64)],
    columns: Option<&[usize]>,
) -> Result<()> {
    let md = opened.meta.metadata();
    let (groups, _) = plan_row_selection(md, ranges);
    let rows: u64 = groups
        .iter()
        .map(|g| md.row_group(*g).num_rows().max(0) as u64)
        .sum();
    if rows == 0 {
        return Ok(());
    }
    let wanted: u64 = ranges.iter().map(|(a, b)| b - a).sum();
    let mut spans = Vec::new();
    for group in groups {
        let group = md.row_group(group);
        match columns {
            Some(columns) => spans.extend(columns.iter().map(|c| group.column(*c).byte_range())),
            None => spans.extend(group.columns().iter().map(|c| c.byte_range())),
        }
    }
    opened
        .source
        .prefetch(&spans, wanted as f64 / rows as f64)
        .map_err(|e| Error::Parquet(e.to_string()))
}

fn log_row_ranges(
    opened: &OpenedBlock,
    window: (u64, u64),
    start_ns: i64,
    end_ns: i64,
    pre: Option<&LogColumnPrefilter>,
) -> Vec<(u64, u64)> {
    let mut ranges = block_row_ranges(opened, start_ns, end_ns, pre);
    ranges.retain_mut(|r| {
        *r = (r.0.max(window.0), r.1.min(window.1));
        r.0 < r.1
    });
    ranges
}

fn block_row_ranges(
    opened: &OpenedBlock,
    start_ns: i64,
    end_ns: i64,
    pre: Option<&LogColumnPrefilter>,
) -> Vec<(u64, u64)> {
    if let Some(index) = &opened.log_index {
        return index.candidate_ranges(start_ns, end_ns, pre);
    }
    let md = opened.meta.metadata();
    let groups = row_groups_in_range(md, "timestamp_ns", start_ns, end_ns)
        .unwrap_or_else(|| (0..md.num_row_groups()).collect());
    if let Some(pages) = page_ranges_in_time(md, "timestamp_ns", start_ns, end_ns, &groups) {
        return pages;
    }
    let mut out: Vec<(u64, u64)> = Vec::new();
    let mut starts = Vec::with_capacity(md.num_row_groups());
    let mut at = 0u64;
    for rg in md.row_groups() {
        starts.push(at);
        at += rg.num_rows().max(0) as u64;
    }
    for g in groups {
        let (a, b) = (
            starts[g],
            starts[g] + md.row_group(g).num_rows().max(0) as u64,
        );
        match out.last_mut() {
            Some(last) if last.1 == a => last.1 = b,
            _ => out.push((a, b)),
        }
    }
    out
}

impl Scanner {
    /// Scans a set of blocks for log records matching a time range.
    pub async fn scan_logs(
        blocks: Vec<BlockMetadata>,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<Vec<LogRecord>> {
        // Full-materialization path (pipelines/correlate need every row).
        let (logs, _) = Self::scan_logs_counted_prefiltered(
            blocks,
            LogScan {
                start_ns,
                end_ns,
                limit: usize::MAX,
                signal: LogParts {
                    keep_newest: true,
                    filter: None,
                    prefilter: None,
                    project: None,
                },
            },
        )
        .await?;
        Ok(logs)
    }

    /// Scans blocks for logs, pushing the request's conditions into the scan so
    /// non-matching rows never materialize, while still counting every matching
    /// row and bucketing it for volume summaries. `keep` bounds how many records
    /// are retained in memory: with `keep_newest` the NEWEST `keep` matches are
    /// kept (Loki-style "last N logs"), otherwise the OLDEST `keep` - rows
    /// inside a flushed block are stored in timestamp order (both flush and
    /// compaction sort before writing).
    ///
    /// The filter runs inside each blocking task and has the last word; it must
    /// be cheap (label-equality checks over already-decoded rows).
    pub async fn scan_logs_counted_prefiltered(
        blocks: Vec<BlockMetadata>,
        scan: LogScan,
    ) -> Result<(Vec<LogRecord>, LogScanStats)> {
        let LogScan {
            start_ns,
            end_ns,
            limit: keep,
            signal:
                LogParts {
                    keep_newest,
                    filter,
                    prefilter,
                    project,
                },
        } = scan;
        let window_ns = super::volume_width(start_ns, end_ns);
        // Severity and service alone can be counted from the block index.
        let summarisable = prefilter.as_ref().is_some_and(|p| {
            p.exact && p.body_contains_lower.is_empty() && keep <= MAX_SUMMARY_KEEP
        });
        if summarisable {
            let covered = |b: &BlockMetadata| {
                b.log_counts.is_some()
                    && b.start_timestamp_ns >= start_ns
                    && b.end_timestamp_ns <= end_ns
                    && (window_ns <= 0
                        || (b.start_timestamp_ns - start_ns) / window_ns
                            == (b.end_timestamp_ns - start_ns) / window_ns)
            };
            if blocks.iter().any(covered) {
                return Self::scan_logs_summarised(
                    blocks,
                    covered,
                    start_ns,
                    end_ns,
                    keep,
                    keep_newest,
                    filter,
                    prefilter,
                )
                .await;
            }
        }
        let limit = max_scan_blocks();
        let (blocks, pruned) =
            prune_blocks(blocks, start_ns, end_ns, prefilter.as_ref(), limit).await?;
        let requested_blocks = blocks.len();
        let blocks = keep_newest_blocks(blocks, limit);
        let blocks_scheduled = blocks.len();
        // Warm the footers before any scan slot is held; each decode below then
        // reopens its block as a cache hit.
        prefetch_block_footers(&blocks).await;
        // Each part returns up to `keep` rows, so only as many are in flight as
        // there are scan slots, and each is merged as soon as its turn comes.
        let block_rows: u64 = blocks.iter().map(|b| b.row_count as u64).sum();
        let parts = blocks.into_iter().flat_map(|block| {
            record_scan_block(&block.path, block.row_count);
            row_windows(block.row_count, scan_slot_limit()).map(move |w| (block.clone(), w))
        });
        let tasks = stream::iter(parts)
            .map(|(block, window)| {
                let filter = filter.clone();
                let prefilter = prefilter.clone();
                let project = project.clone();
                async move {
                    let waiting = std::time::Instant::now();
                    let permit = acquire_scan_slot().await?;
                    let waited = waiting.elapsed();
                    let found = tokio::task::spawn_blocking(move || {
                        let _permit = permit.enter();
                        let mut cost = LogScanCost::default();
                        Self::scan_log_block_filtered(
                            block,
                            window,
                            start_ns,
                            end_ns,
                            keep,
                            keep_newest,
                            filter,
                            prefilter,
                            project,
                            window_ns,
                            &mut cost,
                        )
                        .map(|found| (found, cost))
                    })
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))??;
                    Ok::<_, Error>((found, waited))
                }
            })
            .buffered(scan_slot_limit());
        tokio::pin!(tasks);

        let mut cost = LogScanCost {
            pruned_blocks: pruned as u64,
            block_rows,
            ..Default::default()
        };
        let mut results = LogResultMerger::new(keep, keep_newest);
        while let Some(task) = tasks.next().await {
            let (((logs, matched, buckets), part), waited) = task?;
            cost.add(part);
            cost.parts += 1;
            cost.slot_wait_us += waited.as_micros() as u64;
            results.add(logs, matched, buckets);
        }
        let (all_logs, mut stats) = results.finish();
        stats.scanned_blocks = blocks_scheduled;
        stats.truncated_blocks = requested_blocks.saturating_sub(limit);
        stats.cost = cost;
        record_scan_output(0, all_logs.len());
        tracing::debug!(
            blocks = blocks_scheduled,
            matched = stats.total_matched,
            retained = all_logs.len(),
            slot_wait_us = cost.slot_wait_us,
            "log scan complete"
        );
        Ok((all_logs, stats))
    }

    /// A counted scan that takes the counts of `covered` blocks from the block
    /// index. Only the other blocks are opened to count, and only as many as the
    /// returned rows need are opened for those.
    #[allow(clippy::too_many_arguments)]
    async fn scan_logs_summarised(
        blocks: Vec<BlockMetadata>,
        covered: impl Fn(&BlockMetadata) -> bool,
        start_ns: i64,
        end_ns: i64,
        keep: usize,
        keep_newest: bool,
        filter: Option<LogRowFilter>,
        prefilter: Option<LogColumnPrefilter>,
    ) -> Result<(Vec<LogRecord>, LogScanStats)> {
        let (logs, rows) = Self::scan_logs_latest(
            blocks.clone(),
            LogScan {
                start_ns,
                end_ns,
                limit: keep,
                signal: LogParts {
                    keep_newest,
                    filter: filter.clone(),
                    prefilter: prefilter.clone(),
                    project: None,
                },
            },
        )
        .await?;
        let total_blocks = blocks.len();
        let (summarised, others): (Vec<_>, Vec<_>) = blocks.into_iter().partition(|b| covered(b));
        let (_, mut stats) = Box::pin(Self::scan_logs_counted_prefiltered(
            others,
            LogScan {
                start_ns,
                end_ns,
                limit: 0,
                signal: LogParts {
                    keep_newest,
                    filter,
                    prefilter: prefilter.clone(),
                    project: None,
                },
            },
        ))
        .await?;
        let window_ns = super::volume_width(start_ns, end_ns);
        let pre = prefilter.unwrap_or_default();
        for block in &summarised {
            let matched: u64 = block
                .log_counts
                .iter()
                .flatten()
                .filter(|c| {
                    pre.min_severity.is_none_or(|m| c.severity >= m)
                        && pre
                            .service_equals
                            .iter()
                            .all(|s| c.service.as_deref() == Some(s.as_str()))
                })
                .map(|c| c.rows)
                .sum();
            stats.total_matched += matched as usize;
            if let Some(bucket) =
                super::volume_bucket(block.start_timestamp_ns, start_ns, window_ns)
            {
                stats.volume_buckets[bucket] += matched;
            }
        }
        // Both runs may read the same block, so their figures are not summed
        // past the number of blocks there are.
        stats.truncated_blocks = stats.truncated_blocks.max(rows.truncated_blocks);
        stats.scanned_blocks =
            (stats.scanned_blocks + rows.scanned_blocks).min(total_blocks - stats.truncated_blocks);
        stats.cost.add(rows.cost);
        stats.cost.summarised_blocks = summarised.len() as u64;
        Ok((logs, stats))
    }

    /// The records of the block at the given rows, which must be ascending.
    pub async fn read_log_rows(meta: BlockMetadata, rows: Vec<u64>) -> Result<Vec<LogRecord>> {
        let permit = acquire_scan_slot().await?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit.enter();
            Self::read_log_rows_blocking(&meta, &rows)
        })
        .await
        .map_err(|e| Error::Internal(e.to_string()))?
    }

    /// [`Self::read_log_rows`] on the calling thread.
    pub fn read_log_rows_blocking(meta: &BlockMetadata, rows: &[u64]) -> Result<Vec<LogRecord>> {
        let Some(opened) = open_block(&meta.path, meta.size_bytes)? else {
            return Err(Error::SourceChanged(format!(
                "block {:?} disappeared while being searched",
                meta.path
            )));
        };
        let ranges: Vec<(u64, u64)> = rows.iter().map(|&r| (r, r + 1)).collect();
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(opened.source, opened.meta);
        let reader = restrict_to_ranges(builder, &ranges)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let (mut attributes, mut resources) = Default::default();
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(
                batch.get_array_memory_size() + batch.num_rows() * std::mem::size_of::<LogRecord>(),
            );
            for row in 0..batch.num_rows() {
                out.push(StorageModel::row_to_log(
                    &batch,
                    row,
                    &mut attributes,
                    &mut resources,
                )?);
            }
        }
        Ok(out)
    }

    /// A scan slot, held until dropped, for blocking work on block files.
    pub async fn scan_slot() -> Result<ScanPermit> {
        acquire_scan_slot().await
    }

    /// How often the body of each given row holds `needle`, which must be
    /// folded. Only the body column is read, a batch at a time. Rows must be
    /// ascending. Blocking; the caller holds a scan slot.
    pub fn count_in_bodies(meta: &BlockMetadata, rows: &[u64], needle: &str) -> Result<Vec<u32>> {
        let Some(opened) = open_block(&meta.path, meta.size_bytes)? else {
            return Err(Error::SourceChanged(format!(
                "block {:?} disappeared while being searched",
                meta.path
            )));
        };
        let ranges: Vec<(u64, u64)> = rows.iter().map(|&r| (r, r + 1)).collect();
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(opened.source, opened.meta);
        let body = project_present(builder.parquet_schema(), &["body"]);
        let mask = ProjectionMask::leaves(builder.parquet_schema(), body);
        let reader = restrict_to_ranges(builder, &ranges)
            .with_projection(mask)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let bodies = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| Error::Arrow("Invalid body column".into()))?;
            out.extend(bodies.iter().map(|body| {
                let folded = crate::text::fold_case(body.unwrap_or_default());
                folded.matches(needle).count() as u32
            }));
        }
        Ok(out)
    }

    /// The `keep` newest (or oldest) matching rows, without counting matches.
    ///
    /// Blocks are read from the wanted end, a scan slot's worth at a time, and
    /// reading stops once `keep` rows are held and no unread block's time bounds
    /// reach them. The rows equal those of a counted scan over every block, so
    /// only blocks actually read count against `query.max_scan_blocks`; running
    /// into it reports the rest as truncated. The counts and buckets of the
    /// returned stats are left empty.
    pub async fn scan_logs_latest(
        blocks: Vec<BlockMetadata>,
        scan: LogScan,
    ) -> Result<(Vec<LogRecord>, LogScanStats)> {
        let LogScan {
            start_ns,
            end_ns,
            limit: keep,
            signal:
                LogParts {
                    keep_newest,
                    filter,
                    prefilter,
                    project: _,
                },
        } = scan;
        let mut stats = LogScanStats {
            volume_buckets: vec![0; 60],
            ..Default::default()
        };
        if keep == 0 {
            return Ok((Vec::new(), stats));
        }
        let (blocks, pruned) = prune_blocks(
            blocks,
            start_ns,
            end_ns,
            prefilter.as_ref(),
            max_scan_blocks(),
        )
        .await?;
        stats.cost.pruned_blocks = pruned as u64;
        // The caller's position breaks timestamp ties, as in a counted scan.
        let mut order: Vec<(usize, BlockMetadata)> = blocks.into_iter().enumerate().collect();
        if keep_newest {
            order.sort_by_key(|(_, b)| std::cmp::Reverse(b.end_timestamp_ns));
        } else {
            order.sort_by_key(|(_, b)| b.start_timestamp_ns);
        }
        let limit = max_scan_blocks().min(order.len());
        let mut found: Vec<((usize, usize), Vec<LogRecord>)> = Vec::new();
        let mut read = 0;
        // The keep-th best timestamp held, once that many rows are held.
        let mut bound: Option<i64> = None;
        let beyond = |block: &BlockMetadata, bound: i64| {
            if keep_newest {
                block.end_timestamp_ns < bound
            } else {
                block.start_timestamp_ns > bound
            }
        };
        while read < limit && !bound.is_some_and(|b| beyond(&order[read].1, b)) {
            // Blocks until there is a part for every slot, so the rows held
            // before the next pruning stay proportional to the slots.
            let mut parts = 0;
            let batch: Vec<_> = order[read..limit]
                .iter()
                .take_while(|(_, block)| {
                    let wanted =
                        parts < scan_slot_limit() && !bound.is_some_and(|b| beyond(block, b));
                    parts += row_windows(block.row_count, scan_slot_limit()).count();
                    wanted
                })
                .cloned()
                .collect();
            read += batch.len();
            let blocks: Vec<_> = batch.iter().map(|(_, b)| b.clone()).collect();
            prefetch_block_footers(&blocks).await;
            let mut tasks = Vec::new();
            for (position, block) in batch {
                record_scan_block(&block.path, block.row_count);
                stats.cost.block_rows += block.row_count as u64;
                for (part, window) in row_windows(block.row_count, scan_slot_limit()).enumerate() {
                    let permit = acquire_scan_slot().await?;
                    let (block, filter, prefilter) =
                        (block.clone(), filter.clone(), prefilter.clone());
                    tasks.push((
                        (position, part),
                        tokio::task::spawn_blocking(move || {
                            let _permit = permit.enter();
                            let mut cost = LogScanCost::default();
                            Self::scan_log_block_filtered(
                                block,
                                window,
                                start_ns,
                                end_ns,
                                keep,
                                keep_newest,
                                filter,
                                prefilter,
                                None,
                                0,
                                &mut cost,
                            )
                            .map(|(logs, _, _)| (logs, cost))
                        }),
                    ));
                }
            }
            for (at, task) in tasks {
                let (logs, cost) = task.await.map_err(|e| Error::Internal(e.to_string()))??;
                stats.cost.add(cost);
                stats.cost.parts += 1;
                found.push((at, logs));
            }
            let mut times: Vec<i64> = found
                .iter()
                .flat_map(|(_, logs)| logs.iter().map(|l| l.timestamp_ns))
                .collect();
            if times.len() >= keep {
                times.sort_unstable();
                let kth = times[if keep_newest {
                    times.len() - keep
                } else {
                    keep - 1
                }];
                bound = Some(kth);
                // Rows that can no longer make the answer are dropped now.
                for (_, logs) in &mut found {
                    logs.retain(|l| {
                        if keep_newest {
                            l.timestamp_ns >= kth
                        } else {
                            l.timestamp_ns <= kth
                        }
                    });
                }
            }
        }
        let proven = bound.is_some_and(|b| order.get(read).is_none_or(|(_, x)| beyond(x, b)));
        stats.scanned_blocks = read;
        stats.truncated_blocks = if proven { 0 } else { order.len() - read };
        found.sort_by_key(|(at, _)| *at);
        let mut merger = LogResultMerger::new(keep, keep_newest);
        for (_, logs) in found {
            merger.add(logs, 0, Vec::new());
        }
        let (logs, _) = merger.finish();
        record_scan_output(0, logs.len());
        Ok((logs, stats))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan_log_block_filtered(
        meta: BlockMetadata,
        window: (u64, u64),
        start_ns: i64,
        end_ns: i64,
        keep: usize,
        keep_newest: bool,
        filter: Option<LogRowFilter>,
        prefilter: Option<LogColumnPrefilter>,
        project: Option<Vec<&'static str>>,
        window_ns: i64,
        cost: &mut LogScanCost,
    ) -> Result<(Vec<LogRecord>, usize, Vec<u64>)> {
        // The cached footer carries the page index, which is what lets the row
        // filter below skip pages rather than decode them.
        let Some(opened) = open_block(&meta.path, meta.size_bytes)? else {
            return Ok((Vec::new(), 0, vec![0; 60]));
        };
        if opened.log_index.is_none() && window.0 == 0 {
            // Counted once per block, on its first part.
            super::count(super::Count::BlocksUnindexed, 1);
        }
        // Rows the block's attribute lists allow, when they can say.
        let listed = prefilter
            .as_ref()
            .filter(|p| !p.attr_equals.is_empty())
            .and_then(|p| {
                crate::storage::attr_index::matching(
                    &meta.path,
                    meta.source(),
                    meta.row_count,
                    &p.attr_equals,
                )
            });
        let decided = |p: &LogColumnPrefilter| {
            p.exact || p.exact_with_lists && listed.as_ref().is_some_and(|l| l.exact)
        };
        if let Some(pre) = prefilter.as_ref().filter(|p| decided(p) && !p.is_empty()) {
            if let Some(found) = Self::scan_log_block_exact(
                &opened,
                window,
                listed.as_ref().map(|l| l.ranges.as_slice()),
                pre,
                start_ns,
                end_ns,
                keep,
                keep_newest,
                window_ns,
                cost,
            )? {
                cost.column_path_parts += 1;
                return Ok(found);
            }
        }
        let mut ranges = log_row_ranges(&opened, window, start_ns, end_ns, prefilter.as_ref());
        if let Some(listed) = &listed {
            ranges = intersect_ranges(&ranges, &listed.ranges);
        }
        cost.candidate_rows += ranges.iter().map(|(a, b)| b - a).sum::<u64>();
        if ranges.is_empty() {
            return Ok((Vec::new(), 0, vec![0; 60]));
        }
        let reader_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            opened.source.clone(),
            opened.meta.clone(),
        );
        // Columns every candidate row is read for: the filtered ones when the
        // scan filters first, else all it decodes.
        let schema = reader_builder.parquet_schema();
        let first = match &prefilter {
            Some(pre) if !pre.is_empty() => Some(project_present(schema, &pre.columns())),
            _ => project.as_ref().map(|names| project_present(schema, names)),
        };
        prefetch_columns(&opened, &ranges, first.as_deref())?;
        let reader_builder = restrict_to_ranges(reader_builder, &ranges);

        // Late materialisation: decide from the prefilter columns alone, then
        // from whatever else the filter reads, and let the reader decode the
        // other columns only for the rows (and pages) that pass.
        let mut predicates: Vec<Box<dyn ArrowPredicate>> = Vec::new();
        if let Some(mut pre) = prefilter {
            let schema = reader_builder.parquet_schema();
            let residual = std::mem::take(&mut pre.residual);
            let after = filter
                .as_ref()
                .filter(|_| !residual.is_empty())
                .and_then(|f| {
                    let mut names = vec!["timestamp_ns"];
                    names.extend(residual.iter().filter(|c| **c != "timestamp_ns"));
                    let mut cache = HashMap::new();
                    residual_predicate(
                        schema,
                        &names,
                        move |batch, row| StorageModel::row_to_log_partial(batch, row, &mut cache),
                        f.clone(),
                    )
                });
            if !pre.is_empty() {
                let names = pre.columns();
                let cols = project_present(schema, &names);
                if cols.len() == names.len() {
                    let mask = ProjectionMask::leaves(schema, cols);
                    predicates.push(Box::new(ArrowPredicateFn::new(mask, move |batch| {
                        log_prefilter_mask(&batch, &pre, start_ns, end_ns)
                    })));
                }
            }
            if let Some(after) = after {
                predicates.push(Box::new(after));
            }
        }
        let reader_builder = if predicates.is_empty() {
            reader_builder
        } else {
            reader_builder.with_row_filter(RowFilter::new(predicates))
        };

        let mut reader_builder = reader_builder.with_batch_size(SCAN_BATCH_ROWS);
        if let Some(names) = &project {
            let schema = reader_builder.parquet_schema();
            let mask = ProjectionMask::leaves(schema, project_present(schema, names));
            reader_builder = reader_builder.with_projection(mask);
        }
        let reader = reader_builder
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut partial_cache = HashMap::new();
        let mut kept: std::collections::VecDeque<LogRecord> = std::collections::VecDeque::new();
        let mut matched = 0usize;
        let mut buckets = vec![0u64; 60];
        for record_batch in reader {
            check_cancelled()?;
            let record_batch = record_batch.map_err(|e| Error::Parquet(e.to_string()))?;

            // Cache keys borrow from this chunk — recreate per chunk.
            let mut attr_cache: HashMap<&str, crate::LabelSet> = HashMap::new();
            let mut res_cache: HashMap<&str, crate::LabelSet> = HashMap::new();
            // Cheap reject first: pulling a row out of the batch costs a JSON
            // attribute parse, so rows outside the window must never get there.
            let ts_arr = record_batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid timestamp column".into()))?;
            // Rows the row filter rejected never arrive here.
            cost.decoded_rows += record_batch.num_rows() as u64;
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                record_batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(
                record_batch.get_array_memory_size()
                    + record_batch.num_rows() * std::mem::size_of::<LogRecord>(),
            );
            for row in 0..record_batch.num_rows() {
                let timestamp_ns = ts_arr.value(row);
                if timestamp_ns < start_ns || timestamp_ns > end_ns {
                    continue;
                }
                let log = if project.is_some() {
                    StorageModel::row_to_log_partial(&record_batch, row, &mut partial_cache)?
                } else {
                    StorageModel::row_to_log(&record_batch, row, &mut attr_cache, &mut res_cache)?
                };
                if let Some(f) = &filter {
                    if !f(&log) {
                        continue;
                    }
                }
                matched += 1;
                if let Some(bucket) = super::volume_bucket(log.timestamp_ns, start_ns, window_ns) {
                    buckets[bucket] += 1;
                }
                if keep > 0 {
                    if keep_newest && kept.len() >= keep {
                        kept.pop_front();
                    }
                    if kept.len() < keep {
                        kept.push_back(log);
                    }
                }
            }
        }
        Ok((kept.into_iter().collect(), matched, buckets))
    }

    /// Two-phase scan for a predicate that the column prefilter fully decides.
    ///
    /// Phase one reads only the prefilter columns, and from them counts
    /// every match, buckets it for the volume histogram and remembers the rows
    /// that will be returned. Phase two reads all columns for just those rows.
    /// A search that matches a fifth of a block used to materialise a fifth of
    /// it, to keep a hundred rows.
    ///
    /// Returns `None` when the block lacks the columns this needs, so the caller
    /// scans it the ordinary way.
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    fn scan_log_block_exact(
        opened: &OpenedBlock,
        window: (u64, u64),
        listed: Option<&[(u64, u64)]>,
        pre: &LogColumnPrefilter,
        start_ns: i64,
        end_ns: i64,
        keep: usize,
        keep_newest: bool,
        window_ns: i64,
        cost: &mut LogScanCost,
    ) -> Result<Option<(Vec<LogRecord>, usize, Vec<u64>)>> {
        let mut ranges = log_row_ranges(opened, window, start_ns, end_ns, Some(pre));
        if let Some(listed) = listed {
            ranges = intersect_ranges(&ranges, listed);
        }
        let candidates: u64 = ranges.iter().map(|(a, b)| b - a).sum();
        if ranges.is_empty() {
            return Ok(Some((Vec::new(), 0, vec![0; 60])));
        }
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            opened.source.clone(),
            opened.meta.clone(),
        );
        let names = pre.columns();
        let cols = project_present(builder.parquet_schema(), &names);
        if cols.len() != names.len() {
            return Ok(None);
        }
        cost.candidate_rows += candidates;
        prefetch_columns(opened, &ranges, Some(&cols))?;
        let mask = ProjectionMask::leaves(builder.parquet_schema(), cols);

        // Where each range starts in the stream the reader will produce, to turn
        // a position in that stream back into a row of the file.
        let mut stream_ranges: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
        let mut stream_pos = 0u64;
        for (a, b) in &ranges {
            stream_ranges.push((stream_pos, *a));
            stream_pos += b - a;
        }
        let builder = restrict_to_ranges(builder, &ranges);

        let reader = builder
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut matched = 0usize;
        let mut buckets = vec![0u64; 60];
        // The `keep` best rows by (timestamp, row), as a bounded heap whose top is
        // the first to be displaced.
        let mut best: std::collections::BinaryHeap<std::cmp::Reverse<(i64, u64)>> =
            std::collections::BinaryHeap::new();
        let mut best_oldest: std::collections::BinaryHeap<(i64, u64)> =
            std::collections::BinaryHeap::new();
        let mut pos = 0u64;
        let mut group = 0usize;
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let hits = log_prefilter_mask(&batch, pre, start_ns, end_ns)
                .map_err(|e| Error::Arrow(e.to_string()))?;
            let ts = batch
                .column(
                    batch
                        .schema()
                        .index_of("timestamp_ns")
                        .map_err(|e| Error::Arrow(e.to_string()))?,
                )
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid timestamp column".into()))?;
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                batch.num_rows() as u64,
            );
            for row in 0..batch.num_rows() {
                let here = pos + row as u64;
                if !hits.value(row) {
                    continue;
                }
                let t = ts.value(row);
                matched += 1;
                if let Some(bucket) = super::volume_bucket(t, start_ns, window_ns) {
                    buckets[bucket] += 1;
                }
                if keep == 0 {
                    continue;
                }
                while group + 1 < stream_ranges.len() && stream_ranges[group + 1].0 <= here {
                    group += 1;
                }
                let file_row = stream_ranges[group].1 + (here - stream_ranges[group].0);
                if keep_newest {
                    best.push(std::cmp::Reverse((t, file_row)));
                    if best.len() > keep {
                        best.pop();
                    }
                } else {
                    best_oldest.push((t, file_row));
                    if best_oldest.len() > keep {
                        best_oldest.pop();
                    }
                }
            }
            pos += batch.num_rows() as u64;
        }

        let mut rows: Vec<u64> = if keep_newest {
            best.into_iter()
                .map(|std::cmp::Reverse((_, r))| r)
                .collect()
        } else {
            best_oldest.into_iter().map(|(_, r)| r).collect()
        };
        if rows.is_empty() {
            return Ok(Some((Vec::new(), matched, buckets)));
        }
        rows.sort_unstable();
        cost.decoded_rows += rows.len() as u64;

        // Phase two: every column, for the rows being returned.
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for r in &rows {
            match ranges.last_mut() {
                Some(last) if last.1 == *r => last.1 += 1,
                _ => ranges.push((*r, *r + 1)),
            }
        }
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            opened.source.clone(),
            opened.meta.clone(),
        );
        let (groups, selection) = plan_row_selection(builder.metadata(), &ranges);
        let reader = builder
            .with_row_groups(groups)
            .with_row_selection(selection)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mut logs = Vec::with_capacity(rows.len());
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let mut attr_cache: HashMap<&str, crate::LabelSet> = HashMap::new();
            let mut res_cache: HashMap<&str, crate::LabelSet> = HashMap::new();
            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(
                batch.get_array_memory_size() + batch.num_rows() * std::mem::size_of::<LogRecord>(),
            );
            for row in 0..batch.num_rows() {
                logs.push(StorageModel::row_to_log(
                    &batch,
                    row,
                    &mut attr_cache,
                    &mut res_cache,
                )?);
            }
        }
        Ok(Some((logs, matched, buckets)))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_backfilled_log_filter_matches_the_rows_of_its_block() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("logs.parquet");
        let rows: Vec<LogRecord> = vec![serde_json::from_value(serde_json::json!({
            "timestamp_ns": 1, "observed_timestamp_ns": 1, "severity_number": 9,
            "severity_text": "INFO", "body": "payment declined", "attributes": {"order": "o-7"},
            "resource_attributes": {}, "trace_id": [3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3],
            "span_id": [1, 1, 1, 1, 1, 1, 1, 1], "flags": 0, "scope_name": "", "scope_version": ""
        }))
        .unwrap()];
        let chunk = StorageModel::logs_to_chunk(&rows).unwrap();
        crate::storage::block_file::write_block_file(&path, chunk, "zstd", None, 100, None, None)
            .unwrap();
        let meta = BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: crate::models::storage::SignalType::Logs,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        assert!(Scanner::backfill_filter(&meta).unwrap());
        let body = |needle: &str| LogColumnPrefilter {
            body_contains_lower: vec![needle.into()],
            attr_equals: vec![("order".into(), "o-7".into())],
            ..Default::default()
        };
        assert!(!crate::storage::block_filter::rules_out(
            &path,
            meta.source(),
            &body("declined")
        ));
        assert!(crate::storage::block_filter::rules_out(
            &path,
            meta.source(),
            &body("refunded")
        ));
    }

    #[tokio::test]
    async fn only_blocks_that_may_match_count_against_the_limit() {
        use crate::storage::{write_block_file, FooterIndex};
        let dir = tempfile::tempdir().unwrap();
        let blocks: Vec<BlockMetadata> = (0..10)
            .map(|n| {
                let body = if n % 3 == 0 { "a needle here" } else { "hay" };
                let rows = vec![log(n + 1, body)];
                let (batch, index) =
                    crate::models::storage::StorageModel::logs_to_block(&rows).unwrap();
                let path = dir.path().join(format!("logs_{n}.parquet"));
                write_block_file(
                    &path,
                    batch,
                    "zstd",
                    None,
                    100,
                    None,
                    Some(FooterIndex::Logs(&index)),
                )
                .unwrap();
                BlockMetadata {
                    path,
                    start_timestamp_ns: n + 1,
                    end_timestamp_ns: n + 1,
                    row_count: 1,
                    size_bytes: 0,
                    metric_names: Default::default(),
                    label_names: Default::default(),
                    label_values: Default::default(),
                    signal_type: crate::models::storage::SignalType::Logs,
                    wal_range: None,
                    services: None,
                    log_counts: None,
                    source_crc: None,
                }
            })
            .collect();
        let pre = LogColumnPrefilter {
            body_contains_lower: vec!["needle".into()],
            ..Default::default()
        };
        let (kept, pruned) = prune_blocks(blocks.clone(), 0, 100, Some(&pre), 4)
            .await
            .unwrap();
        let ends: Vec<i64> = kept.iter().map(|b| b.end_timestamp_ns).collect();
        assert_eq!((ends, pruned), (vec![1, 4, 7, 10], 6));
        // Within the limit, or with nothing to probe for, the list is untouched.
        for (pre, limit) in [(Some(&pre), 10), (None, 4)] {
            let (kept, pruned) = prune_blocks(blocks.clone(), 0, 100, pre, limit)
                .await
                .unwrap();
            assert_eq!((kept.len(), pruned), (10, 0));
        }
    }

    #[test]
    fn row_windows_tile_the_block_without_gaps() {
        for (rows, max_parts) in [(0, 8), (10, 8), (PART_ROWS * 3, 8), (1_000_000, 4)] {
            let windows: Vec<_> = row_windows(rows, max_parts).collect();
            assert!(!windows.is_empty() && windows.len() <= max_parts);
            assert_eq!(windows[0].0, 0);
            assert!(windows.windows(2).all(|w| w[0].1 == w[1].0));
            assert_eq!(windows[windows.len() - 1].1, u64::MAX);
        }
    }

    fn log(timestamp_ns: i64, body: &str) -> LogRecord {
        LogRecord::new(
            timestamp_ns,
            timestamp_ns,
            9,
            "INFO".into(),
            body.into(),
            crate::LabelSet::default(),
            crate::LabelSet::default(),
            [0; 16],
            [0; 8],
            0,
            "test".into(),
            "1".into(),
        )
    }

    fn reference_merge(
        blocks: &[(Vec<LogRecord>, usize, Vec<u64>)],
        keep: usize,
        keep_newest: bool,
    ) -> (Vec<LogRecord>, LogScanStats) {
        let mut logs = Vec::new();
        let mut stats = LogScanStats {
            total_matched: 0,
            volume_buckets: vec![0; 60],
            scanned_blocks: 0,
            truncated_blocks: 0,
            cost: LogScanCost::default(),
        };
        for (block_logs, matched, buckets) in blocks {
            logs.extend(block_logs.iter().cloned());
            logs.sort_by_key(|record| record.timestamp_ns);
            if logs.len() > keep {
                if keep_newest {
                    let excess = logs.len() - keep;
                    logs.drain(..excess);
                } else {
                    logs.truncate(keep);
                }
            }
            stats.total_matched += matched;
            for (acc, bucket) in stats.volume_buckets.iter_mut().zip(buckets) {
                *acc += bucket;
            }
        }
        (logs, stats)
    }

    fn assert_matches_reference(blocks: Vec<Vec<LogRecord>>, keep: usize, keep_newest: bool) {
        let results: Vec<_> = blocks
            .into_iter()
            .enumerate()
            .map(|(i, logs)| {
                let matched = logs.len() + i + 1;
                let buckets = vec![i as u64 + 1; 60];
                (logs, matched, buckets)
            })
            .collect();
        let expected = reference_merge(&results, keep, keep_newest);
        let mut merger = LogResultMerger::new(keep, keep_newest);
        for (logs, matched, buckets) in results {
            merger.add(logs, matched, buckets);
        }
        let actual = merger.finish();
        assert_eq!(actual.0, expected.0);
        assert_eq!(actual.1.total_matched, expected.1.total_matched);
        assert_eq!(actual.1.volume_buckets, expected.1.volume_buckets);
    }

    #[test]
    fn bounded_merge_matches_reference_for_oldest_and_newest() {
        let blocks = vec![
            vec![log(5, "a"), log(1, "b"), log(9, "c")],
            vec![log(3, "d"), log(8, "e")],
            vec![log(2, "f"), log(7, "g")],
        ];
        assert_matches_reference(blocks.clone(), 3, true);
        assert_matches_reference(blocks, 3, false);
    }

    #[test]
    fn bounded_merge_matches_reference_for_timestamp_ties() {
        let blocks = vec![
            vec![log(10, "first"), log(10, "second")],
            vec![log(10, "third"), log(9, "earlier")],
            vec![log(10, "fourth")],
        ];
        assert_matches_reference(blocks.clone(), 2, true);
        assert_matches_reference(blocks, 2, false);
    }

    #[test]
    fn bounded_merge_matches_reference_when_keep_is_zero() {
        assert_matches_reference(
            vec![vec![log(2, "a"), log(1, "b")], vec![log(3, "c")]],
            0,
            true,
        );
        assert_matches_reference(
            vec![vec![log(2, "a"), log(1, "b")], vec![log(3, "c")]],
            0,
            false,
        );
    }

    #[test]
    fn bounded_merge_matches_reference_with_more_blocks_than_keep() {
        let blocks: Vec<Vec<LogRecord>> = (0..6)
            .map(|block| vec![log(block, &format!("block-{block}"))])
            .collect();
        assert_matches_reference(blocks.clone(), 2, true);
        assert_matches_reference(blocks, 2, false);
    }
}
