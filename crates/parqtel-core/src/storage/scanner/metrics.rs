//! Metric scans: the series-table path and the full-scan fallback.

use super::block::{open_block, BlockStamp, OpenedBlock};
use super::pruning::{
    page_ranges_in_time, plan_row_selection, project_present, restrict_to_ranges,
    row_groups_in_range, row_groups_matching_value,
};
use super::Scanner;
use super::{
    acquire_scan_slot, check_cancelled, max_scan_blocks, prefetch_block_footers, record_scan_block,
    record_scan_output, SCAN_BATCH_ROWS,
};
use super::{keep_newest_blocks, probe_blocks};
use crate::error::{Error, Result};
use crate::models::metrics::DataPoint;
use crate::models::storage::BlockMetadata;
use crate::storage::series_index::{row_ranges, SeriesIndex, SeriesSelector};
use arrow_array::{Array, TimestampNanosecondArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Columns the metrics scan decodes, in schema order.
///
/// Legacy metrics blocks have 15 columns and this fallback reads 7. New indexed
/// blocks omit `labels` and use `INDEXED_SCAN_COLUMNS` instead.
///
/// Projection is intersected with the file's own schema before being applied,
/// so a block written by an older build that lacks one of these columns still
/// reads (see [`project_present`]).
pub const METRIC_SCAN_COLUMNS: [&str; 7] = [
    "timestamp_ns",
    "metric_name",
    "service_name",
    "labels",
    "value_float",
    "value_int",
    "value_complex",
];

/// Positional indices of the projected columns within a projected batch.
///
/// The decoders index columns positionally, and a projection renumbers them,
/// so every index is resolved **by name** from the batch's own schema. Looking
/// an index up once per batch is free; hard-coding positions against a
/// projection is how a projection silently starts returning the wrong column.
pub fn metric_scan_indices(schema: &std::sync::Arc<arrow_schema::Schema>) -> Result<[usize; 7]> {
    let mut idx = [usize::MAX; 7];
    for (slot, name) in idx.iter_mut().zip(METRIC_SCAN_COLUMNS) {
        *slot = schema
            .index_of(name)
            .map_err(|_| Error::Arrow(format!("metrics scan is missing the {name} column")))?;
    }
    Ok(idx)
}

/// Predicate over a series' label set (after the `service.name` label has been
/// merged back in). It is evaluated once per distinct series per block - not
/// per row - so it may be moderately expensive (regex matchers).
pub type SeriesFilter = Arc<dyn Fn(&crate::LabelSet) -> bool + Send + Sync>;

/// Result of a filtered metrics scan.
#[derive(Debug, Default)]
pub struct MetricScan {
    /// Points of the series accepted by the filter, in block order (not sorted
    /// across blocks).
    pub points: Vec<DataPoint>,
    /// Rows inside the time window that the scan actually read. A block with a
    /// series table reads only the rows of the series it selected; a block
    /// without one reads every row of the metric. Reported as "points scanned"
    /// by the query layer.
    pub rows_considered: u64,
    /// Blocks this scan dispatched (at most the configured limit).
    pub scanned_blocks: usize,
    /// Blocks the query asked for but the scan limit dropped. Nonzero means
    /// the result is incomplete and the query layer must warn.
    pub truncated_blocks: usize,
}

/// How a row's `labels` text is reached: through the reader's dictionary, or as
/// a plain string column for a file whose schema could not be overridden.
enum LabelsColumn<'a> {
    Dict {
        keys: &'a arrow_array::Int32Array,
        values: &'a arrow_array::StringArray,
        values_ref: &'a arrow_array::ArrayRef,
    },
    Plain(&'a arrow_array::StringArray),
}

/// Series resolution state that survives across the batches of one block scan.
///
/// A row's series is `(labels dictionary key, service dictionary key)`. While
/// the reader keeps handing out the same dictionaries, a series' label set is
/// parsed - and the filter evaluated - once for the whole block instead of once
/// per batch (let alone once per row).
struct SeriesResolver {
    /// Dictionaries the cached slots were computed against. Holding the arrays
    /// keeps them alive, so a pointer match really is the same dictionary and
    /// not a freed one whose address was reused.
    labels_dict: Option<arrow_array::ArrayRef>,
    svc_dict: Option<arrow_array::ArrayRef>,
    slots: ahash::AHashMap<u64, Option<crate::LabelSet>>,
    filter: Option<SeriesFilter>,
}

impl SeriesResolver {
    pub(super) fn new(filter: Option<SeriesFilter>) -> Self {
        Self {
            labels_dict: None,
            svc_dict: None,
            slots: ahash::AHashMap::new(),
            filter,
        }
    }

    fn rebind(&mut self, labels: &arrow_array::ArrayRef, svc: &arrow_array::ArrayRef) {
        let same = matches!(
            (&self.labels_dict, &self.svc_dict),
            (Some(l), Some(s)) if Arc::ptr_eq(l, labels) && Arc::ptr_eq(s, svc)
        );
        if !same {
            self.slots.clear();
            self.labels_dict = Some(Arc::clone(labels));
            self.svc_dict = Some(Arc::clone(svc));
        }
    }

    /// Builds the series' label set (merging in `service.name`) and applies the
    /// filter; `None` means the series is rejected.
    pub(super) fn build(&self, labels_json: &str, svc: &str) -> Result<Option<crate::LabelSet>> {
        let mut l = crate::LabelSet::from_json(labels_json)?;
        if !svc.is_empty() {
            l = l.with("service.name", svc);
        }
        Ok(match &self.filter {
            Some(f) if !f(&l) => None,
            _ => Some(l),
        })
    }
}

/// Raw samples one query may still materialise, shared by the block reads of
/// one scan. Exceeding it fails the query instead of returning a partial answer.
pub struct RowBudget {
    limit: u64,
    used: AtomicU64,
}

impl RowBudget {
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            used: AtomicU64::new(0),
        }
    }

    /// Charges `rows` just-materialised samples against the budget.
    pub fn take(&self, rows: usize) -> Result<()> {
        let used = self
            .used
            .fetch_add(rows as u64, Ordering::Relaxed)
            .saturating_add(rows as u64);
        if used > self.limit {
            return Err(Error::Validation(format!(
                "query reads more than {} raw samples (query.max_raw_samples); \
                 narrow the time range or the series selector",
                self.limit
            )));
        }
        Ok(())
    }
}

/// Columns an indexed scan decodes: labels come from the series table.
const INDEXED_SCAN_COLUMNS: [&str; 4] =
    ["timestamp_ns", "value_float", "value_int", "value_complex"];
const INDEXED_TIMESTAMP_COLUMN: [&str; 1] = ["timestamp_ns"];

/// A metrics scan that has applied the per-query series limit before decoding values.
#[derive(Debug)]
pub struct LimitedMetricScan {
    /// Points from the smallest matching fingerprints, in block order.
    pub points: Vec<DataPoint>,
    /// Rows considered by the disk scan and memory buffer.
    pub rows_considered: u64,
    /// Distinct matching fingerprints before the series limit.
    pub total_series: usize,
    /// Every matching fingerprint, ascending: the series limit keeps a prefix.
    /// Lets a caller that adds series from another source apply the limit to
    /// the union.
    pub matched_fingerprints: Vec<u64>,
    /// Counts every matched point in the visible timeline.
    pub volume: [u64; 60],
    /// Blocks this scan dispatched (at most the configured limit).
    pub scanned_blocks: usize,
    /// Blocks the query asked for but the scan limit dropped. Nonzero means
    /// the result is incomplete and the query layer must warn.
    pub truncated_blocks: usize,
    /// What each selector matched, in the order they were passed, when the scan
    /// had more than one. Empty for a single selector: it matched
    /// `matched_fingerprints`.
    pub selectors: Vec<SelectorSeries>,
}

/// The series one selector of a multi-selector scan matched.
#[derive(Debug, Default)]
pub struct SelectorSeries {
    /// Ascending, before any series limit.
    pub matched_fingerprints: Vec<u64>,
}

impl LimitedMetricScan {
    /// Fingerprints selector `i` matched, ascending, before the series limit.
    pub fn selector_matched(&self, i: usize) -> &[u64] {
        match self.selectors.get(i) {
            Some(s) => &s.matched_fingerprints,
            None => &self.matched_fingerprints,
        }
    }
}

impl Default for LimitedMetricScan {
    fn default() -> Self {
        Self {
            points: Vec::new(),
            rows_considered: 0,
            total_series: 0,
            matched_fingerprints: Vec::new(),
            volume: [0; 60],
            scanned_blocks: 0,
            truncated_blocks: 0,
            selectors: Vec::new(),
        }
    }
}

/// Most selectors one scan can tell apart; a series' matches are kept in a `u64`.
pub const MAX_SCAN_SELECTORS: usize = 64;

/// What planning learned about one block, without keeping the block open.
///
/// A plan used to hold the open file and its footer until the value pass, so
/// open descriptors grew with queries times planned blocks. It now keeps only the
/// block's identity and the series it matched; the value pass reopens the file
/// under a scan slot and reads it only if it is still the file that was planned.
pub(super) struct IndexedBlockPlan {
    meta: BlockMetadata,
    /// The file as planned. A different file at the path invalidates `matched`,
    /// whose ids index that file's series table.
    stamp: Option<BlockStamp>,
    /// Series id, fingerprint, and the selectors (bit `i` = selector `i`) that
    /// matched it.
    matched: Vec<(u32, u64, u64)>,
    rows_considered: u64,
    volume: [u64; 60],
}

pub(super) enum LimitedBlockPlan {
    Indexed(Box<IndexedBlockPlan>),
    Fallback(MetricScan),
}

struct TimestampScan {
    matched_ids: Vec<u32>,
    rows_considered: u64,
    volume: [u64; 60],
}

impl Default for TimestampScan {
    fn default() -> Self {
        Self {
            matched_ids: Vec::new(),
            rows_considered: 0,
            volume: [0; 60],
        }
    }
}

fn add_volume(volume: &mut [u64; 60], timestamp_ns: i64, start_ns: i64, window_ns: i64) {
    if window_ns > 0 && timestamp_ns >= start_ns {
        let bucket = ((timestamp_ns - start_ns) / window_ns).clamp(0, 59) as usize;
        volume[bucket] += 1;
    }
}

/// Drops the blocks whose filter file rules every selector out and, when the
/// list is still longer than the block limit, those whose series table holds
/// nothing any selector wants. Blocks with neither are kept.
async fn prune_series_blocks(
    blocks: Vec<BlockMetadata>,
    metric_name: &str,
    start_ns: i64,
    end_ns: i64,
    selectors: Arc<Vec<SeriesSelector>>,
    limit: usize,
) -> Result<Vec<BlockMetadata>> {
    // The filter files first: a few bytes each, where a footer is a parse.
    let metric = metric_name.to_string();
    let permit = acquire_scan_slot().await?;
    let (blocks, metric, selectors) = tokio::task::spawn_blocking(move || {
        let _permit = permit.enter();
        let mut blocks = blocks;
        blocks.retain(|b| {
            !crate::storage::block_filter::rules_out_series(&b.path, &metric, &selectors)
        });
        (blocks, metric, selectors)
    })
    .await
    .map_err(|e| Error::Internal(e.to_string()))?;
    if blocks.len() <= limit {
        return Ok(blocks);
    }
    let (blocks, _) = probe_blocks(blocks, limit, move |opened| {
        opened.series.as_ref().is_some_and(|index| {
            selectors
                .iter()
                .all(|s| index.select(&metric, s, start_ns, end_ns).is_empty())
        })
    })
    .await?;
    Ok(blocks)
}

/// A selector that accepts what any of `selectors` accepts, for the paths that
/// read rows without a series table. The index path asks each selector itself, so
/// it keeps every selector's narrowing.
fn union_selector(selectors: &[SeriesSelector]) -> SeriesSelector {
    if let [only] = selectors {
        return only.clone();
    }
    let filters: Vec<Option<SeriesFilter>> = selectors.iter().map(|s| s.filter.clone()).collect();
    let filter: Option<SeriesFilter> = if filters.iter().any(Option::is_none) {
        None
    } else {
        Some(Arc::new(move |labels: &crate::LabelSet| {
            filters
                .iter()
                .flatten()
                .any(|filter: &SeriesFilter| filter(labels))
        }))
    };
    SeriesSelector::all().with_filter(filter)
}

/// Which of `selectors` accept `labels`, bit `i` for selector `i`.
fn selector_mask(selectors: &[SeriesSelector], labels: &crate::LabelSet) -> u64 {
    if selectors.len() <= 1 {
        return 1;
    }
    selectors
        .iter()
        .enumerate()
        .filter(|(_, s)| s.filter.as_ref().is_none_or(|filter| filter(labels)))
        .fold(0, |mask, (i, _)| mask | (1 << i))
}

/// Applies the series limit to every selector separately: each keeps its own
/// `max_series` smallest fingerprints, and the scan keeps the union.
struct Limited {
    /// Every matched fingerprint, ascending.
    all: Vec<u64>,
    /// Per selector, ascending; empty when the scan had one selector.
    per_selector: Vec<Vec<u64>>,
    kept: HashSet<u64>,
}

fn apply_limit(fp_mask: &HashMap<u64, u64>, selectors: usize, max_series: usize) -> Limited {
    let mut all: Vec<u64> = fp_mask.keys().copied().collect();
    all.sort_unstable();
    if selectors <= 1 {
        let kept = all.iter().take(max_series).copied().collect();
        return Limited {
            all,
            per_selector: Vec::new(),
            kept,
        };
    }
    let per_selector: Vec<Vec<u64>> = (0..selectors)
        .map(|i| {
            all.iter()
                .copied()
                .filter(|fp| fp_mask.get(fp).is_some_and(|mask| mask & (1 << i) != 0))
                .collect()
        })
        .collect();
    let kept = per_selector
        .iter()
        .flat_map(|fps| fps.iter().take(max_series).copied())
        .collect();
    Limited {
        all,
        per_selector,
        kept,
    }
}

/// What the limited scan keeps once the points are collected.
#[derive(Clone, Copy)]
struct LimitSummary {
    max_series: usize,
    volume_start_ns: i64,
    volume_window_ns: i64,
    scanned_blocks: usize,
    truncated_blocks: usize,
}

fn limit_full_scan(
    scan: MetricScan,
    buffered_points: Vec<DataPoint>,
    buffered_rows: u64,
    summary: LimitSummary,
    selectors: &[SeriesSelector],
) -> LimitedMetricScan {
    let mut fp_mask: HashMap<u64, u64> = HashMap::new();
    for point in scan.points.iter().chain(&buffered_points) {
        fp_mask
            .entry(point.labels.fingerprint())
            .or_insert_with(|| selector_mask(selectors, &point.labels));
    }
    let total_series = fp_mask.len();
    let limited = apply_limit(&fp_mask, selectors.len(), summary.max_series);
    let (ordered, kept) = (limited.all, limited.kept);
    let mut volume = [0; 60];
    let points = scan
        .points
        .into_iter()
        .chain(buffered_points)
        .filter(|point| {
            add_volume(
                &mut volume,
                point.timestamp_ns,
                summary.volume_start_ns,
                summary.volume_window_ns,
            );
            kept.contains(&point.labels.fingerprint())
        })
        .collect();
    LimitedMetricScan {
        points,
        rows_considered: scan.rows_considered + buffered_rows,
        total_series,
        matched_fingerprints: ordered,
        volume,
        scanned_blocks: summary.scanned_blocks,
        truncated_blocks: summary.truncated_blocks,
        selectors: limited
            .per_selector
            .into_iter()
            .map(|matched_fingerprints| SelectorSeries {
                matched_fingerprints,
            })
            .collect(),
    }
}

/// Decodes a MetricValue from the three value columns without re-downcasting.
fn decode_value(
    vf: Option<&arrow_array::Float64Array>,
    vi: Option<&arrow_array::Int64Array>,
    vc: &arrow_array::StringArray,
    row: usize,
) -> Result<crate::MetricValue> {
    use crate::MetricValue;
    if let Some(f) = vf {
        if !f.is_null(row) {
            return Ok(MetricValue::Double(f.value(row)));
        }
    }
    if let Some(i) = vi {
        if !i.is_null(row) {
            return Ok(MetricValue::Int(i.value(row)));
        }
    }
    let complex = vc.value(row);
    serde_json::from_str(complex).map_err(Error::Serde)
}

impl Scanner {
    /// Scans a set of blocks for data points matching a metric and time range.
    ///
    /// Runs each block's decode on the blocking thread pool (bounded by a
    /// semaphore acquired *before* spawning, so we never oversubscribe) and
    /// skips row groups whose timestamp statistics fall outside [start_ns,
    /// end_ns].
    #[allow(clippy::too_many_arguments)]
    pub async fn scan(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        service_name: Option<&str>,
    ) -> Result<Vec<DataPoint>> {
        let selector = SeriesSelector::all().with_service(service_name.map(|s| s.to_string()));
        let mut scan = Self::scan_filtered(blocks, metric_name, start_ns, end_ns, selector).await?;
        scan.points.sort_by_key(|p| p.timestamp_ns);
        Ok(scan.points)
    }

    /// As [`Self::scan`], but only the series `selector` accepts are returned.
    ///
    /// A block with a series table is asked which of its series qualify and reads
    /// only those rows; a block without one is scanned in full and its series
    /// are filtered as they are met. Either way the selector's `filter` decides
    /// every series that is returned, so the result does not depend on whether a
    /// block carries a table.
    ///
    /// The returned points are **not** sorted across blocks; callers that need
    /// order sort per series, which is far cheaper than sorting everything.
    pub async fn scan_filtered(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selector: SeriesSelector,
    ) -> Result<MetricScan> {
        Self::scan_filtered_with_limit(
            blocks,
            metric_name,
            start_ns,
            end_ns,
            selector,
            max_scan_blocks(),
            None,
        )
        .await
    }

    /// Scans like [`Self::scan_filtered`], but charges every decoded row to
    /// `budget` before materializing it, failing once the budget is exhausted.
    pub async fn scan_filtered_budgeted(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selector: SeriesSelector,
        budget: Option<Arc<RowBudget>>,
    ) -> Result<MetricScan> {
        Self::scan_filtered_with_limit(
            blocks,
            metric_name,
            start_ns,
            end_ns,
            selector,
            max_scan_blocks(),
            budget,
        )
        .await
    }

    /// [`Self::scan_filtered`] with an explicit block limit, so the truncation
    /// path is testable without reconfiguring the process-wide limits.
    pub(super) async fn scan_filtered_with_limit(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selector: SeriesSelector,
        limit: usize,
        budget: Option<Arc<RowBudget>>,
    ) -> Result<MetricScan> {
        let selector = Arc::new(selector);
        let start_time = std::time::Instant::now();
        let block_count = blocks.len();
        tracing::debug!(
            metric = %metric_name,
            blocks = block_count,
            start_ns,
            end_ns,
            "scanning blocks"
        );
        let mut tasks = Vec::new();
        let mut admission_wait = std::time::Duration::ZERO;
        let blocks = prune_series_blocks(
            blocks,
            &metric_name,
            start_ns,
            end_ns,
            Arc::new(vec![(*selector).clone()]),
            limit,
        )
        .await?;
        let requested_blocks = blocks.len();
        let blocks = keep_newest_blocks(blocks, limit);
        // Footer I/O happens before a scan slot is taken; the decode phase then
        // reopens each block as a cache hit (see `prefetch_block_footers`).
        prefetch_block_footers(&blocks).await;
        for block in blocks {
            let m_name = metric_name.clone();
            let selector = Arc::clone(&selector);
            let budget = budget.clone();
            let waiting = std::time::Instant::now();
            let permit = acquire_scan_slot().await?;
            admission_wait += waiting.elapsed();
            tasks.push(tokio::task::spawn_blocking(move || {
                let _permit = permit.enter();
                record_scan_block(&block.path);
                Self::scan_block_budgeted(
                    block,
                    &m_name,
                    start_ns,
                    end_ns,
                    &selector,
                    budget.as_deref(),
                )
            }));
        }

        let mut out = MetricScan {
            scanned_blocks: requested_blocks.min(limit),
            truncated_blocks: requested_blocks.saturating_sub(limit),
            ..MetricScan::default()
        };
        for task in tasks {
            let part = task.await.map_err(|e| Error::Internal(e.to_string()))??;
            out.rows_considered += part.rows_considered;
            if out.points.is_empty() {
                out.points = part.points;
            } else {
                out.points.extend(part.points);
            }
        }
        record_scan_output(out.rows_considered, out.points.len());
        tracing::debug!(
            metric = %metric_name,
            blocks = block_count,
            rows_considered = out.rows_considered,
            points = out.points.len(),
            admission_wait_ms = admission_wait.as_millis(),
            duration_ms = start_time.elapsed().as_millis(),
            "scan complete"
        );
        Ok(out)
    }

    /// Scans matched series while decoding values only for the smallest
    /// `max_series` fingerprints. The buffer points participate in that limit.
    #[allow(clippy::too_many_arguments)]
    pub async fn scan_filtered_limited(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selector: SeriesSelector,
        max_series: usize,
        volume_start_ns: i64,
        volume_window_ns: i64,
        buffered_points: Vec<DataPoint>,
        buffered_rows: u64,
        max_raw_samples: usize,
    ) -> Result<LimitedMetricScan> {
        Self::scan_selectors_limited(
            blocks,
            metric_name,
            start_ns,
            end_ns,
            vec![selector],
            max_series,
            volume_start_ns,
            volume_window_ns,
            buffered_points,
            buffered_rows,
            max_raw_samples,
        )
        .await
    }

    /// One physical read for several selectors of the same metric.
    ///
    /// A block is read once, for the series any selector accepts, so raw samples,
    /// the volume histogram and `rows_considered` count each row once however many
    /// selectors match it. Each selector still keeps its own `max_series` smallest
    /// fingerprints, and the result holds the union of what they kept;
    /// [`LimitedMetricScan::selector_matched`] says what each matched, so the caller
    /// can narrow its view of the shared points back to that selector's series.
    ///
    /// `buffered_points` must already be filtered by the union of the selectors.
    #[allow(clippy::too_many_arguments)]
    pub async fn scan_selectors_limited(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selectors: Vec<SeriesSelector>,
        max_series: usize,
        volume_start_ns: i64,
        volume_window_ns: i64,
        buffered_points: Vec<DataPoint>,
        buffered_rows: u64,
        max_raw_samples: usize,
    ) -> Result<LimitedMetricScan> {
        if selectors.is_empty() || selectors.len() > MAX_SCAN_SELECTORS {
            return Err(Error::Validation(format!(
                "a scan takes 1 to {MAX_SCAN_SELECTORS} selectors, got {}",
                selectors.len()
            )));
        }
        let scan_started = std::time::Instant::now();
        // Buffered and remote points are already in memory; they use the budget
        // first, and an over-budget query fails here rather than half-answers.
        let disk_budget = (max_raw_samples as u64)
            .checked_sub(buffered_points.len() as u64)
            .ok_or_else(|| {
                Error::Validation(format!(
                    "query reads more than {max_raw_samples} raw samples \
                     (query.max_raw_samples); narrow the time range or the series selector"
                ))
            })?;
        let budget = Arc::new(RowBudget::new(disk_budget));
        let limit = max_scan_blocks();
        let selectors = Arc::new(selectors);
        let blocks = prune_series_blocks(
            blocks,
            &metric_name,
            start_ns,
            end_ns,
            Arc::clone(&selectors),
            limit,
        )
        .await?;
        let requested_blocks = blocks.len();
        let blocks = keep_newest_blocks(blocks, limit);
        let scanned_blocks = blocks.len();
        let truncated_blocks = requested_blocks.saturating_sub(blocks.len());
        // The planning pass opens every block inside a scan slot; warm the
        // footers outside the slots first.
        prefetch_block_footers(&blocks).await;
        let fallback_blocks = blocks.clone();
        let mut plans = Vec::with_capacity(blocks.len());
        let mut tasks = Vec::with_capacity(blocks.len());
        let mut admission_wait = std::time::Duration::ZERO;

        for block in blocks {
            let metric = metric_name.clone();
            let selectors = Arc::clone(&selectors);
            let budget = Arc::clone(&budget);
            let waiting = std::time::Instant::now();
            let permit = acquire_scan_slot().await?;
            admission_wait += waiting.elapsed();
            tasks.push(tokio::task::spawn_blocking(move || {
                let _permit = permit.enter();
                record_scan_block(&block.path);
                Self::plan_limited_block(
                    block,
                    &metric,
                    start_ns,
                    end_ns,
                    &selectors,
                    volume_start_ns,
                    volume_window_ns,
                    &budget,
                )
            }));
        }

        for task in tasks {
            if let Some(plan) = task.await.map_err(|e| Error::Internal(e.to_string()))?? {
                plans.push(plan);
            }
        }
        // Tests change the files here: after every plan is made and before any
        // value pass reads them.
        #[cfg(any(test, feature = "test-hooks"))]
        super::between_passes(
            &plans
                .iter()
                .filter_map(|plan| match plan {
                    LimitedBlockPlan::Indexed(plan) => Some(plan.meta.path.clone()),
                    LimitedBlockPlan::Fallback(_) => None,
                })
                .collect::<Vec<_>>(),
        );

        // Every matched series, with the selectors that matched it.
        let mut fp_mask: HashMap<u64, u64> = HashMap::new();
        for plan in &plans {
            match plan {
                LimitedBlockPlan::Indexed(plan) => {
                    for (_, fingerprint, mask) in &plan.matched {
                        *fp_mask.entry(*fingerprint).or_default() |= mask;
                    }
                }
                LimitedBlockPlan::Fallback(scan) => {
                    for point in &scan.points {
                        fp_mask
                            .entry(point.labels.fingerprint())
                            .or_insert_with(|| selector_mask(&selectors, &point.labels));
                    }
                }
            }
        }
        for point in &buffered_points {
            fp_mask
                .entry(point.labels.fingerprint())
                .or_insert_with(|| selector_mask(&selectors, &point.labels));
        }
        let total_series = fp_mask.len();
        let limited = apply_limit(&fp_mask, selectors.len(), max_series);
        let matched_fingerprints = limited.all;
        let selector_series = limited.per_selector;
        let kept = limited.kept;

        let mut block_points: Vec<Vec<DataPoint>> = (0..plans.len()).map(|_| Vec::new()).collect();
        let mut rows_considered = buffered_rows;
        let mut disk_rows_considered = 0;
        let mut disk_points_returned = 0;
        let mut volume = [0; 60];

        for point in &buffered_points {
            add_volume(
                &mut volume,
                point.timestamp_ns,
                volume_start_ns,
                volume_window_ns,
            );
        }
        for (block_index, plan) in plans.iter_mut().enumerate() {
            match plan {
                LimitedBlockPlan::Fallback(scan) => {
                    rows_considered += scan.rows_considered;
                    disk_rows_considered += scan.rows_considered;
                    for point in scan.points.drain(..) {
                        add_volume(
                            &mut volume,
                            point.timestamp_ns,
                            volume_start_ns,
                            volume_window_ns,
                        );
                        if kept.contains(&point.labels.fingerprint()) {
                            disk_points_returned += 1;
                            block_points[block_index].push(point);
                        }
                    }
                }
                LimitedBlockPlan::Indexed(plan) => {
                    rows_considered += plan.rows_considered;
                    disk_rows_considered += plan.rows_considered;
                    for (bucket, count) in volume.iter_mut().zip(plan.volume) {
                        *bucket += count;
                    }
                }
            }
        }

        let mut read_tasks = Vec::new();
        for (block_index, plan) in plans.into_iter().enumerate() {
            let LimitedBlockPlan::Indexed(plan) = plan else {
                continue;
            };
            let kept_ids: Vec<_> = plan
                .matched
                .iter()
                .filter_map(|(id, fingerprint, _)| kept.contains(fingerprint).then_some(*id))
                .collect();
            let waiting = std::time::Instant::now();
            let permit = acquire_scan_slot().await?;
            admission_wait += waiting.elapsed();
            let budget = Arc::clone(&budget);
            read_tasks.push((
                block_index,
                tokio::task::spawn_blocking(move || {
                    let _permit = permit.enter();
                    Self::read_planned_block(&plan, &kept_ids, start_ns, end_ns, &budget)
                }),
            ));
        }

        let mut indexed_scans = Vec::with_capacity(read_tasks.len());
        let mut read_error = None;
        for (block_index, task) in read_tasks {
            match task.await {
                Ok(Ok(scan)) => indexed_scans.push((block_index, scan)),
                Ok(Err(error @ (Error::Validation(_) | Error::SourceChanged(_)))) => {
                    return Err(error)
                }
                Ok(Err(error)) => read_error = Some(error),
                Err(error) => read_error = Some(Error::Internal(error.to_string())),
            }
        }
        if let Some(error) = read_error {
            tracing::warn!("limited indexed scan failed; retrying with the full scan: {error}");
            drop(block_points);
            let scan = Self::scan_filtered_with_limit(
                fallback_blocks,
                metric_name,
                start_ns,
                end_ns,
                union_selector(&selectors),
                max_scan_blocks(),
                Some(Arc::new(RowBudget::new(disk_budget))),
            )
            .await?;
            return Ok(limit_full_scan(
                scan,
                buffered_points.clone(),
                buffered_rows,
                LimitSummary {
                    max_series,
                    volume_start_ns,
                    volume_window_ns,
                    scanned_blocks,
                    truncated_blocks,
                },
                &selectors,
            ));
        }

        for (block_index, kept_scan) in indexed_scans {
            disk_points_returned += kept_scan.points.len();
            block_points[block_index] = kept_scan.points;
        }

        let points = block_points
            .into_iter()
            .flatten()
            .chain(
                buffered_points
                    .into_iter()
                    .filter(|point| kept.contains(&point.labels.fingerprint())),
            )
            .collect::<Vec<_>>();

        record_scan_output(disk_rows_considered, disk_points_returned);
        tracing::debug!(
            metric = %metric_name,
            rows_considered,
            points = points.len(),
            series = total_series,
            admission_wait_ms = admission_wait.as_millis(),
            duration_ms = scan_started.elapsed().as_millis(),
            "limited metrics scan complete"
        );
        Ok(LimitedMetricScan {
            points,
            rows_considered,
            total_series,
            matched_fingerprints,
            volume,
            scanned_blocks,
            truncated_blocks,
            selectors: selector_series
                .into_iter()
                .map(|matched_fingerprints| SelectorSeries {
                    matched_fingerprints,
                })
                .collect(),
        })
    }

    pub fn scan_block(
        meta: BlockMetadata,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        service_name: Option<&str>,
    ) -> Result<Vec<DataPoint>> {
        let selector = SeriesSelector::all().with_service(service_name.map(|s| s.to_string()));
        Ok(Self::scan_block_filtered(meta, &metric_name, start_ns, end_ns, &selector)?.points)
    }

    /// Kind of every metric across `blocks`. Each block takes a scan slot before its read, as the
    /// other scans do, so metadata obeys `max_concurrent_scans`.
    pub async fn metric_kinds_all(blocks: Vec<BlockMetadata>) -> Result<HashMap<String, String>> {
        let mut tasks = Vec::with_capacity(blocks.len());
        for block in blocks {
            let permit = acquire_scan_slot().await?;
            tasks.push(tokio::task::spawn_blocking(move || {
                let _permit = permit.enter();
                Self::metric_kinds(&block.path)
            }));
        }
        let mut kinds = HashMap::new();
        for task in tasks {
            let found = match task
                .await
                .map_err(|e| Error::Internal(format!("metric kind scan task panicked: {e}")))?
            {
                Ok(found) => found,
                Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    tracing::warn!("Block file not found during metric kind scan, skipping");
                    continue;
                }
                Err(e) => return Err(e),
            };
            for (name, kind) in found {
                kinds.entry(name).or_insert(kind);
            }
        }
        Ok(kinds)
    }

    /// Kind (`Gauge`, `Sum`, ...) of every metric in a raw block, read from its
    /// `metric_kind` column.
    pub fn metric_kinds(path: &std::path::Path) -> Result<HashMap<String, String>> {
        let file = crate::storage::block_store::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mask = ProjectionMask::leaves(
            builder.parquet_schema(),
            project_present(builder.parquet_schema(), &["metric_name", "metric_kind"]),
        );
        let reader = builder
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mut out = HashMap::new();
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let schema = batch.schema();
            let (Ok(n), Ok(k)) = (
                schema.index_of("metric_name"),
                schema.index_of("metric_kind"),
            ) else {
                return Ok(out);
            };
            let utf8 = arrow_schema::DataType::Utf8;
            let names = arrow::compute::cast(batch.column(n), &utf8)
                .map_err(|e| Error::Arrow(e.to_string()))?;
            let kinds = arrow::compute::cast(batch.column(k), &utf8)
                .map_err(|e| Error::Arrow(e.to_string()))?;
            let (Some(names), Some(kinds)) = (
                names.as_any().downcast_ref::<arrow_array::StringArray>(),
                kinds.as_any().downcast_ref::<arrow_array::StringArray>(),
            ) else {
                return Err(Error::Arrow(
                    "metric name/kind columns are not strings".into(),
                ));
            };
            for row in 0..names.len() {
                if !out.contains_key(names.value(row)) {
                    out.insert(names.value(row).to_string(), kinds.value(row).to_string());
                }
            }
        }
        Ok(out)
    }

    /// Metric names a block holds, from its series table; `None` for a block
    /// without one (its names are then only in its rows).
    pub fn indexed_metric_names(path: &std::path::Path) -> Result<Option<Vec<String>>> {
        Ok(open_block(path, 0)?
            .and_then(|opened| opened.series)
            .map(|index| index.metric_names().map(str::to_string).collect()))
    }

    /// [`Self::scan_block_filtered`] charging every materialised sample to
    /// `budget`, which fails the scan once exceeded. Takes no scan slot: the
    /// caller (background rollup work) holds its own admission.
    pub fn scan_block_within(
        meta: BlockMetadata,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        selector: &SeriesSelector,
        budget: &RowBudget,
    ) -> Result<MetricScan> {
        Self::scan_block_budgeted(meta, metric_name, start_ns, end_ns, selector, Some(budget))
    }

    /// Scans one block. See [`Self::scan_filtered`].
    pub fn scan_block_filtered(
        meta: BlockMetadata,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        selector: &SeriesSelector,
    ) -> Result<MetricScan> {
        Self::scan_block_budgeted(meta, metric_name, start_ns, end_ns, selector, None)
    }

    /// [`Self::scan_block_filtered`] charging every materialised sample to
    /// `budget`, so an oversized read fails before it holds the whole block.
    fn scan_block_budgeted(
        meta: BlockMetadata,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        selector: &SeriesSelector,
        budget: Option<&RowBudget>,
    ) -> Result<MetricScan> {
        let Some(opened) = open_block(&meta.path, meta.size_bytes)? else {
            return Ok(MetricScan::default());
        };
        let has_labels_column = opened.meta.schema().index_of("labels").is_ok();
        if let Some(index) = &opened.series {
            let ids = index.select(metric_name, selector, start_ns, end_ns);
            match Self::scan_block_indexed(&opened, index, &ids, start_ns, end_ns, budget) {
                Ok(scan) => return Ok(scan),
                // A table that disagrees with its file costs speed, not
                // correctness: the rows are still there to be scanned.
                Err(e @ Error::Validation(_)) => return Err(e),
                Err(e) if has_labels_column => tracing::warn!(
                    path = ?meta.path,
                    "indexed block scan failed, scanning without the series table: {e}"
                ),
                Err(e) => return Err(e),
            }
        }
        if !has_labels_column {
            return Err(Error::Arrow(
                "metrics block without a labels column requires a valid series index".into(),
            ));
        }
        let OpenedBlock {
            source: file, meta, ..
        } = opened;
        let service_name = selector.service.as_deref();
        let filter = selector.filter.clone();
        let reader_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, meta);

        // Skip row groups whose timestamp statistics cannot overlap the query
        // window: on a multi-row-group block this turns "decode the block" into
        // "decode the slice in range".
        let mut groups =
            row_groups_in_range(reader_builder.metadata(), "timestamp_ns", start_ns, end_ns)
                .unwrap_or_else(|| (0..reader_builder.metadata().num_row_groups()).collect());

        // Then narrow by value. Time statistics alone cannot help here: a block
        // interleaves every metric it holds, so every row group in the window
        // matches and all of them get decoded.
        groups = row_groups_matching_value(&reader_builder, &groups, "metric_name", metric_name);
        // Rows are written grouped by (metric, resource), so `service_name`
        // statistics are exact per row group too. Pruning on service is what a
        // `{service.name="api"}` selector needs once the metric has narrowed
        // things down - and on a multi-tenant cluster it is usually the
        // selective dimension, not the metric.
        if let Some(service) = service_name {
            groups = row_groups_matching_value(&reader_builder, &groups, "service_name", service);
        }
        if groups.is_empty() {
            return Ok(MetricScan::default());
        }
        // Read only the seven columns this path decodes; the other eight are
        // per-row data a range query never touches.
        let mask = ProjectionMask::leaves(
            reader_builder.parquet_schema(),
            project_present(reader_builder.parquet_schema(), &METRIC_SCAN_COLUMNS),
        );
        let reader_builder = match page_ranges_in_time(
            reader_builder.metadata(),
            "timestamp_ns",
            start_ns,
            end_ns,
            &groups,
        ) {
            Some(ranges) if ranges.is_empty() => return Ok(MetricScan::default()),
            Some(ranges) => restrict_to_ranges(reader_builder, &ranges),
            None => reader_builder.with_row_groups(groups),
        };
        let reader = reader_builder
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut out = MetricScan::default();
        let mut resolver = SeriesResolver::new(filter);

        for record_batch in reader {
            check_cancelled()?;
            let record_batch = record_batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let points_before = out.points.len();

            // Resolved by name because the projection renumbers positions.
            let [c_ts, c_name, c_svc, c_labels, c_vf, c_vi, c_vc] =
                metric_scan_indices(&record_batch.schema())?;
            let ts_arr = record_batch
                .column(c_ts)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid timestamp column".into()))?;
            let name_arr = record_batch
                .column(c_name)
                .as_any()
                .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
                .ok_or_else(|| Error::Arrow("Invalid metric_name column".into()))?;
            let name_values = name_arr
                .values()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| Error::Arrow("Invalid metric_name values".into()))?;
            let svc_arr = record_batch
                .column(c_svc)
                .as_any()
                .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
                .ok_or_else(|| Error::Arrow("Invalid service_name column".into()))?;
            let svc_values = svc_arr
                .values()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| Error::Arrow("Invalid service_name values".into()))?;
            let labels_col = {
                let col = record_batch.column(c_labels);
                match col
                    .as_any()
                    .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
                {
                    Some(d) => LabelsColumn::Dict {
                        keys: d.keys(),
                        values: d
                            .values()
                            .as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .ok_or_else(|| Error::Arrow("Invalid labels values".into()))?,
                        values_ref: d.values(),
                    },
                    None => LabelsColumn::Plain(
                        col.as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .ok_or_else(|| Error::Arrow("Invalid labels column".into()))?,
                    ),
                }
            };
            let vf_arr = record_batch
                .column(c_vf)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .ok_or_else(|| Error::Arrow("Invalid value_float column".into()))?;
            let vi_arr = record_batch
                .column(c_vi)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .ok_or_else(|| Error::Arrow("Invalid value_int column".into()))?;
            let vc_arr = record_batch
                .column(c_vc)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| Error::Arrow("Invalid value_complex column".into()))?;

            // Which dictionary entries carry the requested metric: one compare
            // per distinct name, then a table lookup per row.
            let name_ok: Vec<bool> = (0..name_values.len())
                .map(|i| metric_name.is_empty() || name_values.value(i) == metric_name)
                .collect();

            match &labels_col {
                LabelsColumn::Dict { values_ref, .. } => {
                    resolver.rebind(values_ref, svc_arr.values());
                }
                LabelsColumn::Plain(_) => {
                    resolver.slots.clear();
                    resolver.labels_dict = None;
                    resolver.svc_dict = None;
                }
            }
            let mut plain_cache: HashMap<(&str, &str), Option<crate::LabelSet>> = HashMap::new();

            for row in 0..record_batch.num_rows() {
                // Cheap filters first: no allocations unless the row matches.
                let t = ts_arr.value(row);
                if t < start_ns || t > end_ns {
                    continue;
                }
                if !name_ok[name_arr.keys().value(row) as usize] {
                    continue;
                }
                out.rows_considered += 1;

                let svc_key = if svc_arr.is_null(row) {
                    None
                } else {
                    Some(svc_arr.keys().value(row))
                };
                let slot: &Option<crate::LabelSet> = match &labels_col {
                    LabelsColumn::Dict { keys, values, .. } => {
                        let lk = keys.value(row);
                        let id = ((lk as u32 as u64) << 32)
                            | svc_key.map_or(u32::MAX, |k| k as u32) as u64;
                        match resolver.slots.get(&id) {
                            Some(s) => s,
                            None => {
                                let svc = svc_key.map_or("", |k| svc_values.value(k as usize));
                                let built = resolver.build(values.value(lk as usize), svc)?;
                                resolver.slots.entry(id).or_insert(built)
                            }
                        }
                    }
                    LabelsColumn::Plain(col) => {
                        let labels_json = col.value(row);
                        let svc = svc_key.map_or("", |k| svc_values.value(k as usize));
                        match plain_cache.entry((labels_json, svc)) {
                            std::collections::hash_map::Entry::Occupied(o) => &*o.into_mut(),
                            std::collections::hash_map::Entry::Vacant(v) => {
                                &*v.insert(resolver.build(labels_json, svc)?)
                            }
                        }
                    }
                };
                let Some(labels) = slot else { continue };
                out.points.push(DataPoint {
                    timestamp_ns: t,
                    value: decode_value(Some(vf_arr), Some(vi_arr), vc_arr, row)?,
                    labels: labels.clone(),
                });
            }
            if let Some(budget) = budget {
                budget.take(out.points.len() - points_before)?;
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    /// The value pass for one planned block: reopens it, checks it is still the
    /// file that was planned, and reads the kept series.
    ///
    /// A block that was retired, replaced or rewritten since planning is
    /// [`Error::SourceChanged`], not a read of whatever is there now: the planned
    /// series ids index the old file's table. The scan returns it to its caller,
    /// which holds the block index and scans again from the current list; this
    /// layer cannot, because its block list is the stale one.
    pub(super) fn read_planned_block(
        plan: &IndexedBlockPlan,
        kept_ids: &[u32],
        start_ns: i64,
        end_ns: i64,
        budget: &RowBudget,
    ) -> Result<MetricScan> {
        if kept_ids.is_empty() {
            return Ok(MetricScan::default());
        }
        let Some(opened) = open_block(&plan.meta.path, plan.meta.size_bytes)? else {
            return Err(Error::SourceChanged(format!(
                "planned block {:?} disappeared before it was read",
                plan.meta.path
            )));
        };
        if opened.stamp != plan.stamp {
            return Err(Error::SourceChanged(format!(
                "planned block {:?} changed before it was read",
                plan.meta.path
            )));
        }
        let index = opened
            .series
            .as_deref()
            .ok_or_else(|| Error::Internal("planned indexed block lost its series table".into()))?;
        Self::scan_block_indexed(&opened, index, kept_ids, start_ns, end_ns, Some(budget))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan_limited_block(
        meta: BlockMetadata,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        selectors: &[SeriesSelector],
        volume_start_ns: i64,
        volume_window_ns: i64,
        budget: &RowBudget,
    ) -> Result<Option<LimitedBlockPlan>> {
        // The paths that read rows without a series table take one selector that
        // accepts what any of them does.
        let selector = &union_selector(selectors);
        let opened = match open_block(&meta.path, meta.size_bytes) {
            Ok(Some(opened)) => opened,
            Ok(None) => return Ok(None),
            Err(error) => {
                tracing::warn!(path = ?meta.path, "limited scan planning failed; retrying block normally: {error}");
                return Self::scan_block_budgeted(
                    meta,
                    metric_name,
                    start_ns,
                    end_ns,
                    selector,
                    Some(budget),
                )
                .map(|scan| Some(LimitedBlockPlan::Fallback(scan)));
            }
        };
        let Some(index) = &opened.series else {
            return Self::scan_block_budgeted(
                meta,
                metric_name,
                start_ns,
                end_ns,
                selector,
                Some(budget),
            )
            .map(|scan| Some(LimitedBlockPlan::Fallback(scan)));
        };

        let planned = (|| {
            // Each selector asks the table itself, so each keeps its own narrowing
            // by label postings; the block's series are the union, in id order.
            let mut masks: std::collections::BTreeMap<u32, u64> = Default::default();
            for (i, selector) in selectors.iter().enumerate() {
                for id in index.select(metric_name, selector, start_ns, end_ns) {
                    *masks.entry(id).or_default() |= 1 << i;
                }
            }
            let candidates: Vec<_> = masks
                .into_iter()
                .map(|(id, mask)| Ok((id, index.labels(id)?.fingerprint(), mask)))
                .collect::<Result<_>>()?;
            let timestamps = Self::scan_block_indexed_timestamps(
                &opened,
                index,
                &candidates.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
                start_ns,
                end_ns,
                volume_start_ns,
                volume_window_ns,
            )?;
            let matched_ids: HashSet<_> = timestamps.matched_ids.iter().copied().collect();
            let matched = candidates
                .into_iter()
                .filter(|(id, _, _)| matched_ids.contains(id))
                .collect();
            Ok::<_, Error>((matched, timestamps.rows_considered, timestamps.volume))
        })();

        match planned {
            Ok((matched, rows_considered, volume)) => {
                let stamp = opened.stamp;
                // The descriptor and footer are released here, before the plan is
                // queued behind the scan slots.
                drop(opened);
                Ok(Some(LimitedBlockPlan::Indexed(Box::new(
                    IndexedBlockPlan {
                        meta,
                        stamp,
                        matched,
                        rows_considered,
                        volume,
                    },
                ))))
            }
            Err(error) => {
                tracing::warn!(path = ?meta.path, "limited scan planning failed; retrying block normally: {error}");
                Self::scan_block_budgeted(
                    meta,
                    metric_name,
                    start_ns,
                    end_ns,
                    selector,
                    Some(budget),
                )
                .map(|scan| Some(LimitedBlockPlan::Fallback(scan)))
            }
        }
    }

    fn scan_block_indexed_timestamps(
        opened: &OpenedBlock,
        index: &SeriesIndex,
        ids: &[u32],
        start_ns: i64,
        end_ns: i64,
        volume_start_ns: i64,
        volume_window_ns: i64,
    ) -> Result<TimestampScan> {
        if ids.is_empty() {
            return Ok(TimestampScan::default());
        }
        let file = opened.source.clone();
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, opened.meta.clone());
        let (groups, selection) = plan_row_selection(builder.metadata(), &row_ranges(index, ids));
        let mask = ProjectionMask::leaves(
            builder.parquet_schema(),
            project_present(builder.parquet_schema(), &INDEXED_TIMESTAMP_COLUMN),
        );
        let reader = builder
            .with_row_groups(groups)
            .with_row_selection(selection)
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut out = TimestampScan::default();
        let mut series = ids.iter().map(|id| -> Result<_> {
            let (_, rows, min_ts, max_ts) = index.bounds(*id).ok_or_else(|| {
                Error::Internal("selected series id is missing from its table".into())
            })?;
            Ok((*id, rows as usize, min_ts, max_ts))
        });
        let mut current = series.next().transpose()?;
        let mut left = current.as_ref().map_or(0, |(_, rows, _, _)| *rows);
        let mut current_matched = false;
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let ts_idx = batch.schema().index_of("timestamp_ns").map_err(|_| {
                Error::Arrow("metrics scan is missing the timestamp_ns column".into())
            })?;
            let ts_arr = batch
                .column(ts_idx)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid timestamp column".into()))?;
            let mut row = 0;
            while row < batch.num_rows() {
                let Some((_, _, min_ts, max_ts)) = current else {
                    return Err(Error::Internal(
                        "block holds more selected rows than its series table lists".into(),
                    ));
                };
                let take = left.min(batch.num_rows() - row);
                let inside = min_ts >= start_ns && max_ts <= end_ns;
                for r in row..row + take {
                    let timestamp = ts_arr.value(r);
                    if inside || (timestamp >= start_ns && timestamp <= end_ns) {
                        out.rows_considered += 1;
                        current_matched = true;
                        add_volume(
                            &mut out.volume,
                            timestamp,
                            volume_start_ns,
                            volume_window_ns,
                        );
                    }
                }
                row += take;
                left -= take;
                if left == 0 {
                    if current_matched {
                        if let Some((id, _, _, _)) = current {
                            out.matched_ids.push(id);
                        }
                    }
                    current = series.next().transpose()?;
                    left = current.as_ref().map_or(0, |(_, rows, _, _)| *rows);
                    current_matched = false;
                }
            }
        }
        if current.is_some() {
            return Err(Error::Internal(
                "block holds fewer selected rows than its series table lists".into(),
            ));
        }
        Ok(out)
    }

    /// Reads one block through its series table.
    ///
    /// The table names the series that qualify and the rows each occupies, so
    /// only those rows are requested from Parquet - and of those only the
    /// timestamp and value columns. Labels come from the table; the label, metric
    /// name and service columns are not read at all.
    fn scan_block_indexed(
        opened: &OpenedBlock,
        index: &SeriesIndex,
        ids: &[u32],
        start_ns: i64,
        end_ns: i64,
        budget: Option<&RowBudget>,
    ) -> Result<MetricScan> {
        if ids.is_empty() {
            return Ok(MetricScan::default());
        }
        let file = opened.source.clone();
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, opened.meta.clone());
        let (groups, selection) = plan_row_selection(builder.metadata(), &row_ranges(index, ids));
        let mask = ProjectionMask::leaves(
            builder.parquet_schema(),
            project_present(builder.parquet_schema(), &INDEXED_SCAN_COLUMNS),
        );
        let reader = builder
            .with_row_groups(groups)
            .with_row_selection(selection)
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        let mut out = MetricScan::default();
        // Rows arrive in series order, `rows` of them per selected series.
        let mut series = ids.iter().map(|id| -> Result<_> {
            let (_, rows, min_ts, max_ts) = index.bounds(*id).ok_or_else(|| {
                Error::Internal("selected series id is missing from its table".into())
            })?;
            Ok((rows as usize, min_ts, max_ts, index.labels(*id)?))
        });
        let mut current = series.next().transpose()?;
        let mut left = current.as_ref().map_or(0, |(rows, _, _, _)| *rows);
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let points_before = out.points.len();
            let schema = batch.schema();
            let col = |name: &str| {
                schema
                    .index_of(name)
                    .map_err(|_| Error::Arrow(format!("metrics scan is missing the {name} column")))
            };
            let ts_arr = batch
                .column(col("timestamp_ns")?)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::Arrow("Invalid timestamp column".into()))?;
            let vf_arr = batch
                .column(col("value_float")?)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .ok_or_else(|| Error::Arrow("Invalid value_float column".into()))?;
            let vi_arr = batch
                .column(col("value_int")?)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .ok_or_else(|| Error::Arrow("Invalid value_int column".into()))?;
            let vc_arr = batch
                .column(col("value_complex")?)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| Error::Arrow("Invalid value_complex column".into()))?;

            let mut row = 0;
            while row < batch.num_rows() {
                let Some((_, _, _, labels)) = current.as_ref() else {
                    return Err(Error::Internal(
                        "block holds more selected rows than its series table lists".into(),
                    ));
                };
                let take = left.min(batch.num_rows() - row);
                // A series wholly inside the window needs no per-row time check.
                let inside = current
                    .as_ref()
                    .is_some_and(|(_, min_ts, max_ts, _)| *min_ts >= start_ns && *max_ts <= end_ns);
                for r in row..row + take {
                    let t = ts_arr.value(r);
                    if !inside && (t < start_ns || t > end_ns) {
                        continue;
                    }
                    out.rows_considered += 1;
                    out.points.push(DataPoint {
                        timestamp_ns: t,
                        value: decode_value(Some(vf_arr), Some(vi_arr), vc_arr, r)?,
                        labels: labels.clone(),
                    });
                }
                row += take;
                left -= take;
                if left == 0 {
                    current = series.next().transpose()?;
                    left = current.as_ref().map_or(0, |(rows, _, _, _)| *rows);
                }
            }
            if let Some(budget) = budget {
                budget.take(out.points.len() - points_before)?;
            }
        }
        if current.is_some() {
            return Err(Error::Internal(
                "block holds fewer selected rows than its series table lists".into(),
            ));
        }
        Ok(out)
    }
}
