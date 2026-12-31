//! Metric scans: the series-table path and the full-scan fallback.

use super::block::{open_block, OpenedBlock};
use super::pruning::{
    page_ranges_in_time, plan_row_selection, prefetch_columns, project_present, restrict_to_ranges,
    row_groups_in_range, row_groups_matching_value,
};
use super::step_cache::{self, MAX_ENTRY_SAMPLES, STEP_CACHE_NS, VOLUME_CELL_NS};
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
use std::collections::HashMap;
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

/// The times a query evaluates instant selectors at: `start_ns` and every
/// `step_ns` after it. Such a selector reads only the newest sample at or before
/// each, so a scan given the grid keeps one sample a series between two times.
#[derive(Debug, Clone, Copy)]
pub struct StepGrid {
    pub start_ns: i64,
    pub step_ns: i64,
}

impl StepGrid {
    /// The samples that compete with one at `t`: those after the last
    /// evaluation time before it, up to the first one that can see it.
    pub(super) fn slot_of(&self, t: i64) -> (i64, i64) {
        if t <= self.start_ns {
            return (i64::MIN, self.start_ns);
        }
        let step = self.step_ns.max(1);
        let after = self.start_ns + (t.saturating_sub(self.start_ns + 1) / step) * step;
        (after, after.saturating_add(step))
    }
}

/// One series' samples from a scan, in block order, then buffered ones.
#[derive(Debug)]
pub struct ScannedSeries {
    pub labels: crate::LabelSet,
    pub samples: Vec<(i64, crate::MetricValue)>,
}

/// Unflushed points grouped by series as they are read from the buffer, and
/// thinned like disk rows when the query has a [`StepGrid`].
pub struct BufferedSeries {
    set: SeriesSet,
    /// Per series of `set`, where its last thinned sample sits.
    kept: Vec<usize>,
    grid: Option<StepGrid>,
    volume_window: (i64, i64),
    volume: [u64; 60],
    /// Rows the buffer looked at, matching or not.
    pub rows_considered: u64,
}

impl BufferedSeries {
    pub fn new(grid: Option<StepGrid>, volume_start_ns: i64, volume_window_ns: i64) -> Self {
        Self {
            set: SeriesSet::default(),
            kept: Vec::new(),
            grid,
            volume_window: (volume_start_ns, volume_window_ns),
            volume: [0; 60],
            rows_considered: 0,
        }
    }

    /// Adds a point the query's selectors accept.
    pub fn add(&mut self, point: &DataPoint) {
        let t = point.timestamp_ns;
        let (volume_start_ns, window_ns) = self.volume_window;
        add_volume(&mut self.volume, t, volume_start_ns, window_ns);
        let at = self.set.slot(&point.labels);
        let samples = &mut self.set.series[at].samples;
        // Histograms are read as a separate channel and are never thinned.
        let number = matches!(
            point.value,
            crate::MetricValue::Double(_) | crate::MetricValue::Int(_)
        );
        let Some((after, upto)) = self.grid.filter(|_| number).map(|grid| grid.slot_of(t)) else {
            samples.push((t, point.value.clone()));
            return;
        };
        self.kept.resize(self.kept.len().max(at + 1), usize::MAX);
        match samples.get_mut(self.kept[at]) {
            Some(last) if last.0 > after && last.0 <= upto => {
                if last.0 <= t {
                    *last = (t, point.value.clone());
                }
            }
            _ => {
                self.kept[at] = samples.len();
                samples.push((t, point.value.clone()));
            }
        }
    }

    fn len(&self) -> usize {
        self.set.series.iter().map(|s| s.samples.len()).sum()
    }
}

/// A metrics scan grouped by series.
#[derive(Debug)]
pub struct SeriesScan {
    /// One entry per distinct label set, ascending by fingerprint.
    pub series: Vec<ScannedSeries>,
    /// Rows considered by the disk scan and memory buffer.
    pub rows_considered: u64,
    /// Counts every matched point in the visible timeline.
    pub volume: [u64; 60],
    /// Blocks this scan dispatched (at most the configured limit).
    pub scanned_blocks: usize,
    /// Blocks the query asked for but the scan limit dropped. Nonzero means
    /// the result is incomplete and the query layer must warn.
    pub truncated_blocks: usize,
    /// Listed blocks whose file was gone. A compaction may have replaced them
    /// after the list was taken, so the caller takes it again and rescans.
    pub missing_blocks: usize,
}

/// What one block contributes to a [`SeriesScan`]. The runs' samples share one
/// buffer: a block holds a short run of each of many series.
pub(super) struct BlockSeries {
    /// Each series' labels and how many of `samples`, in order, are its own.
    pub(super) runs: Vec<(crate::LabelSet, usize)>,
    pub(super) samples: Vec<(i64, crate::MetricValue)>,
    pub(super) rows_considered: u64,
    pub(super) volume: [u64; 60],
}

/// Joins runs of samples by label set.
#[derive(Default)]
struct SeriesSet {
    at: HashMap<u64, usize>,
    series: Vec<ScannedSeries>,
    /// Where the last run went: blocks list their series in the same order, so
    /// the next run usually belongs right after it.
    last: usize,
}

impl SeriesSet {
    /// Where the series with these labels is, adding it if it is new.
    fn slot(&mut self, labels: &crate::LabelSet) -> usize {
        let fingerprint = labels.fingerprint();
        let next = self.last + 1;
        let guessed = [next, self.last, 0].into_iter().find(|&at| {
            self.series
                .get(at)
                .is_some_and(|s| s.labels.fingerprint() == fingerprint)
        });
        let at = match guessed {
            Some(at) => at,
            None => *self.at.entry(fingerprint).or_insert_with(|| {
                self.series.push(ScannedSeries {
                    labels: labels.clone(),
                    samples: Vec::new(),
                });
                self.series.len() - 1
            }),
        };
        self.last = at;
        at
    }

    /// Joins the runs of every block. Run lengths are summed first, so each
    /// series is allocated once and never for more than it holds.
    fn push_blocks(&mut self, blocks: Vec<BlockSeries>) {
        let mut sizes = Vec::new();
        let mut places = Vec::new();
        for (labels, len) in blocks.iter().flat_map(|block| &block.runs) {
            let at = self.slot(labels);
            sizes.resize(sizes.len().max(at + 1), 0);
            sizes[at] += len;
            places.push(at);
        }
        for (series, size) in self.series.iter_mut().zip(sizes) {
            series.samples.reserve(size);
        }
        let mut places = places.into_iter();
        for block in blocks {
            let mut samples = block.samples.into_iter();
            for ((_, len), at) in block.runs.into_iter().zip(places.by_ref()) {
                self.series[at].samples.extend(samples.by_ref().take(len));
            }
        }
    }

    /// Adds points read one at a time, such as the buffer's, which arrive with
    /// series interleaved. Sized first, so nothing is allocated per point.
    fn push_points(&mut self, points: Vec<DataPoint>) {
        let places: Vec<usize> = points.iter().map(|p| self.slot(&p.labels)).collect();
        let mut sizes = vec![0; self.series.len()];
        for &at in &places {
            sizes[at] += 1;
        }
        for (series, size) in self.series.iter_mut().zip(sizes) {
            series.samples.reserve(size);
        }
        for (point, at) in points.into_iter().zip(places) {
            self.series[at]
                .samples
                .push((point.timestamp_ns, point.value));
        }
    }

    /// Adds another set's samples after this one's, moving whole series that are
    /// new here.
    fn append(&mut self, other: SeriesSet) {
        for series in other.series {
            let at = self.slot(&series.labels);
            let samples = &mut self.series[at].samples;
            if samples.is_empty() {
                *samples = series.samples;
            } else {
                samples.reserve_exact(series.samples.len());
                samples.extend(series.samples);
            }
        }
    }

    fn finish(mut self) -> Vec<ScannedSeries> {
        self.series.sort_by_key(|s| s.labels.fingerprint());
        self.series
    }
}

/// [`add_volume`] for ascending timestamps: one search a bucket, not one step a
/// row.
fn add_run_volume(volume: &mut [u64; 60], timestamps: &[i64], start_ns: i64, window_ns: i64) {
    if window_ns <= 0 {
        return;
    }
    let mut at = match timestamps.first() {
        Some(&first) if first >= start_ns => 0,
        _ => timestamps.partition_point(|&t| t < start_ns),
    };
    let Some(&last) = timestamps.last() else {
        return;
    };
    while at < timestamps.len() {
        let bucket = ((timestamps[at] - start_ns) / window_ns).clamp(0, 59);
        let end = start_ns + (bucket + 1) * window_ns;
        let next = if bucket == 59 || last < end {
            timestamps.len()
        } else {
            at + before(&timestamps[at..], end)
        };
        volume[bucket as usize] += (next - at) as u64;
        at = next;
    }
}

/// How many of the ordered `times` are before `end`, given that the first one is
/// and the last one is not. Evenly spaced samples are found by proportion, which
/// two comparisons confirm; anything else is searched.
fn before(times: &[i64], end: i64) -> usize {
    let (first, last) = (times[0], times[times.len() - 1]);
    let guess = ((i128::from(end) - i128::from(first)) * (times.len() - 1) as i128
        / (i128::from(last) - i128::from(first))) as usize
        + 1;
    if guess < times.len() && times[guess - 1] < end && times[guess] >= end {
        guess
    } else {
        times.partition_point(|&t| t < end)
    }
}

/// How many leading values satisfy `keep`, which must hold for a prefix only.
/// Searches outwards from the start, so a short run costs little however long
/// the slice.
fn leading(values: &[i64], keep: impl Fn(i64) -> bool) -> usize {
    let (mut low, mut step) = (0, 1);
    while values.get(low + step - 1).is_some_and(|&v| keep(v)) {
        low += step;
        step *= 2;
    }
    let high = values.len().min(low + step);
    low + values[low..high].partition_point(|&v| keep(v))
}

/// Appends a sample that competes with the ones in `slot`: of those the newest
/// wins, the later row on a tie. `kept` is where the last thinned sample sits;
/// histograms may follow it. Samples before `run` belong to other series.
fn keep_newest_in_slot(
    samples: &mut Vec<(i64, crate::MetricValue)>,
    kept: &mut usize,
    run: usize,
    slot: (i64, i64),
    t: i64,
    value: impl FnOnce() -> Result<crate::MetricValue>,
) -> Result<()> {
    match samples.get_mut(*kept).filter(|_| *kept >= run) {
        Some(last) if last.0 > slot.0 && last.0 <= slot.1 => {
            if last.0 <= t {
                *last = (t, value()?);
            }
        }
        _ => {
            *kept = samples.len();
            samples.push((t, value()?));
        }
    }
    Ok(())
}

/// Adds the sample count of each volume cell `times` falls in.
fn count_cells(cells: &mut HashMap<i64, u32>, times: &[i64]) {
    let cell = |t: i64| t.div_euclid(VOLUME_CELL_NS);
    for run in times.chunk_by(|&a, &b| cell(a) == cell(b)) {
        if let Some(&first) = run.first() {
            *cells
                .entry(cell(first).saturating_mul(VOLUME_CELL_NS))
                .or_insert(0) += run.len() as u32;
        }
    }
}

/// Thins a block's cached steps to the query's grid and counts its volume.
fn from_steps(
    entry: &step_cache::Entry,
    grid: StepGrid,
    (volume_start_ns, volume_window_ns): (i64, i64),
    budget: &RowBudget,
) -> Result<BlockSeries> {
    let mut out = BlockSeries {
        runs: Vec::with_capacity(entry.series.runs.len()),
        samples: Vec::new(),
        rows_considered: 0,
        volume: [0; 60],
    };
    for &(t, count) in &entry.cells {
        out.rows_considered += u64::from(count);
        if let Some(bucket) = super::volume_bucket(t, volume_start_ns, volume_window_ns) {
            out.volume[bucket] += u64::from(count);
        }
    }
    let mut cached = entry.series.samples.iter();
    for (labels, len) in &entry.series.runs {
        let start = out.samples.len();
        let mut kept = usize::MAX;
        for (t, value) in cached.by_ref().take(*len) {
            let slot = grid.slot_of(*t);
            keep_newest_in_slot(&mut out.samples, &mut kept, start, slot, *t, || {
                Ok(value.clone())
            })?;
        }
        out.runs.push((labels.clone(), out.samples.len() - start));
    }
    budget.take(out.samples.len())?;
    Ok(out)
}

fn add_volume(volume: &mut [u64; 60], timestamp_ns: i64, start_ns: i64, window_ns: i64) {
    if let Some(bucket) = super::volume_bucket(timestamp_ns, start_ns, window_ns) {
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
    let total = blocks.len();
    let permit = acquire_scan_slot().await?;
    let (blocks, metric, selectors) = tokio::task::spawn_blocking(move || {
        let _permit = permit.enter();
        let blocks = super::retain_blocks(blocks, |b| {
            crate::storage::block_filter::rules_out_series(&b.path, b.source(), &metric, &selectors)
        });
        (blocks, metric, selectors)
    })
    .await
    .map_err(|e| Error::Internal(e.to_string()))?;
    let blocks = blocks?;
    super::count(super::Count::BlocksPruned, (total - blocks.len()) as u64);
    if blocks.len() <= limit {
        return Ok(blocks);
    }
    let (blocks, probed) = probe_blocks(blocks, limit, move |opened| {
        opened.series.as_ref().is_some_and(|index| {
            selectors
                .iter()
                .all(|s| index.select(&metric, s, start_ns, end_ns).is_empty())
        })
    })
    .await?;
    super::count(super::Count::BlocksPruned, probed as u64);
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

/// Decodes a MetricValue from the three value columns without re-downcasting.
fn decode_value(
    vf: Option<&arrow_array::Float64Array>,
    vi: Option<&arrow_array::Int64Array>,
    vc: Option<&arrow_array::StringArray>,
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
    let Some(vc) = vc else {
        return Err(Error::Arrow("metrics row holds no value".into()));
    };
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
                record_scan_block(&block.path, block.row_count);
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

    /// Reads the series of one metric that any selector accepts, grouped by
    /// series. A block is read once, so raw samples, the volume histogram and
    /// `rows_considered` count each row once however many selectors match it.
    ///
    /// `buffered` must hold only points the union of the selectors accepts, and
    /// be thinned on the same grid or none.
    /// `grid` is for a query that reads these series only through instant
    /// selectors evaluated on it: blocks with a series table then return the
    /// samples such a selector can see, and only those are charged to
    /// `max_raw_samples`.
    #[allow(clippy::too_many_arguments)]
    pub async fn scan_series(
        blocks: Vec<BlockMetadata>,
        metric_name: String,
        start_ns: i64,
        end_ns: i64,
        selectors: Vec<SeriesSelector>,
        volume_start_ns: i64,
        volume_window_ns: i64,
        buffered: BufferedSeries,
        max_raw_samples: usize,
        grid: Option<StepGrid>,
    ) -> Result<SeriesScan> {
        if selectors.is_empty() {
            return Err(Error::Validation("a scan takes a selector".into()));
        }
        let scan_started = std::time::Instant::now();
        // Buffered and remote points are already in memory; they use the budget
        // first, and an over-budget query fails here rather than half-answers.
        let disk_budget = (max_raw_samples as u64)
            .checked_sub(buffered.len() as u64)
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
        // Warm the footers outside the scan slots first.
        prefetch_block_footers(&blocks).await;
        // Tests change the files here: after the list is taken and before any
        // block is read.
        #[cfg(any(test, feature = "test-hooks"))]
        super::before_read(&blocks.iter().map(|b| b.path.clone()).collect::<Vec<_>>());

        // The query asked for steps, and every one of its evaluation times and
        // volume bucket edges is on a boundary they can answer.
        let on_steps = grid.filter(|g| {
            super::context::step_cache_wanted()
                && g.start_ns % STEP_CACHE_NS == 0
                && g.step_ns % STEP_CACHE_NS == 0
                && volume_start_ns % VOLUME_CELL_NS == 0
                && volume_window_ns % VOLUME_CELL_NS == 0
        });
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
                record_scan_block(&block.path, block.row_count);
                Self::read_series_block(
                    block,
                    &metric,
                    start_ns,
                    end_ns,
                    &selectors,
                    (volume_start_ns, volume_window_ns),
                    &budget,
                    grid,
                    on_steps,
                )
            }));
        }

        let mut blocks = Vec::with_capacity(tasks.len());
        let mut volume = [0; 60];
        let (mut disk_rows, mut disk_points, mut missing_blocks) = (0u64, 0usize, 0usize);
        for task in tasks {
            let Some(block) = task.await.map_err(|e| Error::Internal(e.to_string()))?? else {
                missing_blocks += 1;
                continue;
            };
            disk_rows += block.rows_considered;
            disk_points += block.samples.len();
            for (total, count) in volume.iter_mut().zip(block.volume) {
                *total += count;
            }
            blocks.push(block);
        }
        // Buffered samples follow the blocks' in every series.
        for (total, count) in volume.iter_mut().zip(buffered.volume) {
            *total += count;
        }
        let rows_considered = disk_rows + buffered.rows_considered;
        let mut set = SeriesSet::default();
        set.push_blocks(blocks);
        set.append(buffered.set);
        let series = set.finish();

        record_scan_output(disk_rows, disk_points);
        tracing::debug!(
            metric = %metric_name,
            rows_considered,
            series = series.len(),
            admission_wait_ms = admission_wait.as_millis(),
            duration_ms = scan_started.elapsed().as_millis(),
            "series scan complete"
        );
        Ok(SeriesScan {
            series,
            rows_considered,
            volume,
            scanned_blocks,
            truncated_blocks,
            missing_blocks,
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
            match Self::read_indexed(
                &opened,
                index,
                &ids,
                start_ns,
                end_ns,
                (0, 0),
                budget,
                None,
                None,
            ) {
                Ok(block) => {
                    let mut out = MetricScan {
                        rows_considered: block.rows_considered,
                        ..Default::default()
                    };
                    out.points.reserve(block.samples.len());
                    let mut samples = block.samples.into_iter();
                    for (labels, len) in block.runs {
                        out.points.extend(samples.by_ref().take(len).map(
                            |(timestamp_ns, value)| DataPoint {
                                timestamp_ns,
                                value,
                                labels: labels.clone(),
                            },
                        ));
                    }
                    return Ok(out);
                }
                // A table that disagrees with its file costs speed, not
                // correctness: the rows are still there to be scanned.
                Err(e @ Error::Validation(_)) => return Err(e),
                Err(e) if has_labels_column => {
                    super::count(super::Count::SeriesTableRejected, 1);
                    tracing::warn!(
                        path = ?meta.path,
                        "indexed block scan failed, scanning without the series table: {e}"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        super::count(super::Count::BlocksUnindexed, 1);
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

            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                record_batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(
                record_batch.num_rows() * std::mem::size_of::<DataPoint>(),
            );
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
                    value: decode_value(Some(vf_arr), Some(vi_arr), Some(vc_arr), row)?,
                    labels: labels.clone(),
                });
            }
            if let Some(budget) = budget {
                budget.take(out.points.len() - points_before)?;
            }
        }
        Ok(out)
    }

    /// One block of [`Self::scan_series`]; `None` when its file is gone.
    #[allow(clippy::too_many_arguments)]
    fn read_series_block(
        meta: BlockMetadata,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        selectors: &[SeriesSelector],
        volume: (i64, i64),
        budget: &RowBudget,
        grid: Option<StepGrid>,
        on_steps: Option<StepGrid>,
    ) -> Result<Option<BlockSeries>> {
        match open_block(&meta.path, meta.size_bytes) {
            Ok(None) => return Ok(None),
            Ok(Some(opened)) => {
                if let Some(index) = &opened.series {
                    // Each selector asks the table itself, so each keeps its own
                    // narrowing by label postings; the series are the union.
                    let mut ids: Vec<u32> = selectors
                        .iter()
                        .flat_map(|s| index.select(metric_name, s, start_ns, end_ns))
                        .collect();
                    ids.sort_unstable();
                    ids.dedup();
                    // Every row of the block is in range, so its steps answer
                    // for them.
                    let whole = meta.start_timestamp_ns >= start_ns
                        && meta.end_timestamp_ns <= end_ns
                        && !ids.is_empty();
                    if let Some(grid) = on_steps.filter(|_| whole) {
                        match Self::read_steps(&meta, &opened, index, &ids) {
                            Ok(Some(entry)) => {
                                return from_steps(&entry, grid, volume, budget).map(Some)
                            }
                            Ok(None) => {}
                            Err(error) => {
                                check_cancelled()?;
                                tracing::warn!(path = ?meta.path, "reading a block's steps failed; reading its rows: {error}");
                            }
                        }
                    }
                    match Self::read_indexed(
                        &opened,
                        index,
                        &ids,
                        start_ns,
                        end_ns,
                        volume,
                        Some(budget),
                        grid,
                        None,
                    ) {
                        Ok(block) => return Ok(Some(block)),
                        Err(e @ Error::Validation(_)) => return Err(e),
                        Err(error) => {
                            // A cancelled query is not a bad series table.
                            check_cancelled()?;
                            tracing::warn!(path = ?meta.path, "indexed block read failed; reading the block without its series table: {error}");
                        }
                    }
                }
            }
            Err(error) => {
                tracing::warn!(path = ?meta.path, "opening a block failed; retrying: {error}");
            }
        }
        // A block without a usable series table: one selector that accepts what
        // any of them does, and every row.
        let selector = union_selector(selectors);
        let scan = Self::scan_block_budgeted(
            meta,
            metric_name,
            start_ns,
            end_ns,
            &selector,
            Some(budget),
        )?;
        let mut counts = [0; 60];
        for point in &scan.points {
            add_volume(&mut counts, point.timestamp_ns, volume.0, volume.1);
        }
        let mut set = SeriesSet::default();
        set.push_points(scan.points);
        let mut out = (Vec::new(), Vec::new());
        for series in set.series {
            out.0.push((series.labels, series.samples.len()));
            out.1.extend(series.samples);
        }
        Ok(Some(BlockSeries {
            runs: out.0,
            samples: out.1,
            rows_considered: scan.rows_considered,
            volume: counts,
        }))
    }

    /// A block's samples thinned to [`STEP_CACHE_NS`], cached. `None` when the
    /// block is not one to cache: it holds histograms or summaries, or its steps
    /// would not fit.
    fn read_steps(
        meta: &BlockMetadata,
        opened: &OpenedBlock,
        index: &SeriesIndex,
        ids: &[u32],
    ) -> Result<Option<Arc<step_cache::Entry>>> {
        let key = step_cache::Key::new(meta, ids);
        if let Some(cached) = step_cache::get(&key) {
            return Ok(cached);
        }
        // Starting a step early puts every sample in a whole step. A block at
        // the very start of the time range has no such step: read its rows.
        let Some(start_ns) =
            (meta.start_timestamp_ns.div_euclid(STEP_CACHE_NS) - 1).checked_mul(STEP_CACHE_NS)
        else {
            return Ok(None);
        };
        let steps = StepGrid {
            start_ns,
            step_ns: STEP_CACHE_NS,
        };
        let mut cells = HashMap::new();
        let limit = RowBudget::new(MAX_ENTRY_SAMPLES);
        let series = match Self::read_indexed(
            opened,
            index,
            ids,
            i64::MIN,
            i64::MAX,
            (0, 0),
            Some(&limit),
            Some(steps),
            Some(&mut cells),
        ) {
            Ok(series) => series,
            Err(Error::Validation(_)) => {
                // A query that ran out of memory budget says nothing about
                // whether the block can be cached; other queries share the entry.
                check_cancelled()?;
                step_cache::put(key, None);
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut series = series;
        // Held for a long time, and counted by length.
        series.samples.shrink_to_fit();
        let entry = Arc::new(step_cache::Entry {
            series,
            cells: cells.into_iter().collect(),
        });
        step_cache::put(key, Some(Arc::clone(&entry)));
        Ok(Some(entry))
    }

    /// Reads one block through its series table.
    ///
    /// The table names the series that qualify and the rows each occupies, so
    /// only those rows are requested from Parquet - and of those only the
    /// timestamp and value columns. Labels come from the table; the label, metric
    /// name and service columns are not read at all.
    #[allow(clippy::too_many_arguments)]
    fn read_indexed(
        opened: &OpenedBlock,
        index: &SeriesIndex,
        ids: &[u32],
        start_ns: i64,
        end_ns: i64,
        (volume_start_ns, volume_window_ns): (i64, i64),
        budget: Option<&RowBudget>,
        grid: Option<StepGrid>,
        mut cells: Option<&mut HashMap<i64, u32>>,
    ) -> Result<BlockSeries> {
        let mut out = BlockSeries {
            runs: Vec::with_capacity(ids.len()),
            samples: Vec::new(),
            rows_considered: 0,
            volume: [0; 60],
        };
        if ids.is_empty() {
            return Ok(out);
        }
        let file = opened.source.clone();
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, opened.meta.clone());
        let ranges = row_ranges(index, ids);
        let (groups, selection) = plan_row_selection(builder.metadata(), &ranges);
        // A value column that holds nothing but nulls in every row group read,
        // as `value_int` and `value_complex` do for float series, is not decoded.
        let columns = builder.parquet_schema().columns();
        let holds_values = |&leaf: &usize| {
            !matches!(columns[leaf].name(), "value_int" | "value_complex")
                || groups.iter().any(|&group| {
                    let group = builder.metadata().row_group(group);
                    group
                        .column(leaf)
                        .statistics()
                        .and_then(|s| s.null_count_opt())
                        != u64::try_from(group.num_rows()).ok()
                })
        };
        let mut leaves = project_present(builder.parquet_schema(), &INDEXED_SCAN_COLUMNS);
        leaves.retain(holds_values);
        prefetch_columns(
            &opened.source,
            opened.meta.metadata(),
            &ranges,
            Some(&leaves),
        )?;
        let mask = ProjectionMask::leaves(builder.parquet_schema(), leaves);
        let reader = builder
            .with_row_groups(groups)
            .with_row_selection(selection)
            .with_projection(mask)
            .with_batch_size(SCAN_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;

        // Rows arrive in series order, `rows` of them per selected series.
        let mut series = ids.iter().map(|id| -> Result<_> {
            let (_, rows, _, _) = index.bounds(*id).ok_or_else(|| {
                Error::Internal("selected series id is missing from its table".into())
            })?;
            Ok((rows as usize, index.labels(*id)?))
        });
        let mut current = series.next().transpose()?;
        let mut left = current.as_ref().map_or(0, |(rows, _)| *rows);
        // Where the current series' samples start, and where its last thinned
        // one sits.
        let mut start = 0;
        let mut kept = usize::MAX;
        for batch in reader {
            check_cancelled()?;
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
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
            // Absent when the block holds only nulls there; see the mask above.
            let vi_arr = match col("value_int") {
                Ok(at) => Some(
                    batch
                        .column(at)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .ok_or_else(|| Error::Arrow("Invalid value_int column".into()))?,
                ),
                Err(_) => None,
            };
            let vc_arr = match col("value_complex") {
                Ok(at) => Some(
                    batch
                        .column(at)
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .ok_or_else(|| Error::Arrow("Invalid value_complex column".into()))?,
                ),
                Err(_) => None,
            };
            // A cache fill takes numbers only. Stop before a histogram or
            // summary is decoded: the fill's budget does not count its contents.
            if cells.is_some() && vc_arr.is_some_and(|vc| vc.null_count() != vc.len()) {
                return Err(Error::Validation("block holds non-numeric values".into()));
            }
            let value = |row| decode_value(Some(vf_arr), vi_arr, vc_arr, row);

            crate::storage::scanner::count(
                crate::storage::scanner::Count::RowsDecoded,
                batch.num_rows() as u64,
            );
            crate::storage::scanner::charge(batch.num_rows() * std::mem::size_of::<DataPoint>());
            let mut row = 0;
            let filled = out.samples.len();
            while row < batch.num_rows() {
                let Some((_, labels)) = current.as_ref() else {
                    return Err(Error::Internal(
                        "block holds more selected rows than its series table lists".into(),
                    ));
                };
                let take = left.min(batch.num_rows() - row);
                let times = &ts_arr.values()[row..row + take];
                // The writer orders a series by time. Ordered rows are found by
                // searching; anything else is read row by row.
                // Skipping to the last row of a step needs every row to be a
                // plain number: histograms are a separate channel.
                let numbers_only =
                    grid.is_none() || vc_arr.is_none_or(|vc| vc.null_count() == vc.len());
                if numbers_only && times.windows(2).fold(true, |ok, w| ok & (w[0] <= w[1])) {
                    let low = times.partition_point(|&t| t < start_ns);
                    let high = low + times[low..].partition_point(|&t| t <= end_ns);
                    out.rows_considered += (high - low) as u64;
                    if let Some(cells) = cells.as_deref_mut() {
                        count_cells(cells, &times[low..high]);
                    }
                    add_run_volume(
                        &mut out.volume,
                        &times[low..high],
                        volume_start_ns,
                        volume_window_ns,
                    );
                    if let Some(grid) = grid {
                        let mut at = low;
                        // Rows in the last step: evenly spaced samples put as
                        // many in this one, which two comparisons confirm.
                        let mut run = 0;
                        while at < high {
                            let slot = grid.slot_of(times[at]);
                            let guess = at + run;
                            let next = if run > 0
                                && guess < high
                                && times[guess - 1] <= slot.1
                                && times[guess] > slot.1
                            {
                                guess
                            } else {
                                at + leading(&times[at..high], |t| t <= slot.1)
                            };
                            run = next - at;
                            let last = next - 1;
                            keep_newest_in_slot(
                                &mut out.samples,
                                &mut kept,
                                start,
                                slot,
                                times[last],
                                || value(row + last),
                            )?;
                            at = next;
                        }
                    } else {
                        out.samples.reserve(high - low);
                        for (at, &t) in times.iter().enumerate().take(high).skip(low) {
                            out.samples.push((t, value(row + at)?));
                        }
                    }
                } else {
                    for (at, &t) in times.iter().enumerate() {
                        if t < start_ns || t > end_ns {
                            continue;
                        }
                        out.rows_considered += 1;
                        if let Some(cells) = cells.as_deref_mut() {
                            count_cells(cells, &[t]);
                        }
                        add_volume(&mut out.volume, t, volume_start_ns, volume_window_ns);
                        let number = !vf_arr.is_null(row + at)
                            || vi_arr.is_some_and(|vi| !vi.is_null(row + at));
                        match grid.filter(|_| number) {
                            Some(grid) => keep_newest_in_slot(
                                &mut out.samples,
                                &mut kept,
                                start,
                                grid.slot_of(t),
                                t,
                                || value(row + at),
                            )?,
                            None => out.samples.push((t, value(row + at)?)),
                        }
                    }
                }
                row += take;
                left -= take;
                if left == 0 {
                    if out.samples.len() > start {
                        out.runs.push((labels.clone(), out.samples.len() - start));
                        start = out.samples.len();
                    }
                    current = series.next().transpose()?;
                    left = current.as_ref().map_or(0, |(rows, _)| *rows);
                }
            }
            if let Some(budget) = budget {
                budget.take(out.samples.len() - filled)?;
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

#[cfg(test)]
mod tests {
    use super::{add_run_volume, add_volume};

    #[test]
    fn run_volume_matches_counting_one_sample_at_a_time() {
        let even: Vec<i64> = (0..500).map(|i| i * 15).collect();
        let uneven: Vec<i64> = (0..500).map(|i| i * i / 7).collect();
        let repeated: Vec<i64> = (0..500).map(|i| i / 9 * 100).collect();
        for times in [&even[..], &uneven, &repeated, &even[..1], &[]] {
            for start in [-1000, 0, 1, 997, 40_000] {
                for window in [0, 1, 14, 15, 16, 100, 125, 100_000] {
                    let (mut fast, mut slow) = ([0; 60], [0; 60]);
                    add_run_volume(&mut fast, times, start, window);
                    times
                        .iter()
                        .filter(|&&t| t >= start)
                        .for_each(|&t| add_volume(&mut slow, t, start, window));
                    assert_eq!(fast, slow, "start {start} window {window}");
                }
            }
        }
    }
}
