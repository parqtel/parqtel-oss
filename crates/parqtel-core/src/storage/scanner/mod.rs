//! Block scanning: reads metric, log and trace blocks and applies the pushed-down
//! predicates of a query.
//!
//! - `block` opens a block and caches its footer and indexes.
//! - `pruning` decides which row groups and rows a scan has to read.
//! - `metrics`, `logs` and `traces` hold the scans themselves, as methods
//!   of [`Scanner`].

mod context;
pub(crate) use context::charge;
pub(crate) use context::reader_id;
pub use context::{
    as_bulk, cancel_on_drop, carry_cancel, check_cancelled, count, in_background_slot,
    incomplete_reasons, mark_incomplete, query_cost, with_query_memory, with_scan_share,
    with_step_cache, QueryCost, QueryMemory,
};
pub use context::{Count, Fallbacks};
mod block;
mod logs;
mod metrics;
mod step_cache;
pub use step_cache::STEP_CACHE_NS;
mod pruning;
mod traces;

use crate::error::{Error, Result};
use crate::models::storage::BlockMetadata;
pub use logs::{
    LogColumnPrefilter, LogParts, LogRowFilter, LogScan, LogScanCost, LogScanStats,
    LOG_LABEL_COLUMNS,
};
pub use metrics::{
    metric_scan_indices, BufferedSeries, MetricScan, RowBudget, ScannedSeries, SeriesFilter,
    SeriesScan, StepGrid, METRIC_SCAN_COLUMNS,
};
pub use pruning::{
    project_present, row_groups_in_range, row_groups_matching_metric, row_groups_matching_trace_id,
    row_groups_matching_trace_ids, row_groups_matching_value,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;
pub use traces::{SpanColumns, SpanParts, SpanScan, TraceSearch};

/// What every row scan names: the window, how many rows it returns, and the
/// signal's own conditions and columns.
pub struct ScanRequest<S> {
    pub start_ns: i64,
    pub end_ns: i64,
    /// Rows returned at most.
    pub limit: usize,
    pub signal: S,
}

pub const SCAN_BLOCK_LEVELS: [&str; 7] =
    ["l0", "l1", "l2", "normalized", "other", "logs", "traces"];

/// Level name of a block file, as used for scan metrics and compaction gauges.
pub fn block_level(path: &std::path::Path) -> &'static str {
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if path
        .components()
        .any(|component| component.as_os_str() == "logs")
        || filename.starts_with("logs_")
    {
        "logs"
    } else if path
        .components()
        .any(|component| component.as_os_str() == "traces")
        || filename.starts_with("traces_")
    {
        "traces"
    } else if filename.starts_with("m_l0_") {
        "l0"
    } else if filename.starts_with("m_l1_") {
        "l1"
    } else if filename.starts_with("m_l2_") {
        "l2"
    } else if filename.starts_with("m_n_") {
        "normalized"
    } else {
        "other"
    }
}

fn block_level_index(path: &std::path::Path) -> usize {
    SCAN_BLOCK_LEVELS
        .iter()
        .position(|level| *level == block_level(path))
        .unwrap_or(4)
}

/// Scan admission and truncation limits, installed once at startup by
/// [`Scanner::configure_limits`]. Until then the defaults from [`QueryConfig`]
/// apply, so tests and the query examples need no startup wiring.
#[derive(Debug, Clone, Copy)]
struct ScanLimits {
    max_scan_blocks: usize,
    max_concurrent_scans: usize,
    compaction_scan_slots: usize,
}

impl ScanLimits {
    fn defaults() -> Self {
        Self {
            max_scan_blocks: crate::config::QueryConfig::DEFAULT_MAX_SCAN_BLOCKS,
            max_concurrent_scans: crate::config::QueryConfig::default_max_concurrent_scans(),
            compaction_scan_slots: crate::config::QueryConfig::DEFAULT_COMPACTION_SCAN_SLOTS,
        }
    }
}

/// Process-wide scan runtime: the configured limits and the three admission
/// pools derived from them. One cell keeps the pools and the limits they were
/// sized from impossible to disagree.
struct ScanRuntime {
    limits: ScanLimits,
    query: Arc<tokio::sync::Semaphore>,
    /// What bulk exports may hold of `query` between them.
    bulk: Arc<tokio::sync::Semaphore>,
    compaction: Arc<tokio::sync::Semaphore>,
    background: Arc<tokio::sync::Semaphore>,
}

static SCAN_RUNTIME: OnceLock<ScanRuntime> = OnceLock::new();

fn build_runtime(limits: ScanLimits) -> ScanRuntime {
    ScanRuntime {
        limits,
        query: Arc::new(tokio::sync::Semaphore::new(limits.max_concurrent_scans)),
        bulk: Arc::new(tokio::sync::Semaphore::new(bulk_slots(
            limits.max_concurrent_scans,
        ))),
        compaction: Arc::new(tokio::sync::Semaphore::new(limits.compaction_scan_slots)),
        background: Arc::new(tokio::sync::Semaphore::new(background_slots(
            limits.max_concurrent_scans,
        ))),
    }
}

fn scan_runtime() -> &'static ScanRuntime {
    SCAN_RUNTIME.get_or_init(|| build_runtime(ScanLimits::defaults()))
}

fn scan_limits() -> ScanLimits {
    scan_runtime().limits
}

/// Blocks one query may scan before it is truncated.
pub(super) fn max_scan_blocks() -> usize {
    scan_limits().max_scan_blocks
}

/// Keeps the last `limit` of a time-ordered block list, so a truncated query
/// loses its oldest blocks rather than the newest data.
/// How many blocks' footers a query may probe, as a multiple of the block limit.
const PROBE_FACTOR: usize = 64;

/// Drops the blocks whose footer `rules_out`, so that only blocks which may
/// hold a match count against `limit`. Returns the survivors in their order
/// and how many were dropped. A block that cannot be opened is kept, and so
/// are the oldest blocks past [`PROBE_FACTOR`] times the limit.
async fn probe_blocks(
    blocks: Vec<BlockMetadata>,
    limit: usize,
    rules_out: impl Fn(&block::OpenedBlock) -> bool + Send + Sync + 'static,
) -> Result<(Vec<BlockMetadata>, usize)> {
    use futures::StreamExt;
    let total = blocks.len();
    let unprobed = total.saturating_sub(limit.saturating_mul(PROBE_FACTOR));
    let rules_out = Arc::new(rules_out);
    let mut blocks = blocks.into_iter();
    let mut kept: Vec<BlockMetadata> = blocks.by_ref().take(unprobed).collect();
    let probes = futures::stream::iter(blocks)
        .map(|block| {
            let rules_out = rules_out.clone();
            async move {
                let permit = acquire_scan_slot().await?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit.enter();
                    // Anything short of a clear "no" is left for the scan.
                    let ruled_out = matches!(
                        block::open_block(&block.path, block.size_bytes),
                        Ok(Some(opened)) if rules_out(&opened)
                    );
                    (!ruled_out).then_some(block)
                })
                .await
                .map_err(|e| Error::Internal(e.to_string()))
            }
        })
        .buffered(scan_slot_limit());
    futures::pin_mut!(probes);
    while let Some(block) = probes.next().await {
        kept.extend(block?);
    }
    let ruled_out = total - kept.len();
    Ok((kept, ruled_out))
}

/// The blocks `rules_out` does not reject, reading no further once the query is
/// dropped. For blocking threads that hold a scan slot.
fn retain_blocks<T>(mut blocks: Vec<T>, mut rules_out: impl FnMut(&T) -> bool) -> Result<Vec<T>> {
    blocks.retain(|block| check_cancelled().is_err() || !rules_out(block));
    check_cancelled()?;
    Ok(blocks)
}

pub(super) fn keep_newest_blocks<T>(mut blocks: Vec<T>, limit: usize) -> Vec<T> {
    blocks.drain(..blocks.len().saturating_sub(limit));
    blocks
}

/// Concurrent query scan slots; also the capacity hint for per-block task lists.
pub(super) fn scan_slot_limit() -> usize {
    scan_limits().max_concurrent_scans
}

fn install_runtime(
    cell: &'static OnceLock<ScanRuntime>,
    limits: ScanLimits,
) -> std::result::Result<(), &'static str> {
    cell.set(build_runtime(limits))
        .map_err(|_| "scan limits are already configured")
}

fn validate_limits(limits: ScanLimits) -> std::result::Result<(), &'static str> {
    if limits.max_scan_blocks == 0 {
        return Err("max_scan_blocks must be greater than 0");
    }
    if limits.max_concurrent_scans == 0 {
        return Err("max_concurrent_scans must be greater than 0");
    }
    if limits.compaction_scan_slots == 0 {
        return Err("compaction_scan_slots must be greater than 0");
    }
    Ok(())
}

/// Dedicated slots for alert evaluation, so a saturating query load cannot
/// starve the alert loop: half the query budget, at most four. They are above
/// that budget on purpose: carving them out of it reduces query throughput for
/// every deployment. One slot made a rule over a week of hourly blocks take
/// nearly twice as long (`tests/alert_cost.rs` in `parqtel-query`).
fn background_slots(query_slots: usize) -> usize {
    (query_slots / 2).clamp(1, 4)
}

/// Rows read per Arrow batch. The default (1024) makes per-batch setup - and,
/// for dictionary columns, per-batch resolution - a visible share of the work.
const SCAN_BATCH_ROWS: usize = 8192;

/// Half the query slots, and at least one.
fn bulk_slots(query_slots: usize) -> usize {
    (query_slots / 2).max(1)
}

fn scan_admission() -> Arc<tokio::sync::Semaphore> {
    Arc::clone(&scan_runtime().query)
}

fn background_admission() -> Arc<tokio::sync::Semaphore> {
    Arc::clone(&scan_runtime().background)
}

fn compaction_admission() -> Arc<tokio::sync::Semaphore> {
    Arc::clone(&scan_runtime().compaction)
}

/// Concurrent footer prefetches. Independent of the query and background pools:
/// a prefetch does only I/O and holds no scan slot, so it must neither wait for
/// one nor consume one.
const PREFETCH_BLOCK_SCANS: usize = 16;

fn prefetch_admission() -> Arc<tokio::sync::Semaphore> {
    static ADMISSION: LazyLock<Arc<tokio::sync::Semaphore>> =
        LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(PREFETCH_BLOCK_SCANS)));
    Arc::clone(&ADMISSION)
}

/// Whether a scan should prefetch these blocks' footers.
///
/// A warm cache needs no prefetch: the decode's own `open_block` is a cache
/// hit, so prefetching would only add opens. A single block gains nothing from
/// parallelism either, so it goes straight to the decode phase.
fn prefetch_needed(blocks: &[BlockMetadata]) -> bool {
    blocks.len() >= 2 && !blocks.iter().all(|block| block::footer_cached(&block.path))
}

/// Warms the footer cache for the blocks a scan is about to decode.
///
/// A cold `open_block` (file open, footer read, index parse) otherwise runs
/// inside the `spawn_blocking` task that holds a scan slot, occupying it for
/// I/O that decodes nothing. Here it runs before any slot is acquired, bounded
/// by [`PREFETCH_BLOCK_SCANS`], and the opened handle is dropped immediately.
///
/// Prefetch failures are ignored on purpose: the decode phase reopens each
/// block and reports the real error, so prefetching can never turn a readable
/// query into an error.
async fn prefetch_block_footers(blocks: &[BlockMetadata]) {
    if !prefetch_needed(blocks) {
        return;
    }
    let admission = prefetch_admission();
    let mut tasks = Vec::with_capacity(blocks.len().min(PREFETCH_BLOCK_SCANS));
    for block in blocks {
        let path = block.path.clone();
        let size_bytes = block.size_bytes;
        let permit = match admission.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => return,
        };
        tasks.push(tokio::task::spawn_blocking(carry_cancel(move || {
            let _permit = permit;
            if check_cancelled().is_ok() {
                let _ = block::open_block(&path, size_bytes);
            }
        })));
    }
    for task in tasks {
        let _ = task.await;
    }
}

#[derive(Default)]
struct ScanMetrics {
    active_slots: AtomicU64,
    background_active_slots: AtomicU64,
    compaction_active_slots: AtomicU64,
    compaction_skips: AtomicU64,
    low_priority_skips: AtomicU64,
    admission_wait_ns: AtomicU64,
    blocks: AtomicU64,
    footer_cache_hits: AtomicU64,
    footer_cache_misses: AtomicU64,
    footer_load_ns: AtomicU64,
    index_estimated_bytes: AtomicU64,
    blocks_by_level: [AtomicU64; SCAN_BLOCK_LEVELS.len()],
    footer_cache_hits_by_level: [AtomicU64; SCAN_BLOCK_LEVELS.len()],
    footer_cache_misses_by_level: [AtomicU64; SCAN_BLOCK_LEVELS.len()],
    footer_load_ns_by_level: [AtomicU64; SCAN_BLOCK_LEVELS.len()],
    index_estimated_bytes_by_level: [AtomicU64; SCAN_BLOCK_LEVELS.len()],
    rows_considered: AtomicU64,
    rows_returned: AtomicU64,
}

fn scan_metrics() -> &'static ScanMetrics {
    static METRICS: LazyLock<ScanMetrics> = LazyLock::new(ScanMetrics::default);
    &METRICS
}

/// Cumulative scanner counters exposed by `/metrics`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ScanMetricsSnapshot {
    pub active_slots: u64,
    pub slot_limit: u64,
    pub background_active_slots: u64,
    pub background_slot_limit: u64,
    pub compaction_active_slots: u64,
    pub compaction_slot_limit: u64,
    pub compaction_skips: u64,
    pub low_priority_skips: u64,
    pub admission_wait_ns: u64,
    pub blocks: u64,
    pub footer_cache_hits: u64,
    pub footer_cache_misses: u64,
    pub footer_cache_bytes: u64,
    pub footer_cache_budget_bytes: u64,
    pub index_cache_bytes: u64,
    pub index_cache_budget_bytes: u64,
    pub footer_load_ns: u64,
    pub index_estimated_bytes: u64,
    pub blocks_by_level: [u64; SCAN_BLOCK_LEVELS.len()],
    pub footer_cache_hits_by_level: [u64; SCAN_BLOCK_LEVELS.len()],
    pub footer_cache_misses_by_level: [u64; SCAN_BLOCK_LEVELS.len()],
    pub footer_load_ns_by_level: [u64; SCAN_BLOCK_LEVELS.len()],
    pub index_estimated_bytes_by_level: [u64; SCAN_BLOCK_LEVELS.len()],
    pub rows_considered: u64,
    pub rows_returned: u64,
}

impl ScanMetricsSnapshot {
    pub const BLOCK_LEVELS: [&'static str; SCAN_BLOCK_LEVELS.len()] = SCAN_BLOCK_LEVELS;
}

/// A query's scan slot. It carries the query's cancel flag to the blocking
/// thread that does the work.
pub struct ScanPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    _share: Option<tokio::sync::OwnedSemaphorePermit>,
    _bulk: Option<tokio::sync::OwnedSemaphorePermit>,
    slots: u64,
    /// Taken from the background pool.
    background: bool,
    context: Option<Arc<context::QueryContext>>,
}

impl ScanPermit {
    /// Takes the slot onto the blocking thread that will do the reading.
    pub fn enter(mut self) -> EnteredScan {
        context::enter(self.context.take());
        context::reading(true);
        EnteredScan {
            _permit: self,
            entered: std::time::Instant::now(),
        }
    }
}

/// A [`ScanPermit`] on its blocking thread; dropping it frees the slot.
pub struct EnteredScan {
    _permit: ScanPermit,
    entered: std::time::Instant,
}

impl Drop for EnteredScan {
    fn drop(&mut self) {
        context::count(context::Count::ScanUs, micros(self.entered.elapsed()));
        context::reading(false);
        context::leave();
    }
}

impl Drop for ScanPermit {
    fn drop(&mut self) {
        if self.background {
            scan_metrics()
                .background_active_slots
                .fetch_sub(1, Ordering::Relaxed);
        }
        scan_metrics()
            .active_slots
            .fetch_sub(self.slots, Ordering::Relaxed);
    }
}

/// Reserved slot from compaction's own pool. Background compaction acquires
/// these instead of query slots, so a busy dashboard cannot defer compaction
/// and a long merge cannot starve queries.
pub(crate) struct CompactionScanPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    slots: u64,
}

impl Drop for CompactionScanPermit {
    fn drop(&mut self) {
        scan_metrics()
            .compaction_active_slots
            .fetch_sub(self.slots, Ordering::Relaxed);
    }
}

async fn acquire_scan_slot() -> Result<ScanPermit> {
    let started = std::time::Instant::now();
    let share = context::share_permit().await?;
    let background = context::in_background();
    // Before the query pool, so waiting exports do not queue in front of it.
    let bulk = if !background && context::is_bulk() {
        let admitted = Arc::clone(&scan_runtime().bulk).acquire_owned().await;
        Some(admitted.map_err(|e| Error::Internal(e.to_string()))?)
    } else {
        None
    };
    let admission = if background {
        background_admission()
    } else {
        scan_admission()
    };
    let permit = admission
        .acquire_owned()
        .await
        .map_err(|e| Error::Internal(e.to_string()))?;
    let metrics = scan_metrics();
    let waited = started.elapsed();
    // Alert reads queue behind each other, not behind queries; their wait is
    // not what the admission metrics report as queued queries.
    if !background {
        context::count(context::Count::SlotWaitUs, micros(waited));
        metrics
            .admission_wait_ns
            .fetch_add(duration_ns(waited), Ordering::Relaxed);
    }
    let slots = if background {
        metrics
            .background_active_slots
            .fetch_add(1, Ordering::Relaxed);
        0
    } else {
        metrics.active_slots.fetch_add(1, Ordering::Relaxed);
        1
    };
    Ok(ScanPermit {
        _permit: permit,
        _share: share,
        _bulk: bulk,
        background,
        slots,
        context: context::current(),
    })
}

fn reserve_scan_slots(count: usize) -> Option<ScanPermit> {
    let permits = u32::try_from(count).ok()?;
    if permits == 0 {
        return None;
    }
    let permit = match scan_admission().try_acquire_many_owned(permits) {
        Ok(permit) => permit,
        Err(_) => {
            scan_metrics()
                .low_priority_skips
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
    };
    scan_metrics()
        .active_slots
        .fetch_add(u64::from(permits), Ordering::Relaxed);
    Some(ScanPermit {
        _permit: permit,
        _share: None,
        _bulk: None,
        background: false,
        slots: u64::from(permits),
        context: None,
    })
}

fn reserve_compaction_slots(count: usize) -> Option<CompactionScanPermit> {
    let permits = u32::try_from(count).ok()?;
    if permits == 0 {
        return None;
    }
    let permit = match compaction_admission().try_acquire_many_owned(permits) {
        Ok(permit) => permit,
        Err(_) => {
            scan_metrics()
                .compaction_skips
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
    };
    scan_metrics()
        .compaction_active_slots
        .fetch_add(u64::from(permits), Ordering::Relaxed);
    Some(CompactionScanPermit {
        _permit: permit,
        slots: u64::from(permits),
    })
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

static MISSING_BLOCK_READS: AtomicU64 = AtomicU64::new(0);

/// Reads of an indexed block whose file or object was not there. A scan skips
/// such a block, so a result produced while this rose may be incomplete.
pub fn missing_block_reads() -> u64 {
    MISSING_BLOCK_READS.load(Ordering::Relaxed)
}

fn record_missing_block(path: &std::path::Path) {
    MISSING_BLOCK_READS.fetch_add(1, Ordering::Relaxed);
    tracing::warn!("Block file not found, skipping: {:?}", path);
}

fn record_scan_block(path: &std::path::Path, rows: usize) {
    context::count(context::Count::BlocksScanned, 1);
    context::count(context::Count::BlockRows, rows as u64);
    let metrics = scan_metrics();
    metrics.blocks.fetch_add(1, Ordering::Relaxed);
    metrics.blocks_by_level[block_level_index(path)].fetch_add(1, Ordering::Relaxed);
}

fn record_footer_cache_hit(path: &std::path::Path) {
    let metrics = scan_metrics();
    let level = block_level_index(path);
    metrics.footer_cache_hits.fetch_add(1, Ordering::Relaxed);
    metrics.footer_cache_hits_by_level[level].fetch_add(1, Ordering::Relaxed);
}

fn record_footer_cache_miss(path: &std::path::Path) {
    let metrics = scan_metrics();
    let level = block_level_index(path);
    metrics.footer_cache_misses.fetch_add(1, Ordering::Relaxed);
    metrics.footer_cache_misses_by_level[level].fetch_add(1, Ordering::Relaxed);
}

fn record_footer_load(path: &std::path::Path, elapsed: Duration, estimated_bytes: usize) {
    let metrics = scan_metrics();
    let level = block_level_index(path);
    let elapsed_ns = duration_ns(elapsed);
    metrics
        .footer_load_ns
        .fetch_add(elapsed_ns, Ordering::Relaxed);
    metrics
        .index_estimated_bytes
        .fetch_add(estimated_bytes as u64, Ordering::Relaxed);
    metrics.footer_load_ns_by_level[level].fetch_add(elapsed_ns, Ordering::Relaxed);
    metrics.index_estimated_bytes_by_level[level]
        .fetch_add(estimated_bytes as u64, Ordering::Relaxed);
}

fn micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

fn record_scan_output(rows_considered: u64, rows_returned: usize) {
    context::count(context::Count::RowsReturned, rows_returned as u64);
    let metrics = scan_metrics();
    metrics
        .rows_considered
        .fetch_add(rows_considered, Ordering::Relaxed);
    metrics
        .rows_returned
        .fetch_add(rows_returned as u64, Ordering::Relaxed);
}

/// Buckets of a query's volume summary.
pub const VOLUME_BUCKETS: usize = 60;

/// Width of one volume bucket over `[start_ns, end_ns]`.
pub fn volume_width(start_ns: i64, end_ns: i64) -> i64 {
    (end_ns - start_ns) / VOLUME_BUCKETS as i64
}

/// The volume bucket a sample counts into: none before the window, or when the
/// window is narrower than the bucket count. The window's end lands in the last.
pub fn volume_bucket(timestamp_ns: i64, start_ns: i64, width_ns: i64) -> Option<usize> {
    (width_ns > 0 && timestamp_ns >= start_ns)
        .then(|| ((timestamp_ns - start_ns) / width_ns).min(VOLUME_BUCKETS as i64 - 1) as usize)
}

/// Reads and filters data points from Parquet files.
pub struct Scanner;

impl Scanner {
    /// Writes the index files of a log or metric block that are missing or do
    /// not read back, from what the block holds. Returns whether it wrote one. Blocking.
    pub fn backfill_filter(meta: &BlockMetadata) -> Result<bool> {
        use crate::models::storage::{SignalType, StorageModel};
        let terms_missing = meta.signal_type == SignalType::Logs
            && crate::storage::term_index::enabled()
            && !crate::storage::term_index::TermIndex::is_settled(&meta.path, meta.source());
        let attrs_missing = meta.signal_type == SignalType::Logs
            && !crate::storage::attr_index::is_intact(&meta.path, meta.source());
        if meta.signal_type == SignalType::Traces
            || (crate::storage::block_filter::is_intact(&meta.path, meta.source())
                && !terms_missing
                && !attrs_missing)
        {
            return Ok(false);
        }
        let Some(opened) = block::open_block(&meta.path, meta.size_bytes)? else {
            return Ok(false);
        };
        if meta.signal_type == SignalType::Metrics {
            let Some(index) = &opened.series else {
                return Ok(false);
            };
            let contents = crate::storage::block_filter::of_series(index.table());
            crate::storage::block_filter::write(&meta.path, meta.source(), &contents);
            Ok(!contents.is_empty())
        } else {
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::new_with_metadata(
                    opened.source,
                    opened.meta,
                )
                .build()
                .map_err(|e| Error::Parquet(e.to_string()))?;
            let mut builder = crate::storage::LogIndexBuilder::new();
            for batch in reader {
                let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
                let (mut attributes, mut resources) = Default::default();
                for row in 0..batch.num_rows() {
                    builder.push_record(&StorageModel::row_to_log(
                        &batch,
                        row,
                        &mut attributes,
                        &mut resources,
                    )?);
                }
            }
            crate::storage::block_filter::write_log(&meta.path, meta.source(), &builder.finish());
            Ok(true)
        }
    }
}

impl Scanner {
    /// Blocks one query may scan (`query.max_scan_blocks`).
    pub fn scan_block_limit() -> usize {
        max_scan_blocks()
    }

    /// Installs the process-wide footer cache budget before the first scan.
    pub fn configure_footer_cache_budget(bytes: usize) -> std::result::Result<(), &'static str> {
        block::configure_footer_cache_budget(bytes)
    }

    /// Installs the process-wide budget of the parsed block index cache before
    /// the first scan.
    pub fn configure_index_cache_budget(bytes: usize) -> std::result::Result<(), &'static str> {
        block::configure_index_cache_budget(bytes)
    }

    /// Installs the process-wide scan limits. Call once at startup, before any
    /// scan: the admission pools are sized here, so a later call fails rather
    /// than leaving the pools and limits disagreeing.
    pub fn configure_limits(
        max_scan_blocks: usize,
        max_concurrent_scans: usize,
        compaction_scan_slots: usize,
    ) -> std::result::Result<(), &'static str> {
        let limits = ScanLimits {
            max_scan_blocks,
            max_concurrent_scans,
            compaction_scan_slots,
        };
        validate_limits(limits)?;
        install_runtime(&SCAN_RUNTIME, limits)
    }

    /// Reserves `count` slots from compaction's own scan budget without waiting.
    /// Background compaction must use these instead of query slots so neither
    /// workload starves the other.
    pub fn try_reserve_compaction_slots(count: usize) -> Option<impl Send> {
        reserve_compaction_slots(count)
    }

    /// Reserves one query scan slot without waiting, for best-effort background
    /// work that may compete with queries.
    pub fn try_reserve_scan_slot() -> Option<impl Send> {
        reserve_scan_slots(1)
    }

    /// Blocks one query may scan before it is truncated; the newest are kept.
    pub fn max_scan_blocks() -> usize {
        max_scan_blocks()
    }

    /// Cumulative process-wide scanner counters.
    pub fn scan_metrics_snapshot() -> ScanMetricsSnapshot {
        let metrics = scan_metrics();
        let limits = scan_limits();
        ScanMetricsSnapshot {
            active_slots: metrics.active_slots.load(Ordering::Relaxed),
            slot_limit: limits.max_concurrent_scans as u64,
            background_active_slots: metrics.background_active_slots.load(Ordering::Relaxed),
            background_slot_limit: background_slots(limits.max_concurrent_scans) as u64,
            compaction_active_slots: metrics.compaction_active_slots.load(Ordering::Relaxed),
            compaction_slot_limit: limits.compaction_scan_slots as u64,
            compaction_skips: metrics.compaction_skips.load(Ordering::Relaxed),
            low_priority_skips: metrics.low_priority_skips.load(Ordering::Relaxed),
            admission_wait_ns: metrics.admission_wait_ns.load(Ordering::Relaxed),
            blocks: metrics.blocks.load(Ordering::Relaxed),
            footer_cache_hits: metrics.footer_cache_hits.load(Ordering::Relaxed),
            footer_cache_misses: metrics.footer_cache_misses.load(Ordering::Relaxed),
            footer_cache_bytes: block::cached_bytes() as u64,
            footer_cache_budget_bytes: block::cache_budget_bytes() as u64,
            index_cache_bytes: block::index_cached_bytes() as u64,
            index_cache_budget_bytes: block::index_cache_budget_bytes() as u64,
            footer_load_ns: metrics.footer_load_ns.load(Ordering::Relaxed),
            index_estimated_bytes: metrics.index_estimated_bytes.load(Ordering::Relaxed),
            blocks_by_level: std::array::from_fn(|i| {
                metrics.blocks_by_level[i].load(Ordering::Relaxed)
            }),
            footer_cache_hits_by_level: std::array::from_fn(|i| {
                metrics.footer_cache_hits_by_level[i].load(Ordering::Relaxed)
            }),
            footer_cache_misses_by_level: std::array::from_fn(|i| {
                metrics.footer_cache_misses_by_level[i].load(Ordering::Relaxed)
            }),
            footer_load_ns_by_level: std::array::from_fn(|i| {
                metrics.footer_load_ns_by_level[i].load(Ordering::Relaxed)
            }),
            index_estimated_bytes_by_level: std::array::from_fn(|i| {
                metrics.index_estimated_bytes_by_level[i].load(Ordering::Relaxed)
            }),
            rows_considered: metrics.rows_considered.load(Ordering::Relaxed),
            rows_returned: metrics.rows_returned.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests;

/// Test seam: runs before a series scan reads its blocks, with their paths.
///
/// The hook is process-global and every scan reaches it, so a hook must act only
/// when the paths are its own and leave every other scan alone.
#[cfg(any(test, feature = "test-hooks"))]
pub type BeforeRead = Box<dyn FnMut(&[std::path::PathBuf]) + Send>;

#[cfg(any(test, feature = "test-hooks"))]
static BEFORE_READ: std::sync::Mutex<Option<BeforeRead>> = std::sync::Mutex::new(None);

/// Installs (or clears) the hook. Process-global: callers serialise themselves.
#[cfg(any(test, feature = "test-hooks"))]
pub fn set_before_read(hook: Option<BeforeRead>) {
    *BEFORE_READ.lock().unwrap_or_else(|e| e.into_inner()) = hook;
}

#[cfg(any(test, feature = "test-hooks"))]
fn before_read(planned: &[std::path::PathBuf]) {
    if let Some(hook) = BEFORE_READ
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_mut()
    {
        hook(planned);
    }
}
