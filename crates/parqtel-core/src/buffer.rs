//! In-memory queryable buffer for stream-queryable data before Parquet flush.
//!
//! Uses a HashMap indexed by metric name for O(1) lookup instead of O(n) scan.

use crate::config::BufferOverflowPolicy;
use crate::models::labels::LabelSet;
use crate::models::logs::LogRecord;
use crate::models::metrics::DataPoint;
use crate::models::storage::SignalType;
use crate::models::traces::Span;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// Number of independent maps the metric buffer is split into.
///
/// Pushes arrive from every ingest shard at once, and queries read concurrently;
/// one lock over one map made all of them queue behind each other.
const METRIC_MAP_SHARDS: usize = 16;

/// `(trace id, span id)` pairs already counted by a span search.
pub type SeenSpans = HashSet<([u8; 16], [u8; 8]), ahash::RandomState>;

/// Keeps the first `n` of `items` in `cmp` order, sorted. `cmp` must be total.
fn first_n<T>(items: &mut Vec<T>, n: usize, cmp: impl Fn(&T, &T) -> std::cmp::Ordering) {
    if items.len() > n {
        if n > 0 {
            items.select_nth_unstable_by(n - 1, &cmp);
        }
        items.truncate(n);
    }
    items.sort_unstable_by(cmp);
}

/// Marks the writer shard of points that were buffered without epoch tracking.
const UNTRACKED: u16 = u16::MAX;

/// Bounds for the in-memory query buffer. A zero bound disables that
/// dimension. The byte figure is an estimate, not an allocator measurement.
#[derive(Debug, Clone, Copy)]
pub struct BufferLimits {
    pub max_points: usize,
    pub max_bytes: usize,
    pub policy: BufferOverflowPolicy,
}

impl BufferLimits {
    /// No limits. Used by tests and embedders that manage memory themselves.
    pub const fn unbounded() -> Self {
        Self {
            max_points: 0,
            max_bytes: 0,
            policy: BufferOverflowPolicy::DropOldest,
        }
    }

    fn would_exceed(
        &self,
        points: usize,
        bytes: usize,
        added_points: usize,
        added_bytes: usize,
    ) -> bool {
        (self.max_points > 0 && points.saturating_add(added_points) > self.max_points)
            || (self.max_bytes > 0 && bytes.saturating_add(added_bytes) > self.max_bytes)
    }
}

#[derive(Default)]
struct BufferUsage {
    points: AtomicUsize,
    bytes: AtomicUsize,
    metric_points: AtomicUsize,
    log_rows: AtomicUsize,
    span_rows: AtomicUsize,
    /// Index: 0 metrics, 1 logs, 2 traces.
    dropped_oldest: [AtomicU64; 3],
    rejected_new: [AtomicU64; 3],
}

impl BufferUsage {
    fn add(&self, signal: usize, rows: usize, bytes: usize) {
        self.points.fetch_add(rows, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        match signal {
            0 => self.metric_points.fetch_add(rows, Ordering::Relaxed),
            1 => self.log_rows.fetch_add(rows, Ordering::Relaxed),
            _ => self.span_rows.fetch_add(rows, Ordering::Relaxed),
        };
    }

    fn remove(&self, signal: usize, rows: usize, bytes: usize) {
        self.points.fetch_sub(rows, Ordering::Relaxed);
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        match signal {
            0 => self.metric_points.fetch_sub(rows, Ordering::Relaxed),
            1 => self.log_rows.fetch_sub(rows, Ordering::Relaxed),
            _ => self.span_rows.fetch_sub(rows, Ordering::Relaxed),
        };
    }

    fn drop_oldest(&self, signal: usize, rows: usize) {
        self.dropped_oldest[signal].fetch_add(rows as u64, Ordering::Relaxed);
    }

    fn reject_new(&self, signal: usize, rows: usize) {
        self.rejected_new[signal].fetch_add(rows as u64, Ordering::Relaxed);
    }
}

const METRIC_POINT_ESTIMATE: usize = std::mem::size_of::<DataPoint>() + 64;

fn metric_point_bytes(_point: &DataPoint) -> usize {
    METRIC_POINT_ESTIMATE
}

fn log_row_bytes(row: &LogRecord) -> usize {
    std::mem::size_of::<LogRecord>()
        + row.body.len()
        + row.severity_text.len()
        + row.scope_name.len()
        + row.scope_version.len()
        + 64
}

fn span_row_bytes(span: &Span) -> usize {
    std::mem::size_of::<Span>()
        + span.name.len()
        + span.trace_state.len()
        + span
            .events
            .iter()
            .map(|e| std::mem::size_of_val(e) + e.name.len())
            .sum::<usize>()
        + 64
}

/// A run of points that entered the buffer in the same writer epoch.
#[derive(Debug, Clone, Copy)]
struct EpochMark {
    /// Index in the slot's points of the run's first point.
    start: usize,
    shard: u16,
    epoch: u64,
}

/// One metric's buffered points, oldest first, with the epoch runs they form.
#[derive(Debug, Default)]
struct Slot {
    points: Vec<DataPoint>,
    marks: Vec<EpochMark>,
    /// The distinct label-set handles among `points`, found as they were pushed.
    ///
    /// Enumerating label names or values then costs one visit per series rather
    /// than one per point. Handles that are equal but not shared (a source that
    /// does not intern) simply appear more than once, which only repeats work.
    /// It can also name a series whose buffered points have since been dropped;
    /// the metric's flushed blocks index the same names and values.
    series: Vec<LabelSet>,
    series_seen: std::collections::HashSet<usize, ahash::RandomState>,
}

type MetricMaps = Vec<RwLock<HashMap<String, Slot>>>;

/// Rows of one signal in arrival order, each with a sequence number that never
/// repeats.
///
/// A block retires the rows it was written from by sequence, not by "the
/// oldest `n`": eviction may already have removed part of the block's rows, and
/// counting from the head would then take the next block's rows instead.
///
/// Both columns are deques: eviction takes rows from the head, and a `Vec`
/// would move every retained row down to fill the gap, a copy proportional to
/// the buffer (about 16 MB for 100,000 log rows) under the write lock on every
/// full-buffer push. A deque moves nothing.
struct Ordered<T> {
    rows: VecDeque<T>,
    /// Sequence number of each row; strictly increasing.
    seqs: VecDeque<u64>,
    next: u64,
    /// Sequence ranges `[from, to)` that a listed block already holds.
    hidden: Vec<(u64, u64, Arc<str>)>,
}

impl<T: Clone> Ordered<T> {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            rows: VecDeque::with_capacity(capacity),
            seqs: VecDeque::with_capacity(capacity),
            next: 0,
            hidden: Vec::new(),
        }
    }

    /// Appends `rows` and returns the sequence range `[from, to)` they got.
    fn extend(&mut self, rows: &[T]) -> (u64, u64) {
        let from = self.next;
        self.next += rows.len() as u64;
        self.rows.extend(rows.iter().cloned());
        self.seqs.extend(from..self.next);
        (from, self.next)
    }

    /// Removes the `n` oldest rows (eviction).
    fn drain_front(&mut self, n: usize) -> Vec<T> {
        self.seqs.drain(..n);
        self.rows.drain(..n).collect()
    }

    /// Removes the rows whose sequence lies in `[from, to)` and are still here.
    fn drain_seqs(&mut self, from: u64, to: u64) -> Vec<T> {
        let start = self.seqs.partition_point(|&s| s < from);
        let end = self.seqs.partition_point(|&s| s < to);
        self.hidden.retain(|(f, t, _)| *f < from || *t > to);
        self.seqs.drain(start..end);
        self.rows.drain(start..end).collect()
    }

    /// The rows no listed block holds.
    fn unflushed(&self) -> impl Iterator<Item = &T> {
        self.outside(|_| true)
    }

    /// The rows not held by a block `has` accepts.
    fn outside<'a>(&'a self, has: impl Fn(&str) -> bool + 'a) -> impl Iterator<Item = &'a T> {
        self.rows
            .iter()
            .zip(&self.seqs)
            .filter(move |(_, seq)| {
                !self
                    .hidden
                    .iter()
                    .any(|(from, to, block)| (from..to).contains(seq) && has(block))
            })
            .map(|(row, _)| row)
    }

    /// Marks the rows of each range, if still here, as held by `block`.
    fn hide(&mut self, ranges: &[(u64, u64)], block: Arc<str>) {
        for &(from, to) in ranges {
            // A range already dropped would never be cleared again.
            if self.seqs.partition_point(|&s| s < from) < self.seqs.partition_point(|&s| s < to) {
                self.hidden.push((from, to, block.clone()));
            }
        }
    }

    fn take(&mut self) -> Vec<T> {
        self.hidden.clear();
        self.seqs.clear();
        Vec::from(std::mem::take(&mut self.rows))
    }
}

/// Thread-safe in-memory buffer indexed by metric name for fast lookups.
///
/// # Epochs
///
/// A block flush takes the points of every writer shard and, some time later,
/// the block becomes durable. In between, new points keep arriving, and they
/// belong to the *next* block. To remove exactly the points a block holds, each
/// writer shard counts epochs: a flush seals the shard's current epoch when it
/// swaps the writer out. Points are buffered together with the epoch of the
/// writer they went into, so [`Self::drop_epoch_metrics`] can remove the
/// sealed epochs and leave the others queryable.
#[derive(Clone)]
pub struct MemoryBuffer {
    metrics: Arc<MetricMaps>,
    logs: Arc<RwLock<Ordered<LogRecord>>>,
    spans: Arc<RwLock<Ordered<Span>>>,
    limits: Arc<BufferLimits>,
    usage: Arc<BufferUsage>,
    /// Metric `(shard, epoch)` runs that a listed block already holds.
    hidden: Arc<std::sync::RwLock<HiddenRuns>>,
    /// How long flushed rows stay before they are dropped.
    linger: Duration,
    /// The rows the bounds last kept out of the buffer, by signal and, for
    /// metrics, by name: losing one metric says nothing about another.
    lost: Arc<std::sync::Mutex<[LostRows; 3]>>,
    /// Per signal, how long a block takes to publish: until then a lost row is
    /// readable nowhere. Zero never reports a loss to queries.
    flush: [Duration; 3],
}

/// When rows were last evicted or refused, and the time range they covered.
#[derive(Clone, Copy)]
struct Lost {
    at: std::time::Instant,
    from_ns: i64,
    to_ns: i64,
}

struct LostReport<'a> {
    buffer: &'a MemoryBuffer,
    signal: SignalType,
    metric: Option<&'a str>,
    start_ns: i64,
    end_ns: i64,
}

impl Drop for LostReport<'_> {
    fn drop(&mut self) {
        if self
            .buffer
            .lost_rows(self.signal, self.metric, self.start_ns, self.end_ns)
        {
            crate::storage::scanner::mark_incomplete(
                "the query buffer overflowed: recently received rows are missing until their \
                 block is published",
            );
        }
    }
}

fn signal_slot(signal: SignalType) -> usize {
    match signal {
        SignalType::Metrics => 0,
        SignalType::Logs => 1,
        SignalType::Traces => 2,
    }
}

/// The losses of one signal.
#[derive(Default)]
struct LostRows {
    /// By metric name, at most [`MAX_LOST_NAMES`].
    named: HashMap<String, Lost>,
    /// Logs, spans, and metrics past the cap: it counts against every read.
    rest: Option<Lost>,
    pruned: Option<std::time::Instant>,
}

/// How many metrics' losses are told apart, so that a churn of refused names
/// cannot grow memory or slow queries without bound.
const MAX_LOST_NAMES: usize = 1024;

impl Lost {
    fn widen(&mut self, other: Lost) {
        self.at = other.at;
        self.from_ns = self.from_ns.min(other.from_ns);
        self.to_ns = self.to_ns.max(other.to_ns);
    }
}

/// Per hidden `(shard, epoch)` run, the name of the block that holds it.
type HiddenRuns = HashMap<(u16, u64), Arc<str>>;

fn map_shard(name: &str) -> usize {
    static STATE: std::sync::OnceLock<ahash::RandomState> = std::sync::OnceLock::new();
    let state = STATE.get_or_init(|| ahash::RandomState::with_seeds(1, 2, 3, 4));
    (state.hash_one(name) as usize) % METRIC_MAP_SHARDS
}

/// Drop the oldest `cut` points of one slot, keeping epoch marks consistent.
fn drop_front_slot(slot: &mut Slot, cut: usize) -> (usize, usize) {
    let cut = cut.min(slot.points.len());
    if cut == 0 {
        return (0, 0);
    }
    let bytes: usize = slot.points[..cut].iter().map(metric_point_bytes).sum();
    slot.points.drain(..cut);

    // The last mark at or before the cut covers the first point kept, unless
    // nothing is kept.
    let removed_marks = match slot.points.is_empty() {
        true => slot.marks.len(),
        false => slot.marks.iter().rposition(|m| m.start <= cut).unwrap_or(0),
    };
    slot.marks.drain(..removed_marks);
    for mark in &mut slot.marks {
        mark.start = mark.start.saturating_sub(cut);
    }

    if slot.series.len() > slot.points.len().max(16) {
        slot.series.clear();
        slot.series_seen.clear();
        for dp in &slot.points {
            if slot.series_seen.insert(dp.labels.addr()) {
                slot.series.push(dp.labels.clone());
            }
        }
    }
    (cut, bytes)
}

impl MemoryBuffer {
    pub fn new() -> Self {
        let limits = BufferLimits::unbounded();
        Self::with_limits(limits.max_points, limits.max_bytes, limits.policy)
    }

    /// Buffer bounded by `max_points` / `max_bytes` (0 disables a bound).
    pub fn with_limits(max_points: usize, max_bytes: usize, policy: BufferOverflowPolicy) -> Self {
        Self {
            metrics: Arc::new(
                (0..METRIC_MAP_SHARDS)
                    .map(|_| RwLock::new(HashMap::with_capacity(16)))
                    .collect(),
            ),
            logs: Arc::new(RwLock::new(Ordered::with_capacity(5_000))),
            spans: Arc::new(RwLock::new(Ordered::with_capacity(5_000))),
            limits: Arc::new(BufferLimits {
                max_points,
                max_bytes,
                policy,
            }),
            usage: Arc::new(BufferUsage::default()),
            hidden: Default::default(),
            linger: Duration::ZERO,
            lost: Default::default(),
            flush: [Duration::ZERO; 3],
        }
    }

    /// Makes reads say when rows the bounds kept out are in no published block
    /// yet, given how long metric, log and trace blocks take to publish.
    #[must_use]
    pub fn with_flush_periods(mut self, flush: [Duration; 3]) -> Self {
        self.flush = flush;
        self
    }

    /// How long flushed rows stay.
    #[must_use]
    pub fn linger(&self) -> Duration {
        self.linger
    }

    /// Whether rows overlapping `[start_ns, end_ns]` were kept out of the buffer
    /// so recently that they may be in no published block yet. `metric` narrows
    /// metric losses to one name; `None` means any.
    #[must_use]
    pub fn lost_rows(
        &self,
        signal: SignalType,
        metric: Option<&str>,
        start_ns: i64,
        end_ns: i64,
    ) -> bool {
        let slot = signal_slot(signal);
        // A dropped row shows again once its block is flushed and readers have it.
        let within = self.flush[slot] + self.linger;
        let lost = self.lost.lock().unwrap_or_else(|e| e.into_inner());
        let hit = |l: &Lost| l.at.elapsed() < within && l.from_ns <= end_ns && l.to_ns >= start_ns;
        let rows = &lost[slot];
        rows.rest.as_ref().is_some_and(hit)
            || match metric {
                Some(name) => rows.named.get(name).is_some_and(hit),
                None => rows.named.values().any(hit),
            }
    }

    /// Marks the running query incomplete, when the returned guard drops, if
    /// [`Self::lost_rows`] holds then. Taken before a read and dropped after it,
    /// it also sees rows evicted while the read waited for its lock.
    fn report_lost<'a>(
        &'a self,
        signal: SignalType,
        metric: Option<&'a str>,
        start_ns: i64,
        end_ns: i64,
    ) -> LostReport<'a> {
        LostReport {
            buffer: self,
            signal,
            metric,
            start_ns,
            end_ns,
        }
    }

    /// Records dropped rows. Call before releasing the lock they were taken from.
    fn note_lost(&self, signal: SignalType, metric: &str, times_ns: impl Iterator<Item = i64>) {
        let (from_ns, to_ns) =
            times_ns.fold((i64::MAX, i64::MIN), |(a, b), t| (a.min(t), b.max(t)));
        if from_ns > to_ns {
            return;
        }
        let slot = signal_slot(signal);
        let new = Lost {
            at: std::time::Instant::now(),
            from_ns,
            to_ns,
        };
        let mut lost = self.lost.lock().unwrap_or_else(|e| e.into_inner());
        let rows = &mut lost[slot];
        // shortcut: a range only widens while its entry lives.
        if let Some(entry) = rows.named.get_mut(metric) {
            return entry.widen(new);
        }
        if !metric.is_empty() {
            if rows.named.len() >= MAX_LOST_NAMES {
                let within = self.flush[slot] + self.linger;
                let pause = within.min(Duration::from_secs(1));
                if rows.pruned.is_none_or(|at| at.elapsed() >= pause) {
                    rows.named.retain(|_, l| l.at.elapsed() < within);
                    rows.pruned = Some(new.at);
                }
            }
            if rows.named.len() < MAX_LOST_NAMES {
                rows.named.insert(metric.to_string(), new);
                return;
            }
        }
        match &mut rows.rest {
            Some(rest) => rest.widen(new),
            None => rows.rest = Some(new),
        }
    }

    /// Keeps flushed rows for `linger` after their drop is asked for. A writer
    /// needs this for readers that have not yet seen the new block: the rows
    /// stay hidden from every query that names it, and reach the others.
    #[must_use]
    pub fn with_linger(mut self, linger: Duration) -> Self {
        self.linger = linger;
        self
    }

    /// Runs `remove` on this buffer now, or after the linger time.
    async fn after_linger<F>(&self, remove: impl FnOnce(Self) -> F + Send + 'static)
    where
        F: std::future::Future<Output = ()> + Send,
    {
        let now = Self {
            linger: Duration::ZERO,
            ..self.clone()
        };
        if self.linger.is_zero() {
            return remove(now).await;
        }
        let linger = self.linger;
        tokio::spawn(async move {
            tokio::time::sleep(linger).await;
            remove(now).await;
        });
    }

    pub fn limits(&self) -> BufferLimits {
        *self.limits
    }

    /// Push metric data points into the indexed buffer.
    ///
    /// The points are not tied to a writer epoch, so only [`Self::take_metrics`]
    /// and [`Self::drain_offloaded`] remove them.
    pub async fn push_metrics(&self, name: &str, data_points: &[DataPoint]) {
        self.push_metrics_tagged(name, data_points, UNTRACKED, 0)
            .await;
    }

    /// Push points that went into writer `shard` while it was in `epoch`.
    ///
    /// Must be called with the writer shard's lock held, so that buffer order
    /// and writer order agree for every metric.
    pub async fn push_metrics_tagged(
        &self,
        name: &str,
        data_points: &[DataPoint],
        shard: u16,
        epoch: u64,
    ) {
        if data_points.is_empty() {
            return;
        }
        let batch_bytes: usize = data_points.iter().map(metric_point_bytes).sum();
        if self.limits.policy == BufferOverflowPolicy::RejectNew
            && self.limits.would_exceed(
                self.usage.points.load(Ordering::Relaxed),
                self.usage.bytes.load(Ordering::Relaxed),
                data_points.len(),
                batch_bytes,
            )
        {
            self.usage.reject_new(0, data_points.len());
            self.note_lost(
                SignalType::Metrics,
                name,
                data_points.iter().map(|p| p.timestamp_ns),
            );
            tracing::warn!(
                metric = %name,
                points = data_points.len(),
                "buffer full; rejected metric batch"
            );
            return;
        }
        tracing::debug!(metric = %name, points = data_points.len(), "buffered metrics");
        let mut map = self.metrics[map_shard(name)].write().await;
        let slot = map.entry(name.to_string()).or_default();
        if slot.points.capacity() == 0 {
            slot.points.reserve(128);
        }
        let new_run = match slot.marks.last() {
            Some(last) => last.shard != shard || last.epoch != epoch,
            None => true,
        };
        if new_run {
            slot.marks.push(EpochMark {
                start: slot.points.len(),
                shard,
                epoch,
            });
        }
        slot.points.extend_from_slice(data_points);
        for dp in data_points {
            if slot.series_seen.insert(dp.labels.addr()) {
                slot.series.push(dp.labels.clone());
            }
        }
        self.usage.add(0, data_points.len(), batch_bytes);
        self.evict_metrics_locked(&mut map);
    }

    /// Evict oldest points from one shard until the global estimate is within
    /// its bounds. Called with the shard lock held, so it cannot wait on a
    /// second shard. Overload is rare and this is deliberately approximate.
    fn evict_metrics_locked(&self, map: &mut HashMap<String, Slot>) {
        for _ in 0..4 {
            let excess_points = if self.limits.max_points > 0 {
                self.usage
                    .points
                    .load(Ordering::Relaxed)
                    .saturating_sub(self.limits.max_points)
            } else {
                0
            };
            let excess_bytes = self
                .usage
                .bytes
                .load(Ordering::Relaxed)
                .saturating_sub(self.limits.max_bytes);
            let points_over = self.limits.max_points > 0 && excess_points > 0;
            let bytes_over = self.limits.max_bytes > 0 && excess_bytes > 0;
            if !points_over && !bytes_over {
                return;
            }

            let mut remaining = map.values().filter(|s| !s.points.is_empty()).count();
            if remaining == 0 {
                return;
            }
            let mut excess_p = excess_points;
            let mut excess_b = excess_bytes;
            for (name, slot) in map.iter_mut() {
                if slot.points.is_empty() {
                    continue;
                }
                let share_p = if points_over {
                    excess_p.div_ceil(remaining)
                } else {
                    0
                };
                let share_b = if bytes_over {
                    excess_b.div_ceil(remaining)
                } else {
                    0
                };
                // A byte-share estimate maps to at least one point when the
                // byte bound is the one being hit.
                let points_for_bytes = if share_b > 0 {
                    (share_b / METRIC_POINT_ESTIMATE).max(1)
                } else {
                    0
                };
                let cut = share_p.max(points_for_bytes).clamp(1, slot.points.len());
                self.note_lost(
                    SignalType::Metrics,
                    name,
                    slot.points[..cut].iter().map(|p| p.timestamp_ns),
                );
                let (dropped, bytes) = drop_front_slot(slot, cut);
                self.usage.remove(0, dropped, bytes);
                self.usage.drop_oldest(0, dropped);
                excess_p = excess_p.saturating_sub(dropped);
                excess_b = excess_b.saturating_sub(bytes);
                remaining = remaining.saturating_sub(1);
            }
        }
    }

    /// Hides the metric points of each `(shard, epoch)` run from
    /// [`Self::visit_metrics_filtered`] and [`Self::scan_metrics_bounded`],
    /// whose callers also read blocks.
    pub fn hide_flushed_metrics(&self, runs: &[(u16, u64)], block: Arc<str>) {
        self.hidden
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .extend(runs.iter().map(|run| (*run, block.clone())));
    }

    /// The log rows in the window that no block named in `listed` holds: what a
    /// reader scanning those blocks still needs from this writer.
    pub async fn scan_logs_outside(
        &self,
        start_ns: i64,
        end_ns: i64,
        listed: &std::collections::HashSet<String>,
    ) -> Vec<LogRecord> {
        let _lost = self.report_lost(SignalType::Logs, None, start_ns, end_ns);
        let buf = self.logs.read().await;
        buf.outside(|block| listed.contains(block))
            .filter(|l| l.timestamp_ns >= start_ns && l.timestamp_ns <= end_ns)
            .cloned()
            .collect()
    }

    /// As [`Self::scan_logs_outside`], for one metric's points.
    pub async fn scan_metrics_outside(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        listed: &std::collections::HashSet<String>,
    ) -> Vec<DataPoint> {
        let mut out = Vec::new();
        let has = |block: &str| listed.contains(block);
        self.visit_points(metric_name, start_ns, end_ns, None, &has, |p| {
            out.push(p.clone())
        })
        .await;
        out
    }

    /// The slot's points that no block `has` accepts holds, as index ranges.
    fn points_outside(&self, slot: &Slot, has: &dyn Fn(&str) -> bool) -> Vec<(usize, usize)> {
        let hidden = self.hidden.read().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        let mut from = 0;
        if !hidden.is_empty() {
            for (i, mark) in slot.marks.iter().enumerate() {
                if hidden
                    .get(&(mark.shard, mark.epoch))
                    .is_some_and(|b| has(b))
                {
                    if mark.start > from {
                        out.push((from, mark.start));
                    }
                    from = slot.marks.get(i + 1).map_or(slot.points.len(), |m| m.start);
                }
            }
        }
        out.push((from, slot.points.len()));
        out
    }

    /// Removes the points of exactly these `(shard, epoch)` runs: the ones a
    /// listed block holds. Other epochs stay, older ones included, since their
    /// block may not be listed yet.
    pub async fn drop_epoch_metrics(&self, runs: &[(u16, u64)]) {
        if runs.is_empty() {
            return;
        }
        let runs = runs.to_vec();
        self.after_linger(|buffer| async move { buffer.drop_runs(&runs).await })
            .await;
    }

    async fn drop_runs(&self, runs: &[(u16, u64)]) {
        let mut freed: Vec<Vec<DataPoint>> = Vec::new();
        for map in self.metrics.iter() {
            let mut map = map.write().await;
            map.retain(|_, slot| {
                let found: Vec<(usize, usize, usize)> = slot
                    .marks
                    .iter()
                    .enumerate()
                    .filter(|(_, m)| runs.contains(&(m.shard, m.epoch)))
                    .map(|(i, m)| {
                        let end = slot.marks.get(i + 1).map_or(slot.points.len(), |n| n.start);
                        (i, m.start, end)
                    })
                    .collect();
                if found.is_empty() {
                    return true;
                }
                // Back to front, so earlier ranges keep their positions.
                for (mark, start, end) in found.into_iter().rev() {
                    let removed: Vec<DataPoint> = slot.points.drain(start..end).collect();
                    let bytes: usize = removed.iter().map(metric_point_bytes).sum();
                    self.usage.remove(0, removed.len(), bytes);
                    slot.marks.remove(mark);
                    for later in &mut slot.marks[mark..] {
                        later.start -= end - start;
                    }
                    freed.push(removed);
                }
                if slot.series.len() > slot.points.len().max(16) {
                    slot.series.clear();
                    slot.series_seen.clear();
                    for dp in &slot.points {
                        if slot.series_seen.insert(dp.labels.addr()) {
                            slot.series.push(dp.labels.clone());
                        }
                    }
                }
                !slot.points.is_empty()
            });
        }
        // Only now that the points are gone: un-hiding first would let a query
        // read them beside their block.
        {
            let mut hidden = self.hidden.write().unwrap_or_else(|e| e.into_inner());
            for run in runs {
                hidden.remove(run);
            }
        }
        Self::offload_drop(freed).await;
    }

    /// Push log records into the buffer.
    ///
    /// Returns the sequence range `[from, to)` the rows were stored under, or
    /// `None` when nothing was buffered (an empty batch, or `RejectNew` at the
    /// cap). The writer keeps the range to retire exactly these rows later.
    pub async fn push_logs(&self, logs: &[LogRecord]) -> Option<(u64, u64)> {
        if logs.is_empty() {
            return None;
        }
        let batch_bytes: usize = logs.iter().map(log_row_bytes).sum();
        if self.limits.policy == BufferOverflowPolicy::RejectNew
            && self.limits.would_exceed(
                self.usage.points.load(Ordering::Relaxed),
                self.usage.bytes.load(Ordering::Relaxed),
                logs.len(),
                batch_bytes,
            )
        {
            self.usage.reject_new(1, logs.len());
            self.note_lost(SignalType::Logs, "", logs.iter().map(|l| l.timestamp_ns));
            tracing::warn!(rows = logs.len(), "buffer full; rejected log batch");
            return None;
        }
        tracing::debug!(logs = logs.len(), "buffered logs");
        let range = self.logs.write().await.extend(logs);
        self.usage.add(1, logs.len(), batch_bytes);
        self.evict_logs().await;
        Some(range)
    }

    async fn evict_logs(&self) {
        for _ in 0..4 {
            let excess_points = if self.limits.max_points > 0 {
                self.usage
                    .points
                    .load(Ordering::Relaxed)
                    .saturating_sub(self.limits.max_points)
            } else {
                0
            };
            let excess_bytes = if self.limits.max_bytes > 0 {
                self.usage
                    .bytes
                    .load(Ordering::Relaxed)
                    .saturating_sub(self.limits.max_bytes)
            } else {
                0
            };
            if excess_points == 0 && excess_bytes == 0 {
                return;
            }
            let dropped: Vec<LogRecord> = {
                let mut buf = self.logs.write().await;
                let avg = (self.usage.bytes.load(Ordering::Relaxed)
                    / self.usage.points.load(Ordering::Relaxed).max(1))
                .max(1);
                let n = excess_points
                    .max(excess_bytes / avg)
                    .max(usize::from(excess_bytes > 0))
                    .min(buf.rows.len());
                if n == 0 {
                    return;
                }
                let dropped = buf.drain_front(n);
                self.note_lost(SignalType::Logs, "", dropped.iter().map(|l| l.timestamp_ns));
                dropped
            };
            let bytes: usize = dropped.iter().map(log_row_bytes).sum();
            self.usage.remove(1, dropped.len(), bytes);
            self.usage.drop_oldest(1, dropped.len());
            Self::offload_drop(dropped).await;
        }
    }

    /// Push spans into the buffer (queryable immediately, pre-flush). Returns
    /// the sequence range stored, as [`Self::push_logs`] does.
    pub async fn push_spans(&self, spans: &[Span]) -> Option<(u64, u64)> {
        if spans.is_empty() {
            return None;
        }
        let batch_bytes: usize = spans.iter().map(span_row_bytes).sum();
        if self.limits.policy == BufferOverflowPolicy::RejectNew
            && self.limits.would_exceed(
                self.usage.points.load(Ordering::Relaxed),
                self.usage.bytes.load(Ordering::Relaxed),
                spans.len(),
                batch_bytes,
            )
        {
            self.usage.reject_new(2, spans.len());
            self.note_lost(
                SignalType::Traces,
                "",
                spans.iter().flat_map(|s| [s.start_time_ns, s.end_time_ns]),
            );
            tracing::warn!(rows = spans.len(), "buffer full; rejected span batch");
            return None;
        }
        tracing::debug!(spans = spans.len(), "buffered spans");
        let range = self.spans.write().await.extend(spans);
        self.usage.add(2, spans.len(), batch_bytes);
        self.evict_spans().await;
        Some(range)
    }

    async fn evict_spans(&self) {
        for _ in 0..4 {
            let excess_points = if self.limits.max_points > 0 {
                self.usage
                    .points
                    .load(Ordering::Relaxed)
                    .saturating_sub(self.limits.max_points)
            } else {
                0
            };
            let excess_bytes = if self.limits.max_bytes > 0 {
                self.usage
                    .bytes
                    .load(Ordering::Relaxed)
                    .saturating_sub(self.limits.max_bytes)
            } else {
                0
            };
            if excess_points == 0 && excess_bytes == 0 {
                return;
            }
            let dropped: Vec<Span> = {
                let mut buf = self.spans.write().await;
                let avg = (self.usage.bytes.load(Ordering::Relaxed)
                    / self.usage.points.load(Ordering::Relaxed).max(1))
                .max(1);
                let n = excess_points
                    .max(excess_bytes / avg)
                    .max(usize::from(excess_bytes > 0))
                    .min(buf.rows.len());
                if n == 0 {
                    return;
                }
                let dropped = buf.drain_front(n);
                let times = dropped
                    .iter()
                    .flat_map(|s| [s.start_time_ns, s.end_time_ns]);
                self.note_lost(SignalType::Traces, "", times);
                dropped
            };
            let bytes: usize = dropped.iter().map(span_row_bytes).sum();
            self.usage.remove(2, dropped.len(), bytes);
            self.usage.drop_oldest(2, dropped.len());
            Self::offload_drop(dropped).await;
        }
    }

    /// Query spans from the buffer matching the given time range.
    /// A span matches if its interval [start, end] overlaps the query window.
    pub async fn scan_spans(&self, start_ns: i64, end_ns: i64) -> Vec<Span> {
        let _lost = self.report_lost(SignalType::Traces, None, start_ns, end_ns);
        let buf = self.spans.read().await;
        buf.rows
            .iter()
            .filter(|s| s.start_time_ns <= end_ns && s.end_time_ns >= start_ns)
            .cloned()
            .collect()
    }

    /// O(1) lookup by metric name + time range filter.
    pub async fn scan_metrics(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
    ) -> Vec<DataPoint> {
        let _lost = self.report_lost(SignalType::Metrics, Some(metric_name), start_ns, end_ns);
        let map = self.metrics[map_shard(metric_name)].read().await;
        match map.get(metric_name) {
            Some(slot) => slot
                .points
                .iter()
                .filter(|dp| dp.timestamp_ns >= start_ns && dp.timestamp_ns <= end_ns)
                .cloned()
                .collect(),
            None => Vec::new(),
        }
    }

    /// As [`Self::scan_metrics`], dropping series `filter` rejects before their
    /// points are copied. Returns the points and the number of in-window rows
    /// considered (what an unfiltered scan would have returned).
    ///
    /// The filter runs once per distinct label set, not once per point.
    pub async fn scan_metrics_filtered(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        filter: Option<&crate::storage::scanner::SeriesFilter>,
    ) -> (Vec<DataPoint>, u64) {
        let mut out = Vec::new();
        let considered = self
            .visit_points(metric_name, start_ns, end_ns, filter, &|_| false, |dp| {
                out.push(dp.clone())
            })
            .await;
        (out, considered)
    }

    /// As [`Self::scan_metrics_filtered`], handing each match to `visit` under
    /// the lock instead of copying it, and returning the rows considered.
    pub async fn visit_metrics_filtered(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        filter: Option<&crate::storage::scanner::SeriesFilter>,
        visit: impl FnMut(&DataPoint),
    ) -> u64 {
        self.visit_points(metric_name, start_ns, end_ns, filter, &|_| true, visit)
            .await
    }

    async fn visit_points(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        filter: Option<&crate::storage::scanner::SeriesFilter>,
        has: &(dyn Fn(&str) -> bool + Send + Sync),
        mut visit: impl FnMut(&DataPoint),
    ) -> u64 {
        let _lost = self.report_lost(SignalType::Metrics, Some(metric_name), start_ns, end_ns);
        let map = self.metrics[map_shard(metric_name)].read().await;
        let Some(slot) = map.get(metric_name) else {
            return 0;
        };
        // The filter is judged once per distinct series handle, from the slot's
        // series list, before any point is looked at. A selector that no series
        // satisfies then costs nothing, and for the rest each point needs only its
        // handle's address looked up (and consecutive points of one series, the
        // usual layout, not even that).
        let accepted: Option<std::collections::HashSet<usize, ahash::RandomState>> =
            filter.map(|f| {
                slot.series
                    .iter()
                    .filter(|labels| f(labels))
                    .map(|labels| labels.addr())
                    .collect()
            });
        if accepted.as_ref().is_some_and(|a| a.is_empty()) {
            return 0;
        }
        let mut considered = 0u64;
        // Address of the previous point's handle and the verdict for it.
        let mut last: Option<(usize, bool)> = None;
        let runs = self.points_outside(slot, has);
        for dp in runs.iter().flat_map(|&(a, b)| &slot.points[a..b]) {
            if dp.timestamp_ns < start_ns || dp.timestamp_ns > end_ns {
                continue;
            }
            considered += 1;
            let keep = match &accepted {
                None => true,
                Some(set) => {
                    let addr = dp.labels.addr();
                    match last {
                        Some((a, v)) if a == addr => v,
                        _ => {
                            let v = set.contains(&addr);
                            last = Some((addr, v));
                            v
                        }
                    }
                }
            };
            if keep {
                visit(dp);
            }
        }
        considered
    }

    /// Query logs from the buffer matching the given time range.
    pub async fn scan_logs(&self, start_ns: i64, end_ns: i64) -> Vec<LogRecord> {
        let _lost = self.report_lost(SignalType::Logs, None, start_ns, end_ns);
        let buf = self.logs.read().await;
        buf.rows
            .iter()
            .filter(|l| l.timestamp_ns >= start_ns && l.timestamp_ns <= end_ns)
            .cloned()
            .collect()
    }

    /// As [`Self::scan_logs`] for the unflushed rows meeting `keep`, but refuses (`None`)
    /// once more than `max` of them match.
    /// Clones only the first `max` matches, so a large window cannot exhaust memory.
    pub async fn scan_logs_bounded(
        &self,
        start_ns: i64,
        end_ns: i64,
        max: usize,
        keep: impl Fn(&LogRecord) -> bool,
    ) -> Option<Vec<LogRecord>> {
        let _lost = self.report_lost(SignalType::Logs, None, start_ns, end_ns);
        let buf = self.logs.read().await;
        let mut out = Vec::new();
        for l in buf
            .unflushed()
            .filter(|l| l.timestamp_ns >= start_ns && l.timestamp_ns <= end_ns && keep(l))
        {
            if out.len() == max {
                return None;
            }
            out.push(l.clone());
        }
        Some(out)
    }

    /// Spans whose start lies in `[start_ns, end_ns]`, refusing (`None`) past `max`.
    pub async fn scan_spans_started_bounded(
        &self,
        start_ns: i64,
        end_ns: i64,
        max: usize,
    ) -> Option<Vec<Span>> {
        let _lost = self.report_lost(SignalType::Traces, None, start_ns, end_ns);
        let buf = self.spans.read().await;
        let mut out = Vec::new();
        for s in buf
            .rows
            .iter()
            .filter(|s| s.start_time_ns >= start_ns && s.start_time_ns <= end_ns)
        {
            if out.len() == max {
                return None;
            }
            out.push(s.clone());
        }
        Some(out)
    }

    /// Points of one metric in `[start_ns, end_ns]`, refusing (`None`) past `max`.
    pub async fn scan_metrics_bounded(
        &self,
        metric_name: &str,
        start_ns: i64,
        end_ns: i64,
        max: usize,
    ) -> Option<Vec<DataPoint>> {
        let _lost = self.report_lost(SignalType::Metrics, Some(metric_name), start_ns, end_ns);
        let map = self.metrics[map_shard(metric_name)].read().await;
        let Some(slot) = map.get(metric_name) else {
            return Some(Vec::new());
        };
        let mut out = Vec::new();
        for dp in self
            .points_outside(slot, &|_| true)
            .into_iter()
            .flat_map(|(a, b)| &slot.points[a..b])
            .filter(|dp| dp.timestamp_ns >= start_ns && dp.timestamp_ns <= end_ns)
        {
            if out.len() == max {
                return None;
            }
            out.push(dp.clone());
        }
        Some(out)
    }

    /// The first `want` rows meeting `keep`, newest first when `newest`, else
    /// oldest first; equal timestamps stay in arrival order. Only those rows are
    /// cloned. `on_match` sees the timestamp of every matching row, so a caller
    /// can count and bucket matches it never materialises.
    pub async fn scan_logs_top<F, M>(
        &self,
        start_ns: i64,
        end_ns: i64,
        want: usize,
        newest: bool,
        keep: F,
        mut on_match: M,
    ) -> Vec<LogRecord>
    where
        F: Fn(&LogRecord) -> bool,
        M: FnMut(i64),
    {
        let _lost = self.report_lost(SignalType::Logs, None, start_ns, end_ns);
        let buf = self.logs.read().await;
        let matches = buf
            .unflushed()
            .enumerate()
            .filter(|(_, l)| l.timestamp_ns >= start_ns && l.timestamp_ns <= end_ns && keep(l))
            .inspect(|(_, l)| on_match(l.timestamp_ns));
        if want == 0 {
            matches.for_each(drop);
            return Vec::new();
        }
        let mut hits: Vec<(usize, &LogRecord)> = matches.collect();
        first_n(&mut hits, want, |a, b| {
            let time = a.1.timestamp_ns.cmp(&b.1.timestamp_ns);
            let time = if newest { time.reverse() } else { time };
            time.then(a.0.cmp(&b.0))
        });
        hits.into_iter().map(|(_, l)| l.clone()).collect()
    }

    /// The newest `want` spans overlapping the window that meet `keep` (ties by
    /// trace then span id), and how many matched. A `(trace, span)` already in
    /// `seen` is skipped, and every match is added to it, so retried exports are
    /// counted once. Only the returned spans are cloned.
    pub async fn scan_newest_spans<F>(
        &self,
        start_ns: i64,
        end_ns: i64,
        want: usize,
        seen: &mut SeenSpans,
        keep: F,
    ) -> (Vec<Span>, usize)
    where
        F: Fn(&Span) -> bool,
    {
        let _lost = self.report_lost(SignalType::Traces, None, start_ns, end_ns);
        let buf = self.spans.read().await;
        let mut hits: Vec<&Span> = buf
            .rows
            .iter()
            .filter(|s| s.start_time_ns <= end_ns && s.end_time_ns >= start_ns && keep(s))
            .filter(|s| seen.insert((s.trace_id, s.span_id)))
            .collect();
        let matched = hits.len();
        first_n(&mut hits, want, |a, b| {
            b.start_time_ns
                .cmp(&a.start_time_ns)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
                .then_with(|| a.span_id.cmp(&b.span_id))
        });
        (hits.into_iter().cloned().collect(), matched)
    }

    /// O(1) — get metric names directly from HashMap keys.
    pub async fn metric_names(&self) -> Vec<String> {
        let _lost = self.report_lost(SignalType::Metrics, None, i64::MIN, i64::MAX);
        let mut names = Vec::new();
        for map in self.metrics.iter() {
            names.extend(map.read().await.keys().cloned());
        }
        names
    }

    /// Get all unique label names from buffered metrics.
    pub async fn label_names(&self) -> Vec<String> {
        let _lost = self.report_lost(SignalType::Metrics, None, i64::MIN, i64::MAX);
        let mut labels: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for map in self.metrics.iter() {
            let map = map.read().await;
            for slot in map.values() {
                for set in &slot.series {
                    labels.extend(set.keys().cloned());
                }
            }
        }
        labels.into_iter().collect()
    }

    /// Label names on unflushed metric points in `[start_ns, end_ns]`.
    pub async fn metric_label_names_in(
        &self,
        start_ns: i64,
        end_ns: i64,
    ) -> std::collections::BTreeSet<String> {
        let _lost = self.report_lost(SignalType::Metrics, None, start_ns, end_ns);
        let mut names = std::collections::BTreeSet::new();
        // A label set repeats on every point of its series; look at each once.
        let mut visited: std::collections::HashSet<usize, ahash::RandomState> = Default::default();
        for map in self.metrics.iter() {
            let map = map.read().await;
            for slot in map.values() {
                let inside = |t: i64| t >= start_ns && t <= end_ns;
                // Points arrive roughly in time order: a slot whose first and
                // last are inside the window needs one visit per series.
                if slot.points.first().is_some_and(|p| inside(p.timestamp_ns))
                    && slot.points.last().is_some_and(|p| inside(p.timestamp_ns))
                {
                    for set in &slot.series {
                        names.extend(set.keys().cloned());
                    }
                    continue;
                }
                for point in &slot.points {
                    if inside(point.timestamp_ns) && visited.insert(point.labels.addr()) {
                        names.extend(point.labels.keys().cloned());
                    }
                }
            }
        }
        names
    }

    /// Attribute names on unflushed log records in `[start_ns, end_ns]`.
    pub async fn log_label_names_in(
        &self,
        start_ns: i64,
        end_ns: i64,
    ) -> std::collections::BTreeSet<String> {
        let _lost = self.report_lost(SignalType::Logs, None, start_ns, end_ns);
        let mut names = std::collections::BTreeSet::new();
        let mut visited: std::collections::HashSet<usize, ahash::RandomState> = Default::default();
        for log in &self.logs.read().await.rows {
            if log.timestamp_ns < start_ns || log.timestamp_ns > end_ns {
                continue;
            }
            for set in [&log.attributes, &log.resource_attributes] {
                if visited.insert(set.addr()) {
                    names.extend(set.keys().cloned());
                }
            }
        }
        names
    }

    /// Empties the metric buffer and hands the value back for the caller to
    /// hand to [`Self::offload_drop`].
    ///
    /// Dropping the value under the lock is safe: the lock is released
    /// immediately afterwards, and a concurrent `mem::take` would win the same
    /// race anyway.
    pub async fn take_metrics(&self) -> Vec<(String, Vec<DataPoint>)> {
        let mut drained: Vec<(String, Vec<DataPoint>)> = Vec::new();
        for map in self.metrics.iter() {
            let mut map = map.write().await;
            drained.extend(
                std::mem::take(&mut *map)
                    .into_iter()
                    .map(|(name, slot)| (name, slot.points)),
            );
        }
        let total: usize = drained.iter().map(|(_, v)| v.len()).sum();
        let bytes: usize = drained
            .iter()
            .flat_map(|(_, points)| points.iter())
            .map(metric_point_bytes)
            .sum();
        self.usage.remove(0, total, bytes);
        tracing::debug!(
            signal = "metrics",
            drained = total,
            "buffer drained after flush"
        );
        drained
    }

    /// Empties the log buffer and hands the value back for the caller to hand
    /// to [`Self::offload_drop`].
    pub async fn take_logs(&self) -> Vec<LogRecord> {
        let drained = { self.logs.write().await.take() };
        let bytes: usize = drained.iter().map(log_row_bytes).sum();
        self.usage.remove(1, drained.len(), bytes);
        tracing::debug!(
            signal = "logs",
            drained = drained.len(),
            "buffer drained after flush"
        );
        drained
    }

    /// Empties the span buffer and hands the value back for the caller to hand
    /// to [`Self::offload_drop`].
    pub async fn take_spans(&self) -> Vec<Span> {
        let drained = { self.spans.write().await.take() };
        let bytes: usize = drained.iter().map(span_row_bytes).sum();
        self.usage.remove(2, drained.len(), bytes);
        tracing::debug!(
            signal = "traces",
            drained = drained.len(),
            "buffer drained after flush"
        );
        drained
    }

    /// Removes the buffered log rows whose sequence lies in `[from, to)`: the
    /// rows a flushed block was written from. Rows that eviction already
    /// removed are skipped, and rows of later blocks are never touched.
    pub async fn drop_flushed_logs(&self, from: u64, to: u64) {
        self.after_linger(move |buffer| async move { buffer.drop_logs(from, to).await })
            .await;
    }

    async fn drop_logs(&self, from: u64, to: u64) {
        let dropped = self.logs.write().await.drain_seqs(from, to);
        let bytes: usize = dropped.iter().map(log_row_bytes).sum();
        self.usage.remove(1, dropped.len(), bytes);
        Self::offload_drop(dropped).await;
    }

    /// Hides the log rows of each sequence range from
    /// [`Self::scan_logs_top`] and [`Self::scan_logs_bounded`], whose callers
    /// also read blocks. [`Self::scan_logs`] still returns them until
    /// [`Self::drop_flushed_logs`].
    pub async fn hide_flushed_logs(&self, ranges: &[(u64, u64)], block: Arc<str>) {
        self.logs.write().await.hide(ranges, block);
    }

    /// As [`Self::hide_flushed_logs`], for spans. Only
    /// [`Self::scan_spans_outside`] leaves them out: span queries here
    /// deduplicate by id.
    pub async fn hide_flushed_spans(&self, ranges: &[(u64, u64)], block: Arc<str>) {
        self.spans.write().await.hide(ranges, block);
    }

    /// As [`Self::scan_logs_outside`], for spans.
    pub async fn scan_spans_outside(
        &self,
        start_ns: i64,
        end_ns: i64,
        listed: &std::collections::HashSet<String>,
    ) -> Vec<Span> {
        let _lost = self.report_lost(SignalType::Traces, None, start_ns, end_ns);
        let buf = self.spans.read().await;
        buf.outside(|block| listed.contains(block))
            .filter(|s| s.start_time_ns <= end_ns && s.end_time_ns >= start_ns)
            .cloned()
            .collect()
    }

    /// As [`Self::drop_flushed_logs`], for spans.
    pub async fn drop_flushed_spans(&self, from: u64, to: u64) {
        self.after_linger(move |buffer| async move { buffer.drop_spans(from, to).await })
            .await;
    }

    async fn drop_spans(&self, from: u64, to: u64) {
        let dropped = self.spans.write().await.drain_seqs(from, to);
        let bytes: usize = dropped.iter().map(span_row_bytes).sum();
        self.usage.remove(2, dropped.len(), bytes);
        Self::offload_drop(dropped).await;
    }

    /// Drains one signal and frees the drained records on the blocking pool
    /// rather than on the caller's runtime thread.
    ///
    /// Freeing up to `max_rows_per_block` records is millions of `free()`
    /// calls in one uninterruptible burst, and it lands immediately after the
    /// flush that already blocked the runtime — a latency spike on whichever
    /// worker happened to trigger it. Spawning one task per drain is cheap
    /// relative to the flush that preceded it.
    ///
    /// `signal` selects which buffer to drain.
    pub async fn drain_offloaded(&self, signal: SignalType) {
        match signal {
            SignalType::Metrics => {
                let drained = self.take_metrics().await;
                Self::offload_drop(drained).await;
            }
            SignalType::Logs => {
                let drained = self.take_logs().await;
                Self::offload_drop(drained).await;
            }
            SignalType::Traces => {
                let drained = self.take_spans().await;
                Self::offload_drop(drained).await;
            }
        }
    }

    /// Frees a drained value on the blocking pool instead of the caller's
    /// runtime thread.
    pub async fn offload_drop<T: Send + 'static>(value: T) {
        tokio::task::spawn_blocking(move || {
            // Explicitly dropped on the blocking thread.
            drop(value);
        })
        .await
        .map_err(|e| tracing::warn!(error = %e, "buffer teardown task panicked"))
        .ok();
    }

    /// Buffer stats for monitoring: (metrics, logs, spans).
    pub async fn stats(&self) -> (usize, usize, usize) {
        let mut m = 0usize;
        for map in self.metrics.iter() {
            m += map
                .read()
                .await
                .values()
                .map(|s| s.points.len())
                .sum::<usize>();
        }
        let l = self.logs.read().await.rows.len();
        let s = self.spans.read().await.rows.len();
        (m, l, s)
    }

    /// Prometheus text for the buffer's occupancy and drop counters.
    pub fn render_metrics(&self) -> String {
        let m = self.usage.metric_points.load(Ordering::Relaxed);
        let l = self.usage.log_rows.load(Ordering::Relaxed);
        let s = self.usage.span_rows.load(Ordering::Relaxed);
        let bytes = self.usage.bytes.load(Ordering::Relaxed);
        let mut out = String::with_capacity(1024);
        out.push_str("# HELP parqtel_buffer_points Rows held in the query buffer by signal\n");
        out.push_str("# TYPE parqtel_buffer_points gauge\n");
        out.push_str(&format!(
            "parqtel_buffer_points{{signal=\"metrics\"}} {m}\n"
        ));
        out.push_str(&format!("parqtel_buffer_points{{signal=\"logs\"}} {l}\n"));
        out.push_str(&format!("parqtel_buffer_points{{signal=\"traces\"}} {s}\n"));
        out.push_str("# HELP parqtel_buffer_bytes Estimated bytes held in the query buffer\n");
        out.push_str("# TYPE parqtel_buffer_bytes gauge\n");
        out.push_str(&format!("parqtel_buffer_bytes {bytes}\n"));
        out.push_str(
            "# HELP parqtel_buffer_limit_points Configured buffer row bound (0 = unlimited)\n",
        );
        out.push_str("# TYPE parqtel_buffer_limit_points gauge\n");
        out.push_str(&format!(
            "parqtel_buffer_limit_points {}\n",
            self.limits.max_points
        ));
        out.push_str(
            "# HELP parqtel_buffer_limit_bytes Configured buffer byte bound (0 = unlimited)\n",
        );
        out.push_str("# TYPE parqtel_buffer_limit_bytes gauge\n");
        out.push_str(&format!(
            "parqtel_buffer_limit_bytes {}\n",
            self.limits.max_bytes
        ));
        out.push_str("# HELP parqtel_buffer_dropped_total Rows dropped from the query buffer\n");
        out.push_str("# TYPE parqtel_buffer_dropped_total counter\n");
        for (idx, signal) in ["metrics", "logs", "traces"].iter().enumerate() {
            let oldest = self.usage.dropped_oldest[idx].load(Ordering::Relaxed);
            let rejected = self.usage.rejected_new[idx].load(Ordering::Relaxed);
            out.push_str(&format!(
                "parqtel_buffer_dropped_total{{signal=\"{signal}\",reason=\"drop_oldest\"}} {oldest}\n"
            ));
            out.push_str(&format!(
                "parqtel_buffer_dropped_total{{signal=\"{signal}\",reason=\"reject_new\"}} {rejected}\n"
            ));
        }
        out
    }

    /// Freshest label values for a label name, bounded and prefix-filtered.
    ///
    /// Builder autocomplete path: points append in ingest order (≈ time
    /// order), so walking each series' points newest-first yields the most
    /// recent values. Stops after `limit` distinct matches — never scans the
    /// whole buffer when the answer is already complete.
    pub async fn recent_label_values(
        &self,
        label: &str,
        prefix: Option<&str>,
        limit: usize,
    ) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        // A label set repeats on every point of its series; look at each once.
        let mut visited: std::collections::HashSet<usize, ahash::RandomState> = Default::default();
        let _lost = self.report_lost(SignalType::Metrics, None, i64::MIN, i64::MAX);
        for map in self.metrics.iter() {
            let map = map.read().await;
            for slot in map.values() {
                for dp in slot.points.iter().rev() {
                    if !visited.insert(dp.labels.addr()) {
                        continue;
                    }
                    if let Some(v) = dp.labels.get(label) {
                        if prefix.is_none_or(|p| v.starts_with(p)) && seen.insert(v.to_string()) {
                            out.push(v.to_string());
                            if out.len() >= limit {
                                return out;
                            }
                        }
                    }
                }
            }
        }
        out
    }

    /// All distinct values of one label across every buffered metric series,
    /// newest-first per series. Unbounded (mirror of [`Self::label_names`])
    /// so full-enumeration paths (`list_label_values`) see the freshest
    /// data the block index may not cover yet.
    pub async fn label_values(&self, label: &str) -> std::collections::HashSet<String> {
        let _lost = self.report_lost(SignalType::Metrics, None, i64::MIN, i64::MAX);
        let mut out = std::collections::HashSet::new();
        for map in self.metrics.iter() {
            let map = map.read().await;
            for slot in map.values() {
                for set in &slot.series {
                    if let Some(v) = set.get(label) {
                        if !out.contains(v) {
                            out.insert(v.to_string());
                        }
                    }
                }
            }
        }
        out
    }
}

impl Default for MemoryBuffer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
