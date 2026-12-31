//! What a running query carries onto every thread that works for it: whether it
//! has been dropped, and counts of the work done.

use crate::{Error, Result};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The work a query did, for `explain=true`. Counts and times only, never
/// values. Buffered and remote rows are not block work and are not counted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct QueryCost {
    /// Blocks dispatched to a scan.
    pub blocks_scanned: u64,
    /// Blocks ruled out by their filter files or footers before the scan.
    pub blocks_pruned: u64,
    /// Rows the block index records for the scanned blocks: what a scan was
    /// expected to read at most, beside what it decoded.
    pub block_rows: u64,
    /// Scanned blocks read without a series table or log skip index.
    pub blocks_unindexed: u64,
    /// Rows decoded from blocks, once per pass: a read that filters first and
    /// then decodes the rows it keeps counts those twice.
    pub rows_decoded: u64,
    /// Rows the block scans handed back.
    pub rows_returned: u64,
    /// Time spent waiting for scan slots.
    pub slot_wait_us: u64,
    /// Why blocks were read the slower way.
    pub fallbacks: Fallbacks,
    /// Time scan threads held a slot, summed over threads.
    pub scan_us: u64,
    /// Wall time during which at least one scan thread held a slot.
    pub read_us: u64,
    /// The rest of the query's time so far: evaluation and merging, and also
    /// any wait for a slot or an object store while nothing was being read.
    pub evaluate_us: u64,
}

/// The wall time covered by the scans of one query, which may overlap.
#[derive(Default)]
struct Reading {
    active: u32,
    since: Option<Instant>,
    total: Duration,
}

impl Reading {
    fn begin(&mut self, now: Instant) {
        if self.active == 0 {
            self.since = Some(now);
        }
        self.active += 1;
    }

    fn end(&mut self, now: Instant) {
        self.active = self.active.saturating_sub(1);
        if self.active == 0 {
            if let Some(since) = self.since.take() {
                self.total += now.duration_since(since);
            }
        }
    }

    fn total(&self, now: Instant) -> Duration {
        self.total + self.since.map_or(Duration::ZERO, |s| now.duration_since(s))
    }
}

/// Blocks read the slower way, by reason.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct Fallbacks {
    /// The block has no series table or log skip index.
    pub no_block_index: u64,
    /// A metric block's series table did not match its rows.
    pub series_table_rejected: u64,
    /// Ranked search: no usable word index, so the block was scanned.
    pub no_word_index: u64,
    /// Ranked search: field clauses or wildcards, which the word index cannot answer.
    pub word_index_unsupported_query: u64,
}

#[derive(Clone, Copy)]
pub enum Count {
    BlocksScanned,
    BlocksPruned,
    BlocksUnindexed,
    BlockRows,
    RowsDecoded,
    RowsReturned,
    SlotWaitUs,
    ScanUs,
    SeriesTableRejected,
    NoWordIndex,
    WordIndexUnsupportedQuery,
}

#[derive(Default)]
pub(crate) struct QueryContext {
    /// Set when first asked for.
    id: std::sync::OnceLock<u64>,
    cancelled: AtomicBool,
    counts: [AtomicU64; 11],
    reading: Mutex<Reading>,
    started: Option<Instant>,
    memory: std::sync::OnceLock<Arc<QueryMemory>>,
    /// Why the answer may be missing rows.
    incomplete: Mutex<std::collections::BTreeSet<String>>,
}

/// What one query has taken of its principal's memory budget, held in KiB as
/// permits of the principal's semaphore and given back when dropped.
pub struct QueryMemory {
    share: Arc<Semaphore>,
    held: Mutex<Option<OwnedSemaphorePermit>>,
    exceeded: AtomicBool,
}

impl QueryMemory {
    /// A budget with one permit of `share` a KiB.
    pub fn new(share: Arc<Semaphore>) -> Arc<Self> {
        Arc::new(Self {
            share,
            held: Mutex::default(),
            exceeded: AtomicBool::new(false),
        })
    }

    /// Whether a charge did not fit. The query's results are then incomplete.
    #[must_use]
    pub fn exceeded(&self) -> bool {
        self.exceeded.load(Ordering::Relaxed)
    }

    fn charge(&self, bytes: usize) {
        let kib = u32::try_from(bytes.div_ceil(1024)).unwrap_or(u32::MAX);
        match Arc::clone(&self.share).try_acquire_many_owned(kib) {
            Ok(permit) => {
                let mut held = self
                    .held
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match held.as_mut() {
                    Some(held) => held.merge(permit),
                    None => *held = Some(permit),
                }
            }
            Err(_) => self.exceeded.store(true, Ordering::Relaxed),
        }
    }
}

/// Charges the records `query` decodes from blocks to `memory`. Once a charge
/// does not fit, its block reads fail. Call inside [`cancel_on_drop`].
pub async fn with_query_memory<F: std::future::Future>(
    memory: Arc<QueryMemory>,
    query: F,
) -> F::Output {
    if let Some(context) = current() {
        let _ = context.memory.set(memory);
    }
    query.await
}

/// Charges `bytes` of decoded records to the query this thread works for.
pub(crate) fn charge(bytes: usize) {
    THREAD.with_borrow(|context| {
        if let Some(memory) = context.as_ref().and_then(|c| c.memory.get()) {
            memory.charge(bytes);
        }
    });
}

impl QueryContext {
    fn reading(&self) -> MutexGuard<'_, Reading> {
        self.reading.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn cost(&self) -> QueryCost {
        let now = Instant::now();
        let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        let read_us = micros(self.reading().total(now));
        let elapsed = self.started.map_or(0, |s| micros(now.duration_since(s)));
        let get = |what: Count| self.counts[what as usize].load(Ordering::Relaxed);
        QueryCost {
            blocks_scanned: get(Count::BlocksScanned),
            blocks_pruned: get(Count::BlocksPruned),
            blocks_unindexed: get(Count::BlocksUnindexed),
            block_rows: get(Count::BlockRows),
            rows_decoded: get(Count::RowsDecoded),
            rows_returned: get(Count::RowsReturned),
            slot_wait_us: get(Count::SlotWaitUs),
            scan_us: get(Count::ScanUs),
            read_us,
            evaluate_us: elapsed.saturating_sub(read_us),
            fallbacks: Fallbacks {
                no_block_index: get(Count::BlocksUnindexed),
                series_table_rejected: get(Count::SeriesTableRejected),
                no_word_index: get(Count::NoWordIndex),
                word_index_unsupported_query: get(Count::WordIndexUnsupportedQuery),
            },
        }
    }
}

tokio::task_local! {
    static QUERY: Arc<QueryContext>;
    static SHARE: Arc<Semaphore>;
    static STEPS: ();
    static BACKGROUND: ();
    static BULK: ();
}

/// Runs `work` with its block reads taken from the background pool, so it does
/// not wait behind queries holding every slot of theirs.
pub async fn in_background_slot<F: std::future::Future>(work: F) -> F::Output {
    BACKGROUND.scope((), work).await
}

pub(super) fn in_background() -> bool {
    BACKGROUND.try_with(|()| ()).is_ok()
}

/// Marks `work` as a bulk export: all such work together holds at most half of
/// the query scan slots, so the other half stays free for interactive queries.
pub async fn as_bulk<F: std::future::Future>(work: F) -> F::Output {
    BULK.scope((), work).await
}

pub(super) fn is_bulk() -> bool {
    BULK.try_with(|()| ()).is_ok()
}

/// Lets `query`'s metric scans answer from each block's pre-aggregated steps
/// (see [`super::STEP_CACHE_NS`]) where those give the same samples as its rows.
pub async fn with_step_cache<F: std::future::Future>(query: F) -> F::Output {
    STEPS.scope((), query).await
}

pub(super) fn step_cache_wanted() -> bool {
    STEPS.try_with(|()| ()).is_ok()
}

/// Runs `query` so that every scan slot it takes also takes a permit of
/// `share`, held as long as the slot. Queries given the same `share` together
/// hold at most that many slots.
pub async fn with_scan_share<F: std::future::Future>(share: Arc<Semaphore>, query: F) -> F::Output {
    SHARE.scope(share, query).await
}

/// Waits for a permit of the current query's share. Taken before the global
/// slot, so a client's own backlog never queues ahead of other clients.
pub(crate) async fn share_permit() -> Result<Option<OwnedSemaphorePermit>> {
    let Ok(share) = SHARE.try_with(Arc::clone) else {
        return Ok(None);
    };
    let permit = share.acquire_owned().await;
    permit.map(Some).map_err(|e| Error::Internal(e.to_string()))
}

thread_local! {
    static THREAD: RefCell<Option<Arc<QueryContext>>> = const { RefCell::new(None) };
}

/// The context of the query this task is running, if any.
pub(crate) fn current() -> Option<Arc<QueryContext>> {
    QUERY.try_with(Arc::clone).ok()
}

/// Marks a scan of this thread's query as holding, or no longer holding, a slot.
pub(crate) fn reading(active: bool) {
    THREAD.with_borrow(|context| {
        if let Some(context) = context {
            let now = Instant::now();
            let mut reading = context.reading();
            if active {
                reading.begin(now);
            } else {
                reading.end(now);
            }
        }
    });
}

/// Who is reading, for the chunk cache: the current query, so that its own
/// second look at a block does not count as reuse; a new identity outside one.
pub(crate) fn reader_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let next = || NEXT.fetch_add(1, Ordering::Relaxed);
    let id = |context: &QueryContext| *context.id.get_or_init(next);
    THREAD
        .with_borrow(|context| context.as_deref().map(id))
        .or_else(|| QUERY.try_with(|context| id(context)).ok())
        .unwrap_or_else(next)
}

/// Puts `context` on this thread until [`leave`].
pub(crate) fn enter(context: Option<Arc<QueryContext>>) {
    THREAD.set(context);
}

/// Blocking threads are reused.
pub(crate) fn leave() {
    THREAD.set(None);
}

/// Adds to a count of the query this thread or task is working for.
pub fn count(what: Count, n: u64) {
    let add = |context: &QueryContext| {
        context.counts[what as usize].fetch_add(n, Ordering::Relaxed);
    };
    let on_thread = THREAD.with_borrow(|context| context.as_deref().map(add).is_some());
    if !on_thread {
        let _ = QUERY.try_with(|context| add(context));
    }
}

/// Records why the current query's answer may be missing rows.
pub fn mark_incomplete(why: impl Into<String>) {
    let _ = QUERY.try_with(|context| {
        let mut reasons = context.incomplete.lock().unwrap_or_else(|e| e.into_inner());
        reasons.insert(why.into());
    });
}

/// The reasons [`mark_incomplete`] recorded for the current query.
#[must_use]
pub fn incomplete_reasons() -> Vec<String> {
    QUERY
        .try_with(|context| {
            let reasons = context.incomplete.lock().unwrap_or_else(|e| e.into_inner());
            reasons.iter().cloned().collect()
        })
        .unwrap_or_default()
}

/// The work of the current query so far, `None` outside [`cancel_on_drop`].
#[must_use]
pub fn query_cost() -> Option<QueryCost> {
    QUERY.try_with(|context| context.cost()).ok()
}

/// Runs `query` so that dropping it, on a deadline or a client that went away,
/// also stops the block reads it has running: they check between batches.
pub async fn cancel_on_drop<F: std::future::Future>(query: F) -> F::Output {
    struct Cancel(Arc<QueryContext>);
    impl Drop for Cancel {
        fn drop(&mut self) {
            self.0.cancelled.store(true, Ordering::Relaxed);
        }
    }
    let context = Arc::new(QueryContext {
        started: Some(Instant::now()),
        ..Default::default()
    });
    let _cancel = Cancel(Arc::clone(&context));
    QUERY.scope(context, query).await
}

/// Makes `work`, about to run on another thread, part of the current query:
/// [`check_cancelled`] inside it fails once the query is dropped.
pub fn carry_cancel<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let context = current();
    move || {
        // `work` may panic.
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                leave();
            }
        }
        let _reset = Reset;
        enter(context);
        work()
    }
}

/// Fails once the query this thread is working for has been dropped.
pub fn check_cancelled() -> Result<()> {
    let exceeded = THREAD.with_borrow(|context| {
        context
            .as_ref()
            .and_then(|context| context.memory.get())
            .is_some_and(|memory| memory.exceeded())
    });
    if exceeded {
        return Err(Error::Validation(
            "query exceeds query.max_bytes_per_principal".into(),
        ));
    }
    let cancelled = THREAD.with_borrow(|context| {
        context
            .as_ref()
            .is_some_and(|context| context.cancelled.load(Ordering::Relaxed))
    });
    if cancelled {
        return Err(Error::Internal("query cancelled".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_reads_count_their_wall_time_once() {
        let t = Instant::now();
        let at = |ms| t + Duration::from_millis(ms);
        let mut reading = Reading::default();
        reading.begin(at(0));
        reading.begin(at(2));
        reading.end(at(5));
        assert_eq!(reading.total(at(6)), Duration::from_millis(6));
        reading.end(at(8));
        reading.begin(at(20));
        reading.end(at(21));
        assert_eq!(reading.total(at(30)), Duration::from_millis(9));
    }
}
