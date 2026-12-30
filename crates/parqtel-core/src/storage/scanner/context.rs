//! What a running query carries onto every thread that works for it: whether it
//! has been dropped, and counts of the work done.

use crate::{Error, Result};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The work a query did, for `explain=true`. Counts and times only, never
/// values. Buffered and remote rows are not block work and are not counted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct QueryCost {
    /// Blocks dispatched to a scan.
    pub blocks_scanned: u64,
    /// Blocks ruled out by their filter files or footers before the scan.
    pub blocks_pruned: u64,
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
    cancelled: AtomicBool,
    counts: [AtomicU64; 10],
}

impl QueryContext {
    fn cost(&self) -> QueryCost {
        let get = |what: Count| self.counts[what as usize].load(Ordering::Relaxed);
        QueryCost {
            blocks_scanned: get(Count::BlocksScanned),
            blocks_pruned: get(Count::BlocksPruned),
            blocks_unindexed: get(Count::BlocksUnindexed),
            rows_decoded: get(Count::RowsDecoded),
            rows_returned: get(Count::RowsReturned),
            slot_wait_us: get(Count::SlotWaitUs),
            scan_us: get(Count::ScanUs),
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
    let context = Arc::new(QueryContext::default());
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
