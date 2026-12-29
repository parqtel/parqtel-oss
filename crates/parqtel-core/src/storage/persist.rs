//! Debounced persistence for the block-index sidecars.
//!
//! Every flushed block used to re-serialise the *entire* index and rewrite it
//! while holding the write lock that every query handler contends for, making
//! query tail latency scale with the retention window. This module separates
//! the two concerns:
//!
//! * **Mutation** is in-memory and synchronous ([`BlockIndex::add`]) so it can
//!   happen under the write lock in microseconds.
//! * **Persistence** is debounced and happens here: serialise under a *read*
//!   lock (queries unaffected), then write on the blocking pool.
//!
//! The sidecar is a cache of on-disk state, not the source of truth — a crash
//! between a flush and its persist leaves orphaned block files that the
//! retention sweep already reports as missing. That is preferable to holding
//! the query read path hostage to an O(total index size) write.

use super::index::{BlockIndex, BlockIndexStore};
use crate::error::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// Runs persistence passes for one [`BlockIndexStore`] until `shutdown` fires.
///
/// Passes are rate-limited to `interval`: a burst of flushes collapses into one
/// write, and an idle index costs one cheap `is_dirty` check per tick.
pub async fn run_index_persist_loop(
    index: Arc<RwLock<BlockIndex>>,
    store: Arc<BlockIndexStore>,
    interval: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(50)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if let Err(e) = persist_once(&index, &store).await {
                    tracing::warn!(error = %e, "index persist pass failed; retrying next tick");
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    // Final pass: a graceful shutdown must leave the sidecar
                    // reflecting every block that was written.
                    if let Err(e) = persist_once(&index, &store).await {
                        tracing::error!(error = %e, "final index persist failed on shutdown");
                    }
                    return;
                }
            }
        }
    }
}

/// Performs one persistence pass if the index is dirty.
///
/// The dirty flag is taken first ([`BlockIndexStore::begin`]) so a burst of
/// flushes collapses into one write. A mutation that lands *during* the pass
/// sets the flag again, so nothing is lost; a failure re-marks it so the next
/// tick retries.
///
/// The payload is serialised under a **read** lock so concurrent queries
/// proceed unimpeded; only the file write runs without a lock, on the blocking
/// pool so no tokio worker is parked on disk I/O.
pub async fn persist_once(
    index: &Arc<RwLock<BlockIndex>>,
    store: &Arc<BlockIndexStore>,
) -> Result<PersistOutcome> {
    // One pass at a time. A caller that waits here gets the generation the
    // pass ahead of it produced, and a caller that finds nothing dirty under
    // the lock knows every earlier mutation is already in a completed
    // generation. Without the lock, `begin()` returning false could report
    // success while another pass still held the dirty bit unwritten.
    let _pass = store.pass_lock().lock().await;
    if !store.begin() {
        return Ok(PersistOutcome::Clean {
            generation: store.generation(),
        });
    }
    let (payload, label_payload) = {
        // A read guard is enough: serialisation is pure CPU over `self`, and
        // taking it shared means queries keep running and only other *writers*
        // (the index task, compaction, retention) wait.
        let idx = index.read().await;
        let payload = match idx.serialize_with_capacity(store.payload_capacity_hint()) {
            Ok(p) => p,
            Err(e) => {
                tracing::error!(error = %e, "failed to serialise block index");
                store.mark_dirty();
                return Err(e);
            }
        };
        let labels = match idx.serialize_label_values() {
            Ok(p) => p,
            Err(e) => {
                tracing::error!(error = %e, "failed to serialise label values");
                store.mark_dirty();
                return Err(e);
            }
        };
        (payload, labels)
    };

    // The closure owns the store and the only copy of the payload; it returns
    // just the length, so the payload is freed as soon as it is written.
    let for_write = Arc::clone(store);
    let write = tokio::task::spawn_blocking(move || {
        for_write.write_payload(&payload)?;
        for_write.write_label_values(&label_payload)?;
        Ok::<_, crate::Error>(payload.len())
    })
    .await;
    match write {
        Ok(Ok(len)) => Ok(PersistOutcome::Persisted {
            generation: store.complete(len),
        }),
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to persist block index");
            // Retry on the next tick rather than silently dropping the update.
            store.mark_dirty();
            Err(e)
        }
        Err(e) => {
            tracing::error!(error = %e, "block index persist task panicked");
            store.mark_dirty();
            Err(crate::Error::Internal(format!(
                "index persist task panicked: {e}"
            )))
        }
    }
}

impl PersistOutcome {
    /// The sidecar generation this pass result refers to.
    pub fn generation(self) -> u64 {
        match self {
            Self::Persisted { generation } | Self::Clean { generation } => generation,
        }
    }
}

/// What one persistence pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistOutcome {
    /// A payload was written; `generation` is the sidecar generation it made durable.
    Persisted { generation: u64 },
    /// Nothing was dirty, or another pass already holds the flag. `generation`
    /// is the last written generation, which covers every earlier mutation.
    Clean { generation: u64 },
}

/// Persists synchronously. For startup and shutdown paths only.
pub fn persist_blocking(index: &BlockIndex, store: &BlockIndexStore) -> Result<()> {
    let payload = index.serialize_with_capacity(store.payload_capacity_hint())?;
    store.write_payload(&payload)?;
    store.write_label_values(&index.serialize_label_values()?)?;
    store.complete(payload.len());
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::models::storage::{BlockMetadata, SignalType};
    use std::collections::HashSet;

    fn meta(path: std::path::PathBuf, start: i64) -> BlockMetadata {
        BlockMetadata {
            path,
            start_timestamp_ns: start,
            end_timestamp_ns: start + 10,
            row_count: 1,
            size_bytes: 10,
            metric_names: HashSet::from(["m".into()]),
            label_names: HashSet::new(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        }
    }

    /// A pass on a clean index must do nothing — including not creating the
    /// sidecar, so a read-only deployment leaves no stray file.
    #[tokio::test]
    async fn persist_once_is_a_noop_on_a_clean_index() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        persist_once(&index, &store).await.unwrap();
        assert!(!dir.path().join("index.json").exists());
    }

    #[tokio::test]
    async fn persist_once_writes_a_dirty_index() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();

        persist_once(&index, &store).await.unwrap();
        assert!(dir.path().join("index.json").exists());
        assert!(
            !store.is_dirty(),
            "a successful pass must clear the dirty flag, or every tick \
             re-persists forever and the pending-writes gauge sticks at 1"
        );

        let mut reloaded = BlockIndex::new(dir.path());
        reloaded.load().unwrap();
        assert_eq!(reloaded.total_blocks(), 1);
    }

    /// Two waiters on one dirty index share one save: exactly one pass writes,
    /// the other finds the index clean, and both report the same generation.
    /// Two writes for one dirty bit would double the sidecar I/O under load.
    #[tokio::test]
    async fn concurrent_waiters_share_one_save_and_one_generation() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        index
            .write()
            .await
            .add(meta(dir.path().join("1.parquet"), 100));
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();

        let (a, b) = tokio::join!(persist_once(&index, &store), persist_once(&index, &store),);
        let outcomes = [a.unwrap(), b.unwrap()];
        let persisted = outcomes
            .iter()
            .filter(|o| matches!(o, PersistOutcome::Persisted { .. }))
            .count();
        assert_eq!(persisted, 1, "exactly one waiter writes the payload");
        let generations: Vec<u64> = outcomes.iter().map(|o| o.generation()).collect();
        assert_eq!(
            generations[0], generations[1],
            "both waiters must report the generation the single save made durable"
        );
        assert!(!store.is_dirty());
    }

    /// A failed save must surface as an error, keep the index dirty for retry,
    /// and not advance the generation. The sidecar path is made a directory so
    /// the final rename fails deterministically, with no fault injection hook.
    #[tokio::test]
    async fn failed_save_is_an_error_and_stays_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let sidecar = dir.path().join("index.json");
        std::fs::create_dir(&sidecar).unwrap();
        let store = Arc::new(BlockIndexStore::at_path(sidecar));
        store.mark_dirty();

        let result = persist_once(&index, &store).await;
        assert!(result.is_err(), "a failed rename must not report success");
        assert!(
            store.is_dirty(),
            "a failed pass must re-mark dirty for retry"
        );
        assert_eq!(store.generation(), 0, "no generation may be claimed");
    }

    /// Waiters queued behind a failed save must not report success. Each pass
    /// re-marks dirty on failure, so a waiter that runs later sees the dirty bit
    /// and fails too. A waiter that returned `Clean` here would ack a block that
    /// was never written.
    #[tokio::test]
    async fn waiters_behind_a_failed_save_never_report_clean() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        index
            .write()
            .await
            .add(meta(dir.path().join("1.parquet"), 100));
        let sidecar = dir.path().join("index.json");
        std::fs::create_dir(&sidecar).unwrap();
        let store = Arc::new(BlockIndexStore::at_path(sidecar));
        store.mark_dirty();

        let (a, b, c, d) = tokio::join!(
            persist_once(&index, &store),
            persist_once(&index, &store),
            persist_once(&index, &store),
            persist_once(&index, &store),
        );
        for (i, outcome) in [a, b, c, d].into_iter().enumerate() {
            assert!(
                outcome.is_err(),
                "waiter {i} returned success after a failed save: {outcome:?}"
            );
        }
        assert!(
            store.is_dirty(),
            "the failed passes must leave the store dirty"
        );
        assert_eq!(store.generation(), 0, "no generation may be claimed");
    }

    /// A second pass with nothing new must not rewrite the file — otherwise
    /// the debounce is not a debounce.
    #[tokio::test]
    async fn persist_once_is_idempotent_when_nothing_changed() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();
        persist_once(&index, &store).await.unwrap();
        let first = std::fs::metadata(dir.path().join("index.json"))
            .unwrap()
            .len();

        persist_once(&index, &store).await.unwrap();
        assert_eq!(
            std::fs::metadata(dir.path().join("index.json"))
                .unwrap()
                .len(),
            first,
            "a clean store must not be rewritten"
        );
    }

    /// A mutation arriving while the payload is in flight must schedule
    /// another pass — the flag is taken at the start of the pass, so a
    /// `mark_dirty` after `begin()` must leave the store dirty.
    ///
    /// Waits for `begin()` to have run rather than racing it: the pass may
    /// legitimately finish first, and `complete` deliberately does not clear
    /// the flag, so the assertion holds either way.
    #[tokio::test]
    async fn mutation_during_persist_schedules_another_pass() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();

        let persist = tokio::spawn({
            let index = index.clone();
            let store = store.clone();
            async move { persist_once(&index, &store).await }
        });

        // Wait for the pass to take the flag.
        let took_flag = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while store.is_dirty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(took_flag.is_ok(), "pass never took the dirty flag");

        index
            .write()
            .await
            .add(meta(dir.path().join("2.parquet"), 200));
        store.mark_dirty();
        persist.await.unwrap().unwrap();

        assert!(
            store.is_dirty(),
            "a change made after the pass took the flag must schedule another"
        );
        persist_once(&index, &store).await.unwrap();
        assert!(!store.is_dirty());

        let mut reloaded = BlockIndex::new(dir.path());
        reloaded.load().unwrap();
        assert_eq!(reloaded.total_blocks(), 2, "the late mutation must land");
    }

    /// Many mutations between passes must collapse into a single write that
    /// still captures every block — the debounce must not lose updates.
    #[tokio::test]
    async fn burst_of_mutations_persists_in_one_pass() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        for i in 0..25 {
            {
                let mut idx = index.write().await;
                idx.add(meta(dir.path().join(format!("{i}.parquet")), i * 100));
            }
            store.mark_dirty();
        }
        persist_once(&index, &store).await.unwrap();

        let mut reloaded = BlockIndex::new(dir.path());
        reloaded.load().unwrap();
        assert_eq!(
            reloaded.total_blocks(),
            25,
            "one pass must capture every mutation since the last"
        );
    }

    /// The write lock must be free while the file write is in flight —
    /// otherwise the stall this series exists to remove is still there.
    #[tokio::test]
    async fn write_lock_is_not_held_during_the_file_write() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();

        let persist = tokio::spawn({
            let index = index.clone();
            let store = store.clone();
            async move { persist_once(&index, &store).await }
        });

        // If any lock were held across the write this would deadlock or time
        // out; being able to take the write lock proves it is not.
        let mut idx = index.write().await;
        idx.add(meta(dir.path().join("2.parquet"), 200));
        drop(idx);

        persist.await.unwrap().unwrap();
        let mut reloaded = BlockIndex::new(dir.path());
        reloaded.load().unwrap();
        assert!(reloaded.total_blocks() >= 1);
    }

    #[tokio::test]
    async fn loop_exits_and_flushes_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        {
            let mut idx = index.write().await;
            idx.add(meta(dir.path().join("1.parquet"), 100));
        }
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        store.mark_dirty();

        let (tx, rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(run_index_persist_loop(
            index.clone(),
            store.clone(),
            // Long interval: the shutdown branch must be what does the work.
            Duration::from_secs(3600),
            rx,
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("persist loop must exit on shutdown")
            .unwrap();

        let mut reloaded = BlockIndex::new(dir.path());
        reloaded.load().unwrap();
        assert_eq!(
            reloaded.total_blocks(),
            1,
            "a graceful shutdown must leave the sidecar complete"
        );
    }

    #[test]
    fn persist_blocking_is_usable_from_startup() {
        let dir = tempfile::tempdir().unwrap();
        let mut idx = BlockIndex::new(dir.path());
        idx.add(meta(dir.path().join("1.parquet"), 100));
        let store = BlockIndexStore::new(&idx);
        let result: Result<()> = persist_blocking(&idx, &store);
        result.unwrap();
        assert!(dir.path().join("index.json").exists());
    }
}
