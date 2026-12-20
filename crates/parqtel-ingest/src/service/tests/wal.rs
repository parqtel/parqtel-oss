//! Write-ahead log: recovery and commit ordering.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

/// Number of WAL-written Parquet blocks in a data dir.
fn wal_files(data_dir: &std::path::Path) -> usize {
    std::fs::read_dir(data_dir)
        .map(|d| {
            d.flatten()
                .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                .count()
        })
        .unwrap_or(0)
}

/// The WAL must not be committed until the sidecar holding the block is
/// durable.
///
/// A flush that commits the WAL right after publishing the metadata, while
/// the sidecar is written up to two seconds later by a debounce, opens a
/// crash window that leaves a block on disk, absent from the sidecar and
/// already marked recovered — so nothing replays it and no query finds it.
///
/// A deliberately slow index task stands in for a slow sidecar write: the
/// commit must not have happened while it was still blocked.
#[tokio::test]
async fn test_wal_commit_waits_for_the_sidecar_to_be_durable() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();

    // Read the commit point at the moment the index task is released, before
    // the flush can possibly commit: it must still be START.
    let commit_when_released = Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
    let index_task = tokio::spawn({
        let commit_when_released = commit_when_released.clone();
        let data_dir = data_dir.clone();
        async move {
            while let Some(pending) = rx.recv().await {
                // Stand in for a slow sidecar write.
                tokio::time::sleep(Duration::from_millis(300)).await;
                commit_when_released.store(
                    parqtel_core::wal::read_commit(&data_dir, "metrics").0,
                    std::sync::atomic::Ordering::SeqCst,
                );
                if let Some(ack) = pending.durable {
                    let _ = ack.send(IndexReceipt::Durable {
                        generation: 1,
                        path: pending.meta.path.clone(),
                        wal_range: pending.meta.wal_range,
                    });
                }
            }
        }
    });

    let svc = IngestionService::with_shards(
        config,
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.ingest_metrics(vec![metric_named("ord", 1)])
        .await
        .unwrap();
    svc.shutdown().await.unwrap();
    index_task.abort();

    assert_eq!(
        commit_when_released.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the WAL was committed before the sidecar was durable"
    );
    assert_ne!(
        parqtel_core::wal::read_commit(&data_dir, "metrics").0,
        0,
        "once the index releases the flush, the WAL must be committed"
    );
}

/// A block may only commit once every earlier block is durable, whatever
/// order the concurrent encodes happen to finish in.
#[test]
fn test_wal_commit_never_passes_an_unfinished_flush() {
    let mut f = FlushOrder::default();
    let (a, b, c) = (f.begin(), f.begin(), f.begin());
    // The latest block finishes first: nothing may be committed.
    assert_eq!(f.wal_complete(c, WalPosition(30), None).map(|r| r.0), None);
    // The middle one next: still blocked on the first.
    assert_eq!(f.wal_complete(b, WalPosition(20), None).map(|r| r.0), None);
    // The first completing releases all three, up to the highest position.
    assert_eq!(
        f.wal_complete(a, WalPosition(10), None).map(|r| r.0),
        Some(WalPosition(30))
    );
    // And the frontier keeps going for later flushes.
    let d = f.begin();
    assert_eq!(
        f.wal_complete(d, WalPosition(40), None).map(|r| r.0),
        Some(WalPosition(40))
    );
}

/// A later flush whose receipt arrives first must not release its WAL position
/// while an earlier flush is still unfinished. This is the B-before-A barrier.
#[test]
fn test_barrier_later_receipt_first_waits_for_the_earlier_flush() {
    let mut f = FlushOrder::default();
    let (a, b) = (f.begin(), f.begin());
    // B's receipt lands first: nothing is releasable yet.
    assert_eq!(f.wal_complete(b, WalPosition(20), None).map(|r| r.0), None);
    // A lands: both release, up to B's position, in order.
    assert_eq!(
        f.wal_complete(a, WalPosition(10), None).map(|r| r.0),
        Some(WalPosition(20))
    );
}

/// A flush that never reports (a failed or dropped receipt) holds every later
/// commit back. Replay must recover its rows and the later flushes' rows.
#[test]
fn test_barrier_unreported_flush_blocks_all_later_commits() {
    let mut f = FlushOrder::default();
    let (_failed, ok) = (f.begin(), f.begin());
    // The later flush is durable but the earlier one never reports.
    assert_eq!(f.wal_complete(ok, WalPosition(30), None).map(|r| r.0), None);
    // More flushes finishing afterwards still cannot pass the unreported one.
    let later = f.begin();
    assert_eq!(
        f.wal_complete(later, WalPosition(40), None).map(|r| r.0),
        None
    );
}

/// A `Failed` receipt must not commit the WAL. The rows stay in the WAL and a
/// replay recovers them; committing here would lose them.
#[tokio::test]
async fn test_barrier_failed_receipt_leaves_the_wal_uncommitted() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // An index that reports every save as failed.
    let index = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            if let Some(ack) = pending.durable {
                let _ = ack.send(IndexReceipt::Failed {
                    path: pending.meta.path.clone(),
                    reason: "injected save failure".into(),
                });
            }
        }
    });
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.ingest_metrics(vec![metric_named("failed", 1)])
        .await
        .unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        WalPosition::START,
        "a failed index save must not commit the WAL"
    );
    let mut replayed = 0;
    parqtel_core::wal::replay::<Metric, _>(&data_dir, "metrics", WalPosition::START, |_| {
        replayed += 1
    })
    .unwrap();
    assert_eq!(replayed, 1, "the row stays in the WAL for recovery");
}

/// An index that never answers is a timeout: an unknown outcome. The WAL must
/// stay uncommitted so the rows replay. The paused clock makes the bounded wait
/// elapse instantly, so the test does not sleep for the real 30 seconds.
#[tokio::test]
async fn test_barrier_timeout_leaves_the_wal_uncommitted() {
    tokio::time::pause();
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // Hold every receipt open and never answer: the flush waits until timeout.
    let index = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(pending) = rx.recv().await {
            held.push(pending);
        }
    });
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.ingest_metrics(vec![metric_named("timed_out", 1)])
        .await
        .unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        WalPosition::START,
        "a timed-out receipt is unknown and must not commit the WAL"
    );
    let mut replayed = 0;
    parqtel_core::wal::replay::<Metric, _>(&data_dir, "metrics", WalPosition::START, |_| {
        replayed += 1
    })
    .unwrap();
    assert_eq!(replayed, 1, "the row stays replayable after a timeout");
}

/// The index is durable, but the checkpoint write fails. The rows are already in
/// a durable block; the WAL keeps them as a replayable tail. Nothing is lost:
/// the commit point stays at START and no covered segment is removed.
#[tokio::test]
async fn test_barrier_checkpoint_write_failure_keeps_the_wal_tail() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let wal_dir = parqtel_core::wal::signal_dir(&data_dir, "metrics");
    let config = || BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let open_wal = || {
        WalWriter::open_with_segment_limit(
            &data_dir,
            "metrics",
            WalSyncMode::Always,
            Duration::from_millis(0),
            64 * 1024 * 1024,
        )
        .unwrap()
    };
    let blocks_on_disk = || {
        std::fs::read_dir(&data_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
            .count()
    };

    // Phase 1: the checkpoint write is blocked. `write_commit` cannot create
    // `commit.tmp` while a directory sits there, so the flush fails at the
    // commit. `shutdown` drains the flush worker before it returns.
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let index = spawn_index_task(rx);
    let svc = IngestionService::with_shards(config(), tx, 1, Some(open_wal()));
    svc.start_flush_worker(1);
    std::fs::create_dir_all(wal_dir.join("commit.tmp")).unwrap();
    svc.ingest_metrics(vec![metric_named("first", 1)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.shutdown().await.unwrap();
    index.abort();
    assert!(
        blocks_on_disk() > 0,
        "the flush must have written its block; otherwise the commit was never reached"
    );
    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        WalPosition::START,
        "the blocked checkpoint write must leave the commit point unmoved"
    );
    let mut replayed = 0;
    parqtel_core::wal::replay::<Metric, _>(&data_dir, "metrics", WalPosition::START, |_| {
        replayed += 1
    })
    .unwrap();
    assert_eq!(
        replayed, 1,
        "the failed commit leaves the first row in the WAL"
    );

    // Phase 2: a fresh service over the same WAL, with the blocker cleared. This
    // does not replay: it ingests one new row and flushes it. It checks only
    // that a later successful commit advances past the failed one. Replay of the
    // uncovered first frame is covered by the server recovery tests.
    std::fs::remove_dir(wal_dir.join("commit.tmp")).unwrap();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let index = spawn_index_task(rx);
    let svc = IngestionService::with_shards(config(), tx, 1, Some(open_wal()));
    svc.start_flush_worker(1);
    svc.ingest_metrics(vec![metric_named("second", 2)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.shutdown().await.unwrap();
    index.abort();
    let after = parqtel_core::wal::read_commit(&data_dir, "metrics");
    assert!(
        after > WalPosition::START,
        "a later successful commit must advance past the failed one, got {after:?}"
    );
}

/// A failed checkpoint after a successful one must hold the commit at the last
/// good value, not drop it to START, and a later success must move past it.
/// Flush 1 commits c1. The checkpoint is then blocked and flush 2 fails. The
/// commit must stay at c1. After the block clears, flush 3 must advance past c1.
#[tokio::test]
async fn test_barrier_failed_checkpoint_holds_the_last_good_commit() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let wal_dir = parqtel_core::wal::signal_dir(&data_dir, "metrics");
    let config = || BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let open_wal = || {
        WalWriter::open_with_segment_limit(
            &data_dir,
            "metrics",
            WalSyncMode::Always,
            Duration::from_millis(0),
            64 * 1024 * 1024,
        )
        .unwrap()
    };
    // Each phase is its own service over the same WAL, and `shutdown` drains
    // its flush worker, so every commit attempt has finished before the check.
    // This avoids racing a detached flush.
    let run_phase = |rows: Vec<Metric>| {
        let config = config();
        let open_wal = open_wal();
        async move {
            let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
            let index = spawn_index_task(rx);
            let svc = IngestionService::with_shards(config, tx, 1, Some(open_wal));
            svc.start_flush_worker(1);
            svc.ingest_metrics(rows).await.unwrap();
            svc.schedule_flush_for_test().await.unwrap();
            svc.shutdown().await.unwrap();
            index.abort();
        }
    };

    // Phase 1: a successful flush commits a nonzero c1.
    run_phase(vec![metric_named("one", 1)]).await;
    let c1 = parqtel_core::wal::read_commit(&data_dir, "metrics");
    assert!(c1 > WalPosition::START, "phase 1 must commit a nonzero c1");

    // Phase 2: the checkpoint is blocked. The flush fails at the commit, so the
    // commit point must hold at c1, not drop to START.
    std::fs::create_dir_all(wal_dir.join("commit.tmp")).unwrap();
    run_phase(vec![metric_named("two", 2)]).await;
    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        c1,
        "a failed checkpoint must hold the last good commit, not drop to START"
    );

    // Phase 3: the blocker clears. The next flush must advance past c1.
    std::fs::remove_dir(wal_dir.join("commit.tmp")).unwrap();
    run_phase(vec![metric_named("three", 3)]).await;
    assert!(
        parqtel_core::wal::read_commit(&data_dir, "metrics") > c1,
        "a later successful commit must advance past c1"
    );
}

/// The timer and an explicit flush each produce a block and a receipt. Both
/// receipts must land, each block covers its own WAL span, and the spans do not
/// overlap, so no row is indexed twice or lost. This is the timer-versus-explicit
/// receipt gate from the plan.
#[tokio::test]
async fn test_barrier_timer_and_explicit_receipts_cover_each_row_once() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // Records each block's WAL span, acking Durable as the real index does.
    let spans = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&spans);
    let index = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            recorded.lock().unwrap().push(pending.meta.wal_range);
            if let Some(ack) = pending.durable {
                let _ = ack.send(IndexReceipt::Durable {
                    generation: 1,
                    path: pending.meta.path.clone(),
                    wal_range: pending.meta.wal_range,
                });
            }
        }
    });
    // A zero block duration makes `check_and_flush` fire on every call: a real
    // timer path, with no sleep.
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 0,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.start_flush_worker(2);
    svc.ingest_metrics(vec![metric_named("timer", 1)])
        .await
        .unwrap();
    assert!(
        svc.check_and_flush().await.unwrap(),
        "the timer must fire, or the test proves nothing about it"
    );
    svc.ingest_metrics(vec![metric_named("explicit", 2)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    let spans: Vec<(u64, u64)> = spans
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.expect("every WAL-backed block carries its span"))
        .collect();
    assert_eq!(spans.len(), 2, "one block per flush, got {spans:?}");
    let (a, b) = (spans[0], spans[1]);
    assert!(
        a.1 <= b.0 || b.1 <= a.0,
        "the two blocks' WAL spans must not overlap: {a:?} {b:?}"
    );
    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics").0,
        a.1.max(b.1),
        "the commit covers both receipts' spans"
    );
}

/// A later successful flush must not commit past an earlier failed range. Flush
/// A's index save fails, flush B's succeeds. B's receipt arrives after A's, so
/// the commit must hold at A's start: the WAL behind the failed block stays
/// replayable. The commit is checked after `shutdown` drains both flushes.
#[tokio::test]
async fn test_barrier_success_cannot_cross_a_failed_range() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // The block that starts at WAL offset 0 is refused; the rest are durable.
    // The refusal keys on the span, not on arrival order: the two encodes run
    // concurrently, so the order in which the index sees them varies by run.
    let index = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            let span = pending.meta.wal_range.expect("WAL-backed block");
            if let Some(ack) = pending.durable {
                let receipt = if span.0 == 0 {
                    IndexReceipt::Failed {
                        path: pending.meta.path.clone(),
                        reason: "injected: the earlier block's save fails".into(),
                    }
                } else {
                    IndexReceipt::Durable {
                        generation: 1,
                        path: pending.meta.path.clone(),
                        wal_range: pending.meta.wal_range,
                    }
                };
                let _ = ack.send(receipt);
            }
        }
    });
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.start_flush_worker(2);
    svc.ingest_metrics(vec![metric_named("a", 1)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.ingest_metrics(vec![metric_named("b", 2)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    // The span starting at 0 was refused, so the commit must not reach past
    // its start: the WAL it covers must stay replayable.
    let commit = parqtel_core::wal::read_commit(&data_dir, "metrics");
    assert_eq!(
        commit,
        WalPosition::START,
        "the commit {commit:?} must not pass the refused block starting at 0"
    );
}

#[tokio::test]
async fn test_barrier_later_refusal_commits_up_to_the_refused_start() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // The block that starts at WAL offset 0 is refused; the rest are durable.
    // The refusal keys on the span, not on arrival order: the two encodes run
    // concurrently, so the order in which the index sees them varies by run.
    let durable_end = Arc::new(std::sync::Mutex::new(None::<u64>));
    let recorded = Arc::clone(&durable_end);
    let index = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            let span = pending.meta.wal_range.expect("WAL-backed block");
            if let Some(ack) = pending.durable {
                let receipt = if span.0 > 0 {
                    IndexReceipt::Failed {
                        path: pending.meta.path.clone(),
                        reason: "injected: the earlier block's save fails".into(),
                    }
                } else {
                    *recorded.lock().unwrap() = Some(span.1);
                    IndexReceipt::Durable {
                        generation: 1,
                        path: pending.meta.path.clone(),
                        wal_range: pending.meta.wal_range,
                    }
                };
                let _ = ack.send(receipt);
            }
        }
    });
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.start_flush_worker(2);
    svc.ingest_metrics(vec![metric_named("a", 1)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.ingest_metrics(vec![metric_named("b", 2)])
        .await
        .unwrap();
    svc.schedule_flush_for_test().await.unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    // The block starting at 0 is durable and the later one is refused. The
    // commit must advance to the first block's end, and no further.
    let expected = durable_end
        .lock()
        .unwrap()
        .expect("the block starting at 0 must have been acked durable");
    let commit = parqtel_core::wal::read_commit(&data_dir, "metrics");
    assert_eq!(
        commit,
        WalPosition(expected),
        "the commit must stop at the end of the durable first block"
    );
}

/// Positive control for the negative barrier tests: the same fixture with a
/// durable receipt must commit the WAL. Without this, a harness that never
/// finishes a flush would pass every "must not commit" test.
#[tokio::test]
async fn test_barrier_durable_receipt_commits_the_wal() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let index = spawn_index_task(rx);
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.ingest_metrics(vec![metric_named("durable", 1)])
        .await
        .unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    assert_ne!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        WalPosition::START,
        "a durable receipt must commit the WAL; the harness must complete the flush"
    );
}

/// A closed receipt (the index task dropped the sender) must not commit either.
#[tokio::test]
async fn test_barrier_closed_receipt_leaves_the_wal_uncommitted() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    // Drop every receipt without answering.
    let index = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            drop(pending.durable);
        }
    });
    let svc = IngestionService::with_shards(
        BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );
    svc.ingest_metrics(vec![metric_named("closed", 1)])
        .await
        .unwrap();
    svc.shutdown().await.unwrap();
    index.abort();

    assert_eq!(
        parqtel_core::wal::read_commit(&data_dir, "metrics"),
        WalPosition::START,
        "a closed receipt is an unknown outcome and must not commit"
    );
}

/// Logs: one WAL write per request still replays record by record, and the
/// commit point leaves nothing to replay after a clean flush.
#[tokio::test]
async fn test_log_batch_wal_append_replays_each_record() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let svc = LogIngestionService::with_wal(
        LogBlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 100_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(
            WalWriter::open(
                &data_dir,
                "logs",
                WalSyncMode::Always,
                Duration::from_millis(0),
            )
            .unwrap(),
        ),
    );
    svc.ingest_logs((0..7).map(|i| log_at(i + 1, &format!("m{i}"))).collect())
        .await
        .unwrap();
    svc.ingest_logs(vec![log_at(50, "tail")]).await.unwrap();

    // Nothing flushed yet: a crash here replays all eight, in order.
    let mut bodies = Vec::new();
    let stats = parqtel_core::wal::replay::<parqtel_core::LogRecord, _>(
        &data_dir,
        "logs",
        parqtel_core::wal::read_commit(&data_dir, "logs"),
        |l| bodies.push(l.body),
    )
    .unwrap();
    assert_eq!(stats.records, 8);
    assert_eq!(bodies[0], "m0");
    assert_eq!(bodies[6], "m6");
    assert_eq!(bodies[7], "tail");

    // After a clean shutdown the block covers them, so nothing replays.
    svc.shutdown().await.unwrap();
    let mut replayed = 0;
    parqtel_core::wal::replay::<parqtel_core::LogRecord, _>(
        &data_dir,
        "logs",
        parqtel_core::wal::read_commit(&data_dir, "logs"),
        |_| replayed += 1,
    )
    .unwrap();
    assert_eq!(replayed, 0, "a durable block must commit its WAL range");
}

/// A crash between a block becoming durable and its WAL commit leaves the
/// rows in both. The block says which WAL span it covers (in its footer, so
/// even an un-indexed block does), and startup advances the commit over it.
#[tokio::test]
async fn test_block_on_disk_without_a_wal_commit_is_not_replayed() {
    for signal in ["metrics", "logs", "traces"] {
        let dir = tempdir().unwrap();
        let data_dir = if signal == "logs" {
            dir.path().join("logs")
        } else {
            dir.path().to_path_buf()
        };
        std::fs::create_dir_all(&data_dir).unwrap();
        let wal = || {
            WalWriter::open(
                &data_dir,
                signal,
                WalSyncMode::Always,
                Duration::from_millis(0),
            )
            .unwrap()
        };
        let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
        let _index = spawn_index_task(rx);
        let sig = match signal {
            "metrics" => SignalType::Metrics,
            "logs" => SignalType::Logs,
            _ => SignalType::Traces,
        };
        match signal {
            "metrics" => {
                let cfg = BlockConfig {
                    data_dir: data_dir.clone(),
                    max_rows_per_block: 10_000,
                    block_duration_secs: 3600,
                    ..Default::default()
                };
                let svc = IngestionService::with_shards(cfg, tx, 2, Some(wal()));
                for i in 0..4 {
                    svc.ingest_metrics(vec![metric_named(&format!("m{i}"), i + 1)])
                        .await
                        .unwrap();
                }
                svc.shutdown().await.unwrap();
            }
            "logs" => {
                let cfg = LogBlockConfig {
                    data_dir: data_dir.clone(),
                    max_rows_per_block: 10_000,
                    block_duration_secs: 3600,
                    ..Default::default()
                };
                let svc = LogIngestionService::with_wal(cfg, tx, Some(wal()));
                svc.ingest_logs((0..4).map(|i| log_at(i + 1, "x")).collect())
                    .await
                    .unwrap();
                svc.shutdown().await.unwrap();
            }
            _ => {
                let cfg = BlockConfig {
                    data_dir: data_dir.clone(),
                    max_rows_per_block: 10_000,
                    block_duration_secs: 3600,
                    ..Default::default()
                };
                let svc = TraceIngestionService::with_wal(cfg, tx, Some(wal()));
                svc.ingest_spans((1..=4).map(test_span).collect())
                    .await
                    .unwrap();
                svc.shutdown().await.unwrap();
            }
        }

        // Die before the commit: rewind it, as if the process never wrote it.
        parqtel_core::wal::commit_position(&data_dir, signal, WalPosition::START).unwrap();
        let replay_count = || {
            let mut n = 0;
            parqtel_core::wal::replay::<serde_json::Value, _>(
                &data_dir,
                signal,
                parqtel_core::wal::read_commit(&data_dir, signal),
                |_| n += 1,
            )
            .unwrap();
            n
        };
        assert!(replay_count() > 0, "{signal}: the rewound WAL must replay");

        // A restart: the index has never heard of the block, so reconcile
        // adopts it from the directory - footer and all.
        let mut index = parqtel_core::storage::BlockIndex::new(&data_dir);
        parqtel_core::storage::reconcile(&mut index, sig).unwrap();
        assert_eq!(index.blocks.len(), 1, "{signal}: one block adopted");
        assert!(
            index.blocks[0].wal_range.is_some(),
            "{signal}: the adopted block must report its WAL span"
        );
        parqtel_core::storage::advance_wal_commit(&data_dir, signal, &index);
        assert_eq!(
            replay_count(),
            0,
            "{signal}: rows already in a block must not be replayed"
        );
    }
}

/// A flush that never completes (it failed) holds back every later commit,
/// so replay still recovers its rows.
#[test]
fn test_wal_commit_holds_back_behind_a_failed_flush() {
    let mut f = FlushOrder::default();
    let (_failed, ok1, ok2) = (f.begin(), f.begin(), f.begin());
    assert_eq!(
        f.wal_complete(ok1, WalPosition(20), None).map(|r| r.0),
        None
    );
    assert_eq!(
        f.wal_complete(ok2, WalPosition(30), None).map(|r| r.0),
        None
    );
}

/// The service must still work with no contention sink attached, so an
/// embedder that does not build telemetry pays nothing.
/// The property the WAL exists for: a crash must lose nothing that was
/// acknowledged, and must not duplicate anything that was already
/// flushed.
///
/// Simulated by dropping the service without flushing (a crash) and then
/// replaying into a fresh one, which is exactly what startup does.
#[tokio::test]
async fn test_wal_recovers_acknowledged_but_unflushed_points() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000, // nothing flushes on the cap
        block_duration_secs: 3600,  // nor on the timer
        ..Default::default()
    };

    // First "process": accept points, acknowledge, then crash.
    {
        let (tx, rx) = mpsc::unbounded_channel();
        let _index = spawn_index_task(rx);
        let svc = IngestionService::with_shards(
            config.clone(),
            tx,
            2,
            Some(
                WalWriter::open_with_segment_limit(
                    &data_dir,
                    "metrics",
                    WalSyncMode::Always,
                    Duration::from_millis(0),
                    64 * 1024 * 1024,
                )
                .unwrap(),
            ),
        );
        for i in 0..5i64 {
            let n = svc
                .ingest_metrics(vec![metric_named(&format!("m{i}"), i)])
                .await
                .unwrap();
            assert_eq!(n, 1, "the request must be acknowledged");
        }
        // Dropped without shutdown(): no flush, no commit.
    }

    // The WAL must hold the acknowledged points.
    let commit = parqtel_core::wal::read_commit(&data_dir, "metrics");
    let mut recovered = Vec::new();
    // One record per metric: the rotator appends while it holds the shard
    // lock so WAL order and writer order are the same total order.
    let stats =
        parqtel_core::wal::replay::<Metric, _>(&data_dir, "metrics", commit, |m| recovered.push(m))
            .unwrap();
    for e in std::fs::read_dir(dir.path().join("wal").join("metrics"))
        .unwrap()
        .flatten()
    {
        eprintln!(
            "  file {:?} size {:?}",
            e.path(),
            e.metadata().map(|m| m.len())
        );
    }
    assert_eq!(stats.records, 5, "every acknowledged batch must replay");
    assert_eq!(stats.skipped, 0);
    let names: Vec<String> = recovered.iter().map(|m| m.name.clone()).collect();
    assert_eq!(names, vec!["m0", "m1", "m2", "m3", "m4"]);
}

/// After a successful flush the WAL must be committed, so a replay finds
/// nothing to redo. Without this every restart would re-ingest every block
/// ever written.
#[tokio::test]
async fn test_wal_is_committed_once_the_block_is_durable() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let _index = spawn_index_task(rx);
    let svc = IngestionService::with_shards(
        config.clone(),
        tx,
        2,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    );

    for i in 0..4i64 {
        svc.ingest_metrics(vec![metric_named(&format!("m{i}"), i)])
            .await
            .unwrap();
    }
    svc.shutdown().await.unwrap();
    // The index task consumed the metadata, so the durable proof is that
    // the WAL is committed: the block is on disk and covered.
    assert!(
        wal_files(&data_dir) >= 1,
        "the flush must have written a block"
    );

    let commit = parqtel_core::wal::read_commit(&data_dir, "metrics");
    let mut seen = 0u64;
    let stats = parqtel_core::wal::replay::<Metric, _>(&data_dir, "metrics", commit, |_| seen += 1)
        .unwrap();
    assert_eq!(seen, 0, "flushed rows must not be replayed");
    assert!(stats.records == 0);
    assert!(stats.skipped > 0, "they must be counted as skipped");
}

/// Logs and traces get the same crash-recovery contract as metrics: a
/// process death must lose nothing acknowledged, and a graceful flush must
/// commit the WAL so a restart does not re-ingest it.
#[tokio::test]
async fn test_log_and_trace_wal_recover_and_commit() {
    for signal in ["logs", "traces"] {
        let dir = tempdir().unwrap();
        // Logs live in their own data dir; trace blocks share the metrics
        // one, because TraceWriter is built from config.storage.
        let data_dir = if signal == "logs" {
            dir.path().join("logs")
        } else {
            dir.path().to_path_buf()
        };
        std::fs::create_dir_all(&data_dir).unwrap();
        // Each service owns the WAL of its own signal.
        let open = || {
            WalWriter::open_with_segment_limit(
                &data_dir,
                signal,
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap()
        };
        let log_config = LogBlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        };
        let block_config = BlockConfig {
            data_dir: data_dir.clone(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        };
        let log_at = |ts: i64, body: &str| {
            parqtel_core::LogRecord::new(
                ts,
                ts,
                9,
                "INFO".into(),
                body.into(),
                parqtel_core::LabelSet::default(),
                parqtel_core::LabelSet::default(),
                [0u8; 16],
                [0u8; 8],
                0,
                "".into(),
                "".into(),
            )
        };
        let span_at = |i: i64| {
            let mut sp = test_span(i);
            sp.start_time_ns = i;
            sp.end_time_ns = i + 99;
            sp
        };

        // Crash: accept, acknowledge, drop without flushing.
        {
            let (tx, rx) = mpsc::unbounded_channel();
            let _index = spawn_index_task(rx);
            if signal == "logs" {
                let svc = LogIngestionService::with_wal(log_config.clone(), tx, Some(open()));
                for i in 0..3i64 {
                    let l = log_at(i + 1, &format!("log-{i}"));
                    assert_eq!(svc.ingest_logs(vec![l]).await.unwrap(), 1);
                }
            } else {
                let svc = TraceIngestionService::with_wal(block_config.clone(), tx, Some(open()));
                for i in 0..3i64 {
                    assert_eq!(svc.ingest_spans(vec![span_at(i + 1)]).await.unwrap(), 1);
                }
            }
        }

        let commit = parqtel_core::wal::read_commit(&data_dir, signal);
        if signal == "logs" {
            let mut recovered = Vec::new();
            let stats = parqtel_core::wal::replay::<parqtel_core::LogRecord, _>(
                &data_dir,
                signal,
                commit,
                |r| recovered.push(r),
            )
            .unwrap();
            assert_eq!(stats.records, 3, "logs: every acknowledged log must replay");
            assert_eq!(
                recovered.iter().map(|l| l.body.clone()).collect::<Vec<_>>(),
                vec!["log-0", "log-1", "log-2"]
            );
        } else {
            let mut recovered = Vec::new();
            let stats = parqtel_core::wal::replay::<parqtel_core::Span, _>(
                &data_dir,
                signal,
                commit,
                |r| recovered.push(r),
            )
            .unwrap();
            assert_eq!(
                stats.records, 3,
                "traces: every acknowledged span must replay"
            );
            assert_eq!(recovered.len(), 3);
        }

        // Graceful flush commits, so a second replay finds nothing.
        let (tx, rx) = mpsc::unbounded_channel();
        let _index = spawn_index_task(rx);
        // Ingest again so the writer is non-empty and `shutdown` really
        // flushes - an empty writer short-circuits before the commit, which
        // would leave the earlier records uncommitted and make this phase
        // assert the wrong thing.
        if signal == "logs" {
            let svc = LogIngestionService::with_wal(log_config.clone(), tx, Some(open()));
            svc.ingest_logs(vec![log_at(99, "log-flushed")])
                .await
                .unwrap();
            svc.shutdown().await.unwrap();
        } else {
            let svc = TraceIngestionService::with_wal(block_config.clone(), tx, Some(open()));
            svc.ingest_spans(vec![span_at(99)]).await.unwrap();
            svc.shutdown().await.unwrap();
        }

        let commit = parqtel_core::wal::read_commit(&data_dir, signal);
        let after =
            parqtel_core::wal::replay::<serde_json::Value, _>(&data_dir, signal, commit, |_| {})
                .unwrap();
        assert_eq!(
            after.records, 0,
            "{signal}: flushed rows must not be replayed again"
        );
    }
}

/// Every committed metrics block is registered in the forward ledger exactly once,
/// with a contiguous sequence, and nothing else is registered.
///
/// Four separate flushes produce four blocks. Each block's ledger key is the UUID in its
/// filename, so the check is that the ledger's keys equal the blocks on disk.
#[tokio::test]
async fn test_each_committed_block_is_registered_once_with_contiguous_sequences() {
    use parqtel_core::storage::forward_ledger::{ForwardLedger, ForwardState};

    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    let index_task = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            if let Some(ack) = pending.durable {
                let _ = ack.send(IndexReceipt::Durable {
                    generation: 1,
                    path: pending.meta.path.clone(),
                    wal_range: pending.meta.wal_range,
                });
            }
        }
    });

    let ledger_path = data_dir.join("forward").join("metrics").join("ledger");
    let svc = IngestionService::with_shards(
        config,
        tx,
        1,
        Some(
            WalWriter::open_with_segment_limit(
                &data_dir,
                "metrics",
                WalSyncMode::Always,
                Duration::from_millis(0),
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
    )
    .with_forward_ledger(ForwardLedger::open(&ledger_path).unwrap());

    for i in 0..4 {
        svc.ingest_metrics(vec![metric_named(&format!("m{i}"), 1)])
            .await
            .unwrap();
        svc.shutdown().await.unwrap();
    }
    index_task.abort();

    let mut on_disk: Vec<String> = std::fs::read_dir(&data_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .filter_map(|p| {
            p.file_stem()?
                .to_str()?
                .rsplit('_')
                .next()
                .map(str::to_string)
        })
        .collect();
    on_disk.sort();
    assert_eq!(on_disk.len(), 4, "expected one block per flush");

    let ledger = ForwardLedger::open(&ledger_path).unwrap();
    let mut seen: Vec<_> = ledger.unacked().into_iter().collect();
    seen.sort_by_key(|r| r.batch_seq);
    let keys: Vec<String> = seen.iter().map(|r| r.block_key.clone()).collect();
    let mut sorted_keys = keys.clone();
    sorted_keys.sort();
    assert_eq!(
        sorted_keys, on_disk,
        "ledger keys must equal committed blocks"
    );
    let seqs: Vec<u64> = seen.iter().map(|r| r.batch_seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4], "sequences must be contiguous");
    assert!(seen.iter().all(|r| r.state == ForwardState::Pending));
}

/// Keys follow the commit point, not the flush that happens to advance it.
///
/// Flushes finish out of order: the latest first, then the middle one, then the first, which
/// releases all three. Every key must come back exactly once, in seq order, with the commit
/// that covers it. A failed commit keeps its keys for the next one. The next commit must
/// return them again, plus anything newer, so no block is forgotten.
#[test]
fn test_registration_keys_follow_the_commit_point_through_out_of_order_and_failed_commits() {
    let key = |s: &str| Some(s.to_string());
    let mut f = FlushOrder::default();
    let (a, b, c) = (f.begin(), f.begin(), f.begin());

    // The latest finishes first: nothing releases, nothing is registered.
    assert_eq!(f.wal_complete(c, WalPosition(30), key("kc")), None);
    // The middle one: still blocked on the first.
    assert_eq!(f.wal_complete(b, WalPosition(20), key("kb")), None);
    // The first releases all three, in seq order, under the highest position.
    let (pos, keys) = f.wal_complete(a, WalPosition(10), key("ka")).unwrap();
    assert_eq!(pos, WalPosition(30));
    assert_eq!(keys, vec!["ka", "kb", "kc"]);
    // The commit fails: nothing has been confirmed yet, so the keys must stay pending.
    // (The job does not call `wal_committed` on failure.)

    // The next flush releases, and its commit succeeds: the earlier keys ride with it.
    let d = f.begin();
    let (pos, keys) = f.wal_complete(d, WalPosition(40), key("kd")).unwrap();
    assert_eq!(pos, WalPosition(40));
    assert_eq!(keys, vec!["ka", "kb", "kc", "kd"]);
    f.wal_committed(&keys);

    // Once committed, the next release carries only what is new.
    let e = f.begin();
    let (_, keys) = f.wal_complete(e, WalPosition(50), key("ke")).unwrap();
    assert_eq!(
        keys,
        vec!["ke"],
        "a committed key is never registered twice"
    );
}

/// A flush with no key (never a real L0 block) is released with the commit but adds
/// nothing to the registration list.
#[test]
fn test_registration_skips_a_flush_without_a_block_key() {
    let mut f = FlushOrder::default();
    let (a, b) = (f.begin(), f.begin());
    assert_eq!(
        f.wal_complete(a, WalPosition(10), None),
        Some((WalPosition(10), vec![]))
    );
    let (pos, keys) = f
        .wal_complete(b, WalPosition(20), Some("kb".into()))
        .unwrap();
    assert_eq!(pos, WalPosition(20));
    assert_eq!(keys, vec!["kb"]);
}

/// `wal_committed` removes only the keys its commit covered. A key a later job released
/// while the commit was in flight must stay pending, or its block is never registered.
#[test]
fn test_wal_committed_leaves_keys_released_after_the_commit_started() {
    let key = |s: &str| Some(s.to_string());
    let mut f = FlushOrder::default();
    let (a, b) = (f.begin(), f.begin());
    let (_, first) = f.wal_complete(a, WalPosition(10), key("ka")).unwrap();
    assert_eq!(first, vec!["ka"]);
    // kb is released before the commit for ka reports back.
    let (_, second) = f.wal_complete(b, WalPosition(20), key("kb")).unwrap();
    assert_eq!(
        second,
        vec!["ka", "kb"],
        "ka was never confirmed, so it is still pending"
    );
    // The commit that covered ka succeeds: only ka leaves the pending list.
    f.wal_committed(&first);
    let c = f.begin();
    let (_, third) = f.wal_complete(c, WalPosition(30), key("kc")).unwrap();
    assert_eq!(
        third,
        vec!["kb", "kc"],
        "kb was released after ka's commit began, so it must still be pending"
    );
}

/// Reverse-order completion releases every key in seq order from the first finisher's
/// release, not from the order the flushes finished.
#[test]
fn test_reverse_order_completion_registers_in_seq_order() {
    let key = |s: &str| Some(s.to_string());
    let mut f = FlushOrder::default();
    let (a, b, c) = (f.begin(), f.begin(), f.begin());
    assert_eq!(f.wal_complete(c, WalPosition(30), key("kc")), None);
    assert_eq!(f.wal_complete(b, WalPosition(20), key("kb")), None);
    let (pos, keys) = f.wal_complete(a, WalPosition(10), key("ka")).unwrap();
    assert_eq!(pos, WalPosition(30));
    assert_eq!(keys, vec!["ka", "kb", "kc"]);
}

/// A failed commit keeps its keys pending, and the next successful commit registers
/// them together with its own key. No block is forgotten.
#[test]
fn test_failed_commit_keys_are_registered_by_the_next_successful_commit() {
    let key = |s: &str| Some(s.to_string());
    let mut f = FlushOrder::default();
    let (a, b) = (f.begin(), f.begin());
    // A releases and its commit fails: the job does not call wal_committed.
    let (_, failed) = f.wal_complete(a, WalPosition(10), key("ka")).unwrap();
    assert_eq!(failed, vec!["ka"]);
    // B releases and its commit succeeds: ka rides with it.
    let (pos, keys) = f.wal_complete(b, WalPosition(20), key("kb")).unwrap();
    assert_eq!(pos, WalPosition(20));
    assert_eq!(keys, vec!["ka", "kb"]);
    f.wal_committed(&keys);
    let c = f.begin();
    assert_eq!(
        f.wal_complete(c, WalPosition(30), key("kc")).unwrap().1,
        vec!["kc"],
        "nothing is registered twice"
    );
}
