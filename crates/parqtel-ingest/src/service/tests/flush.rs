//! Background flushes: visibility, ordering and the flush worker.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

/// Number of Parquet block files a data dir holds.
fn block_file_count(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .map(|d| {
            d.flatten()
                .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                .count()
        })
        .unwrap_or(0)
}

/// The hazard the background worker introduces: between a flush being
/// *scheduled* and the block being *durable*, the rows live only in the
/// WAL. Draining the memory buffer during that window would leave them in
/// neither the buffer nor a block, and they would be invisible to queries.
///
/// Driven through the service, which is the path that populates both.
#[tokio::test]
async fn test_background_flush_keeps_rows_visible_throughout() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        max_rows_per_block: 10_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let svc = IngestionService::with_shards(config, tx, 2, None).with_memory_buffer(buffer.clone());
    svc.start_flush_worker(2);

    for i in 0..8i64 {
        svc.ingest_metrics(vec![metric_named(&format!("vis{i}"), i + 1)])
            .await
            .unwrap();
    }
    // Queryable before any flush: the rows are in the buffer.
    assert_eq!(buffer.stats().await.0, 8, "rows must be in the buffer");

    // Schedule a flush. It returns without waiting for the encode.
    svc.schedule_flush_for_test().await.unwrap();

    // Eventually the block is written, and only then is the buffer drained.
    // At no point may the two overlap, or rows would be read twice.
    let mut blocks = 0usize;
    for _ in 0..200 {
        blocks = block_file_count(dir.path()).max(blocks);
        if buffer.stats().await.0 == 0 && blocks > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(blocks > 0, "the worker must write the block");
    assert_eq!(
        buffer.stats().await.0,
        0,
        "the buffer must be drained once the block is durable"
    );
    assert_eq!(blocks, 1, "all 8 rows belong to a single block");
    svc.shutdown().await.unwrap();
}

/// Rows that arrive while a block is being encoded belong to the *next*
/// block. When the encode finishes, only the rows that went into it may leave
/// the memory buffer; draining everything would hide the newer rows from
/// queries until a later block is written.
#[tokio::test]
async fn test_background_flush_keeps_rows_that_arrived_during_the_encode() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        max_rows_per_block: 100_000,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let wal = WalWriter::open(
        dir.path(),
        "metrics",
        WalSyncMode::None,
        Duration::from_secs(1),
    )
    .unwrap();
    let svc =
        IngestionService::with_shards(config, tx, 2, Some(wal)).with_memory_buffer(buffer.clone());
    svc.start_flush_worker(2);

    for i in 0..4i64 {
        svc.ingest_metrics(vec![metric_named(&format!("old{i}"), i + 1)])
            .await
            .unwrap();
    }
    // The swap happens before this returns; the encode finishes later.
    svc.schedule_flush_for_test().await.unwrap();
    for i in 0..3i64 {
        svc.ingest_metrics(vec![metric_named(&format!("new{i}"), 100 + i)])
            .await
            .unwrap();
    }

    for _ in 0..300 {
        if block_file_count(dir.path()) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Give the post-encode drain time to run.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        block_file_count(dir.path()),
        1,
        "the first block was written"
    );
    let mut names = buffer.metric_names().await;
    names.sort();
    assert_eq!(
        names,
        vec!["new0", "new1", "new2"],
        "only the rows that were flushed may leave the buffer"
    );
    svc.shutdown().await.unwrap();
}

/// Logs: a block is written without holding the ingest path, and rows that
/// arrive during the encode stay queryable once it lands; only the block's own
/// rows leave the buffer.
#[tokio::test]
async fn test_log_flush_keeps_rows_that_arrived_during_the_encode() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let svc = LogIngestionService::with_wal(
        LogBlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 100_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(
            WalWriter::open(
                dir.path(),
                "logs",
                WalSyncMode::None,
                Duration::from_secs(1),
            )
            .unwrap(),
        ),
    )
    .with_memory_buffer(buffer.clone());

    svc.ingest_logs((0..5).map(|i| log_at(i + 1, "old")).collect())
        .await
        .unwrap();
    // Starts the flush and returns; the encode runs in the background.
    {
        let mut rotator = svc.rotator.lock().await;
        rotator.start_flush(None).await;
    }
    svc.ingest_logs((0..3).map(|i| log_at(100 + i, "new")).collect())
        .await
        .unwrap();

    // Wait for the block in flight, not for the open one.
    svc.rotator.lock().await.wait_idle().await;

    let left = buffer.scan_logs(0, i64::MAX).await;
    let bodies: Vec<_> = left.iter().map(|l| l.body.clone()).collect();
    assert_eq!(
        bodies,
        vec!["new", "new", "new"],
        "only the flushed rows may leave the buffer"
    );
    assert!(
        block_file_count(dir.path()) >= 1,
        "the first block must be written"
    );
}

/// Spans take the same path as logs.
#[tokio::test]
async fn test_trace_flush_keeps_spans_that_arrived_during_the_encode() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let svc = TraceIngestionService::with_wal(
        BlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 100_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(
            WalWriter::open(
                dir.path(),
                "traces",
                WalSyncMode::None,
                Duration::from_secs(1),
            )
            .unwrap(),
        ),
    )
    .with_memory_buffer(buffer.clone());

    svc.ingest_spans((1..=4).map(test_span).collect())
        .await
        .unwrap();
    {
        let mut rotator = svc.rotator.lock().await;
        rotator.start_flush(None).await;
    }
    svc.ingest_spans((100..103).map(test_span).collect())
        .await
        .unwrap();
    svc.rotator.lock().await.wait_idle().await;

    let left = buffer.scan_spans(0, i64::MAX).await;
    assert_eq!(left.len(), 3, "only the newer spans remain buffered");
    assert!(left.iter().all(|s| s.start_time_ns >= 100));
    assert!(block_file_count(dir.path()) >= 1);
}

/// Buffer drops follow the same order: a later flush finishing first must
/// not remove rows before the earlier block holding the older ones landed.
#[test]
fn test_buffer_drops_are_released_in_flush_order() {
    let mut f = FlushOrder::default();
    let (a, b) = (f.begin(), f.begin());
    assert_eq!(f.drop_complete(b, vec![0, 4]), None);
    // Releasing the earlier flush frees both, merged element-wise.
    assert_eq!(f.drop_complete(a, vec![3, 2]), Some(vec![3, 4]));
    // A failed flush completes with nothing to drop, unblocking the rest.
    let (c, d) = (f.begin(), f.begin());
    assert_eq!(f.drop_complete(d, vec![5, 5]), None);
    assert_eq!(f.drop_complete(c, vec![0, 0]), Some(vec![5, 5]));
}

/// Without a WAL the worker must refuse to start.
///
/// Its contract is "the rows are already logged, so nothing is lost if this
/// process dies before the encode lands". With no WAL that is void, and
/// running it would silently acknowledge unrecoverable data. So the channel
/// stays unset and `flush_locked` takes the synchronous path - still
/// acknowledged only once the block is on disk.
#[tokio::test]
async fn test_flush_worker_refuses_to_start_without_a_wal() {
    let dir = tempdir().unwrap();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let rotator = BlockRotator::with_shards(tiny_metrics_config(dir.path()), tx, 2);
    rotator.start_flush_worker(4);

    assert!(
        rotator.flush_tx.lock().unwrap().is_none(),
        "no worker may be started without a WAL"
    );

    // And a flush is therefore synchronous: the block exists by the time it
    // returns, with no waiting for a background task.
    rotator.push(metric_named("nowal", 1), None).await.unwrap();
    rotator.flush(None).await.unwrap();
    assert!(
        block_file_count(dir.path()) >= 1,
        "the flush must have written its block before returning"
    );
}

/// With a WAL the worker does start, and a flush is scheduled rather than
/// encoded inline.
#[tokio::test]
async fn test_flush_worker_starts_with_a_wal() {
    let dir = tempdir().unwrap();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let wal = WalWriter::open_with_segment_limit(
        dir.path(),
        "metrics",
        WalSyncMode::Always,
        Duration::from_millis(0),
        64 * 1024 * 1024,
    )
    .unwrap();
    let _ = &wal;
    let rotator = BlockRotator::with_shards(tiny_metrics_config(dir.path()), tx, 2).with_wal(wal);
    rotator.start_flush_worker(4);
    assert!(
        rotator.flush_tx.lock().unwrap().is_some(),
        "the worker must start when a WAL is attached"
    );
    rotator.stop_flush_worker().await;
}

#[tokio::test]
async fn test_log_rotator_flush() {
    let dir = tempdir().unwrap();
    let config = LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        max_rows_per_block: 10,
        block_duration_secs: 1,
        ..Default::default()
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut rotator = LogRotator::new(config, tx);

    let log = parqtel_core::LogRecord::new(
        100,
        100,
        9,
        "INFO".into(),
        "test".into(),
        parqtel_core::LabelSet::default(),
        parqtel_core::LabelSet::default(),
        [0u8; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    );
    rotator.push(log, None).await.unwrap();

    rotator.flush(None).await.unwrap();
    let meta = rx.recv().await.unwrap().meta;
    assert_eq!(meta.row_count, 1);
}

/// Capacity is reserved before a shard is swapped, so a stalled index holds the
/// limit instead of the flush escaping it: the next request waits before its
/// rows reach the WAL, and no second encode starts beside the first.
#[tokio::test]
async fn test_a_stalled_index_bounds_flushes_and_delays_the_next_request() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        max_rows_per_block: 4,
        block_duration_secs: 3600,
        ..Default::default()
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    let (index_tx, index_rx) = mpsc::unbounded_channel::<PendingIndex>();
    let index_task = spawn_index_task(index_rx);
    let wal = WalWriter::open_with_segment_limit(
        &data_dir,
        "metrics",
        WalSyncMode::Always,
        Duration::from_millis(0),
        64 * 1024 * 1024,
    )
    .unwrap();
    let svc = IngestionService::with_shards(config, tx, 1, Some(wal));
    svc.start_flush_worker(1);

    // The first push fills the cap; the second crosses it and queues one job.
    svc.ingest_metrics(vec![
        metric_named("a0", 1),
        metric_named("a1", 2),
        metric_named("a2", 3),
        metric_named("a3", 4),
    ])
    .await
    .unwrap();
    svc.ingest_metrics(vec![
        metric_named("b0", 5),
        metric_named("b1", 6),
        metric_named("b2", 7),
        metric_named("b3", 8),
    ])
    .await
    .unwrap();

    let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.meta.row_count, 4);
    let rows_in_wal = || {
        let mut n = 0;
        parqtel_core::wal::replay::<parqtel_core::models::Metric, _>(
            &data_dir,
            "metrics",
            WalPosition::START,
            |_| n += 1,
        )
        .unwrap();
        n
    };
    assert_eq!(rows_in_wal(), 8, "the queued job's rows are in the WAL");
    assert_eq!(block_file_count(&data_dir), 1);

    // The third push cannot proceed: one permit is held by the stalled job.
    let blocked = svc.ingest_metrics(vec![
        metric_named("c0", 9),
        metric_named("c1", 10),
        metric_named("c2", 11),
        metric_named("c3", 12),
    ]);
    tokio::pin!(blocked);
    std::future::poll_fn(|cx| {
        use std::future::Future as _;
        assert!(blocked.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(
        rows_in_wal(),
        8,
        "a request waiting for capacity must not add WAL rows"
    );
    assert_eq!(block_file_count(&data_dir), 1);

    index_tx.send(first).unwrap();
    let forward = tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            index_tx.send(pending).unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(2), blocked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows_in_wal(), 12, "the delayed request is admitted whole");
    svc.shutdown().await.unwrap();
    assert_eq!(block_file_count(&data_dir), 3);
    forward.abort();
    index_task.abort();
}

/// Total bytes in a signal's WAL segments.
fn wal_bytes(dir: &std::path::Path, signal: &str) -> u64 {
    let wal_dir = parqtel_core::wal::signal_dir(dir, signal);
    parqtel_core::wal::segment_lengths(&wal_dir)
        .unwrap()
        .iter()
        .map(|(_, len)| len)
        .sum()
}

fn red_service(
    dir: &std::path::Path,
    queue: usize,
    sampling: parqtel_core::TailSamplingConfig,
) -> (
    TraceIngestionService,
    mpsc::Receiver<RedBatch>,
    parqtel_core::MemoryBuffer,
) {
    let buffer = parqtel_core::MemoryBuffer::new();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let (red_tx, red_rx) = mpsc::channel(queue);
    let svc = TraceIngestionService::with_wal(
        BlockConfig {
            data_dir: dir.to_path_buf(),
            max_rows_per_block: 10_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(WalWriter::open(dir, "traces", WalSyncMode::None, Duration::from_secs(1)).unwrap()),
    )
    .with_memory_buffer(buffer.clone())
    .with_span_metrics(red_tx)
    .with_tail_sampling(sampling);
    (svc, red_rx, buffer)
}

/// A stalled RED consumer must reject new requests before anything is
/// accepted: no WAL bytes, no buffered spans. Once it drains, the same request
/// is accepted and produces RED exactly once, so rejected attempts add none.
#[tokio::test]
async fn test_saturated_red_bridge_rejects_before_acceptance() {
    let dir = tempdir().unwrap();
    let (svc, mut red, buffer) = red_service(dir.path(), 1, Default::default());

    svc.ingest_spans(vec![test_span(1)]).await.unwrap();
    let wal_before = wal_bytes(dir.path(), "traces");
    assert!(wal_before > 0);

    for _ in 0..3 {
        let err = svc.ingest_spans(vec![test_span(2)]).await.unwrap_err();
        assert!(matches!(err, parqtel_core::Error::Overloaded(_)), "{err}");
    }
    assert_eq!(wal_bytes(dir.path(), "traces"), wal_before);
    assert_eq!(buffer.scan_spans(0, i64::MAX).await.len(), 1);

    red.recv().await.expect("the accepted request's RED batch");
    svc.ingest_spans(vec![test_span(2)]).await.unwrap();
    assert_eq!(buffer.scan_spans(0, i64::MAX).await.len(), 2);
    red.recv().await.expect("the retried request's RED batch");
    assert!(red.try_recv().is_err(), "rejected attempts produced no RED");
}

/// RED counts the pre-sampling population: a trace the sampler drops is still
/// counted, and it needs a free slot like any other request.
#[tokio::test]
async fn test_sampled_out_trace_still_contributes_red() {
    let dir = tempdir().unwrap();
    let sampling = parqtel_core::TailSamplingConfig {
        keep_errors: false,
        sampling_ratio: 0.0,
        ..Default::default()
    };
    let (svc, mut red, buffer) = red_service(dir.path(), 1, sampling);

    svc.ingest_spans(vec![test_span(1)]).await.unwrap();
    assert!(buffer.scan_spans(0, i64::MAX).await.is_empty());
    assert_eq!(wal_bytes(dir.path(), "traces"), 0);
    assert!(!red
        .recv()
        .await
        .expect("RED from a sampled-out trace")
        .metrics
        .is_empty());
}

/// After shutdown the RED consumer is gone; trace ingest stays available.
#[tokio::test]
async fn test_closed_red_consumer_does_not_fail_ingest() {
    let dir = tempdir().unwrap();
    let (svc, red, buffer) = red_service(dir.path(), 1, Default::default());
    drop(red);
    svc.ingest_spans(vec![test_span(1)]).await.unwrap();
    assert_eq!(buffer.scan_spans(0, i64::MAX).await.len(), 1);
}

/// A saturated RED queue must not hold shutdown: the final flush never waits
/// on the metrics path, and the accepted spans end up in a block.
#[tokio::test]
async fn test_shutdown_completes_with_a_saturated_red_queue() {
    let dir = tempdir().unwrap();
    let (svc, _red, _buffer) = red_service(dir.path(), 1, Default::default());
    svc.ingest_spans(vec![test_span(1)]).await.unwrap();
    assert!(svc.ingest_spans(vec![test_span(2)]).await.is_err());
    tokio::time::timeout(Duration::from_secs(10), svc.shutdown())
        .await
        .expect("shutdown must not wait for the RED consumer")
        .unwrap();
    assert!(block_file_count(dir.path()) >= 1);
}

/// The queue has slots to spare, but the memory budget is spent: a request is
/// rejected before acceptance until the consumer drops the held batch.
#[tokio::test]
async fn test_red_memory_budget_is_held_until_the_batch_is_dropped() {
    let dir = tempdir().unwrap();
    let (svc, mut red, buffer) = red_service(dir.path(), 8, Default::default());
    let big: Vec<Span> = (1..=super::super::traces::RED_SPAN_BUDGET as i64)
        .map(test_span)
        .collect();
    svc.ingest_spans(big).await.unwrap();

    let err = svc
        .ingest_spans(vec![test_span(999_999)])
        .await
        .unwrap_err();
    assert!(matches!(err, parqtel_core::Error::Overloaded(_)), "{err}");
    let held = buffer.scan_spans(0, i64::MAX).await.len();

    drop(red.recv().await.expect("the big batch"));
    svc.ingest_spans(vec![test_span(999_999)]).await.unwrap();
    assert_eq!(buffer.scan_spans(0, i64::MAX).await.len(), held + 1);
}

/// Through the whole write path: a buffer so small that it evicts part of the
/// first block's spans before that block is durable. Completing the first block
/// must retire only its own surviving rows, and the second block's rows must
/// stay queryable.
#[tokio::test]
async fn test_a_block_completing_after_eviction_keeps_the_next_blocks_spans() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::with_limits(
        5,
        0,
        parqtel_core::config::BufferOverflowPolicy::DropOldest,
    );
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    let svc = TraceIngestionService::with_wal(
        BlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 100_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(
            WalWriter::open(
                dir.path(),
                "traces",
                WalSyncMode::None,
                Duration::from_secs(1),
            )
            .unwrap(),
        ),
    )
    .with_memory_buffer(buffer.clone());

    // Block A: spans 1..=4. Sealed, then block B's spans arrive and push the
    // buffer past its cap, evicting two of A's rows.
    svc.ingest_spans((1..=4).map(test_span).collect())
        .await
        .unwrap();
    {
        let mut rotator = svc.rotator.lock().await;
        rotator.start_flush(None).await;
    }
    svc.ingest_spans((100..103).map(test_span).collect())
        .await
        .unwrap();
    svc.rotator.lock().await.wait_idle().await;

    let mut left: Vec<i64> = buffer
        .scan_spans(0, i64::MAX)
        .await
        .into_iter()
        .map(|s| s.start_time_ns)
        .collect();
    left.sort();
    assert_eq!(left, vec![100, 101, 102], "B stays whole; A is retired");
}

/// A block that fails to encode is not in any index, so its rows are the only
/// copy a query can see. They must stay buffered.
#[tokio::test]
async fn test_a_failed_encode_keeps_its_rows_visible() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    let (tx, rx) = mpsc::unbounded_channel::<PendingIndex>();
    let _index = spawn_index_task(rx);
    // A data dir that is a regular file cannot become a directory, so the
    // block write fails.
    let missing = dir.path().join("not-a-directory");
    std::fs::write(&missing, b"x").unwrap();
    let svc = TraceIngestionService::with_wal(
        BlockConfig {
            data_dir: missing,
            max_rows_per_block: 100_000,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
        Some(
            WalWriter::open(
                dir.path(),
                "traces",
                WalSyncMode::None,
                Duration::from_secs(1),
            )
            .unwrap(),
        ),
    )
    .with_memory_buffer(buffer.clone());
    svc.ingest_spans((1..=3).map(test_span).collect())
        .await
        .unwrap();
    {
        let mut rotator = svc.rotator.lock().await;
        rotator.start_flush(None).await;
    }
    svc.rotator.lock().await.wait_idle().await;
    assert_eq!(buffer.scan_spans(0, i64::MAX).await.len(), 3);
}

/// A request larger than a block closes blocks inline. Until the index holds a
/// closed block, its rows must stay in the buffer: retiring them first leaves a
/// window where a query sees them nowhere.
#[tokio::test]
async fn test_inline_closed_blocks_leave_the_buffer_only_once_indexed() {
    let dir = tempdir().unwrap();
    let buffer = parqtel_core::MemoryBuffer::new();
    // No index task: the test holds the receipts.
    let (tx, mut rx) = mpsc::unbounded_channel::<PendingIndex>();
    let svc = TraceIngestionService::new(
        BlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 2,
            block_duration_secs: 3600,
            ..Default::default()
        },
        tx,
    )
    .with_memory_buffer(buffer.clone());

    svc.ingest_spans((1..=5).map(test_span).collect())
        .await
        .unwrap();
    let mut pending = Vec::new();
    while let Ok(p) = rx.try_recv() {
        pending.push(p);
    }
    assert_eq!(pending.len(), 2, "two full blocks closed inline");
    assert_eq!(
        buffer.scan_spans(0, i64::MAX).await.len(),
        5,
        "nothing is retired before the index answers"
    );

    // The index adds the first block and answers; only its rows leave.
    let first = pending.remove(0);
    let ack = first.durable.unwrap();
    let _ = ack.send(parqtel_core::storage::IndexReceipt::Durable {
        generation: 1,
        path: first.meta.path.clone(),
        wal_range: None,
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while buffer.scan_spans(0, i64::MAX).await.len() != 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the answered block's rows were retired");
    let mut left: Vec<i64> = buffer
        .scan_spans(0, i64::MAX)
        .await
        .into_iter()
        .map(|s| s.start_time_ns)
        .collect();
    left.sort();
    assert_eq!(left, vec![3, 4, 5]);
}
