//! Scanner tests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::block::open_block;
use super::pruning::plan_row_selection;
use super::*;
use crate::models::metrics::DataPoint;
use crate::models::storage::{BlockMetadata, StorageModel};
use crate::storage::series_index::{SeriesSelector, ValueTest, SERIES_INDEX_FOOTER_KEY};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;
use std::sync::Arc;

mod dictionary;
mod indexed;
mod prefetch;

/// The between-passes seam is process-global, so tests that install it take turns.
static BEFORE_READ_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[test]
fn scan_limits_lazily_default_to_query_config() {
    let limits = ScanLimits::defaults();
    assert_eq!(limits.max_scan_blocks, 1024);
    assert_eq!(limits.compaction_scan_slots, 2);
    assert_eq!(
        limits.max_concurrent_scans,
        crate::config::QueryConfig::default_max_concurrent_scans()
    );
    let snapshot = Scanner::scan_metrics_snapshot();
    assert_eq!(snapshot.slot_limit as usize, limits.max_concurrent_scans);
    assert_eq!(
        snapshot.compaction_slot_limit as usize,
        limits.compaction_scan_slots
    );
}

#[test]
fn configure_limits_rejects_zero_for_every_knob() {
    for (blocks, scans, compaction) in [(0, 1, 1), (1, 0, 1), (1, 1, 0)] {
        assert!(
            Scanner::configure_limits(blocks, scans, compaction).is_err(),
            "zero is never a valid scan limit"
        );
    }
}

#[test]
fn runtime_is_installed_once_and_lazily_defaulted() {
    static CELL: std::sync::OnceLock<ScanRuntime> = std::sync::OnceLock::new();
    assert!(CELL.get().is_none(), "nothing installs the runtime eagerly");
    let limits = ScanLimits {
        max_scan_blocks: 7,
        max_concurrent_scans: 3,
        compaction_scan_slots: 1,
    };
    assert!(install_runtime(&CELL, limits).is_ok());
    let installed = CELL.get().expect("installed by the call above");
    assert_eq!(installed.limits.max_scan_blocks, 7);
    assert_eq!(installed.limits.max_concurrent_scans, 3);
    assert_eq!(installed.limits.compaction_scan_slots, 1);
    assert_eq!(installed.query.available_permits(), 3);
    assert_eq!(installed.compaction.available_permits(), 1);
    assert!(
        install_runtime(&CELL, ScanLimits::defaults()).is_err(),
        "a second install must not resize live admission pools"
    );
}

#[test]
fn truncation_keeps_the_newest_blocks() {
    assert_eq!(keep_newest_blocks(vec![1, 2, 3, 4], 2), [3, 4]);
    assert_eq!(keep_newest_blocks(vec![1, 2], 5), [1, 2]);
}

#[tokio::test]
async fn over_limit_scan_reports_truncated_blocks() {
    let dir = tempfile::tempdir().expect("temp dir");
    let meta = |name: &str| BlockMetadata {
        path: dir.path().join(name),
        start_timestamp_ns: 0,
        end_timestamp_ns: 10,
        row_count: 0,
        size_bytes: 0,
        metric_names: std::collections::HashSet::from(["scan.cpu".to_string()]),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: crate::models::storage::SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    };
    let blocks = vec![meta("a.parquet"), meta("b.parquet"), meta("c.parquet")];
    let scan = Scanner::scan_filtered_with_limit(
        blocks,
        "scan.cpu".into(),
        0,
        10,
        SeriesSelector::all(),
        2,
        None,
    )
    .await
    .expect("missing block files are skipped, not fatal");
    assert_eq!(scan.scanned_blocks, 2);
    assert_eq!(scan.truncated_blocks, 1);
    assert!(scan.points.is_empty());
}

#[test]
fn block_paths_are_classified_by_level_and_signal() {
    let cases = [
        ("/data/m_l0_1.parquet", "l0"),
        ("/data/m_l1_1.parquet", "l1"),
        ("/data/m_l2_1.parquet", "l2"),
        ("/data/m_n_1.parquet", "normalized"),
        ("/data/m_old_1.parquet", "other"),
        ("/data/logs_1.parquet", "logs"),
        ("/data/traces_1.parquet", "traces"),
        ("/data/logs/block.parquet", "logs"),
        ("/data/traces/block.parquet", "traces"),
    ];
    for (path, expected) in cases {
        assert_eq!(block_level(std::path::Path::new(path)), expected);
    }
}

#[test]
fn background_scan_slot_is_dedicated_and_reports_skips() {
    let permit = Scanner::try_reserve_background_scan_slot()
        .expect("the dedicated background slot starts free");
    let before = Scanner::scan_metrics_snapshot().background_skips;
    assert!(
        Scanner::try_reserve_background_scan_slot().is_none(),
        "only one alert-evaluation scan may run at a time"
    );
    assert_eq!(
        Scanner::scan_metrics_snapshot().background_skips,
        before + 1
    );
    drop(permit);
    assert!(
        Scanner::try_reserve_background_scan_slot().is_some(),
        "releasing the slot makes it available again"
    );
}

#[tokio::test]
async fn bulk_reads_leave_slots_for_other_queries() {
    let total = Scanner::scan_metrics_snapshot().slot_limit as usize;
    let soon = Duration::from_millis(100);
    let mut exports = Vec::new();
    for _ in 0..bulk_slots(total) {
        exports.push(as_bulk(acquire_scan_slot()).await.unwrap());
    }
    assert!(tokio::time::timeout(soon, as_bulk(acquire_scan_slot()))
        .await
        .is_err());
    if total > 1 {
        let other = tokio::time::timeout(Duration::from_secs(20), acquire_scan_slot()).await;
        assert!(other.is_ok(), "an export took the whole pool");
    }
    assert_eq!((bulk_slots(1), bulk_slots(3), bulk_slots(8)), (1, 1, 4));
}

#[tokio::test]
async fn a_dropped_query_cancels_its_running_reads() {
    let (entered, has_entered) = tokio::sync::oneshot::channel();
    let (stopped, has_stopped) = tokio::sync::oneshot::channel();
    let query = cancel_on_drop(async move {
        let permit = acquire_scan_slot().await.unwrap();
        tokio::task::spawn_blocking(move || {
            let _permit = permit.enter();
            entered.send(check_cancelled().is_ok()).unwrap();
            let give_up = std::time::Instant::now() + Duration::from_secs(10);
            while check_cancelled().is_ok() && std::time::Instant::now() < give_up {
                std::thread::yield_now();
            }
            stopped.send(check_cancelled().is_err()).unwrap();
        })
        .await
    });
    tokio::select! {
        _ = query => panic!("the read outlives the query"),
        running = has_entered => assert!(running.unwrap()),
    }
    assert!(has_stopped.await.unwrap());
}

#[tokio::test]
async fn a_dropped_query_stops_pruning_blocks() {
    let (entered, has_entered) = tokio::sync::oneshot::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let (done, outcome) = tokio::sync::oneshot::channel();
    let query = cancel_on_drop(async move {
        let permit = acquire_scan_slot().await.unwrap();
        tokio::task::spawn_blocking(move || {
            let _permit = permit.enter();
            let mut entered = Some(entered);
            let mut read = 0;
            let kept = retain_blocks(vec![1, 2, 3], |_| {
                read += 1;
                if let Some(entered) = entered.take() {
                    entered.send(()).unwrap();
                    wait.recv().unwrap();
                }
                true
            });
            done.send((kept.is_err(), read)).unwrap();
        })
        .await
    });
    tokio::select! {
        _ = query => panic!("the pruning outlives the query"),
        running = has_entered => running.unwrap(),
    }
    go.send(()).unwrap();
    assert_eq!(outcome.await.unwrap(), (true, 1));
}

#[tokio::test]
async fn work_sent_to_another_thread_sees_the_query_dropped() {
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let (done, outcome) = tokio::sync::oneshot::channel();
    let mut work = None;
    cancel_on_drop(async {
        work = Some(tokio::task::spawn_blocking(carry_cancel(move || {
            wait.recv().unwrap();
            done.send(check_cancelled().is_err()).unwrap();
        })));
    })
    .await;
    go.send(()).unwrap();
    assert!(outcome.await.unwrap());
    work.unwrap().await.unwrap();
}

#[test]
fn volume_buckets_cover_the_window_and_nothing_outside_it() {
    // A window that does not divide evenly: the remainder joins the last bucket.
    let (start, end) = (100, 100 + 6_030);
    let width = volume_width(start, end);
    let bucket = |t| volume_bucket(t, start, width);
    assert_eq!(width, 100);
    assert_eq!(bucket(99), None);
    assert_eq!(bucket(100), Some(0));
    assert_eq!(bucket(199), Some(0));
    assert_eq!(bucket(200), Some(1));
    assert_eq!(bucket(end), Some(VOLUME_BUCKETS - 1));
    // Narrower than the bucket count: there is no width to divide by.
    assert_eq!(volume_bucket(5, 0, volume_width(0, 59)), None);
}

#[tokio::test]
async fn a_share_bounds_its_own_slots_and_no_others() {
    use std::time::Duration;
    let share = Arc::new(tokio::sync::Semaphore::new(1));
    let slot = |share: &Arc<tokio::sync::Semaphore>| {
        with_scan_share(Arc::clone(share), Scanner::scan_slot())
    };
    let held = slot(&share).await.unwrap();
    let second = tokio::time::timeout(Duration::from_millis(100), slot(&share)).await;
    assert!(second.is_err(), "the share allows one slot");
    let other = Arc::new(tokio::sync::Semaphore::new(1));
    assert!(tokio::time::timeout(Duration::from_secs(30), slot(&other))
        .await
        .is_ok());
    drop(held);
    assert!(tokio::time::timeout(Duration::from_secs(30), slot(&share))
        .await
        .is_ok());
}
