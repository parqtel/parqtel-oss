//! Descriptors held by a limited metric scan between its planning pass and its
//! value pass. One test process owns the global scan limits and the open-file
//! count, so this stays a single integration test.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use parqtel_core::models::storage::{BlockMetadata, MetricRun, SignalType, StorageModel};
use parqtel_core::storage::scanner::BufferedSeries;
use parqtel_core::storage::{write_block_file, FooterIndex, SeriesSelector};
use parqtel_core::{DataPoint, LabelSet, MetricKind, MetricValue, Scanner};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Open file descriptors of this process: `/proc/self/fd` on Linux, `/dev/fd`
/// elsewhere (macOS lists them there).
fn open_fds() -> usize {
    let dir = if std::path::Path::new("/proc/self/fd").exists() {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    std::fs::read_dir(dir).unwrap().count()
}

fn block(dir: &std::path::Path, n: usize) -> BlockMetadata {
    let points: Vec<DataPoint> = (0..3)
        .map(|i| {
            DataPoint::new(
                1_000 + i,
                MetricValue::Double((n as i64 + i) as f64),
                LabelSet::try_from_iter(vec![("host", format!("h{}", n % 4))]).unwrap(),
            )
            .unwrap()
        })
        .collect();
    let resource = LabelSet::default();
    let run = MetricRun {
        name: "cpu",
        kind: MetricKind::Gauge,
        resource: &resource,
        points: points.iter().collect(),
    };
    let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
    let path = dir.join(format!("m_l0_{n}.parquet"));
    write_block_file(
        &path,
        batch,
        "uncompressed",
        None,
        4,
        None,
        Some(FooterIndex::Series(&table)),
    )
    .unwrap();
    BlockMetadata {
        path,
        start_timestamp_ns: 1_000,
        end_timestamp_ns: 1_002,
        row_count: 3,
        size_bytes: 0,
        metric_names: ["cpu".to_string()].into_iter().collect(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limited_scan_descriptors_do_not_scale_with_planned_blocks() {
    Scanner::configure_limits(1024, 2, 1).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blocks: Vec<_> = (0..200).map(|n| block(dir.path(), n)).collect();

    let baseline = open_fds();
    let peak = Arc::new(AtomicUsize::new(baseline));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let (peak, stop) = (peak.clone(), stop.clone());
        tokio::task::spawn_blocking(move || {
            while !stop.load(Ordering::Relaxed) {
                peak.fetch_max(open_fds(), Ordering::Relaxed);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        })
    };

    let mut total = 0;
    let started = std::time::Instant::now();
    for _ in 0..3 {
        let scan = Scanner::scan_series(
            blocks.clone(),
            "cpu".into(),
            0,
            i64::MAX,
            vec![SeriesSelector::all()],
            0,
            0,
            BufferedSeries::new(None, 0, 0),
            1_000_000,
            None,
        )
        .await
        .unwrap();
        total += scan.series.iter().map(|s| s.samples.len()).sum::<usize>();
    }
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    sampler.await.unwrap();

    let held = peak.load(Ordering::Relaxed) - baseline;
    eprintln!(
        "DESCRIPTORS blocks=200 baseline={baseline} peak_above_baseline={held} points={total} ms_per_scan={}",
        elapsed.as_millis() / 3
    );
    assert_eq!(
        total,
        3 * 200 * 3,
        "every point of every block, three times"
    );
    // Plans hold no file, so what is open at once is bounded by the scan slots
    // (2 here) and the few descriptors the runtime itself uses, not by the 200
    // planned blocks. A plan that keeps its file open again reads ~200.
    let slots = 2;
    assert!(
        held <= 4 * slots + 16,
        "peak descriptors above baseline {held} must not scale with the 200 planned blocks"
    );
}
