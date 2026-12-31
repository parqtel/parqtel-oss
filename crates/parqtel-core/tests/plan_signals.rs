//! What metric and trace scans of remote blocks cost, dense and sparse, with a
//! slow store. A measurement, not a check:
//! `cargo test --release -p parqtel-core --test plan_signals -- --ignored --nocapture`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use parqtel_core::models::metrics::{DataPoint, MetricKind, MetricValue};
use parqtel_core::models::storage::{BlockMetadata, MetricRun, StorageModel};
use parqtel_core::models::traces::{Span, SpanStatus};
use parqtel_core::storage::block_store::{install, ObjectBlockStore};
use parqtel_core::storage::scanner::Scanner;
use parqtel_core::storage::{object_io, write_block_file, BlockStore, FooterIndex, SeriesSelector};
use parqtel_core::{LabelSet, SignalType};
use std::sync::Arc;

fn noise(mut seed: u64) -> String {
    (0..6)
        .map(|_| {
            seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            format!("{seed:016x}")
        })
        .collect()
}

fn meta(
    path: std::path::PathBuf,
    signal: SignalType,
    rows: usize,
    end: i64,
    size: u64,
) -> BlockMetadata {
    BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: end,
        row_count: rows,
        size_bytes: size,
        metric_names: ["m".to_string()].into(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: signal,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement; run it by name"]
async fn measure_signals() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let dir = tempfile::tempdir().unwrap();
    let slow = ThrottleConfig {
        wait_get_per_call: std::time::Duration::from_millis(20),
        ..Default::default()
    };
    let store = Arc::new(
        ObjectBlockStore::new(
            Arc::new(ThrottledStore::new(
                object_store::memory::InMemory::new(),
                slow,
            )),
            "blocks",
            dir.path().join("cache"),
            1 << 30,
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    );
    install(store.clone()).unwrap();
    const SERIES: usize = 200;
    const POINTS: i64 = 8_000;
    let metric_block = |case: u32| {
        let resource = LabelSet::default();
        let points: Vec<DataPoint> = (0..SERIES)
            .flat_map(|s| (0..POINTS).map(move |i| (s, i)))
            .map(|(s, i)| {
                // Values that compress badly, so the block is large enough to range-read.
                let v = f64::from_bits(
                    0x3ff0_0000_0000_0000
                        | ((s as u64 * 1_000_003 + i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                            >> 12),
                );
                DataPoint::new(
                    i + 1,
                    MetricValue::Double(v),
                    LabelSet::try_from_iter(vec![("host", format!("h{s:04}"))]).unwrap(),
                )
                .unwrap()
            })
            .collect();
        let runs = [MetricRun {
            name: "m",
            kind: MetricKind::Gauge,
            resource: &resource,
            points: points.iter().collect(),
        }];
        let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
        let path = dir.path().join(format!("m_{case}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            None,
            100_000,
            None,
            Some(FooterIndex::Series(&table)),
        )
        .unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        store.publish(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        meta(path, SignalType::Metrics, points.len(), POINTS, size)
    };
    let trace_block = |case: u32| {
        const SPANS: i64 = 100_000;
        let spans: Vec<Span> = (1..=SPANS)
            .map(|i| {
                Span::new(
                    [(i % 251) as u8 + 1; 16],
                    (i as u64).to_be_bytes(),
                    String::new(),
                    noise(i as u64),
                    2,
                    i,
                    i + 1,
                    LabelSet::try_from_iter(vec![("service.name", "api")]).unwrap(),
                    vec![],
                    vec![],
                    SpanStatus {
                        code: 0,
                        message: String::new(),
                    },
                    [0; 8],
                    0,
                )
            })
            .collect();
        let batch = StorageModel::traces_to_chunk(&spans).unwrap();
        let path = dir.path().join(format!("t_{case}.parquet"));
        write_block_file(&path, batch, "zstd", None, 10_000, None, None).unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        store.publish(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        meta(path, SignalType::Traces, spans.len(), SPANS + 1, size)
    };
    let report =
        |label: &str, size: u64, before: object_io::ObjectIoSnapshot, ms: u128, n: usize| {
            let after = object_io::snapshot();
            println!(
                "RESULT {label} | GETs={} bytes={} of {size} ms={ms} rows={n}",
                after.get_requests - before.get_requests,
                after.get_bytes - before.get_bytes
            );
        };
    for (case, (label, hosts)) in [
        ("metric dense: every series", None),
        ("metric sparse: one series", Some("h0100")),
    ]
    .into_iter()
    .enumerate()
    {
        let block = metric_block(case as u32);
        let size = block.size_bytes;
        let selector = match hosts {
            None => SeriesSelector::all(),
            Some(h) => SeriesSelector {
                equals: vec![("host".into(), h.into())],
                ..SeriesSelector::all()
            }
            .with_filter(Some(Arc::new(move |l: &LabelSet| l.get("host") == Some(h)))),
        };
        let before = object_io::snapshot();
        let t = std::time::Instant::now();
        let got = Scanner::scan_filtered(vec![block], "m".into(), 0, POINTS + 1, selector)
            .await
            .unwrap();
        report(
            label,
            size,
            before,
            t.elapsed().as_millis(),
            got.points.len(),
        );
    }
    let cases = [
        ("trace dense: whole block", 200_000i64, 1_000_000usize),
        ("trace sparse: 100 spans", 100, 1_000_000),
        ("trace limit: first 10 spans", 200_000, 10),
    ];
    for (case, (label, end, limit)) in cases.into_iter().enumerate() {
        let block = trace_block(case as u32);
        let size = block.size_bytes;
        let before = object_io::snapshot();
        let t = std::time::Instant::now();
        let got = Scanner::scan_traces(vec![block], 0, end, limit)
            .await
            .unwrap();
        report(label, size, before, t.elapsed().as_millis(), got.len());
    }
}
