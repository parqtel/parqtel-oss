//! What an alert rule costs when its blocks are read through the background
//! slots against the query pool, idle and beside dashboard queries. A
//! measurement, not a check:
//! `cargo test --release -p parqtel-query --test alert_cost -- --ignored --nocapture`

#![allow(clippy::unwrap_used)]
use parqtel_core::models::metrics::{DataPoint, Metric, MetricKind, MetricValue};
use parqtel_core::models::storage::{BlockMetadata, MetricRun, StorageModel};
use parqtel_core::storage::scanner::in_background_slot;
use parqtel_core::storage::{write_block_file, BlockIndex, FooterIndex};
use parqtel_core::{LabelSet, SignalType};
use parqtel_query::{parse_query, QueryExecutor, QueryPlan};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

const HOUR: i64 = 3_600_000_000_000;
const HOURS: i64 = 168;
const SERIES: usize = 100;

fn plan(name: &str, start: i64, end: i64, step: Option<i64>) -> QueryPlan {
    let (m, matchers, agg, q, topk, by, without, lr, sp, clamp, range) = parse_query(name).unwrap();
    QueryPlan::new_full(
        m, matchers, start, end, step, 100, 1000, agg, q, topk, by, without, lr, sp, clamp, range,
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "a measurement; run it by name"]
async fn alert_cost() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    let t0 = 1_000 * HOUR;
    for h in 0..HOURS {
        let metric = Metric {
            name: "scan.cpu".into(),
            kind: MetricKind::Gauge,
            data_points: (0..360)
                .flat_map(|i| (0..SERIES).map(move |s| (i, s)))
                .map(|(i, s)| {
                    DataPoint::new(
                        t0 + h * HOUR + i * 10_000_000_000 + 1,
                        MetricValue::Double((i + h) as f64),
                        LabelSet::try_from_iter(vec![("host", format!("h{s}"))]).unwrap(),
                    )
                    .unwrap()
                })
                .collect(),
            ..Default::default()
        };
        let runs = [MetricRun {
            name: &metric.name,
            kind: metric.kind,
            resource: &metric.resource_attributes,
            points: metric.data_points.iter().collect(),
        }];
        let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
        let path = dir.path().join(format!("m_l0_{h}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            None,
            8192,
            None,
            Some(FooterIndex::Series(&table)),
        )
        .unwrap();
        index.add(BlockMetadata {
            size_bytes: std::fs::metadata(&path).unwrap().len(),
            path,
            start_timestamp_ns: t0 + h * HOUR + 1,
            end_timestamp_ns: t0 + (h + 1) * HOUR,
            row_count: 360 * SERIES,
            metric_names: ["scan.cpu".to_string()].into(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let logs = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let exec = Arc::new(
        QueryExecutor::new(Arc::new(RwLock::new(index)), logs, dir.path().join("t"))
            .with_max_raw_samples(100_000_000),
    );
    let now = t0 + HOURS * HOUR;
    let rules = [
        ("threshold, 5 min", now - 300_000_000_000, None),
        ("anomaly, 1 day", now - 24 * HOUR, Some(60_000_000_000)),
        ("anomaly, 7 days", now - HOURS * HOUR, Some(60_000_000_000)),
    ];
    // Fill the footer and index caches first, as a running server has.
    exec.execute(plan("scan.cpu", t0, now, Some(60_000_000_000)))
        .await
        .unwrap();
    for dashboards in [0usize, 8] {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let load: Vec<_> = (0..dashboards)
            .map(|_| {
                let (exec, stop) = (exec.clone(), stop.clone());
                tokio::spawn(async move {
                    let mut done = 0u32;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        exec.execute(plan("scan.cpu", now - 24 * HOUR, now, Some(60_000_000_000)))
                            .await
                            .unwrap();
                        done += 1;
                    }
                    done
                })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        for (name, start, step) in rules {
            for background in [false, true] {
                let mut ms = Vec::new();
                for _ in 0..5 {
                    let t = Instant::now();
                    let p = plan("scan.cpu", start, now, step);
                    let r = if background {
                        in_background_slot(exec.execute(p)).await
                    } else {
                        exec.execute(p).await
                    };
                    assert!(!r.unwrap().series.is_empty());
                    ms.push(t.elapsed().as_millis());
                }
                ms.sort_unstable();
                println!(
                    "RESULT dashboards={dashboards} | {name} | {} | median {} ms, max {} ms",
                    if background {
                        "background slots"
                    } else {
                        "query pool"
                    },
                    ms[2],
                    ms[4]
                );
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let mut total = 0;
        for l in load {
            total += l.await.unwrap();
        }
        println!("RESULT dashboards={dashboards} completed dashboard queries {total}");
    }
}
