//! Compaction: merged blocks keep their data and their indexes.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::models::storage::MetricRun;
use crate::storage::{LogParts, LogScan};

fn trace_meta(path: &std::path::Path, spans: &[Span]) -> BlockMetadata {
    BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: spans.iter().map(|s| s.start_time_ns).min().unwrap_or(0),
        end_timestamp_ns: spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0),
        row_count: spans.len(),
        size_bytes: fs::metadata(path).map(|m| m.len()).unwrap_or(0),
        metric_names: HashSet::new(),
        label_names: HashSet::from(["http.status_code".to_string()]),
        label_values: BTreeMap::from([(
            "http.status_code".to_string(),
            BTreeSet::from(["200".to_string()]),
        )]),
        signal_type: SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

fn write_indexed_metrics_parquet(path: &std::path::Path, metric: &Metric) {
    let runs = [MetricRun {
        name: &metric.name,
        kind: metric.kind,
        resource: &metric.resource_attributes,
        points: metric.data_points.iter().collect(),
    }];
    let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
    assert!(batch.schema().index_of("labels").is_err());
    crate::storage::write_block_file(
        path,
        batch,
        "uncompressed",
        None,
        100,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();
}

/// Trace blocks used to be skipped by compaction entirely, so they never
/// merged and accumulated until retention deleted them.
#[tokio::test]
async fn test_compactor_merges_trace_blocks() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        compaction_max_merge_blocks: 4,
        compaction_max_merges_per_pass: 4,
        ..Default::default()
    };
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));

    // Three small trace blocks, time-ordered.
    let mut index = BlockIndex::new(dir.path());
    for b in 0..3i64 {
        let spans: Vec<Span> = (0..3).map(|i| test_span(b * 10 + i + 1)).collect();
        let path = dir.path().join(format!("t{b}.parquet"));
        write_traces_parquet(&path, &spans);
        index.add(trace_meta(&path, &spans));
    }
    let index = Arc::new(RwLock::new(index));
    assert_eq!(index.read().await.total_blocks(), 3);

    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();

    let after = index.read().await;
    assert_eq!(
        after.total_blocks(),
        1,
        "three small trace blocks should merge into one"
    );
    let merged = &after.blocks[0];
    assert_eq!(merged.signal_type, SignalType::Traces);
    assert_eq!(merged.row_count, 9, "every span must survive the merge");

    // And the merged block must still be readable.
    let spans = Scanner::scan_traces(vec![merged.clone()], 0, i64::MAX, 1000)
        .await
        .unwrap();
    assert_eq!(spans.len(), 9, "merged trace block must decode");
}

/// Compaction used to write an empty label-value dictionary, so merging
/// silently destroyed the flush-time index that label-value autocomplete
/// reads from metadata instead of decoding blocks. Every compaction pass
/// degraded it.
#[tokio::test]
async fn test_compaction_preserves_label_values() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));

    let mut index = BlockIndex::new(dir.path());
    for b in 0..2i64 {
        let m = Metric {
            name: "cpu".into(),
            kind: MetricKind::Gauge,
            data_points: vec![DataPoint::new(
                b + 1,
                MetricValue::Double(1.0),
                LabelSet::try_from_iter(vec![("host", format!("h{b}"))]).unwrap(),
            )
            .unwrap()],
            ..Default::default()
        };
        let path = dir.path().join(format!("m{b}.parquet"));
        write_metrics_parquet(&path, std::slice::from_ref(&m));
        let mut meta = BlockMetadata {
            path,
            start_timestamp_ns: b + 1,
            end_timestamp_ns: b + 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: HashSet::from(["cpu".to_string()]),
            label_names: HashSet::from(["host".to_string()]),
            label_values: BTreeMap::from([("host".to_string(), BTreeSet::from([format!("h{b}")]))]),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        meta.size_bytes = fs::metadata(&meta.path).map(|m| m.len()).unwrap_or(0);
        index.add(meta);
    }
    let index = Arc::new(RwLock::new(index));

    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();

    let after = index.read().await;
    assert_eq!(after.total_blocks(), 1, "blocks should have merged");
    let hosts = after
        .label_values("host")
        .expect("label values must survive compaction");
    assert_eq!(
        hosts.len(),
        2,
        "the index must still know both hosts' values after the merge"
    );
    assert!(hosts.contains("h0") && hosts.contains("h1"));
    assert!(
        after.blocks[0].label_values.is_empty(),
        "values live in the index dictionary, not per block"
    );
}

/// A merged block holds the union of its sources' services, so a dataset count
/// is the same before and after compaction. A source that does not know its
/// services makes the merged block unknown rather than a guess.
#[tokio::test]
async fn compaction_unions_service_membership() {
    for legacy_source in [false, true] {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        };
        let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        let mut index = BlockIndex::new(dir.path());
        for b in 0..2i64 {
            let service = if b == 0 { "api" } else { "web" };
            let m = Metric {
                name: "cpu".into(),
                kind: MetricKind::Gauge,
                data_points: vec![DataPoint::new(
                    b + 1,
                    MetricValue::Double(1.0),
                    LabelSet::try_from_iter(vec![("host", format!("h{b}"))]).unwrap(),
                )
                .unwrap()],
                ..Default::default()
            };
            let path = dir.path().join(format!("m{b}.parquet"));
            write_metrics_parquet(&path, std::slice::from_ref(&m));
            index.add(BlockMetadata {
                path: path.clone(),
                start_timestamp_ns: b + 1,
                end_timestamp_ns: b + 1,
                row_count: 1,
                size_bytes: fs::metadata(&path).map(|m| m.len()).unwrap_or(0),
                metric_names: HashSet::from(["cpu".to_string()]),
                label_names: HashSet::from(["host".to_string()]),
                label_values: BTreeMap::new(),
                signal_type: SignalType::Metrics,
                wal_range: None,
                services: if legacy_source && b == 1 {
                    None
                } else {
                    Some(BTreeSet::from([service.to_string()]))
                },
                log_counts: None,
                source_crc: None,
            });
        }
        let index = Arc::new(RwLock::new(index));
        Compactor::compact_once(&index, &store, &config)
            .await
            .unwrap();

        let after = index.read().await;
        assert_eq!(after.total_blocks(), 1, "blocks should have merged");
        if legacy_source {
            assert_eq!(after.blocks[0].services, None);
            assert_eq!(after.dataset_stats("api"), Err(1));
        } else {
            assert_eq!(
                after.blocks[0].services,
                Some(BTreeSet::from(["api".to_string(), "web".to_string()]))
            );
            assert_eq!(after.dataset_stats("api").unwrap().rows, 2);
            assert_eq!(after.dataset_stats("web").unwrap().rows, 2);
        }
    }
}

#[tokio::test]
async fn test_compactor_merges_small_blocks() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };

    let p1 = dir.path().join("b1.parquet");
    let p2 = dir.path().join("b2.parquet");
    let m1 = Metric {
        name: "cpu".into(),
        kind: MetricKind::Gauge,
        data_points: vec![
            DataPoint::new(1000, MetricValue::Double(10.0), LabelSet::default()).unwrap(),
        ],
        ..Default::default()
    };
    let m2 = Metric {
        name: "cpu".into(),
        kind: MetricKind::Gauge,
        data_points: vec![
            DataPoint::new(2000, MetricValue::Double(20.0), LabelSet::default()).unwrap(),
        ],
        ..Default::default()
    };
    write_metrics_parquet(&p1, &[m1]);
    write_metrics_parquet(&p2, &[m2]);

    let mut index = BlockIndex::new(dir.path());
    index.add(BlockMetadata {
        path: p1.clone(),
        start_timestamp_ns: 1000,
        end_timestamp_ns: 1000,
        row_count: 1,
        size_bytes: fs::metadata(&p1).unwrap().len(),
        metric_names: HashSet::from(["cpu".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    index.add(BlockMetadata {
        path: p2.clone(),
        start_timestamp_ns: 2000,
        end_timestamp_ns: 2000,
        row_count: 1,
        size_bytes: fs::metadata(&p2).unwrap().len(),
        metric_names: HashSet::from(["cpu".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });

    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();

    let idx = index.read().await;
    assert_eq!(idx.total_blocks(), 1);
    assert_eq!(idx.blocks[0].row_count, 2);
    assert!(!p1.exists());
    assert!(!p2.exists());
}

/// With default config a pass merges at most two L0 windows, even when more
/// are ready, so one slow pass cannot take the whole disk.
#[tokio::test]
async fn default_pass_merges_two_ready_level_zero_windows() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    assert_eq!(config.compaction_max_level_one_merges_per_pass, 2);

    // Three completed five-minute windows, two L0 blocks each, all in the past.
    let window_ns: i64 = 5 * 60 * 1_000_000_000;
    let base_ns: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let mut paths = Vec::new();
    for w in 0..3i64 {
        let start = base_ns + w * window_ns;
        for b in 0..2i64 {
            let path = dir.path().join(format!("m_l0_{w}_{b}.parquet"));
            let m = Metric {
                name: "cpu".into(),
                kind: MetricKind::Gauge,
                data_points: vec![DataPoint::new(
                    start + b,
                    MetricValue::Double(1.0),
                    LabelSet::default(),
                )
                .unwrap()],
                ..Default::default()
            };
            write_indexed_metrics_parquet(&path, &m);
            index.add(BlockMetadata {
                path: path.clone(),
                start_timestamp_ns: start + b,
                end_timestamp_ns: start + b,
                row_count: 1,
                size_bytes: fs::metadata(&path).unwrap().len(),
                metric_names: HashSet::from(["cpu".into()]),
                label_names: HashSet::new(),
                label_values: Default::default(),
                signal_type: SignalType::Metrics,
                wal_range: None,
                services: None,
                log_counts: None,
                source_crc: None,
            });
            paths.push(path);
        }
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));

    let pass = crate::storage::stream_compactor::compact_metrics_levels_pass_scoped(
        &index,
        &store,
        &config,
        &OwnershipRegistry::everything(),
    )
    .await
    .unwrap();
    // Three ready windows, cap of two: the third is still pending.
    assert!(
        pass.more_pending,
        "a capped pass with ready work left must report pending"
    );

    // The L0 to L1 loop merges two of the three ready windows. The L1 to L2
    // loop in the same pass may fold the new L1 blocks, but it never touches
    // L0, so the count of L0 blocks left is what the cap controls.
    let idx = index.read().await;
    let l0_left = idx
        .blocks
        .iter()
        .filter(|b| {
            b.path
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("m_l0_"))
        })
        .count();
    assert_eq!(
        l0_left, 2,
        "exactly two L0 blocks merged; the third window keeps both sources"
    );
}

/// Writes a one-point indexed block and registers it with `rows` as its claimed
/// row count, so a test can exceed the row budget without writing real rows.
fn add_budget_block(
    index: &mut BlockIndex,
    dir: &std::path::Path,
    name: &str,
    ts: i64,
    rows: usize,
) -> std::path::PathBuf {
    let path = dir.join(name);
    let m = Metric {
        name: "cpu".into(),
        kind: MetricKind::Gauge,
        data_points: vec![
            DataPoint::new(ts, MetricValue::Double(1.0), LabelSet::default()).unwrap(),
        ],
        ..Default::default()
    };
    write_indexed_metrics_parquet(&path, &m);
    index.add(BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: ts,
        end_timestamp_ns: ts,
        row_count: rows,
        size_bytes: fs::metadata(&path).unwrap().len(),
        metric_names: HashSet::from(["cpu".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    path
}

fn count_prefix(idx: &BlockIndex, prefix: &str) -> usize {
    idx.blocks
        .iter()
        .filter(|b| {
            b.path
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(prefix))
        })
        .count()
}

async fn run_level_pass(
    dir: &std::path::Path,
    index: BlockIndex,
    max_rows: u64,
    tier_two_merges: usize,
) -> Arc<RwLock<BlockIndex>> {
    let config = BlockConfig {
        data_dir: dir.to_path_buf(),
        compression: "uncompressed".into(),
        compaction_max_rows_per_pass: max_rows,
        compaction_max_tier_two_merges_per_pass: tier_two_merges,
        ..Default::default()
    };
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.join("index.json")));
    crate::storage::stream_compactor::compact_metrics_levels_pass_scoped(
        &index,
        &store,
        &config,
        &OwnershipRegistry::everything(),
    )
    .await
    .unwrap();
    index
}

/// A window bigger than the whole row budget used to be skipped on every pass.
#[tokio::test]
async fn window_over_the_row_budget_still_compacts() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let start: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    add_budget_block(&mut index, dir.path(), "m_l0_a.parquet", start, 8);
    add_budget_block(&mut index, dir.path(), "m_l0_b.parquet", start + 1, 8);
    let index = run_level_pass(dir.path(), index, 10, 0).await;
    let idx = index.read().await;
    assert_eq!(
        count_prefix(&idx, "m_l0_"),
        0,
        "16 claimed rows against a budget of 10 must still merge"
    );
    assert_eq!(count_prefix(&idx, "m_l1_"), 1);
}

/// A large L1 is not rewritten with new L0 blocks, but a lone L0 beside it
/// must not be stranded, since the L2 pass ignores L0.
#[tokio::test]
async fn large_level_one_is_left_alone_and_a_lone_level_zero_is_absorbed() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;

    // Two L0 blocks beside a large L1: the L0s merge and the L1 stays.
    let dir = tempdir().unwrap();
    let start: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let big = add_budget_block(&mut index, dir.path(), "m_l1_big.parquet", start, 6);
    add_budget_block(&mut index, dir.path(), "m_l0_a.parquet", start + 1, 1);
    add_budget_block(&mut index, dir.path(), "m_l0_b.parquet", start + 2, 1);
    let index = run_level_pass(dir.path(), index, 10, 0).await;
    let idx = index.read().await;
    assert_eq!(count_prefix(&idx, "m_l0_"), 0);
    assert!(big.exists(), "an L1 at half the budget is not rewritten");
    assert_eq!(count_prefix(&idx, "m_l1_"), 2);
    drop(idx);

    // One L0 beside a large L1: it absorbs the L1 instead of waiting forever.
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    add_budget_block(&mut index, dir.path(), "m_l1_big.parquet", start, 6);
    add_budget_block(&mut index, dir.path(), "m_l0_a.parquet", start + 1, 1);
    let index = run_level_pass(dir.path(), index, 10, 0).await;
    let idx = index.read().await;
    assert_eq!(
        count_prefix(&idx, "m_l0_"),
        0,
        "a lone L0 must not be stranded"
    );
    assert_eq!(count_prefix(&idx, "m_l1_"), 1);
}

/// Flushes from a slow, steady source each start in their own five-minute
/// window. Each is then alone in its window with nothing to merge with, and
/// must still leave level zero rather than stay there for good.
#[tokio::test]
async fn a_level_zero_block_alone_in_its_window_still_compacts() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let start: i64 = 1_000_000_000 * 1_000;
    let five_minutes: i64 = 5 * 60 * 1_000_000_000;
    let mut index = BlockIndex::new(dir.path());
    for i in 0..3 {
        add_budget_block(
            &mut index,
            dir.path(),
            &format!("m_l0_{i}.parquet"),
            start + i * 3 * five_minutes,
            1,
        );
    }
    // Each pass merges at most two L0 groups; three passes clear three blocks.
    let mut index = index;
    for _ in 0..3 {
        let shared = run_level_pass(dir.path(), index, 10, 0).await;
        index = match Arc::try_unwrap(shared) {
            Ok(lock) => lock.into_inner(),
            Err(_) => panic!("the pass kept a handle to the index"),
        };
    }
    assert_eq!(
        count_prefix(&index, "m_l0_"),
        0,
        "a lone L0 in a closed window must not stay at level zero"
    );
    assert_eq!(count_prefix(&index, "m_l1_"), 3);
    assert_eq!(index.blocks.iter().map(|b| b.row_count).sum::<usize>(), 3);
}

/// Several L1 blocks in one two-hour window, however large, fold into one L2.
/// They sit in different five-minute windows so the L0 to L1 loop leaves them.
#[tokio::test]
async fn level_one_blocks_over_the_rewrite_threshold_fold_into_level_two() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let start: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    add_budget_block(&mut index, dir.path(), "m_l1_a.parquet", start, 6);
    add_budget_block(
        &mut index,
        dir.path(),
        "m_l1_b.parquet",
        start + 600_000_000_000,
        6,
    );
    let index = run_level_pass(dir.path(), index, 100, 2).await;
    let idx = index.read().await;
    assert_eq!(count_prefix(&idx, "m_l1_"), 0);
    assert_eq!(count_prefix(&idx, "m_l2_"), 1);
}

/// A group whose merge fails on every pass must not report pending work, or the
/// run loop would rerun it forever. Unindexed blocks fail the merge each time.
#[tokio::test]
async fn failing_group_reports_no_pending_work() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let window_ns: i64 = 5 * 60 * 1_000_000_000;
    let base_ns: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    for w in 0..2i64 {
        for b in 0..2i64 {
            let path = dir.path().join(format!("m_l0_{w}_{b}.parquet"));
            // Plain write, no series index: the merge refuses these every pass.
            write_metrics_parquet(
                &path,
                &[Metric {
                    name: "cpu".into(),
                    kind: MetricKind::Gauge,
                    data_points: vec![DataPoint::new(
                        base_ns + w * window_ns + b,
                        MetricValue::Double(1.0),
                        LabelSet::default(),
                    )
                    .unwrap()],
                    ..Default::default()
                }],
            );
            index.add(BlockMetadata {
                path: path.clone(),
                start_timestamp_ns: base_ns + w * window_ns + b,
                end_timestamp_ns: base_ns + w * window_ns + b,
                row_count: 1,
                size_bytes: fs::metadata(&path).unwrap().len(),
                metric_names: HashSet::from(["cpu".into()]),
                label_names: HashSet::new(),
                label_values: Default::default(),
                signal_type: SignalType::Metrics,
                wal_range: None,
                services: None,
                log_counts: None,
                source_crc: None,
            });
        }
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    let ownership = OwnershipRegistry::everything();

    let pass = crate::storage::stream_compactor::compact_metrics_levels_pass_scoped(
        &index, &store, &config, &ownership,
    )
    .await
    .unwrap();
    assert_eq!(pass.merges, 0, "every group fails, so nothing merges");
    assert!(
        !pass.more_pending,
        "a failing pass must not ask for an immediate rerun"
    );
}

/// A merged block is laid out series by series and carries its own series
/// table, whatever the sources looked like, so compaction never turns a
/// block that can answer a selector cheaply into one that cannot.
#[tokio::test]
async fn test_compaction_writes_a_series_table_for_the_merged_block() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let host = |h: &str| LabelSet::try_from_iter(vec![("host", h)]).unwrap();
    let mut index = BlockIndex::new(dir.path());
    for (name, base) in [("b1.parquet", 100i64), ("b2.parquet", 110)] {
        let path = dir.path().join(name);
        // Both sources interleave the two hosts.
        let points: Vec<_> = (0..6)
            .map(|i| {
                DataPoint::new(
                    base + i as i64,
                    MetricValue::Double((base + i as i64) as f64),
                    host(if i % 2 == 0 { "h0" } else { "h1" }),
                )
                .unwrap()
            })
            .collect();
        let metric = Metric {
            name: "cpu".into(),
            kind: MetricKind::Gauge,
            data_points: points,
            ..Default::default()
        };
        write_indexed_metrics_parquet(&path, &metric);
        index.add(BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: base,
            end_timestamp_ns: base + 5,
            row_count: 6,
            size_bytes: fs::metadata(&path).unwrap().len(),
            metric_names: HashSet::from(["cpu".into()]),
            label_names: HashSet::new(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();
    let merged = index.read().await.blocks[0].clone();
    assert_eq!(merged.row_count, 12);

    let text = crate::storage::index_region::test_support::index_text_at(
        &merged.path,
        SERIES_INDEX_FOOTER_KEY,
    )
    .expect("merged block carries a series table");
    let table = SeriesIndex::from_table(&SeriesTable::from_footer_value(&text).unwrap()).unwrap();
    // One entry per series, not one per source: 2 hosts, 6 rows each.
    assert_eq!(table.series_count(), 2);
    assert!((0..table.series_count()).all(|id| {
        table
            .bounds(id as u32)
            .is_some_and(|(_, rows, _, _)| rows == 6)
    }));

    let mut sel = SeriesSelector::all()
        .with_filter(Some(Arc::new(|l: &LabelSet| l.get("host") == Some("h1"))));
    sel.equals = vec![("host".into(), "h1".into())];
    let got = Scanner::scan_block_filtered(merged, "cpu", 0, i64::MAX, &sel).unwrap();
    assert_eq!(got.rows_considered, 6);
    let ts: Vec<i64> = got.points.iter().map(|p| p.timestamp_ns).collect();
    assert_eq!(
        ts,
        vec![101, 103, 105, 111, 113, 115],
        "time order inside a series"
    );
}

#[tokio::test]
async fn compaction_reads_non_finite_summaries_from_indexed_blocks_without_labels_column() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let mut index = BlockIndex::new(dir.path());
    for (i, host) in ["h0", "h1"].into_iter().enumerate() {
        let ts = 1000 + i as i64;
        let metric = Metric {
            name: "request_duration".into(),
            kind: MetricKind::Summary,
            data_points: vec![DataPoint::new(
                ts,
                MetricValue::summary(1, 1.0, vec![(0.5, f64::NAN)]),
                LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
            )
            .unwrap()],
            ..Default::default()
        };
        let path = dir.path().join(format!("summary-{i}.parquet"));
        write_indexed_metrics_parquet(&path, &metric);
        index.add(BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: ts,
            end_timestamp_ns: ts,
            row_count: 1,
            size_bytes: fs::metadata(&path).unwrap().len(),
            metric_names: HashSet::from(["request_duration".into()]),
            label_names: HashSet::from(["host".into()]),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));

    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();

    let merged = index.read().await.blocks[0].clone();
    let scan = Scanner::scan_block_filtered(
        merged,
        "request_duration",
        0,
        i64::MAX,
        &crate::storage::SeriesSelector::all(),
    )
    .unwrap();
    assert_eq!(scan.points.len(), 2);
    assert!(scan.points.iter().all(|point| match &point.value {
        MetricValue::Summary(summary) => summary.quantiles[0].1.is_nan(),
        _ => false,
    }));
}

/// Compaction publishes the merged block in the in-memory index and marks
/// the store dirty; it must not write the sidecar itself, because that
/// write happens under a lock every query handler needs.
#[tokio::test]
async fn test_compaction_defers_sidecar_write_to_the_store() {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };

    let mut index = BlockIndex::new(dir.path());
    for i in 0..2i64 {
        let path = dir.path().join(format!("b{i}.parquet"));
        let ts = 1000 + i * 1000;
        let m = Metric {
            name: "cpu".into(),
            kind: MetricKind::Gauge,
            data_points: vec![DataPoint::new(
                ts,
                MetricValue::Double(10.0 + i as f64),
                LabelSet::default(),
            )
            .unwrap()],
            ..Default::default()
        };
        write_metrics_parquet(&path, &[m]);
        index.add(BlockMetadata {
            path,
            start_timestamp_ns: ts,
            end_timestamp_ns: ts,
            row_count: 1,
            size_bytes: fs::metadata(dir.path().join(format!("b{i}.parquet")))
                .unwrap()
                .len(),
            metric_names: HashSet::from(["cpu".into()]),
            label_names: HashSet::new(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }

    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();

    assert_eq!(index.read().await.total_blocks(), 1, "blocks merged");
    assert!(
        store.is_dirty(),
        "the merged index must be marked for persist"
    );
    assert!(
        !dir.path().join("index.json").exists(),
        "compaction must not persist the sidecar itself"
    );

    // The store then publishes it, without holding the write lock.
    persist_once(&index, &store).await.unwrap();
    assert!(dir.path().join("index.json").exists());
}

/// `read_metric_block` returns every row of a real L0 block with its name, kind, labels
/// (joined from the series index) and value, in the order the block stores them.
///
/// The block is written the way the flush path writes one: series-contiguous, time-ordered
/// inside each series, with a series-index footer and no per-row `labels` column.
#[test]
fn read_metric_block_returns_every_row_with_its_series_labels() {
    use crate::models::storage::MetricRun;
    use crate::storage::block_file::{write_block_file, FooterIndex};

    let dir = tempdir().unwrap();
    let path = dir
        .path()
        .join("m_l0_1000_3000_0123456789abcdef0123456789abcdef.parquet");

    let host_a = LabelSet::try_from_iter(vec![("host", "a")]).unwrap();
    let host_b = LabelSet::try_from_iter(vec![("host", "b")]).unwrap();
    let mut points_a = [
        DataPoint::new(1000, MetricValue::Double(1.5), host_a.clone()).unwrap(),
        DataPoint::new(2000, MetricValue::Double(2.5), host_a.clone()).unwrap(),
    ];
    let mut points_b = [DataPoint::new(1500, MetricValue::Int(7), host_b.clone()).unwrap()];
    // The flush path orders by series fingerprint, then time.
    points_a.sort_by_key(|p| p.timestamp_ns);
    points_b.sort_by_key(|p| p.timestamp_ns);
    let resource = LabelSet::try_from_iter(vec![("service.name", "svc")]).unwrap();
    let runs = vec![
        MetricRun {
            name: "cpu",
            kind: MetricKind::Gauge,
            resource: &resource,
            points: points_a.iter().collect(),
        },
        MetricRun {
            name: "mem",
            kind: MetricKind::Gauge,
            resource: &resource,
            points: points_b.iter().collect(),
        },
    ];
    let (chunk, series) = StorageModel::metric_runs_to_block(&runs).unwrap();
    write_block_file(
        &path,
        chunk,
        "zstd",
        None,
        1024,
        None,
        Some(FooterIndex::Series(&series)),
    )
    .unwrap();

    let rows = crate::storage::Compactor::read_metric_block(&path).unwrap();
    let got: Vec<(String, i64, String)> = rows
        .iter()
        .map(|(name, _, _resource, point)| {
            (
                name.clone(),
                point.timestamp_ns,
                point.labels.get("host").unwrap_or_default().to_string(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("cpu".to_string(), 1000, "a".to_string()),
            ("cpu".to_string(), 2000, "a".to_string()),
            ("mem".to_string(), 1500, "b".to_string()),
        ],
        "every row comes back with its metric name and series labels"
    );
    // The third element is the resource attributes, not the series labels: the labels a
    // point is keyed by live on `point.labels`.
    for (_, _, resource, _) in &rows {
        assert_eq!(resource.get("service.name"), Some("svc"));
    }
    let kinds: Vec<MetricKind> = rows.iter().map(|(_, kind, _, _)| *kind).collect();
    assert!(kinds.iter().all(|k| *k == MetricKind::Gauge));
    let values: Vec<MetricValue> = rows.iter().map(|(_, _, _, p)| p.value.clone()).collect();
    assert_eq!(values[0], MetricValue::Double(1.5));
    assert_eq!(values[2], MetricValue::Int(7));
}

fn log_rec(ts: i64, body: String, pod: &str, severity: i32) -> LogRecord {
    LogRecord::new(
        ts,
        ts,
        severity,
        "X".into(),
        body,
        LabelSet::try_from_iter(vec![("pod", pod.to_string())]).unwrap(),
        LabelSet::try_from_iter(vec![("service.name", "api")]).unwrap(),
        [0u8; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    )
}

fn log_meta(path: &std::path::Path, logs: &[LogRecord], wal: Option<(u64, u64)>) -> BlockMetadata {
    BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: logs.iter().map(|l| l.timestamp_ns).min().unwrap(),
        end_timestamp_ns: logs.iter().map(|l| l.timestamp_ns).max().unwrap(),
        row_count: logs.len(),
        size_bytes: fs::metadata(path).map(|m| m.len()).unwrap_or(0),
        metric_names: HashSet::new(),
        label_names: HashSet::from(["pod".to_string()]),
        label_values: BTreeMap::from([(
            "pod".to_string(),
            BTreeSet::from(["p0".to_string(), "p1".to_string()]),
        )]),
        signal_type: SignalType::Logs,
        wal_range: wal,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

fn write_log_block(path: &std::path::Path, logs: &[LogRecord], wal: Option<(u64, u64)>) {
    let (chunk, table) = StorageModel::logs_to_block(logs).unwrap();
    crate::storage::write_block_file(
        path,
        chunk,
        "uncompressed",
        None,
        1_000,
        wal,
        Some(crate::storage::FooterIndex::Logs(&table)),
    )
    .unwrap();
}

/// Log blocks in one completed 30 minute window, with interleaved timestamps.
/// Returns the index, the source logs in time order and the block count.
fn log_window_fixture(
    dir: &std::path::Path,
    with_wal: bool,
) -> (BlockIndex, Vec<LogRecord>, Vec<std::path::PathBuf>) {
    let base_ns: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir);
    let mut all = Vec::new();
    let mut paths = Vec::new();
    for b in 0..3i64 {
        // Each block covers the whole window, so sources overlap in time.
        let logs: Vec<LogRecord> = (0..6_000i64)
            .map(|i| {
                let ts = base_ns + i * 100 + b;
                let body = if (b, i) == (1, 4_321) {
                    "Request RareCase needle-xyz".to_string()
                } else {
                    format!("Request {b}-{i} ok")
                };
                log_rec(
                    ts,
                    body,
                    if i % 2 == 0 { "p0" } else { "p1" },
                    9 + (i % 3) as i32,
                )
            })
            .collect();
        let path = dir.join(format!("logs_{b}.parquet"));
        let wal = with_wal.then(|| (b as u64 * 10, b as u64 * 10 + 10));
        write_log_block(&path, &logs, wal);
        index.add(log_meta(&path, &logs, wal));
        all.extend(logs);
        paths.push(path);
    }
    all.sort_by_key(|l| l.timestamp_ns);
    (index, all, paths)
}

async fn run_log_pass(
    index: BlockIndex,
    dir: &std::path::Path,
    config: BlockConfig,
) -> (
    Arc<RwLock<BlockIndex>>,
    crate::storage::stream_compactor::LevelPass,
) {
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.join("index.json")));
    let pass = crate::storage::stream_compactor::compact_logs_levels_pass_scoped(
        &index,
        &store,
        &config,
        &OwnershipRegistry::everything(),
    )
    .await
    .unwrap();
    (index, pass)
}

/// Compacting logs keeps every row in time order, rebuilds the skip index for
/// the output, and a scan over the output equals a scan over the sources.
#[tokio::test]
async fn log_compaction_merges_in_time_order_and_keeps_scans_equal() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let (index, expected, sources) = log_window_fixture(dir.path(), false);
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let before: Vec<BlockMetadata> = index.blocks.to_vec();
    let (index, pass) = run_log_pass(index, dir.path(), config).await;
    assert_eq!(pass.merges, 1);

    let after = index.read().await.blocks.to_vec();
    assert_eq!(after.len(), 1, "three sources become one block");
    let merged = &after[0];
    assert!(merged
        .path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("logs_l1_"));
    assert_eq!(merged.row_count, expected.len());
    assert!(
        !Scanner::backfill_filter(merged).unwrap(),
        "filter is bound"
    );
    let written = std::fs::read(&merged.path).unwrap();
    assert_eq!(merged.source_crc, Some(crc32fast::hash(&written)));
    assert!(
        sources.iter().all(|p| p.exists()),
        "sources wait out the grace period"
    );

    let scanned = Scanner::scan_logs(vec![merged.clone()], 0, i64::MAX)
        .await
        .unwrap();
    let stamps: Vec<i64> = scanned.iter().map(|l| l.timestamp_ns).collect();
    assert_eq!(
        stamps,
        expected.iter().map(|l| l.timestamp_ns).collect::<Vec<_>>(),
        "merged block is in time order"
    );

    // Prefiltered scans (skip index) must agree between sources and output.
    let needle = |l: &LogRecord| l.body.contains("needle-xyz");
    let filter: LogRowFilter = Arc::new(needle);
    let prefilter = LogColumnPrefilter {
        min_severity: None,
        body_contains_lower: vec!["needle-xyz".into()],
        service_equals: Vec::new(),
        attr_equals: vec![("pod".into(), "p1".into())],
        exact: false,
        exact_with_lists: false,
        residual: Vec::new(),
    };
    let (from_sources, _) = Scanner::scan_logs_counted_prefiltered(
        before,
        LogScan {
            start_ns: 0,
            end_ns: i64::MAX,
            limit: usize::MAX,
            signal: LogParts {
                keep_newest: false,
                filter: Some(filter.clone()),
                prefilter: Some(prefilter.clone()),
                project: None,
            },
        },
    )
    .await
    .unwrap();
    let (from_merged, _) = Scanner::scan_logs_counted_prefiltered(
        vec![merged.clone()],
        LogScan {
            start_ns: 0,
            end_ns: i64::MAX,
            limit: usize::MAX,
            signal: LogParts {
                keep_newest: false,
                filter: Some(filter),
                prefilter: Some(prefilter),
                project: None,
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(from_sources.len(), 1);
    assert_eq!(
        from_merged
            .iter()
            .map(|l| l.timestamp_ns)
            .collect::<Vec<_>>(),
        from_sources
            .iter()
            .map(|l| l.timestamp_ns)
            .collect::<Vec<_>>()
    );

    // The output's skip index has one entry per 4096 rows of the output.
    let value = crate::storage::index_region::test_support::index_text_at(
        &merged.path,
        crate::storage::LOG_INDEX_FOOTER_KEY,
    )
    .expect("merged log block carries a skip index");
    let table = crate::storage::LogIndexTable::from_footer_value(&value).unwrap();
    let skip = crate::storage::LogSkipIndex::from_table(&table).unwrap();
    assert_eq!(skip.rows(), expected.len() as u64);
}

/// The merged block's WAL span covers its sources, so recovery does not replay
/// rows a block already holds, and its footer names the sources it replaces.
#[tokio::test]
async fn log_compaction_carries_the_wal_span_and_its_provenance() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let (index, _, sources) = log_window_fixture(dir.path(), true);
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let (index, pass) = run_log_pass(index, dir.path(), config).await;
    assert_eq!(pass.merges, 1);
    let merged = index.read().await.blocks[0].clone();
    // Sources carry (0,10), (10,20), (20,30): one contiguous span.
    assert_eq!(merged.wal_range, Some((0, 30)));
    assert_eq!(
        crate::storage::block_footer_wal_range(&merged.path).unwrap(),
        Some((0, 30))
    );
    let named = crate::storage::block_file::read_compacted_sources(&merged.path).unwrap();
    let mut named: Vec<_> = named
        .iter()
        .map(|p| p.file_name().unwrap().to_owned())
        .collect();
    let mut expected: Vec<_> = sources
        .iter()
        .map(|p| p.file_name().unwrap().to_owned())
        .collect();
    named.sort();
    expected.sort();
    assert_eq!(named, expected);
}

/// A merge that fails leaves the sources in place and reports no pending work.
#[tokio::test]
async fn failing_log_group_reports_no_pending_work() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let (index, _, sources) = log_window_fixture(dir.path(), false);
    // Corrupt one source so the merge cannot read it.
    fs::write(&sources[1], b"not parquet").unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let (index, pass) = run_log_pass(index, dir.path(), config).await;
    assert_eq!(pass.merges, 0);
    assert!(!pass.more_pending);
    assert_eq!(index.read().await.blocks.len(), 3);
}

fn trace_span(trace: u8, service: &str, start: i64) -> Span {
    let mut span = test_span(start);
    span.trace_id = [trace; 16];
    span.span_id = [(start % 251) as u8; 8];
    span.attributes = LabelSet::try_from_iter(vec![("service.name", service)]).unwrap();
    span
}

fn write_trace_block(
    path: &std::path::Path,
    spans: &[Span],
    wal: Option<(u64, u64)>,
) -> BlockMetadata {
    let chunk = StorageModel::traces_to_chunk(spans).unwrap();
    crate::storage::write_block_file(path, chunk, "uncompressed", None, 1_000, wal, None).unwrap();
    BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: spans.iter().map(|s| s.start_time_ns).min().unwrap(),
        end_timestamp_ns: spans.iter().map(|s| s.end_time_ns).max().unwrap(),
        row_count: spans.len(),
        size_bytes: fs::metadata(path).map(|m| m.len()).unwrap_or(0),
        metric_names: HashSet::new(),
        label_names: HashSet::from(["service.name".to_string()]),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: wal,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

async fn run_trace_pass(
    index: BlockIndex,
    dir: &std::path::Path,
) -> (
    Arc<RwLock<BlockIndex>>,
    crate::storage::stream_compactor::LevelPass,
) {
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.join("index.json")));
    let config = BlockConfig {
        data_dir: dir.to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let pass = crate::storage::stream_compactor::compact_traces_levels_pass_scoped(
        &index,
        &store,
        &config,
        &OwnershipRegistry::everything(),
    )
    .await
    .unwrap();
    (index, pass)
}

/// Every span of every trace survives the merge, a trace's spans are contiguous
/// in the output, and the output carries the sources' WAL span.
#[tokio::test]
async fn trace_compaction_keeps_every_span_and_groups_traces() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let base: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let mut sources = Vec::new();
    let mut expected: Vec<(u8, i64)> = Vec::new();
    for b in 0..3i64 {
        // Each block interleaves three traces across two services.
        let spans: Vec<Span> = (0..30i64)
            .map(|i| {
                let trace = (i % 3) as u8 + 1;
                let service = if trace == 2 { "web" } else { "api" };
                let start = base + b * 1_000 + i * 10;
                expected.push((trace, start));
                trace_span(trace, service, start)
            })
            .collect();
        let path = dir.path().join(format!("traces_{b}.parquet"));
        index.add(write_trace_block(
            &path,
            &spans,
            Some((b as u64 * 10, b as u64 * 10 + 10)),
        ));
        sources.push(path);
    }
    let (index, pass) = run_trace_pass(index, dir.path()).await;
    assert_eq!(pass.merges, 1);
    let blocks = index.read().await.blocks.to_vec();
    assert_eq!(blocks.len(), 1);
    let merged = &blocks[0];
    assert!(merged
        .path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("traces_l1_"));
    assert_eq!(merged.row_count, 90);
    assert_eq!(merged.wal_range, Some((0, 30)));

    let spans = Scanner::scan_traces(vec![merged.clone()], 0, i64::MAX, 1_000)
        .await
        .unwrap();
    let mut got: Vec<(u8, i64)> = spans
        .iter()
        .map(|span| (span.trace_id[0], span.start_time_ns))
        .collect();
    got.sort_unstable();
    expected.sort_unstable();
    assert_eq!(got, expected, "every span of every trace survives");

    // On disk the rows are ordered by (service, trace_id, start): each trace is
    // one contiguous run.
    let file = fs::File::open(&merged.path).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let mut order = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        for row in 0..batch.num_rows() {
            let span = StorageModel::row_to_span(&batch, row).unwrap();
            order.push((
                span.attributes.get("service.name").unwrap().to_string(),
                span.trace_id[0],
                span.start_time_ns,
            ));
        }
    }
    assert!(order.windows(2).all(|pair| pair[0] <= pair[1]));
    let mut seen = HashSet::new();
    let mut previous = None;
    for (_, trace, _) in &order {
        if previous != Some(*trace) {
            assert!(seen.insert(*trace), "trace {trace} is split across runs");
            previous = Some(*trace);
        }
    }
}

/// A source that cannot be read fails its group; the pass reports no pending
/// work, so the loop cannot spin on it.
#[tokio::test]
async fn failing_trace_group_reports_no_pending_work() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let base: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let mut paths = Vec::new();
    for b in 0..2i64 {
        let spans: Vec<Span> = (0..5i64)
            .map(|i| trace_span(1, "api", base + b * 100 + i))
            .collect();
        let path = dir.path().join(format!("traces_{b}.parquet"));
        index.add(write_trace_block(&path, &spans, None));
        paths.push(path);
    }
    fs::write(&paths[1], b"not parquet").unwrap();
    let (index, pass) = run_trace_pass(index, dir.path()).await;
    assert_eq!(pass.merges, 0);
    assert!(!pass.more_pending);
    assert_eq!(index.read().await.blocks.len(), 2);
}

/// A window larger than the memory cap merges only what fits, and the rest stays
/// as L0 for the next pass.
#[tokio::test]
async fn trace_compaction_group_never_exceeds_the_row_cap() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let base: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    for b in 0..3i64 {
        let spans: Vec<Span> = (0..5i64)
            .map(|i| trace_span(1, "api", base + b * 100 + i))
            .collect();
        let path = dir.path().join(format!("traces_{b}.parquet"));
        let mut meta = write_trace_block(&path, &spans, None);
        // Claim 900K rows: two blocks fit under the 2M cap, three do not.
        meta.row_count = 900_000;
        index.add(meta);
    }
    let (index, pass) = run_trace_pass(index, dir.path()).await;
    assert_eq!(pass.merges, 1);
    let blocks = index.read().await.blocks.to_vec();
    assert_eq!(blocks.len(), 2, "one merged block and one untouched L0");
    let merged_rows: usize = blocks
        .iter()
        .filter(|b| b.path.to_str().unwrap().contains("traces_l1_"))
        .map(|b| b.row_count)
        .sum();
    assert_eq!(merged_rows, 10, "two blocks of five spans merged");
}

/// A limited time-window scan returns the same spans from the compacted block
/// as from its sources, though the compacted block is not in time order.
#[tokio::test]
async fn limited_trace_scan_on_compacted_block_matches_the_sources() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let base: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let mut metas = Vec::new();
    for b in 0..3i64 {
        let spans: Vec<Span> = (0..20i64)
            .map(|i| trace_span((i % 4) as u8 + 1, "api", base + b * 1_000 + i * 10))
            .collect();
        let path = dir.path().join(format!("traces_{b}.parquet"));
        let meta = write_trace_block(&path, &spans, None);
        metas.push(meta.clone());
        index.add(meta);
    }
    let (index, _) = run_trace_pass(index, dir.path()).await;
    let merged = index.read().await.blocks.to_vec();
    assert_eq!(merged.len(), 1);

    for limit in [1usize, 7, 25, 60] {
        let from_sources = Scanner::scan_traces(metas.clone(), 0, i64::MAX, limit)
            .await
            .unwrap();
        let from_merged = Scanner::scan_traces(merged.clone(), 0, i64::MAX, limit)
            .await
            .unwrap();
        let key = |spans: &[Span]| -> Vec<(u8, i64)> {
            spans
                .iter()
                .map(|s| (s.trace_id[0], s.start_time_ns))
                .collect()
        };
        assert_eq!(key(&from_merged), key(&from_sources), "limit {limit}");
    }
}

/// A lone L0 beside a large L1 must still merge with it, even when the pair is
/// over the row cap, or the window never converges.
#[tokio::test]
async fn lone_trace_l0_absorbs_a_large_l1_over_the_row_cap() {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let base: i64 = 1_000_000_000 * 1_000;
    let mut index = BlockIndex::new(dir.path());
    let l1_spans: Vec<Span> = (0..5i64).map(|i| trace_span(1, "api", base + i)).collect();
    let l1_path = dir
        .path()
        .join(format!("traces_l1_{base}_{}_x.parquet", base + 5));
    let mut l1 = write_trace_block(&l1_path, &l1_spans, None);
    // Claim sizes that put the pair over the 2M cap and the L1 over the
    // exclusion threshold.
    l1.row_count = 1_500_000;
    index.add(l1);
    let l0_spans: Vec<Span> = (0..5i64)
        .map(|i| trace_span(2, "api", base + 100 + i))
        .collect();
    let l0_path = dir.path().join("traces_0.parquet");
    let mut l0 = write_trace_block(&l0_path, &l0_spans, None);
    l0.row_count = 1_000_000;
    index.add(l0);

    let (index, pass) = run_trace_pass(index, dir.path()).await;
    assert_eq!(pass.merges, 1);
    let blocks = index.read().await.blocks.to_vec();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].row_count, 10);
}

/// Writes a metric block whose series table is footer text, as blocks written
/// before the index region were.
fn write_legacy_footer_block(path: &std::path::Path, metric: &Metric) {
    let runs = [MetricRun {
        name: &metric.name,
        kind: metric.kind,
        resource: &metric.resource_attributes,
        points: metric.data_points.iter().collect(),
    }];
    let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
            SERIES_INDEX_FOOTER_KEY.to_string(),
            table.to_footer_value().unwrap(),
        )]))
        .build();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// One block with its index as footer text and one with an index region, in the
/// same window, merge into one block; a scan of the output equals a scan of the
/// two sources, and the output carries its index as a region.
#[tokio::test]
async fn a_footer_text_block_and_a_region_block_merge_and_scan_alike() {
    use crate::storage::index_region::{test_support::index_text_at, RegionPointer};
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let start: i64 = 1_000_000_000 * 1_000;
    let metric = |offset: i64, host: &str| Metric {
        name: "cpu".into(),
        kind: MetricKind::Gauge,
        data_points: (0..5)
            .map(|i| {
                DataPoint::new(
                    start + offset + i,
                    MetricValue::Double((offset + i) as f64),
                    LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
                )
                .unwrap()
            })
            .collect(),
        ..Default::default()
    };

    let legacy_path = dir.path().join("m_l0_legacy.parquet");
    let region_path = dir.path().join("m_l0_region.parquet");
    write_legacy_footer_block(&legacy_path, &metric(0, "a"));
    write_indexed_metrics_parquet(&region_path, &metric(100, "b"));
    // The two blocks use the two layouts: one footer value is the table itself,
    // the other a pointer to a region.
    let footer_value = |path: &std::path::Path| {
        let file = fs::File::open(path).unwrap();
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
            .and_then(|k| k.value.clone())
            .unwrap()
    };
    assert!(
        RegionPointer::from_footer_value(&footer_value(&legacy_path))
            .unwrap()
            .is_none()
    );
    assert!(
        RegionPointer::from_footer_value(&footer_value(&region_path))
            .unwrap()
            .is_some()
    );

    let meta = |path: &std::path::Path, offset: i64| BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: start + offset,
        end_timestamp_ns: start + offset + 4,
        row_count: 5,
        size_bytes: fs::metadata(path).unwrap().len(),
        metric_names: HashSet::from(["cpu".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    };
    let sources = vec![meta(&legacy_path, 0), meta(&region_path, 100)];
    let selector = crate::storage::SeriesSelector::all();
    let scan = |blocks: Vec<BlockMetadata>| {
        let mut points: Vec<_> = blocks
            .into_iter()
            .flat_map(|block| {
                Scanner::scan_block_filtered(block, "cpu", 0, i64::MAX, &selector)
                    .unwrap()
                    .points
            })
            .map(|p| {
                (
                    p.timestamp_ns,
                    p.labels.json_str().to_string(),
                    format!("{:?}", p.value),
                )
            })
            .collect::<Vec<_>>();
        points.sort();
        points
    };
    let before = scan(sources.clone());
    assert_eq!(before.len(), 10);

    let mut index = BlockIndex::new(dir.path());
    for source in &sources {
        index.add(source.clone());
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    let pass = crate::storage::stream_compactor::compact_metrics_levels_pass_scoped(
        &index,
        &store,
        &config,
        &OwnershipRegistry::everything(),
    )
    .await
    .unwrap();
    assert!(pass.merges >= 1);

    let blocks = index.read().await.blocks.to_vec();
    assert_eq!(blocks.len(), 1, "the two layouts merged into one block");
    let merged = blocks[0].clone();
    assert_eq!(merged.row_count, 10);
    assert_eq!(scan(vec![merged.clone()]), before);

    let text = index_text_at(&merged.path, SERIES_INDEX_FOOTER_KEY).expect("merged block indexed");
    let footer_value = {
        let file = fs::File::open(&merged.path).unwrap();
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
            .and_then(|k| k.value.clone())
            .unwrap()
    };
    assert!(
        RegionPointer::from_footer_value(&footer_value)
            .unwrap()
            .is_some(),
        "the merged block stores its index as a region"
    );
    assert!(crate::storage::SeriesTable::from_footer_value(&text).is_ok());
}

/// The Phase 3 exit: a block with a quarter of a million series carries a footer
/// under 1 MiB, because the series table is a region the footer points at.
#[test]
fn a_large_series_table_keeps_the_footer_small() {
    use crate::storage::index_region::RegionPointer;
    const SERIES: usize = 280_000;
    let dir = tempdir().unwrap();
    let path = dir.path().join("m_l0_big.parquet");

    // One metric, one point per series, each with distinct label values, built
    // directly through the table builder so the test does not hold 280K points.
    let mut builder = crate::storage::SeriesTableBuilder::new();
    builder.begin_metric("http_requests_total");
    for i in 0..SERIES {
        let labels = LabelSet::try_from_iter(vec![
            ("pod", format!("pod-{i}")),
            (
                "instance",
                format!("10.{}.{}.{}:9100", i >> 16, (i >> 8) & 0xff, i & 0xff),
            ),
            ("path", format!("/api/v1/resource/{}", i % 5_000)),
        ])
        .unwrap();
        builder.push_series(&labels, i as u64, 1, 1, 1);
    }
    let table = builder.finish();
    let batch = {
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![std::sync::Arc::new(
                arrow::array::Int64Array::from_iter_values(0..SERIES as i64),
            )],
        )
        .unwrap()
    };
    crate::storage::write_block_file(
        &path,
        batch,
        "uncompressed",
        None,
        100_000,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();

    let file = fs::File::open(&path).unwrap();
    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let footer_bytes: usize = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .map(|kv| {
            kv.iter()
                .map(|k| k.key.len() + k.value.as_deref().map_or(0, str::len))
                .sum()
        })
        .unwrap_or(0);
    let value = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
        .and_then(|k| k.value.clone())
        .unwrap();
    let pointer = RegionPointer::from_footer_value(&value)
        .unwrap()
        .expect("footer holds a pointer");
    eprintln!(
        "280K series: footer key/values {footer_bytes} B, index region {} B",
        pointer.length
    );
    assert!(
        footer_bytes < 1_024 * 1_024,
        "footer key/values are {footer_bytes} bytes"
    );
    assert!(footer_bytes < 1_024, "the footer holds only pointers");
    assert!(pointer.length > 100_000, "the region holds the table");

    // What opening the block costs: read and check the region, decode it to the
    // index text, parse it, build the queryable index.
    let file = fs::File::open(&path).unwrap();
    let started = std::time::Instant::now();
    let bytes = pointer.read(&file, file.metadata().unwrap().len()).unwrap();
    let read = started.elapsed();
    assert_eq!(pointer.v, crate::storage::index_region::REGION_ZSTD_VERSION);
    // The same parse in its stages. The region holds the zstd payload itself, so
    // there is no base64 stage; `base64_would_be` is what format 1 stored.
    let base64_would_be = bytes.len().div_ceil(3) * 4;
    {
        use std::io::Read;
        let t = std::time::Instant::now();
        let mut json = Vec::new();
        zstd::stream::read::Decoder::new(bytes.as_slice())
            .unwrap()
            .read_to_end(&mut json)
            .unwrap();
        let unzstd = t.elapsed();
        let t = std::time::Instant::now();
        let _table: crate::storage::SeriesTable = serde_json::from_slice(&json).unwrap();
        let from_json = t.elapsed();
        eprintln!(
            "280K series parse stages: zstd {unzstd:?}, json {from_json:?}; \
             region (zstd) {} B, base64 text would be {base64_would_be} B, json {} B",
            bytes.len(),
            json.len()
        );
    }
    let text = crate::storage::index_text(
        &file,
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            file.try_clone().unwrap(),
        )
        .unwrap()
        .metadata(),
        crate::storage::SERIES_INDEX_FOOTER_KEY,
    )
    .unwrap()
    .unwrap();
    let started = std::time::Instant::now();
    let parsed = crate::storage::SeriesTable::from_footer_value(&text).unwrap();
    let parse = started.elapsed();
    let started = std::time::Instant::now();
    let index = crate::storage::SeriesIndex::from_owned_table(parsed).unwrap();
    let build = started.elapsed();
    eprintln!(
        "280K series open cost: read+crc {read:?}, parse {parse:?}, build {build:?}, \
         parsed index {} B in memory",
        index.approx_bytes()
    );
    assert_eq!(index.series_count(), SERIES);
}

/// The raw-zstd region (format 2) is smaller than the base64 text (format 1) it
/// replaces, and a reader decodes both to the same index text.
#[test]
fn zstd_region_is_smaller_than_base64_and_reads_back_identically() {
    use crate::storage::index_region::{index_text, RegionPointer, REGION_ZSTD_VERSION};
    use crate::storage::series_index::COMPRESSED_FOOTER_PREFIX;
    let dir = tempdir().unwrap();
    let path = dir.path().join("m_l0_zstd.parquet");

    let mut builder = crate::storage::SeriesTableBuilder::new();
    builder.begin_metric("http_requests_total");
    for i in 0..5_000usize {
        let labels = LabelSet::try_from_iter(vec![
            ("pod", format!("pod-{i}")),
            ("instance", format!("10.0.{}.{}:9100", i >> 8, i & 0xff)),
        ])
        .unwrap();
        builder.push_series(&labels, i as u64, 1, 1, 1);
    }
    let table = builder.finish();
    let text = table.to_footer_value().unwrap();
    assert!(text.starts_with(COMPRESSED_FOOTER_PREFIX));

    let batch = {
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![std::sync::Arc::new(
                arrow::array::Int64Array::from_iter_values(0..5_000i64),
            )],
        )
        .unwrap()
    };
    crate::storage::write_block_file(
        &path,
        batch,
        "uncompressed",
        None,
        100_000,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();

    let file = fs::File::open(&path).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        file.try_clone().unwrap(),
    )
    .unwrap();
    let value = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| {
            kv.iter()
                .find(|k| k.key == crate::storage::SERIES_INDEX_FOOTER_KEY)
        })
        .and_then(|k| k.value.clone())
        .unwrap();
    let pointer = RegionPointer::from_footer_value(&value).unwrap().unwrap();
    assert_eq!(pointer.v, REGION_ZSTD_VERSION);
    assert!(
        (pointer.length as usize) < text.len(),
        "region {} B is not smaller than the {} B text",
        pointer.length,
        text.len()
    );
    let back = index_text(
        &file,
        reader.metadata(),
        crate::storage::SERIES_INDEX_FOOTER_KEY,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        crate::storage::SeriesTable::from_footer_value(&back).unwrap(),
        table
    );
}
