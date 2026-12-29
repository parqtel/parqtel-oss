//! Block index: persistence, queries and reconciliation with the data directory.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

/// Writes one real block per signal, for the reconcile tests.
///
/// Uses the **production** filenames (`{start}_{end}_{uuid}.parquet` for
/// metrics, `logs_`/`traces_` prefixed otherwise), because reconcile uses
/// that prefix as a cheap signal hint before reading a footer.
fn write_one_of_each(dir: &std::path::Path) {
    let ts = 1000i64;
    write_metrics_parquet(
        &dir.join("1000_1001_metrics.parquet"),
        &[Metric {
            name: "cpu".into(),
            kind: MetricKind::Gauge,
            data_points: vec![
                DataPoint::new(ts, MetricValue::Double(1.0), LabelSet::default()).unwrap(),
                DataPoint::new(ts + 1, MetricValue::Double(2.0), LabelSet::default()).unwrap(),
            ],
            ..Default::default()
        }],
    );
    write_logs_parquet(
        &dir.join("logs_1000_1001_logs.parquet"),
        &[LogRecord::new(
            ts,
            ts,
            9,
            "INFO".into(),
            "hello".into(),
            LabelSet::default(),
            LabelSet::default(),
            [0u8; 16],
            [0u8; 8],
            0,
            "".into(),
            "".into(),
        )],
    );
    write_traces_parquet(
        &dir.join("traces_1000_1050_traces.parquet"),
        &[test_span(ts)],
    );
}

/// The failure this exists to prevent: the sidecar is lost while the blocks
/// remain. Every query would silently return nothing.
#[test]
fn reconcile_adopts_blocks_the_index_never_heard_of() {
    let dir = tempdir().unwrap();
    write_one_of_each(dir.path());

    // An index that knows about none of them, as if index.json were lost.
    let mut index = BlockIndex::new(dir.path());
    assert_eq!(index.total_blocks(), 0);

    let stats = reconcile(&mut index, SignalType::Metrics).unwrap();
    assert_eq!(stats.adopted, 1, "the metrics block must be adopted");
    assert_eq!(stats.dropped, 0);
    assert_eq!(index.total_blocks(), 1);

    let meta = &index.blocks[0];
    assert_eq!(meta.row_count, 2, "row count comes from the footer");
    assert_eq!(meta.signal_type, SignalType::Metrics);
    assert!(meta.size_bytes > 0);
    assert!(
        meta.start_timestamp_ns <= meta.end_timestamp_ns,
        "timestamps recovered from the timestamp column's statistics"
    );
    assert!(
        meta.metric_names.is_empty(),
        "a recovered block must not claim a name set it cannot know; an \
         empty set means 'unknown' and keeps the block visible. Got {:?}",
        meta.metric_names
    );
}

/// Signals share a data directory, so reconciliation must not adopt another
/// signal's blocks.
#[test]
fn reconcile_only_adopts_its_own_signal() {
    let dir = tempdir().unwrap();
    write_one_of_each(dir.path());
    for (signal, expect) in [
        (SignalType::Metrics, 1usize),
        (SignalType::Logs, 1),
        (SignalType::Traces, 1),
    ] {
        let mut index = BlockIndex::new(dir.path());
        let stats = reconcile(&mut index, signal).unwrap();
        assert_eq!(stats.adopted, expect, "wrong adoption for {signal:?}");
        assert_eq!(index.total_blocks(), expect);
        assert_eq!(index.blocks[0].signal_type, signal);
    }
}

/// Entries whose file has gone must be dropped, or queries will try to open
/// files that no longer exist.
#[test]
fn reconcile_drops_entries_whose_file_vanished() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("metrics.parquet");
    write_metrics_parquet(
        &path,
        &[Metric {
            name: "cpu".into(),
            kind: MetricKind::Gauge,
            data_points: vec![
                DataPoint::new(1000, MetricValue::Double(1.0), LabelSet::default()).unwrap(),
            ],
            ..Default::default()
        }],
    );
    let mut index = BlockIndex::new(dir.path());
    index.add(BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: 1000,
        end_timestamp_ns: 1000,
        row_count: 1,
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    assert_eq!(index.total_blocks(), 1);

    fs::remove_file(&path).unwrap();
    let stats = reconcile(&mut index, SignalType::Metrics).unwrap();
    assert_eq!(stats.dropped, 1);
    assert_eq!(index.total_blocks(), 0);
}

/// The normal case must cost one read_dir and no footer parsing.
#[test]
fn reconcile_is_a_noop_when_the_index_already_agrees() {
    let dir = tempdir().unwrap();
    write_one_of_each(dir.path());
    let mut index = BlockIndex::new(dir.path());
    reconcile(&mut index, SignalType::Metrics).unwrap();
    let before = index.blocks.clone();

    let stats = reconcile(&mut index, SignalType::Metrics).unwrap();
    assert_eq!(stats.adopted, 0);
    assert_eq!(stats.dropped, 0);
    assert_eq!(
        stats.scanned, 0,
        "no footer should be read when the index already agrees"
    );
    assert_eq!(index.blocks.len(), before.len());
}

/// Adopted blocks must be queryable, which means the sorted-by-start
/// invariant `query` binary-searches on has to hold afterwards.
#[test]
fn reconcile_restores_the_sorted_invariant() {
    let dir = tempdir().unwrap();
    for i in 0..4i64 {
        let ts = 1000 + i * 100;
        write_metrics_parquet(
            &dir.path().join(format!("b{i}.parquet")),
            &[Metric {
                name: format!("cpu{i}"),
                kind: MetricKind::Gauge,
                data_points: vec![DataPoint::new(
                    ts,
                    MetricValue::Double(1.0),
                    LabelSet::default(),
                )
                .unwrap()],
                ..Default::default()
            }],
        );
    }
    let mut index = BlockIndex::new(dir.path());
    let stats = reconcile(&mut index, SignalType::Metrics).unwrap();
    assert_eq!(stats.adopted, 4);

    // A recovered block has no name set, so a name query must still find
    // it - that is the whole point of treating empty as "unknown".
    assert_eq!(
        index.query(0, i64::MAX, Some("cpu2")).len(),
        4,
        "a name query must still match blocks whose metric names are unknown"
    );
    let starts: Vec<i64> = index.blocks.iter().map(|b| b.start_timestamp_ns).collect();
    let mut sorted = starts.clone();
    sorted.sort_unstable();
    assert_eq!(starts, sorted, "query relies on this ordering");
    // And a range query over the whole span finds them all.
    assert_eq!(index.query(0, i64::MAX, None).len(), 4);
}

#[tokio::test]
async fn test_index_persistence() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    index.add(BlockMetadata {
        path: dir.path().join("b1.parquet"),
        start_timestamp_ns: 100,
        end_timestamp_ns: 200,
        row_count: 10,
        size_bytes: 100,
        metric_names: HashSet::from(["m1".into()]),
        label_names: HashSet::from(["l1".into()]),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });

    // `add` is in-memory only; persistence is the store's job.
    let store = BlockIndexStore::new(&index);
    store.mark_dirty();
    persist_blocking(&index, &store).unwrap();

    let mut index2 = BlockIndex::new(dir.path());
    index2.load().unwrap();
    assert_eq!(index2.total_blocks(), 1);
}

#[tokio::test]
async fn test_index_query_time_range() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    index.add(BlockMetadata {
        path: dir.path().join("b1.parquet"),
        start_timestamp_ns: 100,
        end_timestamp_ns: 200,
        row_count: 10,
        size_bytes: 100,
        metric_names: HashSet::from(["m1".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    index.add(BlockMetadata {
        path: dir.path().join("b2.parquet"),
        start_timestamp_ns: 300,
        end_timestamp_ns: 400,
        row_count: 10,
        size_bytes: 100,
        metric_names: HashSet::from(["m2".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });

    assert_eq!(index.query(150, 250, None).len(), 1);
    assert_eq!(index.query(0, 500, None).len(), 2);
    assert_eq!(index.query(0, 500, Some("m1")).len(), 1);
}

#[tokio::test]
async fn test_index_remove() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    let path = dir.path().join("b1.parquet");
    index.add(BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: 100,
        end_timestamp_ns: 200,
        row_count: 10,
        size_bytes: 100,
        metric_names: HashSet::from(["m1".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    assert_eq!(index.total_blocks(), 1);
    index.remove(&path);
    assert_eq!(index.total_blocks(), 0);
}

#[tokio::test]
async fn test_index_stats() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    index.add(BlockMetadata {
        path: dir.path().join("b1.parquet"),
        start_timestamp_ns: 100,
        end_timestamp_ns: 200,
        row_count: 10,
        size_bytes: 500,
        metric_names: HashSet::from(["m1".into(), "m2".into()]),
        label_names: HashSet::from(["env".into()]),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    assert_eq!(index.total_rows(), 10);
    assert_eq!(index.total_bytes(), 500);
    assert_eq!(index.all_metrics().len(), 2);
    assert_eq!(index.all_labels().len(), 1);
}

/// A block adopted after a crash, with no index entry, still names its services:
/// the series table in its footer lists them. Dataset stats stay available
/// instead of switching off until retention drops the block. A block without the
/// table (written by an older version) stays unknown.
#[tokio::test]
async fn reconcile_recovers_services_from_the_series_table() {
    use std::sync::Arc;
    use tokio::sync::RwLock;
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    let mut source = BlockIndex::new(dir.path());
    for (b, service) in ["api", "web"].into_iter().enumerate() {
        let b = b as i64;
        let path = dir.path().join(format!("m{b}.parquet"));
        write_metrics_parquet(
            &path,
            &[Metric {
                name: "cpu".into(),
                kind: MetricKind::Gauge,
                resource_attributes: LabelSet::try_from_iter(vec![("service.name", service)])
                    .unwrap(),
                data_points: vec![DataPoint::new(
                    b + 1,
                    MetricValue::Double(1.0),
                    LabelSet::default(),
                )
                .unwrap()],
                ..Default::default()
            }],
        );
        source.add(BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: b + 1,
            end_timestamp_ns: b + 1,
            row_count: 1,
            size_bytes: fs::metadata(&path).unwrap().len(),
            metric_names: HashSet::from(["cpu".to_string()]),
            label_names: HashSet::new(),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: Some(BTreeSet::from([service.to_string()])),
            log_counts: None,
            source_crc: None,
        });
    }
    let source = Arc::new(RwLock::new(source));
    Compactor::compact_once(&source, &store, &config)
        .await
        .unwrap();
    assert_eq!(source.read().await.total_blocks(), 1);

    // The sidecar never made it to disk: a fresh index knows nothing.
    let mut lost = BlockIndex::new(dir.path());
    let stats = reconcile(&mut lost, SignalType::Metrics).unwrap();
    assert_eq!(stats.adopted, 1);
    assert_eq!(
        lost.blocks[0].services,
        Some(BTreeSet::from(["api".to_string(), "web".to_string()]))
    );
    assert_eq!(lost.dataset_stats("api").unwrap().blocks, 1);
    assert_eq!(lost.dataset_stats("web").unwrap().blocks, 1);
    assert_eq!(lost.dataset_stats("db").unwrap().blocks, 0);

    // A block with no series table cannot say, and is reported unknown.
    let old = tempdir().unwrap();
    write_one_of_each(old.path());
    let mut index = BlockIndex::new(old.path());
    reconcile(&mut index, SignalType::Metrics).unwrap();
    assert_eq!(index.blocks[0].services, None);
    assert_eq!(index.dataset_stats("api"), Err(1));
}

fn span_block(name: &str, start: i64, end: i64) -> BlockMetadata {
    BlockMetadata {
        path: std::path::PathBuf::from(name),
        start_timestamp_ns: start,
        end_timestamp_ns: end,
        row_count: 1,
        size_bytes: 1,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

/// `query` must return exactly what a linear scan returns, through every kind of
/// change to the index: adds, removals, retains and replaces that keep the block
/// count the same. A wide old block among narrow later ones is the case that
/// makes end times non-monotonic, and the one a stale lower bound would drop.
#[test]
fn query_matches_a_linear_scan_through_same_length_edits() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    let linear = |index: &BlockIndex, start: i64, end: i64| -> Vec<std::path::PathBuf> {
        index
            .blocks
            .iter()
            .filter(|b| b.start_timestamp_ns <= end && b.end_timestamp_ns >= start)
            .map(|b| b.path.clone())
            .collect()
    };
    let queried = |index: &BlockIndex, start: i64, end: i64| -> Vec<std::path::PathBuf> {
        index
            .query(start, end, None)
            .into_iter()
            .map(|b| b.path)
            .collect()
    };
    let windows = [(0, 50), (95, 105), (150, 160), (400, 410), (0, i64::MAX)];
    let check = |index: &BlockIndex| {
        for (s, e) in windows {
            assert_eq!(queried(index, s, e), linear(index, s, e), "window {s}..{e}");
        }
    };

    for i in 0..10 {
        index.add(span_block(&format!("n{i}"), i * 100, i * 100 + 10));
    }
    check(&index);

    // Drop three narrow blocks, then add three: the same length with different
    // contents. One added block is wide and old, so it overlaps late windows.
    index.retain(|b| !["n2", "n4", "n6"].contains(&b.path.to_str().unwrap()));
    assert_eq!(index.blocks.len(), 7);
    index.add(span_block("wide", 5, 1_000_000));
    index.add(span_block("a", 1_500, 1_510));
    index.add(span_block("b", 1_600, 1_610));
    assert_eq!(index.blocks.len(), 10);
    check(&index);
    assert!(
        queried(&index, 400, 410).contains(&std::path::PathBuf::from("wide")),
        "the wide block reaches a window far past its start"
    );

    // A replace that swaps one block for another of the same length.
    index.replace(
        &[std::path::PathBuf::from("wide")],
        Some(span_block("narrow", 5, 20)),
    );
    check(&index);
    assert!(!queried(&index, 400, 410).contains(&std::path::PathBuf::from("narrow")));

    index.remove(std::path::Path::new("n0"));
    check(&index);
}

/// Randomised version of the equivalence check: many interleaved adds, removals,
/// retains and replaces (including a very wide old block), and windows whose edges
/// sit exactly on a block's start or end, which is where a `<` against `<=` slip in
/// the end-time bound would drop a block. Deterministic, so a failure reproduces.
#[test]
fn query_matches_a_linear_scan_over_random_edits_and_edge_windows() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = |bound: i64| -> i64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as i64
    };
    let mut serial = 0u32;
    for round in 0..300 {
        match next(5) {
            0 | 1 => {
                let start = next(10_000);
                // Mostly narrow, sometimes very wide, so end times are not monotonic.
                let width = if next(20) == 0 {
                    next(1_000_000)
                } else {
                    next(300)
                };
                serial += 1;
                index.add(span_block(&format!("b{serial}"), start, start + width));
            }
            2 => {
                let cut = next(10_000);
                index.retain(|b| b.start_timestamp_ns >= cut || b.end_timestamp_ns > cut + 500);
            }
            3 => {
                if let Some(victim) = index
                    .blocks
                    .get(next(index.blocks.len().max(1) as i64) as usize)
                {
                    let victim = victim.path.clone();
                    let start = next(10_000);
                    serial += 1;
                    index.replace(
                        &[victim],
                        Some(span_block(&format!("r{serial}"), start, start + next(300))),
                    );
                }
            }
            _ => {
                if let Some(victim) = index
                    .blocks
                    .get(next(index.blocks.len().max(1) as i64) as usize)
                {
                    let victim = victim.path.clone();
                    index.remove(&victim);
                }
            }
        }
        // Windows on random points and on the exact edges of existing blocks.
        let mut windows = vec![(next(11_000), 0i64)];
        windows[0].1 = windows[0].0 + next(2_000);
        for b in index.blocks.iter().take(8) {
            windows.push((b.end_timestamp_ns, b.end_timestamp_ns));
            windows.push((b.start_timestamp_ns, b.start_timestamp_ns));
            windows.push((b.end_timestamp_ns + 1, b.end_timestamp_ns + 5));
            windows.push((b.start_timestamp_ns - 5, b.start_timestamp_ns - 1));
        }
        for (s, e) in windows {
            let want: Vec<_> = index
                .blocks
                .iter()
                .filter(|b| b.start_timestamp_ns <= e && b.end_timestamp_ns >= s)
                .map(|b| b.path.clone())
                .collect();
            let got: Vec<_> = index
                .query(s, e, None)
                .into_iter()
                .map(|b| b.path)
                .collect();
            assert_eq!(got, want, "round {round}, window {s}..{e}");
        }
    }
    assert!(serial > 100, "the run exercised many blocks");
}
