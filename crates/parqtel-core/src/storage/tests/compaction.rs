//! Compaction: merged blocks keep their data and their indexes.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::models::storage::MetricRun;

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
        });
    }
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
    Compactor::compact_once(&index, &store, &config)
        .await
        .unwrap();
    let merged = index.read().await.blocks[0].clone();
    assert_eq!(merged.row_count, 12);

    let file = fs::File::open(&merged.path).unwrap();
    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let text = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
        .and_then(|k| k.value.clone())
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
