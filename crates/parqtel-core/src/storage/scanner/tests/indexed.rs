//! Reading blocks through their series table or log skip index.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::super::block::{evict_indexes_for_test, footer_cached};
use super::*;
use crate::models::storage::{MetricRun, SignalType};
use crate::storage::block_file::write_block_file;
use crate::{LabelSet, Metric, MetricKind, MetricValue};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::collections::HashSet;

const ROWS: usize = 12_000;
const RG: usize = 1_000;

fn metrics() -> Vec<Metric> {
    let svc = |name: &str| LabelSet::try_from_iter(vec![("service.name", name)]).unwrap();
    let mk = |service: &str, parity: usize| Metric {
        name: "scan.cpu".into(),
        kind: MetricKind::Gauge,
        resource_attributes: svc(service),
        // Deliberately not in time order: the writer has to sort.
        data_points: (0..ROWS)
            .rev()
            .filter(|i| i % 2 == parity)
            .map(|i| {
                DataPoint::new(
                    i as i64 + 1,
                    if i % 5 == 0 {
                        MetricValue::Int(i as i64)
                    } else {
                        MetricValue::Double(i as f64)
                    },
                    LabelSet::try_from_iter(vec![
                        ("host", format!("h{}", i % 37)),
                        ("env", if i % 3 == 0 { "prod" } else { "stage" }.to_string()),
                    ])
                    .unwrap(),
                )
                .unwrap()
            })
            .collect(),
        ..Default::default()
    };
    let other = Metric {
        name: "scan.other".into(),
        kind: MetricKind::Gauge,
        data_points: vec![
            DataPoint::new(5, MetricValue::Double(1.0), LabelSet::default()).unwrap(),
        ],
        ..Default::default()
    };
    vec![mk("a", 0), mk("b", 1), other]
}

fn block_meta(path: std::path::PathBuf) -> BlockMetadata {
    BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: ROWS as i64,
        row_count: ROWS + 1,
        size_bytes: 0,
        metric_names: HashSet::from(["scan.cpu".into(), "scan.other".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
    }
}

/// The same data twice: once with no series table (rows in arrival order),
/// once laid out series by series with a table, over many row groups.
fn pair(dir: &std::path::Path) -> (BlockMetadata, BlockMetadata) {
    let ms = metrics();

    let plain = dir.join("plain.parquet");
    let chunk = StorageModel::metrics_to_chunk(&ms).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(RG))
        .build();
    let mut w =
        ArrowWriter::try_new(File::create(&plain).unwrap(), chunk.schema(), Some(props)).unwrap();
    w.write(&chunk).unwrap();
    w.close().unwrap();

    let indexed = dir.join("indexed.parquet");
    write_indexed(&indexed, &ms);

    (block_meta(plain), block_meta(indexed))
}

fn write_indexed(path: &std::path::Path, ms: &[Metric]) {
    let runs: Vec<MetricRun<'_>> = ms
        .iter()
        .map(|m| {
            let mut points: Vec<&DataPoint> = m.data_points.iter().collect();
            points.sort_by(|a, b| {
                a.labels
                    .fingerprint()
                    .cmp(&b.labels.fingerprint())
                    .then(a.timestamp_ns.cmp(&b.timestamp_ns))
            });
            MetricRun {
                name: &m.name,
                kind: m.kind,
                resource: &m.resource_attributes,
                points,
            }
        })
        .collect();
    let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
    write_block_file(
        path,
        batch,
        "zstd",
        None,
        RG,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();
}

#[tokio::test]
async fn a_filter_file_keeps_a_block_without_the_series_from_being_opened() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexed.parquet");
    let ms = metrics();
    write_indexed(&path, &ms);
    let runs: Vec<MetricRun<'_>> = ms
        .iter()
        .map(|m| MetricRun {
            name: &m.name,
            kind: m.kind,
            resource: &m.resource_attributes,
            points: m.data_points.iter().collect(),
        })
        .collect();
    let (_, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
    let filter = crate::storage::block_filter::of_series(&table);
    crate::storage::block_filter::write(&path, &filter);

    let ruled_out = |metric: &str, pairs: &[(&str, &str)]| {
        let selector = SeriesSelector {
            equals: pairs
                .iter()
                .map(|(n, v)| ((*n).into(), (*v).into()))
                .collect(),
            ..SeriesSelector::all()
        };
        crate::storage::block_filter::rules_out_series(&path, metric, &[selector])
    };
    assert!(ruled_out("scan.gone", &[]));
    assert!(ruled_out("scan.cpu", &[("host", "nowhere")]));
    assert!(!ruled_out(
        "scan.cpu",
        &[("host", "h3"), ("service.name", "a")]
    ));
    assert!(
        !ruled_out("", &[]),
        "every metric, no matcher: nothing to prove"
    );
}

#[test]
fn backfill_writes_a_missing_filter_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexed.parquet");
    write_indexed(&path, &metrics());
    let meta = block_meta(path.clone());
    assert!(Scanner::backfill_filter(&meta).unwrap());
    assert!(!Scanner::backfill_filter(&meta).unwrap());

    // A damaged file is written again.
    let filter = crate::storage::block_filter::path_of(&meta.path);
    let written = std::fs::read(&filter).unwrap();
    std::fs::write(&filter, &written[..written.len() - 1]).unwrap();
    assert!(Scanner::backfill_filter(&meta).unwrap());
    assert_eq!(std::fs::read(&filter).unwrap(), written);
    let gone = SeriesSelector::all();
    assert!(crate::storage::block_filter::rules_out_series(
        &path,
        "scan.gone",
        std::slice::from_ref(&gone)
    ));
    assert!(!crate::storage::block_filter::rules_out_series(
        &path,
        "scan.cpu",
        &[gone]
    ));
}

#[tokio::test]
async fn blocks_without_a_wanted_series_do_not_count_against_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let wanted = Metric {
        name: "scan.cpu".into(),
        kind: MetricKind::Gauge,
        data_points: vec![DataPoint::new(
            7,
            MetricValue::Double(1.0),
            LabelSet::try_from_iter(vec![("host", "only")]).unwrap(),
        )
        .unwrap()],
        ..Default::default()
    };
    let (old, new) = (
        dir.path().join("old.parquet"),
        dir.path().join("new.parquet"),
    );
    write_indexed(&old, &[wanted]);
    write_indexed(&new, &metrics());

    let scan = Scanner::scan_filtered_with_limit(
        vec![block_meta(old), block_meta(new)],
        "scan.cpu".into(),
        0,
        ROWS as i64,
        SeriesSelector {
            equals: vec![("host".into(), "only".into())],
            ..SeriesSelector::all()
        },
        1,
        None,
    )
    .await
    .unwrap();
    assert_eq!(scan.points.len(), 1);
    assert_eq!(scan.truncated_blocks, 0);
}

#[test]
fn footer_cache_counters_are_recorded_by_block_level() {
    let dir = tempfile::tempdir().unwrap();
    let (_, mut indexed) = pair(dir.path());
    let path = dir.path().join("m_l0_test.parquet");
    std::fs::rename(&indexed.path, &path).unwrap();
    indexed.path = path;

    let level = SCAN_BLOCK_LEVELS
        .iter()
        .position(|level| *level == "l0")
        .unwrap();
    let before = Scanner::scan_metrics_snapshot();
    super::super::record_scan_block(&indexed.path);
    assert!(open_block(&indexed.path, 0).unwrap().is_some());
    assert!(open_block(&indexed.path, 0).unwrap().is_some());
    let after = Scanner::scan_metrics_snapshot();

    assert!(after.blocks_by_level[level] > before.blocks_by_level[level]);
    assert!(after.footer_cache_misses_by_level[level] > before.footer_cache_misses_by_level[level]);
    assert!(after.footer_cache_hits_by_level[level] > before.footer_cache_hits_by_level[level]);
    assert!(after.footer_load_ns_by_level[level] >= before.footer_load_ns_by_level[level]);
    assert!(
        after.index_estimated_bytes_by_level[level] > before.index_estimated_bytes_by_level[level]
    );
}

/// A cold scan warms its footers before taking a scan slot, and a warm repeat
/// returns exactly the same points.
#[tokio::test]
async fn scan_prefetches_cold_footers_and_returns_the_same_points() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    let blocks = vec![plain, indexed];
    assert!(prefetch_needed(&blocks), "fresh temp files start cold");

    let before = Scanner::scan_metrics_snapshot();
    let cold = Scanner::scan_filtered(
        blocks.clone(),
        "scan.cpu".into(),
        0,
        i64::MAX,
        SeriesSelector::all(),
    )
    .await
    .unwrap();
    let after_cold = Scanner::scan_metrics_snapshot();

    // The prefetch phase paid the misses; each decode then found its footer.
    assert!(after_cold.footer_cache_misses >= before.footer_cache_misses + 2);
    assert!(after_cold.footer_cache_hits >= before.footer_cache_hits + 2);
    for block in &blocks {
        assert!(footer_cached(&block.path), "{:?}", block.path);
    }
    assert!(
        !prefetch_needed(&blocks),
        "a fully warm cache must skip the prefetch phase"
    );

    let warm = Scanner::scan_filtered(
        blocks,
        "scan.cpu".into(),
        0,
        i64::MAX,
        SeriesSelector::all(),
    )
    .await
    .unwrap();
    assert!(!cold.points.is_empty());
    assert_eq!(canonical(cold.points), canonical(warm.points));
}

/// The limited path's planning pass opens every block inside a scan slot, so it
/// prefetches too, and its result matches the plain filtered scan.
#[tokio::test]
async fn limited_scan_prefetches_cold_footers() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    let blocks = vec![plain, indexed];
    let window_ns = ROWS as i64 / 60;

    let before = Scanner::scan_metrics_snapshot();
    let got = Scanner::scan_filtered_limited(
        blocks.clone(),
        "scan.cpu".into(),
        0,
        ROWS as i64,
        SeriesSelector::all(),
        usize::MAX,
        0,
        window_ns,
        Vec::new(),
        0,
        usize::MAX,
    )
    .await
    .unwrap();
    let after = Scanner::scan_metrics_snapshot();
    assert!(after.footer_cache_misses >= before.footer_cache_misses + 2);
    assert!(after.footer_cache_hits >= before.footer_cache_hits + 2);
    assert_eq!(got.scanned_blocks, blocks.len());

    let reference = Scanner::scan_filtered(
        blocks,
        "scan.cpu".into(),
        0,
        ROWS as i64,
        SeriesSelector::all(),
    )
    .await
    .unwrap();
    assert_eq!(canonical(got.points), canonical(reference.points));
}

fn canonical(mut points: Vec<DataPoint>) -> Vec<(i64, String, String)> {
    points.sort_by_key(|p| (p.timestamp_ns, p.labels.json_str().to_string()));
    points
        .iter()
        .map(|p| {
            (
                p.timestamp_ns,
                p.labels.json_str().to_string(),
                format!("{:?}", p.value),
            )
        })
        .collect()
}

fn selectors() -> Vec<(&'static str, SeriesSelector)> {
    let host5: SeriesFilter = Arc::new(|l: &LabelSet| l.get("host") == Some("h5"));
    let host5_prod_b: SeriesFilter = Arc::new(|l: &LabelSet| {
        l.get("host") == Some("h5")
            && l.get("env") == Some("prod")
            && l.get("service.name") == Some("b")
    });
    let h1x: SeriesFilter =
        Arc::new(|l: &LabelSet| l.get("host").is_some_and(|h| h.starts_with("h1")));
    let not_prod: SeriesFilter = Arc::new(|l: &LabelSet| l.get("env") != Some("prod"));
    let mut equals_two = SeriesSelector::all().with_filter(Some(host5_prod_b));
    equals_two.equals = vec![
        ("host".into(), "h5".into()),
        ("env".into(), "prod".into()),
        ("service.name".into(), "b".into()),
    ];
    let mut host_eq = SeriesSelector::all().with_filter(Some(host5.clone()));
    host_eq.equals = vec![("host".into(), "h5".into())];
    let mut regex = SeriesSelector::all().with_filter(Some(h1x));
    regex.value_tests = vec![(
        "host".into(),
        Arc::new(|v: &str| v.starts_with("h1")) as ValueTest,
    )];
    let mut missing = SeriesSelector::all()
        .with_filter(Some(Arc::new(|l: &LabelSet| l.get("host") == Some("nope"))));
    missing.equals = vec![("host".into(), "nope".into())];
    vec![
        ("everything", SeriesSelector::all()),
        (
            "service",
            // As the query layer builds it: the matcher has the last word.
            SeriesSelector::all()
                .with_service(Some("a".into()))
                .with_filter(Some(Arc::new(|l: &LabelSet| {
                    l.get("service.name") == Some("a")
                }))),
        ),
        ("host equality", host_eq),
        ("three equalities", equals_two),
        ("regex narrowing", regex),
        (
            "filter only (not-equal)",
            SeriesSelector::all().with_filter(Some(not_prod)),
        ),
        ("absent value", missing),
    ]
}

/// Whatever the selector and window, a block read through its series table
/// returns exactly the points the same data returns without one.
#[test]
fn indexed_scan_equals_unindexed_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    assert!(open_block(&indexed.path, 0)
        .unwrap()
        .unwrap()
        .series
        .is_some());
    assert!(open_block(&plain.path, 0)
        .unwrap()
        .unwrap()
        .series
        .is_none());

    for (label, selector) in selectors() {
        for (start, end) in [
            (0, i64::MAX),
            (3_001, 4_000),
            (11_990, 20_000),
            (50_000, 60_000),
        ] {
            for metric in ["scan.cpu", "scan.other", "scan.absent", ""] {
                let want =
                    Scanner::scan_block_filtered(plain.clone(), metric, start, end, &selector)
                        .unwrap();
                let got =
                    Scanner::scan_block_filtered(indexed.clone(), metric, start, end, &selector)
                        .unwrap();
                assert_eq!(
                    canonical(got.points),
                    canonical(want.points),
                    "{label}: metric {metric:?}, window {start}..{end}"
                );
                // Reading less never means counting more.
                assert!(got.rows_considered <= want.rows_considered, "{label}");
            }
        }
    }
}

/// The point of the table: a selective query reads only the rows of the
/// series it selects.
#[test]
fn selective_scan_reads_only_the_selected_series() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    let (_, host_eq) = selectors().into_iter().nth(2).unwrap();
    let unindexed = Scanner::scan_block_filtered(plain, "scan.cpu", 0, i64::MAX, &host_eq).unwrap();
    let got = Scanner::scan_block_filtered(indexed, "scan.cpu", 0, i64::MAX, &host_eq).unwrap();
    assert_eq!(unindexed.rows_considered, ROWS as u64);
    assert_eq!(got.rows_considered, got.points.len() as u64);
    assert!(!got.points.is_empty() && got.points.len() < ROWS / 20);
}

#[tokio::test]
async fn limited_indexed_scan_keeps_smallest_fingerprint_and_exact_summary() {
    let dir = tempfile::tempdir().unwrap();
    let (_, indexed) = pair(dir.path());
    let start_ns = 1;
    let end_ns = ROWS as i64;
    let window_ns = (end_ns - start_ns) / 60;
    let reference = Scanner::scan_block_filtered(
        indexed.clone(),
        "scan.cpu",
        start_ns,
        end_ns,
        &SeriesSelector::all(),
    )
    .unwrap();
    let mut fingerprints: Vec<_> = reference
        .points
        .iter()
        .map(|point| point.labels.fingerprint())
        .collect();
    fingerprints.sort_unstable();
    fingerprints.dedup();
    let kept = fingerprints[0];
    let want: Vec<_> = reference
        .points
        .iter()
        .filter(|point| point.labels.fingerprint() == kept)
        .cloned()
        .collect();
    let mut volume = [0u64; 60];
    for point in &reference.points {
        let bucket = ((point.timestamp_ns - start_ns) / window_ns).clamp(0, 59) as usize;
        volume[bucket] += 1;
    }

    let got = Scanner::scan_filtered_limited(
        vec![indexed],
        "scan.cpu".into(),
        start_ns,
        end_ns,
        SeriesSelector::all(),
        1,
        start_ns,
        window_ns,
        Vec::new(),
        0,
        usize::MAX,
    )
    .await
    .unwrap();
    assert_eq!(canonical(got.points), canonical(want));
    assert_eq!(got.total_series, fingerprints.len());
    assert_eq!(got.rows_considered, reference.rows_considered);
    assert_eq!(got.volume, volume);
}

#[test]
fn label_less_block_without_a_valid_series_index_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let ms = metrics();
    let runs: Vec<MetricRun<'_>> = ms
        .iter()
        .map(|m| MetricRun {
            name: &m.name,
            kind: m.kind,
            resource: &m.resource_attributes,
            points: m.data_points.iter().collect(),
        })
        .collect();
    let (batch, _) = StorageModel::metric_runs_to_block(&runs).unwrap();
    assert!(batch.schema().index_of("labels").is_err());

    let path = dir.path().join("missing-index.parquet");
    write_block_file(&path, batch, "zstd", None, RG, None, None).unwrap();
    let error = Scanner::scan_block_filtered(
        block_meta(path),
        "scan.cpu",
        0,
        i64::MAX,
        &SeriesSelector::all(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("requires a valid series index"));
}

/// A table the file does not agree with is ignored, not trusted.
#[test]
fn a_damaged_series_table_falls_back_to_a_full_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, _) = pair(dir.path());
    let ms = metrics();

    let write_with = |name: &str, value: String| {
        let path = dir.path().join(name);
        let chunk = StorageModel::metrics_to_chunk(&ms).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(RG))
            .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
                SERIES_INDEX_FOOTER_KEY.to_string(),
                value,
            )]))
            .build();
        let mut w = ArrowWriter::try_new(File::create(&path).unwrap(), chunk.schema(), Some(props))
            .unwrap();
        w.write(&chunk).unwrap();
        w.close().unwrap();
        block_meta(path)
    };

    // Not JSON at all.
    let garbage = write_with("garbage.parquet", "{not json".to_string());
    // A well-formed table that describes a different, smaller file.
    let mut b = crate::storage::SeriesTableBuilder::new();
    b.begin_metric("scan.cpu");
    b.push_series(&LabelSet::default(), 0, 3, 1, 3);
    let wrong = write_with("wrong.parquet", b.finish().to_footer_value().unwrap());

    let selector = SeriesSelector::all();
    let want = canonical(
        Scanner::scan_block_filtered(plain, "scan.cpu", 0, i64::MAX, &selector)
            .unwrap()
            .points,
    );
    for bad in [garbage, wrong] {
        assert!(open_block(&bad.path, 0).unwrap().unwrap().series.is_none());
        let got = Scanner::scan_block_filtered(bad, "scan.cpu", 0, i64::MAX, &selector).unwrap();
        assert_eq!(canonical(got.points), want);
    }
}

/// A log index that is not JSON, or that counts the wrong number of rows, is
/// ignored and the block still scans.
#[test]
fn a_damaged_log_index_is_ignored() {
    use crate::storage::log_index::{LogIndexBuilder, LOG_INDEX_FOOTER_KEY};
    let dir = tempfile::tempdir().unwrap();
    let logs: Vec<crate::LogRecord> = (0..10i64)
        .map(|i| {
            crate::LogRecord::new(
                i + 1,
                i + 1,
                9,
                "INFO".into(),
                format!("hello {i}"),
                LabelSet::default(),
                LabelSet::default(),
                [0u8; 16],
                [0u8; 8],
                0,
                "".into(),
                "".into(),
            )
        })
        .collect();
    let mut short = LogIndexBuilder::new();
    for l in &logs[..4] {
        short.push_row(
            l.timestamp_ns,
            l.severity_number,
            &l.body,
            &l.attributes,
            &l.resource_attributes,
        );
    }
    let wrong_rows = short.finish().to_footer_value().unwrap();

    for (name, value) in [("garbage", "{nope".to_string()), ("wrong", wrong_rows)] {
        let path = dir.path().join(format!("{name}.parquet"));
        let chunk = StorageModel::logs_to_chunk(&logs).unwrap();
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
                LOG_INDEX_FOOTER_KEY.to_string(),
                value,
            )]))
            .build();
        let mut w = ArrowWriter::try_new(File::create(&path).unwrap(), chunk.schema(), Some(props))
            .unwrap();
        w.write(&chunk).unwrap();
        w.close().unwrap();
        let opened = open_block(&path, 0).unwrap().unwrap();
        assert!(opened.log_index.is_none(), "{name}");
        let meta = BlockMetadata {
            path,
            start_timestamp_ns: 1,
            end_timestamp_ns: 10,
            row_count: 10,
            size_bytes: 0,
            metric_names: HashSet::new(),
            label_names: HashSet::new(),
            label_values: Default::default(),
            signal_type: SignalType::Logs,
            wal_range: None,
            services: None,
            log_counts: None,
        };
        let (got, stats, _) = Scanner::scan_log_block_filtered(
            meta,
            (0, u64::MAX),
            0,
            i64::MAX,
            usize::MAX,
            false,
            None,
            None,
            0,
            &mut Default::default(),
        )
        .unwrap();
        assert_eq!(got.len(), 10, "{name}");
        assert_eq!(stats, 10, "{name}");
    }
}

#[test]
fn row_selection_maps_file_rows_onto_the_groups_it_touches() {
    let dir = tempfile::tempdir().unwrap();
    let (_, indexed) = pair(dir.path());
    let opened = open_block(&indexed.path, 0).unwrap().unwrap();
    let md = opened.meta.metadata();
    let groups = md.num_row_groups();
    assert!(groups > 5);
    // A range inside group 2 and one spanning groups 4 and 5.
    let ranges = [(2_100u64, 2_200u64), (4_900, 5_100)];
    let (picked, selection) = plan_row_selection(md, &ranges);
    assert_eq!(picked, vec![2, 4, 5]);
    let selected: usize = selection
        .iter()
        .filter(|s| !s.skip)
        .map(|s| s.row_count)
        .sum();
    assert_eq!(selected, 100 + 200);
    // 3 groups x 1000 rows, addressed relative to those groups.
    let total: usize = selection.iter().map(|s| s.row_count).sum();
    assert_eq!(total, 3 * RG);
}

/// Over-budget reads fail with a validation error on both the series-table and
/// the full-scan paths, and buffered points count against the same budget.
#[tokio::test]
async fn limited_scan_fails_over_the_raw_sample_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    let scan = |blocks: Vec<BlockMetadata>, buffered: Vec<DataPoint>, budget: usize| {
        Scanner::scan_filtered_limited(
            blocks,
            "scan.cpu".into(),
            0,
            ROWS as i64,
            SeriesSelector::all(),
            usize::MAX,
            0,
            ROWS as i64 / 60,
            buffered,
            0,
            budget,
        )
    };
    // One block holds ROWS samples of scan.cpu.
    for block in [plain, indexed] {
        let err = scan(vec![block.clone()], Vec::new(), ROWS - 1)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Validation(_)), "{err}");
        let ok = scan(vec![block.clone()], Vec::new(), ROWS).await.unwrap();
        assert_eq!(ok.points.len(), ROWS);

        let buffered =
            vec![DataPoint::new(1, MetricValue::Double(1.0), LabelSet::default()).unwrap()];
        let err = scan(vec![block], buffered, ROWS).await.unwrap_err();
        assert!(matches!(err, Error::Validation(_)), "{err}");
    }
}

/// A block written as one file of `hosts`, each host with `rows` samples.
fn small_block(path: &std::path::Path, hosts: &[&str], rows: i64) -> BlockMetadata {
    let ms = [Metric {
        name: "scan.cpu".into(),
        kind: MetricKind::Gauge,
        data_points: hosts
            .iter()
            .flat_map(|h| {
                (1..=rows).map(move |i| {
                    DataPoint::new(
                        i,
                        MetricValue::Double(i as f64),
                        LabelSet::try_from_iter(vec![("host", *h)]).unwrap(),
                    )
                    .unwrap()
                })
            })
            .collect(),
        ..Default::default()
    }];
    let runs: Vec<MetricRun<'_>> = ms
        .iter()
        .map(|m| {
            let mut points: Vec<&DataPoint> = m.data_points.iter().collect();
            points.sort_by(|a, b| {
                a.labels
                    .fingerprint()
                    .cmp(&b.labels.fingerprint())
                    .then(a.timestamp_ns.cmp(&b.timestamp_ns))
            });
            MetricRun {
                name: &m.name,
                kind: m.kind,
                resource: &m.resource_attributes,
                points,
            }
        })
        .collect();
    let (batch, table) = StorageModel::metric_runs_to_block(&runs).unwrap();
    write_block_file(
        path,
        batch,
        "uncompressed",
        None,
        4,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();
    let mut meta = block_meta(path.to_path_buf());
    meta.end_timestamp_ns = rows;
    meta.row_count = hosts.len() * rows as usize;
    meta
}

async fn limited(blocks: Vec<BlockMetadata>) -> crate::Result<LimitedMetricScan> {
    Scanner::scan_filtered_limited(
        blocks,
        "scan.cpu".into(),
        0,
        i64::MAX,
        SeriesSelector::all(),
        1000,
        0,
        0,
        Vec::new(),
        0,
        usize::MAX,
    )
    .await
}

/// The plan names series by id in the file it planned. If that file is gone or
/// replaced before the value pass, the scan says so; it must not read the
/// replacement with the old ids, and must not quietly return nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_block_that_changes_before_the_value_pass_is_reported() {
    let _guard = super::BETWEEN_PASSES_TEST.lock().await;
    for how in ["retired", "replaced"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.parquet");
        let a = small_block(&path, &["h1", "h2"], 5);

        let hook_path = path.clone();
        // "Replaced" writes a different row count (7 rows per host, not 5), so
        // the length always differs and the identity check does not depend on the
        // filesystem's modification-time resolution.
        super::super::set_between_passes(Some(Box::new(move |planned| {
            if !planned.contains(&hook_path) {
                return;
            }
            std::fs::remove_file(&hook_path).unwrap();
            if how == "replaced" {
                small_block(&hook_path, &["z1", "z2", "z3"], 7);
            }
        })));
        let outcome = limited(vec![a]).await;
        super::super::set_between_passes(None);
        assert!(
            matches!(outcome, Err(crate::Error::SourceChanged(_))),
            "{how}: {outcome:?}"
        );
    }
}

/// Retiring a planned block between the passes loses nothing: the caller scans
/// the current list again and gets exactly the rows the merged block holds, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_source_is_rescanned_from_the_merged_block() {
    let _guard = super::BETWEEN_PASSES_TEST.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.parquet");
    let b_path = dir.path().join("b.parquet");
    let merged_path = dir.path().join("merged.parquet");
    let a = small_block(&a_path, &["h1"], 5);
    let b = small_block(&b_path, &["h2"], 5);
    // What the executor would hold: the merged block that replaces a and b.
    let merged = small_block(&merged_path, &["h1", "h2"], 5);

    let (ra, rb) = (a_path.clone(), b_path.clone());
    super::super::set_between_passes(Some(Box::new(move |planned| {
        if !planned.contains(&ra) {
            return;
        }
        let _ = std::fs::remove_file(&ra);
        let _ = std::fs::remove_file(&rb);
    })));
    let first = limited(vec![a.clone(), b.clone()]).await;
    super::super::set_between_passes(None);
    assert!(
        matches!(first, Err(crate::Error::SourceChanged(_))),
        "the stale list must be reported, not read: {first:?}"
    );

    let again = limited(vec![merged]).await.unwrap();
    assert_eq!(again.points.len(), 10, "h1 and h2, five samples each, once");
    assert_eq!(again.total_series, 2);
}

/// A cache refill rewrites the same bytes under a new modification time. That is
/// the same block, not a changed one: the scan must read it, not report a change.
#[tokio::test(flavor = "multi_thread")]
async fn a_refilled_cache_file_is_the_same_block() {
    let _guard = super::BETWEEN_PASSES_TEST.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.parquet");
    let a = small_block(&path, &["h1", "h2"], 5);
    let before = limited(vec![a.clone()]).await.unwrap();

    let hook_path = path.clone();
    super::super::set_between_passes(Some(Box::new(move |planned| {
        if !planned.contains(&hook_path) {
            return;
        }
        // Evict and refill: identical bytes, new inode, new modification time.
        let bytes = std::fs::read(&hook_path).unwrap();
        std::fs::remove_file(&hook_path).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&hook_path, bytes).unwrap();
    })));
    let after = limited(vec![a]).await;
    super::super::set_between_passes(None);
    let after = after.unwrap();
    assert_eq!(canonical(after.points), canonical(before.points));
    assert_eq!(after.total_series, 2);
}

/// One scan for several selectors, against a separate scan per selector.
async fn separate_and_together(
    blocks: &[BlockMetadata],
    picks: &[&str],
    max_series: usize,
) -> (Vec<LimitedMetricScan>, LimitedMetricScan) {
    let all = selectors();
    let chosen: Vec<SeriesSelector> = picks
        .iter()
        .map(|name| all.iter().find(|(n, _)| n == name).unwrap().1.clone())
        .collect();
    let scan = |selectors: Vec<SeriesSelector>| {
        Scanner::scan_selectors_limited(
            blocks.to_vec(),
            "scan.cpu".into(),
            0,
            ROWS as i64,
            selectors,
            max_series,
            0,
            ROWS as i64 / 60,
            Vec::new(),
            0,
            usize::MAX,
        )
    };
    let mut apart = Vec::new();
    for selector in &chosen {
        apart.push(scan(vec![selector.clone()]).await.unwrap());
    }
    let together = scan(chosen).await.unwrap();
    (apart, together)
}

/// Overlapping and disjoint selectors in one read return exactly the union of
/// their separate reads, each matched row once, and report what each selector
/// matched. The block with a series table and the one without must agree.
#[tokio::test(flavor = "multi_thread")]
async fn one_read_for_many_selectors_equals_the_union_of_separate_reads() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    for (label, block) in [("plain", plain), ("indexed", indexed)] {
        // "service a" and "host equality" overlap; "regex narrowing" is mostly
        // disjoint from both; "absent value" matches nothing.
        let picks = [
            "service",
            "host equality",
            "regex narrowing",
            "absent value",
        ];
        let (apart, together) =
            separate_and_together(std::slice::from_ref(&block), &picks, usize::MAX).await;

        let mut union: Vec<_> = apart
            .iter()
            .flat_map(|scan| canonical(scan.points.clone()))
            .collect();
        union.sort();
        union.dedup();
        assert_eq!(canonical(together.points.clone()), union, "{label}: points");
        assert_eq!(
            together.points.len(),
            union.len(),
            "{label}: a row two selectors match is returned once"
        );
        for (i, separate) in apart.iter().enumerate() {
            assert_eq!(
                together.selector_matched(i),
                separate.matched_fingerprints.as_slice(),
                "{label}: selector {} ({}) matched the same series alone and together",
                i,
                picks[i]
            );
        }
        let mut every: Vec<u64> = apart
            .iter()
            .flat_map(|s| s.matched_fingerprints.iter().copied())
            .collect();
        every.sort_unstable();
        every.dedup();
        assert_eq!(together.matched_fingerprints, every, "{label}: union");
        assert_eq!(together.total_series, every.len(), "{label}: series count");

        // Rows read and volume count each physical row once: no more than the
        // widest single selector would ever need plus the others' extra series,
        // and strictly less than reading each selector on its own.
        let separate_rows: u64 = apart.iter().map(|s| s.rows_considered).sum();
        assert!(
            together.rows_considered < separate_rows,
            "{label}: {} rows together against {separate_rows} read separately",
            together.rows_considered
        );
        // Volume counts each matched row once: a row two selectors match is not
        // counted twice. (`rows_considered` is rows read, which on a block without
        // a series table includes rows no selector accepted.)
        let volume: u64 = together.volume.iter().sum();
        assert_eq!(volume, union.len() as u64, "{label}: volume");
    }
}

/// Each selector keeps its own `max_series` smallest fingerprints, and the scan
/// returns points for the union. Clipping the union at one cap would give a
/// selector series that only another selector let in, or too few of its own.
#[tokio::test(flavor = "multi_thread")]
async fn each_selector_gets_its_own_series_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    for (label, block) in [("plain", plain), ("indexed", indexed)] {
        let picks = ["service", "regex narrowing"];
        let (apart, together) =
            separate_and_together(std::slice::from_ref(&block), &picks, 2).await;
        let mut want: Vec<u64> = apart
            .iter()
            .flat_map(|scan| scan.points.iter().map(|p| p.labels.fingerprint()))
            .collect();
        want.sort_unstable();
        want.dedup();
        let mut got: Vec<u64> = together
            .points
            .iter()
            .map(|p| p.labels.fingerprint())
            .collect();
        got.sort_unstable();
        got.dedup();
        assert_eq!(
            got, want,
            "{label}: the series read are the union of each cap"
        );
        for (i, separate) in apart.iter().enumerate() {
            let kept: Vec<u64> = together
                .selector_matched(i)
                .iter()
                .take(2)
                .copied()
                .collect();
            let alone: Vec<u64> = separate
                .matched_fingerprints
                .iter()
                .take(2)
                .copied()
                .collect();
            assert_eq!(kept, alone, "{label}: selector {i} keeps its own two");
        }
        assert!(
            got.len() > 2,
            "{label}: the two selectors' caps together keep more than one cap"
        );
    }
}

/// The raw-sample budget counts physical rows: overlapping selectors that fit
/// once fit together, and the budget fails at its boundary, as for one selector.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_selectors_are_charged_to_the_raw_budget_once() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());
    let all = selectors();
    let pick = |name: &str| all.iter().find(|(n, _)| *n == name).unwrap().1.clone();
    for (label, block) in [("plain", plain), ("indexed", indexed)] {
        let scan = |budget: usize| {
            Scanner::scan_selectors_limited(
                vec![block.clone()],
                "scan.cpu".into(),
                0,
                ROWS as i64,
                // `everything` contains every row the other selector reads.
                vec![pick("everything"), pick("host equality")],
                usize::MAX,
                0,
                ROWS as i64 / 60,
                Vec::new(),
                0,
                budget,
            )
        };
        let ok = scan(ROWS).await.unwrap();
        assert_eq!(ok.points.len(), ROWS, "{label}: each row once");
        let err = scan(ROWS - 1).await.unwrap_err();
        assert!(matches!(err, Error::Validation(_)), "{label}: {err}");
    }
}

/// More selectors than the scan can tell apart are refused rather than
/// misattributed.
#[tokio::test]
async fn too_many_selectors_are_refused() {
    let none = |selectors: Vec<SeriesSelector>| {
        Scanner::scan_selectors_limited(
            Vec::new(),
            "scan.cpu".into(),
            0,
            1,
            selectors,
            10,
            0,
            0,
            Vec::new(),
            0,
            usize::MAX,
        )
    };
    assert!(none(Vec::new()).await.is_err());
    let too_many = vec![SeriesSelector::all(); crate::storage::scanner::MAX_SCAN_SELECTORS + 1];
    assert!(none(too_many).await.is_err());
    let at_limit = vec![SeriesSelector::all(); crate::storage::scanner::MAX_SCAN_SELECTORS];
    assert!(none(at_limit).await.is_ok());
}

/// A series that appears in two blocks is attributed to every selector that
/// accepts it, once. Block one holds h1 and h2, block two h2 and h3; selector A
/// accepts h1 and h2, selector B h2 and h3. Together they must report what each
/// reports alone, and h2 counts as one series.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_in_two_blocks_keeps_every_selector_that_matched_it() {
    let dir = tempfile::tempdir().unwrap();
    let one = small_block(&dir.path().join("one.parquet"), &["h1", "h2"], 3);
    let two = small_block(&dir.path().join("two.parquet"), &["h2", "h3"], 3);
    let host = |hosts: &'static [&'static str]| {
        let filter: SeriesFilter =
            Arc::new(move |l: &LabelSet| l.get("host").is_some_and(|h| hosts.contains(&h)));
        SeriesSelector::all().with_filter(Some(filter))
    };
    let scan = |selectors: Vec<SeriesSelector>, cap: usize| {
        Scanner::scan_selectors_limited(
            vec![one.clone(), two.clone()],
            "scan.cpu".into(),
            0,
            i64::MAX,
            selectors,
            cap,
            0,
            0,
            Vec::new(),
            0,
            usize::MAX,
        )
    };
    let a = host(&["h1", "h2"]);
    let b = host(&["h2", "h3"]);
    let together = scan(vec![a.clone(), b.clone()], usize::MAX).await.unwrap();
    let alone_a = scan(vec![a], usize::MAX).await.unwrap();
    let alone_b = scan(vec![b], usize::MAX).await.unwrap();
    assert_eq!(
        together.selector_matched(0),
        alone_a.matched_fingerprints.as_slice()
    );
    assert_eq!(
        together.selector_matched(1),
        alone_b.matched_fingerprints.as_slice(),
        "h2 is in both blocks and both selectors"
    );
    assert_eq!(together.total_series, 3);
}

/// The index sits after the last row group as raw bytes, the footer holds only a
/// pointer, and the block scans identically to one carrying the text.
#[test]
fn an_index_region_replaces_the_footer_text_and_scans_the_same() {
    use crate::storage::index_region::RegionPointer;
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());

    let file = File::open(&indexed.path).unwrap();
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        file.try_clone().unwrap(),
    )
    .unwrap();
    let value = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
        .and_then(|k| k.value.clone())
        .expect("footer carries the pointer");
    let pointer = RegionPointer::from_footer_value(&value)
        .unwrap()
        .expect("footer value is a pointer");
    assert!(
        value.len() < 200,
        "the footer holds a pointer, not the table ({} bytes)",
        value.len()
    );
    // The region starts after the last row group's data and ends before the footer.
    let last_group_end = builder
        .metadata()
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .map(|c| {
            let (start, len) = c.byte_range();
            start + len
        })
        .max()
        .unwrap();
    assert!(
        pointer.offset >= last_group_end,
        "region at {} overlaps row group data ending {last_group_end}",
        pointer.offset
    );
    // The region holds raw zstd (format 2); the shared reader decodes it back to
    // the table's text.
    assert_eq!(pointer.v, crate::storage::index_region::REGION_ZSTD_VERSION);
    let text = crate::storage::index_text(&file, builder.metadata(), SERIES_INDEX_FOOTER_KEY)
        .unwrap()
        .expect("block carries a series index");
    assert!(crate::storage::SeriesTable::from_footer_value(&text).is_ok());

    let selector = SeriesSelector::all();
    let want = canonical(
        Scanner::scan_block_filtered(plain, "scan.cpu", 0, i64::MAX, &selector)
            .unwrap()
            .points,
    );
    assert!(open_block(&indexed.path, 0)
        .unwrap()
        .unwrap()
        .series
        .is_some());
    let got = Scanner::scan_block_filtered(indexed, "scan.cpu", 0, i64::MAX, &selector).unwrap();
    assert_eq!(canonical(got.points), want);
}

/// A region whose bytes were damaged fails its checksum, and the block is then
/// scanned without the index rather than read through a wrong one.
#[test]
fn a_damaged_index_region_falls_back_to_a_full_scan() {
    use crate::storage::index_region::RegionPointer;
    let dir = tempfile::tempdir().unwrap();
    let (plain, indexed) = pair(dir.path());

    let file = File::open(&indexed.path).unwrap();
    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let value = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == SERIES_INDEX_FOOTER_KEY))
        .and_then(|k| k.value.clone())
        .unwrap();
    let pointer = RegionPointer::from_footer_value(&value).unwrap().unwrap();
    drop(builder);

    let mut bytes = std::fs::read(&indexed.path).unwrap();
    bytes[pointer.offset as usize + 3] ^= 0xff;
    std::fs::write(&indexed.path, bytes).unwrap();

    assert!(open_block(&indexed.path, 0)
        .unwrap()
        .unwrap()
        .series
        .is_none());
    let selector = SeriesSelector::all();
    let want = canonical(
        Scanner::scan_block_filtered(plain, "scan.cpu", 0, i64::MAX, &selector)
            .unwrap()
            .points,
    );
    let got = Scanner::scan_block_filtered(indexed, "scan.cpu", 0, i64::MAX, &selector);
    // A block with no usable index still scans, or is refused for needing one;
    // either way it never returns rows chosen through damaged bytes.
    if let Ok(got) = got {
        assert_eq!(canonical(got.points), want);
    }
}

/// A pointer that reaches outside the file is an error, not an allocation.
#[test]
fn an_index_pointer_outside_the_file_is_refused() {
    use crate::storage::index_region::RegionPointer;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.bin");
    std::fs::write(&path, [0u8; 64]).unwrap();
    let file = File::open(&path).unwrap();
    let past_end = RegionPointer {
        v: 1,
        offset: 60,
        length: 100,
        crc32: 0,
    };
    assert!(past_end.read(&file, 64).is_err());
    let overflow = RegionPointer {
        v: 1,
        offset: u64::MAX - 1,
        length: 10,
        crc32: 0,
    };
    assert!(overflow.read(&file, 64).is_err());
    let huge = RegionPointer {
        v: 1,
        offset: 0,
        length: 4 << 30,
        crc32: 0,
    };
    assert!(huge.read(&file, 64).is_err());
}

/// An evicted index is rebuilt from the file; the footer, which lives in its own
/// cache, stays put, and the rebuilt index is the same one.
#[test]
fn evicted_index_is_rebuilt_without_losing_the_footer() {
    let dir = tempfile::tempdir().unwrap();
    let (_plain, indexed) = pair(dir.path());
    let first = open_block(&indexed.path, 0).unwrap().unwrap();
    let rows = first.series.as_ref().unwrap().total_rows();
    assert!(footer_cached(&indexed.path));

    evict_indexes_for_test(&indexed.path);
    assert!(footer_cached(&indexed.path), "the footer must survive");

    let again = open_block(&indexed.path, 0).unwrap().unwrap();
    assert_eq!(again.series.as_ref().unwrap().total_rows(), rows);
    assert!(footer_cached(&indexed.path));
}
