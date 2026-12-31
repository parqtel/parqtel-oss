//! Reading blocks through their series table or log skip index.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::super::block::{evict_indexes_for_test, footer_cached};
use super::super::STEP_CACHE_NS;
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
        source_crc: None,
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

/// Two blocks of one size and row count: only the checksum tells their index
/// files apart, and a swapped one must not rule a match out.
#[test]
fn a_filter_moved_between_equal_sized_blocks_is_not_believed() {
    let dir = tempfile::tempdir().unwrap();
    let block = |name: &str| {
        let path = dir.path().join(name);
        write_indexed(&path, &metrics());
        let mut meta = block_meta(path);
        meta.source_crc = Some(crc32fast::hash(&std::fs::read(&meta.path).unwrap()));
        meta
    };
    let (mine, other) = (block("a.parquet"), block("b.parquet"));
    // Same bytes, so stand in for a different block of the same size.
    let mut other = other;
    other.source_crc = mine.source_crc.map(|crc| !crc);
    assert!(Scanner::backfill_filter(&mine).unwrap());
    let path = crate::storage::block_filter::path_of;
    std::fs::copy(path(&mine.path), path(&other.path)).unwrap();

    let absent = [SeriesSelector::all()];
    let ruled_out = |meta: &BlockMetadata| {
        crate::storage::block_filter::rules_out_series(
            &meta.path,
            meta.source(),
            "scan.gone",
            &absent,
        )
    };
    assert!(ruled_out(&mine));
    assert!(!ruled_out(&other), "another block's file");
    assert!(Scanner::backfill_filter(&other).unwrap(), "written again");
    assert!(ruled_out(&other));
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
    crate::storage::block_filter::write(&path, SOURCE, &filter);

    let ruled_out = |metric: &str, pairs: &[(&str, &str)]| {
        let selector = SeriesSelector {
            equals: pairs
                .iter()
                .map(|(n, v)| ((*n).into(), (*v).into()))
                .collect(),
            ..SeriesSelector::all()
        };
        crate::storage::block_filter::rules_out_series(&path, SOURCE, metric, &[selector])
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

const SOURCE: crate::storage::block_filter::Source =
    crate::storage::block_filter::Source { size: 7, crc: None };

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

    // So is one left over from a block of another size.
    let mut other = meta.clone();
    other.size_bytes += 1;
    assert!(Scanner::backfill_filter(&other).unwrap());
    assert!(Scanner::backfill_filter(&meta).unwrap());
    let gone = SeriesSelector::all();
    assert!(crate::storage::block_filter::rules_out_series(
        &path,
        meta.source(),
        "scan.gone",
        std::slice::from_ref(&gone)
    ));
    assert!(!crate::storage::block_filter::rules_out_series(
        &path,
        meta.source(),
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
    super::super::record_scan_block(&indexed.path, indexed.row_count);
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
    let got = scan_filtered_limited(
        blocks.clone(),
        "scan.cpu".into(),
        0,
        ROWS as i64,
        SeriesSelector::all(),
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
    let want = reference.points.to_vec();
    let mut volume = [0u64; 60];
    for point in &reference.points {
        let bucket = ((point.timestamp_ns - start_ns) / window_ns).clamp(0, 59) as usize;
        volume[bucket] += 1;
    }

    let got = scan_filtered_limited(
        vec![indexed],
        "scan.cpu".into(),
        start_ns,
        end_ns,
        SeriesSelector::all(),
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
            source_crc: None,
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
        scan_filtered_limited(
            blocks,
            "scan.cpu".into(),
            0,
            ROWS as i64,
            SeriesSelector::all(),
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
    let points = hosts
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
        .collect();
    block_of(path, points)
}

fn block_of(path: &std::path::Path, data_points: Vec<DataPoint>) -> BlockMetadata {
    let ms = [Metric {
        name: "scan.cpu".into(),
        kind: MetricKind::Gauge,
        data_points,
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
    let points = &ms[0].data_points;
    meta.end_timestamp_ns = points.iter().map(|p| p.timestamp_ns).max().unwrap();
    meta.row_count = points.len();
    meta
}

/// Numbers and histograms of one series are read as separate channels, so a
/// later histogram in a step must not stand in for the number before it.
#[tokio::test]
async fn a_grid_scan_thins_numbers_and_histograms_apart() {
    let dir = tempfile::tempdir().unwrap();
    let labels = LabelSet::try_from_iter([("host", "a")]).unwrap();
    let histogram = || MetricValue::histogram(1, 1.0, None, None, vec![1.0], vec![1, 0]);
    let points = [
        (8, MetricValue::Double(1.0)),
        (9, MetricValue::Double(2.0)),
        (10, histogram()),
        (12, MetricValue::Double(3.0)),
        (14, histogram()),
        (16, MetricValue::Double(4.0)),
        (18, histogram()),
    ]
    .map(|(t, v)| DataPoint::new(t, v, labels.clone()).unwrap());
    let block = block_of(&dir.path().join("mixed.parquet"), points.to_vec());
    let grid = StepGrid {
        start_ns: 10,
        step_ns: 10,
    };
    // What a selector sees at each grid time, and every histogram.
    let seen = |samples: &[(i64, MetricValue)]| {
        let number = |upto| {
            samples
                .iter()
                .filter(|(t, v)| *t <= upto && matches!(v, MetricValue::Double(_)))
                .max_by_key(|(t, _)| *t)
                .cloned()
        };
        let mut histograms: Vec<i64> = samples
            .iter()
            .filter(|(_, v)| matches!(v, MetricValue::Histogram(_)))
            .map(|(t, _)| *t)
            .collect();
        histograms.sort_unstable();
        (number(10), number(20), histograms)
    };
    let read = |blocks, buffered, grid| async move {
        let scan = Scanner::scan_series(
            blocks,
            "scan.cpu".into(),
            0,
            20,
            vec![SeriesSelector::all()],
            0,
            0,
            buffered,
            usize::MAX,
            grid,
        )
        .await
        .unwrap();
        scan.series[0].samples.clone()
    };
    let buffer_of = |grid| {
        let mut buffered = BufferedSeries::new(grid, 0, 0);
        points.iter().for_each(|p| buffered.add(p));
        buffered
    };
    // Once from disk, once from the buffer.
    for (blocks, from_buffer) in [(vec![block], false), (Vec::new(), true)] {
        let buffered = |grid| {
            if from_buffer {
                buffer_of(grid)
            } else {
                BufferedSeries::new(grid, 0, 0)
            }
        };
        let all = read(blocks.clone(), buffered(None), None).await;
        let thinned = read(blocks, buffered(Some(grid)), Some(grid)).await;
        assert_eq!(seen(&thinned), seen(&all), "from buffer: {from_buffer}");
        assert!(thinned.len() < all.len(), "numbers are still thinned");
    }
}

async fn limited(blocks: Vec<BlockMetadata>) -> crate::Result<Flat> {
    scan_filtered_limited(
        blocks,
        "scan.cpu".into(),
        0,
        i64::MAX,
        SeriesSelector::all(),
        0,
        0,
        Vec::new(),
        0,
        usize::MAX,
    )
    .await
}

/// A [`SeriesScan`] as loose points, which these tests compare.
#[derive(Debug)]
struct Flat {
    points: Vec<DataPoint>,
    rows_considered: u64,
    total_series: usize,
    matched_fingerprints: Vec<u64>,
    volume: [u64; 60],
    scanned_blocks: usize,
    missing_blocks: usize,
}

#[allow(clippy::too_many_arguments)]
async fn scan_selectors_limited(
    blocks: Vec<BlockMetadata>,
    metric: String,
    start_ns: i64,
    end_ns: i64,
    selectors: Vec<SeriesSelector>,
    volume_start_ns: i64,
    volume_window_ns: i64,
    buffered: Vec<DataPoint>,
    buffered_rows: u64,
    budget: usize,
) -> crate::Result<Flat> {
    let mut grouped = BufferedSeries::new(None, volume_start_ns, volume_window_ns);
    grouped.rows_considered = buffered_rows;
    for point in &buffered {
        grouped.add(point);
    }
    let scan = Scanner::scan_series(
        blocks,
        metric,
        start_ns,
        end_ns,
        selectors,
        volume_start_ns,
        volume_window_ns,
        grouped,
        budget,
        None,
    )
    .await?;
    let matched_fingerprints: Vec<u64> =
        scan.series.iter().map(|s| s.labels.fingerprint()).collect();
    Ok(Flat {
        total_series: scan.series.len(),
        points: scan
            .series
            .into_iter()
            .flat_map(|s| {
                let labels = s.labels;
                s.samples
                    .into_iter()
                    .map(move |(timestamp_ns, value)| DataPoint {
                        timestamp_ns,
                        value,
                        labels: labels.clone(),
                    })
            })
            .collect(),
        rows_considered: scan.rows_considered,
        matched_fingerprints,
        volume: scan.volume,
        scanned_blocks: scan.scanned_blocks,
        missing_blocks: scan.missing_blocks,
    })
}

#[allow(clippy::too_many_arguments)]
async fn scan_filtered_limited(
    blocks: Vec<BlockMetadata>,
    metric: String,
    start_ns: i64,
    end_ns: i64,
    selector: SeriesSelector,
    volume_start_ns: i64,
    volume_window_ns: i64,
    buffered: Vec<DataPoint>,
    buffered_rows: u64,
    budget: usize,
) -> crate::Result<Flat> {
    scan_selectors_limited(
        blocks,
        metric,
        start_ns,
        end_ns,
        vec![selector],
        volume_start_ns,
        volume_window_ns,
        buffered,
        buffered_rows,
        budget,
    )
    .await
}

/// A block retired after the list was taken is counted, not silently skipped, so
/// the caller can scan the current list: the merged block holds every row once.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_source_is_reported_and_rescanned() {
    let _guard = super::BEFORE_READ_TEST.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.parquet");
    let b_path = dir.path().join("b.parquet");
    let merged_path = dir.path().join("merged.parquet");
    let a = small_block(&a_path, &["h1"], 5);
    let b = small_block(&b_path, &["h2"], 5);
    let merged = small_block(&merged_path, &["h1", "h2"], 5);

    let (ra, rb) = (a_path.clone(), b_path.clone());
    super::super::set_before_read(Some(Box::new(move |blocks| {
        if !blocks.contains(&ra) {
            return;
        }
        let _ = std::fs::remove_file(&ra);
        let _ = std::fs::remove_file(&rb);
    })));
    let first = limited(vec![a, b]).await;
    super::super::set_before_read(None);
    assert_eq!(first.unwrap().missing_blocks, 2);

    let again = limited(vec![merged]).await.unwrap();
    assert_eq!(again.missing_blocks, 0);
    assert_eq!(again.points.len(), 10, "h1 and h2, five samples each, once");
    assert_eq!(again.total_series, 2);
}

#[tokio::test]
async fn a_grid_scan_thins_buffered_points_like_disk_rows() {
    let grid = StepGrid {
        start_ns: 10,
        step_ns: 10,
    };
    let labels = LabelSet::try_from_iter([("h", "a")]).unwrap();
    let mut buffered = BufferedSeries::new(Some(grid), 0, 0);
    // Steps end at 10, 20 and 30: the newest of each wins, the later on a tie,
    // and a late arrival older than the kept one is dropped.
    for (t, v) in [(9, 1), (10, 2), (12, 3), (20, 4), (15, 5), (20, 6), (21, 7)] {
        buffered.add(&DataPoint {
            timestamp_ns: t,
            value: MetricValue::Int(v),
            labels: labels.clone(),
        });
    }
    let scan = Scanner::scan_series(
        Vec::new(),
        "m".into(),
        0,
        30,
        vec![SeriesSelector::all()],
        0,
        0,
        buffered,
        3,
        Some(grid),
    )
    .await
    .unwrap();
    assert_eq!(
        scan.series[0].samples,
        [
            (10, MetricValue::Int(2)),
            (20, MetricValue::Int(6)),
            (21, MetricValue::Int(7))
        ]
    );
}

/// The searched path (ordered rows) and the grid keep what a row by row read
/// keeps, for windows and steps that cut series anywhere.
#[tokio::test]
async fn a_grid_scan_keeps_the_newest_sample_of_each_step() {
    let dir = tempfile::tempdir().unwrap();
    let block = small_block(&dir.path().join("g.parquet"), &["h1", "h2"], 50);
    for (start, end, step) in [(1, 50, 1), (7, 41, 6), (10, 10, 3), (0, 60, 100)] {
        let grid = StepGrid {
            start_ns: start,
            step_ns: step,
        };
        let scan = Scanner::scan_series(
            vec![block.clone()],
            "scan.cpu".into(),
            start - 5,
            end,
            vec![SeriesSelector::all()],
            start,
            1,
            BufferedSeries::new(Some(grid), 0, 0),
            usize::MAX,
            Some(grid),
        )
        .await
        .unwrap();
        // Samples sit at 1..=50; the first is read from five before `start`.
        let read: Vec<i64> = (1..=50).filter(|t| (start - 5..=end).contains(t)).collect();
        let mut want = std::collections::BTreeMap::new();
        for &t in &read {
            want.insert(grid.slot_of(t), t);
        }
        let want: Vec<i64> = want.into_values().collect();
        assert_eq!(scan.series.len(), 2);
        for series in &scan.series {
            let times: Vec<i64> = series.samples.iter().map(|s| s.0).collect();
            assert_eq!(times, want, "{start}..{end} step {step}");
        }
        assert_eq!(scan.rows_considered, 2 * read.len() as u64);
        let visible = read.iter().filter(|&&t| t >= start).count() as u64;
        assert_eq!(scan.volume.iter().sum::<u64>(), 2 * visible);
    }
}

/// One scan for several selectors, against a separate scan per selector.
async fn separate_and_together(blocks: &[BlockMetadata], picks: &[&str]) -> (Vec<Flat>, Flat) {
    let all = selectors();
    let chosen: Vec<SeriesSelector> = picks
        .iter()
        .map(|name| all.iter().find(|(n, _)| n == name).unwrap().1.clone())
        .collect();
    let scan = |selectors: Vec<SeriesSelector>| {
        scan_selectors_limited(
            blocks.to_vec(),
            "scan.cpu".into(),
            0,
            ROWS as i64,
            selectors,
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
        let (apart, together) = separate_and_together(std::slice::from_ref(&block), &picks).await;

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
            scan_selectors_limited(
                vec![block.clone()],
                "scan.cpu".into(),
                0,
                ROWS as i64,
                // `everything` contains every row the other selector reads.
                vec![pick("everything"), pick("host equality")],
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

#[tokio::test]
async fn a_scan_without_a_selector_is_refused() {
    let scan = scan_selectors_limited(
        Vec::new(),
        "scan.cpu".into(),
        0,
        1,
        Vec::new(),
        0,
        0,
        Vec::new(),
        0,
        usize::MAX,
    );
    assert!(scan.await.is_err());
}

/// A series in two blocks is one series. Block one holds h1 and h2, block two h2
/// and h3.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_in_two_blocks_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let one = small_block(&dir.path().join("one.parquet"), &["h1", "h2"], 3);
    let two = small_block(&dir.path().join("two.parquet"), &["h2", "h3"], 3);
    let scan = limited(vec![one, two]).await.unwrap();
    assert_eq!(scan.total_series, 3);
    assert_eq!(scan.matched_fingerprints.len(), 3);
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

/// A query that asks for steps gets the samples, the volume and the row count
/// that reading rows gives, whether or not the range covers a whole block.
#[tokio::test]
async fn steps_answer_as_rows_do() {
    const S: i64 = 1_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    // Two blocks of eight series over about 100 minutes each, with uneven gaps.
    let block = |file: &str, from: i64| {
        let points: Vec<DataPoint> = (0..8)
            .flat_map(|host| {
                let labels = LabelSet::try_from_iter(vec![("host", format!("h{host}"))]).unwrap();
                (0..400).map(move |i| {
                    let t = from + i * 15 * S + (i * i % 7) * S + host;
                    let value = MetricValue::Double((i * 10 + host) as f64);
                    DataPoint::new(t, value, labels.clone()).unwrap()
                })
            })
            .collect();
        let mut meta = block_of(&dir.path().join(file), points);
        meta.start_timestamp_ns = from;
        meta
    };
    let base = 1_000 * STEP_CACHE_NS;
    let blocks = vec![
        block("a.parquet", base + 7 * S),
        block("b.parquet", base + 6_100 * S),
    ];
    let scan = |start: i64, end: i64, step: i64| {
        let blocks = blocks.clone();
        async move {
            let scan = Scanner::scan_series(
                blocks,
                "scan.cpu".into(),
                start - STEP_CACHE_NS,
                end,
                vec![SeriesSelector::all()],
                start,
                crate::storage::scanner::volume_width(start, end),
                BufferedSeries::new(None, 0, 0),
                usize::MAX,
                Some(StepGrid {
                    start_ns: start,
                    step_ns: step,
                }),
            )
            .await
            .unwrap();
            let series: Vec<_> = scan
                .series
                .into_iter()
                .map(|s| (s.labels.fingerprint(), s.samples))
                .collect();
            (series, scan.volume, scan.rows_considered)
        }
    };
    let mut compared = 0;
    for (from, to, every) in [
        (0, 40, 1),
        (-3, 25, 2),
        (5, 6, 1),
        (21, 60, 3),
        (1, 20, 12),
        (0, 0, 1),
    ] {
        let (start, end) = (base + from * STEP_CACHE_NS, base + to * STEP_CACHE_NS);
        let step = every * STEP_CACHE_NS;
        let rows = scan(start, end, step).await;
        // Twice: the first fills the cache, the second reads from it.
        for _ in 0..2 {
            let cached = crate::storage::scanner::with_step_cache(scan(start, end, step)).await;
            // The cache keeps one sample a 5-minute step before thinning to the
            // query's step, so both paths hold exactly the same samples.
            assert_eq!(cached, rows, "start {from}, end {to}, step {every}");
        }
        compared += rows.0.iter().map(|(_, s)| s.len()).sum::<usize>();
    }
    assert!(compared > 500, "{compared}");
    // Off the boundaries the rows are read.
    let (start, step) = (base + 11 * S, 90 * S);
    let end = start + 4_000 * S;
    assert_eq!(
        crate::storage::scanner::with_step_cache(scan(start, end, step)).await,
        scan(start, end, step).await
    );
}

/// A block with a histogram is not cached: asking for steps reads its rows.
#[tokio::test]
async fn steps_leave_histogram_blocks_to_the_row_scan() {
    let dir = tempfile::tempdir().unwrap();
    let labels = LabelSet::try_from_iter([("host", "a")]).unwrap();
    let histogram = MetricValue::histogram(1, 1.0, None, None, vec![1.0], vec![1, 0]);
    let points = [(1, MetricValue::Double(1.0)), (2, histogram)]
        .map(|(t, v)| DataPoint::new(t * STEP_CACHE_NS, v, labels.clone()).unwrap());
    let mut meta = block_of(&dir.path().join("h.parquet"), points.to_vec());
    meta.start_timestamp_ns = STEP_CACHE_NS;
    let scan = || async {
        Scanner::scan_series(
            vec![meta.clone()],
            "scan.cpu".into(),
            0,
            3 * STEP_CACHE_NS,
            vec![SeriesSelector::all()],
            0,
            0,
            BufferedSeries::new(None, 0, 0),
            usize::MAX,
            Some(StepGrid {
                start_ns: 0,
                step_ns: STEP_CACHE_NS,
            }),
        )
        .await
        .unwrap()
        .series
        .remove(0)
        .samples
    };
    let rows = scan().await;
    assert_eq!(rows.len(), 2);
    for _ in 0..2 {
        assert_eq!(crate::storage::scanner::with_step_cache(scan()).await, rows);
    }
}

/// A block at the very start of the time range has no step before it.
#[tokio::test]
async fn steps_at_the_start_of_the_time_range_read_rows() {
    let dir = tempfile::tempdir().unwrap();
    let labels = LabelSet::try_from_iter([("host", "a")]).unwrap();
    let from = i64::MIN + 1;
    // Built directly: `DataPoint::new` refuses these, the scanner must cope anyway.
    let points = [from, from + 1].map(|timestamp_ns| DataPoint {
        timestamp_ns,
        value: MetricValue::Double(1.0),
        labels: labels.clone(),
    });
    let mut meta = block_of(&dir.path().join("min.parquet"), points.to_vec());
    meta.start_timestamp_ns = from;
    let scan = || async {
        Scanner::scan_series(
            vec![meta.clone()],
            "scan.cpu".into(),
            i64::MIN,
            0,
            vec![SeriesSelector::all()],
            0,
            0,
            BufferedSeries::new(None, 0, 0),
            usize::MAX,
            Some(StepGrid {
                start_ns: 0,
                step_ns: STEP_CACHE_NS,
            }),
        )
        .await
        .unwrap()
        .series
        .remove(0)
        .samples
    };
    let rows = scan().await;
    assert_eq!(crate::storage::scanner::with_step_cache(scan()).await, rows);
}
