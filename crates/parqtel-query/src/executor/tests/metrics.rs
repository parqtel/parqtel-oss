//! Metric queries and executor construction.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::executor::series::evaluate_steps_to_series;
use crate::models::{QueryResult, Sample, TimeSeries};
use parqtel_core::models::storage::MetricRun;
use parqtel_core::storage::{FooterIndex, SeriesSelector};
use parqtel_core::{BlockMetadata, Metric, MetricKind, Scanner, SignalType, StorageModel};
use std::collections::{BTreeMap, HashSet};

#[tokio::test]
async fn test_ast_volume_summary_counts_all_matched_points() {
    // The AST path must return a volume_summary counting EVERY matched
    // point in the visible timeline — not only the samples that survive
    // series truncation — so the UI volume bars stay complete (same
    // contract as the legacy plan path).
    let (exec, _dir) = setup_with_data().await;
    // `cpu` has points at ts 1000 (h1), 2000 (h1), 3000 (h2); host="h1"
    // matches 2 of them. Timeline [0, 4000] ns covers all three.
    let expr = crate::parser::parse_expr("avg_over_time(cpu{host=\"h1\"}[5m])").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(
        res.volume_summary.iter().sum::<u64>(),
        2,
        "AST volume summary must count all matched points pre-truncation"
    );

    // Without the label matcher all 3 `cpu` points count.
    let expr = crate::parser::parse_expr("avg_over_time(cpu[5m])").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(res.volume_summary.iter().sum::<u64>(), 3);

    // Points timestamped before the timeline start (lookback) must not
    // be bucketed into the visible range.
    let res = exec
        .execute_ast(&expr, 2500, 4000, Some(1000))
        .await
        .unwrap();
    assert_eq!(
        res.volume_summary.iter().sum::<u64>(),
        1,
        "only the ts=3000 point lies within [2500, 4000]"
    );
}

/// The evaluator must not run on an async worker.
///
/// On a current-thread runtime there is exactly one worker, so a CPU-bound
/// stretch with no yield point starves every other task for its whole
/// duration. A background ticker therefore measures directly whether the
/// evaluation was offloaded: inline it would get ~no ticks for the length of
/// the query, offloaded it gets one per millisecond.
#[tokio::test]
async fn test_query_evaluation_does_not_block_the_async_worker() {
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let exec = QueryExecutor::new(index, log_index, dir.path().join("traces"));

    // Buffer-only data: enough series and steps that evaluation is
    // measurable, with no Parquet decode in the way.
    const SERIES: usize = 300;
    const POINTS: usize = 400;
    let buffer = exec.memory_buffer();
    for s in 0..SERIES {
        let points: Vec<parqtel_core::DataPoint> = (0..POINTS)
            .map(|i| {
                parqtel_core::DataPoint::new(
                    // Timestamps must be > 0; start at 1s and step 1s.
                    (i as i64 + 1) * 1_000_000_000,
                    MetricValue::Double(i as f64),
                    LabelSet::try_from_iter(vec![
                        ("host", format!("h{}", s % 20)),
                        ("idx", s.to_string()),
                    ])
                    .unwrap(),
                )
                .unwrap()
            })
            .collect();
        buffer.push_metrics("bench", &points).await;
    }

    let expr = crate::parser::parse_expr("sum by (host) (bench)").unwrap();

    // 1ms ticker on the same single-threaded runtime.
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticker = {
        let ticks = ticks.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                ticks.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    // Run the query inline on this task: the ticker can only advance when
    // the runtime gets control back, which is exactly what is being tested.
    let result = exec
        .execute_ast(&expr, 1_000_000_000, 500_000_000_000, Some(1_000_000_000))
        .await
        .unwrap();
    let observed = ticks.load(Ordering::Relaxed);
    ticker.abort();

    assert!(!result.series.is_empty(), "query must return data");
    // Threshold 3: measured at 0 ticks with the evaluation inlined, so this
    // discriminates rather than merely passing. Avoids asserting an exact
    // count, which would be timing-dependent.
    assert!(
        observed >= 3,
        "the async worker was starved during query evaluation: a 1ms ticker \
         only advanced {observed} times, so the CPU half is not offloaded"
    );
}

#[tokio::test]
async fn test_query_executor_empty() {
    let index = Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/ne"))));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/ne"))));
    let trace_data_dir = PathBuf::from("/tmp/ne/traces");
    std::fs::create_dir_all(&trace_data_dir).ok();
    let exec = QueryExecutor::new(index, log_index, trace_data_dir);
    let plan = QueryPlan::new("cpu".into(), vec![], 0, 100, None, 10, 100, None, None).unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert_eq!(res.series.len(), 0);
    assert_eq!(res.points_scanned, 0);
    assert_eq!(res.volume_summary.len(), 60);
}

/// `total_series_count` used to increment once per *point* in the AST
/// path, so a single series with three samples reported 3. The plan path
/// has always counted distinct label sets; the two must agree.
#[tokio::test]
async fn test_execute_ast_counts_series_not_points() {
    let (exec, _dir) = setup_with_data().await;
    let expr = crate::parser::parse_expr("cpu").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(
        res.total_series_count, 2,
        "`cpu` has 2 series (host=h1 with 2 points, host=h2 with 1)"
    );

    let plan = QueryPlan::new("cpu".into(), vec![], 0, 4000, None, 10, 100, None, None).unwrap();
    let plan_res = exec.execute(plan).await.unwrap();
    assert_eq!(
        res.total_series_count, plan_res.total_series_count,
        "AST and plan paths must agree on the series count"
    );
}

/// The AST path previously had no result limits at all, so a query could
/// materialise any number of series regardless of `query.max_series`. It
/// must now cap series while still reporting the full matched count —
/// matching the plan path's truncation semantics.
#[tokio::test]
async fn test_execute_ast_applies_max_series_limit() {
    let (exec, _dir) = setup_with_data().await;
    // 3 points across 2 series (h1, h2): with a cap of 1 the result is
    // truncated but `total_series_count` still reflects both matches.
    let exec = exec.with_result_limits(1, 10_000);
    let expr = crate::parser::parse_expr("cpu").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(res.total_series_count, 2, "both series matched");
    assert_eq!(res.series.len(), 1, "only one series survives the cap");
}

/// `max_samples_per_series` bounds the points a range returns, by widening the
/// step, and never drops input samples: the newest sample stays visible.
#[tokio::test]
async fn test_execute_ast_widens_step_to_the_point_cap() {
    let (exec, _dir) = setup_with_data().await;
    let exec = exec.with_result_limits(10, 2);
    // Tiny step over [0, 4000): uncapped this would be 4000 evaluations.
    let expr = crate::parser::parse_expr("cpu{host=\"h1\"}").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1)).await.unwrap();
    assert!(
        res.series[0].samples.len() <= 2,
        "{:?}",
        res.series[0].samples
    );
    // The input is untouched: both h1 samples feed count_over_time.
    let expr = crate::parser::parse_expr("count_over_time(cpu{host=\"h1\"}[5m])").unwrap();
    let res = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(res.series[0].samples.last().unwrap().value, 2.0);
}

/// A query over the raw-sample budget fails; it does not return the oldest part.
#[tokio::test]
async fn test_execute_ast_fails_over_the_raw_sample_budget() {
    let (exec, _dir) = setup_with_data().await;
    let expr = crate::parser::parse_expr("cpu").unwrap();
    let err = exec
        .with_max_raw_samples(1)
        .execute_ast(&expr, 0, 4000, Some(1000))
        .await
        .unwrap_err();
    assert!(matches!(err, parqtel_core::Error::Validation(_)), "{err}");
}

/// A 2-day, 15s-scrape series is 11_520 samples, over the 10_000 per-series
/// cap. The cap used to keep the oldest 10_000 and silently lose the last
/// 7 hours; now the newest data is still evaluated.
#[tokio::test]
async fn test_long_series_keeps_recent_samples() {
    let dir = tempdir().unwrap();
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(BlockIndex::new(dir.path()))),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    );
    const SCRAPE: i64 = 15_000_000_000;
    const N: i64 = 2 * 24 * 3600 / 15;
    let labels = LabelSet::try_from_iter(vec![("host", "h")]).unwrap();
    let points: Vec<parqtel_core::DataPoint> = (1..=N)
        .map(|i| {
            parqtel_core::DataPoint::new(i * SCRAPE, MetricValue::Double(i as f64), labels.clone())
                .unwrap()
        })
        .collect();
    exec.memory_buffer().push_metrics("long", &points).await;

    let expr = crate::parser::parse_expr("long").unwrap();
    let end = N * SCRAPE;
    let hour = 3600 * 1_000_000_000;
    let res = exec
        .execute_ast(&expr, SCRAPE, end, Some(hour))
        .await
        .unwrap();
    let last = res.series[0].samples.last().unwrap();
    assert!(
        last.timestamp_ns >= end - hour && last.value > (N - 3 * 240) as f64,
        "newest samples must be visible, got {last:?}"
    );
}

#[test]
fn result_limits_are_clamped_above_zero() {
    // A zero cap would silently return nothing, which is a far worse
    // failure than ignoring the value.
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/nl")))),
        Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/nl")))),
        PathBuf::from("/tmp/nl/traces"),
    )
    .with_result_limits(0, 0)
    .with_max_raw_samples(0);
    assert_eq!(exec.max_series, 1);
    assert_eq!(exec.max_samples_per_series, 1);
    assert_eq!(exec.max_raw_samples, 1);
}

/// Every public constructor must produce an executor with the same
/// defaults; they previously duplicated their initialisation blocks, so a
/// new field could be added to one and forgotten in the others.
#[test]
fn all_constructors_share_defaults() {
    let index = Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/nc"))));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(Path::new("/tmp/nc"))));
    let dir = PathBuf::from("/tmp/nc/traces");

    let builders = vec![
        QueryExecutor::new(index.clone(), log_index.clone(), dir.clone()),
        QueryExecutor::with_buffer(
            index.clone(),
            log_index.clone(),
            parqtel_core::MemoryBuffer::new(),
            dir.clone(),
        ),
        QueryExecutor::with_trace_index(
            index.clone(),
            log_index.clone(),
            Arc::new(RwLock::new(BlockIndex::new(&dir))),
            parqtel_core::MemoryBuffer::new(),
            dir.clone(),
        ),
    ];
    for exec in builders {
        assert_eq!(exec.lookback_ns, 5 * 60 * 1_000_000_000);
        assert_eq!(exec.max_series, 1000);
        assert_eq!(exec.max_samples_per_series, 10_000);
        assert_eq!(exec.max_raw_samples, 5_000_000);
        assert_eq!(exec.trace_data_dir, dir, "trace dir must be honoured");
    }
}

#[tokio::test]
async fn test_execute_with_real_data() {
    let (exec, _dir) = setup_with_data().await;
    let plan = QueryPlan::new("cpu".into(), vec![], 0, 5000, None, 10, 100, None, None).unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert_eq!(res.points_scanned, 3);
    assert!(!res.series.is_empty());
    assert_eq!(res.total_series_count, 2); // h1 and h2
}

/// Prometheus drops `__name__` from `rate`/`abs` output but a bare selector
/// (the control) keeps it. The legacy plan path used to add it to every result.
#[tokio::test]
async fn test_execute_drops_metric_name_for_functions_only() {
    use crate::plan::AggregationOp;
    let (exec, _dir) = setup_with_data().await;
    for (op, keeps_name) in [
        (Some(AggregationOp::Rate), false),
        (Some(AggregationOp::Abs), false),
        (None, true),
    ] {
        let plan =
            QueryPlan::new("cpu".into(), vec![], 0, 5000, Some(5000), 10, 100, op, None).unwrap();
        let res = exec.execute(plan).await.unwrap();
        assert_eq!(res.series.len(), 2, "{op:?}");
        assert!(res.series.iter().any(|ts| !ts.samples.is_empty()), "{op:?}");
        for ts in &res.series {
            assert_eq!(ts.labels.get("__name__").is_some(), keeps_name, "{op:?}");
        }
    }
}

#[tokio::test]
async fn test_execute_with_label_matcher() {
    let (exec, _dir) = setup_with_data().await;
    let matchers = vec![LabelMatcher::equal("host", "h1")];
    let plan = QueryPlan::new("cpu".into(), matchers, 0, 5000, None, 10, 100, None, None).unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert_eq!(res.total_series_count, 1);
    assert_eq!(res.series[0].samples.len(), 2);
    // The block's series table finds the matching series without reading the
    // others, so only the 2 rows that matched are read - not all 3 of the
    // metric.
    assert_eq!(res.points_scanned, 2);
    // The volume histogram counts matched points only.
    assert_eq!(res.volume_summary.iter().sum::<u64>(), 2);
}

/// The AST path narrows by series too: rows of series the matcher rejects
/// are never read, so they are not counted.
#[tokio::test]
async fn test_execute_ast_matcher_pushdown_counts_scanned_rows() {
    let (exec, _dir) = setup_with_data().await;
    let expr = crate::parser::parse_expr(r#"sum(cpu{host="h1"})"#).unwrap();
    let res = exec.execute_ast(&expr, 0, 5000, Some(1000)).await.unwrap();
    assert_eq!(res.total_series_count, 1);
    assert_eq!(res.points_scanned, 2);

    let expr = crate::parser::parse_expr(r#"sum(cpu{host="nope"})"#).unwrap();
    let res = exec.execute_ast(&expr, 0, 5000, Some(1000)).await.unwrap();
    assert_eq!(res.total_series_count, 0);
    assert_eq!(res.points_scanned, 0);
    assert!(res.series.is_empty());
}

#[tokio::test]
async fn test_execute_max_series_truncation() {
    let (exec, _dir) = setup_with_data().await;
    let plan = QueryPlan::new("cpu".into(), vec![], 0, 5000, None, 1, 100, None, None).unwrap();
    let res = exec.execute(plan).await.unwrap();
    // max_series=1 so only 1 series returned, but total_series_count reflects all matched
    assert_eq!(res.series.len(), 1);
    assert_eq!(res.total_series_count, 2);
}

#[tokio::test]
async fn test_execute_with_step_aggregation() {
    let (exec, _dir) = setup_with_data().await;
    let plan = QueryPlan::new(
        "cpu".into(),
        vec![],
        0,
        5000,
        Some(5000),
        10,
        100,
        Some(crate::plan::AggregationOp::Avg),
        None,
    )
    .unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert!(!res.series.is_empty());
}

/// A `{service.name="x"}` selector narrows the scan at the block level. The
/// result must be identical to the unfiltered query — a prune that dropped a
/// row group holding the requested service would be silent data loss.
///
/// Uses its own fixture rather than `setup_with_data`, whose resource
/// attributes use the underscored `service_name` spelling. That spelling
/// populates neither the `service_name` column nor the reconstructed series
/// labels, so a `service.name` selector against it correctly matches
/// nothing — which would make this test prove nothing.
#[tokio::test]
async fn test_service_selector_matches_the_unfiltered_query() {
    let dir = tempdir().unwrap();
    let engine = Arc::new(ParquetStorageEngine::new(BlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    }));
    let storage: Arc<dyn StorageEngine> = engine.clone();

    // Two services, two series each — the dotted OTLP resource key, which
    // is what `extract_correlation_labels` reads.
    let metrics: Vec<parqtel_core::Metric> = ["web", "api"]
        .iter()
        .flat_map(|svc| {
            ["h1", "h2"].map(move |host| parqtel_core::Metric {
                name: "cpu".into(),
                kind: parqtel_core::MetricKind::Gauge,
                resource_attributes: LabelSet::try_from_iter(vec![(
                    "service.name",
                    (*svc).to_string(),
                )])
                .unwrap(),
                data_points: vec![
                    parqtel_core::DataPoint::new(
                        1000,
                        parqtel_core::MetricValue::Double(10.0),
                        LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
                    )
                    .unwrap(),
                    parqtel_core::DataPoint::new(
                        2000,
                        parqtel_core::MetricValue::Double(20.0),
                        LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
                    )
                    .unwrap(),
                ],
                ..Default::default()
            })
        })
        .collect();
    storage.write_metrics_batch(metrics).await.unwrap();
    // Persist off the runtime thread, as the other tests do: the sidecar
    // write is blocking I/O.
    let engine_for_persist = engine.clone();
    tokio::task::spawn_blocking(move || {
        let idx = engine_for_persist.metrics_index().blocking_read();
        let store = parqtel_core::BlockIndexStore::new(&idx);
        store.mark_dirty();
        parqtel_core::storage::persist_blocking(&idx, &store)
    })
    .await
    .unwrap()
    .unwrap();
    let mut index = BlockIndex::new(dir.path());
    index.load().unwrap();
    let exec = QueryExecutor::new(
        Arc::new(tokio::sync::RwLock::new(index)),
        Arc::new(tokio::sync::RwLock::new(BlockIndex::new(
            &dir.path().join("logs"),
        ))),
        dir.path().join("traces"),
    );

    let plain = crate::parser::parse_expr("cpu").unwrap();
    let unfiltered = exec.execute_ast(&plain, 0, 5000, Some(1000)).await.unwrap();
    assert_eq!(unfiltered.total_series_count, 4, "2 services x 2 hosts");

    let web = crate::parser::parse_expr(r#"cpu{service.name="web"}"#).unwrap();
    let filtered = exec.execute_ast(&web, 0, 5000, Some(1000)).await.unwrap();
    assert_eq!(
        filtered.total_series_count, 2,
        "service pruning must keep every series of the requested service"
    );
    assert!(
        filtered
            .series
            .iter()
            .all(|s| s.labels.get("service.name") == Some("web")),
        "only web series should come back"
    );

    let absent = crate::parser::parse_expr(r#"cpu{service.name="nope"}"#).unwrap();
    let absent = exec
        .execute_ast(&absent, 0, 5000, Some(1000))
        .await
        .unwrap();
    assert_eq!(absent.total_series_count, 0, "absent service -> no series");
}

#[tokio::test]
async fn test_execute_volume_summary() {
    let (exec, _dir) = setup_with_data().await;
    let plan = QueryPlan::new("cpu".into(), vec![], 0, 5000, None, 10, 100, None, None).unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert_eq!(res.volume_summary.len(), 60);
    let total: u64 = res.volume_summary.iter().sum();
    assert_eq!(total, 3); // 3 data points
}

#[tokio::test]
async fn test_execute_widens_plan_step_to_the_point_cap() {
    let (exec, _dir) = setup_with_data().await;
    let plan = QueryPlan::new(
        "cpu".into(),
        vec![],
        0,
        5000,
        Some(1),
        10,
        2,
        Some(crate::plan::AggregationOp::Avg),
        None,
    )
    .unwrap();
    let res = exec.execute(plan).await.unwrap();
    assert!(!res.series.is_empty());
    for s in &res.series {
        assert!(s.samples.len() <= 2, "{:?}", s.samples);
    }
}

fn write_q4_block(
    dir: &Path,
    file_name: &str,
    mut points: Vec<parqtel_core::DataPoint>,
    indexed: bool,
) -> BlockMetadata {
    points.sort_by(|a, b| {
        a.labels
            .fingerprint()
            .cmp(&b.labels.fingerprint())
            .then(a.timestamp_ns.cmp(&b.timestamp_ns))
    });
    let metric = Metric {
        name: "q4_metric".into(),
        kind: MetricKind::Gauge,
        data_points: points,
        ..Default::default()
    };
    let path = dir.join(file_name);
    if indexed {
        let run = MetricRun {
            name: &metric.name,
            kind: metric.kind,
            resource: &metric.resource_attributes,
            points: metric.data_points.iter().collect(),
        };
        let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
        parqtel_core::storage::write_block_file(
            &path,
            batch,
            "zstd",
            None,
            1024,
            None,
            Some(FooterIndex::Series(&table)),
        )
        .unwrap();
    } else {
        let batch = StorageModel::metrics_to_chunk(std::slice::from_ref(&metric)).unwrap();
        parqtel_core::storage::write_block_file(&path, batch, "zstd", None, 1024, None, None)
            .unwrap();
    }
    BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: metric
            .data_points
            .iter()
            .map(|point| point.timestamp_ns)
            .min()
            .unwrap(),
        end_timestamp_ns: metric
            .data_points
            .iter()
            .map(|point| point.timestamp_ns)
            .max()
            .unwrap(),
        row_count: metric.data_points.len(),
        size_bytes: std::fs::metadata(path).unwrap().len(),
        metric_names: HashSet::from([metric.name]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
    }
}

async fn q4_executor(
    blocks: Vec<(bool, Vec<parqtel_core::DataPoint>)>,
    buffered: Vec<parqtel_core::DataPoint>,
    max_series: usize,
) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    for (number, (indexed, points)) in blocks.into_iter().enumerate() {
        index.add(write_q4_block(
            dir.path(),
            &format!("q4-{number}.parquet"),
            points,
            indexed,
        ));
    }
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(index)),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    )
    .with_result_limits(max_series, 10_000);
    if !buffered.is_empty() {
        exec.memory_buffer()
            .push_metrics("q4_metric", &buffered)
            .await;
    }
    (exec, dir)
}

async fn reference_ast(
    exec: &QueryExecutor,
    expr: &crate::ast::Expr,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
) -> QueryResult {
    let metric = "q4_metric";
    let scan_start = start_ns.saturating_sub(60_000_000_000);
    let blocks = exec
        .index
        .read()
        .await
        .query(scan_start, end_ns, Some(metric));
    let scan = Scanner::scan_filtered(
        blocks,
        metric.into(),
        scan_start,
        end_ns,
        SeriesSelector::all(),
    )
    .await
    .unwrap();
    let (buffered, buffered_rows) = exec
        .buffer
        .scan_metrics_filtered(metric, scan_start, end_ns, None)
        .await;
    let mut raw = scan.points;
    raw.extend(buffered);
    let built = build_series_data(raw, start_ns, (end_ns - start_ns) / 60, usize::MAX);
    let mut data = crate::ast::SeriesData::default();
    data.insert(metric.into(), built.numeric);
    let mut hist_data = crate::ast::HistData::default();
    hist_data.insert(metric.into(), built.histograms);
    let mut result = QueryResult {
        series: evaluate_steps_to_series(
            expr,
            &data,
            &hist_data,
            &Default::default(),
            exec.lookback_ns,
            usize::MAX,
            (start_ns, end_ns, step_ns, step_ns),
        )
        .unwrap(),
        execution_time: std::time::Duration::ZERO,
        points_scanned: scan.rows_considered + buffered_rows,
        total_series_count: built.total_series,
        volume_summary: built.volume.to_vec(),
        scanned_blocks: scan.scanned_blocks,
        truncated_blocks: scan.truncated_blocks,
        warnings: Vec::new(),
    };
    // The cap cuts the answer, not what it was computed from.
    result.series.truncate(exec.max_series);
    result
}

async fn reference_plan(
    exec: &QueryExecutor,
    start_ns: i64,
    end_ns: i64,
    max_series: usize,
) -> QueryResult {
    let metric = "q4_metric";
    let blocks = exec
        .index
        .read()
        .await
        .query(start_ns, end_ns, Some(metric));
    let scan = Scanner::scan_filtered(
        blocks,
        metric.into(),
        start_ns,
        end_ns,
        SeriesSelector::all(),
    )
    .await
    .unwrap();
    let (buffered, buffered_rows) = exec
        .buffer
        .scan_metrics_filtered(metric, start_ns, end_ns, None)
        .await;
    let mut volume_summary = vec![0; 60];
    let window_ns = (end_ns - start_ns) / 60;
    let mut grouped: BTreeMap<u64, (LabelSet, Vec<(i64, MetricValue)>)> = BTreeMap::new();
    for point in scan.points.into_iter().chain(buffered) {
        if window_ns > 0 {
            let bucket = ((point.timestamp_ns - start_ns) / window_ns).clamp(0, 59) as usize;
            volume_summary[bucket] += 1;
        }
        grouped
            .entry(point.labels.fingerprint())
            .or_insert_with(|| (point.labels.clone(), Vec::new()))
            .1
            .push((point.timestamp_ns, point.value));
    }
    let total_series_count = grouped.len();
    let mut series = Vec::new();
    for (_, (labels, mut points)) in grouped.into_iter().take(max_series) {
        points.sort_by_key(|(timestamp, _)| *timestamp);
        let labels =
            labels.merge(&LabelSet::try_from_iter(vec![("__name__", metric.to_string())]).unwrap());
        series.push(TimeSeries {
            labels,
            samples: points
                .into_iter()
                .map(|(timestamp_ns, value)| Sample {
                    timestamp_ns,
                    value: v_to_f64(&value),
                })
                .collect(),
        });
    }
    QueryResult {
        series,
        execution_time: std::time::Duration::ZERO,
        points_scanned: scan.rows_considered + buffered_rows,
        total_series_count,
        volume_summary,
        scanned_blocks: scan.scanned_blocks,
        truncated_blocks: scan.truncated_blocks,
        warnings: Vec::new(),
    }
}

type CanonicalResult = (Vec<(String, Vec<(i64, u64)>)>, usize, Vec<u64>, u64);

fn canonical_result(result: &QueryResult) -> CanonicalResult {
    let mut series: Vec<_> = result
        .series
        .iter()
        .map(|series| {
            (
                series.labels.json_str().to_string(),
                series
                    .samples
                    .iter()
                    .map(|sample| (sample.timestamp_ns, sample.value.to_bits()))
                    .collect(),
            )
        })
        .collect();
    series.sort_by(|a, b| a.0.cmp(&b.0));
    (
        series,
        result.total_series_count,
        result.volume_summary.clone(),
        result.points_scanned,
    )
}

#[tokio::test]
async fn series_limited_scans_match_full_scan_across_blocks_and_buffer() {
    let at = |ts, host, value| point(ts, host, MetricValue::Double(value));
    let (exec, _dir) = q4_executor(
        vec![
            (
                true,
                vec![
                    at(100_000_000_000, "a", 1.0),
                    at(100_000_000_000, "b", 2.0),
                    at(100_000_000_000, "c", 3.0),
                ],
            ),
            (
                true,
                vec![
                    at(200_000_000_000, "a", 4.0),
                    at(200_000_000_000, "b", 5.0),
                    at(200_000_000_000, "d", 6.0),
                ],
            ),
            (
                true,
                vec![
                    at(300_000_000_000, "a", 7.0),
                    at(300_000_000_000, "c", 8.0),
                    at(300_000_000_000, "d", 9.0),
                ],
            ),
        ],
        vec![
            at(200_000_000_000, "a", 12.0),
            at(400_000_000_000, "a", 10.0),
            at(400_000_000_000, "e", 11.0),
        ],
        2,
    )
    .await;
    let expr = crate::parser::parse_expr("q4_metric").unwrap();
    let expected_ast = reference_ast(&exec, &expr, 0, 500_000_000_000, 100_000_000_000).await;
    let got_ast = exec
        .execute_ast(&expr, 0, 500_000_000_000, Some(100_000_000_000))
        .await
        .unwrap();
    assert_eq!(canonical_result(&got_ast), canonical_result(&expected_ast));

    let expected_plan = reference_plan(&exec, 0, 500_000_000_000, 2).await;
    let plan = QueryPlan::new(
        "q4_metric".into(),
        vec![],
        0,
        500_000_000_000,
        None,
        2,
        10_000,
        None,
        None,
    )
    .unwrap();
    let got_plan = exec.execute(plan).await.unwrap();
    assert_eq!(
        canonical_result(&got_plan),
        canonical_result(&expected_plan)
    );
}

/// An instant plan has no step; point-wise transforms must still apply.
#[tokio::test]
async fn test_instant_plan_applies_abs_ceil_floor_to_negatives() {
    use crate::plan::AggregationOp::{Abs, Ceil, Floor};
    let (exec, _dir) = q4_executor(
        vec![(true, vec![point(10, "a", MetricValue::Double(-1.5))])],
        Vec::new(),
        10,
    )
    .await;
    for (op, want) in [(Abs, 1.5), (Ceil, -1.0), (Floor, -2.0)] {
        let plan = QueryPlan::new_full(
            "q4_metric".into(),
            vec![],
            0,
            100,
            None,
            10,
            100,
            Some(op),
            None,
            None,
            vec![],
            vec![],
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let res = exec.execute(plan).await.unwrap();
        assert_eq!(res.series[0].samples[0].value, want, "{op:?}");
    }
}

#[tokio::test]
async fn series_limited_scan_matches_full_scan_below_the_limit() {
    let (exec, _dir) = q4_executor(
        vec![(
            true,
            vec![
                point(10, "a", MetricValue::Double(1.0)),
                point(20, "b", MetricValue::Double(2.0)),
            ],
        )],
        Vec::new(),
        10,
    )
    .await;
    let expr = crate::parser::parse_expr("q4_metric").unwrap();
    let expected = reference_ast(&exec, &expr, 0, 100, 10).await;
    let got = exec.execute_ast(&expr, 0, 100, Some(10)).await.unwrap();
    assert_eq!(canonical_result(&got), canonical_result(&expected));
}

#[tokio::test]
async fn histogram_series_survive_series_limited_scan() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    let points = ["a", "b"]
        .into_iter()
        .map(|host| {
            parqtel_core::DataPoint::new(
                100_000_000_000,
                MetricValue::histogram(3, 6.0, None, None, vec![1.0], vec![1, 2]),
                LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
            )
            .unwrap()
        })
        .collect();
    let block = write_q4_block(dir.path(), "q4-hist.parquet", points, true);
    index.add(block);
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(index)),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    )
    .with_result_limits(1, 10_000);
    let expr = crate::parser::parse_expr("histogram_count(q4_metric)").unwrap();
    let expected = reference_ast(&exec, &expr, 0, 200_000_000_000, 10_000_000_000).await;
    let got = exec
        .execute_ast(&expr, 0, 200_000_000_000, Some(10_000_000_000))
        .await
        .unwrap();
    assert_eq!(canonical_result(&got), canonical_result(&expected));
    assert_eq!(got.series.len(), 1);
}

#[tokio::test]
async fn series_limited_scan_matches_full_scan_with_legacy_block() {
    let (exec, _dir) = q4_executor(
        vec![
            (
                true,
                vec![
                    point(100, "a", MetricValue::Double(1.0)),
                    point(200, "b", MetricValue::Double(2.0)),
                ],
            ),
            (
                false,
                vec![
                    point(300, "a", MetricValue::Double(3.0)),
                    point(400, "c", MetricValue::Double(4.0)),
                ],
            ),
        ],
        Vec::new(),
        2,
    )
    .await;
    let expr = crate::parser::parse_expr("q4_metric").unwrap();
    let expected = reference_ast(&exec, &expr, 0, 500, 10).await;
    let got = exec.execute_ast(&expr, 0, 500, Some(10)).await.unwrap();
    assert_eq!(canonical_result(&got), canonical_result(&expected));
}

const NS: i64 = 1_000_000_000;
const HOUR_NS: i64 = 3600 * NS;

/// Two counters sampled every minute at :30s, with a reset. Add exact-edge
/// samples in rolled history and start the retained raw blocks on a bucket boundary.
fn counter_points(from: i64, hours: i64) -> Vec<parqtel_core::DataPoint> {
    let mut out = Vec::new();
    for (host, step) in [("a", 3.0), ("b", 5.0)] {
        let mut v = 0.0;
        for n in 0..hours * 60 {
            v = if n == hours * 20 { 1.0 } else { v + step };
            let labels = LabelSet::try_from_iter(vec![("host", host)]).unwrap();
            let ts = from + n * 60 * NS;
            let ts = if matches!(n, 240 | 2880) {
                ts
            } else {
                ts + 30 * NS
            };
            out.push(parqtel_core::DataPoint::new(ts, MetricValue::Double(v), labels).unwrap());
        }
    }
    out
}

/// Three days of raw data with rollups built from them, then raw retention
/// drops the first two days. Returns the executor that sees only the last day
/// plus rollups, one that still sees everything, and the base time.
async fn rollup_pair() -> (QueryExecutor, QueryExecutor, i64, tempfile::TempDir) {
    rollup_pair_with(false).await
}

/// `mid_bucket` adds a raw block that starts 20 minutes before the first recent
/// block. The oldest raw sample then falls inside an hour bucket, so the seam
/// lies in the middle of data that both raw and rollup hold.
async fn rollup_pair_with(
    mid_bucket: bool,
) -> (QueryExecutor, QueryExecutor, i64, tempfile::TempDir) {
    rollup_pair_inner(mid_bucket, false).await
}

/// `post_frontier_only` rolls up and answers from the post-frontier blocks alone,
/// so no rollup bucket holds data that raw has expired.
async fn rollup_pair_inner(
    mid_bucket: bool,
    post_frontier_only: bool,
) -> (QueryExecutor, QueryExecutor, i64, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let day = 24 * HOUR_NS;
    let base = chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap()
        .div_euclid(day)
        * day
        - 5 * day;
    let mut all_blocks = Vec::new();
    for n in 0..12 {
        let from = base + n * 6 * HOUR_NS;
        let points: Vec<_> = counter_points(base, 72)
            .into_iter()
            .filter(|p| p.timestamp_ns >= from && p.timestamp_ns < from + 6 * HOUR_NS)
            .collect();
        all_blocks.push(write_q4_block(
            dir.path(),
            &format!("q4-{n}.parquet"),
            points,
            true,
        ));
    }
    let mut full = BlockIndex::new(dir.path());
    let mut recent = BlockIndex::new(dir.path());
    for block in &all_blocks {
        full.add(block.clone());
        if block.start_timestamp_ns >= base + 2 * day {
            recent.add(block.clone());
        }
    }
    if mid_bucket {
        let from = base + 2 * day - 20 * 60 * NS;
        let points: Vec<_> = counter_points(base, 72)
            .into_iter()
            .filter(|p| p.timestamp_ns >= from && p.timestamp_ns < base + 2 * day)
            .collect();
        let block = write_q4_block(dir.path(), "q4-mid.parquet", points, true);
        recent.add(block);
    }
    let full = if post_frontier_only {
        let mut post = BlockIndex::new(dir.path());
        for block in &all_blocks {
            if block.start_timestamp_ns >= base + 2 * day {
                post.add(block.clone());
            }
        }
        if mid_bucket {
            let from = base + 2 * day - 20 * 60 * NS;
            let points: Vec<_> = counter_points(base, 72)
                .into_iter()
                .filter(|p| p.timestamp_ns >= from && p.timestamp_ns < base + 2 * day)
                .collect();
            post.add(write_q4_block(
                dir.path(),
                "q4-mid-post.parquet",
                points,
                true,
            ));
        }
        Arc::new(RwLock::new(post))
    } else {
        Arc::new(RwLock::new(full))
    };
    let service = parqtel_core::RollupService::open(
        dir.path(),
        full.clone(),
        parqtel_core::storage::RetentionHold::new(),
        BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        },
        parqtel_core::RollupConfig::default(),
    )
    .unwrap();
    for _ in 0..400 {
        let stats = service.pass(base + 4 * day).await;
        if stats.built_5m == 0 && stats.built_1h == 0 && stats.deferred == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let logs = || Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let (five, hour) = service.tiers();
    let rolled = QueryExecutor::new(
        Arc::new(RwLock::new(recent)),
        logs(),
        dir.path().join("traces"),
    )
    .with_rollups(five, hour);
    let truth = QueryExecutor::new(full, logs(), dir.path().join("traces"));
    (rolled, truth, base, dir)
}

fn assert_same(got: &QueryResult, want: &QueryResult) {
    assert_eq!(got.series.len(), want.series.len());
    assert!(!got.series.is_empty());
    for (g, w) in got.series.iter().zip(&want.series) {
        assert_eq!(g.labels, w.labels);
        assert_eq!(g.samples.len(), w.samples.len(), "{:?}", g.labels);
        for (a, b) in g.samples.iter().zip(&w.samples) {
            assert_eq!(a.timestamp_ns, b.timestamp_ns);
            assert!(
                (a.value - b.value).abs() <= 1e-9 * a.value.abs().max(b.value.abs()).max(1.0),
                "{} vs {} at {}",
                a.value,
                b.value,
                a.timestamp_ns
            );
        }
    }
}

/// Several selectors of one rollup-served metric share one read and still
/// answer what the raw data answers: `f(A) + g(B)` over expired history, with
/// overlapping, nested and disjoint selectors.
#[tokio::test]
async fn overlapping_selectors_over_rollup_history_match_the_raw_answer() {
    let (rolled, truth, base, _dir) = rollup_pair().await;
    let (five, _) = rolled.rollups.as_ref().unwrap();
    let mut five = five.write().await;
    let expired: Vec<_> = five
        .blocks
        .iter()
        .filter(|b| b.start_timestamp_ns < base + 24 * HOUR_NS)
        .map(|b| b.path.clone())
        .collect();
    for path in expired {
        five.remove(&path);
    }
    drop(five);
    let (start, end) = (base + 6 * HOUR_NS, base + 60 * HOUR_NS);
    for query in [
        "sum(rate(q4_metric{host=~\"a|b\"}[1h])) + sum(rate(q4_metric{host=\"a\"}[1h]))",
        "sum(rate(q4_metric[1h])) + sum(rate(q4_metric{host=\"b\"}[1h]))",
        "sum(avg_over_time(q4_metric{host=\"a\"}[1h])) + sum(max_over_time(q4_metric{host=\"b\"}[1h]))",
        "sum(increase(q4_metric{host!=\"a\"}[1h])) + sum(increase(q4_metric{host=~\"a|b\"}[1h]))",
        // Counting series shows which hosts each selector sees: a selector that
        // also received the other host's rolled series would count two.
        "count(max_over_time(q4_metric{host=\"a\"}[1h])) + count(max_over_time(q4_metric{host=~\"a|b\"}[1h]))",
        "count(max_over_time(q4_metric{host=\"b\"}[1h])) * count(max_over_time(q4_metric{host=\"a\"}[1h]))",
        // Unaggregated: each side keeps its labels, so a leaked series from the
        // other selector changes which series match.
        "max_over_time(q4_metric{host=\"a\"}[1h]) + on(host) max_over_time(q4_metric{host=~\"a|b\"}[1h])",
    ] {
        let expr = crate::parser::parse_expr(query).unwrap();
        let got = rolled
            .execute_ast(&expr, start, end, Some(HOUR_NS))
            .await
            .unwrap();
        let want = truth
            .execute_ast(&expr, start, end, Some(HOUR_NS))
            .await
            .unwrap();
    assert!(
            got.warnings.iter().any(|w| w.contains("1h+5m rollups")),
            "{query}: {:?}",
            got.warnings
        );
        assert_same(&got, &want);
    }
}

/// With a series cap of one, each selector of a rollup-served metric keeps its
/// own smallest series, as the same query over raw data does. Both hosts also
/// exist in the raw tail, so this does not pin the rolled series' own selector
/// attribution; that would need a host present only in rolled history.
#[tokio::test]
async fn each_selector_over_rollup_history_keeps_its_own_capped_series() {
    let (rolled, truth, base, _dir) = rollup_pair().await;
    let (five, _) = rolled.rollups.as_ref().unwrap();
    let mut five = five.write().await;
    let expired: Vec<_> = five
        .blocks
        .iter()
        .filter(|b| b.start_timestamp_ns < base + 24 * HOUR_NS)
        .map(|b| b.path.clone())
        .collect();
    for path in expired {
        five.remove(&path);
    }
    drop(five);
    let rolled = rolled.with_result_limits(1, usize::MAX);
    let truth = truth.with_result_limits(1, usize::MAX);
    let (start, end) = (base + 6 * HOUR_NS, base + 60 * HOUR_NS);
    // `a` and `b` are the only hosts. The selector `host="b"` must keep `b`
    // even though `a` sorts first in the other selector's union.
    let query = "sum(max_over_time(q4_metric{host=\"b\"}[1h])) + sum(max_over_time(q4_metric{host=~\"a|b\"}[1h]))";
    let expr = crate::parser::parse_expr(query).unwrap();
    let got = rolled
        .execute_ast(&expr, start, end, Some(HOUR_NS))
        .await
        .unwrap();
    let want = truth
        .execute_ast(&expr, start, end, Some(HOUR_NS))
        .await
        .unwrap();
    assert!(got.warnings.iter().any(|w| w.contains("1h+5m rollups")));
    assert_same(&got, &want);
}

#[tokio::test]
async fn range_functions_over_expired_history_match_the_raw_answer() {
    let (rolled, truth, base, _dir) = rollup_pair().await;
    let (five, _) = rolled.rollups.as_ref().unwrap();
    let mut five = five.write().await;
    let expired: Vec<_> = five
        .blocks
        .iter()
        .filter(|b| b.start_timestamp_ns < base + 24 * HOUR_NS)
        .map(|b| b.path.clone())
        .collect();
    for path in expired {
        five.remove(&path);
    }
    drop(five);
    // Avoid the deliberate rollup edge at +4h. The query crosses to raw at +48h.
    let (start, end) = (base + 6 * HOUR_NS, base + 60 * HOUR_NS);
    for query in [
        "increase(q4_metric[1h])",
        "rate(q4_metric[1h])",
        "sum(rate(q4_metric[1h]))",
        "avg_over_time(q4_metric[1h])",
        "max_over_time(q4_metric[1h])",
        "q4_metric",
    ] {
        let expr = crate::parser::parse_expr(query).unwrap();
        let got = rolled
            .execute_ast(&expr, start, end, Some(HOUR_NS))
            .await
            .unwrap();
        let want = truth
            .execute_ast(&expr, start, end, Some(HOUR_NS))
            .await
            .unwrap();
        assert!(
            got.warnings.iter().any(|w| w.contains("1h+5m rollups")),
            "{query}: {:?}",
            got.warnings
        );
        assert_same(&got, &want);
    }
}

#[tokio::test]
async fn rollup_window_end_counts_the_sample_at_an_aligned_end() {
    let (rolled, truth, base, _dir) = rollup_pair().await;
    let at = base + 4 * HOUR_NS;
    let expr = crate::parser::parse_expr("count_over_time(q4_metric{host=\"a\"}[1h])").unwrap();
    let got = rolled
        .execute_ast(&expr, at, at + 1, Some(HOUR_NS))
        .await
        .unwrap();
    let raw = truth
        .execute_ast(&expr, at, at + 1, Some(HOUR_NS))
        .await
        .unwrap();
    assert_eq!(
        got.series[0].samples[0].value,
        raw.series[0].samples[0].value
    );
    assert!(got.warnings.iter().any(|w| w.contains("window edges")));
}

#[tokio::test]
async fn rollup_seam_keeps_disjoint_late_samples_and_rejects_overlaps() {
    let (rolled, _truth, base, _dir) = rollup_pair().await;
    let seam = base + 48 * HOUR_NS;
    let start = seam - 60 * NS;
    for host in ["late", "a"] {
        let point = parqtel_core::DataPoint::new(
            start,
            MetricValue::Double(7.0),
            LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
        )
        .unwrap();
        rolled.buffer.push_metrics("q4_metric", &[point]).await;
        let expr = crate::parser::parse_expr(&format!("q4_metric{{host=\"{host}\"}}")).unwrap();
        let got = rolled.execute_ast(&expr, start, seam, Some(HOUR_NS)).await;
        if host == "late" {
            assert_eq!(got.unwrap().series[0].samples[0].value, 7.0);
        } else {
            assert!(
                matches!(got, Err(parqtel_core::Error::Validation(msg)) if msg.contains("raw samples overlap"))
            );
        }
    }
}

#[tokio::test]
async fn rollup_seam_range_functions_match_raw_truth_without_double_counting() {
    let (rolled, truth, base, _dir) = rollup_pair_with(true).await;
    let at = base + 2 * 24 * HOUR_NS + 30 * 60 * NS;
    for expr_src in [
        "count_over_time(q4_metric{host=\"a\"}[1h])",
        "increase(q4_metric{host=\"a\"}[1h])",
    ] {
        let expr = crate::parser::parse_expr(expr_src).unwrap();
        let got = rolled
            .execute_ast(&expr, at, at + 1, Some(HOUR_NS))
            .await
            .unwrap();
        let raw = truth
            .execute_ast(&expr, at, at + 1, Some(HOUR_NS))
            .await
            .unwrap();
        assert_eq!(
            got.series[0].samples[0].value, raw.series[0].samples[0].value,
            "{expr_src} double counted or dropped samples at the seam"
        );
    }
}

#[tokio::test]
async fn rollup_min_range_still_errors_when_history_has_expired() {
    // Raw history before the frontier is expired here, so a 5m range is refused.
    let (rolled, _truth, base, _dir) = rollup_pair_with(true).await;
    let frontier = base + 2 * 24 * HOUR_NS;
    let expr = crate::parser::parse_expr("count_over_time(q4_metric{host=\"a\"}[1m])").unwrap();
    let got = rolled
        .execute_ast(&expr, frontier - HOUR_NS, frontier + HOUR_NS, Some(60 * NS))
        .await;
    assert!(
        matches!(got, Err(parqtel_core::Error::Validation(msg)) if msg.contains("exists only at")),
        "expired history must keep the min-range error"
    );
}

#[tokio::test]
async fn rollup_without_expired_history_answers_from_raw_and_matches_truth() {
    let (rolled, truth, base, _dir) = rollup_pair_inner(true, true).await;
    let frontier = base + 2 * 24 * HOUR_NS;
    let expr = crate::parser::parse_expr("count_over_time(q4_metric{host=\"a\"}[3m])").unwrap();
    let (start, end) = (frontier - 30 * 60 * NS, frontier + 30 * 60 * NS);
    let got = rolled
        .execute_ast(&expr, start, end, Some(60 * NS))
        .await
        .expect("raw-only answer when no history has expired");
    let want = truth
        .execute_ast(&expr, start, end, Some(60 * NS))
        .await
        .unwrap();
    assert_same(&got, &want);
}

#[tokio::test]
async fn rollup_hole_over_expired_history_errors_instead_of_dropping_samples() {
    let (rolled, _truth, base, _dir) = rollup_pair().await;
    let (five, _hour) = rolled.rollups.clone().expect("rollup tiers");
    let frontier = base + 2 * 24 * HOUR_NS;
    // The 5m block for the hour before the frontier holds history raw no longer has.
    let target = {
        let idx = five.read().await;
        idx.blocks
            .iter()
            .find(|b| b.start_timestamp_ns == frontier - HOUR_NS)
            .map(|b| b.path.clone())
    };
    let path = target.expect("5m block for the hour before the frontier");
    five.write().await.remove(&path);
    let expr = crate::parser::parse_expr("count_over_time(q4_metric{host=\"a\"}[1h])").unwrap();
    let got = rolled
        .execute_ast(&expr, frontier, frontier + 1, Some(HOUR_NS))
        .await;
    assert!(
        matches!(got, Err(parqtel_core::Error::Internal(msg)) if msg.contains("no block for the window")),
        "a hole over expired history must fail the query"
    );
}

#[tokio::test]
async fn rollup_reads_widen_a_fine_step_and_refuse_raw_only_functions() {
    let (rolled, _truth, base, _dir) = rollup_pair().await;
    let expr = crate::parser::parse_expr("increase(q4_metric[1h])").unwrap();
    let got = rolled
        .execute_ast(&expr, base + 4 * HOUR_NS, base + 6 * HOUR_NS, Some(60 * NS))
        .await
        .unwrap();
    assert!(got.warnings.iter().any(|w| w.contains("step widened")));
    let samples = &got.series[0].samples;
    assert_eq!(samples[1].timestamp_ns - samples[0].timestamp_ns, 300 * NS);

    let expr = crate::parser::parse_expr("deriv(q4_metric[1h])").unwrap();
    let err = rolled
        .execute_ast(&expr, base + 4 * HOUR_NS, base + 6 * HOUR_NS, Some(HOUR_NS))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("expired"), "{err}");
}

/// The first series' value at its last evaluation step (t = 4000).
fn only_value(res: &QueryResult) -> Option<f64> {
    res.series
        .first()
        .and_then(|s| s.samples.last())
        .map(|s| s.value)
}

/// A selector written twice, or two selectors that overlap, must read each
/// series once. `cpu` holds h1 = {10 @1000, 20 @2000} and h2 = {30 @3000}.
#[tokio::test]
async fn repeated_and_overlapping_selectors_count_each_series_once() {
    let (exec, _dir) = setup_with_data().await;
    let at = |q: &str| {
        let exec = &exec;
        let expr = crate::parser::parse_expr(q).unwrap();
        async move { exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap() }
    };

    let one = at("sum(cpu)").await;
    assert_eq!(only_value(&one), Some(50.0), "h1 latest 20 + h2 30");

    let twice = at("sum(cpu) + sum(cpu)").await;
    assert_eq!(
        only_value(&twice),
        Some(100.0),
        "each sum counts the series once"
    );
    assert_eq!(
        twice.points_scanned, one.points_scanned,
        "one physical read"
    );
    assert_eq!(twice.total_series_count, one.total_series_count);

    // Overlapping, not identical: h1 is matched by both selectors.
    let overlap = at("sum(cpu{host=\"h1\"}) + sum(cpu)").await;
    assert_eq!(only_value(&overlap), Some(70.0), "20 + (20 + 30)");
    assert_eq!(overlap.total_series_count, 2, "h1 and h2, each once");

    // Disjoint selectors read their own series.
    let disjoint = at("sum(cpu{host=\"h1\"}) + sum(cpu{host=\"h2\"})").await;
    assert_eq!(only_value(&disjoint), Some(50.0));
    assert_eq!(disjoint.total_series_count, 2);

    // Matcher order does not make a selector a different read.
    let reordered =
        at("sum(cpu{host=\"h1\",__name__=\"cpu\"}) + sum(cpu{__name__=\"cpu\",host=\"h1\"})").await;
    assert_eq!(only_value(&reordered), Some(40.0));
}

/// The raw-sample budget counts physical reads. `cpu` holds 3 samples, so a
/// budget of 3 fits one read of it however many times the expression names it,
/// and a budget of 2 fails with the configured error rather than half-answering.
#[tokio::test]
async fn repeated_selector_is_charged_to_the_raw_budget_once() {
    let (exec, _dir) = setup_with_data().await;
    let exec = exec.with_max_raw_samples(3);
    for q in ["sum(cpu)", "sum(cpu) + sum(cpu)"] {
        let expr = crate::parser::parse_expr(q).unwrap();
        assert!(
            exec.execute_ast(&expr, 0, 4000, Some(1000)).await.is_ok(),
            "{q}: one read of 3 samples fits a budget of 3"
        );
    }

    let (tight, _dir) = setup_with_data().await;
    let tight = tight.with_max_raw_samples(2);
    let expr = crate::parser::parse_expr("sum(cpu) + sum(cpu)").unwrap();
    let err = tight
        .execute_ast(&expr, 0, 4000, Some(1000))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("query.max_raw_samples"), "{err}");
}

/// `query.max_series` cuts what is returned, never what is aggregated or joined,
/// and a cut result says so. `cpu` has two series, h1 and h2.
#[tokio::test]
async fn the_series_cap_never_changes_an_aggregate() {
    let (exec, _dir) = setup_with_data().await;
    let exec = exec.with_result_limits(1, 10_000);
    let run = |q: &str| {
        let exec = &exec;
        let expr = crate::parser::parse_expr(q).unwrap();
        async move { exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap() }
    };

    assert_eq!(only_value(&run("count(cpu)").await), Some(2.0));
    assert_eq!(
        only_value(&run("count(cpu) + count(cpu{host=\"h1\"})").await),
        Some(3.0)
    );
    for query in ["cpu", "max_over_time(cpu[1m])", "cpu * 2"] {
        let res = run(query).await;
        assert_eq!(res.series.len(), 1, "{query}");
        assert_eq!(
            res.warnings,
            ["showing 1 of 2 series (query.max_series)"],
            "{query}"
        );
    }
}

/// An expression that keeps every series may not build an unbounded result for
/// `query.max_series` to cut afterwards: 6 points against 1 series of 4.
#[tokio::test]
async fn an_oversized_result_is_refused() {
    let (exec, _dir) = setup_with_data().await;
    let exec = exec.with_result_limits(1, 4);
    let expr = crate::parser::parse_expr("cpu * 2").unwrap();
    let err = exec
        .execute_ast(&expr, 1000, 4000, Some(1000))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("produces more than 4 points"),
        "{err}"
    );
}

/// Instant selectors read only the newest sample before each evaluation time,
/// so the scan keeps no more, answers as a full read does, and charges the
/// budget with what it kept.
#[tokio::test]
async fn instant_selectors_keep_one_sample_a_step() {
    const SEC: i64 = 1_000_000_000;
    let points: Vec<_> = ["a", "b"]
        .iter()
        .flat_map(|host| {
            (1..=600).map(move |i| point(i * SEC, host, MetricValue::Double(i as f64)))
        })
        .collect();
    let (exec, _dir) = q4_executor(vec![(true, points)], Vec::new(), 1000).await;
    let exec = exec.with_max_raw_samples(50);
    let (start, end, step) = (100 * SEC + 1, 600 * SEC, 60 * SEC);
    for query in [
        "q4_metric",
        "sum(q4_metric)",
        "timestamp(q4_metric) - q4_metric",
    ] {
        let expr = crate::parser::parse_expr(query).unwrap();
        let got = exec
            .execute_ast(&expr, start, end, Some(step))
            .await
            .unwrap();
        let want = reference_ast(&exec, &expr, start, end, step).await;
        // Series only: the reference helper pads its scan differently.
        assert_eq!(
            canonical_result(&got).0,
            canonical_result(&want).0,
            "{query}"
        );
    }
    // A range function reads every sample, and the budget says so.
    let expr = crate::parser::parse_expr("sum_over_time(q4_metric[1m])").unwrap();
    assert!(exec
        .execute_ast(&expr, start, end, Some(step))
        .await
        .is_err());
}

/// A series that yields nothing takes no place under the cap: `irate` needs two
/// samples, and whichever host sorts first, the one with two is returned.
#[tokio::test]
async fn a_series_without_output_takes_no_place_under_the_cap() {
    for (one, two) in [("a", "b"), ("b", "a")] {
        let points = vec![
            point(1_000_000_000, one, MetricValue::Double(1.0)),
            point(1_000_000_000, two, MetricValue::Double(1.0)),
            point(2_000_000_000, two, MetricValue::Double(3.0)),
        ];
        let (exec, _dir) = q4_executor(vec![(true, points)], Vec::new(), 1).await;
        let expr = crate::parser::parse_expr("irate(q4_metric[1m])").unwrap();
        let res = exec
            .execute_ast(&expr, 2_000_000_000, 2_000_000_000, None)
            .await
            .unwrap();
        assert_eq!(res.series.len(), 1, "only {two} has a rate");
        assert_eq!(res.series[0].labels.get("host"), Some(two));
    }
}

/// Hooks are process-global: tests that install one take turns.
static COMPACTION_RACE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn cpu_block(path: &Path, hosts: &[&str]) -> BlockMetadata {
    let points: Vec<parqtel_core::DataPoint> = hosts
        .iter()
        .flat_map(|h| (1..=4).map(move |i| point(i * 1000, h, MetricValue::Double(i as f64))))
        .collect();
    let resource = LabelSet::default();
    let mut sorted: Vec<&parqtel_core::DataPoint> = points.iter().collect();
    sorted.sort_by(|a, b| {
        a.labels
            .fingerprint()
            .cmp(&b.labels.fingerprint())
            .then(a.timestamp_ns.cmp(&b.timestamp_ns))
    });
    let (batch, table) = StorageModel::metric_runs_to_block(&[MetricRun {
        name: "race_cpu",
        kind: MetricKind::Gauge,
        resource: &resource,
        points: sorted,
    }])
    .unwrap();
    parqtel_core::storage::write_block_file(
        path,
        batch,
        "uncompressed",
        None,
        8,
        None,
        Some(FooterIndex::Series(&table)),
    )
    .unwrap();
    BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: 1000,
        end_timestamp_ns: 4000,
        row_count: points.len(),
        size_bytes: 0,
        metric_names: HashSet::from(["race_cpu".into()]),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
    }
}

/// A compaction lands between a query's planning and value passes: the sources
/// are gone and a merged block is in the index. The query must return exactly the
/// merged rows, once, not nothing and not the sources' rows twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_compaction_between_the_passes_does_not_change_the_answer() {
    let _guard = COMPACTION_RACE.lock().await;
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.parquet");
    let b_path = dir.path().join("b.parquet");
    let merged_path = dir.path().join("merged.parquet");
    let a = cpu_block(&a_path, &["h1"]);
    let b = cpu_block(&b_path, &["h2"]);

    let mut index = BlockIndex::new(dir.path());
    index.add(a);
    index.add(b);
    let index = Arc::new(RwLock::new(index));
    let exec = QueryExecutor::new(
        index.clone(),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    );

    // The compaction: written once, retired sources, merged block indexed. It runs
    // the first time the hook is reached; a rescan must not trigger it again.
    let merged = cpu_block(&merged_path, &["h1", "h2"]);
    let (ra, rb, idx) = (a_path.clone(), b_path.clone(), index.clone());
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fired_in_hook = fired.clone();
    parqtel_core::storage::set_between_passes(Some(Box::new(move |planned| {
        // Only this test's blocks, and only once: a rescan must not retire them
        // again, and a scan from another test must be left alone.
        if !planned.contains(&ra) || fired_in_hook.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        std::fs::remove_file(&ra).unwrap();
        std::fs::remove_file(&rb).unwrap();
        // The hook runs on a runtime worker, which must not block on the async
        // lock; a plain thread can.
        let (idx, ra, rb, merged) = (idx.clone(), ra.clone(), rb.clone(), merged.clone());
        std::thread::spawn(move || {
            idx.blocking_write().replace(&[ra, rb], Some(merged));
        })
        .join()
        .unwrap();
    })));

    let expr = crate::parser::parse_expr("count(race_cpu)").unwrap();
    let res = exec.execute_ast(&expr, 0, 5000, Some(1000)).await;
    parqtel_core::storage::set_between_passes(None);
    let res = res.unwrap();

    assert!(
        fired.load(std::sync::atomic::Ordering::SeqCst),
        "the race ran"
    );
    assert_eq!(
        res.total_series_count, 2,
        "h1 and h2, from the merged block"
    );
    assert_eq!(res.points_scanned, 8, "4 samples each, read once");
    assert_eq!(
        res.series[0].samples.last().map(|s| s.value),
        Some(2.0),
        "two series present at the last step"
    );
}

/// The legacy plan path has its own scan and its own retry. Same race, same
/// answer: the merged block's rows, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_compaction_between_the_passes_does_not_change_a_plan_query() {
    let _guard = COMPACTION_RACE.lock().await;
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("pa.parquet");
    let b_path = dir.path().join("pb.parquet");
    let merged_path = dir.path().join("pmerged.parquet");
    let a = cpu_block(&a_path, &["h1"]);
    let b = cpu_block(&b_path, &["h2"]);

    let mut index = BlockIndex::new(dir.path());
    index.add(a);
    index.add(b);
    let index = Arc::new(RwLock::new(index));
    let exec = QueryExecutor::new(
        index.clone(),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    );
    let merged = cpu_block(&merged_path, &["h1", "h2"]);
    let (ra, rb, idx) = (a_path.clone(), b_path.clone(), index.clone());
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fired_in_hook = fired.clone();
    parqtel_core::storage::set_between_passes(Some(Box::new(move |planned| {
        if !planned.contains(&ra) || fired_in_hook.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        std::fs::remove_file(&ra).unwrap();
        std::fs::remove_file(&rb).unwrap();
        let (idx, ra, rb, merged) = (idx.clone(), ra.clone(), rb.clone(), merged.clone());
        std::thread::spawn(move || {
            idx.blocking_write().replace(&[ra, rb], Some(merged));
        })
        .join()
        .unwrap();
    })));

    let plan = QueryPlan::new(
        "race_cpu".into(),
        vec![],
        0,
        5000,
        None,
        10,
        100,
        None,
        None,
    )
    .unwrap();
    let res = exec.execute(plan).await;
    parqtel_core::storage::set_between_passes(None);
    let res = res.unwrap();

    assert!(
        fired.load(std::sync::atomic::Ordering::SeqCst),
        "the race ran"
    );
    assert_eq!(
        res.total_series_count, 2,
        "h1 and h2, from the merged block"
    );
    assert_eq!(res.points_scanned, 8, "4 samples each, read once");
}

/// Three blocks (two with a series table, one without) and a buffer holding more
/// of host `a` plus a host only the buffer knows. `host` is the only label, so a
/// matcher on it picks series sets that overlap and are disjoint at will.
async fn overlap_executor(max_series: usize) -> (QueryExecutor, tempfile::TempDir) {
    let at = |ts, host, value| point(ts, host, MetricValue::Double(value));
    q4_executor(
        vec![
            (
                true,
                vec![
                    at(100_000_000_000, "a", 1.0),
                    at(100_000_000_000, "b", 2.0),
                    at(100_000_000_000, "c", 3.0),
                ],
            ),
            (
                false,
                vec![
                    at(200_000_000_000, "a", 4.0),
                    at(200_000_000_000, "b", 5.0),
                    at(200_000_000_000, "d", 6.0),
                ],
            ),
            (
                true,
                vec![
                    at(300_000_000_000, "a", 7.0),
                    at(300_000_000_000, "c", 8.0),
                    at(300_000_000_000, "d", 9.0),
                ],
            ),
        ],
        vec![
            at(200_000_000_000, "a", 12.0),
            at(400_000_000_000, "a", 10.0),
            at(400_000_000_000, "e", 11.0),
        ],
        max_series,
    )
    .await
}

fn by_time(res: &QueryResult) -> BTreeMap<i64, f64> {
    res.series
        .iter()
        .flat_map(|s| s.samples.iter())
        .map(|s| (s.timestamp_ns, s.value))
        .collect()
}

async fn run_q4(exec: &QueryExecutor, q: &str) -> QueryResult {
    let expr = crate::parser::parse_expr(q).unwrap();
    exec.execute_ast(&expr, 0, 500_000_000_000, Some(100_000_000_000))
        .await
        .unwrap()
}

/// Selectors of one metric share a read. For overlapping, disjoint and nested
/// selectors, over indexed and unindexed blocks and the buffer, with an offset,
/// `f(A) + g(B)` equals the two evaluated alone and added, while reading fewer
/// rows than the two reads together.
#[tokio::test]
async fn overlapping_selectors_share_one_read_and_keep_their_own_answers() {
    let (exec, _dir) = overlap_executor(1000).await;
    let pairs = [
        // overlap on b
        (
            "sum(q4_metric{host=~\"a|b\"})",
            "sum(q4_metric{host=~\"b|c\"})",
        ),
        // disjoint
        ("sum(q4_metric{host=\"a\"})", "sum(q4_metric{host=\"d\"})"),
        // one contains the other
        ("sum(q4_metric{host=\"a\"})", "sum(q4_metric)"),
        // a series only the buffer holds, and a matcher no series satisfies
        (
            "sum(q4_metric{host=\"e\"})",
            "sum(q4_metric{host=\"nope\"})",
        ),
        // not-equal and absent-label semantics
        (
            "sum(q4_metric{host!=\"a\"})",
            "sum(q4_metric{nolabel=\"\"})",
        ),
        // an offset on one side
        (
            "sum(sum_over_time(q4_metric{host=~\"a|b\"}[150s] offset 100s))",
            "sum(q4_metric{host=~\"b|c\"})",
        ),
    ];
    for (left, right) in pairs {
        let a = run_q4(&exec, left).await;
        let b = run_q4(&exec, right).await;
        let both = run_q4(&exec, &format!("{left} + {right}")).await;

        let (ta, tb) = (by_time(&a), by_time(&b));
        let want: BTreeMap<i64, f64> = ta
            .iter()
            .filter_map(|(t, x)| tb.get(t).map(|y| (*t, x + y)))
            .collect();
        assert_eq!(by_time(&both), want, "{left}  +  {right}");
        assert!(
            both.points_scanned <= a.points_scanned + b.points_scanned,
            "{left} + {right}: {} rows together, {} + {} alone",
            both.points_scanned,
            a.points_scanned,
            b.points_scanned
        );
    }

    // The rows are read once: a query that names the same metric through three
    // selectors reads what the broadest one reads on its own.
    let broad = run_q4(&exec, "sum(q4_metric)").await;
    let three = run_q4(
        &exec,
        "sum(q4_metric) + sum(q4_metric{host=\"a\"}) + sum(q4_metric{host=~\"b|c\"})",
    )
    .await;
    assert_eq!(three.points_scanned, broad.points_scanned, "rows read");
    assert_eq!(
        three.scanned_blocks, broad.scanned_blocks,
        "each block is opened once, not once per selector"
    );
    assert!(broad.scanned_blocks >= 3, "the fixture has three blocks");
    assert_eq!(three.total_series_count, broad.total_series_count);
    assert_eq!(three.volume_summary, broad.volume_summary, "volume");
}

/// The raw-sample budget counts the rows read once. Whatever budget one broad
/// selector needs is enough for it plus selectors it contains, and one fewer fails
/// with the configured error.
#[tokio::test]
async fn nested_selectors_fit_the_budget_of_the_broadest() {
    let run = |q: &'static str, budget: usize| async move {
        let (exec, _dir) = overlap_executor(1000).await;
        let exec = exec.with_max_raw_samples(budget);
        let expr = crate::parser::parse_expr(q).unwrap();
        exec.execute_ast(&expr, 0, 500_000_000_000, Some(100_000_000_000))
            .await
    };
    let mut needed = None;
    for budget in 1..64usize {
        if run("sum(q4_metric)", budget).await.is_ok() {
            needed = Some(budget);
            break;
        }
    }
    let needed = needed.expect("some budget fits one read of the metric");
    let nested = "sum(q4_metric) + sum(q4_metric{host=\"a\"}) + sum(q4_metric{host=~\"b|c\"})";
    assert!(
        run(nested, needed).await.is_ok(),
        "three selectors fit the budget one read of the metric needs ({needed})"
    );
    let err = run(nested, needed - 1).await.unwrap_err().to_string();
    assert!(err.contains("query.max_raw_samples"), "{err}");
}

/// An instant query (no requested step) is a single point: range() and step() are both 0, as
/// in Prometheus. The instant handler passes end = start + 1 with no step.
#[tokio::test]
async fn instant_range_and_step_are_zero() {
    let (exec, _dir) = setup_with_data().await;
    for q in ["vector(range())", "vector(step())"] {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let res = exec
            .execute_ast(&expr, 5_000_000_000, 5_000_000_001, None)
            .await
            .unwrap();
        let values: Vec<f64> = res
            .series
            .iter()
            .flat_map(|s| s.samples.iter().map(|x| x.value))
            .collect();
        assert!(!values.is_empty(), "{q} returned no samples");
        assert!(
            values.iter().all(|v| *v == 0.0),
            "{q} must be 0 for an instant query, got {values:?}"
        );
    }
}

/// Upstream extended_vectors.test:404-407 (`load 10s`, `metric 1+1x10`): a bare `smoothed`
/// selector at 15s interpolates between the stored samples at 10s (2) and 20s (3) -> 2.5.
/// Driven through execute_ast so the executor's scan must supply the sample after the instant.
#[tokio::test]
async fn bare_smoothed_selector_reads_the_next_sample_from_storage() {
    let (exec, _dir) = setup_smoothed_metric().await;
    let expr = crate::parser::parse_expr_in("metric smoothed", crate::lang::QueryLanguage::PromQl)
        .unwrap();
    let res = exec
        .execute_ast(&expr, 15_000_000_000, 15_000_000_001, None)
        .await
        .unwrap();
    let values: Vec<f64> = res
        .series
        .iter()
        .flat_map(|s| s.samples.iter().map(|x| x.value))
        .collect();
    assert_eq!(values.len(), 1, "expected one series, got {values:?}");
    assert!(
        (values[0] - 2.5).abs() < 1e-9,
        "smoothed at 15s = {}, want 2.5",
        values[0]
    );
}

/// `-x` must reach the output negated through the executor, not only in the evaluator.
#[tokio::test]
async fn test_execute_ast_negates_unary_minus_end_to_end() {
    let (exec, _dir) = setup_with_data().await;
    let plain = crate::parser::parse_expr("cpu").unwrap();
    let neg = crate::parser::parse_expr("-cpu").unwrap();
    let plain = exec.execute_ast(&plain, 0, 4000, Some(1000)).await.unwrap();
    let neg = exec.execute_ast(&neg, 0, 4000, Some(1000)).await.unwrap();
    assert_eq!(plain.series.len(), neg.series.len());
    let mut checked = 0;
    for (p, n) in plain.series.iter().zip(neg.series.iter()) {
        assert_eq!(p.samples.len(), n.samples.len());
        for (ps, ns) in p.samples.iter().zip(n.samples.iter()) {
            assert_eq!(ps.timestamp_ns, ns.timestamp_ns);
            assert_eq!(ns.value, -ps.value);
            checked += 1;
        }
    }
    assert!(checked > 0, "no samples compared");
}

/// `+x` keeps `__name__` (engine.go sets DropName only for `-`); `-x` drops it.
#[tokio::test]
async fn test_execute_ast_unary_plus_keeps_name_and_minus_drops_it() {
    let (exec, _dir) = setup_with_data().await;
    let pos = crate::parser::parse_expr("+cpu").unwrap();
    let neg = crate::parser::parse_expr("-cpu").unwrap();
    let pos = exec.execute_ast(&pos, 0, 4000, Some(1000)).await.unwrap();
    let neg = exec.execute_ast(&neg, 0, 4000, Some(1000)).await.unwrap();
    assert!(!pos.series.is_empty());
    for ts in &pos.series {
        assert!(ts.labels.get("__name__").is_some(), "+x must keep __name__");
    }
    for ts in &neg.series {
        assert!(ts.labels.get("__name__").is_none(), "-x must drop __name__");
    }
}

/// `limitk` and `limit_ratio` return input series unchanged, so like `topk` they keep `__name__`
/// (engine.go aggregationK / aggregationLimitRatio never touch the name); `sum` drops it.
#[tokio::test]
async fn test_execute_ast_limit_aggregations_keep_the_metric_name() {
    let (exec, _dir) = setup_with_data().await;
    for (q, keeps) in [
        ("limitk(10, cpu)", true),
        ("limit_ratio(1, cpu)", true),
        ("topk(10, cpu)", true),
        ("sum by (host) (cpu)", false),
    ] {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let r = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
        assert!(!r.series.is_empty(), "{q}: empty");
        for ts in &r.series {
            assert_eq!(ts.labels.get("__name__").is_some(), keeps, "{q}");
        }
    }
}

/// A window-dependent duration resolves through the executor. On an instant query `range()` is
/// 0, so `max_of(range(), 5s)` is 5s, and the query runs with that window.
#[tokio::test]
async fn test_execute_ast_resolves_window_durations_on_the_instant_path() {
    let (exec, _dir) = setup_with_data().await;
    let expr = crate::parser::parse_expr_in(
        "avg_over_time(cpu[max_of(range(), 5s)])",
        crate::lang::QueryLanguage::PromQl,
    )
    .expect("a window-free parse keeps the duration pending");
    // Instant query: end == start + 1, no step.
    let resolved = expr
        .resolve_durations(crate::ast::duration_window(4000, 4001, None))
        .expect("resolves on the instant window");
    let crate::ast::Expr::Call(call) = &resolved else {
        panic!("not a call: {resolved:?}");
    };
    match &call.args[0] {
        crate::ast::Expr::Range(r) => assert_eq!(r.range_ns.ns().unwrap(), 5_000_000_000),
        other => panic!("not a range: {other:?}"),
    }
    exec.execute_ast(&expr, 4000, 4001, None)
        .await
        .expect("an unresolved window-dependent duration runs through execute_ast");
}

/// `range()` is 0 on an instant query, and a range must be positive, so the query is rejected
/// at resolution rather than evaluated over an empty window.
#[tokio::test]
async fn test_execute_ast_rejects_a_zero_range_from_range_on_an_instant_window() {
    let (exec, _dir) = setup_with_data().await;
    let expr = crate::parser::parse_expr_in(
        "avg_over_time(cpu[range()])",
        crate::lang::QueryLanguage::PromQl,
    )
    .expect("a window-free parse keeps the duration pending");
    let err = exec
        .execute_ast(&expr, 4000, 4001, None)
        .await
        .expect_err("range() is 0 on an instant query and must be rejected");
    assert!(
        err.to_string().contains("duration must be greater than 0"),
        "unexpected error: {err}"
    );
}

/// A negative range or step is rejected at resolution. An offset may be negative (it looks forward).
#[tokio::test]
async fn test_execute_ast_negative_range_rejected_but_negative_offset_allowed() {
    let (exec, _dir) = setup_with_data().await;
    let neg_range = crate::parser::parse_expr_in(
        "avg_over_time(cpu[-step()])",
        crate::lang::QueryLanguage::PromQl,
    )
    .expect("parses without a window");
    assert!(
        exec.execute_ast(&neg_range, 0, 4000, Some(1000))
            .await
            .is_err(),
        "a negative range must be rejected"
    );
    let neg_offset =
        crate::parser::parse_expr_in("cpu offset -step()", crate::lang::QueryLanguage::PromQl)
            .expect("parses without a window");
    exec.execute_ast(&neg_offset, 0, 4000, Some(1000))
        .await
        .expect("a negative offset is allowed");
}

/// A block listing `cpu` at a missing path must not hide the real block that also lists it:
/// the first block is skipped as vanished, so the second pass must still read `cpu` from the real one.
#[tokio::test]
async fn metric_kind_survives_a_vanished_first_block() {
    let (exec, _dir) = setup_with_data().await;
    let real = exec
        .index
        .read()
        .await
        .blocks
        .iter()
        .find(|b| b.metric_names.contains("cpu"))
        .cloned()
        .expect("setup writes a block holding cpu");
    let mut ghost = real.clone();
    ghost.path = PathBuf::from("/nonexistent/compacted-away.parquet");
    exec.index.write().await.add(ghost);

    let kinds = exec.list_metric_kinds().await.unwrap();
    assert_eq!(
        kinds.get("cpu").map(String::as_str),
        Some("Gauge"),
        "{kinds:?}"
    );
}
