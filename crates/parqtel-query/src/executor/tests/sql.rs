//! SQL executor: views are range-limited, typed, and survive a flush.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

const SEC: i64 = 1_000_000_000;

fn log(ts: i64, body: &str, service: &str) -> parqtel_core::LogRecord {
    parqtel_core::LogRecord::new(
        ts,
        ts,
        9,
        "INFO".into(),
        body.into(),
        LabelSet::try_from_iter(vec![("k8s_namespace", "prod")]).unwrap(),
        LabelSet::try_from_iter(vec![("service.name", service)]).unwrap(),
        [0u8; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    )
}

/// Executor over flushed logs, one block per batch, written through the production storage engine.
async fn with_log_batches(
    batches: Vec<Vec<parqtel_core::LogRecord>>,
) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let engine = Arc::new(ParquetStorageEngine::new(config));
    let storage: Arc<dyn StorageEngine> = engine.clone();
    for logs in batches.into_iter().filter(|b| !b.is_empty()) {
        storage.write_logs_batch(logs).await.unwrap();
    }
    persist_engine_index(engine.logs_index()).await;
    let mut log_index = BlockIndex::new(&dir.path().join("logs"));
    log_index.load().unwrap();
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(BlockIndex::new(dir.path()))),
        Arc::new(RwLock::new(log_index)),
        dir.path().join("traces"),
    );
    (exec, dir)
}

async fn with_logs(logs: Vec<parqtel_core::LogRecord>) -> (QueryExecutor, tempfile::TempDir) {
    with_log_batches(vec![logs]).await
}

/// Executor over flushed metrics, written through the production storage engine.
async fn with_metrics(metrics: Vec<parqtel_core::Metric>) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let engine = Arc::new(ParquetStorageEngine::new(config));
    let storage: Arc<dyn StorageEngine> = engine.clone();
    if !metrics.is_empty() {
        storage.write_metrics_batch(metrics).await.unwrap();
    }
    persist_engine_index(engine.metrics_index()).await;
    let mut index = BlockIndex::new(dir.path());
    index.load().unwrap();
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(index)),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    );
    (exec, dir)
}

fn gauge(name: &str, points: Vec<parqtel_core::DataPoint>) -> parqtel_core::Metric {
    parqtel_core::Metric {
        name: name.into(),
        kind: parqtel_core::MetricKind::Gauge,
        data_points: points,
        ..Default::default()
    }
}

#[tokio::test]
async fn sql_counts_logs_inside_half_open_range() {
    let (exec, _dir) = with_logs(vec![
        log(99 * SEC, "before", "api"),
        log(100 * SEC, "start", "api"),
        log(150 * SEC, "middle", "web"),
        log(200 * SEC, "end", "api"),
    ])
    .await;
    let out = exec
        .execute_sql("SELECT COUNT(*) AS n FROM logs", 100 * SEC, 200 * SEC)
        .await
        .unwrap();
    assert_eq!(out.rows, vec![vec![serde_json::json!(2)]]);
    assert!(!out.truncated);
}

#[tokio::test]
async fn sql_empty_range_still_returns_columns() {
    let (exec, _dir) = with_logs(vec![log(150 * SEC, "x", "api")]).await;
    let out = exec
        .execute_sql(
            "SELECT timestamp_ns, body FROM logs WHERE 1 = 0",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(out.rows.len(), 0);
    let names: Vec<&str> = out.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["timestamp_ns", "body"]);
    assert_eq!(out.columns[0].kind, "timestamp");
    assert_eq!(out.columns[1].kind, "text");
}

#[tokio::test]
async fn sql_keeps_identical_logs_and_groups_by_service() {
    let (exec, _dir) = with_logs(vec![
        log(120 * SEC, "dup", "api"),
        log(120 * SEC, "dup", "api"),
        log(130 * SEC, "other", "web"),
    ])
    .await;
    let out = exec
        .execute_sql(
            "SELECT service_name, COUNT(*) AS n FROM logs GROUP BY service_name ORDER BY service_name",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(
        out.rows,
        vec![
            vec![serde_json::json!("api"), serde_json::json!(2)],
            vec![serde_json::json!("web"), serde_json::json!(1)],
        ]
    );
}

#[tokio::test]
async fn sql_rejects_mutation_and_unknown_tables() {
    let (exec, _dir) = with_logs(vec![log(120 * SEC, "x", "api")]).await;
    assert!(exec
        .execute_sql("DROP TABLE logs", 100 * SEC, 200 * SEC)
        .await
        .is_err());
    assert!(exec
        .execute_sql("SELECT * FROM nope", 100 * SEC, 200 * SEC)
        .await
        .is_err());
}

#[tokio::test]
async fn sql_supports_window_functions() {
    let (exec, _dir) =
        with_logs(vec![log(120 * SEC, "a", "api"), log(130 * SEC, "b", "api")]).await;
    let out = exec
        .execute_sql(
            "SELECT body, row_number() OVER (ORDER BY timestamp_ns) AS rn FROM logs ORDER BY rn",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(out.rows.len(), 2);
    assert_eq!(out.rows[1][1], serde_json::json!(2));
}

/// A log written to disk and still in the buffer counts once, not twice.
#[tokio::test]
async fn sql_flush_does_not_double_count_logs() {
    let (exec, _dir) =
        with_logs(vec![log(120 * SEC, "a", "api"), log(130 * SEC, "b", "api")]).await;
    let live = vec![log(140 * SEC, "c", "api")];
    exec.buffer().push_logs(&live).await;
    let before = exec
        .execute_sql("SELECT COUNT(*) FROM logs", 100 * SEC, 200 * SEC)
        .await
        .unwrap();
    assert_eq!(before.rows, vec![vec![serde_json::json!(3)]]);
}

/// A span that started before the range but overlaps it is excluded.
#[tokio::test]
async fn sql_excludes_span_that_only_overlaps_range() {
    let dir = tempdir().unwrap();
    let exec = QueryExecutor::new(
        Arc::new(RwLock::new(BlockIndex::new(dir.path()))),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        dir.path().join("traces"),
    );
    let span = parqtel_core::Span::new(
        [1u8; 16],
        [2u8; 8],
        String::new(),
        "early".into(),
        1,
        50 * SEC,
        150 * SEC,
        LabelSet::try_from_iter(Vec::<(&str, &str)>::new()).unwrap(),
        Vec::new(),
        Vec::new(),
        parqtel_core::SpanStatus {
            code: 0,
            message: String::new(),
        },
        [0u8; 8],
        0,
    );
    exec.buffer().push_spans(&[span]).await;
    let out = exec
        .execute_sql("SELECT COUNT(*) FROM traces", 100 * SEC, 200 * SEC)
        .await
        .unwrap();
    assert_eq!(out.rows, vec![vec![serde_json::json!(0)]]);
}

#[tokio::test]
async fn sql_metrics_projection_counts_and_keeps_exact_ints() {
    let (exec, _dir) = with_metrics(vec![]).await;
    let host = |h: &str| LabelSet::try_from_iter(vec![("host", h)]).unwrap();
    let pt = |ts: i64, v: MetricValue| parqtel_core::DataPoint::new(ts, v, host("a")).unwrap();
    exec.buffer()
        .push_metrics(
            "m",
            &[
                pt(99 * SEC, MetricValue::Double(0.0)),
                pt(150 * SEC, MetricValue::Int(9007199254740993)),
                pt(160 * SEC, MetricValue::Double(1.5)),
                pt(200 * SEC, MetricValue::Double(0.0)),
            ],
        )
        .await;
    let count = exec
        .execute_sql("SELECT COUNT(*) FROM metrics", 100 * SEC, 200 * SEC)
        .await
        .unwrap();
    assert_eq!(count.rows, vec![vec![serde_json::json!(2)]]);
    let ints = exec
        .execute_sql(
            "SELECT value_int FROM metrics WHERE value_int IS NOT NULL",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(ints.rows, vec![vec![serde_json::json!("9007199254740993")]]);
    let other = exec
        .execute_sql(
            "SELECT COUNT(*) FROM metrics WHERE metric_name = 'other'",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(other.rows, vec![vec![serde_json::json!(0)]]);
}

#[tokio::test]
async fn sql_metric_in_block_and_buffer_counts_once() {
    let host_a = LabelSet::try_from_iter(vec![("host", "a")]).unwrap();
    let flushed =
        parqtel_core::DataPoint::new(150 * SEC, MetricValue::Double(1.0), host_a.clone()).unwrap();
    let (exec, _dir) = with_metrics(vec![gauge("m", vec![flushed.clone()])]).await;
    exec.buffer().push_metrics("m", &[flushed]).await;
    exec.buffer()
        .push_metrics(
            "m",
            &[parqtel_core::DataPoint::new(160 * SEC, MetricValue::Double(2.0), host_a).unwrap()],
        )
        .await;
    let out = exec
        .execute_sql("SELECT COUNT(*) FROM metrics", 100 * SEC, 200 * SEC)
        .await
        .unwrap();
    assert_eq!(out.rows, vec![vec![serde_json::json!(2)]]);
}

/// Two metric names in one block are one block read: a limit of one block still serves them.
#[tokio::test]
async fn sql_block_limit_counts_each_block_once() {
    let point = |ts: i64| {
        parqtel_core::DataPoint::new(
            ts,
            MetricValue::Double(1.0),
            LabelSet::try_from_iter(vec![("host", "a")]).unwrap(),
        )
        .unwrap()
    };
    let (exec, _dir) = with_metrics(vec![
        gauge("a", vec![point(150 * SEC)]),
        gauge("b", vec![point(150 * SEC)]),
    ])
    .await;
    let n = exec.index.read().await.query(0, i64::MAX, None).len();
    assert_eq!(n, 1, "both names must share one block");
    let out = exec
        .execute_sql_with_limits(
            "SELECT COUNT(*) FROM metrics",
            100 * SEC,
            200 * SEC,
            1000,
            1,
        )
        .await
        .unwrap();
    assert_eq!(out.rows, vec![vec![serde_json::json!(2)]]);
}

#[tokio::test]
async fn sql_join_matches_logs_to_spans() {
    let (exec, _dir) = with_logs(vec![]).await;
    let log_with = |trace: [u8; 16]| {
        parqtel_core::LogRecord::new(
            150 * SEC,
            150 * SEC,
            9,
            "INFO".into(),
            "x".into(),
            LabelSet::try_from_iter(vec![("k", "v")]).unwrap(),
            LabelSet::try_from_iter(vec![("service.name", "api")]).unwrap(),
            trace,
            [0u8; 8],
            0,
            "".into(),
            "".into(),
        )
    };
    exec.buffer()
        .push_logs(&[log_with([7; 16]), log_with([8; 16])])
        .await;
    let span = parqtel_core::Span::new(
        [7; 16],
        [1; 8],
        String::new(),
        "op".into(),
        1,
        150 * SEC,
        151 * SEC,
        LabelSet::try_from_iter(vec![("service.name", "api")]).unwrap(),
        vec![],
        vec![],
        parqtel_core::SpanStatus {
            code: 0,
            message: String::new(),
        },
        [0u8; 8],
        0,
    );
    exec.buffer().push_spans(&[span]).await;
    let out = exec
        .execute_sql(
            "SELECT COUNT(*) FROM logs l JOIN traces t ON l.trace_id = t.trace_id",
            100 * SEC,
            200 * SEC,
        )
        .await
        .unwrap();
    assert_eq!(out.rows, vec![vec![serde_json::json!(1)]]);
}

#[tokio::test]
async fn sql_fails_when_blocks_exceed_limit() {
    let (exec, _dir) = with_log_batches(vec![
        vec![log(110 * SEC, "a", "api")],
        vec![log(120 * SEC, "b", "api")],
        vec![log(130 * SEC, "c", "api")],
    ])
    .await;
    let n = exec.log_index.read().await.query(0, i64::MAX, None).len();
    assert!(n >= 2, "need at least two blocks, got {n}");
    let q = "SELECT COUNT(*) FROM logs";
    let err = exec
        .execute_sql_with_limits(q, 100 * SEC, 200 * SEC, 1000, n - 1)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("blocks"), "{err}");
    let ok = exec
        .execute_sql_with_limits(q, 100 * SEC, 200 * SEC, 1000, n)
        .await
        .unwrap();
    assert_eq!(ok.rows, vec![vec![serde_json::json!(3)]]);
}

#[tokio::test]
async fn sql_rejects_when_concurrency_slots_are_full() {
    let (exec, _dir) = with_logs(vec![log(150 * SEC, "x", "api")]).await;
    let _held: Vec<_> = (0..crate::executor::sql::SQL_CONCURRENCY)
        .map(|_| exec.sql_slots.try_acquire().unwrap())
        .collect();
    let err = exec
        .execute_sql("SELECT COUNT(*) FROM logs", 100 * SEC, 200 * SEC)
        .await
        .unwrap_err();
    assert!(matches!(err, parqtel_core::Error::Overloaded(_)), "{err:?}");
}

/// A range whose logs exceed the input budget fails rather than counting partially.
#[tokio::test]
async fn sql_over_budget_fails_instead_of_partial_count() {
    let logs: Vec<_> = (0..300).map(|i| log(120 * SEC + i, "x", "api")).collect();
    let (exec, _dir) = with_logs(logs).await;
    let err = exec
        .execute_sql_with_limits("SELECT COUNT(*) FROM logs", 100 * SEC, 200 * SEC, 100, 1024)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("narrow the time range"), "{err}");
    let ok = exec
        .execute_sql_with_limits("SELECT COUNT(*) FROM logs", 100 * SEC, 200 * SEC, 300, 1024)
        .await
        .unwrap();
    assert_eq!(ok.rows, vec![vec![serde_json::json!(300)]]);
}

/// A condition pushed into the block scan must keep the rows the same condition
/// keeps when wrapped in an expression the scan cannot see through.
#[tokio::test]
async fn pushed_sql_conditions_keep_the_rows_unpushed_ones_keep() {
    let mut records = vec![
        log(101 * SEC, "Payment FAILED", "web"),
        log(102 * SEC, "payment ok", "api"),
        log(103 * SEC, "100% done_now", "api"),
    ];
    records[1].severity_number = 17;
    let (exec, _dir) = with_logs(records).await;
    for (pushed, plain) in [
        ("service_name = 'api'", "concat(service_name, '') = 'api'"),
        ("severity_number >= 17", "severity_number + 0 >= 17"),
        ("severity_number > 9", "severity_number + 0 > 9"),
        ("severity_number = 9", "severity_number + 0 = 9"),
        ("body LIKE '%payment%'", "concat(body, '') LIKE '%payment%'"),
        ("body LIKE 'Pay%ED'", "concat(body, '') LIKE 'Pay%ED'"),
        (
            "body ILIKE '%PAYMENT%'",
            "concat(body, '') ILIKE '%PAYMENT%'",
        ),
        ("body LIKE '%done_now'", "concat(body, '') LIKE '%done_now'"),
        ("body NOT LIKE '%ok%'", "concat(body, '') NOT LIKE '%ok%'"),
    ] {
        let count = |filter: &str| {
            let sql = format!("SELECT body FROM logs WHERE {filter} ORDER BY body");
            let exec = &exec;
            async move {
                let result = exec.execute_sql(&sql, 100 * SEC, 200 * SEC).await;
                format!("{:?}", result.unwrap().rows)
            }
        };
        assert_eq!(count(pushed).await, count(plain).await, "{pushed}");
    }
}

#[tokio::test]
async fn sql_trace_id_equality_selects_that_trace() {
    let (exec, _dir) = with_logs(vec![]).await;
    let span = |trace: u8, span: u8| {
        parqtel_core::Span::new(
            [trace; 16],
            [span; 8],
            String::new(),
            "op".into(),
            1,
            150 * SEC,
            151 * SEC,
            LabelSet::try_from_iter(Vec::<(&str, &str)>::new()).unwrap(),
            Vec::new(),
            Vec::new(),
            parqtel_core::SpanStatus {
                code: 0,
                message: String::new(),
            },
            [0u8; 8],
            0,
        )
    };
    exec.buffer()
        .push_spans(&[span(7, 1), span(7, 2), span(8, 3)])
        .await;
    for (filter, want) in [
        (format!("trace_id = '{}'", "07".repeat(16)), 2),
        (format!("trace_id = '{}'", "09".repeat(16)), 0),
        ("trace_id = 'not hex'".to_string(), 0),
        (
            format!(
                "trace_id = '{}' OR trace_id = '{}'",
                "07".repeat(16),
                "08".repeat(16)
            ),
            3,
        ),
        (
            format!(
                "trace_id = '{}' OR span_id = '{}'",
                "07".repeat(16),
                "03".repeat(8)
            ),
            3,
        ),
    ] {
        let sql = format!("SELECT span_id FROM traces WHERE {filter}");
        let result = exec.execute_sql(&sql, 100 * SEC, 200 * SEC).await.unwrap();
        assert_eq!(result.rows.len(), want, "{filter}");
    }
}

/// `ILIKE` folds characters the block scan keeps apart, such as the Kelvin sign.
#[tokio::test]
async fn sql_ilike_keeps_unicode_case_matches() {
    let (exec, _dir) = with_logs(vec![
        log(101 * SEC, "temp 300 \u{212A}elvin", "web"),
        log(102 * SEC, "me\u{17F}\u{17F}age lost", "web"),
    ])
    .await;
    for pattern in ["%kelvin%", "%message%"] {
        let sql = format!("SELECT body FROM logs WHERE body ILIKE '{pattern}'");
        let result = exec.execute_sql(&sql, 100 * SEC, 200 * SEC).await.unwrap();
        assert_eq!(result.rows.len(), 1, "{pattern}");
    }
}

/// DataFusion may rewrite an OR of equalities before the scan sees it, so the
/// narrowing is checked on flushed blocks by what was decoded.
#[tokio::test]
async fn sql_trace_id_or_skips_blocks_without_those_traces() {
    let dir = tempdir().unwrap();
    let mut index = BlockIndex::new(&dir.path().join("traces"));
    for (trace, rows) in [(5u8, 500usize), (7, 2), (8, 1)] {
        let spans: Vec<_> = (0..rows)
            .map(|i| {
                parqtel_core::Span::new(
                    [trace; 16],
                    (i as u64 + 1).to_be_bytes(),
                    String::new(),
                    "op".into(),
                    1,
                    150 * SEC,
                    151 * SEC,
                    LabelSet::try_from_iter(Vec::<(&str, &str)>::new()).unwrap(),
                    Vec::new(),
                    Vec::new(),
                    parqtel_core::SpanStatus {
                        code: 0,
                        message: String::new(),
                    },
                    [0u8; 8],
                    0,
                )
            })
            .collect();
        let path = dir.path().join(format!("t{trace}.parquet"));
        let batch = parqtel_core::StorageModel::traces_to_chunk(&spans).unwrap();
        parqtel_core::storage::write_block_file(&path, batch, "none", None, 1024, None, None)
            .unwrap();
        index.add(parqtel_core::models::storage::BlockMetadata {
            path,
            start_timestamp_ns: 150 * SEC,
            end_timestamp_ns: 150 * SEC,
            row_count: rows,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Traces,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let exec = QueryExecutor::with_trace_index(
        Arc::new(RwLock::new(BlockIndex::new(dir.path()))),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        Arc::new(RwLock::new(index)),
        parqtel_core::MemoryBuffer::new(),
        dir.path().join("traces"),
    );
    let sql = format!(
        "SELECT span_id FROM traces WHERE trace_id = '{}' OR trace_id = '{}'",
        "07".repeat(16),
        "08".repeat(16)
    );
    let (rows, cost) = parqtel_core::storage::scanner::cancel_on_drop(async {
        let result = exec.execute_sql(&sql, 100 * SEC, 200 * SEC).await.unwrap();
        (
            result.rows.len(),
            parqtel_core::storage::scanner::query_cost().unwrap(),
        )
    })
    .await;
    assert_eq!(rows, 3);
    // The matches, counted once per pass, and none of the 500 other rows.
    assert!(cost.rows_decoded <= 6, "{cost:?}");
}

/// One flushed trace block holding `spans`, and nothing in the buffer.
fn disk_spans(spans: &[parqtel_core::Span]) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let batch = parqtel_core::StorageModel::traces_to_chunk(spans).unwrap();
    parqtel_core::storage::write_block_file(&path, batch, "none", None, 1024, None, None).unwrap();
    let mut index = BlockIndex::new(&dir.path().join("traces"));
    index.add(parqtel_core::models::storage::BlockMetadata {
        path,
        start_timestamp_ns: spans.iter().map(|s| s.start_time_ns).min().unwrap(),
        end_timestamp_ns: spans.iter().map(|s| s.start_time_ns).max().unwrap(),
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: Default::default(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: parqtel_core::models::storage::SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
    let exec = QueryExecutor::with_trace_index(
        Arc::new(RwLock::new(BlockIndex::new(dir.path()))),
        Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs")))),
        Arc::new(RwLock::new(index)),
        parqtel_core::MemoryBuffer::new(),
        dir.path().join("traces"),
    );
    (exec, dir)
}

/// SQL reads only the span columns its projection needs. Every projection must
/// give from disk what it gives from the buffer, which holds whole spans.
#[tokio::test]
async fn sql_span_projections_match_between_disk_and_buffer() {
    let spans: Vec<_> = (1..=20i64)
        .map(|i| {
            parqtel_core::Span::new(
                [i as u8; 16],
                (i as u64).to_be_bytes(),
                "state".into(),
                format!("op{}", i % 4),
                (i % 6) as i32,
                i * SEC,
                i * SEC + i,
                LabelSet::try_from_iter([("service.name", "api"), ("k8s.pod.name", "p1")]).unwrap(),
                Vec::new(),
                Vec::new(),
                parqtel_core::SpanStatus {
                    code: (i % 3) as i32,
                    message: "why".into(),
                },
                [(i % 3) as u8; 8],
                1,
            )
        })
        .collect();
    let (disk, _dir) = disk_spans(&spans);
    let (live, _other) = with_logs(Vec::new()).await;
    live.buffer().push_spans(&spans).await;
    for columns in [
        "COUNT(*)",
        "span_name, duration_ns, status_code",
        "trace_id, span_id, parent_span_id, start_time_ns, end_time_ns",
        "service_name",
        "attributes",
        "*",
    ] {
        let order = if columns == "COUNT(*)" {
            ""
        } else {
            " ORDER BY start_time_ns"
        };
        let sql = format!("SELECT {columns} FROM traces{order}");
        let from_disk = disk.execute_sql(&sql, 0, 100 * SEC).await.unwrap();
        let from_buffer = live.execute_sql(&sql, 0, 100 * SEC).await.unwrap();
        assert!(!from_disk.rows.is_empty(), "{sql}");
        assert_eq!(from_disk.rows, from_buffer.rows, "{sql}");
    }
}
