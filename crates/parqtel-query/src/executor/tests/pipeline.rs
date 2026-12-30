//! ParqtelQL execution: stages run in the order written.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::pipeline::parse_pipeline;
use crate::pipeline_exec::PipelineResult;

fn log(ts: i64, body: &str, service: &str) -> parqtel_core::LogRecord {
    parqtel_core::LogRecord::new(
        ts,
        ts,
        9,
        "INFO".into(),
        body.into(),
        LabelSet::try_from_iter(vec![("k8s_namespace", "prod")]).unwrap(),
        // The pipeline's `service` field comes from the resource attributes.
        LabelSet::try_from_iter(vec![("service.name", service)]).unwrap(),
        [0u8; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    )
}

/// Executor over `logs`, written through the production storage engine.
async fn with_logs(logs: Vec<parqtel_core::LogRecord>) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let config = BlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let engine = Arc::new(ParquetStorageEngine::new(config));
    let storage: Arc<dyn StorageEngine> = engine.clone();
    storage.write_logs_batch(logs).await.unwrap();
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

async fn rows(exec: &QueryExecutor, q: &str) -> Vec<String> {
    let p = parse_pipeline(q).unwrap();
    match exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() {
        PipelineResult::Rows(rows) => rows
            .iter()
            .map(|r| r.fields["body"].as_str().unwrap().to_string())
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// `limit | filter` and `filter | limit` ask different questions: the first keeps
/// the first N rows and tests them, the second tests everything and keeps N.
#[tokio::test]
async fn limit_before_filter_differs_from_filter_before_limit() {
    let (exec, _dir) = with_logs(vec![
        log(1, "alpha", "web"),
        log(2, "beta", "web"),
        log(3, "needle", "web"),
    ])
    .await;

    assert_eq!(
        rows(&exec, "fetch logs | filter needle | limit 1").await,
        vec!["needle"],
        "filter first: the match is found whatever its position"
    );
    assert!(
        rows(&exec, "fetch logs | limit 2 | filter needle")
            .await
            .is_empty(),
        "limit first: the match is the third row, outside the first two"
    );
}

/// A field `parse` creates is only visible to a filter after it.
#[tokio::test]
async fn filter_on_a_parsed_field_depends_on_the_order() {
    let (exec, _dir) = with_logs(vec![log(1, "took 5ms", "web"), log(2, "took 9ms", "web")]).await;

    assert_eq!(
        rows(
            &exec,
            r#"fetch logs | parse "took (\d+)ms" as ms | filter ms=9"#
        )
        .await,
        vec!["took 9ms"]
    );
    assert!(
        rows(
            &exec,
            r#"fetch logs | filter ms=9 | parse "took (\d+)ms" as ms"#
        )
        .await
        .is_empty(),
        "before the parse there is no `ms` field to match"
    );
}

fn trace_span(start: i64, id: u8, service: &str) -> parqtel_core::Span {
    parqtel_core::Span {
        trace_id: [id; 16],
        span_id: (start as u64).to_be_bytes(),
        trace_state: String::new(),
        name: "op".into(),
        kind: 2,
        start_time_ns: start,
        end_time_ns: start + 5_000_000,
        attributes: LabelSet::try_from_iter(vec![("service.name", service)]).unwrap(),
        events: Vec::new(),
        links: Vec::new(),
        status: parqtel_core::models::traces::SpanStatus {
            code: 1,
            message: String::new(),
        },
        parent_span_id: [0; 8],
        flags: 0,
    }
}

/// `correlate` runs where it is written. A `filter` after it can see the
/// `correlated.*` fields it adds; a `filter` before it cannot, and a `limit`
/// before it bounds how many rows it enriches.
#[tokio::test]
async fn correlate_runs_in_its_written_position() {
    let (exec, _dir) = with_logs(vec![
        log(1_000, "first", "web"),
        log(2_000, "second", "web"),
        log(3_000, "third", "web"),
    ])
    .await;
    exec.memory_buffer()
        .push_spans(&[trace_span(1_500, 7, "web")])
        .await;
    let q = |s: &str| format!("fetch logs | {s}");
    let count = |stage: String| {
        let exec = &exec;
        async move {
            let p = parse_pipeline(&stage).unwrap();
            match exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() {
                PipelineResult::Rows(rows) => rows.len(),
                other => panic!("expected rows, got {other:?}"),
            }
        }
    };

    // The 5s window reaches the span from every log: all three are enriched, so
    // a filter placed after `correlate` can use the field.
    assert_eq!(
        count(q(
            "correlate traces window=5s | filter correlated.span_count>=1"
        ))
        .await,
        3
    );
    // Placed before it, the same filter runs on rows that do not have the field.
    assert_eq!(
        count(q(
            "filter correlated.span_count>=1 | correlate traces window=5s"
        ))
        .await,
        0
    );
    // `limit` before `correlate`: only the kept rows are enriched.
    assert_eq!(
        count(q(
            "limit 1 | correlate traces window=5s | filter correlated.span_count>=1"
        ))
        .await,
        1
    );
    // `parse` before `correlate`: the parse rewrites `service` to a name no span
    // has, so run in order nothing is enriched. Hoisted ahead of the parse,
    // `correlate` would use the original service and enrich every row.
    assert_eq!(
        count(
            r#"fetch logs | parse "(first|second|third)" as service | correlate traces window=5s | filter correlated.span_count>=1"#
                .to_string()
        )
        .await,
        0
    );
}

/// A pipeline that would build more rows than its budget fails, rather than
/// aggregating a partial set, and a leading filter keeps it under the budget.
#[tokio::test]
async fn pipeline_row_budget_fails_instead_of_truncating() {
    let logs: Vec<_> = (1..=20)
        .map(|i| log(i, if i == 20 { "needle" } else { "hay" }, "web"))
        .collect();
    let (exec, _dir) = with_logs(logs).await;
    let exec = exec.with_max_pipeline_rows(10);

    let over = parse_pipeline("fetch logs | stats count(), sum(severity_number)").unwrap();
    let err = exec
        .execute_pipeline(&over, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("query.max_pipeline_rows"), "{err}");

    // A filter right after `fetch` runs while rows are built, so only matches
    // count against the budget.
    let narrowed = parse_pipeline("fetch logs | filter needle | stats count()").unwrap();
    match exec.execute_pipeline(&narrowed, 0, i64::MAX).await.unwrap() {
        PipelineResult::Table { rows, .. } => {
            assert_eq!(rows[0].last().unwrap().as_i64(), Some(1));
        }
        other => panic!("expected table, got {other:?}"),
    }
}

/// A `correlate` whose comparisons would exceed its work bound fails before
/// aggregation, through the real entry point, instead of hanging a worker.
#[tokio::test]
async fn correlate_work_bound_fails_the_pipeline() {
    let (exec, _dir) = with_logs(vec![
        log(1_000, "a", "web"),
        log(2_000, "b", "web"),
        log(3_000, "c", "web"),
    ])
    .await;
    exec.memory_buffer()
        .push_spans(&[trace_span(1_500, 7, "web"), trace_span(2_500, 8, "web")])
        .await;
    // Three rows against two spans is six comparisons.
    let tight = exec.with_max_correlate_work(5);
    let p = parse_pipeline("fetch logs | correlate traces window=5s | stats count()").unwrap();
    let err = tight
        .execute_pipeline(&p, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("correlate would compare"), "{err}");

    // The same pipeline fits a bound of six.
    let (roomy, _dir2) = with_logs(vec![
        log(1_000, "a", "web"),
        log(2_000, "b", "web"),
        log(3_000, "c", "web"),
    ])
    .await;
    roomy
        .memory_buffer()
        .push_spans(&[trace_span(1_500, 7, "web"), trace_span(2_500, 8, "web")])
        .await;
    let roomy = roomy.with_max_correlate_work(6);
    assert!(roomy.execute_pipeline(&p, 0, i64::MAX).await.is_ok());
}

/// A selective filter right after `fetch traces` is applied while spans are
/// scanned, so only matches count against the row budget: a window far larger
/// than the budget still answers when few spans match.
#[tokio::test]
async fn leading_filter_keeps_fetch_traces_under_the_row_budget() {
    let (exec, _dir) = with_logs(vec![log(1, "x", "web")]).await;
    let spans: Vec<_> = (1..=40)
        .map(|i| trace_span(i, 1, if i == 40 { "needle" } else { "hay" }))
        .collect();
    exec.memory_buffer().push_spans(&spans).await;
    let exec = exec.with_max_pipeline_rows(10);

    let all = parse_pipeline("fetch traces | stats count()").unwrap();
    let err = exec
        .execute_pipeline(&all, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("query.max_pipeline_rows"), "{err}");

    let narrowed = parse_pipeline("fetch traces | filter service=needle | stats count()").unwrap();
    match exec.execute_pipeline(&narrowed, 0, i64::MAX).await.unwrap() {
        PipelineResult::Table { rows, .. } => {
            assert_eq!(rows[0].last().unwrap().as_i64(), Some(1));
        }
        other => panic!("expected table, got {other:?}"),
    }
}

/// `correlate traces` scans only spans the rows can use: a window full of other
/// services' spans does not count against the row budget, and the matching
/// spans still enrich their rows.
#[tokio::test]
async fn correlate_traces_leaves_unrelated_spans_out_of_the_row_budget() {
    let (exec, _dir) = with_logs(vec![log(1_000, "a", "web")]).await;
    let mut spans: Vec<_> = (1..=40)
        .map(|i| trace_span(2_000 + i, 9, "noise"))
        .collect();
    spans.push(trace_span(1_500, 7, "web"));
    exec.memory_buffer().push_spans(&spans).await;
    // 41 spans in range, but one of them belongs to the row's service.
    let exec = exec.with_max_pipeline_rows(10);

    let p =
        parse_pipeline("fetch logs | correlate traces window=5s | filter correlated.span_count>=1")
            .unwrap();
    match exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() {
        PipelineResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].fields["correlated.span_count"].as_i64(), Some(1));
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// A row joins its trace by id; a row whose id has no spans, or no id at all,
/// falls back to its service within the window. The push-down must give the same
/// enrichment as scanning every span.
#[tokio::test]
async fn correlate_traces_enriches_by_id_then_by_service_fallback() {
    let with_trace = |ts: i64, service: &str, trace: u8| {
        let mut record = log(ts, "x", service);
        record.trace_id = [trace; 16];
        record
    };
    let (exec, _dir) = with_logs(vec![
        // Matches trace 7 by id, though its service differs from the span's.
        with_trace(1_000, "other", 7),
        // Id with no spans: falls back to service "web" within the window.
        with_trace(2_000, "web", 8),
        // No trace id: falls back to service "api".
        log(3_000, "x", "api"),
        // Id with no spans and a service with no spans: stays unenriched.
        with_trace(4_000, "ghost", 9),
    ])
    .await;
    exec.memory_buffer()
        .push_spans(&[
            trace_span(1_500, 7, "web"),
            trace_span(2_500, 5, "web"),
            trace_span(3_500, 6, "api"),
            trace_span(4_500, 4, "noise"),
        ])
        .await;

    let p = parse_pipeline("fetch logs | correlate traces window=5s").unwrap();
    let PipelineResult::Rows(rows) = exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() else {
        panic!("expected rows");
    };
    let span_count = |service: &str| {
        rows.iter()
            .find(|r| r.fields["service"].as_str() == Some(service))
            .and_then(|r| r.fields.get("correlated.span_count"))
            .and_then(|v| v.as_i64())
    };
    assert_eq!(span_count("other"), Some(1), "joined by trace id");
    // Both "web" spans fall inside the 5 s window of the row's timestamp.
    assert_eq!(
        span_count("web"),
        Some(2),
        "id has no spans: service fallback"
    );
    assert_eq!(span_count("api"), Some(1), "no id: service fallback");
    assert_eq!(span_count("ghost"), None, "nothing to join");
}

/// `fetch metrics` reads points before any filter can drop them, so they are
/// charged to `query.max_raw_samples` and an over-budget pipeline fails.
#[tokio::test]
async fn fetch_metrics_is_bounded_by_the_raw_sample_budget() {
    let (exec, _dir) = setup_with_data().await;
    // `setup_with_data` holds three `cpu` points and one `mem` point.
    let p = parse_pipeline("fetch metrics | stats count()").unwrap();
    let tight = exec.with_max_raw_samples(3);
    let err = tight
        .execute_pipeline(&p, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("query.max_raw_samples"), "{err}");

    let (exec, _dir2) = setup_with_data().await;
    let roomy = exec.with_max_raw_samples(4);
    assert!(roomy.execute_pipeline(&p, 0, i64::MAX).await.is_ok());
}

/// The same bound guards `correlate logs`, where a row is compared with every
/// log in range.
#[tokio::test]
async fn correlate_logs_work_bound_fails_the_pipeline() {
    let (exec, _dir) = with_logs(vec![
        log(1_000, "a", "web"),
        log(2_000, "b", "web"),
        log(3_000, "c", "web"),
    ])
    .await;
    // Three rows against three logs is nine comparisons.
    let p = parse_pipeline("fetch logs | correlate logs window=5s | stats count()").unwrap();
    let tight = exec.with_max_correlate_work(8);
    let err = tight
        .execute_pipeline(&p, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("correlate would compare"), "{err}");

    let (exec, _dir2) = with_logs(vec![
        log(1_000, "a", "web"),
        log(2_000, "b", "web"),
        log(3_000, "c", "web"),
    ])
    .await;
    assert!(exec
        .with_max_correlate_work(9)
        .execute_pipeline(&p, 0, i64::MAX)
        .await
        .is_ok());
}

/// A leading `__name__` filter reads only that metric, so another metric's size
/// cannot fail the query. Reading every name did.
#[tokio::test]
async fn a_metric_name_filter_reads_only_that_metric() {
    let (exec, _dir) = with_logs(vec![log(1, "unused", "web")]).await;
    let exec = exec.with_max_raw_samples(3);
    let point = |ts: i64| {
        parqtel_core::DataPoint::new(
            ts,
            parqtel_core::MetricValue::Int(ts),
            LabelSet::try_from_iter(vec![("service.name", "web")]).unwrap(),
        )
        .unwrap()
    };
    let wide: Vec<_> = (1..=10).map(point).collect();
    exec.memory_buffer().push_metrics("wide", &wide).await;
    exec.memory_buffer()
        .push_metrics("narrow", &[point(1), point(2)])
        .await;
    let run = |q: &'static str| {
        let exec = &exec;
        async move {
            let p = parse_pipeline(q).unwrap();
            exec.execute_pipeline(&p, 0, i64::MAX).await
        }
    };

    match run("fetch metrics | filter __name__=narrow").await.unwrap() {
        PipelineResult::Rows(rows) => assert_eq!(rows.len(), 2),
        other => panic!("expected rows, got {other:?}"),
    }
    let error = run("fetch metrics").await.unwrap_err().to_string();
    assert!(error.contains("query.max_raw_samples"), "{error}");
}

/// Stored and buffered records count against one budget, and the leading filter
/// applies to both before they are kept.
#[tokio::test]
async fn stored_and_buffered_logs_share_the_row_budget() {
    let stored: Vec<_> = (1..=6).map(|i| log(i, "needle", "web")).collect();
    let (exec, _dir) = with_logs(stored).await;
    let live: Vec<_> = (7..=20)
        .map(|i| log(i, if i > 18 { "needle" } else { "hay" }, "web"))
        .collect();
    exec.memory_buffer().push_logs(&live).await;
    let exec = exec.with_max_pipeline_rows(8);

    assert_eq!(rows(&exec, "fetch logs | filter needle").await.len(), 8);
    let p = parse_pipeline("fetch logs").unwrap();
    let error = exec
        .execute_pipeline(&p, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("query.max_pipeline_rows"), "{error}");
}

/// An attribute called `__name__` does not rename its metric.
#[tokio::test]
async fn a_name_attribute_does_not_rename_the_metric() {
    let (exec, _dir) = with_logs(vec![log(1, "unused", "web")]).await;
    let point = parqtel_core::DataPoint::new(
        1,
        parqtel_core::MetricValue::Int(1),
        LabelSet::try_from_iter(vec![("__name__", "alias")]).unwrap(),
    )
    .unwrap();
    exec.memory_buffer().push_metrics("actual", &[point]).await;
    for (name, expected) in [("actual", 1), ("alias", 0)] {
        let q = format!("fetch metrics | filter __name__={name}");
        let p = parse_pipeline(&q).unwrap();
        match exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() {
            PipelineResult::Rows(rows) => assert_eq!(rows.len(), expected, "{name}"),
            other => panic!("expected rows, got {other:?}"),
        }
    }
}

/// Each leading filter must keep the rows the same filter keeps after `limit`,
/// where nothing is pushed into the block scan.
#[tokio::test]
async fn pushed_log_filters_keep_the_rows_an_unpushed_filter_keeps() {
    let mut records = vec![
        log(1, "Payment FAILED for order", "web"),
        log(2, "payment ok", "web"),
        log(3, "Überfällig: zahlung", "web"),
        log(4, "quiet", "api"),
    ];
    records[1].severity_number = 17;
    // Attributes named like the record's own fields.
    records[3].attributes =
        LabelSet::try_from_iter(vec![("body", "payment"), ("severity_number", "21")]).unwrap();
    let (exec, _dir) = with_logs(records).await;
    for filter in [
        "payment",
        "PAYMENT failed",
        "überfällig",
        "ok",
        "-payment",
        "payment or quiet",
        "\"payment order\"~3",
        "severity >= ERROR",
        "severity >= ERROR payment",
        "service = API",
        "k8s_namespace = PROD",
        "attr.body = payment",
        "attr.severity_number = 21 or ok",
        "service != web",
        "not service = web",
        "k8s_namespace:* severity = INFO",
        "body = \"payment ok\"",
        "trace_id = 00000000000000000000000000000000 api",
    ] {
        let pushed = rows(&exec, &format!("fetch logs | filter {filter}")).await;
        let unpushed = rows(&exec, &format!("fetch logs | limit 100 | filter {filter}")).await;
        assert_eq!(pushed, unpushed, "{filter}");
    }
}

/// A selective filter decodes only its matches.
#[tokio::test]
async fn a_pushed_body_term_decodes_fewer_rows() {
    let records = (0..50)
        .map(|i| log(i, if i == 7 { "needle" } else { "hay" }, "web"))
        .collect();
    let (exec, _dir) = with_logs(records).await;
    let cost = parqtel_core::storage::scanner::cancel_on_drop(async {
        assert_eq!(rows(&exec, "fetch logs | filter needle").await, ["needle"]);
        parqtel_core::storage::scanner::query_cost().unwrap()
    })
    .await;
    assert_eq!(cost.rows_decoded, 1, "{cost:?}");
}

/// A filter on a label reads the label columns first and decodes only matches.
#[tokio::test]
async fn a_label_filter_decodes_only_its_matches() {
    let records = (0..50)
        .map(|i| log(i, "hay", if i == 7 { "api" } else { "web" }))
        .collect();
    let (exec, _dir) = with_logs(records).await;
    let cost = parqtel_core::storage::scanner::cancel_on_drop(async {
        let q = "fetch logs | filter service = api";
        assert_eq!(rows(&exec, q).await, ["hay"]);
        parqtel_core::storage::scanner::query_cost().unwrap()
    })
    .await;
    assert_eq!(cost.rows_decoded, 1, "{cost:?}");
}

#[tokio::test]
async fn counting_in_the_scan_matches_counting_rows() {
    let logs: Vec<_> = (0..40)
        .map(|i| {
            let service = if i % 3 == 0 { "api" } else { "web" };
            let body = if i % 4 == 0 { "boom" } else { "fine" };
            let mut log = log(1_000 + i * 1_000_000_000, body, service);
            let pod = format!("p{}", i % 5);
            log.attributes =
                parqtel_core::LabelSet::try_from_iter([("pod", pod.as_str())]).unwrap();
            log
        })
        .collect();
    let (exec, _dir) = with_logs(logs.clone()).await;
    let mut live = logs[..5].to_vec();
    live.iter_mut().for_each(|l| l.timestamp_ns += 1);
    exec.memory_buffer().push_logs(&live).await;
    let queries = [
        "fetch logs | stats count()",
        "fetch logs | stats count() as n, count() by service",
        "fetch logs | filter body = boom | stats count() by body, service.name",
        "fetch logs | filter service = api | stats count() by severity_number",
        "fetch logs | stats count() by service interval=20s",
        "fetch logs | stats count() by pod, attr.pod",
        "fetch logs | filter pod = p1 | stats count() by severity, trace_id",
    ];
    // What `stats` makes of the fetched rows.
    let all = parse_pipeline("fetch logs").unwrap();
    let PipelineResult::Rows(fetched) = exec.execute_pipeline(&all, 0, i64::MAX).await.unwrap()
    else {
        panic!("fetch returns rows");
    };
    assert_eq!(fetched.len(), 45);
    // More rows than this: only the groups count against the budget.
    let exec = exec.with_max_pipeline_rows(8);
    for query in queries {
        let parsed = parse_pipeline(query).unwrap();
        let expected = crate::pipeline_exec::run_stages(&parsed, || Ok(fetched.clone())).unwrap();
        let got = exec.execute_pipeline(&parsed, 0, i64::MAX).await.unwrap();
        assert_eq!(format!("{got:?}"), format!("{expected:?}"), "{query}");
    }
    let by_time = parse_pipeline("fetch logs | stats count() by pod interval=1s").unwrap();
    let error = exec
        .execute_pipeline(&by_time, 0, i64::MAX)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("groups"), "{error}");
    // Few enough rows: the result may have more cells than the budget.
    let exec = exec.with_max_pipeline_rows(45);
    let got = exec.execute_pipeline(&by_time, 0, i64::MAX).await;
    assert!(got.is_ok(), "{got:?}");
}

#[tokio::test]
async fn a_sparse_stats_table_is_bounded_on_both_paths() {
    // 2,100 groups, each in its own second: 4.41 M cells from 2,100 rows.
    let logs: Vec<_> = (0..2_100)
        .map(|i| {
            let mut log = log(1_000 + i * 1_000_000_000, "x", "web");
            let pod = i.to_string();
            log.attributes =
                parqtel_core::LabelSet::try_from_iter([("pod", pod.as_str())]).unwrap();
            log
        })
        .collect();
    let (exec, _dir) = with_logs(logs).await;
    for query in [
        "fetch logs | stats count() by pod interval=1s",
        "fetch logs | stats count(), sum(severity_number) by pod interval=1s",
    ] {
        let parsed = parse_pipeline(query).unwrap();
        let error = exec
            .execute_pipeline(&parsed, 0, i64::MAX)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("groups"), "{query}: {error}");
    }
}

/// Counts over service and severity come from a block's recorded counts, and
/// are what reading its rows gives.
#[tokio::test]
async fn counts_by_service_and_severity_need_no_block_reads() {
    use parqtel_core::models::storage::BlockMetadata;
    let logs: Vec<_> = (0..60)
        .map(|i| {
            let service = if i % 3 == 0 { "api" } else { "web" };
            let mut log = log(1_000 + i * 1_000_000_000, "x", service);
            log.severity_number = if i % 5 == 0 { 17 } else { 9 };
            log
        })
        .collect();
    let (scanned, _a) = with_logs(logs.clone()).await;
    let (summarised, _b) = with_logs(logs.clone()).await;
    let index = summarised.log_blocks();
    {
        let mut index = index.write().await;
        let blocks = index.query(0, i64::MAX, None);
        assert_eq!(blocks.len(), 1);
        for mut block in blocks {
            index.remove(&block.path);
            block.log_counts = BlockMetadata::count_logs(&logs);
            index.add(block);
        }
    }
    for (query, reads) in [
        ("fetch logs | stats count()", false),
        (
            "fetch logs | stats count() by service, severity_number",
            false,
        ),
        (
            "fetch logs | filter severity>=ERROR | stats count() by service.name",
            false,
        ),
        ("fetch logs | filter service = API | stats count()", false),
        (
            "fetch logs | filter not service = api | stats count() by severity_number",
            false,
        ),
        ("fetch logs | stats count() by service interval=600s", false),
        // The block spans several buckets, or a field the counts lack is read.
        ("fetch logs | stats count() by service interval=20s", true),
        ("fetch logs | stats count() by severity", true),
        ("fetch logs | filter x | stats count() by service", true),
    ] {
        let parsed = parse_pipeline(query).unwrap();
        let expected = scanned
            .execute_pipeline(&parsed, 0, i64::MAX)
            .await
            .unwrap();
        let (got, cost) = parqtel_core::storage::scanner::cancel_on_drop(async {
            let got = summarised
                .execute_pipeline(&parsed, 0, i64::MAX)
                .await
                .unwrap();
            (got, parqtel_core::storage::scanner::query_cost().unwrap())
        })
        .await;
        assert_eq!(format!("{got:?}"), format!("{expected:?}"), "{query}");
        assert_eq!(cost.blocks_scanned > 0, reads, "{query}: {cost:?}");
    }
}
