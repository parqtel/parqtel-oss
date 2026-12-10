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
            r#"fetch logs | parse "took (\d+)ms" as ms | filter ms>=9"#
        )
        .await,
        vec!["took 9ms"]
    );
    assert!(
        rows(
            &exec,
            r#"fetch logs | filter ms>=9 | parse "took (\d+)ms" as ms"#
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

    let over = parse_pipeline("fetch logs | stats count()").unwrap();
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

/// A `correlate` whose comparisons would exceed its work bound fails before it
/// runs, instead of hanging a worker.
#[tokio::test]
async fn correlate_work_is_bounded() {
    let (exec, _dir) = with_logs(vec![log(1, "a", "web")]).await;
    assert!(exec.check_correlate_work(1_000, 1_000).is_ok());
    let err = exec
        .check_correlate_work(100_000, 100_000)
        .unwrap_err()
        .to_string();
    assert!(err.contains("correlate would compare"), "{err}");
}
