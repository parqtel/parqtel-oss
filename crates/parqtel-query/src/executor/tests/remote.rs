//! Reader-tier buffer fan-out.
//!
//! A reader must see the seconds the writers have not flushed yet, and must
//! ask for exactly the rows it cannot already see. These tests pin both halves:
//! the merge into the result.

use super::*;
use crate::remote::{
    RemoteBuffer, RemoteBufferRequest, RemoteBufferRows, RemoteFuture, RemoteSignal,
};
use parqtel_core::storage::BlockIndex;
use std::sync::Mutex;

struct FakeRemote {
    requests: Mutex<Vec<RemoteBufferRequest>>,
    points: Vec<(String, parqtel_core::DataPoint)>,
    logs: Vec<parqtel_core::LogRecord>,
}

impl FakeRemote {
    fn new(points: Vec<(String, parqtel_core::DataPoint)>) -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            points,
            logs: Vec::new(),
        }
    }
}

impl RemoteBuffer for FakeRemote {
    fn fetch(&self, request: RemoteBufferRequest) -> RemoteFuture<'_> {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request);
            Ok(RemoteBufferRows {
                points: self.points.clone(),
                logs: self.logs.clone(),
                ..Default::default()
            })
        })
    }
}

fn labels(pairs: &[(&str, &str)]) -> LabelSet {
    LabelSet::try_from_iter(pairs.iter().map(|(k, v)| (*k, *v))).unwrap()
}

fn point(timestamp_ns: i64, value: f64) -> parqtel_core::DataPoint {
    parqtel_core::DataPoint {
        timestamp_ns,
        value: MetricValue::Double(value),
        labels: labels(&[("host", "r1")]),
    }
}

fn reader(remote: Arc<FakeRemote>) -> (QueryExecutor, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let exec =
        QueryExecutor::new(index, log_index, dir.path().join("traces")).with_remote_buffer(remote);
    (exec, dir)
}

/// The plan path must return the remote samples too, and only once per
/// timestamp when a writer and the local buffer both hold one.
#[tokio::test]
async fn remote_points_are_merged_into_the_plan_result() {
    let remote = Arc::new(FakeRemote::new(vec![
        ("cpu".to_string(), point(2000, 2.0)),
        ("cpu".to_string(), point(3000, 3.0)),
    ]));
    let (exec, _dir) = reader(remote.clone());
    // A local buffered row at the same timestamp must not duplicate: the
    // writers own disjoint rows, but a retried export may land one twice.
    exec.memory_buffer()
        .push_metrics("cpu", &[point(2000, 2.0)])
        .await;

    let plan = QueryPlan::new("cpu".into(), vec![], 0, 4000, None, 10, 100, None, None).unwrap();
    let result = exec.execute(plan).await.unwrap();

    let samples: Vec<i64> = result
        .series
        .iter()
        .flat_map(|series| series.samples.iter().map(|sample| sample.timestamp_ns))
        .collect();
    assert_eq!(
        samples,
        vec![2000, 3000],
        "remote rows must be in the result"
    );
}

/// A reader with no writer configured answers from block storage only: no
/// request is attempted and the query still succeeds.
#[tokio::test]
async fn no_writer_configured_means_no_fan_out() {
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let exec = QueryExecutor::new(index, log_index, dir.path().join("traces"));
    let rows = exec
        .remote_rows(RemoteSignal::Logs, None, 0, 1000, Default::default())
        .await;
    assert!(rows.logs.is_empty());
    assert!(rows.points.is_empty() && rows.spans.is_empty());
}

/// The AST path merges remote points as well: `/api/v1/query` uses it, and a
/// query API that only fans out on the plan path would be inconsistent.
#[tokio::test]
async fn remote_points_are_merged_into_the_ast_result() {
    let remote = Arc::new(FakeRemote::new(vec![("cpu".to_string(), point(1500, 1.5))]));
    let (exec, _dir) = reader(remote);
    let expr = crate::parser::parse_expr("cpu").unwrap();
    let result = exec.execute_ast(&expr, 0, 4000, Some(1000)).await.unwrap();
    // The AST path evaluates on the step grid, so only the value is asserted;
    // the point being present at all is what proves the merge happened.
    assert_eq!(result.series.len(), 1);
    assert!(!result.series[0].samples.is_empty());
    assert!(result.series[0]
        .samples
        .iter()
        .all(|sample| sample.value == 1.5));
    assert!(result.series[0]
        .samples
        .iter()
        .all(|sample| (0..=4000).contains(&sample.timestamp_ns)));
}

/// A pipeline that is over its row budget fails before it asks the writers for
/// anything. Loading every source first and counting afterwards did not.
#[tokio::test]
async fn a_log_pipeline_over_budget_stops_before_the_writers() {
    let remote = Arc::new(FakeRemote::new(Vec::new()));
    let (exec, _dir) = reader(remote.clone());
    let logs: Vec<_> = (1..=5)
        .map(|i| {
            parqtel_core::LogRecord::new(
                i,
                i,
                9,
                "INFO".into(),
                if i == 1 { "needle" } else { "hay" }.into(),
                labels(&[]),
                labels(&[]),
                [0; 16],
                [0; 8],
                0,
                "".into(),
                "".into(),
            )
        })
        .collect();
    exec.memory_buffer().push_logs(&logs).await;
    let exec = exec.with_max_pipeline_rows(3);
    let run = |q: &'static str| {
        let exec = &exec;
        async move {
            let p = crate::pipeline::parse_pipeline(q).unwrap();
            exec.execute_pipeline(&p, 0, 100).await
        }
    };

    let error = run("fetch logs").await.unwrap_err().to_string();
    assert!(error.contains("query.max_pipeline_rows"), "{error}");
    assert!(remote.requests.lock().unwrap().is_empty());

    run("fetch logs | filter needle").await.unwrap();
    assert_eq!(remote.requests.lock().unwrap().len(), 1);
}

/// A writer that flushes right after it is first asked.
struct FlushingWriter(Mutex<Vec<parqtel_core::LogRecord>>);

impl RemoteBuffer for FlushingWriter {
    fn fetch(&self, _: RemoteBufferRequest) -> RemoteFuture<'_> {
        Box::pin(async move {
            Ok(RemoteBufferRows {
                logs: std::mem::take(&mut *self.0.lock().unwrap()),
                ..Default::default()
            })
        })
    }
}

/// Both passes of a ranked search must see the same unflushed rows: a record
/// counted in the corpus but gone when scoring would drop out of the result.
#[tokio::test]
async fn ranked_search_scores_the_rows_it_measured() {
    let record = parqtel_core::LogRecord::new(
        2000,
        2000,
        9,
        "INFO".into(),
        "disk full".into(),
        labels(&[]),
        labels(&[("service.name", "api")]),
        [0; 16],
        [0; 8],
        0,
        String::new(),
        String::new(),
    );
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let exec = QueryExecutor::new(index, log_index, dir.path().join("traces"))
        .with_remote_buffer(Arc::new(FlushingWriter(Mutex::new(vec![record]))));

    let (result, scores) = exec.ranked_logs(0, 4000, "disk", 10).await.unwrap();

    assert_eq!(result.total_logs_count, 1);
    assert_eq!(result.logs.len(), 1);
    assert!(scores[0] > 0.0);
}

/// The writer can only leave out what the reader scans if the reader says which
/// blocks those are.
#[tokio::test]
async fn a_reader_names_the_blocks_it_scans() {
    let remote = Arc::new(FakeRemote::new(vec![]));
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let block = |name: &str| parqtel_core::BlockMetadata {
        path: dir.path().join(name),
        start_timestamp_ns: 1000,
        end_timestamp_ns: 2000,
        row_count: 1,
        size_bytes: 1,
        metric_names: ["cpu".to_string()].into(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: Default::default(),
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    };
    index.write().await.add(block("m.parquet"));
    log_index.write().await.add(block("l.parquet"));
    let exec = QueryExecutor::new(index, log_index, dir.path().join("traces"))
        .with_remote_buffer(remote.clone());

    exec.latest_logs(0, 4000, "", None, 10, true).await.ok();
    let plan = QueryPlan::new("cpu".into(), vec![], 0, 4000, None, 10, 100, None, None).unwrap();
    exec.execute(plan).await.ok();

    let requests = remote.requests.lock().unwrap();
    let listed = |signal| {
        requests
            .iter()
            .find(|r| r.signal == signal)
            .map(|r| r.listed.clone())
    };
    assert_eq!(listed(RemoteSignal::Logs), Some(vec!["l.parquet".into()]));
    assert_eq!(
        listed(RemoteSignal::Metrics),
        Some(vec!["m.parquet".into()])
    );
}

/// Pruning can bring a query back within the scan limit, and it then reads any
/// of its candidates: every one must be named, or its just-published rows come
/// from the writer too.
#[tokio::test]
async fn a_reader_past_the_scan_limit_names_every_candidate() {
    let remote = Arc::new(FakeRemote::new(vec![]));
    let dir = tempdir().unwrap();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    let total = parqtel_core::Scanner::max_scan_blocks() + 1;
    for i in 0..total {
        log_index.write().await.add(parqtel_core::BlockMetadata {
            path: dir.path().join(format!("{i}.parquet")),
            start_timestamp_ns: i as i64,
            end_timestamp_ns: i as i64,
            row_count: 1,
            size_bytes: 1,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: Default::default(),
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let exec = QueryExecutor::new(index, log_index, dir.path().join("traces"))
        .with_remote_buffer(remote.clone());

    exec.latest_logs(0, total as i64, "", None, 10, true)
        .await
        .ok();

    assert_eq!(remote.requests.lock().unwrap()[0].listed.len(), total);
}

/// A writer may still hold the rows of a block the reader has since replaced
/// with a merged one, so the reader names the replaced block too.
#[tokio::test]
async fn a_reader_names_the_blocks_it_lately_removed() {
    let remote = Arc::new(FakeRemote::new(vec![]));
    let (exec, _dir) = reader(remote.clone());
    exec.log_blocks()
        .write()
        .await
        .remove(std::path::Path::new("/d/l0.parquet"));

    exec.latest_logs(0, 4000, "", None, 10, true).await.ok();

    assert_eq!(remote.requests.lock().unwrap()[0].listed, ["l0.parquet"]);
}

/// A block added and merged away while the query scans was never read, so it
/// must not be named: the writer's rows are the only copy the reader can get.
#[tokio::test]
async fn blocks_that_come_and_go_during_a_scan_are_not_named() {
    let dir = tempdir().unwrap();
    let engine = Arc::new(parqtel_core::engine::parquet::ParquetStorageEngine::new(
        parqtel_core::config::BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        },
    ));
    let storage: Arc<dyn parqtel_core::StorageEngine> = engine.clone();
    let record = parqtel_core::LogRecord::new(
        1000,
        1000,
        9,
        "INFO".into(),
        "x".into(),
        Default::default(),
        Default::default(),
        [0; 16],
        [0; 8],
        0,
        String::new(),
        String::new(),
    );
    storage.write_logs_batch(vec![record]).await.unwrap();
    let stored = engine
        .logs_index()
        .read()
        .await
        .query(0, 4000, None)
        .remove(0);
    let stored_name = stored.path.file_name().unwrap().to_owned();
    let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.path().join("logs"))));
    log_index.write().await.add(stored.clone());
    let remote = Arc::new(FakeRemote::new(vec![]));
    let exec = QueryExecutor::new(index, log_index.clone(), dir.path().join("traces"))
        .with_remote_buffer(remote.clone());

    // Every scan slot, so the query stops between listing blocks and the fan-out.
    let mut slots = Vec::new();
    while let Ok(Ok(slot)) = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        parqtel_core::Scanner::scan_slot(),
    )
    .await
    {
        slots.push(slot);
    }
    let query = tokio::spawn(async move {
        let pipeline = crate::pipeline::parse_pipeline("fetch logs").unwrap();
        exec.execute_pipeline(&pipeline, 0, 4000).await.map(|_| ())
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let late = parqtel_core::BlockMetadata {
        path: dir.path().join("logs/late.parquet"),
        ..stored
    };
    log_index.write().await.add(late.clone());
    log_index.write().await.remove(&late.path);
    drop(slots);
    query.await.unwrap().unwrap();

    let listed = remote.requests.lock().unwrap()[0].listed.clone();
    let stored = stored_name.to_string_lossy();
    assert_eq!(listed, [stored.as_ref()]);
}

struct Partial {
    reply: fn() -> parqtel_core::Result<RemoteBufferRows>,
    max_view_age: Option<std::time::Duration>,
}

impl RemoteBuffer for Partial {
    fn fetch(&self, _: RemoteBufferRequest) -> RemoteFuture<'_> {
        Box::pin(async move { (self.reply)() })
    }

    fn max_view_age(&self) -> Option<std::time::Duration> {
        self.max_view_age
    }
}

/// The reasons a reader gives for one log query against `remote`.
async fn reasons(remote: Partial) -> Vec<String> {
    let (exec, _dir) = reader(Arc::new(FakeRemote::new(Vec::new())));
    let exec = exec.with_remote_buffer(Arc::new(remote));
    parqtel_core::storage::scanner::cancel_on_drop(async {
        exec.remote_logs(0, 10, Default::default()).await;
        parqtel_core::storage::scanner::incomplete_reasons()
    })
    .await
}

#[tokio::test]
async fn every_way_to_miss_writer_rows_is_reported() {
    let complete = Partial {
        reply: || Ok(Default::default()),
        max_view_age: None,
    };
    assert!(reasons(complete).await.is_empty());
    let cases: [(Partial, &str); 5] = [
        (
            Partial {
                reply: || Err(parqtel_core::Error::Internal("down".into())),
                max_view_age: None,
            },
            "did not answer",
        ),
        (
            Partial {
                reply: || {
                    Ok(RemoteBufferRows {
                        missing_writers: 1,
                        ..Default::default()
                    })
                },
                max_view_age: None,
            },
            "1 writer(s) did not answer",
        ),
        (
            Partial {
                reply: || {
                    Ok(RemoteBufferRows {
                        truncated: true,
                        ..Default::default()
                    })
                },
                max_view_age: None,
            },
            "more unflushed rows",
        ),
        (
            Partial {
                reply: || {
                    Ok(RemoteBufferRows {
                        overflowed: true,
                        ..Default::default()
                    })
                },
                max_view_age: None,
            },
            "query buffer overflowed",
        ),
        (
            // Never synced, so older than any limit.
            Partial {
                reply: || Ok(Default::default()),
                max_view_age: Some(std::time::Duration::from_secs(30)),
            },
            "catalog view is stale",
        ),
    ];
    for (remote, expected) in cases {
        let got = reasons(remote).await;
        assert!(
            got.iter().any(|r| r.contains(expected)),
            "{expected}: {got:?}"
        );
    }
}

/// The writers' retention of flushed rows, not the reader's own setting,
/// decides when its view is too old.
#[tokio::test]
async fn the_writers_retention_decides_what_is_stale() {
    let stale = |keeps_flushed_secs: Option<u64>| async move {
        let (exec, _dir) = reader(Arc::new(FakeRemote::new(Vec::new())));
        let exec = exec.with_remote_buffer(Arc::new(Keeps(keeps_flushed_secs)));
        let listed = parqtel_core::storage::Listed {
            names: Vec::new(),
            synced_at: std::time::Instant::now().checked_sub(std::time::Duration::from_secs(20)),
        };
        parqtel_core::storage::scanner::cancel_on_drop(async {
            exec.remote_logs(0, 10, listed).await;
            !parqtel_core::storage::scanner::incomplete_reasons().is_empty()
        })
        .await
    };
    assert!(!stale(None).await, "the reader's own 30 s applies");
    assert!(stale(Some(10)).await, "a writer keeps rows for less");
    assert!(!stale(Some(300)).await, "a writer keeps rows for longer");
}

struct Keeps(Option<u64>);

impl RemoteBuffer for Keeps {
    fn fetch(&self, _: RemoteBufferRequest) -> RemoteFuture<'_> {
        Box::pin(async move {
            Ok(RemoteBufferRows {
                keeps_flushed_secs: self.0,
                ..Default::default()
            })
        })
    }

    fn max_view_age(&self) -> Option<std::time::Duration> {
        Some(std::time::Duration::from_secs(30))
    }
}
