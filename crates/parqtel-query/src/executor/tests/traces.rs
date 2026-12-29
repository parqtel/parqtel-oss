//! Trace search: the span predicate runs before any limit.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::remote::{RemoteBuffer, RemoteBufferRequest, RemoteBufferRows, RemoteFuture};
use parqtel_core::models::storage::{BlockMetadata, SignalType};
use parqtel_core::models::traces::{Span, SpanStatus};
use parqtel_core::StorageModel;

fn span(start: i64, id: u8, service: &str) -> Span {
    Span {
        trace_id: [id; 16],
        // Unique per span: the same (trace, span) from two sources is a retried
        // export and is collapsed, which distinct test spans must not trigger.
        span_id: (start as u64).to_be_bytes(),
        trace_state: String::new(),
        name: "op".into(),
        kind: 2,
        start_time_ns: start,
        end_time_ns: start + 10,
        attributes: LabelSet::try_from_iter(vec![("service.name", service)]).unwrap(),
        events: Vec::new(),
        links: Vec::new(),
        status: SpanStatus {
            code: 1,
            message: String::new(),
        },
        parent_span_id: [0; 8],
        flags: 0,
    }
}

/// Writes `spans` as one block and registers it in the trace index.
fn block(dir: &Path, name: &str, spans: &[Span]) -> BlockMetadata {
    let path = dir.join(name);
    let batch = StorageModel::traces_to_chunk(spans).unwrap();
    parqtel_core::storage::write_block_file(&path, batch, "none", None, 1024, None, None).unwrap();
    BlockMetadata {
        path,
        start_timestamp_ns: spans.iter().map(|s| s.start_time_ns).min().unwrap(),
        end_timestamp_ns: spans.iter().map(|s| s.start_time_ns).max().unwrap(),
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: Default::default(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

struct TraceRemote(Vec<Span>);

impl RemoteBuffer for TraceRemote {
    fn fetch(&self, _request: RemoteBufferRequest) -> RemoteFuture<'_> {
        Box::pin(async move {
            Ok(RemoteBufferRows {
                spans: self.0.clone(),
                ..Default::default()
            })
        })
    }
}

fn executor(blocks: Vec<BlockMetadata>, dir: &Path) -> QueryExecutor {
    let mut index = BlockIndex::new(&dir.join("traces"));
    for meta in blocks {
        index.add(meta);
    }
    QueryExecutor::with_trace_index(
        Arc::new(RwLock::new(BlockIndex::new(dir))),
        Arc::new(RwLock::new(BlockIndex::new(&dir.join("logs")))),
        Arc::new(RwLock::new(index)),
        parqtel_core::MemoryBuffer::new(),
        dir.join("traces"),
    )
}

fn search(q: &str) -> crate::logql::SearchQuery {
    crate::logql::parse_search(q)
}

/// A rare match placed after far more than the old 10,000-row candidate cap of
/// non-matches is still found, and is reported as exact.
#[tokio::test]
async fn a_rare_match_after_many_non_matches_is_found() {
    let dir = tempdir().unwrap();
    let mut spans: Vec<Span> = (1..=12_000).map(|i| span(i, 1, "noise")).collect();
    // Oldest in the block, so a newest-first candidate cap would never reach it.
    spans.push(span(0, 9, "needle"));
    let exec = executor(vec![block(dir.path(), "t.parquet", &spans)], dir.path());

    let q = search("service=needle");
    let res = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 10, Some(&q))
        .await
        .unwrap();
    assert_eq!(res.spans.len(), 1);
    assert_eq!(res.spans[0].trace_id, [9; 16]);
    assert_eq!(res.spans_matched, 1);
    assert!(!res.truncated, "one match, limit 10");
    assert!(res.scan_complete);
    assert_eq!(res.spans_examined, 12_001, "every span was tested");
}

/// The result is the newest K across blocks whose ranges overlap and the live
/// buffer and a remote node, with a fixed tie-break for equal start times.
#[tokio::test]
async fn newest_k_spans_blocks_buffer_and_remote_deterministically() {
    let dir = tempdir().unwrap();
    // Overlapping blocks: starts 10..=14 and 12..=16, all matching.
    let a: Vec<Span> = (10..=14).map(|i| span(i, i as u8, "svc")).collect();
    let b: Vec<Span> = (12..=16).map(|i| span(i, 100 + i as u8, "svc")).collect();
    let exec = executor(
        vec![
            block(dir.path(), "a.parquet", &a),
            block(dir.path(), "b.parquet", &b),
        ],
        dir.path(),
    );
    // Live: one newest span, plus a non-matching one that must not displace it.
    exec.memory_buffer()
        .push_spans(&[span(20, 50, "svc"), span(21, 51, "other")])
        .await;
    let exec = exec.with_remote_buffer(Arc::new(TraceRemote(vec![
        span(18, 60, "svc"),
        // Same start as a disk span: tie-break by trace id, ascending.
        span(16, 7, "svc"),
    ])));

    let q = search("service=svc");
    let res = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 4, Some(&q))
        .await
        .unwrap();
    let got: Vec<(i64, u8)> = res
        .spans
        .iter()
        .map(|s| (s.start_time_ns, s.trace_id[0]))
        .collect();
    assert_eq!(got, vec![(20, 50), (18, 60), (16, 7), (16, 116)]);
    assert!(res.truncated, "more than four matches exist");
    assert_eq!(res.spans_matched, 13, "5 + 5 on disk, 1 live, 2 remote");
}

/// Truncation to the limit and an incomplete scan are separate facts. Many
/// matches under a small limit is `truncated` with a complete scan; a
/// scan stopped by a physical cap is incomplete even with room under the limit.
#[tokio::test]
async fn limit_truncation_and_incomplete_scan_are_reported_separately() {
    let dir = tempdir().unwrap();
    let spans: Vec<Span> = (1..=50).map(|i| span(i, 1, "svc")).collect();
    let exec = executor(vec![block(dir.path(), "t.parquet", &spans)], dir.path());
    let q = search("service=svc");

    let small = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 5, Some(&q))
        .await
        .unwrap();
    assert!(small.truncated, "50 matches, limit 5");
    assert!(small.scan_complete, "but every span was read");
    assert_eq!(small.spans.len(), 5);
    assert_eq!(small.spans[0].start_time_ns, 50, "newest first");

    // More blocks than the block cap: the oldest are never read.
    let many: Vec<BlockMetadata> = (0..260)
        .map(|i| {
            block(
                dir.path(),
                &format!("b{i}.parquet"),
                &[span(1_000 + i, 2, "svc")],
            )
        })
        .collect();
    let exec = executor(many, dir.path());
    let capped = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 1_000, Some(&q))
        .await
        .unwrap();
    assert!(
        !capped.truncated,
        "260 matches, limit 1000: nothing cut by it"
    );
    assert!(
        !capped.scan_complete,
        "the block cap left 4 blocks unread, so the answer is partial"
    );
    assert_eq!(capped.spans.len(), 256);
}

/// A trace-id lookup still prunes: other traces are not decoded or returned.
#[tokio::test]
async fn trace_id_lookup_returns_only_that_trace() {
    let dir = tempdir().unwrap();
    let mut spans: Vec<Span> = (1..=300).map(|i| span(i, 1, "svc")).collect();
    spans.push(span(5, 42, "svc"));
    spans.push(span(6, 42, "svc"));
    let exec = executor(vec![block(dir.path(), "t.parquet", &spans)], dir.path());
    let res = exec
        .query_traces_filtered_counted(0, i64::MAX, Some(&hex::encode([42u8; 16])), 10, None)
        .await
        .unwrap();
    assert_eq!(res.spans.len(), 2);
    assert!(res.spans.iter().all(|s| s.trace_id == [42; 16]));
    assert_eq!(
        res.spans_examined, 2,
        "only the two rows of that trace decoded"
    );
}

/// A span on this node and on a writer, from a retried export, is one span: it
/// is returned once and counted once.
#[tokio::test]
async fn a_retried_export_is_counted_once() {
    let dir = tempdir().unwrap();
    let exec = executor(Vec::new(), dir.path());
    exec.memory_buffer().push_spans(&[span(30, 5, "svc")]).await;
    let exec = exec.with_remote_buffer(Arc::new(TraceRemote(vec![
        span(30, 5, "svc"),
        span(31, 6, "svc"),
    ])));
    let q = search("service=svc");
    let res = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 10, Some(&q))
        .await
        .unwrap();
    assert_eq!(res.spans.len(), 2);
    assert_eq!(res.spans_matched, 2, "the duplicate is not counted twice");
}

/// A block that cannot be read leaves the scan incomplete, whatever the limit.
#[tokio::test]
async fn an_unreadable_block_makes_the_search_incomplete() {
    let dir = tempdir().unwrap();
    let good = block(dir.path(), "good.parquet", &[span(10, 1, "svc")]);
    let bad = block(dir.path(), "bad.parquet", &[span(20, 2, "svc")]);
    std::fs::write(&bad.path, b"not parquet").unwrap();
    let exec = executor(vec![good, bad], dir.path());
    let q = search("service=svc");
    let res = exec
        .query_traces_filtered_counted(0, i64::MAX, None, 100, Some(&q))
        .await
        .unwrap();
    assert!(!res.scan_complete);
    assert!(!res.truncated, "one readable match, limit 100");
    assert_eq!(res.spans.len(), 1);
}

/// `correlate traces` over disk blocks scans only the row groups that can hold
/// its rows' traces: the same enrichment as a full scan, with far fewer spans
/// decoded and the unrelated spans never charged to the row budget.
#[tokio::test]
async fn correlate_traces_prunes_disk_row_groups_by_trace_id() {
    use crate::pipeline::parse_pipeline;
    use crate::pipeline_exec::PipelineResult;

    let dir = tempdir().unwrap();
    // 3,000 spans of 30 other traces (ids 0x20..0x3e) in small row groups, then
    // the one trace the log row names, at the end.
    let mut spans: Vec<Span> = (1..=3_000)
        .map(|i| span(i, 0x20 + (i % 30) as u8, "noise"))
        .collect();
    spans.extend((0..3).map(|i| span(5_000 + i, 0x7a, "web")));
    let path = dir.path().join("t.parquet");
    let batch = StorageModel::traces_to_chunk(&spans).unwrap();
    parqtel_core::storage::write_block_file(&path, batch, "none", None, 100, None, None).unwrap();
    let mut meta = block(dir.path(), "unused.parquet", &spans);
    meta.path = path;
    let exec = executor(vec![meta], dir.path());

    let mut record = parqtel_core::LogRecord::new(
        5_001,
        5_001,
        9,
        "INFO".into(),
        "hello".into(),
        LabelSet::try_from_iter(vec![("k8s_namespace", "prod")]).unwrap(),
        LabelSet::try_from_iter(vec![("service.name", "web")]).unwrap(),
        [0x7a; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    );
    record.trace_id = [0x7a; 16];
    exec.memory_buffer().push_logs(&[record]).await;

    // The row budget (100) is far below the 3,003 spans in range: a full scan
    // would fail it, so passing proves unrelated spans are not charged.
    let exec = exec.with_max_pipeline_rows(100);
    let p = parse_pipeline("fetch logs | correlate traces window=5s").unwrap();
    let PipelineResult::Rows(rows) = exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() else {
        panic!("expected rows");
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].fields["correlated.span_count"].as_i64(),
        Some(3),
        "joined by trace id to its three spans"
    );
}

/// More distinct trace ids than the pruning cap are matched per span instead, and
/// an all-zero id names no trace. Both give the enrichment a full scan would.
#[tokio::test]
async fn correlate_traces_over_the_id_cap_and_with_zero_ids_still_enriches() {
    use crate::pipeline::parse_pipeline;
    use crate::pipeline_exec::PipelineResult;

    let dir = tempdir().unwrap();
    let mut spans: Vec<Span> = Vec::new();
    // 2,100 traces, one span each, ids 1..=2100 spread over the last two bytes.
    for i in 1..=2_100u32 {
        let mut s = span(i64::from(i), 0, "web");
        s.trace_id = {
            let mut id = [0u8; 16];
            id[14] = (i >> 8) as u8;
            id[15] = (i & 0xff) as u8;
            id
        };
        spans.push(s);
    }
    let exec = executor(vec![block(dir.path(), "t.parquet", &spans)], dir.path());

    let log = |ts: i64, trace: [u8; 16], service: &str| {
        let mut record = parqtel_core::LogRecord::new(
            ts,
            ts,
            9,
            "INFO".into(),
            "x".into(),
            LabelSet::try_from_iter(vec![("k8s_namespace", "prod")]).unwrap(),
            LabelSet::try_from_iter(vec![("service.name", service)]).unwrap(),
            trace,
            [0u8; 8],
            0,
            "".into(),
            "".into(),
        );
        record.trace_id = trace;
        record
    };
    let mut records: Vec<_> = (1..=2_100u32)
        .map(|i| {
            let mut id = [0u8; 16];
            id[14] = (i >> 8) as u8;
            id[15] = (i & 0xff) as u8;
            log(i64::from(i), id, "web")
        })
        .collect();
    // No trace id: falls back to its service within the window.
    records.push(log(5_000, [0u8; 16], "ghost"));
    exec.memory_buffer().push_logs(&records).await;

    let p = parse_pipeline("fetch logs | correlate traces window=1s").unwrap();
    let PipelineResult::Rows(rows) = exec.execute_pipeline(&p, 0, i64::MAX).await.unwrap() else {
        panic!("expected rows");
    };
    assert_eq!(rows.len(), 2_101);
    let enriched = rows
        .iter()
        .filter(|r| r.fields.contains_key("correlated.span_count"))
        .count();
    assert_eq!(
        enriched, 2_100,
        "every traced row joined; the ghost did not"
    );
}

/// A search reads only the columns its filter looks at before decoding a span.
/// Every filter shape must find on disk exactly what it finds on the same spans
/// in the buffer, which are always whole.
#[tokio::test]
async fn every_span_filter_finds_on_disk_what_it_finds_in_the_buffer() {
    let dir = tempdir().unwrap();
    let spans: Vec<Span> = (1..=60)
        .map(|i| {
            let mut s = span(i, (i % 4) as u8, if i % 5 == 0 { "api" } else { "web" });
            s.name = if i % 7 == 0 { "rare op" } else { "op" }.into();
            s.status.code = (i % 3) as i32;
            s.kind = (i % 6) as i32;
            s.end_time_ns = i + i * 1_000_000;
            s.attributes = s
                .attributes
                .with("code", if i % 11 == 0 { "503" } else { "200" });
            s
        })
        .collect();
    let disk = executor(vec![block(dir.path(), "t.parquet", &spans)], dir.path());
    let live = executor(Vec::new(), dir.path());
    live.buffer.push_spans(&spans).await;
    for q in [
        "name=\"rare op\"",
        "operation!=op",
        "status=ERROR",
        "kind=server",
        "duration>30",
        "duration:[10..20]",
        "NOT status=OK",
        "status=ERROR AND kind=server",
        "service=api",
        "service.name=api AND name=op",
        "code>500",
        "attr.code=503",
        "NOT code=200",
        "trace_id=03030303030303030303030303030303",
        "rare",
        "503",
        "-503 status=OK",
    ] {
        let parsed = search(q);
        let mut found = Vec::new();
        for exec in [&disk, &live] {
            let res = exec
                .query_traces_filtered_counted(0, i64::MAX, None, 100, Some(&parsed))
                .await
                .unwrap();
            found.push((res.spans_matched, res.spans));
        }
        assert!(found[1].0 > 0, "{q} matches nothing, so proves nothing");
        assert_eq!(found[0], found[1], "{q}");
    }
}
