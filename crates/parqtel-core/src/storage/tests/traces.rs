//! Trace scans and trace-ID predicate pushdown.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

#[tokio::test]
async fn trace_id_filter_runs_before_span_limit() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("traces.parquet");
    let target_id = [0x42; 16];
    let mut spans: Vec<_> = (0..201).map(|i| test_span(i + 1)).collect();
    for start in [1_000, 1_500] {
        let mut target = test_span(start);
        target.trace_id = target_id;
        spans.push(target);
    }
    write_traces_parquet(&path, &spans);

    let meta = BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: 2_000,
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: None,
    };

    let unfiltered = Scanner::scan_traces(vec![meta.clone()], 0, i64::MAX, 200)
        .await
        .unwrap();
    assert!(unfiltered.iter().all(|span| span.trace_id != target_id));

    let filtered =
        Scanner::scan_traces_filtered(vec![meta.clone()], 0, i64::MAX, 200, Some(target_id))
            .await
            .unwrap();
    assert_eq!(filtered.len(), 2);
    assert!(filtered.iter().all(|span| span.trace_id == target_id));

    let newest = Scanner::scan_traces_filtered(vec![meta], 0, i64::MAX, 1, Some(target_id))
        .await
        .unwrap();
    assert_eq!(newest.len(), 1);
    assert_eq!(newest[0].start_time_ns, 1_500);
}

#[tokio::test]
async fn narrow_trace_window_matches_full_scan_filter() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("traces-window.parquet");
    let spans: Vec<_> = (1..=200).map(test_span).collect();
    write_traces_parquet(&path, &spans);
    let meta = BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: 200,
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: None,
    };
    let window = Scanner::scan_traces(vec![meta], 50, 75, 1000)
        .await
        .unwrap();
    let expected: Vec<_> = spans
        .iter()
        .filter(|s| (50..=75).contains(&s.start_time_ns))
        .map(|s| s.name.clone())
        .collect();
    assert_eq!(
        window.iter().map(|s| s.name.clone()).collect::<Vec<_>>(),
        expected
    );
}

fn trace_block(
    dir: &std::path::Path,
    name: &str,
    starts: std::ops::RangeInclusive<i64>,
) -> BlockMetadata {
    let path = dir.join(name);
    let spans: Vec<_> = starts.map(test_span).collect();
    write_traces_parquet(&path, &spans);
    BlockMetadata {
        path,
        start_timestamp_ns: spans.first().unwrap().start_time_ns,
        end_timestamp_ns: spans.last().unwrap().start_time_ns,
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: None,
    }
}

/// One budget covers the whole search. Three blocks of 40 spans against a cap of
/// 100 leave the third partly unread: the scan must say so, and must not have
/// decoded more than the cap, which a per-block cap would (3 x 40 = 120).
#[tokio::test]
async fn trace_search_budget_is_shared_and_partial_blocks_are_reported() {
    let dir = tempdir().unwrap();
    let blocks = vec![
        trace_block(dir.path(), "a.parquet", 1..=40),
        trace_block(dir.path(), "b.parquet", 41..=80),
        trace_block(dir.path(), "c.parquet", 81..=120),
    ];
    let keep = std::sync::Arc::new(|_: &Span| true);

    let capped =
        Scanner::search_traces(blocks.clone(), 0, i64::MAX, None, 1_000, 100, keep.clone())
            .await
            .unwrap();
    assert_eq!(capped.examined, 100, "exactly the budget, across blocks");
    assert!(!capped.complete, "20 rows of a block were never decoded");

    let roomy = Scanner::search_traces(blocks, 0, i64::MAX, None, 1_000, 120, keep)
        .await
        .unwrap();
    assert_eq!(roomy.examined, 120);
    assert!(
        roomy.complete,
        "a budget equal to the range reads all of it"
    );
    assert_eq!(roomy.matched, 120);
}

/// A block that panics was not read. The search must not report it as scanned.
#[tokio::test]
async fn trace_search_reports_a_panicking_block_as_incomplete() {
    let dir = tempdir().unwrap();
    let blocks = vec![
        trace_block(dir.path(), "ok.parquet", 1..=10),
        trace_block(dir.path(), "bad.parquet", 11..=20),
    ];
    // The predicate fails on one span only, so exactly one block panics.
    let keep = std::sync::Arc::new(|s: &Span| {
        assert_ne!(s.start_time_ns, 15, "injected failure");
        true
    });
    let res = Scanner::search_traces(blocks, 0, i64::MAX, None, 1_000, 1_000, keep)
        .await
        .unwrap();
    assert!(!res.complete, "one block never produced a result");
    assert_eq!(res.matched, 10, "the readable block still answered");
}
