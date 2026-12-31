//! Tests for the `buffer` module.

#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use crate::models::traces::SpanStatus;

/// A selector is judged per series, not per point, and must return exactly the
/// points of the series it accepts - interleaved with others, split across
/// pushes, and with equal-but-unshared label sets.
#[tokio::test]
async fn filtered_metric_scan_returns_only_accepted_series() {
    use crate::models::labels::LabelSet;
    use crate::models::metrics::{DataPoint, MetricValue};
    let buf = MemoryBuffer::new();
    let host = |h: &str| LabelSet::try_from_iter(vec![("host", h)]).unwrap();
    let pt = |ts: i64, h: &LabelSet| {
        DataPoint::new(ts, MetricValue::Double(ts as f64), h.clone()).unwrap()
    };
    let (a, b) = (host("a"), host("b"));
    buf.push_metrics("m", &[pt(1, &a), pt(2, &b), pt(3, &a), pt(4, &b)])
        .await;
    // The same series again as a separate allocation.
    buf.push_metrics("m", &[pt(5, &host("a")), pt(6, &host("c"))])
        .await;

    let only_a: crate::storage::scanner::SeriesFilter =
        std::sync::Arc::new(|l: &LabelSet| l.get("host") == Some("a"));
    let (got, considered) = buf.scan_metrics_filtered("m", 0, 100, Some(&only_a)).await;
    let ts: Vec<i64> = got.iter().map(|p| p.timestamp_ns).collect();
    assert_eq!(ts, vec![1, 3, 5]);
    assert_eq!(considered, 6);

    // Window applies on top.
    let (got, _) = buf.scan_metrics_filtered("m", 2, 4, Some(&only_a)).await;
    assert_eq!(got.len(), 1);

    // No series accepted: nothing is returned or read.
    let none: crate::storage::scanner::SeriesFilter = std::sync::Arc::new(|_: &LabelSet| false);
    assert_eq!(
        buf.scan_metrics_filtered("m", 0, 100, Some(&none)).await,
        (Vec::new(), 0)
    );
    // No filter returns everything in the window.
    assert_eq!(
        buf.scan_metrics_filtered("m", 0, 100, None).await.0.len(),
        6
    );
    assert!(buf
        .scan_metrics_filtered("absent", 0, 100, None)
        .await
        .0
        .is_empty());
}

fn test_span(id: u8, start: i64, end: i64) -> Span {
    Span {
        trace_id: [id; 16],
        span_id: [id; 8],
        trace_state: String::new(),
        parent_span_id: [0; 8],
        name: format!("op-{id}"),
        kind: 2,
        start_time_ns: start,
        end_time_ns: end,
        attributes: Default::default(),
        events: Vec::new(),
        links: Vec::new(),
        status: SpanStatus {
            code: 0,
            message: String::new(),
        },
        flags: 0,
    }
}

#[tokio::test]
async fn spans_queryable_immediately_after_push() {
    let buf = MemoryBuffer::new();
    buf.push_spans(&[test_span(1, 1_000, 2_000), test_span(2, 10_000, 12_000)])
        .await;
    let hits = buf.scan_spans(0, 5_000).await;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].name, "op-1");
}

#[tokio::test]
async fn span_overlap_matches_interval_not_point() {
    // A span [100..200] overlaps a query [150..1000] even though its start
    // precedes the window — interval overlap, not point containment.
    let buf = MemoryBuffer::new();
    buf.push_spans(&[test_span(1, 100, 200)]).await;
    assert_eq!(buf.scan_spans(150, 1_000).await.len(), 1);
    assert_eq!(buf.scan_spans(201, 1_000).await.len(), 0);
}

#[tokio::test]
async fn scan_logs_top_orders_bounds_and_counts_every_match() {
    let buf = MemoryBuffer::new();
    let log = |ts: i64, body: &str| {
        LogRecord::new(
            ts,
            ts,
            9,
            "INFO".into(),
            body.into(),
            Default::default(),
            Default::default(),
            [0; 16],
            [0; 8],
            0,
            String::new(),
            String::new(),
        )
    };
    buf.push_logs(&[
        log(10, "a"),
        log(30, "b"),
        log(20, "c"),
        log(30, "d"),
        log(30, "skip"),
        log(99, "out of window"),
    ])
    .await;

    for (newest, want, expected) in [
        (true, 3, vec!["b", "d", "c"]),
        (false, 2, vec!["a", "c"]),
        (true, 0, vec![]),
        (true, 10, vec!["b", "d", "c", "a"]),
    ] {
        let mut seen = Vec::new();
        let rows = buf
            .scan_logs_top(
                0,
                50,
                want,
                newest,
                |l| l.body != "skip",
                |ts| seen.push(ts),
            )
            .await;
        let bodies: Vec<&str> = rows.iter().map(|l| l.body.as_str()).collect();
        assert_eq!(bodies, expected, "newest={newest} want={want}");
        assert_eq!(seen, vec![10, 30, 20, 30], "newest={newest} want={want}");
    }
}

#[tokio::test]
async fn scan_newest_spans_skips_known_and_repeated_ids() {
    let buf = MemoryBuffer::new();
    buf.push_spans(&[
        test_span(1, 100, 101),
        test_span(2, 300, 301),
        test_span(2, 300, 301),
        test_span(3, 200, 201),
        test_span(4, 400, 401),
    ])
    .await;
    let on_disk = test_span(4, 400, 401);
    let mut seen: SeenSpans = [(on_disk.trace_id, on_disk.span_id)].into_iter().collect();

    let (spans, matched) = buf
        .scan_newest_spans(0, 1_000, 2, &mut seen, |_| true)
        .await;

    let names: Vec<&str> = spans.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["op-2", "op-3"]);
    assert_eq!(matched, 3);
    assert_eq!(seen.len(), 4);
}

#[tokio::test]
async fn take_spans_empties_buffer() {
    let buf = MemoryBuffer::new();
    buf.push_spans(&[test_span(1, 1_000, 2_000)]).await;
    let drained = buf.take_spans().await;
    assert_eq!(drained.len(), 1);
    assert_eq!(buf.scan_spans(0, i64::MAX).await.len(), 0);
}

#[tokio::test]
async fn stats_counts_all_signals() {
    let buf = MemoryBuffer::new();
    buf.push_spans(&[test_span(1, 1, 2)]).await;
    let (m, l, s) = buf.stats().await;
    assert_eq!((m, l, s), (0, 0, 1));
}

fn test_dp(ts: i64, user: &str) -> DataPoint {
    DataPoint::new(
        ts + 1,
        crate::models::metrics::MetricValue::Double(1.0),
        crate::models::labels::LabelSet::try_from_iter(vec![("user_id", user)]).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn recent_label_values_is_bounded_and_fresh() {
    // High-cardinality: 30 distinct users, buffer must stop at limit.
    let buf = MemoryBuffer::new();
    let dps: Vec<_> = (0..30)
        .map(|i| test_dp(i * 1000, &format!("user-{i:03}")))
        .collect();
    buf.push_metrics("user_sessions_active_0", &dps).await;

    let top = buf.recent_label_values("user_id", None, 10).await;
    assert_eq!(top.len(), 10);
    // Points append chronologically → newest (user-029) comes first.
    assert_eq!(top[0], "user-029");
    // All distinct.
    let set: std::collections::HashSet<_> = top.iter().cloned().collect();
    assert_eq!(set.len(), top.len());
}

#[tokio::test]
async fn recent_label_values_prefix_filter() {
    let buf = MemoryBuffer::new();
    let dps: Vec<_> = (0..30)
        .map(|i| test_dp(i * 1000, &format!("user-{i:03}")))
        .collect();
    buf.push_metrics("m", &dps).await;
    // Only values starting with the typed prefix come back — the
    // builder narrows high-cardinality labels as the user types.
    let hits = buf
        .recent_label_values("user_id", Some("user-02"), 10)
        .await;
    assert!(!hits.is_empty());
    assert!(hits.iter().all(|v| v.starts_with("user-02")));
    // Zero-length result for a prefix that matches nothing.
    assert!(buf
        .recent_label_values("user_id", Some("zzz"), 10)
        .await
        .is_empty());
    // Missing label → empty, not an error.
    assert!(buf.recent_label_values("nope", None, 10).await.is_empty());
}

fn pt(ts: i64) -> DataPoint {
    DataPoint::new(
        ts,
        crate::models::metrics::MetricValue::Double(ts as f64),
        crate::models::labels::LabelSet::default(),
    )
    .unwrap()
}

async fn stamps(buf: &MemoryBuffer, name: &str) -> Vec<i64> {
    buf.scan_metrics(name, 0, i64::MAX)
        .await
        .iter()
        .map(|p| p.timestamp_ns)
        .collect()
}

/// Dropping a sealed epoch removes exactly the points that were in the
/// flushed writer; points buffered afterwards (a later epoch) survive.
#[tokio::test]
async fn drop_sealed_keeps_points_from_later_epochs() {
    let buf = MemoryBuffer::new();
    buf.push_metrics_tagged("m", &[pt(1), pt(2)], 0, 1).await;
    buf.push_metrics_tagged("m", &[pt(3)], 0, 1).await;
    // The flush sealed epoch 1; these arrive during its encode.
    buf.push_metrics_tagged("m", &[pt(4), pt(5)], 0, 2).await;

    buf.drop_epoch_metrics(&[(0, 1)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![4, 5]);

    // The next flush seals epoch 2 and empties the metric.
    buf.drop_epoch_metrics(&[(0, 2)]).await;
    assert!(stamps(&buf, "m").await.is_empty());
    assert!(buf.metric_names().await.is_empty());
    assert_eq!(buf.stats().await.0, 0);
}

/// An exact-epoch drop takes one epoch out of the middle and leaves both the
/// older epoch (a flush still encoding) and the newer one in place.
#[tokio::test]
async fn drop_epoch_removes_only_that_epoch() {
    let buf = MemoryBuffer::new();
    buf.push_metrics_tagged("m", &[pt(1), pt(2)], 0, 1).await;
    buf.push_metrics_tagged("m", &[pt(3), pt(4)], 0, 2).await;
    buf.push_metrics_tagged("m", &[pt(5)], 0, 3).await;

    buf.drop_epoch_metrics(&[(0, 2)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![1, 2, 5]);
    assert_eq!(buf.stats().await.0, 3, "usage follows the removed points");

    // Marks stayed consistent: dropping epoch 1 now takes exactly 1, 2.
    buf.drop_epoch_metrics(&[(0, 1)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![5]);

    // Another shard's epoch of the same number is not touched.
    buf.push_metrics_tagged("n", &[pt(7)], 1, 3).await;
    buf.drop_epoch_metrics(&[(0, 3)]).await;
    assert_eq!(stamps(&buf, "n").await, vec![7]);
    assert!(stamps(&buf, "m").await.is_empty());
}

/// Shards are independent: sealing one shard's epoch leaves another's alone,
/// and a shard that was not sealed (0) is never touched.
#[tokio::test]
async fn drop_sealed_is_per_shard() {
    let buf = MemoryBuffer::new();
    buf.push_metrics_tagged("a", &[pt(1)], 0, 1).await;
    buf.push_metrics_tagged("b", &[pt(2)], 1, 1).await;
    buf.push_metrics_tagged("b", &[pt(3)], 1, 2).await;

    buf.drop_epoch_metrics(&[(0, 1)]).await;
    assert!(stamps(&buf, "a").await.is_empty());
    assert_eq!(stamps(&buf, "b").await, vec![2, 3]);

    buf.drop_epoch_metrics(&[(1, 1)]).await;
    assert_eq!(stamps(&buf, "b").await, vec![3]);
}

/// Points pushed without epoch tracking are only removed by a full drain.
#[tokio::test]
async fn untracked_points_ignore_sealed_epochs() {
    let buf = MemoryBuffer::new();
    buf.push_metrics("m", &[pt(1)]).await;
    buf.drop_epoch_metrics(&[(0, 0), (1, 0)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![1]);
    buf.drain_offloaded(SignalType::Metrics).await;
    assert!(stamps(&buf, "m").await.is_empty());
}

#[tokio::test]
async fn drop_oldest_bounds_metric_points_and_counts_drops() {
    let buf = MemoryBuffer::with_limits(3, 0, BufferOverflowPolicy::DropOldest);
    buf.push_metrics("m", &[pt(1), pt(2), pt(3), pt(4), pt(5), pt(6)])
        .await;
    assert_eq!(stamps(&buf, "m").await, vec![4, 5, 6]);
    let text = buf.render_metrics();
    assert!(
        text.contains("parqtel_buffer_dropped_total{signal=\"metrics\",reason=\"drop_oldest\"} 3")
    );
    assert!(text.contains("parqtel_buffer_points{signal=\"metrics\"} 3"));
}

#[tokio::test]
async fn reject_new_keeps_existing_rows_and_counts_rejection() {
    let buf = MemoryBuffer::with_limits(2, 0, BufferOverflowPolicy::RejectNew);
    buf.push_metrics("m", &[pt(1), pt(2)]).await;
    buf.push_metrics("m", &[pt(3)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![1, 2]);
    let text = buf.render_metrics();
    assert!(
        text.contains("parqtel_buffer_dropped_total{signal=\"metrics\",reason=\"reject_new\"} 1")
    );
}

fn test_log(ts: i64, body: &str) -> LogRecord {
    LogRecord::new(
        ts,
        ts + 1,
        9,
        "INFO".into(),
        body.into(),
        Default::default(),
        Default::default(),
        [0; 16],
        [0; 8],
        0,
        "scope".into(),
        "1.0".into(),
    )
}

#[tokio::test]
async fn bounded_log_and_span_buffers_drop_oldest() {
    let buf = MemoryBuffer::with_limits(2, 0, BufferOverflowPolicy::DropOldest);
    buf.push_logs(&[test_log(1, "a"), test_log(2, "b"), test_log(3, "c")])
        .await;
    let logs = buf.scan_logs(0, i64::MAX).await;
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[1].body, "c");

    let span_buf = MemoryBuffer::with_limits(2, 0, BufferOverflowPolicy::DropOldest);
    span_buf
        .push_spans(&[test_span(1, 1, 2), test_span(2, 3, 4), test_span(3, 5, 6)])
        .await;
    let (m, l, s) = span_buf.stats().await;
    assert_eq!((m, l, s), (0, 0, 2));
    assert!(span_buf
        .render_metrics()
        .contains("reason=\"drop_oldest\"} 1"));
}

#[tokio::test]
async fn draining_the_buffer_clears_usage_counters() {
    let buf = MemoryBuffer::with_limits(10, 0, BufferOverflowPolicy::DropOldest);
    buf.push_metrics("m", &[pt(1), pt(2), pt(3)]).await;
    buf.push_logs(&[test_log(1, "a")]).await;
    buf.push_spans(&[test_span(1, 1, 2)]).await;
    let _ = buf.take_metrics().await;
    let _ = buf.take_logs().await;
    let _ = buf.take_spans().await;
    let text = buf.render_metrics();
    assert!(text.contains("parqtel_buffer_points{signal=\"metrics\"} 0"));
    assert!(text.contains("parqtel_buffer_points{signal=\"logs\"} 0"));
    assert!(text.contains("parqtel_buffer_points{signal=\"traces\"} 0"));
    assert!(text.contains("parqtel_buffer_bytes 0"));
}

/// The sharded map keeps every whole-buffer view consistent.
#[tokio::test]
async fn whole_buffer_views_span_all_map_shards() {
    let buf = MemoryBuffer::new();
    for i in 0..64 {
        buf.push_metrics(&format!("metric_{i}"), &[test_dp(i + 1, &format!("u{i}"))])
            .await;
    }
    let mut names = buf.metric_names().await;
    names.sort();
    assert_eq!(names.len(), 64);
    assert_eq!(buf.stats().await.0, 64);
    assert_eq!(buf.label_names().await, vec!["user_id".to_string()]);
    assert_eq!(buf.label_values("user_id").await.len(), 64);
    assert_eq!(buf.take_metrics().await.len(), 64);
    assert_eq!(buf.stats().await.0, 0);
}

/// Evict part of block A, accept block B, then retire A. Retiring "the oldest
/// n rows" would take B's rows; retiring A's sequences must leave B whole.
#[tokio::test]
async fn retiring_a_block_after_partial_eviction_keeps_the_next_blocks_rows() {
    let buf = MemoryBuffer::with_limits(4, 0, BufferOverflowPolicy::DropOldest);
    let a = buf
        .push_logs(&[test_log(1, "a1"), test_log(2, "a2"), test_log(3, "a3")])
        .await
        .unwrap();
    // B takes the buffer to 6 rows against a cap of 4: A's two oldest go.
    let b = buf
        .push_logs(&[test_log(4, "b1"), test_log(5, "b2"), test_log(6, "b3")])
        .await
        .unwrap();
    let live: Vec<_> = buf
        .scan_logs(0, i64::MAX)
        .await
        .into_iter()
        .map(|l| l.body)
        .collect();
    assert_eq!(live, vec!["a3", "b1", "b2", "b3"]);
    assert_eq!(a, (0, 3));
    assert_eq!(b, (3, 6));

    buf.drop_flushed_logs(a.0, a.1).await;
    let live: Vec<_> = buf
        .scan_logs(0, i64::MAX)
        .await
        .into_iter()
        .map(|l| l.body)
        .collect();
    assert_eq!(live, vec!["b1", "b2", "b3"], "only A's surviving row left");
    let (_, logs, _) = buf.stats().await;
    assert_eq!(logs, 3);
}

/// Equal timestamps and late arrivals are valid rows: identity is the
/// sequence, never the timestamp.
#[tokio::test]
async fn equal_and_late_timestamps_retire_by_sequence() {
    let buf = MemoryBuffer::new();
    let a = buf
        .push_spans(&[test_span(1, 100, 200), test_span(2, 100, 200)])
        .await
        .unwrap();
    // B is older than A by timestamp, and one row ties with A.
    let b = buf
        .push_spans(&[test_span(3, 50, 60), test_span(4, 100, 200)])
        .await
        .unwrap();
    buf.drop_flushed_spans(a.0, a.1).await;
    let ids: Vec<u8> = buf
        .scan_spans(0, i64::MAX)
        .await
        .into_iter()
        .map(|s| s.span_id[0])
        .collect();
    assert_eq!(ids, vec![3, 4]);
    // Retiring a range twice, or a range that is already gone, is harmless.
    buf.drop_flushed_spans(a.0, a.1).await;
    assert_eq!(buf.stats().await.2, 2);
    buf.drop_flushed_spans(b.0, b.1).await;
    assert_eq!(buf.stats().await.2, 0);
}

/// `RejectNew` at the cap buffers nothing and reports it, so a writer never
/// claims sequences for rows the buffer refused.
#[tokio::test]
async fn a_rejected_batch_gets_no_sequence() {
    let buf = MemoryBuffer::with_limits(2, 0, BufferOverflowPolicy::RejectNew);
    assert!(buf
        .push_logs(&[test_log(1, "a"), test_log(2, "b")])
        .await
        .is_some());
    assert!(buf.push_logs(&[test_log(3, "c")]).await.is_none());
    buf.drop_flushed_logs(0, 2).await;
    assert_eq!(buf.stats().await.1, 0);
    assert!(buf.push_logs(&[test_log(4, "d")]).await.is_some());
}

/// Many head evictions move the deque's start around its storage. Order, the
/// retire-by-sequence of a block that is partly evicted, and a full drain must
/// all still see the rows oldest first.
#[tokio::test]
async fn head_eviction_keeps_order_through_wraparound_and_retirement() {
    let buf = MemoryBuffer::with_limits(5, 0, BufferOverflowPolicy::DropOldest);
    let mut ranges = Vec::new();
    for i in 0..40i64 {
        ranges.push(
            buf.push_logs(&[test_log(i, &format!("r{i}")), test_log(i, &format!("s{i}"))])
                .await
                .unwrap(),
        );
    }
    let bodies = |rows: Vec<LogRecord>| rows.into_iter().map(|l| l.body).collect::<Vec<_>>();
    // Five rows survive: s37 is the newest pair's second row, so the oldest is r37... check exact set.
    let live = bodies(buf.scan_logs(0, i64::MAX).await);
    assert_eq!(live, ["s37", "r38", "s38", "r39", "s39"]);

    // The block holding pair 38 and pair 20 (long evicted): only pair 38's rows go.
    buf.drop_flushed_logs(ranges[38].0, ranges[38].1).await;
    buf.drop_flushed_logs(ranges[20].0, ranges[20].1).await;
    let live = bodies(buf.scan_logs(0, i64::MAX).await);
    assert_eq!(live, ["s37", "r39", "s39"]);
    assert_eq!(buf.stats().await.1, 3);

    // A later push lands behind the survivors and a full drain returns all in order.
    buf.push_logs(&[test_log(40, "r40")]).await.unwrap();
    let drained = bodies(buf.take_logs().await);
    assert_eq!(drained, ["s37", "r39", "s39", "r40"]);
    assert_eq!(buf.stats().await.1, 0);
}

/// Bounded scans return every match up to `max` and refuse one past it.
#[tokio::test]
async fn bounded_scans_refuse_more_than_max() {
    use crate::models::metrics::{DataPoint, MetricValue};
    let buf = MemoryBuffer::new();
    buf.push_logs(&[test_log(10, "a"), test_log(20, "b"), test_log(30, "c")])
        .await;
    buf.push_spans(&[
        test_span(1, 10, 11),
        test_span(2, 20, 21),
        test_span(3, 30, 31),
        test_span(4, 5, 60),
    ])
    .await;
    let labels = LabelSet::try_from_iter(vec![("host", "a")]).unwrap();
    let points: Vec<DataPoint> = [10, 20, 30]
        .into_iter()
        .map(|ts| DataPoint::new(ts, MetricValue::Double(1.0), labels.clone()).unwrap())
        .collect();
    buf.push_metrics("m", &points).await;

    assert_eq!(
        buf.scan_logs_bounded(0, 100, 3, |_| true)
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(buf.scan_logs_bounded(0, 100, 2, |_| true).await.is_none());
    // Four spans start in range, so a bound of three refuses and four is served.
    assert!(buf.scan_spans_started_bounded(0, 100, 3).await.is_none());
    assert_eq!(
        buf.scan_spans_started_bounded(0, 100, 4)
            .await
            .unwrap()
            .len(),
        4
    );
    // A span that started before the window is not returned.
    let started: Vec<_> = buf
        .scan_spans_started_bounded(6, 100, 10)
        .await
        .unwrap()
        .iter()
        .map(|s| s.trace_id[0])
        .collect();
    assert_eq!(started, vec![1, 2, 3]);
    assert_eq!(
        buf.scan_metrics_bounded("m", 0, 100, 3)
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(buf.scan_metrics_bounded("m", 0, 100, 2).await.is_none());
}

/// A writer's flushed rows stay for readers that have not seen the block, and
/// are left out for those that have.
#[tokio::test(start_paused = true)]
async fn flushed_rows_linger_for_readers_without_the_block() {
    let linger = std::time::Duration::from_secs(15);
    let buf = MemoryBuffer::new().with_linger(linger);
    buf.push_metrics_tagged("m", &[pt(1)], 0, 1).await;
    buf.hide_flushed_metrics(&[(0, 1)], "b.parquet".into());
    buf.drop_epoch_metrics(&[(0, 1)]).await;

    let none = Default::default();
    let listed = ["b.parquet".to_string()].into();
    assert_eq!(buf.scan_metrics_outside("m", 0, 10, &none).await.len(), 1);
    assert!(buf
        .scan_metrics_outside("m", 0, 10, &listed)
        .await
        .is_empty());
    tokio::time::sleep(linger * 2).await;
    assert!(buf.scan_metrics_outside("m", 0, 10, &none).await.is_empty());
    assert_eq!(buf.stats().await.0, 0);
}

/// Evicting part of a run keeps its mark, so the rest still leaves with its
/// block.
#[tokio::test]
async fn a_partly_evicted_run_is_still_dropped_with_its_block() {
    let buf = MemoryBuffer::with_limits(3, 0, BufferOverflowPolicy::DropOldest);
    buf.push_metrics_tagged("m", &[pt(1), pt(2), pt(3)], 0, 1)
        .await;
    buf.push_metrics_tagged("m", &[pt(4)], 0, 2).await;
    assert_eq!(stamps(&buf, "m").await, vec![2, 3, 4]);

    buf.drop_epoch_metrics(&[(0, 1)]).await;
    assert_eq!(stamps(&buf, "m").await, vec![4]);
}

/// Rows the bounds keep out are remembered with the time they covered, and any
/// read of that window says it is short until their block has had time to publish.
#[tokio::test]
async fn lost_rows_are_remembered_by_time_range() {
    use crate::storage::scanner::{cancel_on_drop, incomplete_reasons};
    let minute = std::time::Duration::from_secs(60);
    for policy in [
        crate::config::BufferOverflowPolicy::DropOldest,
        crate::config::BufferOverflowPolicy::RejectNew,
    ] {
        let buffer = MemoryBuffer::with_limits(2, 0, policy).with_flush_periods([
            minute,
            std::time::Duration::ZERO,
            minute,
        ]);
        let point = |timestamp_ns| DataPoint {
            timestamp_ns,
            value: crate::models::metrics::MetricValue::Double(1.0),
            labels: Default::default(),
        };
        let warned = |from, to| {
            let buffer = buffer.clone();
            cancel_on_drop(async move {
                buffer.scan_metrics("m", from, to).await;
                !incomplete_reasons().is_empty()
            })
        };
        buffer.push_metrics("m", &[point(100), point(200)]).await;
        assert!(!warned(0, 1_000).await, "{policy:?}");
        buffer.push_metrics("m", &[point(300)]).await;
        assert!(warned(0, 1_000).await, "{policy:?}");
        assert!(!warned(400, 1_000).await, "{policy:?}");
        // A signal with no flush period never reports.
        assert!(!buffer.lost_rows(SignalType::Logs, None, 0, 1_000));
        // Losing `m` says nothing about another metric.
        assert!(!buffer.lost_rows(SignalType::Metrics, Some("other"), 0, 1_000));
    }
}

/// A churn of refused metric names is remembered in bounded space, and the names
/// past the bound still report their loss.
#[tokio::test]
async fn lost_metric_names_are_bounded_and_expire() {
    let policy = crate::config::BufferOverflowPolicy::RejectNew;
    let within = std::time::Duration::from_millis(200);
    let buffer = MemoryBuffer::with_limits(1, 0, policy).with_flush_periods([within; 3]);
    let point = DataPoint {
        timestamp_ns: 100,
        value: crate::models::metrics::MetricValue::Double(1.0),
        labels: Default::default(),
    };
    let refuse = |name: String| {
        let (buffer, points) = (buffer.clone(), [point.clone(), point.clone()]);
        async move { buffer.push_metrics(&name, &points).await }
    };
    for i in 0..MAX_LOST_NAMES + 100 {
        refuse(format!("m{i}")).await;
    }
    assert_eq!(buffer.lost.lock().unwrap()[0].named.len(), MAX_LOST_NAMES);
    let lost = |name| buffer.lost_rows(SignalType::Metrics, Some(name), 0, 1_000);
    assert!(lost("m0") && lost("m1100"));
    tokio::time::sleep(within * 2).await;
    refuse("later".to_string()).await;
    assert_eq!(buffer.lost.lock().unwrap()[0].named.len(), 1);
    assert!(lost("later") && !lost("m0") && !lost("m1100"));
}
