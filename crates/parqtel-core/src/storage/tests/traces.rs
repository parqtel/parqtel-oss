//! Trace scans and trace-ID predicate pushdown.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::storage::SpanColumns;
use crate::storage::{SpanParts, SpanScan};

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
        services: None,
        log_counts: None,
        source_crc: None,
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

fn has_trace_id_bloom(path: &std::path::Path) -> bool {
    let reader =
        parquet::file::serialized_reader::SerializedFileReader::new(fs::File::open(path).unwrap())
            .unwrap();
    let meta = parquet::file::reader::FileReader::metadata(&reader);
    let schema = meta.file_metadata().schema_descr();
    let col = schema
        .columns()
        .iter()
        .position(|c| c.name() == "trace_id")
        .unwrap();
    meta.row_group(0)
        .column(col)
        .bloom_filter_offset()
        .is_some()
}

/// Span blocks carry a trace_id bloom filter; log blocks, which also have a
/// trace_id column, do not.
#[test]
fn only_span_blocks_get_a_trace_id_bloom_filter() {
    let dir = tempdir().unwrap();

    let span_path = dir.path().join("spans.parquet");
    let spans: Vec<_> = (0..10).map(|i| test_span(i + 1)).collect();
    let batch = StorageModel::traces_to_chunk(&spans).unwrap();
    crate::storage::write_block_file(&span_path, batch, "uncompressed", None, 100, None, None)
        .unwrap();
    assert!(has_trace_id_bloom(&span_path));

    let log_path = dir.path().join("logs.parquet");
    let logs = vec![LogRecord::new(
        1,
        1,
        9,
        "X".into(),
        "hello".into(),
        LabelSet::default(),
        LabelSet::default(),
        [7u8; 16],
        [0u8; 8],
        0,
        "".into(),
        "".into(),
    )];
    let batch = StorageModel::logs_to_chunk(&logs).unwrap();
    crate::storage::write_block_file(&log_path, batch, "uncompressed", None, 100, None, None)
        .unwrap();
    assert!(!has_trace_id_bloom(&log_path));
}

/// Pruning by the bloom filter must return every span of the trace, across many
/// row groups, and nothing else.
#[tokio::test]
async fn trace_id_lookup_over_many_row_groups_returns_every_span() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("spans.parquet");
    let target_id = [0x42; 16];
    let mut spans: Vec<_> = (0..500)
        .map(|i| {
            let mut s = test_span(i + 1);
            // Alternate ids below and above the 0x42 target (and the 0x60 probe
            // below) so every full row group's min/max brackets both. Only the
            // bloom filter can then rule them out.
            let base = if i % 2 == 0 { 0x10 } else { 0x80 };
            s.trace_id = [base + (i % 20) as u8; 16];
            s
        })
        .collect();
    for start in [1_000, 2_000, 3_000] {
        let mut s = test_span(start);
        s.trace_id = target_id;
        spans.push(s);
    }
    let batch = StorageModel::traces_to_chunk(&spans).unwrap();
    // Small row groups so the bloom filter has groups to skip.
    crate::storage::write_block_file(&path, batch, "uncompressed", None, 50, None, None).unwrap();

    let meta = BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: 4_000,
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    };
    // 503 spans in groups of 50 is 11 groups; the three target spans are the
    // last rows, all in group 10, so pruning must leave far fewer than 11.
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&meta.path).unwrap(),
    )
    .unwrap();
    let all: Vec<usize> = (0..reader.metadata().num_row_groups()).collect();
    let kept = crate::storage::scanner::row_groups_matching_trace_id(
        &reader, &all, "trace_id", &target_id,
    );
    assert!(all.len() >= 10, "fixture should span many row groups");
    assert!(
        kept.contains(&10) && kept.len() <= 2,
        "bloom pruning kept {kept:?} of {} row groups",
        all.len()
    );
    // 0x60 sits inside every filler group's min/max range, so statistics keep
    // them all and only the bloom filter can drop them.
    let inside = crate::storage::scanner::row_groups_matching_trace_id(
        &reader,
        &all,
        "trace_id",
        &[0x60; 16],
    );
    assert!(
        inside.len() <= 1,
        "bloom filter kept {inside:?} of {} groups for an absent id",
        all.len()
    );

    let found =
        Scanner::scan_traces_filtered(vec![meta.clone()], 0, i64::MAX, 1000, Some(target_id))
            .await
            .unwrap();
    assert_eq!(found.len(), 3);
    assert!(found.iter().all(|s| s.trace_id == target_id));

    let absent = Scanner::scan_traces_filtered(vec![meta], 0, i64::MAX, 1000, Some([0x60; 16]))
        .await
        .unwrap();
    assert!(
        absent.is_empty(),
        "got {} spans, first trace_id {:?}",
        absent.len(),
        absent.first().map(|s| s.trace_id)
    );
}

/// A set of ids keeps a row group when any id may be in it and drops it only when
/// every id is absent, and a search over the set returns every span of every id
/// in it and nothing else.
#[tokio::test]
async fn trace_id_set_pruning_keeps_a_group_if_any_id_may_be_in_it() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("spans-set.parquet");
    let (first, second) = ([0x42; 16], [0x43; 16]);
    let mut spans: Vec<_> = (0..500)
        .map(|i| {
            let mut s = test_span(i + 1);
            // Filler ids bracket 0x42 and 0x43 in every group's min/max, so only
            // the bloom filter can drop a group.
            let base = if i % 2 == 0 { 0x10 } else { 0x80 };
            s.trace_id = [base + (i % 20) as u8; 16];
            s
        })
        .collect();
    // `first` is in the last group, `second` in the one before it.
    for start in [1_000, 2_000] {
        let mut s = test_span(start);
        s.trace_id = second;
        spans.insert(spans.len() - 60, s);
    }
    for start in [3_000, 4_000, 5_000] {
        let mut s = test_span(start);
        s.trace_id = first;
        spans.push(s);
    }
    let batch = StorageModel::traces_to_chunk(&spans).unwrap();
    crate::storage::write_block_file(&path, batch, "uncompressed", None, 50, None, None).unwrap();
    let meta = BlockMetadata {
        path,
        start_timestamp_ns: 1,
        end_timestamp_ns: 6_000,
        row_count: spans.len(),
        size_bytes: 0,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    };

    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&meta.path).unwrap(),
    )
    .unwrap();
    let all: Vec<usize> = (0..reader.metadata().num_row_groups()).collect();
    let prune = |ids: &[[u8; 16]]| {
        crate::storage::scanner::row_groups_matching_trace_ids(&reader, &all, "trace_id", ids)
    };
    let for_first = prune(&[first]);
    let for_second = prune(&[second]);
    let for_both = prune(&[first, second]);
    let for_neither = prune(&[[0x60; 16], [0x61; 16]]);
    assert!(for_both.len() <= for_first.len() + for_second.len());
    for group in for_first.iter().chain(&for_second) {
        assert!(for_both.contains(group), "the union keeps group {group}");
    }
    assert!(
        for_both.len() < all.len(),
        "the set pruned nothing: kept {for_both:?} of {}",
        all.len()
    );
    assert!(
        for_neither.len() <= 1,
        "absent ids kept {for_neither:?} of {} groups",
        all.len()
    );

    let keep = std::sync::Arc::new(|_: &Span| true);
    let found = Scanner::search_traces_in(
        vec![meta.clone()],
        SpanScan {
            start_ns: 0,
            end_ns: i64::MAX,
            limit: 1_000,
            signal: SpanParts {
                trace_ids: Some(vec![first, second]),
                examine_cap: 1_000_000,
                residual: Some(SpanColumns::Attributes),
                requested: None,
                keep: keep.clone(),
            },
        },
    )
    .await
    .unwrap();
    assert!(found.complete);
    assert_eq!(found.spans.len(), 5, "every span of both traces");
    assert!(found
        .spans
        .iter()
        .all(|s| s.trace_id == first || s.trace_id == second));
    // The scan decoded the pruned groups, not the whole block.
    assert!(
        found.examined < spans.len(),
        "examined {} of {} spans",
        found.examined,
        spans.len()
    );

    let none = Scanner::search_traces_in(
        vec![meta],
        SpanScan {
            start_ns: 0,
            end_ns: i64::MAX,
            limit: 1_000,
            signal: SpanParts {
                trace_ids: Some(vec![[0x60; 16]]),
                examine_cap: 1_000_000,
                residual: Some(SpanColumns::Attributes),
                requested: None,
                keep,
            },
        },
    )
    .await
    .unwrap();
    assert!(none.spans.is_empty());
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
        services: None,
        log_counts: None,
        source_crc: None,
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
        services: None,
        log_counts: None,
        source_crc: None,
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

/// With `want` matches in hand, blocks that cannot hold anything newer are not
/// decoded: twenty blocks, a limit of ten and a predicate that always matches
/// decode one block's worth, not all twenty.
#[tokio::test]
async fn trace_search_stops_once_want_matches_are_newer_than_the_rest() {
    let dir = tempdir().unwrap();
    let blocks: Vec<_> = (0..20)
        .map(|b| {
            trace_block(
                dir.path(),
                &format!("b{b}.parquet"),
                (b * 100 + 1)..=(b * 100 + 50),
            )
        })
        .collect();
    let keep = std::sync::Arc::new(|_: &Span| true);

    let res = Scanner::search_traces(blocks, 0, i64::MAX, None, 10, 1_000_000, keep)
        .await
        .unwrap();
    assert_eq!(res.spans.len(), 10);
    assert_eq!(
        res.spans[0].start_time_ns, 1_950,
        "the newest block's newest span"
    );
    assert!(res.complete, "skipped blocks could not hold a newer match");
    assert_eq!(res.examined, 50, "only the newest block was decoded");
}

/// A block's recorded end time is the end of its last-starting span, not its
/// newest start. A long-running span in an older block can end later than a newer
/// block's spans; ordering and skipping must follow the rows' own start times.
#[tokio::test]
async fn trace_search_orders_blocks_by_start_not_by_recorded_end() {
    let dir = tempdir().unwrap();
    // `old`: starts 1..=10, but its metadata claims it ends far later.
    let mut old = trace_block(dir.path(), "old.parquet", 1..=10);
    old.end_timestamp_ns = 1_000_000;
    // `new`: starts 100..=110.
    let new = trace_block(dir.path(), "new.parquet", 100..=110);
    let keep = std::sync::Arc::new(|_: &Span| true);

    let res = Scanner::search_traces(vec![old, new], 0, i64::MAX, None, 3, 1_000, keep)
        .await
        .unwrap();
    let starts: Vec<i64> = res.spans.iter().map(|s| s.start_time_ns).collect();
    assert_eq!(starts, vec![110, 109, 108]);
    assert!(res.complete);
    assert_eq!(
        res.examined, 11,
        "the older block was skipped on its rows' starts"
    );
}

/// A cap that exactly equals the rows in range reads all of them: complete.
#[tokio::test]
async fn trace_search_cap_equal_to_the_range_is_complete() {
    let dir = tempdir().unwrap();
    let blocks = vec![
        trace_block(dir.path(), "a.parquet", 1..=30),
        trace_block(dir.path(), "b.parquet", 31..=60),
    ];
    let keep = std::sync::Arc::new(|s: &Span| s.start_time_ns % 7 == 0);
    let exact = Scanner::search_traces(blocks.clone(), 0, i64::MAX, None, 1_000, 60, keep.clone())
        .await
        .unwrap();
    assert!(exact.complete, "60 rows, cap 60");
    assert_eq!(exact.examined, 60);
    assert_eq!(exact.matched, 8, "7, 14, ... 56");

    let one_short = Scanner::search_traces(blocks, 0, i64::MAX, None, 1_000, 59, keep)
        .await
        .unwrap();
    assert!(!one_short.complete, "one row was never decoded");
}

/// A block bigger than one decode chunk stops mid-block once its newest rows
/// already hold the answer: 10,000 spans, ten wanted, one 4,096-row chunk read.
#[tokio::test]
async fn trace_search_stops_inside_a_block_after_the_first_chunk() {
    let dir = tempdir().unwrap();
    let block = trace_block(dir.path(), "big.parquet", 1..=10_000);
    let keep = std::sync::Arc::new(|_: &Span| true);
    let res = Scanner::search_traces(vec![block], 0, i64::MAX, None, 10, 1_000_000, keep)
        .await
        .unwrap();
    assert_eq!(res.spans.len(), 10);
    assert_eq!(res.spans[0].start_time_ns, 10_000);
    assert!(res.complete);
    assert_eq!(res.examined, 4_096, "the second chunk was never decoded");
}

/// A block that cannot be read is not a block with no matches: the search says
/// it left something unread, and the readable blocks still answer.
#[tokio::test]
async fn trace_search_reports_an_unreadable_block_as_incomplete() {
    let dir = tempdir().unwrap();
    let ok = trace_block(dir.path(), "ok.parquet", 1..=10);
    let bad = trace_block(dir.path(), "bad.parquet", 11..=20);
    std::fs::write(&bad.path, b"this is not parquet").unwrap();
    let keep = std::sync::Arc::new(|_: &Span| true);
    let res = Scanner::search_traces(vec![ok, bad], 0, i64::MAX, None, 1_000, 1_000, keep)
        .await
        .unwrap();
    assert!(!res.complete, "one block could not be read");
    assert_eq!(res.matched, 10);
}

/// A 16 byte id with every byte mixed, so ids spread over the whole space and a
/// row group's min/max covers most of it.
fn hashed_id(n: u64) -> [u8; 16] {
    let mix = |mut x: u64| {
        x ^= x >> 33;
        x = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
        x ^= x >> 33;
        x = x.wrapping_mul(0xC4CE_B9FE_1A85_EC53);
        x ^ (x >> 33)
    };
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&mix(n).to_be_bytes());
    id[8..].copy_from_slice(&mix(n ^ 0xA5A5_A5A5_A5A5_A5A5).to_be_bytes());
    id
}

/// Not a regression test: a measurement for the Phase 2 exit. One block per hour
/// of retention, sorted like a compacted block, one trace id looked up over 1
/// day and over 7 days. Reports the row groups the id prunes to and the latency.
///
/// `cargo test -p parqtel-core --release --lib trace_by_id_over_retention -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement"]
#[allow(clippy::print_stdout)]
async fn trace_by_id_over_retention() {
    const SPANS_PER_BLOCK: usize = 100_000;
    const GROUP: usize = 10_000;
    const HOUR_NS: i64 = 3_600_000_000_000;
    const SERVICES: usize = 4;
    let dir = tempdir().unwrap();
    let hours = 7 * 24;
    let mut metas = Vec::new();
    // The wanted trace lives in the newest hour, so a 1 day and a 7 day window
    // both contain it and differ only in how many blocks they must rule out.
    // A hashed id inside the range of the others, so min/max statistics cannot
    // reject a row group on their own; `u64::MAX` is a trace number no span uses.
    let target = hashed_id(u64::MAX);
    for h in 0..hours {
        let base = h as i64 * HOUR_NS;
        let mut spans: Vec<Span> = (0..SPANS_PER_BLOCK)
            .map(|i| {
                let mut s = test_span(base + i as i64 * 1_000);
                // A fresh trace every ~5 spans, distinct across blocks.
                let t = (h * SPANS_PER_BLOCK + i) / 5;
                s.trace_id = hashed_id(t as u64);
                s.span_id = (i as u64).to_be_bytes();
                s.attributes = LabelSet::try_from_iter(vec![(
                    "service.name".to_string(),
                    format!("svc-{}", t % SERVICES),
                )])
                .unwrap();
                s
            })
            .collect();
        if h == hours - 1 {
            for s in spans.iter_mut().skip(40_000).take(5) {
                s.trace_id = target;
            }
        }
        // Compacted layout: service, trace id, start time.
        spans.sort_by(|a, b| {
            let svc = |s: &Span| s.attributes.get("service.name").map(|v| v.to_string());
            (svc(a), a.trace_id, a.start_time_ns).cmp(&(svc(b), b.trace_id, b.start_time_ns))
        });
        let path = dir.path().join(format!("t_l1_{h:04}.parquet"));
        let batch = StorageModel::traces_to_chunk(&spans).unwrap();
        crate::storage::write_block_file(&path, batch, "zstd", Some(3), GROUP, None, None).unwrap();
        metas.push(BlockMetadata {
            size_bytes: fs::metadata(&path).unwrap().len(),
            path,
            start_timestamp_ns: base,
            end_timestamp_ns: base + SPANS_PER_BLOCK as i64 * 1_000 + 1_000,
            row_count: SPANS_PER_BLOCK,
            metric_names: HashSet::new(),
            label_names: HashSet::new(),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Traces,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    let newest = metas.last().unwrap().end_timestamp_ns;
    // The query is always the newest 24 hours. Only how much older data is
    // retained changes between rows, which is the Phase 2 gate: latency flat as
    // retention grows.
    let query_start = newest - 24 * HOUR_NS;
    for retained_days in [1usize, 3, 7] {
        let retained_from = newest - retained_days as i64 * 24 * HOUR_NS;
        let mut index = crate::storage::BlockIndex::new(dir.path());
        for m in metas.iter().filter(|m| m.end_timestamp_ns >= retained_from) {
            index.add(m.clone());
        }
        let started = std::time::Instant::now();
        let blocks = index.query(query_start, i64::MAX, None);
        let index_us = started.elapsed().as_micros();
        // Row groups kept by the bloom and statistics, against all of them.
        let (mut kept, mut stats_only, mut total) = (0usize, 0usize, 0usize);
        for m in &blocks {
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                fs::File::open(&m.path).unwrap(),
            )
            .unwrap();
            let all: Vec<usize> = (0..reader.metadata().num_row_groups()).collect();
            total += all.len();
            kept += crate::storage::scanner::row_groups_matching_trace_id(
                &reader, &all, "trace_id", &target,
            )
            .len();
            let trace_col = reader
                .metadata()
                .file_metadata()
                .schema_descr()
                .columns()
                .iter()
                .position(|c| c.name() == "trace_id")
                .unwrap();
            for rg in &all {
                use parquet::file::statistics::Statistics;
                let in_range = match reader
                    .metadata()
                    .row_group(*rg)
                    .column(trace_col)
                    .statistics()
                {
                    Some(Statistics::FixedLenByteArray(s)) => match (s.min_opt(), s.max_opt()) {
                        (Some(min), Some(max)) => {
                            min.data() <= target.as_slice() && max.data() >= target.as_slice()
                        }
                        _ => true,
                    },
                    _ => true,
                };
                stats_only += usize::from(in_range);
            }
        }
        let started = std::time::Instant::now();
        let found = Scanner::scan_traces_filtered(
            blocks.clone(),
            query_start,
            i64::MAX,
            1000,
            Some(target),
        )
        .await
        .unwrap();
        assert_eq!(found.len(), 5, "the five spans of the target trace");
        println!(
            "retained_days={retained_days} retained_blocks={} queried_blocks={} \
             row_groups={total} stats_only={stats_only} kept={kept} index_us={index_us} scan_ms={}",
            index.blocks.len(),
            blocks.len(),
            started.elapsed().as_millis()
        );
    }
}

/// Judging a span on a few columns first finds the same spans, byte for byte,
/// as judging the whole span.
#[tokio::test]
async fn span_search_on_a_few_columns_matches_whole_spans() {
    let dir = tempdir().unwrap();
    let spans: Vec<Span> = (1..=6_000i64)
        .map(|i| {
            let mut span = test_span(i);
            span.name = if i % 7 == 0 { "rare" } else { "common" }.to_string();
            span.status.code = (i % 3) as i32;
            span.kind = (i % 6) as i32;
            span.attributes = LabelSet::try_from_iter([
                ("service.name", if i % 5 == 0 { "api" } else { "web" }),
                ("http.route", "/a"),
            ])
            .unwrap();
            span
        })
        .collect();
    let path = dir.path().join("p.parquet");
    write_traces_parquet(&path, &spans);
    let block = BlockMetadata {
        path,
        row_count: spans.len(),
        ..trace_block(dir.path(), "meta.parquet", 1..=6_000)
    };
    type Keep = fn(&Span) -> bool;
    let filters: [(SpanColumns, Keep); 4] = [
        (SpanColumns::Core, |s| {
            s.name == "rare" && s.status.code == 2
        }),
        (SpanColumns::Core, |s| s.kind == 2 && s.duration_ns() >= 0),
        (SpanColumns::Attributes, |s| {
            s.attributes.get("service.name") == Some("api")
        }),
        (SpanColumns::Core, |_| false),
    ];
    for (columns, keep) in filters {
        let mut found = Vec::new();
        for columns in [None, Some(columns)] {
            let search = Scanner::search_traces_in(
                vec![block.clone()],
                SpanScan {
                    start_ns: 0,
                    end_ns: i64::MAX,
                    limit: 10_000,
                    signal: SpanParts {
                        trace_ids: None,
                        examine_cap: 1_000_000,
                        residual: columns,
                        requested: None,
                        keep: std::sync::Arc::new(keep),
                    },
                },
            )
            .await
            .unwrap();
            assert_eq!(search.examined, spans.len());
            found.push((search.matched, search.spans));
        }
        assert_eq!(found[0], found[1], "{columns:?}");
    }
}
