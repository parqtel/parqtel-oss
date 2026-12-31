//! Tests for the `index` module.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::models::storage::SignalType;
use std::path::PathBuf;

fn meta(path: PathBuf, start: i64, end: i64, signal: SignalType) -> BlockMetadata {
    BlockMetadata {
        path,
        start_timestamp_ns: start,
        end_timestamp_ns: end,
        row_count: 1,
        size_bytes: 10,
        metric_names: HashSet::from(["m".into()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: signal,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

/// `add` must not touch the filesystem: that is the whole point of the
/// split. Persistence is the store's job.
#[test]
fn add_does_not_write_the_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    idx.add(meta(
        dir.path().join("a.parquet"),
        100,
        200,
        SignalType::Metrics,
    ));
    assert_eq!(idx.total_blocks(), 1);
    assert!(
        !dir.path().join("index.json").exists(),
        "add must not perform filesystem I/O"
    );
}

#[test]
fn serialize_load_round_trip_preserves_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    // Inserted out of order on purpose: `query` relies on the sorted
    // invariant, so the round trip must re-establish it.
    idx.add(meta(
        dir.path().join("c.parquet"),
        300,
        400,
        SignalType::Logs,
    ));
    idx.add(meta(
        dir.path().join("a.parquet"),
        100,
        200,
        SignalType::Metrics,
    ));
    idx.add(meta(
        dir.path().join("b.parquet"),
        200,
        300,
        SignalType::Traces,
    ));

    let payload = idx.serialize().unwrap();
    let mut restored = BlockIndex::new(dir.path());
    restored.load_serialized(&payload).unwrap();
    assert_eq!(restored.total_blocks(), 3);
    assert_eq!(restored.query(0, 1000, None).len(), 3);
    assert_eq!(
        restored.blocks[0].start_timestamp_ns, 100,
        "blocks must be sorted by start timestamp after a load"
    );
}

#[test]
fn blocks_by_signal_counts_each_signal() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    idx.add(meta(
        dir.path().join("a.parquet"),
        1,
        2,
        SignalType::Metrics,
    ));
    idx.add(meta(
        dir.path().join("b.parquet"),
        3,
        4,
        SignalType::Metrics,
    ));
    idx.add(meta(dir.path().join("c.parquet"), 5, 6, SignalType::Logs));
    let [metrics, logs, traces] = idx.blocks_by_signal();
    assert_eq!((metrics, logs, traces), (2, 1, 0));
}

/// `replace` must publish a compaction/retention change in one swap.
#[test]
fn replace_swaps_a_set_of_blocks_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    let p1 = dir.path().join("1.parquet");
    let p2 = dir.path().join("2.parquet");
    idx.add(meta(p1.clone(), 100, 200, SignalType::Metrics));
    idx.add(meta(p2.clone(), 300, 400, SignalType::Metrics));

    let merged = meta(dir.path().join("m.parquet"), 100, 400, SignalType::Metrics);
    idx.replace(&[p1.clone(), p2.clone()], Some(merged));

    assert_eq!(idx.total_blocks(), 1);
    assert!(!idx.blocks[0].path.exists(), "source paths must be gone");
    assert!(idx.blocks[0].path.to_string_lossy().contains("m.parquet"));
}

#[test]
fn replace_with_no_new_block_only_removes() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    let p1 = dir.path().join("1.parquet");
    idx.add(meta(p1.clone(), 100, 200, SignalType::Metrics));
    idx.add(meta(
        dir.path().join("2.parquet"),
        300,
        400,
        SignalType::Metrics,
    ));

    // Retention path: drop without inserting.
    idx.replace(&[p1], None);
    assert_eq!(idx.total_blocks(), 1);
    assert!(!idx.blocks[0].path.to_string_lossy().contains("1.parquet"));
}

#[test]
fn store_dirty_flag_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let idx = BlockIndex::new(dir.path());
    let store = BlockIndexStore::new(&idx);

    assert!(!store.is_dirty());
    assert!(!store.begin(), "nothing to do on a clean store");

    store.mark_dirty();
    assert!(store.is_dirty());
    assert!(store.begin(), "a dirty store has work");
    assert!(
        !store.is_dirty(),
        "begin() must take the flag so a pass is not repeated"
    );

    store.complete(2);
    assert!(store.has_persisted());
    assert_eq!(store.payload_capacity_hint(), 2);
}

/// Serialising into a buffer sized from the last payload must not reallocate,
/// and must produce exactly the same bytes. Growing a 611 MB string by doubling
/// briefly held ~2x its size and pushed uat-oman over its 4 GiB limit.
#[test]
fn presized_serialization_matches_and_does_not_grow() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    for i in 0..50 {
        idx.add(meta(
            dir.path().join(format!("{i}.parquet")),
            i,
            i + 1,
            SignalType::Metrics,
        ));
    }
    let store = BlockIndexStore::new(&idx);
    let plain = idx.serialize().unwrap();
    store.complete(plain.len());

    let hint = store.payload_capacity_hint();
    let presized = idx.serialize_with_capacity(hint).unwrap();
    assert_eq!(presized, plain);
    assert_eq!(presized.capacity(), hint, "buffer must not have grown");
}

/// A mutation that lands *while* a payload is in flight must not be lost:
/// `complete` must not clear the flag that `mark_dirty` set after `begin`.
#[test]
fn mutation_during_inflight_pass_is_not_lost() {
    let dir = tempfile::tempdir().unwrap();
    let idx = BlockIndex::new(dir.path());
    let store = BlockIndexStore::new(&idx);

    store.mark_dirty();
    assert!(store.begin());
    // Simulates a flush arriving between begin() and complete().
    store.mark_dirty();
    store.complete(2);
    assert!(
        store.is_dirty(),
        "a change made during the pass must schedule another one"
    );
}

#[test]
fn write_payload_creates_parent_and_is_readable() {
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("a/b");
    let mut idx = BlockIndex::new(&nested);
    idx.add(meta(nested.join("1.parquet"), 1, 2, SignalType::Metrics));
    let payload = idx.serialize().unwrap();

    let store = BlockIndexStore::new(&idx);
    assert_eq!(store.size_bytes(), 0, "absent sidecar reports zero");
    store.write_payload(&payload).unwrap();
    assert!(nested.join("index.json").exists());
    assert!(
        (store.size_bytes() as usize) < payload.len(),
        "the sidecar is zstd-compressed"
    );

    let mut reloaded = BlockIndex::new(&nested);
    reloaded.load().unwrap();
    assert_eq!(reloaded.total_blocks(), 1, "payload must be loadable");
    assert!(
        !nested.join("index.tmp").exists(),
        "the tmp file must be renamed away, not left behind"
    );
}

fn with_values(mut m: BlockMetadata, field: &str, values: &[&str]) -> BlockMetadata {
    m.label_values.insert(
        field.to_string(),
        values.iter().map(|v| v.to_string()).collect(),
    );
    m
}

/// A legacy sidecar (bare array, values per block) loads into the shared
/// dictionary and is rewritten with each value stored once. Per-block copies
/// made uat-oman's sidecar 611 MB and every persist pass re-serialised them.
#[test]
fn legacy_sidecar_migrates_to_one_value_dictionary() {
    let dir = tempfile::tempdir().unwrap();
    let blocks: Vec<BlockMetadata> = (0..20)
        .map(|i| {
            with_values(
                meta(
                    dir.path().join(format!("{i}.parquet")),
                    i,
                    i + 1,
                    SignalType::Metrics,
                ),
                "pod",
                &["api-0", "api-1"],
            )
        })
        .collect();
    let legacy = serde_json::to_string(&blocks).unwrap();
    assert_eq!(legacy.matches("api-0").count(), 20);

    let mut idx = BlockIndex::new(dir.path());
    idx.load_serialized(&legacy).unwrap();
    assert_eq!(idx.blocks.len(), 20);
    assert!(idx.blocks.iter().all(|b| b.label_values.is_empty()));
    assert_eq!(idx.label_values("pod").unwrap().len(), 2);

    let current = idx.serialize().unwrap();
    assert_eq!(current.matches("api-0").count(), 0, "values moved out");
    let labels = idx.serialize_label_values().unwrap();
    assert_eq!(labels.matches("api-0").count(), 1, "value stored once");
    std::fs::write(idx.sidecar_path(), &current).unwrap();
    std::fs::write(idx.label_values_path(), &labels).unwrap();

    let mut reloaded = BlockIndex::new(dir.path());
    reloaded.load().unwrap();
    assert_eq!(reloaded.blocks.len(), 20);
    assert_eq!(reloaded.label_values("pod"), idx.label_values("pod"));
}

/// A full field evicts an old value so values from the newest block are
/// always offered; dropping new values would freeze autocomplete on churny
/// fields such as container IDs.
#[test]
fn full_field_keeps_newest_values() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    let old: Vec<String> = (0..10_000).map(|i| format!("a{i:05}")).collect();
    let old: Vec<&str> = old.iter().map(String::as_str).collect();
    idx.add(with_values(
        meta(dir.path().join("old.parquet"), 1, 2, SignalType::Metrics),
        "container_id",
        &old,
    ));
    idx.add(with_values(
        meta(dir.path().join("new.parquet"), 3, 4, SignalType::Metrics),
        "container_id",
        &["z-fresh"],
    ));
    let values = idx.label_values("container_id").unwrap();
    assert_eq!(values.len(), 10_000, "bounded");
    assert!(values.contains("z-fresh"), "newest value present");
}

/// A cut during `write_label_values` leaves the previous, complete label file in
/// place, with a stray temp file beside it. The writer renames the temp into
/// place, so the final file is never torn. Startup must load every block and
/// the last complete dictionary, and ignore the stray temp file.
#[test]
fn label_sidecar_cut_mid_write_keeps_blocks_and_the_last_complete_dictionary() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    idx.add(with_values(
        meta(dir.path().join("a.parquet"), 100, 200, SignalType::Metrics),
        "job",
        &["api"],
    ));
    idx.add(meta(
        dir.path().join("b.parquet"),
        200,
        300,
        SignalType::Metrics,
    ));
    let store = BlockIndexStore::new(&idx);
    store.write_payload(&idx.serialize().unwrap()).unwrap();
    store
        .write_label_values(&idx.serialize_label_values().unwrap())
        .unwrap();

    // A second save is cut before its rename: the temp file is partial, and the
    // final file still holds the complete dictionary written above.
    let tmp = idx.label_values_path().with_extension("tmp");
    fs::write(&tmp, b"{\"job\": [\"ap").unwrap();

    let mut restored = BlockIndex::new(dir.path());
    restored.load().unwrap();
    assert_eq!(
        restored.total_blocks(),
        2,
        "a cut label save loses no block"
    );
    let job = restored
        .label_values("job")
        .expect("the last complete dictionary must survive the cut");
    assert!(job.contains("api"), "the saved value must load back");
}

/// End times are not monotonic in start order: a long block can outlive later
/// short ones. The lookup must still match a linear scan for every window,
/// including touching endpoints and blocks whose metric names are unknown.
#[test]
fn query_matches_a_linear_oracle_for_nested_and_reversed_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    // (start, end): a long block first, short ones nested inside, one after.
    let spans = [
        (0, 1_000),
        (10, 20),
        (15, 18),
        (30, 30),
        (500, 600),
        (1_000, 1_000),
        (1_001, 1_100),
    ];
    for (i, (start, end)) in spans.into_iter().enumerate() {
        let mut block = meta(
            dir.path().join(format!("b{i}.parquet")),
            start,
            end,
            SignalType::Metrics,
        );
        if i == 4 {
            // Unknown metric names must stay visible, never pruned.
            block.metric_names.clear();
        }
        idx.add(block);
    }

    for lo in [-5, 0, 10, 19, 20, 21, 30, 31, 600, 999, 1_000, 1_001, 1_200] {
        for hi in [lo, lo + 1, lo + 25, 1_000, 2_000] {
            for name in [None, Some("m"), Some("other")] {
                let mut got: Vec<_> = idx
                    .query(lo, hi, name)
                    .into_iter()
                    .map(|b| b.path)
                    .collect();
                let mut want: Vec<_> = idx
                    .blocks
                    .iter()
                    .filter(|b| b.start_timestamp_ns <= hi && b.end_timestamp_ns >= lo)
                    .filter(|b| {
                        name.is_none_or(|n| b.metric_names.is_empty() || b.metric_names.contains(n))
                    })
                    .map(|b| b.path.clone())
                    .collect();
                got.sort();
                want.sort();
                assert_eq!(got, want, "window [{lo}, {hi}] metric {name:?}");
            }
        }
    }
    // The case the old end-based search skipped: a window past the short
    // blocks but still inside the long one.
    let hit: Vec<_> = idx
        .query(700, 800, Some("m"))
        .into_iter()
        .map(|b| b.path)
        .collect();
    assert_eq!(hit, vec![dir.path().join("b0.parquet")]);
}

fn served(path: PathBuf, start: i64, services: &[&str], rows: usize, bytes: u64) -> BlockMetadata {
    let mut m = meta(path, start, start + 5, SignalType::Metrics);
    m.row_count = rows;
    m.size_bytes = bytes;
    m.services = Some(services.iter().map(|s| s.to_string()).collect());
    m
}

/// Two services share one block and each has one of its own. Counts are per
/// service, not the global dictionary's, and they survive save and reload.
#[test]
fn dataset_stats_count_each_service_across_save_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    idx.add(served(dir.path().join("a.parquet"), 1, &["api"], 10, 100));
    idx.add(served(
        dir.path().join("b.parquet"),
        10,
        &["api", "web"],
        20,
        200,
    ));
    idx.add(served(dir.path().join("c.parquet"), 20, &["web"], 40, 400));

    let check = |idx: &BlockIndex| {
        let api = idx.dataset_stats("api").unwrap();
        assert_eq!((api.blocks, api.rows, api.bytes), (2, 30, 300));
        let web = idx.dataset_stats("web").unwrap();
        assert_eq!((web.blocks, web.rows, web.bytes), (2, 60, 600));
        assert_eq!(web.newest_timestamp_ns, 25);
        let none = idx.dataset_stats("db").unwrap();
        assert_eq!((none.blocks, none.rows, none.bytes), (0, 0, 0));
    };
    check(&idx);

    std::fs::write(idx.sidecar_path(), idx.serialize().unwrap()).unwrap();
    std::fs::write(
        idx.label_values_path(),
        idx.serialize_label_values().unwrap(),
    )
    .unwrap();
    let mut reloaded = BlockIndex::new(dir.path());
    reloaded.load().unwrap();
    check(&reloaded);
}

/// A sidecar written before membership existed has no `services`. It must report
/// unavailable, never a count of zero, and say how many blocks are unknown.
#[test]
fn dataset_stats_are_unavailable_for_legacy_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    idx.add(served(dir.path().join("a.parquet"), 1, &["api"], 10, 100));
    let legacy = serde_json::json!({"blocks": [{
        "path": dir.path().join("old.parquet"),
        "start_timestamp_ns": 5, "end_timestamp_ns": 6, "row_count": 7,
        "size_bytes": 70, "metric_names": ["m"]
    }]})
    .to_string();
    let mut old = BlockIndex::new(dir.path());
    old.load_serialized(&legacy).unwrap();
    assert!(old.blocks[0].services.is_none());
    assert_eq!(old.dataset_stats("api"), Err(1));

    // The unknown block poisons only the answer, not the other blocks' data;
    // replacing it with a block that knows its services clears the condition.
    old.replace(
        &[dir.path().join("old.parquet")],
        Some(served(dir.path().join("new.parquet"), 5, &["api"], 7, 70)),
    );
    assert_eq!(old.dataset_stats("api").unwrap().rows, 7);
    drop(idx);
}

/// Membership derives from the flush-time label values: unknown at the cap,
/// empty when the block has no `service.name`, and a union that is unknown if
/// any source is.
#[test]
fn service_membership_derivation() {
    let mut values = BTreeMap::new();
    assert_eq!(
        BlockMetadata::services_from_label_values(&values),
        Some(BTreeSet::new())
    );
    values.insert(
        "service.name".to_string(),
        BTreeSet::from(["api".to_string()]),
    );
    assert_eq!(
        BlockMetadata::services_from_label_values(&values),
        Some(BTreeSet::from(["api".to_string()]))
    );
    values.insert(
        "service.name".to_string(),
        (0..crate::models::storage::MAX_BLOCK_LABEL_VALUES)
            .map(|i| format!("s{i}"))
            .collect(),
    );
    assert_eq!(BlockMetadata::services_from_label_values(&values), None);

    let known = served(PathBuf::from("k"), 1, &["api"], 1, 1);
    let other = served(PathBuf::from("o"), 2, &["web"], 1, 1);
    let unknown = meta(PathBuf::from("u"), 3, 4, SignalType::Metrics);
    assert_eq!(
        BlockMetadata::union_services(&[known.clone(), other]),
        Some(BTreeSet::from(["api".to_string(), "web".to_string()]))
    );
    assert_eq!(BlockMetadata::union_services(&[known, unknown]), None);
}

#[test]
fn a_retired_block_never_seen_here_is_still_listed() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = BlockIndex::new(dir.path());
    assert!(index.names_for(&[]).synced_at.is_none());
    let at = std::time::Instant::now();
    index.synced(at, vec!["merged-away.parquet".into()]);
    let listed = index.names_for(&[]);
    assert_eq!(listed.names, ["merged-away.parquet"]);
    assert_eq!(listed.synced_at, Some(at));
}

/// A writer on a slow interval must not outlast what a node on a fast one
/// remembers, whatever the two are set to.
#[test]
fn no_writer_keeps_rows_longer_than_names_are_remembered() {
    for (interval, kept) in [(10, 30), (200, 600), (300, 600), (u64::MAX, 600)] {
        assert_eq!(writer_linger_secs(interval), kept);
        assert!(writer_linger_secs(interval) <= REMEMBER_SECS);
    }
}
