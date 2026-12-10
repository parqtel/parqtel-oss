//! Compaction over a remote-only backend. One test process owns the global
//! block store: it installs an in-memory bucket, so every source read must go
//! through the store because no source exists at its logical local path.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use parqtel_core::config::BlockConfig;
use parqtel_core::models::storage::{BlockMetadata, MetricRun, SignalType, StorageModel};
use parqtel_core::storage::block_store::{self, ObjectBlockStore};
use parqtel_core::storage::{
    write_block_file, BlockIndex, BlockIndexStore, BlockStore, Compactor, FooterIndex,
    OwnershipRegistry, Scanner,
};
use parqtel_core::{DataPoint, LabelSet, MetricKind, MetricValue};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use tokio::sync::RwLock;

const NS: i64 = 1_000_000_000;
const TWO_HOURS: i64 = 2 * 3600 * NS;

fn points(start: i64, host: &str) -> Vec<DataPoint> {
    (1..=3)
        .map(|offset| {
            DataPoint::new(
                start + offset * NS,
                MetricValue::Double((start / NS + offset) as f64),
                LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
            )
            .unwrap()
        })
        .collect()
}

/// Writes a block of `cpu` for `host`, uploads it, then removes the local copy,
/// so the bucket holds the only one.
fn remote_only_block(
    store: &ObjectBlockStore,
    dir: &std::path::Path,
    name: &str,
    start: i64,
    host: &str,
    wal_range: (u64, u64),
) -> BlockMetadata {
    let mut pts = points(start, host);
    pts.sort_by_key(|p| p.timestamp_ns);
    let resource = LabelSet::default();
    let run = MetricRun {
        name: "cpu",
        kind: MetricKind::Gauge,
        resource: &resource,
        points: pts.iter().collect(),
    };
    let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
    let path = dir.join(name);
    write_block_file(
        &path,
        batch,
        "uncompressed",
        None,
        2,
        Some(wal_range),
        Some(FooterIndex::Series(&table)),
    )
    .unwrap();
    let size_bytes = std::fs::metadata(&path).unwrap().len();
    store.publish(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    BlockMetadata {
        path,
        start_timestamp_ns: start + NS,
        end_timestamp_ns: start + 3 * NS,
        row_count: pts.len(),
        size_bytes,
        metric_names: HashSet::from(["cpu".into()]),
        label_names: HashSet::from(["host".into()]),
        label_values: BTreeMap::new(),
        signal_type: SignalType::Metrics,
        wal_range: Some(wal_range),
    }
}

async fn read_cpu(blocks: Vec<BlockMetadata>) -> Vec<(i64, String)> {
    let mut rows: Vec<_> = Scanner::scan(blocks, "cpu".into(), 0, i64::MAX, None)
        .await
        .unwrap()
        .into_iter()
        .map(|p| (p.timestamp_ns, format!("{:?}", p.labels)))
        .collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn two_remote_only_writer_blocks_compact_with_exact_results() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let bucket: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let remote = ObjectBlockStore::new(
        bucket.clone(),
        "blocks",
        dir.path().join("cache"),
        u64::MAX / 4,
        tokio::runtime::Handle::current(),
    )
    .unwrap();

    // Two writers' blocks in one completed five-minute window of a completed
    // two-hour window, so the compactor merges across writers.
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    let window = (now.div_euclid(TWO_HOURS) - 1) * TWO_HOURS + 10 * 60 * NS;
    let a = remote_only_block(
        &remote,
        &data_dir,
        "m_l0_writer0_a.parquet",
        window,
        "w0",
        (0, 4),
    );
    let b = remote_only_block(
        &remote,
        &data_dir,
        "m_l0_writer1_a.parquet",
        window + 10 * NS,
        "w1",
        (5, 8),
    );
    assert!(
        !a.path.exists() && !b.path.exists(),
        "sources are remote-only"
    );

    // Share the bucket with the process-wide store, as the server does.
    block_store::install(Arc::new(
        ObjectBlockStore::new(
            bucket,
            "blocks",
            dir.path().join("cache"),
            u64::MAX / 4,
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    ))
    .unwrap();

    // Before: a reader sees both writers' rows straight from the bucket.
    let before = read_cpu(vec![a.clone(), b.clone()]).await;
    assert_eq!(before.len(), 6);

    let mut index = BlockIndex::new(&data_dir);
    index.add(a.clone());
    index.add(b.clone());
    let store = BlockIndexStore::at_path(data_dir.join("index.json"));
    let index = Arc::new(RwLock::new(index));
    let config = BlockConfig {
        data_dir: data_dir.clone(),
        compression: "uncompressed".into(),
        row_group_size: 2,
        ..Default::default()
    };
    let ownership = OwnershipRegistry::compactor();
    ownership.set_unsettled(Default::default());

    let merged = Compactor::compact_metrics_levels_once_scoped(&index, &store, &config, &ownership)
        .await
        .expect("sources are read through the backend, not by local path");
    assert_eq!(merged, 1, "the cross-writer pair merges");

    // After: the index holds only the merged block, with the same rows.
    let after_blocks = index.read().await.blocks.clone();
    assert_eq!(after_blocks.len(), 1);
    let out = after_blocks[0].clone();
    assert!(out
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.starts_with("m_l1_")));
    assert_eq!(out.row_count, 6);

    // The output was published, so a reader that lost its local copy still
    // reads it, and sees exactly what it saw before the cutover.
    assert!(
        remote.head(&out.path).unwrap().is_some(),
        "merged block is in the bucket"
    );
    std::fs::remove_file(&out.path).unwrap();
    let after = read_cpu(vec![out]).await;
    assert_eq!(after, before, "the merge neither loses nor duplicates rows");
}
