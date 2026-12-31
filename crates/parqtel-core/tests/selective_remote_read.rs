//! A selective query over blocks in an object store downloads a small part of
//! them. Its own test binary, because the block store is process-wide.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use parqtel_core::models::logs::LogRecord;
use parqtel_core::models::storage::{BlockMetadata, StorageModel};
use parqtel_core::storage::block_store::{install, ObjectBlockStore};
use parqtel_core::storage::scanner::{LogColumnPrefilter, LogRowFilter, Scanner};
use parqtel_core::storage::{object_io, write_block_file, BlockStore, FooterIndex};
use parqtel_core::storage::{LogParts, LogScan};
use parqtel_core::{LabelSet, SignalType};
use std::sync::Arc;

const ROWS: i64 = 60_000;

/// Text that compresses badly, so the blocks stay large.
fn noise(mut seed: u64) -> String {
    (0..12)
        .map(|_| {
            seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            format!("{seed:016x}")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selective_query_does_not_download_every_object() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            1 << 30,
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    );
    install(store.clone()).unwrap();

    let (mut blocks, mut total) = (Vec::new(), 0);
    for block in 0..3i64 {
        let first = block * ROWS + 1;
        let logs: Vec<LogRecord> = (first..first + ROWS)
            .map(|i| {
                let word = if i == ROWS + 500 { "needle" } else { "hay" };
                LogRecord::new(
                    i,
                    i,
                    9,
                    "INFO".into(),
                    format!("{word} {}", noise(i as u64)),
                    LabelSet::try_from_iter(vec![("env", "prod")]).unwrap(),
                    LabelSet::try_from_iter(vec![("service.name", "api")]).unwrap(),
                    [0u8; 16],
                    [0u8; 8],
                    0,
                    "".into(),
                    "".into(),
                )
            })
            .collect();
        let (batch, index) = StorageModel::logs_to_block(&logs).unwrap();
        let path = dir.path().join(format!("logs_{block}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            None,
            8192,
            None,
            Some(FooterIndex::Logs(&index)),
        )
        .unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        total += size;
        store.publish(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        blocks.push(BlockMetadata {
            path,
            start_timestamp_ns: first,
            end_timestamp_ns: first + ROWS - 1,
            row_count: ROWS as usize,
            size_bytes: size,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: SignalType::Logs,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    assert!(
        total > 12 << 20,
        "blocks too small to be read by range: {total}"
    );

    let before = object_io::snapshot().get_bytes;
    let filter: LogRowFilter = Arc::new(|l: &LogRecord| l.body.contains("needle"));
    let (found, stats) = Scanner::scan_logs_counted_prefiltered(
        blocks,
        LogScan {
            start_ns: 1,
            end_ns: 3 * ROWS,
            limit: 10,
            signal: LogParts {
                keep_newest: true,
                filter: Some(filter),
                prefilter: Some(LogColumnPrefilter {
                    body_contains_lower: vec!["needle".into()],
                    exact: true,
                    ..Default::default()
                }),
                project: None,
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(stats.total_matched, 1);
    let fetched = object_io::snapshot().get_bytes - before;
    println!("fetched {fetched} of {total} bytes");
    assert!(fetched < total / 2, "fetched {fetched} of {total} bytes");
}
