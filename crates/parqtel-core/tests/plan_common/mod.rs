//! The blocks the plan measurements read.

#![allow(clippy::unwrap_used)]

use parqtel_core::models::logs::LogRecord;
use parqtel_core::models::storage::{BlockMetadata, StorageModel};
use parqtel_core::storage::block_store::ObjectBlockStore;
use parqtel_core::storage::{write_block_file, BlockStore, FooterIndex};
use parqtel_core::{LabelSet, SignalType};

pub const ROWS: i64 = 60_000;

/// Text that compresses badly, so the blocks stay large.
fn noise(mut seed: u64) -> String {
    (0..12)
        .map(|_| {
            seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            format!("{seed:016x}")
        })
        .collect()
}

/// Three blocks of [`ROWS`] records. `word` picks the second word of record `i`.
pub fn write_blocks(
    store: &ObjectBlockStore,
    dir: &std::path::Path,
    case: u32,
    indexed: bool,
    word: impl Fn(i64) -> &'static str,
) -> (Vec<BlockMetadata>, u64) {
    let (mut blocks, mut total) = (Vec::new(), 0);
    for block in 0..3i64 {
        let first = block * ROWS + 1;
        let logs: Vec<LogRecord> = (first..first + ROWS)
            .map(|i| {
                let second = word(i);
                LogRecord::new(
                    i,
                    i,
                    9,
                    "INFO".into(),
                    format!("word {second} {}", noise(i as u64)),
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
        let path = dir.join(format!("logs_{case}_{block}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            None,
            8192,
            None,
            indexed.then_some(FooterIndex::Logs(&index)),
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
    (blocks, total)
}
