//! What a log body search costs with and without the skip index and the pushed
//! down predicate, cold and warm, against an in-memory object store. A
//! measurement, not a check:
//! `cargo test --release -p parqtel-core --test plan_cost -- --ignored --nocapture`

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
#[ignore = "a measurement; run it by name"]
async fn measure_plans() {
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
    println!("predicate | block index | pushdown | cold GETs | cold bytes | warm GETs | warm bytes | cold ms | warm ms | rows decoded | stored bytes");
    let mut case = 0;
    for (label, needle) in [
        ("rare", "needle"),
        ("universal", "word"),
        ("absent", "zzzzzz"),
    ] {
        for indexed in [true, false] {
            for pushed in [true, false] {
                case += 1;
                // New keys each time, so the first run is cold.
                let (blocks, total) = write_blocks(&store, dir.path(), case, indexed);
                let (mut io, mut times, mut decoded) = (Vec::new(), Vec::new(), 0);
                for _ in 0..2 {
                    let before = object_io::snapshot();
                    let started = std::time::Instant::now();
                    let filter: LogRowFilter =
                        Arc::new(move |l: &LogRecord| l.body.contains(needle));
                    let (_, stats) = Scanner::scan_logs_counted_prefiltered(
                        blocks.clone(),
                        LogScan {
                            start_ns: 1,
                            end_ns: 3 * ROWS,
                            limit: 10,
                            signal: LogParts {
                                keep_newest: true,
                                filter: Some(filter),
                                prefilter: pushed.then(|| LogColumnPrefilter {
                                    body_contains_lower: vec![needle.into()],
                                    exact: true,
                                    ..Default::default()
                                }),
                                project: None,
                            },
                        },
                    )
                    .await
                    .unwrap();
                    times.push(started.elapsed().as_millis());
                    let after = object_io::snapshot();
                    io.push((
                        after.get_requests - before.get_requests,
                        after.get_bytes - before.get_bytes,
                    ));
                    decoded = stats.cost.decoded_rows;
                }
                println!(
                    "{label} | {indexed} | {pushed} | {} | {} | {} | {} | {} | {} | {decoded} | {total}",
                    io[0].0, io[0].1, io[1].0, io[1].1, times[0], times[1]
                );
            }
        }
    }
}

/// Three blocks of [`ROWS`] records, one of which says "needle".
fn write_blocks(
    store: &ObjectBlockStore,
    dir: &std::path::Path,
    case: u32,
    indexed: bool,
) -> (Vec<BlockMetadata>, u64) {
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
                    format!("word {word} {}", noise(i as u64)),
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
