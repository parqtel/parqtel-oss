//! What a log body search costs with and without the skip index and the pushed
//! down predicate, cold and warm, against an in-memory object store. A
//! measurement, not a check:
//! `cargo test --release -p parqtel-core --test plan_cost -- --ignored --nocapture`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod plan_common;

use parqtel_core::models::logs::LogRecord;
use parqtel_core::storage::block_store::{install, ObjectBlockStore};
use parqtel_core::storage::scanner::{LogColumnPrefilter, LogRowFilter, Scanner};
use parqtel_core::storage::{object_io, LogParts, LogScan};
use plan_common::{write_blocks, ROWS};
use std::sync::Arc;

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
                let (blocks, total) = write_blocks(&store, dir.path(), case, indexed, |i| {
                    if i == ROWS + 500 {
                        "needle"
                    } else {
                        "hay"
                    }
                });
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
