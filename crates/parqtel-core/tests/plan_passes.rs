//! What the two-pass plan of a log body search costs against filtering in one
//! pass over the same blocks, with a small cache and a slow store. A
//! measurement, not a check:
//! `cargo test --release -p parqtel-core --test plan_passes -- --ignored --nocapture`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod plan_common;

use parqtel_core::models::logs::LogRecord;
use parqtel_core::storage::block_store::{install, ObjectBlockStore};
use parqtel_core::storage::scanner::{LogColumnPrefilter, LogRowFilter, Scanner};
use parqtel_core::storage::{object_io, LogParts, LogScan};
use plan_common::{write_blocks, ROWS};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement; run it by name"]
async fn measure_passes() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let dir = tempfile::tempdir().unwrap();
    let slow = ThrottleConfig {
        wait_get_per_call: std::time::Duration::from_millis(20),
        ..Default::default()
    };
    let store = Arc::new(
        ObjectBlockStore::new(
            Arc::new(ThrottledStore::new(
                object_store::memory::InMemory::new(),
                slow,
            )),
            "blocks",
            dir.path().join("cache"),
            16 << 20,
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    );
    install(store.clone()).unwrap();
    println!("word | keep | two-pass | cold GETs | cold bytes | warm GETs | cold ms | warm ms | rows decoded");
    let mut case = 0;
    for needle in ["word", "tenth"] {
        for keep in [10, 1_000, 10_000, 200_000] {
            for two_pass in [true, false] {
                case += 1;
                let (blocks, _) = write_blocks(&store, dir.path(), case, true, |i| {
                    if i % 10 == 0 {
                        "tenth"
                    } else {
                        "hay"
                    }
                });
                let (mut io, mut times, mut decoded) = (Vec::new(), Vec::new(), 0);
                let mut returned = 0;
                for _ in 0..2 {
                    let before = object_io::snapshot();
                    let started = std::time::Instant::now();
                    let filter: LogRowFilter =
                        Arc::new(move |l: &LogRecord| l.body.contains(needle));
                    let (found, stats) = Scanner::scan_logs_counted_prefiltered(
                        blocks.clone(),
                        LogScan {
                            start_ns: 1,
                            end_ns: 3 * ROWS,
                            limit: keep,
                            signal: LogParts {
                                keep_newest: true,
                                filter: Some(filter),
                                prefilter: Some(LogColumnPrefilter {
                                    body_contains_lower: vec![needle.into()],
                                    exact: two_pass,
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
                    returned = found.len();
                }
                println!(
                    "{needle} | {keep} | {two_pass} | {} | {} | {} | {} | {} | {decoded} ({returned} returned)",
                    io[0].0, io[0].1, io[1].0, times[0], times[1]
                );
            }
        }
    }
}
