//! A block whose upload fails must not be left on local disk.
//!
//! The writer renames a closed block into place and then publishes it. When the
//! publish fails the caller never receives metadata, so the block has no index
//! entry. A file left behind would be adopted by the next reconcile beside the
//! block a replay writes for the same WAL frames, storing the rows twice.
//!
//! This lives in its own test binary because the block store is installed once
//! per process and every other test in this crate writes through it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use parqtel_core::storage::block_store;
use parqtel_core::storage::{BlockObject, BlockStore};
use parqtel_core::{LogBlockConfig, LogRecord};
use parqtel_ingest::writer::write_recovered_logs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// A bucket that refuses every upload, and holds nothing.
#[derive(Debug, Default)]
struct RefusingBucket {
    heads: Mutex<Vec<PathBuf>>,
}

impl BlockStore for RefusingBucket {
    fn open(&self, key: &Path) -> parqtel_core::Result<std::fs::File> {
        Err(parqtel_core::Error::Internal(format!(
            "no read path in this fake: {}",
            key.display()
        )))
    }

    fn delete(&self, _key: &Path) -> parqtel_core::Result<bool> {
        Ok(false)
    }

    fn head(&self, key: &Path) -> parqtel_core::Result<Option<BlockObject>> {
        self.heads.lock().unwrap().push(key.to_path_buf());
        Ok(None)
    }

    fn list(&self, _prefix: &Path) -> parqtel_core::Result<Vec<BlockObject>> {
        Ok(Vec::new())
    }

    fn publish(&self, _key: &Path) -> parqtel_core::Result<()> {
        Err(parqtel_core::Error::Io(std::io::Error::other(
            "the bucket is unreachable",
        )))
    }
}

fn log_record(timestamp_ns: i64) -> LogRecord {
    LogRecord {
        timestamp_ns,
        observed_timestamp_ns: timestamp_ns,
        severity_number: 9,
        severity_text: "INFO".into(),
        body: "a message".into(),
        attributes: Default::default(),
        resource_attributes: Default::default(),
        trace_id: [0; 16],
        span_id: [0; 8],
        flags: 0,
        scope_name: String::new(),
        scope_version: String::new(),
    }
}

fn block_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "parquet" || extension == "tmp")
        })
        .collect()
}

#[test]
fn a_block_whose_upload_fails_is_not_left_on_disk() {
    let bucket = Arc::new(RefusingBucket::default());
    block_store::install(bucket).expect("this binary installs the store once");

    let dir = tempfile::tempdir().unwrap();
    let config = LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };

    let failed = write_recovered_logs(config, vec![log_record(1_000)], (0, 10));

    assert!(failed.is_err(), "the write must report the failed upload");
    assert_eq!(
        block_files(dir.path()),
        Vec::<PathBuf>::new(),
        "a block that never reached the bucket must not stay on disk"
    );
}
