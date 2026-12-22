//! Durable per-signal ledger of flushed blocks awaiting forwarding to enterprise.
//!
//! Each committed L0 block gets one record, appended and `fsync`ed before its upload
//! starts. A record moves through `pending` → `uploaded` → `acked`; the latest record
//! per block key wins on replay. Blocks in `pending` or `uploaded` are held: retention
//! and compaction must not remove them (ADR 0003, durability rules).
//!
//! On-disk frame: `[len u32 LE][crc32 u32 LE][json payload]`. A torn final frame is
//! trimmed on open, the same way the WAL trims its tail.
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Delivery state of one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ForwardState {
    /// Committed locally; not yet uploaded.
    Pending,
    /// Object written to the bucket; not yet ingested by enterprise.
    Uploaded,
    /// Enterprise acknowledged ingestion; the block may be released.
    Acked,
    /// Evicted by a size or age bound before enterprise acknowledged it. Rows are lost
    /// to forwarding; the block is no longer held or retried.
    Dropped,
}

impl ForwardState {
    /// Acked or dropped: the sender no longer retries the block and it is not held.
    fn is_released(self) -> bool {
        matches!(self, ForwardState::Acked | ForwardState::Dropped)
    }
}

/// Latest known state of one block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardRecord {
    /// Monotonic per `(source_id, signal)`, assigned when the block committed locally.
    pub batch_seq: u64,
    /// UUID in the L0 block filename; the dedup key on enterprise.
    pub block_key: String,
    pub state: ForwardState,
}

/// A ledger shared between the flush path (which registers blocks) and the retention
/// and compaction paths (which ask whether a block is still held).
pub type SharedLedger = Arc<Mutex<ForwardLedger>>;

/// The forwarding key of an L0 block file: the UUID in `m_l0_{start}_{end}_{uuid}.parquet`.
/// `None` for any other file name, which is never forward-held.
pub fn block_key_of(path: &Path) -> Option<String> {
    let stem = path.file_stem()?.to_str()?;
    if !stem.starts_with("m_l0_") {
        return None;
    }
    stem.rsplit('_').next().map(str::to_string)
}

/// Append-only ledger for one signal directory.
pub struct ForwardLedger {
    path: PathBuf,
    file: File,
    /// Latest record per block key.
    records: BTreeMap<String, ForwardRecord>,
    next_seq: u64,
}

const FRAME_HEADER: usize = 8;
/// Largest plausible record. A record is one block's key and state, well under this.
/// A length above it is corruption, not a torn tail, so it must not truncate the file.
const MAX_PAYLOAD: usize = 64 * 1024;

impl std::fmt::Debug for ForwardLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForwardLedger")
            .field("path", &self.path)
            .field("blocks", &self.records.len())
            .finish()
    }
}

impl ForwardLedger {
    /// Opens or creates the ledger at `path`, replaying every complete frame.
    ///
    /// A torn or corrupt tail is truncated. Corruption before the tail is an error,
    /// because later records may depend on it.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let mut raw = Vec::new();
        file.seek(SeekFrom::Start(0))?;
        file.read_to_end(&mut raw)?;

        let mut records = BTreeMap::new();
        let mut next_seq = 1u64;
        let mut good = 0usize;
        while good < raw.len() {
            let rest = &raw[good..];
            if rest.len() < FRAME_HEADER {
                break;
            }
            let len = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
            let crc = u32::from_le_bytes([rest[4], rest[5], rest[6], rest[7]]);
            if len > MAX_PAYLOAD {
                return Err(Error::Io(std::io::Error::other(format!(
                    "forward ledger {} corrupt at byte {good}: record length {len}",
                    path.display()
                ))));
            }
            if rest.len() < FRAME_HEADER + len {
                break;
            }
            let payload = &rest[FRAME_HEADER..FRAME_HEADER + len];
            if crc32fast::hash(payload) != crc {
                if good + FRAME_HEADER + len == raw.len() {
                    break;
                }
                return Err(Error::Io(std::io::Error::other(format!(
                    "forward ledger {} corrupt at byte {good}",
                    path.display()
                ))));
            }
            let rec: ForwardRecord = serde_json::from_slice(payload).map_err(|e| {
                Error::Io(std::io::Error::other(format!("forward ledger decode: {e}")))
            })?;
            next_seq = next_seq.max(rec.batch_seq + 1);
            records.insert(rec.block_key.clone(), rec);
            good += FRAME_HEADER + len;
        }
        if good < raw.len() {
            file.set_len(good as u64)?;
            file.sync_data()?;
        }
        Ok(Self {
            path: path.to_path_buf(),
            file,
            records,
            next_seq,
        })
    }

    /// Records a newly committed block as `pending` and assigns its sequence.
    ///
    /// Durable before returning: the sequence is never reused after a crash.
    pub fn register(&mut self, block_key: &str) -> Result<u64> {
        if let Some(existing) = self.records.get(block_key) {
            return Ok(existing.batch_seq);
        }
        let rec = ForwardRecord {
            batch_seq: self.next_seq,
            block_key: block_key.to_string(),
            state: ForwardState::Pending,
        };
        self.append(&rec)?;
        self.next_seq += 1;
        let seq = rec.batch_seq;
        self.records.insert(rec.block_key.clone(), rec);
        Ok(seq)
    }

    /// Registers many blocks with one write and one `fsync`. Keys already present are
    /// skipped, as with [`Self::register`]. Returns how many were newly added.
    pub fn register_many<'a>(
        &mut self,
        block_keys: impl IntoIterator<Item = &'a str>,
    ) -> Result<usize> {
        let mut buf = Vec::new();
        let mut fresh: Vec<ForwardRecord> = Vec::new();
        let mut seq = self.next_seq;
        for key in block_keys {
            if self.records.contains_key(key) || fresh.iter().any(|r| r.block_key == key) {
                continue;
            }
            let rec = ForwardRecord {
                batch_seq: seq,
                block_key: key.to_string(),
                state: ForwardState::Pending,
            };
            seq += 1;
            let payload = serde_json::to_vec(&rec).map_err(|e| {
                Error::Io(std::io::Error::other(format!("forward ledger encode: {e}")))
            })?;
            buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            buf.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
            buf.extend_from_slice(&payload);
            fresh.push(rec);
        }
        if fresh.is_empty() {
            return Ok(0);
        }
        self.file.write_all(&buf)?;
        self.file.sync_data()?;
        self.next_seq = seq;
        let n = fresh.len();
        for rec in fresh {
            self.records.insert(rec.block_key.clone(), rec);
        }
        Ok(n)
    }

    /// Moves a block to `state`. Unknown keys are an error: the sender only
    /// transitions blocks it registered.
    pub fn set_state(&mut self, block_key: &str, state: ForwardState) -> Result<()> {
        let Some(current) = self.records.get(block_key) else {
            return Err(Error::Io(std::io::Error::other(format!(
                "forward ledger: unknown block {block_key}"
            ))));
        };
        let mut next = current.clone();
        next.state = state;
        self.append(&next)?;
        self.records.insert(block_key.to_string(), next);
        Ok(())
    }

    /// Latest record for a block, if any.
    pub fn get(&self, block_key: &str) -> Option<&ForwardRecord> {
        self.records.get(block_key)
    }

    /// Every block not yet acked, in sequence order: the blocks a restart re-drives.
    pub fn unacked(&self) -> Vec<ForwardRecord> {
        let mut out: Vec<ForwardRecord> = self
            .records
            .values()
            .filter(|r| !r.state.is_released())
            .cloned()
            .collect();
        out.sort_by_key(|r| r.batch_seq);
        out
    }

    /// True when the block must stay on disk (retention and compaction skip it).
    pub fn holds(&self, block_key: &str) -> bool {
        self.records
            .get(block_key)
            .is_some_and(|r| !r.state.is_released())
    }

    /// Path of the ledger file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn append(&mut self, rec: &ForwardRecord) -> Result<()> {
        let payload = serde_json::to_vec(rec)
            .map_err(|e| Error::Io(std::io::Error::other(format!("forward ledger encode: {e}"))))?;
        let mut frame = Vec::with_capacity(FRAME_HEADER + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        frame.extend_from_slice(&payload);
        self.file.write_all(&frame)?;
        self.file.sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;

    fn tmp() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("forward").join("metrics").join("ledger");
        (dir, p)
    }

    #[test]
    fn sequences_survive_reopen_and_states_replay() {
        let (_d, p) = tmp();
        {
            let mut l = ForwardLedger::open(&p).unwrap();
            assert_eq!(l.register("a").unwrap(), 1);
            assert_eq!(l.register("b").unwrap(), 2);
            l.set_state("a", ForwardState::Uploaded).unwrap();
            l.set_state("a", ForwardState::Acked).unwrap();
        }
        let mut l = ForwardLedger::open(&p).unwrap();
        assert_eq!(l.get("a").unwrap().state, ForwardState::Acked);
        assert!(!l.holds("a"));
        assert!(l.holds("b"));
        assert_eq!(l.register("c").unwrap(), 3, "sequence must not be reused");
    }

    #[test]
    fn register_is_idempotent_for_a_known_key() {
        let (_d, p) = tmp();
        let mut l = ForwardLedger::open(&p).unwrap();
        assert_eq!(l.register("a").unwrap(), 1);
        assert_eq!(l.register("a").unwrap(), 1);
        assert_eq!(l.unacked().len(), 1);
    }

    #[test]
    fn torn_tail_is_trimmed_and_earlier_records_kept() {
        let (_d, p) = tmp();
        {
            let mut l = ForwardLedger::open(&p).unwrap();
            l.register("a").unwrap();
        }
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&[9, 0, 0, 0, 1]).unwrap();
        drop(f);
        let l = ForwardLedger::open(&p).unwrap();
        assert!(l.get("a").is_some());
        assert_eq!(std::fs::metadata(&p).unwrap().len() as usize, {
            let payload = serde_json::to_vec(&ForwardRecord {
                batch_seq: 1,
                block_key: "a".into(),
                state: ForwardState::Pending,
            })
            .unwrap();
            FRAME_HEADER + payload.len()
        });
    }

    #[test]
    fn dropped_block_is_released_and_survives_reopen() {
        let (_d, p) = tmp();
        {
            let mut l = ForwardLedger::open(&p).unwrap();
            l.register("a").unwrap();
            l.set_state("a", ForwardState::Dropped).unwrap();
        }
        let l = ForwardLedger::open(&p).unwrap();
        assert_eq!(l.get("a").unwrap().state, ForwardState::Dropped);
        assert!(!l.holds("a"));
        assert!(l.unacked().is_empty());
    }

    #[test]
    fn corrupt_length_mid_file_is_an_error_not_a_truncation() {
        let (_d, p) = tmp();
        {
            let mut l = ForwardLedger::open(&p).unwrap();
            l.register("a").unwrap();
            l.register("b").unwrap();
            l.register("c").unwrap();
        }
        let mut raw = std::fs::read(&p).unwrap();
        let first_len = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
        let second = FRAME_HEADER + first_len;
        raw[second..second + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&p, &raw).unwrap();
        let before = raw.len() as u64;
        assert!(ForwardLedger::open(&p).is_err());
        assert_eq!(
            std::fs::metadata(&p).unwrap().len(),
            before,
            "file must not be truncated"
        );
    }

    #[test]
    fn unknown_block_transition_is_rejected() {
        let (_d, p) = tmp();
        let mut l = ForwardLedger::open(&p).unwrap();
        assert!(l.set_state("nope", ForwardState::Acked).is_err());
    }
}

#[cfg(test)]
mod batch_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;

    #[test]
    fn register_many_assigns_contiguous_sequences_and_skips_known_keys() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("ledger");
        {
            let mut l = ForwardLedger::open(&p).unwrap();
            assert_eq!(l.register("a").unwrap(), 1);
            let added = l.register_many(["a", "b", "c", "b"]).unwrap();
            assert_eq!(added, 2, "a is known and the repeated b is added once");
            assert_eq!(l.get("b").unwrap().batch_seq, 2);
            assert_eq!(l.get("c").unwrap().batch_seq, 3);
        }
        let l = ForwardLedger::open(&p).unwrap();
        let seqs: Vec<u64> = l.unacked().iter().map(|r| r.batch_seq).collect();
        assert_eq!(seqs, vec![1, 2, 3], "batch registration survives a reopen");
    }

    #[test]
    fn register_many_with_nothing_new_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("ledger");
        let mut l = ForwardLedger::open(&p).unwrap();
        assert_eq!(l.register_many(std::iter::empty::<&str>()).unwrap(), 0);
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 0);
    }
}
