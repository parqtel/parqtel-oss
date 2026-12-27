//! Optional per-block word index of a log block, in a `.terms` file beside it.
//!
//! A term is a whitespace-delimited word of a case-folded body. A needle with no
//! whitespace can only occur inside one word, so how often each row contains it
//! follows exactly from the words and their counts, with no body read. Phrases
//! need the bodies, so there are no word positions.

use crate::error::{Error, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const MAGIC: &[u8; 4] = b"PQT1";
/// Magic, then the CRC32 of the rest.
const HEADER: usize = 8;

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Makes blocks written from now on carry a word index.
pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// The index file of the block at `block`.
pub fn path_of(block: &Path) -> PathBuf {
    let mut name = block.as_os_str().to_os_string();
    name.push(".terms");
    name.into()
}

fn put(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn get(data: &[u8], at: &mut usize) -> Option<u64> {
    let (mut value, mut shift) = (0u64, 0u32);
    loop {
        let byte = *data.get(*at)?;
        *at += 1;
        value |= u64::from(byte & 0x7f).checked_shl(shift)?;
        if byte < 0x80 {
            return Some(value);
        }
        shift += 7;
    }
}

/// Collects a block's words, row by row.
#[derive(Default)]
pub(super) struct TermIndexBuilder {
    /// Per word: `(row, times in the row)`, rows ascending.
    terms: HashMap<String, Vec<(u32, u32)>>,
    timestamps: Vec<i64>,
    lengths: Vec<u32>,
}

impl TermIndexBuilder {
    pub(super) fn push(&mut self, timestamp_ns: i64, body: &str) {
        let row = self.timestamps.len() as u32;
        let folded = crate::text::fold_case(body);
        let mut length = 0;
        for word in folded.split_whitespace() {
            length += 1;
            if let Some(rows) = self.terms.get_mut(word) {
                match rows.last_mut() {
                    Some((last, times)) if *last == row => *times += 1,
                    _ => rows.push((row, 1)),
                }
            } else {
                self.terms.insert(word.to_string(), vec![(row, 1)]);
            }
        }
        self.timestamps.push(timestamp_ns);
        self.lengths.push(length);
    }

    /// The file contents; empty when they could not be compressed.
    pub(super) fn finish(self) -> Vec<u8> {
        let mut body = Vec::new();
        put(&mut body, self.timestamps.len() as u64);
        let mut previous = 0i64;
        for &ts in &self.timestamps {
            // Zigzag: rows are mostly, not always, in time order.
            let delta = ts.wrapping_sub(previous);
            put(&mut body, ((delta << 1) ^ (delta >> 63)) as u64);
            previous = ts;
        }
        for &length in &self.lengths {
            put(&mut body, u64::from(length));
        }
        let mut terms: Vec<_> = self.terms.into_iter().collect();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        put(&mut body, terms.len() as u64);
        for (word, rows) in terms {
            put(&mut body, word.len() as u64);
            body.extend_from_slice(word.as_bytes());
            put(&mut body, rows.len() as u64);
            let mut previous = 0;
            for (row, times) in rows {
                put(&mut body, u64::from(row - previous));
                put(&mut body, u64::from(times));
                previous = row;
            }
        }
        let Ok(packed) = zstd::encode_all(body.as_slice(), 3) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(HEADER + packed.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&crc32fast::hash(&packed).to_le_bytes());
        out.extend_from_slice(&packed);
        out
    }
}

/// A block's word index, loaded.
pub struct TermIndex {
    pub timestamps: Vec<i64>,
    /// Words per row.
    pub lengths: Vec<u32>,
    /// The words, concatenated, each with where its postings start.
    words: Vec<(std::ops::Range<usize>, usize, u64)>,
    data: Vec<u8>,
}

impl TermIndex {
    /// The index of the block, `None` when there is none or it is not intact.
    pub fn load(block: &Path) -> Option<Self> {
        let bytes = std::fs::read(path_of(block)).ok()?;
        let header = bytes.get(..HEADER)?;
        let crc = u32::from_le_bytes(header[4..].try_into().ok()?);
        if &header[..4] != MAGIC || crc32fast::hash(&bytes[HEADER..]) != crc {
            return None;
        }
        Self::parse(zstd::decode_all(&bytes[HEADER..]).ok()?)
    }

    fn parse(data: Vec<u8>) -> Option<Self> {
        let mut at = 0;
        let rows = usize::try_from(get(&data, &mut at)?).ok()?;
        if rows > data.len() {
            return None;
        }
        let mut timestamps = Vec::with_capacity(rows);
        let mut previous = 0i64;
        for _ in 0..rows {
            let raw = get(&data, &mut at)?;
            previous = previous.wrapping_add((raw >> 1) as i64 ^ -((raw & 1) as i64));
            timestamps.push(previous);
        }
        let mut lengths = Vec::with_capacity(rows);
        for _ in 0..rows {
            lengths.push(u32::try_from(get(&data, &mut at)?).ok()?);
        }
        let count = usize::try_from(get(&data, &mut at)?).ok()?;
        let mut words = Vec::with_capacity(count.min(data.len()));
        for _ in 0..count {
            let len = usize::try_from(get(&data, &mut at)?).ok()?;
            let word = at..at.checked_add(len)?;
            std::str::from_utf8(data.get(word.clone())?).ok()?;
            at = word.end;
            let postings = get(&data, &mut at)?;
            words.push((word, at, postings));
            for _ in 0..postings {
                get(&data, &mut at)?;
                get(&data, &mut at)?;
            }
        }
        Some(Self {
            timestamps,
            lengths,
            words,
            data,
        })
    }

    /// How often each row's body contains `needle`, which must be folded and
    /// hold no whitespace.
    pub fn occurrences(&self, needle: &str) -> Result<Vec<u32>> {
        let corrupt = || Error::Internal("corrupt term index".into());
        let mut out = vec![0u32; self.timestamps.len()];
        for (word, start, postings) in &self.words {
            let word = std::str::from_utf8(&self.data[word.clone()]).map_err(|_| corrupt())?;
            let within = word.matches(needle).count() as u32;
            if within == 0 {
                continue;
            }
            let (mut at, mut row) = (*start, 0u64);
            for _ in 0..*postings {
                row += get(&self.data, &mut at).ok_or_else(corrupt)?;
                let times = get(&self.data, &mut at).ok_or_else(corrupt)?;
                let slot = usize::try_from(row).ok().and_then(|r| out.get_mut(r));
                *slot.ok_or_else(corrupt)? += within * times as u32;
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn counts_match_the_bodies_and_damage_is_noticed() {
        let bodies = [
            "Timeout timeout retry",
            "",
            "upstream TIMEOUTS, then timeout",
            "Überlauf  timeouttimeout",
        ];
        let mut builder = TermIndexBuilder::default();
        for (i, body) in bodies.iter().enumerate() {
            builder.push(10 - i as i64, body);
        }
        let dir = tempfile::tempdir().unwrap();
        let block = dir.path().join("b.parquet");
        let mut bytes = builder.finish();
        std::fs::write(path_of(&block), &bytes).unwrap();
        let index = TermIndex::load(&block).unwrap();
        assert_eq!(index.timestamps, [10, 9, 8, 7]);
        assert_eq!(index.lengths, [3, 0, 4, 2]);
        for needle in ["timeout", "out", "überlauf", "absent", ","] {
            let want: Vec<u32> = bodies
                .iter()
                .map(|b| crate::text::fold_case(b).matches(needle).count() as u32)
                .collect();
            assert_eq!(index.occurrences(needle).unwrap(), want, "{needle}");
        }
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(path_of(&block), &bytes).unwrap();
        assert!(TermIndex::load(&block).is_none());
    }
}
