//! Optional per-block word index of a log block, in a `.terms` file beside it.
//!
//! A term is a whitespace-delimited word of a case-folded body, held with the
//! rows it is in and its position among their words. A needle with no whitespace
//! can only occur inside one word, so how often each row contains it follows
//! exactly from the words, with no body read; so does whether words are near each
//! other. A phrase matches as a substring, spacing included, so positions only
//! narrow the rows whose bodies have to be read.

use super::block_filter::{read_for, Source};
use crate::error::{Error, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const MAGIC: &[u8; 4] = b"PQT2";
/// Magic, then the CRC32 of the rest.
const HEADER: usize = 8;
/// What the file of a block too large to index holds, so it is not tried again.
const TOO_LARGE: &[u8] = b"PQT0";
/// Word occurrences a block may have and still be indexed.
// shortcut: the index is built in memory, at least 8 bytes an occurrence.
// Sorted runs spilled to disk would lift this.
const MAX_OCCURRENCES: usize = 16_000_000;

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
pub(super) struct TermIndexBuilder {
    /// Occurrences still allowed; the builder is emptied when they run out.
    left: Option<usize>,
    /// Per word: `(row, position)`, ascending.
    terms: HashMap<String, Vec<(u32, u32)>>,
    timestamps: Vec<i64>,
    lengths: Vec<u32>,
}

impl Default for TermIndexBuilder {
    fn default() -> Self {
        Self::with_limit(MAX_OCCURRENCES)
    }
}

impl TermIndexBuilder {
    fn with_limit(occurrences: usize) -> Self {
        Self {
            left: Some(occurrences),
            terms: Default::default(),
            timestamps: Vec::new(),
            lengths: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, timestamp_ns: i64, body: &str) {
        let Some(left) = self.left else {
            return;
        };
        let row = self.timestamps.len() as u32;
        let folded = crate::text::fold_case(body);
        let mut length = 0;
        for word in folded.split_whitespace() {
            if let Some(at) = self.terms.get_mut(word) {
                at.push((row, length));
            } else {
                self.terms.insert(word.to_string(), vec![(row, length)]);
            }
            length += 1;
        }
        self.timestamps.push(timestamp_ns);
        self.lengths.push(length);
        self.left = left.checked_sub(length as usize);
        if self.left.is_none() {
            *self = Self {
                left: None,
                ..Self::with_limit(0)
            };
        }
    }

    /// The file contents; empty when they could not be compressed.
    pub(super) fn finish(self) -> Vec<u8> {
        if self.left.is_none() {
            return TOO_LARGE.to_vec();
        }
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
        for (word, at) in terms {
            put(&mut body, word.len() as u64);
            body.extend_from_slice(word.as_bytes());
            let rows = at.chunk_by(|a, b| a.0 == b.0);
            put(&mut body, rows.clone().count() as u64);
            let mut previous = 0;
            for in_row in rows {
                let row = in_row[0].0;
                put(&mut body, u64::from(row - previous));
                previous = row;
                put(&mut body, in_row.len() as u64);
                let mut last = 0;
                for &(_, position) in in_row {
                    put(&mut body, u64::from(position - last));
                    last = position;
                }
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

/// Whether the file has this version's header and its contents match it.
fn checked(bytes: &[u8]) -> bool {
    bytes
        .split_at_checked(HEADER)
        .is_some_and(|(header, body)| {
            header[..4] == *MAGIC && header[4..] == crc32fast::hash(body).to_le_bytes()
        })
}

impl TermIndex {
    /// Whether nothing is left to write: the block's index reads back, or the
    /// block was found too large to have one.
    pub fn is_settled(block: &Path, source: Source) -> bool {
        read_for(&path_of(block), source).is_some_and(|bytes| bytes == TOO_LARGE || checked(&bytes))
    }

    /// The index of the block, `None` when there is none or it is not intact.
    pub fn load(block: &Path, source: Source) -> Option<Self> {
        let bytes = read_for(&path_of(block), source)?;
        if !checked(&bytes) {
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
                for _ in 0..get(&data, &mut at)? {
                    get(&data, &mut at)?;
                }
            }
        }
        Some(Self {
            timestamps,
            lengths,
            words,
            data,
        })
    }

    fn word(&self, range: &std::ops::Range<usize>) -> Result<&str> {
        std::str::from_utf8(&self.data[range.clone()]).map_err(|_| corrupt())
    }

    /// Calls `each` with every row of the word whose postings start at `at`, and
    /// the positions it has there.
    fn rows_of(
        &self,
        mut at: usize,
        postings: u64,
        mut each: impl FnMut(usize, &[u32]),
    ) -> Result<()> {
        let (mut row, mut positions) = (0u64, Vec::new());
        for _ in 0..postings {
            row += get(&self.data, &mut at).ok_or_else(corrupt)?;
            let slot = usize::try_from(row).ok();
            let slot = slot
                .filter(|&r| r < self.timestamps.len())
                .ok_or_else(corrupt)?;
            positions.clear();
            let mut position = 0u64;
            for _ in 0..get(&self.data, &mut at).ok_or_else(corrupt)? {
                position += get(&self.data, &mut at).ok_or_else(corrupt)?;
                positions.push(u32::try_from(position).map_err(|_| corrupt())?);
            }
            each(slot, &positions);
        }
        Ok(())
    }

    /// `(row, position)` of every word `keep` accepts, ascending.
    fn places(&self, keep: impl Fn(&str) -> bool) -> Result<Vec<(usize, u32)>> {
        let mut out = Vec::new();
        for (word, at, postings) in &self.words {
            if keep(self.word(word)?) {
                self.rows_of(*at, *postings, |row, positions| {
                    out.extend(positions.iter().map(|&p| (row, p)));
                })?;
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// How often each row's body contains `needle`, which must be folded and
    /// hold no whitespace.
    pub fn occurrences(&self, needle: &str) -> Result<Vec<u32>> {
        let mut out = vec![0u32; self.timestamps.len()];
        for (word, at, postings) in &self.words {
            let within = self.word(word)?.matches(needle).count() as u32;
            if within != 0 {
                self.rows_of(*at, *postings, |row, positions| {
                    out[row] += within * positions.len() as u32;
                })?;
            }
        }
        Ok(out)
    }

    /// The rows whose body may contain `phrase`, which must be folded and hold at
    /// least one word: its words stand next to each other, the first ending a
    /// word and the last starting one. The spacing is for the caller to check.
    pub fn phrase_candidates(&self, phrase: &str) -> Result<Vec<u64>> {
        let parts: Vec<&str> = phrase.split_whitespace().collect();
        let mut starts: Option<Vec<(usize, u32)>> = None;
        for (i, part) in parts.iter().enumerate() {
            let last = i + 1 == parts.len();
            let places = self.places(|word| match (i, last) {
                (0, true) => word.contains(part),
                (0, false) => word.ends_with(part),
                (_, true) => word.starts_with(part),
                _ => word == *part,
            })?;
            let shifted = places
                .into_iter()
                .filter_map(|(row, p)| Some((row, p.checked_sub(i as u32)?)));
            starts = Some(match starts {
                None => shifted.collect(),
                Some(starts) => shifted
                    .filter(|at| starts.binary_search(at).is_ok())
                    .collect(),
            });
        }
        let mut rows: Vec<u64> = starts
            .into_iter()
            .flatten()
            .map(|(row, _)| row as u64)
            .collect();
        rows.dedup();
        Ok(rows)
    }

    /// Whether each row holds `words` in order as whole words with at most `slop`
    /// words between them.
    pub fn near(&self, words: &[String], slop: u32) -> Result<Vec<bool>> {
        let places = words
            .iter()
            .map(|w| self.places(|word| word == w))
            .collect::<Result<Vec<_>>>()?;
        Ok((0..self.timestamps.len())
            .map(|row| {
                let lists: Vec<Vec<u32>> = places
                    .iter()
                    .map(|list| {
                        let from = list.partition_point(|at| at.0 < row);
                        let in_row = list[from..].iter().take_while(|at| at.0 == row);
                        in_row.map(|at| at.1).collect()
                    })
                    .collect();
                let lists: Vec<&[u32]> = lists.iter().map(Vec::as_slice).collect();
                crate::text::ordered_within(&lists, slop)
            })
            .collect())
    }
}

fn corrupt() -> Error {
    Error::Internal("corrupt term index".into())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const SOURCE: Source = Source {
        size: 7,
        crc: Some(1),
    };
    const OTHER: Source = Source {
        size: 7,
        crc: Some(2),
    };

    #[test]
    fn a_block_over_the_limit_is_left_unindexed() {
        let mut builder = TermIndexBuilder::with_limit(3);
        for body in ["one two", "three four", "five"] {
            builder.push(1, body);
        }
        assert!(builder.terms.is_empty());
        let dir = tempfile::tempdir().unwrap();
        let block = dir.path().join("b.parquet");
        std::fs::write(&block, b"parquet").unwrap();
        crate::storage::block_filter::store(&path_of(&block), SOURCE, &builder.finish());
        assert!(TermIndex::load(&block, SOURCE).is_none());
        assert!(TermIndex::is_settled(&block, SOURCE));
        assert!(!TermIndex::is_settled(&block, OTHER));
    }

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
        crate::storage::block_filter::store(&path_of(&block), SOURCE, &bytes);
        assert!(
            TermIndex::load(&block, OTHER).is_none(),
            "another block's file"
        );
        let index = TermIndex::load(&block, SOURCE).unwrap();
        assert_eq!(index.timestamps, [10, 9, 8, 7]);
        assert_eq!(index.lengths, [3, 0, 4, 2]);
        for needle in ["timeout", "out", "überlauf", "absent", ","] {
            let want: Vec<u32> = bodies
                .iter()
                .map(|b| crate::text::fold_case(b).matches(needle).count() as u32)
                .collect();
            assert_eq!(index.occurrences(needle).unwrap(), want, "{needle}");
        }
        let folded: Vec<String> = bodies.iter().map(|b| crate::text::fold_case(b)).collect();
        for phrase in [
            "timeout retry",
            "timeouts, then",
            "out then",
            " timeout",
            "then  timeout",
        ] {
            let candidates = index.phrase_candidates(phrase).unwrap();
            for (row, body) in folded.iter().enumerate() {
                if body.contains(phrase) {
                    assert!(candidates.contains(&(row as u64)), "{phrase} row {row}");
                }
            }
        }
        assert!(index.phrase_candidates("retry timeout").unwrap().is_empty());
        for (words, slop) in [
            (vec!["timeout", "retry"], 0),
            (vec!["timeout", "retry"], 1),
            (vec!["upstream", "timeout"], 1),
            (vec!["upstream", "timeout"], 2),
            (vec!["timeout", "timeout"], 0),
            (vec!["retry", "timeout"], 9),
        ] {
            let words: Vec<String> = words.into_iter().map(String::from).collect();
            let want: Vec<bool> = bodies
                .iter()
                .map(|b| crate::text::within(b, &words, slop))
                .collect();
            assert_eq!(index.near(&words, slop).unwrap(), want, "{words:?} {slop}");
        }

        *bytes.last_mut().unwrap() ^= 1;
        crate::storage::block_filter::store(&path_of(&block), SOURCE, &bytes);
        assert!(TermIndex::load(&block, SOURCE).is_none());
    }
}
