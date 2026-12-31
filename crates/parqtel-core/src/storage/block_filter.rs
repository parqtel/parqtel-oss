//! One bloom filter per log or metric block, in a small file beside it, so a
//! block can be ruled out without opening it.
//!
//! A log block's holds its body trigrams, trace ids and attribute pairs; span
//! ids are left to the footer. A metric block's holds its metric names and
//! label pairs. Terms are hashed as in [`super::log_index`]. The file is only a
//! hint: without it, or when it does not look right, the footer is asked.
//!
//! Every index file beside a block starts with that block's [`Source`], so a
//! file written for another block is not believed.

use super::log_index::{necessary_terms, pair_hash, probes};
use super::scanner::LogColumnPrefilter;
use super::series_index::{SeriesSelector, SeriesTable};
use std::io::Write;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"PQF3";
/// Magic, log2 of the size in bits, the block's records and body words, then the
/// CRC32 of everything but itself.
const HEADER: usize = 25;
const CRC_AT: usize = HEADER - 4;
const BITS_PER_TERM: usize = 10;
const MIN_BITS_LOG2: u8 = 9;
/// 2 MiB at most.
const MAX_BITS_LOG2: u8 = 24;

/// The filter file of the block at `block`.
pub fn path_of(block: &Path) -> PathBuf {
    let mut name = block.as_os_str().to_os_string();
    name.push(".filter");
    name.into()
}

/// The file contents for a block holding `terms`.
pub(super) fn encode<'a>(
    terms: impl ExactSizeIterator<Item = &'a u64>,
    records: u64,
    words: u64,
) -> Vec<u8> {
    let bits_log2 = ((terms.len().max(1) * BITS_PER_TERM)
        .next_power_of_two()
        .trailing_zeros() as u8)
        .clamp(MIN_BITS_LOG2, MAX_BITS_LOG2);
    let mut out = vec![0u8; HEADER + (1usize << bits_log2) / 8];
    out[..4].copy_from_slice(MAGIC);
    out[4] = bits_log2;
    out[5..13].copy_from_slice(&records.to_le_bytes());
    out[13..CRC_AT].copy_from_slice(&words.to_le_bytes());
    for term in terms {
        for p in probes(*term, bits_log2) {
            out[HEADER + p / 8] |= 1 << (p % 8);
        }
    }
    let crc = checksum(&out);
    out[CRC_AT..HEADER].copy_from_slice(&crc.to_le_bytes());
    out
}

/// The files that live and die with the block at `block`.
pub fn sidecars_of(block: &Path) -> [PathBuf; 3] {
    [
        path_of(block),
        super::term_index::path_of(block),
        super::attr_index::path_of(block),
    ]
}

/// Writes the files a log block's index yields.
pub fn write_log(block: &Path, source: Source, index: &super::log_index::LogIndexTable) {
    write(block, source, &index.block_filter);
    store(&super::term_index::path_of(block), source, &index.terms);
    store(&super::attr_index::path_of(block), source, &index.attrs);
}

/// The label a metric's name is held under; no series carries it as a label.
const METRIC: &str = "__name__";

/// The file contents for a metric block laid out as `table`.
pub fn of_series(table: &SeriesTable) -> Vec<u8> {
    let mut terms = std::collections::HashSet::new();
    for name in table.stored_metric_names() {
        terms.insert(pair_hash(METRIC, name));
    }
    for series in 0..table.series_count() {
        let pairs = table.label_ids(series).unwrap_or_default();
        for pair in pairs.as_chunks::<2>().0 {
            match (table.string(pair[0]), table.string(pair[1])) {
                (Some(name), Some(value)) => terms.insert(pair_hash(name, value)),
                // A table that cannot be read gets no filter.
                _ => return Vec::new(),
            };
        }
    }
    encode(terms.iter(), 0, 0)
}

/// Writes the filter of a block already in place. A failure costs speed only.
pub fn write(block: &Path, source: Source, contents: &[u8]) {
    store(&path_of(block), source, contents);
}

/// Which block an index file was written for.
#[derive(Debug, Clone, Copy)]
pub struct Source {
    pub size: u64,
    /// CRC32 of the block, where it is known.
    pub crc: Option<u32>,
}

/// Version, the block's size, whether its CRC is known, the CRC, and the
/// analyzer the file's words were cut with.
const BINDING: usize = 21;
const BINDING_MAGIC: &[u8; 4] = b"PQB2";

impl Source {
    fn binding(self) -> [u8; BINDING] {
        let mut out = [0; BINDING];
        out[..4].copy_from_slice(BINDING_MAGIC);
        out[4..12].copy_from_slice(&self.size.to_le_bytes());
        out[12] = u8::from(self.crc.is_some());
        out[13..17].copy_from_slice(&self.crc.unwrap_or(0).to_le_bytes());
        out[17..].copy_from_slice(&crate::text::ANALYZER.to_le_bytes());
        out
    }

    /// Whether a file starting with `header` is for this block. Without a CRC of
    /// its own, a block can only be told apart by size.
    fn matches(self, header: &[u8]) -> bool {
        let want = self.binding();
        let block = if self.crc.is_some() { 17 } else { 12 };
        header.len() == BINDING && header[..block] == want[..block] && header[17..] == want[17..]
    }
}

/// The contents of an index file written for `source`.
pub(super) fn read_for(path: &Path, source: Source) -> Option<Vec<u8>> {
    let mut bytes = std::fs::read(path).ok()?;
    if !source.matches(bytes.get(..BINDING)?) {
        return None;
    }
    bytes.drain(..BINDING);
    Some(bytes)
}

pub(super) fn store(path: &Path, source: Source, contents: &[u8]) {
    if contents.is_empty() {
        return;
    }
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let written = std::fs::File::create(&tmp)
        .and_then(|mut file| {
            file.write_all(&source.binding())?;
            file.write_all(contents)
        })
        .and_then(|()| std::fs::rename(&tmp, path));
    if let Err(e) = written.map_err(crate::error::Error::Io).and_then(|()| {
        // Other nodes of a shared bucket read it from there.
        crate::storage::block_store::store().publish_sidecar(path)
    }) {
        tracing::warn!(path = %path.display(), error = %e, "block index file not written");
    }
}

fn checksum(file: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&file[..CRC_AT]);
    hasher.update(&file[HEADER..]);
    hasher.finalize()
}

struct Filter {
    bits_log2: u8,
    records: u64,
    words: u64,
    bits: Vec<u8>,
}

/// Whether the block has a filter file that reads back.
pub fn is_intact(block: &Path, source: Source) -> bool {
    load(block, source).is_some()
}

/// The filter of the block, `None` when the file is missing or not intact: only
/// an intact filter may rule a block out.
fn load(block: &Path, source: Source) -> Option<Filter> {
    let mut bytes = read_for(&path_of(block), source)?;
    let header = bytes.get(..HEADER)?;
    let bits_log2 = header[4];
    let records = u64::from_le_bytes(header[5..13].try_into().ok()?);
    let words = u64::from_le_bytes(header[13..CRC_AT].try_into().ok()?);
    let crc = u32::from_le_bytes(header[CRC_AT..].try_into().ok()?);
    let intact = &header[..4] == MAGIC
        && (MIN_BITS_LOG2..=MAX_BITS_LOG2).contains(&bits_log2)
        && bytes.len() == HEADER + (1usize << bits_log2) / 8
        && checksum(&bytes) == crc;
    intact.then(|| {
        bytes.drain(..HEADER);
        Filter {
            bits_log2,
            records,
            words,
            bits: bytes,
        }
    })
}

fn holds_all(filter: &Filter, terms: &[u64]) -> bool {
    terms.iter().all(|term| {
        probes(*term, filter.bits_log2)
            .iter()
            .all(|p| filter.bits[p / 8] & (1 << (p % 8)) != 0)
    })
}

/// The records and body words of a log block that provably holds none of
/// `needles` in any body, `None` when it might hold one. Needles are folded.
pub fn without_words(block: &Path, source: Source, needles: &[String]) -> Option<(u64, u64)> {
    let terms: Vec<Vec<u64>> = needles
        .iter()
        .map(|needle| {
            necessary_terms(
                &LogColumnPrefilter {
                    body_contains_lower: vec![needle.clone()],
                    ..Default::default()
                },
                false,
            )
        })
        .collect();
    if terms.iter().any(Vec::is_empty) {
        return None;
    }
    let filter = load(block, source)?;
    (!terms.iter().any(|t| holds_all(&filter, t))).then_some((filter.records, filter.words))
}

/// Whether the filter proves the block holds no row meeting `pre`.
pub fn rules_out(block: &Path, source: Source, pre: &LogColumnPrefilter) -> bool {
    let terms = necessary_terms(pre, false);
    if terms.is_empty() {
        return false;
    }
    load(block, source).is_some_and(|filter| !holds_all(&filter, &terms))
}

/// Whether the filter proves the block holds no series of `metric` that any of
/// `selectors` wants. An empty `metric` means every metric.
pub fn rules_out_series(
    block: &Path,
    source: Source,
    metric: &str,
    selectors: &[SeriesSelector],
) -> bool {
    let name = (!metric.is_empty()).then(|| pair_hash(METRIC, metric));
    let terms: Vec<Vec<u64>> = selectors
        .iter()
        .map(|selector| {
            let pairs = selector
                .equals
                .iter()
                .filter(|(_, value)| !value.is_empty());
            name.into_iter()
                .chain(pairs.map(|(name, value)| pair_hash(name, value)))
                .collect()
        })
        .collect();
    if terms.is_empty() || terms.iter().any(Vec::is_empty) {
        return false;
    }
    load(block, source).is_some_and(|filter| terms.iter().all(|t| !holds_all(&filter, t)))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn source(size: u64, crc: u32) -> Source {
        Source {
            size,
            crc: Some(crc),
        }
    }
    use crate::models::logs::LogRecord;
    use crate::storage::log_index::LogIndexBuilder;

    #[test]
    fn a_file_cut_with_another_analyzer_is_not_believed() {
        let source = Source {
            size: 7,
            crc: Some(1),
        };
        let mut header = source.binding();
        assert!(source.matches(&header));
        header[BINDING - 1] ^= 1;
        assert!(!source.matches(&header));
    }

    #[test]
    fn rules_out_only_what_the_block_cannot_hold() {
        let mut builder = LogIndexBuilder::new();
        let record: LogRecord = serde_json::from_value(serde_json::json!({
            "timestamp_ns": 1, "observed_timestamp_ns": 1, "severity_number": 9,
            "severity_text": "INFO", "body": "Payment declined", "attributes": {},
            "resource_attributes": {}, "trace_id": [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
            "span_id": [2, 2, 2, 2, 2, 2, 2, 2], "flags": 0,
            "scope_name": "", "scope_version": ""
        }))
        .unwrap();
        builder.push_record(&record);
        let filter = builder.finish().block_filter;
        let dir = tempfile::tempdir().unwrap();
        let block = dir.path().join("b.parquet");
        let body = |needle: &str| LogColumnPrefilter {
            body_contains_lower: vec![needle.into()],
            ..Default::default()
        };
        let pair = |name: &str, value: &str| LogColumnPrefilter {
            attr_equals: vec![(name.into(), value.into())],
            ..Default::default()
        };
        let absent = body("timeout");
        assert!(
            !rules_out(&block, source(7, 1), &absent),
            "no file, no verdict"
        );

        write(&block, source(7, 1), &filter);
        assert!(!rules_out(&block, source(8, 1), &absent), "another size");
        assert!(!rules_out(&block, source(7, 2), &absent), "another block");
        assert!(rules_out(&block, source(7, 1), &absent));
        assert!(!rules_out(&block, source(7, 1), &body("declined")));
        assert!(!rules_out(
            &block,
            source(7, 1),
            &pair("trace_id", &"01".repeat(16))
        ));
        assert!(rules_out(
            &block,
            source(7, 1),
            &pair("trace_id", &"0f".repeat(16))
        ));
        // Span ids are not held, so they are never ruled out here.
        assert!(!rules_out(
            &block,
            source(7, 1),
            &pair("span_id", &"0f".repeat(8))
        ));

        write(&block, source(7, 1), &filter[..filter.len() - 1]);
        assert!(
            !rules_out(&block, source(7, 1), &absent),
            "a short file is ignored"
        );
        let mut damaged = filter.clone();
        *damaged.last_mut().unwrap() ^= 1;
        write(&block, source(7, 1), &damaged);
        assert!(
            !rules_out(&block, source(7, 1), &absent),
            "a damaged file is ignored"
        );
    }
}
