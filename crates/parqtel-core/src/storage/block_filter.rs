//! One bloom filter per log or metric block, in a small file beside it, so a
//! block can be ruled out without opening it.
//!
//! A log block's holds its body trigrams, trace ids and attribute pairs; span
//! ids are left to the footer. A metric block's holds its metric names and
//! label pairs. Terms are hashed as in [`super::log_index`]. The file is only a
//! hint: without it, or when it does not look right, the footer is asked.

use super::log_index::{necessary_terms, pair_hash, probes};
use super::scanner::LogColumnPrefilter;
use super::series_index::{SeriesSelector, SeriesTable};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"PQF2";
/// Magic, log2 of the size in bits, then the CRC32 of the bits.
const HEADER: usize = 9;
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
pub(super) fn encode<'a>(terms: impl ExactSizeIterator<Item = &'a u64>) -> Vec<u8> {
    let bits_log2 = ((terms.len().max(1) * BITS_PER_TERM)
        .next_power_of_two()
        .trailing_zeros() as u8)
        .clamp(MIN_BITS_LOG2, MAX_BITS_LOG2);
    let mut out = vec![0u8; HEADER + (1usize << bits_log2) / 8];
    out[..4].copy_from_slice(MAGIC);
    out[4] = bits_log2;
    for term in terms {
        for p in probes(*term, bits_log2) {
            out[HEADER + p / 8] |= 1 << (p % 8);
        }
    }
    let crc = crc32fast::hash(&out[HEADER..]);
    out[5..HEADER].copy_from_slice(&crc.to_le_bytes());
    out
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
    encode(terms.iter())
}

/// Writes the filter of a block already in place. A failure costs speed only.
pub fn write(block: &Path, contents: &[u8]) {
    if contents.is_empty() {
        return;
    }
    let path = path_of(block);
    let tmp = path.with_extension("tmp");
    let written = std::fs::write(&tmp, contents).and_then(|()| std::fs::rename(&tmp, &path));
    if let Err(e) = written.map_err(crate::error::Error::Io).and_then(|()| {
        // Other nodes of a shared bucket read it from there.
        crate::storage::block_store::store().publish_filter(block)
    }) {
        tracing::warn!(path = %path.display(), error = %e, "block filter not written");
    }
}

/// The bits of the filter file and their size, `None` when the file is missing
/// or not intact: only an intact filter may rule a block out.
fn load(block: &Path) -> Option<(u8, Vec<u8>)> {
    let mut bytes = std::fs::read(path_of(block)).ok()?;
    let header = bytes.get(..HEADER)?;
    let bits_log2 = header[4];
    let crc = u32::from_le_bytes(header[5..].try_into().ok()?);
    let intact = &header[..4] == MAGIC
        && (MIN_BITS_LOG2..=MAX_BITS_LOG2).contains(&bits_log2)
        && bytes.len() == HEADER + (1usize << bits_log2) / 8
        && crc32fast::hash(&bytes[HEADER..]) == crc;
    intact.then(|| {
        bytes.drain(..HEADER);
        (bits_log2, bytes)
    })
}

fn holds_all((bits_log2, bits): &(u8, Vec<u8>), terms: &[u64]) -> bool {
    terms.iter().all(|term| {
        probes(*term, *bits_log2)
            .iter()
            .all(|p| bits[p / 8] & (1 << (p % 8)) != 0)
    })
}

/// Whether the filter proves the block holds no row meeting `pre`.
pub fn rules_out(block: &Path, pre: &LogColumnPrefilter) -> bool {
    let terms = necessary_terms(pre, false);
    if terms.is_empty() {
        return false;
    }
    load(block).is_some_and(|filter| !holds_all(&filter, &terms))
}

/// Whether the filter proves the block holds no series of `metric` that any of
/// `selectors` wants. An empty `metric` means every metric.
pub fn rules_out_series(block: &Path, metric: &str, selectors: &[SeriesSelector]) -> bool {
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
    load(block).is_some_and(|filter| terms.iter().all(|t| !holds_all(&filter, t)))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::models::logs::LogRecord;
    use crate::storage::log_index::LogIndexBuilder;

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
        assert!(!rules_out(&block, &absent), "no file, no verdict");

        write(&block, &filter);
        assert!(rules_out(&block, &absent));
        assert!(!rules_out(&block, &body("declined")));
        assert!(!rules_out(&block, &pair("trace_id", &"01".repeat(16))));
        assert!(rules_out(&block, &pair("trace_id", &"0f".repeat(16))));
        // Span ids are not held, so they are never ruled out here.
        assert!(!rules_out(&block, &pair("span_id", &"0f".repeat(8))));

        std::fs::write(path_of(&block), &filter[..filter.len() - 1]).unwrap();
        assert!(!rules_out(&block, &absent), "a short file is ignored");
        let mut damaged = filter.clone();
        *damaged.last_mut().unwrap() ^= 1;
        std::fs::write(path_of(&block), &damaged).unwrap();
        assert!(!rules_out(&block, &absent), "a damaged file is ignored");
    }
}
