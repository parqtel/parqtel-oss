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
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"PQF1";
const HEADER: u64 = 5;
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
    let mut out = vec![0u8; HEADER as usize + (1usize << bits_log2) / 8];
    out[..4].copy_from_slice(MAGIC);
    out[4] = bits_log2;
    for term in terms {
        for p in probes(*term, bits_log2) {
            out[HEADER as usize + p / 8] |= 1 << (p % 8);
        }
    }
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

/// Filters up to this size are read whole; larger ones bit by bit.
const WHOLE: u64 = 64 << 10;

fn holds_all(file: &mut File, terms: &[u64], whole: &mut Vec<u8>) -> std::io::Result<bool> {
    let len = file.metadata()?.len();
    let mut header = [0u8; HEADER as usize];
    whole.clear();
    if len <= WHOLE {
        file.read_to_end(whole)?;
        let Some(start) = whole.get(..HEADER as usize) else {
            return Ok(true);
        };
        header.copy_from_slice(start);
    } else {
        file.read_exact(&mut header)?;
    }
    let bits_log2 = header[4];
    let sized = (MIN_BITS_LOG2..=MAX_BITS_LOG2).contains(&bits_log2)
        && len == HEADER + (1u64 << bits_log2) / 8;
    if &header[..4] != MAGIC || !sized {
        return Ok(true);
    }
    for term in terms {
        for p in probes(*term, bits_log2) {
            let at = HEADER as usize + p / 8;
            let byte = match whole.get(at) {
                Some(byte) => *byte,
                None => {
                    let mut byte = [0u8];
                    file.seek(SeekFrom::Start(at as u64))?;
                    file.read_exact(&mut byte)?;
                    byte[0]
                }
            };
            if byte & (1 << (p % 8)) == 0 {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Whether the filter proves the block holds no row meeting `pre`.
pub fn rules_out(block: &Path, pre: &LogColumnPrefilter) -> bool {
    let terms = necessary_terms(pre, false);
    if terms.is_empty() {
        return false;
    }
    let Ok(mut file) = File::open(path_of(block)) else {
        return false;
    };
    matches!(holds_all(&mut file, &terms, &mut Vec::new()), Ok(false))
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
    let Ok(mut file) = File::open(path_of(block)) else {
        return false;
    };
    let mut whole = Vec::new();
    terms.iter().all(|terms| {
        whole.clear();
        matches!(file.seek(SeekFrom::Start(0)), Ok(0))
            && matches!(holds_all(&mut file, terms, &mut whole), Ok(false))
    })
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
    }
}
