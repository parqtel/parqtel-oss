//! Exact row lists of a log block's attribute values, in a `.attrs` file beside
//! it, so a `name = value` filter reads only the rows that can match.
//!
//! A row is listed under every `name = value` pair its attributes or resource
//! attributes hold. A filter on a bare name reads the record's attribute first
//! and the resource only without one, so a list is *exact* for it unless some
//! row holds the value in the resource and another one in its attributes.
//! A name with too many values in a block is not listed at all, and a block
//! whose lists would grow past a fixed size drops its biggest names. One whose
//! names and values alone are too many is marked as having no lists. Names
//! longer than a listed pair are never stored, and never looked up.

use super::block_filter::{read_for, Source};
use crate::labels::LabelSet;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"PQA1";
/// Magic, then the CRC32 of the rest.
const HEADER: usize = 8;
/// Distinct values of one name a block lists. Past this the name is left to the
/// skip index: identifiers would cost as much as they save.
const MAX_VALUES: usize = 1_000;
/// Longest `name` plus `value` listed.
const MAX_PAIR_BYTES: usize = 256;
/// Row numbers one block lists, over all names: 64 MB of them while it is built.
// shortcut: names on most rows of a very large compacted block are not listed.
// Lists spilled to disk, or one per row range, would lift this.
const MAX_ENTRIES: usize = 16_000_000;
/// Text of the names and values held while a block is built, each charged
/// [`ENTRY_BYTES`] more for its place in a map.
const MAX_DICTIONARY_BYTES: usize = 32 << 20;
const ENTRY_BYTES: usize = 64;
/// What the file of a block with no lists holds, so it is not tried again.
const TOO_LARGE: &[u8] = b"PQA0";

/// The index file of the block at `block`.
pub fn path_of(block: &Path) -> PathBuf {
    let mut name = block.as_os_str().to_os_string();
    name.push(".attrs");
    name.into()
}

#[derive(Default)]
struct Rows {
    rows: Vec<u32>,
    /// Some row holds this pair in its resource and another value in its
    /// attributes.
    shadowed: bool,
}

#[derive(Default)]
struct Name {
    values: HashMap<String, Rows>,
    entries: usize,
    /// Dictionary bytes its values are charged.
    value_bytes: usize,
}

/// Collects a block's pairs, row by row.
pub(super) struct AttrIndexBuilder {
    /// Per name. `None` once the name is no longer listed.
    names: HashMap<String, Option<Name>>,
    rows: u32,
    entries: usize,
    dictionary_bytes: usize,
    max_entries: usize,
    max_dictionary_bytes: usize,
    /// The dictionary outgrew its limit: nothing is collected any more.
    gave_up: bool,
}

impl Default for AttrIndexBuilder {
    fn default() -> Self {
        Self::with_limits(MAX_ENTRIES, MAX_DICTIONARY_BYTES)
    }
}

impl AttrIndexBuilder {
    pub(super) fn push(&mut self, attributes: &LabelSet, resource: &LabelSet) {
        let row = self.rows;
        self.rows += 1;
        for (name, value) in attributes.iter() {
            self.add(name, value, row, false);
        }
        for (name, value) in resource.iter() {
            let shadowed = attributes.get(name).is_some_and(|v| v != value);
            self.add(name, value, row, shadowed);
        }
    }

    fn with_limits(max_entries: usize, max_dictionary_bytes: usize) -> Self {
        Self {
            names: HashMap::new(),
            rows: 0,
            entries: 0,
            dictionary_bytes: 0,
            max_entries,
            max_dictionary_bytes,
            gave_up: false,
        }
    }

    /// Room in the dictionary for `text` bytes more, giving up without it.
    fn charge(&mut self, text: usize) -> bool {
        self.dictionary_bytes += text + ENTRY_BYTES;
        if self.dictionary_bytes > self.max_dictionary_bytes {
            self.gave_up = true;
            self.names = HashMap::new();
        }
        !self.gave_up
    }

    fn add(&mut self, name: &str, value: &str, row: u32, shadowed: bool) {
        if self.gave_up || name.len() > MAX_PAIR_BYTES {
            return;
        }
        if !self.names.contains_key(name) {
            if !self.charge(name.len()) {
                return;
            }
            self.names.insert(name.to_string(), Some(Name::default()));
        }
        let Some(slot) = self.names.get_mut(name) else {
            return;
        };
        let Some(listed) = slot else {
            return;
        };
        if !listed.values.contains_key(value) {
            if listed.values.len() >= MAX_VALUES || name.len() + value.len() > MAX_PAIR_BYTES {
                self.entries -= listed.entries;
                self.dictionary_bytes -= listed.value_bytes;
                *slot = None;
                return;
            }
            listed.value_bytes += value.len() + ENTRY_BYTES;
            listed.values.insert(value.to_string(), Rows::default());
            if !self.charge(value.len()) {
                return;
            }
        }
        // `charge` borrowed the whole builder.
        let Some(Some(listed)) = self.names.get_mut(name) else {
            return;
        };
        let Some(found) = listed.values.get_mut(value) else {
            return;
        };
        found.shadowed |= shadowed;
        if found.rows.last() == Some(&row) {
            return;
        }
        found.rows.push(row);
        listed.entries += 1;
        self.entries += 1;
        if self.entries > self.max_entries {
            self.drop_biggest();
        }
    }

    fn drop_biggest(&mut self) {
        let biggest = self
            .names
            .values_mut()
            .filter(|slot| slot.is_some())
            .max_by_key(|slot| slot.as_ref().map(|n| n.entries));
        if let Some(listed) = biggest.and_then(Option::take) {
            self.entries -= listed.entries;
            self.dictionary_bytes -= listed.value_bytes;
        }
    }

    /// The file contents; empty when they could not be compressed.
    pub(super) fn finish(self) -> Vec<u8> {
        if self.gave_up {
            return TOO_LARGE.to_vec();
        }
        let mut body = Vec::new();
        put(&mut body, u64::from(self.rows));
        let names: BTreeMap<_, _> = self.names.into_iter().collect();
        put(&mut body, names.len() as u64);
        for (name, listed) in names {
            put_text(&mut body, &name);
            let Some(Name { values, .. }) = listed else {
                body.push(0);
                continue;
            };
            body.push(1);
            put(&mut body, values.len() as u64);
            for (value, found) in values.into_iter().collect::<BTreeMap<_, _>>() {
                put_text(&mut body, &value);
                body.push(u8::from(found.shadowed));
                put(&mut body, found.rows.len() as u64);
                let mut last = 0;
                for row in found.rows {
                    put(&mut body, u64::from(row - last));
                    last = row;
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

fn put(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    put(out, text.len() as u64);
    out.extend_from_slice(text.as_bytes());
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn byte(&mut self) -> Option<u8> {
        let (first, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(*first)
    }

    fn number(&mut self) -> Option<u64> {
        let (mut value, mut shift) = (0u64, 0u32);
        loop {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f).checked_shl(shift)?;
            if byte < 0x80 {
                return Some(value);
            }
            shift += 7;
        }
    }

    fn text(&mut self) -> Option<&'a str> {
        let len = usize::try_from(self.number()?).ok()?;
        let (text, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        std::str::from_utf8(text).ok()
    }

    /// The next list of rows, all below `limit` and ascending.
    fn rows(&mut self, limit: u64, mut each: impl FnMut(u64)) -> Option<()> {
        let count = self.number()?;
        let mut row = 0u64;
        for nth in 0..count {
            let step = self.number()?;
            if nth > 0 && step == 0 {
                return None;
            }
            row = row.checked_add(step)?;
            if row >= limit {
                return None;
            }
            each(row);
        }
        Some(())
    }
}

/// The rows of a block that hold every pair asked for.
pub struct Matching {
    /// Ascending, as half-open ranges.
    pub ranges: Vec<(u64, u64)>,
    /// They are exactly the rows where each bare name resolves to its value.
    pub exact: bool,
}

/// The rows of the block of `rows` records that may hold all of `pairs`, `None`
/// when its file cannot say for any of them.
pub fn matching(
    block: &Path,
    source: Source,
    rows: usize,
    pairs: &[(String, String)],
) -> Option<Matching> {
    let bytes = read_for(&path_of(block), source)?;
    let (header, packed) = bytes.split_at_checked(HEADER)?;
    if header[..4] != *MAGIC || header[4..] != crc32fast::hash(packed).to_le_bytes() {
        return None;
    }
    parse(&zstd::decode_all(packed).ok()?, rows as u64, pairs)
}

/// Whether nothing is left to write: the file reads back, or says the block
/// has no lists.
pub fn is_intact(block: &Path, source: Source) -> bool {
    read_for(&path_of(block), source).is_some_and(|bytes| {
        if bytes == TOO_LARGE {
            return true;
        }
        bytes
            .split_at_checked(HEADER)
            .is_some_and(|(header, body)| {
                header[..4] == *MAGIC && header[4..] == crc32fast::hash(body).to_le_bytes()
            })
    })
}

fn parse(data: &[u8], expected: u64, pairs: &[(String, String)]) -> Option<Matching> {
    let mut read = Reader(data);
    if read.number()? != expected {
        return None;
    }
    // Per pair: its rows once its name is seen listed; `None` while unknown.
    let mut found: Vec<Option<(Vec<u64>, bool)>> = vec![None; pairs.len()];
    let mut seen = vec![false; pairs.len()];
    for _ in 0..read.number()? {
        let name = read.text()?;
        let wanted: Vec<usize> = (0..pairs.len()).filter(|&i| pairs[i].0 == name).collect();
        wanted.iter().for_each(|&i| seen[i] = true);
        if read.byte()? == 0 {
            continue;
        }
        // Listed, so a value without a list is in no row.
        wanted
            .iter()
            .for_each(|&i| found[i] = Some((Vec::new(), false)));
        for _ in 0..read.number()? {
            let value = read.text()?;
            let shadowed = read.byte()? != 0;
            let mut list = Vec::new();
            let hit = wanted.iter().any(|&i| pairs[i].1 == value);
            read.rows(expected, |row| {
                if hit {
                    list.push(row);
                }
            })?;
            for &i in &wanted {
                if pairs[i].1 == value {
                    found[i] = Some((list.clone(), shadowed));
                }
            }
        }
    }
    let mut rows: Option<Vec<u64>> = None;
    let mut exact = true;
    for ((found, seen), (name, _)) in found.into_iter().zip(seen).zip(pairs) {
        // Ids are columns of their own, not attributes, and long names are
        // never stored: the lists say nothing of either.
        if matches!(name.as_str(), "trace_id" | "span_id") || name.len() > MAX_PAIR_BYTES {
            exact = false;
            continue;
        }
        let list = match found {
            Some((list, shadowed)) => {
                exact &= !shadowed;
                list
            }
            // No row has the name at all.
            None if !seen => Vec::new(),
            // Too many values to be listed: this pair narrows nothing.
            None => {
                exact = false;
                continue;
            }
        };
        rows = Some(match rows {
            None => list,
            Some(mut rows) => {
                rows.retain(|r| list.binary_search(r).is_ok());
                rows
            }
        });
    }
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for row in rows? {
        match ranges.last_mut() {
            Some(last) if last.1 == row => last.1 += 1,
            _ => ranges.push((row, row + 1)),
        }
    }
    Some(Matching { ranges, exact })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::try_from_iter(pairs.to_vec()).unwrap()
    }

    type Pairs<'a> = &'a [(&'a str, &'a str)];

    fn body(rows: &[(Pairs, Pairs)]) -> Vec<u8> {
        let mut builder = AttrIndexBuilder::default();
        for (attributes, resource) in rows {
            builder.push(&labels(attributes), &labels(resource));
        }
        zstd::decode_all(&builder.finish()[HEADER..]).unwrap()
    }

    fn ask(data: &[u8], rows: u64, pairs: &[(&str, &str)]) -> Option<(Vec<(u64, u64)>, bool)> {
        let pairs: Vec<_> = pairs
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        parse(data, rows, &pairs).map(|m| (m.ranges, m.exact))
    }

    #[test]
    fn lists_intersect_and_say_when_they_are_exact() {
        let data = body(&[
            (&[("route", "/a"), ("env", "x")], &[]),
            (&[("route", "/b")], &[("env", "x")]),
            (&[("route", "/a")], &[("env", "y")]),
            (&[("route", "/a"), ("zone", "1")], &[("zone", "2")]),
        ]);
        assert_eq!(
            ask(&data, 4, &[("route", "/a")]),
            Some((vec![(0, 1), (2, 4)], true))
        );
        assert_eq!(
            ask(&data, 4, &[("route", "/a"), ("env", "x")]),
            Some((vec![(0, 1)], true))
        );
        assert_eq!(ask(&data, 4, &[("route", "/c")]), Some((vec![], true)));
        assert_eq!(ask(&data, 4, &[("absent", "v")]), Some((vec![], true)));
        // Ids are not listed, so they neither narrow nor empty the answer.
        assert_eq!(ask(&data, 4, &[("trace_id", "ab")]), None);
        assert_eq!(
            ask(&data, 4, &[("trace_id", "ab"), ("route", "/b")]),
            Some((vec![(1, 2)], false))
        );
        // The attribute "1" shadows the resource's "2" on a bare name.
        assert_eq!(ask(&data, 4, &[("zone", "2")]), Some((vec![(3, 4)], false)));
        assert_eq!(ask(&data, 4, &[("zone", "1")]), Some((vec![(3, 4)], true)));
        // A file of another row count answers nothing.
        assert_eq!(ask(&data, 5, &[("route", "/a")]), None);
    }

    #[test]
    fn a_name_with_too_many_values_narrows_nothing() {
        let mut builder = AttrIndexBuilder::default();
        for i in 0..=MAX_VALUES {
            builder.push(&labels(&[("id", &i.to_string()), ("k", "v")]), &labels(&[]));
        }
        let data = zstd::decode_all(&builder.finish()[HEADER..]).unwrap();
        let rows = MAX_VALUES as u64 + 1;
        assert_eq!(ask(&data, rows, &[("id", "3")]), None);
        assert_eq!(
            ask(&data, rows, &[("id", "3"), ("k", "v")]),
            Some((vec![(0, rows)], false))
        );
    }

    #[test]
    fn past_the_size_limit_the_biggest_names_are_dropped() {
        let mut builder = AttrIndexBuilder::with_limits(10, MAX_DICTIONARY_BYTES);
        for i in 0..8 {
            let rare: &[(&str, &str)] = if i == 3 { &[("err", "x")] } else { &[] };
            builder.push(&labels(&[("env", "p")]), &labels(rare));
            builder.push(&labels(&[("pod", "a")]), &labels(&[("env", "p")]));
        }
        assert!(builder.entries <= 10);
        let data = zstd::decode_all(&builder.finish()[HEADER..]).unwrap();
        // "env", on every row, narrows nothing; it must not read as absent.
        assert_eq!(ask(&data, 16, &[("env", "p")]), None);
        assert_eq!(ask(&data, 16, &[("err", "x")]), Some((vec![(6, 7)], true)));
    }

    #[test]
    fn long_names_are_neither_stored_nor_looked_up() {
        let mut builder = AttrIndexBuilder::default();
        for i in 0..500 {
            let long = format!("{i:0300}");
            builder.push(&labels(&[(&long, "v"), ("k", "v")]), &labels(&[]));
        }
        assert_eq!(builder.names.len(), 1);
        let data = zstd::decode_all(&builder.finish()[HEADER..]).unwrap();
        // Not stored, so it must not read as in no row.
        assert_eq!(ask(&data, 500, &[(&format!("{:0300}", 7), "v")]), None);
        assert_eq!(ask(&data, 500, &[("k", "v")]), Some((vec![(0, 500)], true)));
    }

    #[test]
    fn a_dictionary_too_large_leaves_the_block_without_lists() {
        let mut builder = AttrIndexBuilder::with_limits(MAX_ENTRIES, 1_000);
        for i in 0..50 {
            builder.push(&labels(&[(&format!("name{i}"), "v")]), &labels(&[]));
        }
        assert!(builder.names.is_empty());
        let file = builder.finish();
        assert_eq!(file, TOO_LARGE);
        let dir = tempfile::tempdir().unwrap();
        let block = dir.path().join("b.parquet");
        let source = Source { size: 1, crc: None };
        super::super::block_filter::store(&path_of(&block), source, &file);
        // Settled, so backfill leaves it, and it answers nothing.
        assert!(is_intact(&block, source));
        assert!(matching(&block, source, 50, &[("name1".into(), "v".into())]).is_none());
    }

    #[test]
    fn damaged_contents_are_refused() {
        let data = body(&[(&[("k", "v")], &[]), (&[("k", "v")], &[])]);
        assert!(ask(&data, 2, &[("k", "v")]).is_some());
        for cut in 1..data.len() {
            assert_eq!(ask(&data[..cut], 2, &[("k", "v")]), None, "cut at {cut}");
        }
        let mut past = data.clone();
        *past.last_mut().unwrap() = 9;
        assert_eq!(ask(&past, 2, &[("k", "v")]), None);
    }
}
