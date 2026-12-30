//! Exact row lists of a log block's attribute values, in a `.attrs` file beside
//! it, so a `name = value` filter reads only the rows that can match.
//!
//! A row is listed under every `name = value` pair its attributes or resource
//! attributes hold. A filter on a bare name reads the record's attribute first
//! and the resource only without one, so a list is *exact* for it unless some
//! row holds the value in the resource and another one in its attributes.
//! A name with too many values in a block is not listed at all.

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

/// Collects a block's pairs, row by row.
#[derive(Default)]
pub(super) struct AttrIndexBuilder {
    /// Per name, per value. `None` once the name has too many values.
    names: HashMap<String, Option<HashMap<String, Rows>>>,
    rows: u32,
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

    fn add(&mut self, name: &str, value: &str, row: u32, shadowed: bool) {
        if !self.names.contains_key(name) {
            self.names.insert(name.to_string(), Some(HashMap::new()));
        }
        let Some(slot) = self.names.get_mut(name) else {
            return;
        };
        let Some(values) = slot else {
            return;
        };
        if !values.contains_key(value) {
            if values.len() >= MAX_VALUES || name.len() + value.len() > MAX_PAIR_BYTES {
                *slot = None;
                return;
            }
            values.insert(value.to_string(), Rows::default());
        }
        if let Some(found) = values.get_mut(value) {
            if found.rows.last() != Some(&row) {
                found.rows.push(row);
            }
            found.shadowed |= shadowed;
        }
    }

    /// The file contents; empty when they could not be compressed.
    pub(super) fn finish(self) -> Vec<u8> {
        let mut body = Vec::new();
        put(&mut body, u64::from(self.rows));
        let names: BTreeMap<_, _> = self.names.into_iter().collect();
        put(&mut body, names.len() as u64);
        for (name, values) in names {
            put_text(&mut body, &name);
            let Some(values) = values else {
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

/// Whether the file of the block reads back.
pub fn is_intact(block: &Path, source: Source) -> bool {
    read_for(&path_of(block), source).is_some_and(|bytes| {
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
        // Ids are columns of their own, not attributes: the lists say nothing.
        if matches!(name.as_str(), "trace_id" | "span_id") {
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
