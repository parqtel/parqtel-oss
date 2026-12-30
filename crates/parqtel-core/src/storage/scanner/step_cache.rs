//! Pre-aggregated metric blocks: the newest sample of each series in each
//! 5-minute step, kept in memory per block.
//!
//! A block never changes, so this is computed once, on first use. A query that
//! asks for it ([`super::with_step_cache`]) and whose evaluation times all fall
//! on 5-minute boundaries gets the same samples from it as from the block's
//! rows.

use super::metrics::BlockSeries;
use crate::models::storage::BlockMetadata;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

/// The step the cached samples are thinned to.
pub const STEP_CACHE_NS: i64 = 300 * 1_000_000_000;
/// shortcut: one fixed budget for the process, oldest entry evicted first. A
/// query over more blocks than fit misses on all of them and costs about what
/// reading rows does; make the budget configurable when that happens.
const BUDGET_BYTES: usize = 192 << 20;
/// The most samples one block's entry may hold: filling it is not charged to
/// the query's `max_raw_samples`, so this bounds what it can allocate.
pub(super) const MAX_ENTRY_SAMPLES: u64 =
    (BUDGET_BYTES / size_of::<(i64, crate::MetricValue)>()) as u64;
/// Samples are counted per cell of this width for the volume histogram. A range
/// on 5-minute boundaries splits into 60 volume buckets whose edges are all
/// multiples of it, so the counts stay exact.
pub(super) const VOLUME_CELL_NS: i64 = STEP_CACHE_NS / 60;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Key {
    path: PathBuf,
    size: u64,
    crc: Option<u32>,
    /// The series of the block's table that the query selects.
    ids: Vec<u32>,
}

impl Key {
    pub(super) fn new(block: &BlockMetadata, ids: &[u32]) -> Self {
        Self {
            path: block.path.clone(),
            size: block.size_bytes,
            crc: block.source_crc,
            ids: ids.to_vec(),
        }
    }
}

pub(super) struct Entry {
    pub(super) series: BlockSeries,
    /// The start of each volume cell with samples of the block's selected
    /// series, and how many it has.
    pub(super) cells: Vec<(i64, u32)>,
}

impl Entry {
    fn bytes(&self) -> usize {
        self.series.samples.len() * size_of::<(i64, crate::MetricValue)>()
            + self.series.runs.len() * size_of::<(crate::LabelSet, usize)>()
            + self.cells.len() * size_of::<(i64, u32)>()
    }
}

/// `None`: the block is not one to cache, so it is not looked at again.
pub(super) type Cached = Option<Arc<Entry>>;

fn bytes_of(key: &Key, cached: &Cached) -> usize {
    // The key is held twice, and an empty answer still takes a place.
    128 + key.ids.len() * size_of::<u32>() * 2 + cached.as_ref().map_or(0, |e| e.bytes())
}

#[derive(Default)]
struct Cache {
    entries: HashMap<Key, Cached>,
    order: VecDeque<Key>,
    bytes: usize,
}

fn cache() -> std::sync::MutexGuard<'static, Cache> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    CACHE
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

pub(super) fn get(key: &Key) -> Option<Cached> {
    cache().entries.get(key).cloned()
}

pub(super) fn put(key: Key, entry: Cached) {
    let size = bytes_of(&key, &entry);
    if size > BUDGET_BYTES {
        return;
    }
    let mut cache = cache();
    if cache.entries.contains_key(&key) {
        return;
    }
    while cache.bytes + size > BUDGET_BYTES {
        let Some(old) = cache.order.pop_front() else {
            break;
        };
        if let Some(entry) = cache.entries.remove(&old) {
            cache.bytes -= bytes_of(&old, &entry);
        }
    }
    cache.bytes += size;
    cache.order.push_back(key.clone());
    cache.entries.insert(key, entry);
}
